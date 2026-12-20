from datetime import datetime
from uuid import UUID

from orchestra_common.config import Database
from sqlalchemy import Select, and_, func, or_, select, tuple_, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from ..models.identity import Account, Audit, Credential, Organization, Refresh, Session
from ..schemas.identity import Credentials, History, Users


def engine(settings: Database) -> AsyncEngine:
    url = URL.create(
        "postgresql+asyncpg",
        username="orchestra_api",
        password=settings.db_password.get_secret_value(),
        host=settings.db_host,
        database=settings.db_name,
    )
    return create_async_engine(
        url,
        hide_parameters=True,
        pool_size=5,
        max_overflow=5,
        pool_timeout=3,
        pool_pre_ping=True,
        connect_args={"timeout": 3, "command_timeout": 5},
    )


class Repository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def one[T](self, query: Select[tuple[T]]) -> T | None:
        return (await self.db.scalars(query)).one_or_none()

    async def organization(self, lock: bool = False) -> Organization | None:
        query = select(Organization).where(Organization.slug == "default")
        return await self.one(query.with_for_update() if lock else query)

    async def bootstrap_lock(self) -> None:
        await self.db.execute(select(func.pg_advisory_xact_lock(82756421)))

    async def by_email(self, org: UUID, email: str) -> Account | None:
        return await self.one(
            select(Account).filter_by(organization_id=org, email=email)
        )

    async def account(self, org: UUID, uid: UUID, lock: bool = False) -> Account | None:
        q = select(Account).filter_by(organization_id=org, id=uid)
        return await self.one(
            q.with_for_update().execution_options(populate_existing=True) if lock else q
        )

    async def active_admins(self, org: UUID) -> int:
        return int(
            await self.db.scalar(
                select(func.count())
                .select_from(Account)
                .filter_by(organization_id=org, role="ADMIN", is_active=True)
            )
            or 0
        )

    async def revoke(self, org: UUID, uid: UUID) -> None:
        await self.db.execute(
            update(Session)
            .filter_by(organization_id=org, user_id=uid, revoked_at=None)
            .values(revoked_at=func.now(), revoke_reason="account changed")
        )

    async def principal(self, org: UUID, uid: UUID, sid: UUID) -> Account | None:
        return await self.one(
            select(Account)
            .join(Session, Session.user_id == Account.id)
            .where(
                Account.id == uid,
                Account.organization_id == org,
                Account.is_active,
                Session.organization_id == org,
                Session.id == sid,
                Session.revoked_at.is_(None),
                Session.expires_at > func.clock_timestamp(),
            )
        )

    async def family(
        self, token_hash: bytes
    ) -> tuple[Account, Session, Refresh] | None:
        # Discover the parent first, then serialize against account edits and rotations.
        ids = (
            await self.db.execute(
                select(Session.organization_id, Session.user_id, Session.id)
                .join(Refresh, Refresh.session_id == Session.id)
                .where(Refresh.token_hash == token_hash)
            )
        ).first()
        if not ids:
            return None
        org, uid, sid = ids
        user = await self.account(org, uid, True)
        session = await self.db.scalar(
            select(Session).filter_by(organization_id=org, id=sid).with_for_update()
        )
        token = await self.db.scalar(
            select(Refresh)
            .filter_by(organization_id=org, session_id=sid, token_hash=token_hash)
            .with_for_update()
        )
        if not user or not session or not token:
            return None
        return user, session, token

    async def credential(
        self, cid: UUID, org: UUID | None = None, lock: bool = False
    ) -> Credential | None:
        q = select(Credential).filter_by(id=cid)
        if org:
            q = q.filter_by(organization_id=org)
        return await self.one(q.with_for_update() if lock else q)

    async def users(self, org: UUID, f: Users, key: list[str]) -> list[Account]:
        q = select(Account).filter_by(organization_id=org)
        if f.role:
            q = q.filter_by(role=f.role)
        if f.active is not None:
            q = q.filter_by(is_active=f.active)
        if f.search:
            q = q.where(
                or_(
                    Account.email.icontains(f.search, autoescape=True),
                    Account.display_name.icontains(f.search, autoescape=True),
                )
            )
        if key:
            q = q.where(
                tuple_(Account.display_name, Account.id) > (key[0], UUID(key[1]))
            )
        return list(
            await self.db.scalars(
                q.order_by(Account.display_name, Account.id).limit(f.limit + 1)
            )
        )

    async def credentials(
        self, org: UUID, f: Credentials, key: list[str]
    ) -> list[Credential]:
        q = select(Credential).filter_by(organization_id=org)
        if f.principal_type:
            q = q.filter_by(principal_type=f.principal_type)
        if f.active is not None:
            active = and_(
                Credential.revoked_at.is_(None),
                or_(
                    Credential.expires_at.is_(None), Credential.expires_at > func.now()
                ),
            )
            q = q.where(active if f.active else ~active)
        if key:
            q = q.where(tuple_(Credential.name, Credential.id) > (key[0], UUID(key[1])))
        return list(
            await self.db.scalars(
                q.order_by(Credential.name, Credential.id).limit(f.limit + 1)
            )
        )

    async def history(self, org: UUID, f: History, key: list[str]) -> list[Audit]:
        q = select(Audit).filter_by(organization_id=org)
        if f.action:
            q = q.filter_by(action=f.action)
        if f.resource_type:
            q = q.filter_by(resource_type=f.resource_type)
        if f.actor_id:
            q = q.where(
                or_(
                    Audit.actor_user_id == f.actor_id,
                    Audit.actor_credential_id == f.actor_id,
                )
            )
        if f.start:
            q = q.where(Audit.created_at >= f.start)
        if f.to:
            q = q.where(Audit.created_at <= f.to)
        if key:
            q = q.where(
                tuple_(Audit.created_at, Audit.id)
                < (datetime.fromisoformat(key[0]), int(key[1]))
            )
        return list(
            await self.db.scalars(
                q.order_by(Audit.created_at.desc(), Audit.id.desc()).limit(f.limit + 1)
            )
        )
