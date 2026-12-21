from datetime import datetime
from semver import Version as SemanticVersion
from uuid import UUID
from sqlalchemy import String, func, select, tuple_, and_, or_, case
from sqlalchemy.ext.asyncio import AsyncSession
from ..models.catalog import Definition, Version, Worker, Session, Capability
from ..models.identity import Credential
from ..schemas.catalog import (
    Definitions,
    Workers,
    WorkerView,
    TaskDefinition,
    TaskVersion,
    CapabilityView,
)

from sqlalchemy.sql.selectable import ScalarSelect


def live_count() -> ScalarSelect[int]:
    return (
        select(func.count())
        .select_from(Capability)
        .join(Session, Session.id == Capability.worker_session_id)
        .join(Worker, Worker.id == Session.worker_id)
        .join(Credential, Credential.id == Worker.credential_id)
        .where(
            Capability.task_version_id == Version.id,
            Capability.organization_id == Version.organization_id,
            Session.ended_at.is_(None),
            Session.status == "ONLINE",
            Session.heartbeat_expires_at > func.clock_timestamp(),
            Credential.revoked_at.is_(None),
            or_(
                Credential.expires_at.is_(None),
                Credential.expires_at > func.clock_timestamp(),
            ),
        )
        .correlate(Version)
        .scalar_subquery()
    )


class Catalog:
    def __init__(self, db: AsyncSession, org: UUID):
        self.db = db
        self.org = org

    async def clock(self) -> datetime:
        stamp: datetime = (
            await self.db.execute(select(func.clock_timestamp()))
        ).scalar_one()
        return stamp

    async def worker(self, name: str) -> Worker | None:
        return (
            await self.db.scalars(
                select(Worker).filter_by(
                    organization_id=self.org, name=name, retired_at=None
                )
            )
        ).one_or_none()

    async def session(self, id: UUID, by_worker: bool = False) -> Session | None:
        q = select(Session).filter_by(organization_id=self.org)
        if by_worker:
            q = q.filter_by(worker_id=id, ended_at=None)
        else:
            q = q.filter_by(id=id)
        return (await self.db.scalars(q.with_for_update())).one_or_none()

    async def definitions(
        self, f: Definitions, key: list[str], id: UUID | None = None
    ) -> list[TaskDefinition]:
        latest = (
            select(func.array_agg(Version.version))
            .where(
                Version.task_definition_id == Definition.id,
                Version.organization_id == self.org,
            )
            .scalar_subquery()
        )
        q = select(Definition, latest).where(Definition.organization_id == self.org)
        if id:
            q = q.where(Definition.id == id)
        if f.category:
            q = q.where(Definition.category == f.category)
        if f.search:
            q = q.where(Definition.name.icontains(f.search, autoescape=True))
        if f.availability is not None:
            available = (
                select(Version.id)
                .where(Version.task_definition_id == Definition.id, live_count() > 0)
                .exists()
            )
            q = q.where(available if f.availability else ~available)
        if key:
            q = q.where(tuple_(Definition.name, Definition.id) > (key[0], UUID(key[1])))
        return [
            TaskDefinition(
                id=d.id,
                name=d.name,
                category=d.category,
                created_at=d.created_at,
                latest_version=max(v, key=SemanticVersion.parse) if v else None,
            )
            for d, v in await self.db.execute(
                q.order_by(Definition.name, Definition.id).limit(f.limit + 1)
            )
        ]

    async def known(self, names: set[str]) -> dict[str, Definition]:
        return {
            d.name: d
            for d in await self.db.scalars(
                select(Definition).where(
                    Definition.organization_id == self.org, Definition.name.in_(names)
                )
            )
        }

    async def versions(
        self,
        *,
        pairs: set[tuple[str, str]] | None = None,
        id: UUID | None = None,
        definition: UUID | None = None,
    ) -> list[TaskVersion]:
        q = (
            select(Version, Definition.name, live_count())
            .join(Definition, Definition.id == Version.task_definition_id)
            .where(Version.organization_id == self.org)
        )
        if pairs is not None:
            q = q.where(tuple_(Definition.name, Version.version).in_(pairs))
        if id:
            q = q.where(Version.id == id)
        if definition:
            q = q.where(Definition.id == definition)
        rows = await self.db.execute(q)
        return [
            TaskVersion(
                id=v.id,
                task_definition_id=v.task_definition_id,
                name=name,
                version=v.version,
                description=v.description,
                input_schema=v.input_schema,
                output_schema=v.output_schema,
                execution_mode=v.execution_mode,
                default_settings=v.default_settings,
                contract_fingerprint=v.contract_fingerprint.hex(),
                created_at=v.created_at,
                available_worker_count=count,
                available=count > 0,
            )
            for v, name, count in rows
        ]

    async def workers(
        self, f: Workers, key: list[str], id: UUID | None = None
    ) -> list[WorkerView]:
        status = case(
            (
                or_(
                    Session.id.is_(None),
                    Session.heartbeat_expires_at <= func.clock_timestamp(),
                    Credential.revoked_at.is_not(None),
                    Credential.expires_at <= func.clock_timestamp(),
                ),
                "OFFLINE",
            ),
            else_=Session.status.cast(String),
        )
        q = (
            select(Worker, Session, status)
            .join(Credential, Credential.id == Worker.credential_id)
            .outerjoin(
                Session,
                and_(Session.worker_id == Worker.id, Session.ended_at.is_(None)),
            )
            .where(Worker.organization_id == self.org, Worker.retired_at.is_(None))
        )
        if id:
            q = q.where(Worker.id == id)
        if f.search:
            q = q.where(Worker.name.icontains(f.search, autoescape=True))
        if f.status:
            q = q.where(status == f.status)
        if f.capability_version_id:
            q = q.where(
                select(Capability.task_version_id)
                .where(
                    Capability.worker_session_id == Session.id,
                    Capability.task_version_id == f.capability_version_id,
                )
                .exists()
            )
        if key:
            q = q.where(tuple_(Worker.name, Worker.id) > (key[0], UUID(key[1])))
        return [
            WorkerView(
                id=w.id,
                name=w.name,
                status=state,
                session_id=s.id if s else None,
                concurrency_limit=s.concurrency_limit if s else 0,
                active_tasks=s.reported_active_tasks if s and state != "OFFLINE" else 0,
                last_heartbeat_at=s.last_heartbeat_at if s else None,
                heartbeat_expires_at=s.heartbeat_expires_at if s else None,
                created_at=w.created_at,
            )
            for w, s, state in await self.db.execute(
                q.order_by(Worker.name, Worker.id).limit(f.limit + 1)
            )
        ]

    async def capabilities(self, sid: UUID) -> list[CapabilityView]:
        q = (
            select(Capability, Version, Definition)
            .join(Version, Version.id == Capability.task_version_id)
            .join(Definition, Definition.id == Version.task_definition_id)
            .where(
                Capability.organization_id == self.org,
                Capability.worker_session_id == sid,
            )
            .order_by(Definition.name, Version.id)
        )
        return [
            CapabilityView(
                task_version_id=v.id,
                task_name=d.name,
                task_version=v.version,
                routing_group=c.routing_group,
                registered_at=c.registered_at,
            )
            for c, v, d in await self.db.execute(q)
        ]
