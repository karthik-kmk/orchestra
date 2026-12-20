import asyncio
import hmac
import secrets
from datetime import timedelta
from typing import Never
from uuid import UUID, uuid4

from fastapi import HTTPException, Request, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError

from ..config import Settings
from ..models.identity import Account, Audit, Organization, Refresh, Session
from ..repositories.identity import Repository
from ..schemas.identity import AuthResponse, LoginRequest, User, UserCreate
from ..security import Passwords, access, claims, csrf, digest, now

PATH = "/api/v1/auth"


class Service:
    def __init__(self, repo: Repository, request: Request):
        self.repo = repo
        self.db = repo.db
        self.req = request
        self.settings: Settings = request.app.state.settings
        self.actor: Account | None = None

    def audit(
        self,
        org: UUID,
        action: str,
        kind: str,
        id: UUID | None = None,
        outcome: str = "SUCCESS",
        credential: UUID | None = None,
    ) -> None:
        self.db.add(
            Audit(
                organization_id=org,
                actor_user_id=self.actor.id if self.actor else None,
                actor_credential_id=credential,
                action=action,
                resource_type=kind,
                resource_id=id,
                outcome=outcome,
                correlation_id=UUID(self.req.state.request_id),
            )
        )

    async def denied(self, action: str, status: int, code: str) -> Never:
        org = await self.repo.organization()
        if org:
            self.audit(org.id, action, "security", outcome="DENIED")
            # Persist denial and any family revocation before returning an error.
            await self.db.commit()
        raise HTTPException(status, code)

    async def authorize(self, token: str, admin: bool) -> Account:
        try:
            org, uid, sid = claims(self.settings, token)
        except HTTPException:
            await self.denied("authorization", 401, "INVALID_TOKEN")
        if admin and self.req.method != "GET":
            await self.repo.organization(lock=True)
        self.actor = await self.repo.principal(org, uid, sid)
        if not self.actor:
            await self.denied("authorization", 401, "INVALID_TOKEN")
        if admin and self.actor.role != "ADMIN":
            await self.denied("authorization", 403, "FORBIDDEN")
        return self.actor

    async def origin(self) -> None:
        if self.req.headers.get("origin") not in (
            self.settings.ui_origin,
            self.settings.api_origin,
        ):
            await self.denied("origin", 403, "CSRF_REJECTED")

    async def throttle(self, email: str) -> None:
        client = self.req.client
        ip = client.host if client else "unknown"
        script = "local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n"
        try:
            async with (
                asyncio.timeout(2),
                Redis(host=self.settings.cache_host, socket_timeout=1) as redis,
            ):
                for label, key, limit in [("ip", ip, 60), ("email", email, 10)]:
                    result = redis.eval(
                        script, 1, "login:" + label + ":" + digest(key).hex()
                    )
                    count = int(result if isinstance(result, str) else await result)
                    if count > limit:
                        raise HTTPException(
                            429, "RATE_LIMITED", headers={"Retry-After": "60"}
                        )
        except (RedisError, TimeoutError):
            raise HTTPException(503, "DEPENDENCY_UNAVAILABLE") from None

    async def login(self, data: LoginRequest, response: Response) -> AuthResponse:
        await self.origin()
        try:
            await self.throttle(data.email)
        except HTTPException as error:
            if error.status_code == 429:
                org = await self.repo.organization()
                if org:
                    self.audit(
                        org.id, "login.rate_limited", "security", outcome="DENIED"
                    )
                    await self.db.commit()
            raise
        org = await self.repo.organization()
        user = await self.repo.by_email(org.id, data.email) if org else None
        passwords: Passwords = self.req.app.state.passwords
        encoded = user.password_hash if user else passwords.dummy
        ids = (user.organization_id, user.id) if user else None
        await self.db.rollback()
        valid = await passwords.verify(encoded, data.password.get_secret_value())
        user = await self.repo.account(*ids, lock=True) if ids and valid else None
        if not user or not user.is_active or user.password_hash != encoded:
            await self.denied("login", 401, "INVALID_TOKEN")
        self.actor = user
        session = Session(
            id=uuid4(),
            organization_id=user.organization_id,
            user_id=user.id,
            expires_at=now() + timedelta(seconds=self.settings.session_seconds),
        )
        self.db.add(session)
        await self.db.flush()
        return self.issue(response, user, session, None)

    def issue(
        self, response: Response, user: Account, session: Session, parent: UUID | None
    ) -> AuthResponse:
        raw = secrets.token_urlsafe(48)
        self.db.add(
            Refresh(
                id=uuid4(),
                organization_id=user.organization_id,
                session_id=session.id,
                parent_token_id=parent,
                token_hash=digest(raw),
                expires_at=session.expires_at,
            )
        )
        self.audit(
            user.organization_id,
            "refresh" if parent else "login",
            "session",
            session.id,
        )
        for name, value, path in [
            ("refresh", raw, PATH),
            ("csrf", csrf(self.settings, raw), "/"),
        ]:
            response.set_cookie(
                name,
                value,
                max_age=int((session.expires_at - now()).total_seconds()),
                path=path,
                httponly=name == "refresh",
                secure=self.settings.api_origin.startswith("https://"),
                samesite="lax",
            )
        response.headers["Cache-Control"] = "no-store"
        return AuthResponse(
            access_token=access(self.settings, user, session.id),
            expires_in=self.settings.access_seconds,
            user=User.model_validate(user),
        )

    async def rotate(
        self, response: Response, logout: bool = False
    ) -> AuthResponse | None:
        await self.origin()
        raw = self.req.cookies.get("refresh", "")
        header = self.req.headers.get("x-csrf-token", "")
        if not raw:
            await self.denied("session", 401, "INVALID_TOKEN")
        if (
            not hmac.compare_digest(csrf(self.settings, raw).encode(), header.encode())
            or self.req.cookies.get("csrf") != header
        ):
            await self.denied("csrf", 403, "CSRF_REJECTED")
        family = await self.repo.family(digest(raw))
        if not family:
            await self.denied("session", 401, "INVALID_TOKEN")
        user, session, old = family
        self.actor = user
        instant = now()
        if (
            session.revoked_at
            or old.revoked_at
            or min(session.expires_at, old.expires_at) <= instant
            or not user.is_active
        ):
            await self.denied("session", 401, "INVALID_TOKEN")
        if old.consumed_at:
            session.revoked_at = instant
            session.revoke_reason = "refresh reuse"
            await self.denied("refresh.reuse", 401, "INVALID_TOKEN")
        if logout:
            session.revoked_at = old.revoked_at = instant
            session.revoke_reason = "logout"
            self.audit(user.organization_id, "logout", "session", session.id)
            secure = self.settings.api_origin.startswith("https://")
            response.delete_cookie("refresh", path=PATH, secure=secure, httponly=True)
            response.delete_cookie("csrf", secure=secure)
            return None
        session.last_seen_at = old.consumed_at = instant
        await self.db.flush()
        return self.issue(response, user, session, old.id)


async def provision(repo: Repository, data: UserCreate) -> None:
    encoded = await Passwords().hash(data.password.get_secret_value())
    await repo.bootstrap_lock()
    org = await repo.organization(lock=True)
    if not org:
        org = Organization(slug="default", name="Orchestra")
        repo.db.add(org)
        await repo.db.flush()
    existing = await repo.by_email(org.id, data.email)
    if existing and existing.is_active and existing.role == "ADMIN":
        return
    if existing or await repo.active_admins(org.id):
        raise ValueError("Already provisioned")
    user = Account(
        organization_id=org.id,
        email=data.email,
        role="ADMIN",
        display_name=data.display_name,
        password_hash=encoded,
    )
    repo.db.add(user)
    await repo.db.flush()
    repo.db.add(
        Audit(
            organization_id=org.id,
            resource_type="user",
            resource_id=user.id,
            action="admin.bootstrap",
            outcome="SUCCESS",
        )
    )
