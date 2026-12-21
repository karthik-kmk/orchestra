import hmac
import secrets
from uuid import UUID, uuid4

from fastapi import HTTPException

from ..models.identity import Account, Credential
from ..schemas.identity import (
    AuditLog,
    CredentialCreate,
    CredentialCreated,
    Credentials,
    History,
    Inspect,
    Inspection,
    Page,
    ServiceCredential,
    User,
    UserCreate,
    UserPatch,
    Users,
)
from ..security import Cursor, digest, now
from .auth_service import Service

WORKER = {
    "worker:register",
    "worker:heartbeat",
    "worker:disconnect",
    "worker:claim",
    "worker:renew",
    "worker:logs",
}
PLATFORM = {"credentials:introspect", "schedules:manage", "executions:control"}


class Administration(Service):
    @property
    def org(self) -> UUID:
        assert self.actor
        return self.actor.organization_id

    async def users(self, f: Users) -> Page[User]:
        cursor = Cursor(self.settings, self.org, f)
        rows = await self.repo.users(self.org, f, cursor.key)
        more = len(rows) > f.limit
        last = rows[f.limit - 1] if more else None
        return Page(
            items=[User.model_validate(r) for r in rows[: f.limit]],
            has_more=more,
            next_cursor=cursor.encode(last.display_name, last.id) if last else None,
        )

    async def get(self, id: UUID, lock: bool = False) -> Account:
        account = await self.repo.account(self.org, id, lock)
        if not account:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        return account

    async def create(self, data: UserCreate) -> User:
        account = Account(
            organization_id=self.org,
            email=data.email,
            display_name=data.display_name,
            role=data.role,
            is_active=data.active,
            password_hash=await self.req.app.state.passwords.hash(
                data.password.get_secret_value()
            ),
        )
        self.db.add(account)
        await self.db.flush()
        self.audit(self.org, "user.create", "user", account.id)
        return User.model_validate(account)

    async def patch(self, id: UUID, data: UserPatch) -> User:
        account = await self.get(id, True)
        changes = data.model_dump(exclude_unset=True, exclude={"password"})
        if (
            account.is_active
            and account.role == "ADMIN"
            and (changes.get("role", "ADMIN") != "ADMIN" or data.is_active is False)
            and await self.repo.active_admins(self.org) == 1
        ):
            await self.denied("user.last_admin", 409, "INVALID_STATE")
        if data.password:
            account.password_hash = await self.req.app.state.passwords.hash(
                data.password.get_secret_value()
            )
        if data.password or data.is_active is False:
            await self.repo.revoke(self.org, id)
        for field, value in changes.items():
            setattr(account, field, value)
        account.updated_at = now()
        self.audit(self.org, "user.update", "user", id)
        if data.role:
            self.audit(self.org, "user.role", "user", id)
        return User.model_validate(account)

    async def credentials(self, f: Credentials) -> Page[ServiceCredential]:
        cursor = Cursor(self.settings, self.org, f)
        rows = await self.repo.credentials(self.org, f, cursor.key)
        more = len(rows) > f.limit
        last = rows[f.limit - 1] if more else None
        return Page(
            items=[ServiceCredential.model_validate(r) for r in rows[: f.limit]],
            has_more=more,
            next_cursor=cursor.encode(last.name, last.id) if last else None,
        )

    async def issue_credential(self, data: CredentialCreate) -> CredentialCreated:
        worker = data.principal_type == "WORKER"
        if not set(data.scopes) <= (WORKER if worker else PLATFORM):
            await self.denied("credential.scope", 403, "FORBIDDEN")
        if any(
            n.split(".")[0] in {"builtin", "builtins", "orchestra", "system"}
            for n in data.allowed_namespaces
        ) or (worker and not data.allowed_namespaces):
            await self.denied("credential.namespace", 403, "NAMESPACE_FORBIDDEN")
        if data.expires_at and data.expires_at <= now():
            raise HTTPException(422, "VALIDATION_ERROR")
        secret = secrets.token_urlsafe(48)
        row = Credential(
            id=uuid4(),
            organization_id=self.org,
            secret_hash=digest(secret),
            **data.model_dump(),
        )
        self.db.add(row)
        await self.db.flush()
        self.audit(self.org, "credential.create", "credential", row.id)
        return CredentialCreated(
            **ServiceCredential.model_validate(row).model_dump(),
            token=f"{row.id}.{secret}",
        )

    async def revoke(self, id: UUID) -> None:
        row = await self.repo.credential(id, self.org, True)
        if not row:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        row.revoked_at = row.revoked_at or now()
        self.audit(self.org, "credential.revoke", "credential", id)

    async def history(self, f: History) -> Page[AuditLog]:
        cursor = Cursor(self.settings, self.org, f)
        rows = await self.repo.history(self.org, f, cursor.key)
        more = len(rows) > f.limit
        last = rows[f.limit - 1] if more else None
        return Page(
            items=[AuditLog.model_validate(r) for r in rows[: f.limit]],
            has_more=more,
            next_cursor=cursor.encode(last.created_at.isoformat(), last.id)
            if last
            else None,
        )


async def verify(
    service: Service, raw: str, org: UUID | None = None
) -> Credential | None:
    try:
        id, secret = raw.split(".")
        cid = UUID(id)
    except ValueError:
        return None
    row = await service.repo.credential(cid, org)
    if (
        not row
        or row.revoked_at
        or (row.expires_at and row.expires_at <= now())
        or not hmac.compare_digest(row.secret_hash, digest(secret))
    ):
        return None
    return row


async def inspect_token(
    service: Service, caller_token: str, data: Inspect
) -> Inspection:
    caller = await verify(service, caller_token)
    if not caller:
        await service.denied("introspection", 401, "INVALID_TOKEN")
    if (
        caller.principal_type != "SERVICE"
        or "credentials:introspect" not in caller.scopes
    ):
        await service.denied("introspection", 403, "FORBIDDEN")
    row = await verify(service, data.token.get_secret_value(), caller.organization_id)
    caller.last_used_at = now()
    if not row or (data.required_scope and data.required_scope not in row.scopes):
        service.audit(
            caller.organization_id,
            "introspection",
            "credential",
            outcome="DENIED",
            credential=caller.id,
        )
        return Inspection(active=False)
    row.last_used_at = now()
    return Inspection(
        active=True,
        credential_id=row.id,
        organization_id=row.organization_id,
        principal_type=ServiceCredential.model_validate(row).principal_type,
        scopes=row.scopes,
        allowed_namespaces=row.allowed_namespaces,
    )
