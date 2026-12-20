import asyncio
import hashlib
import hmac
import secrets
from datetime import UTC, datetime
from uuid import UUID, uuid4

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from fastapi import HTTPException

from .config import Settings
from .models.identity import Account
from .schemas.identity import Listing


def now() -> datetime:
    return datetime.now(UTC)


def digest(value: str) -> bytes:
    return hashlib.sha256(value.encode()).digest()


def csrf(settings: Settings, raw: str) -> str:
    return hmac.digest(
        settings.jwt_key.get_secret_value().encode(), b"csrf:" + raw.encode(), "sha256"
    ).hex()


class Passwords:
    def __init__(self) -> None:
        self.capacity = asyncio.Semaphore(2)
        self.hasher = PasswordHasher()
        self.dummy = self.hasher.hash(secrets.token_urlsafe(32))

    async def hash(self, value: str) -> str:
        async with self.capacity:
            return await asyncio.to_thread(self.hasher.hash, value)

    async def verify(self, encoded: str, password: str) -> bool:
        async with self.capacity:
            try:
                return await asyncio.to_thread(self.hasher.verify, encoded, password)
            except (VerificationError, InvalidHashError):
                return False


def access(s: Settings, u: Account, sid: UUID) -> str:
    issued = int(now().timestamp())
    return jwt.encode(
        dict(
            sub=str(u.id),
            org_id=str(u.organization_id),
            sid=str(sid),
            role=u.role,
            iss="orchestra",
            aud="orchestra-api",
            iat=issued,
            exp=issued + s.access_seconds,
            jti=str(uuid4()),
        ),
        s.jwt_key.get_secret_value(),
        algorithm="HS256",
    )


def claims(s: Settings, token: str) -> tuple[UUID, UUID, UUID]:
    try:
        data = jwt.decode(
            token,
            s.jwt_key.get_secret_value(),
            algorithms=["HS256"],
            issuer="orchestra",
            audience="orchestra-api",
            options={"require": "sub org_id sid role iss aud iat exp jti".split()},
        )
        return UUID(data["org_id"]), UUID(data["sub"]), UUID(data["sid"])
    except (jwt.InvalidTokenError, ValueError, TypeError, AttributeError):
        raise HTTPException(401, "INVALID_TOKEN") from None


class Cursor:
    def __init__(self, s: Settings, org: UUID, f: Listing):
        self.secret = hmac.digest(
            s.jwt_key.get_secret_value().encode(), b"pagination", "sha256"
        )
        self.binding = (
            str(org) + type(f).__name__ + f.model_dump_json(exclude={"cursor", "limit"})
        )
        self.key: list[str] = []
        if f.cursor is not None:
            try:
                data = jwt.decode(
                    f.cursor, self.secret, algorithms=["HS256"], audience=self.binding
                )
                self.key = data["key"]
            except (jwt.InvalidTokenError, KeyError, ValueError):
                raise HTTPException(400, "INVALID_CURSOR") from None

    def encode(self, name: str, id: UUID | int) -> str:
        return jwt.encode(
            {"aud": self.binding, "key": [name, str(id)]},
            self.secret,
            algorithm="HS256",
        )
