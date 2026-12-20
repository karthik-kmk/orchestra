from datetime import datetime
from uuid import UUID

from sqlalchemy import DateTime, FetchedValue, Text
from sqlalchemy.dialects.postgresql import ARRAY, ENUM, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Organization(Base):
    __tablename__ = "organizations"
    __table_args__ = {"schema": "identity"}
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=FetchedValue())
    slug: Mapped[str]
    name: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Account(Base):
    __tablename__ = "users"
    __table_args__ = {"schema": "identity"}
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=FetchedValue())
    organization_id: Mapped[UUID]
    email: Mapped[str]
    display_name: Mapped[str]
    password_hash: Mapped[str]
    role: Mapped[str] = mapped_column(
        ENUM(
            "ADMIN",
            "DEVELOPER",
            "OPERATOR",
            name="user_role",
            schema="identity",
            create_type=False,
        )
    )
    is_active: Mapped[bool] = mapped_column(server_default=FetchedValue())
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Session(Base):
    __tablename__ = "sessions"
    __table_args__ = {"schema": "identity"}
    id: Mapped[UUID] = mapped_column(primary_key=True)
    organization_id: Mapped[UUID]
    user_id: Mapped[UUID]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoke_reason: Mapped[str | None]
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Refresh(Base):
    __tablename__ = "refresh_tokens"
    __table_args__ = {"schema": "identity"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    session_id: Mapped[UUID]
    token_hash: Mapped[bytes]
    parent_token_id: Mapped[UUID | None]
    issued_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Credential(Base):
    __tablename__ = "service_credentials"
    __table_args__ = {"schema": "identity"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str]
    principal_type: Mapped[str]
    secret_hash: Mapped[bytes]
    allowed_namespaces: Mapped[list[str]] = mapped_column(
        ARRAY(Text), server_default=FetchedValue()
    )
    scopes: Mapped[list[str]] = mapped_column(ARRAY(Text))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Audit(Base):
    __tablename__ = "audit_logs"
    __table_args__ = {"schema": "audit"}
    id: Mapped[int] = mapped_column(primary_key=True, server_default=FetchedValue())
    organization_id: Mapped[UUID]
    actor_user_id: Mapped[UUID | None]
    actor_credential_id: Mapped[UUID | None]
    action: Mapped[str]
    resource_type: Mapped[str]
    resource_id: Mapped[UUID | None]
    outcome: Mapped[str]
    correlation_id: Mapped[UUID | None]
    details: Mapped[dict[str, object]] = mapped_column(
        JSONB, server_default=FetchedValue()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
