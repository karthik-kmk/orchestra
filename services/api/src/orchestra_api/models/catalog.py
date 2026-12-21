from datetime import datetime
from uuid import UUID
from sqlalchemy import DateTime, FetchedValue
from sqlalchemy.dialects.postgresql import ENUM, JSONB
from sqlalchemy.orm import Mapped, mapped_column
from orchestra_contracts.registry import Object
from .identity import Base


class Workflow(Base):
    __tablename__ = "workflows"
    __table_args__ = {"schema": "workflow"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str]
    description: Mapped[str] = mapped_column(server_default=FetchedValue())
    created_by: Mapped[UUID]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Draft(Base):
    __tablename__ = "workflow_drafts"
    __table_args__ = {"schema": "workflow"}
    organization_id: Mapped[UUID]
    workflow_id: Mapped[UUID] = mapped_column(primary_key=True)
    definition: Mapped[Object] = mapped_column(JSONB)
    editor_layout: Mapped[Object] = mapped_column(JSONB, server_default=FetchedValue())
    revision: Mapped[int] = mapped_column(server_default=FetchedValue())
    updated_by: Mapped[UUID]
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Published(Base):
    __tablename__ = "workflow_versions"
    __table_args__ = {"schema": "workflow"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    workflow_id: Mapped[UUID]
    version: Mapped[int]
    definition: Mapped[Object] = mapped_column(JSONB)
    editor_layout: Mapped[Object] = mapped_column(JSONB, server_default=FetchedValue())
    definition_hash: Mapped[bytes]
    published_by: Mapped[UUID]
    published_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Definition(Base):
    __tablename__ = "task_definitions"
    __table_args__ = {"schema": "registry"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str]
    category: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Version(Base):
    __tablename__ = "task_versions"
    __table_args__ = {"schema": "registry"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    task_definition_id: Mapped[UUID]
    version: Mapped[str]
    description: Mapped[str] = mapped_column(server_default=FetchedValue())
    input_schema: Mapped[Object] = mapped_column(JSONB)
    output_schema: Mapped[Object] = mapped_column(JSONB)
    contract_fingerprint: Mapped[bytes]
    execution_mode: Mapped[str]
    default_settings: Mapped[Object] = mapped_column(
        JSONB, server_default=FetchedValue()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )


class Worker(Base):
    __tablename__ = "workers"
    __table_args__ = {"schema": "registry"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    credential_id: Mapped[UUID]
    name: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Session(Base):
    __tablename__ = "worker_sessions"
    __table_args__ = {"schema": "registry"}
    organization_id: Mapped[UUID]
    id: Mapped[UUID] = mapped_column(primary_key=True)
    worker_id: Mapped[UUID]
    status: Mapped[str] = mapped_column(
        ENUM(
            "STARTING",
            "ONLINE",
            "DRAINING",
            "OFFLINE",
            name="worker_state",
            schema="registry",
            create_type=False,
        )
    )
    concurrency_limit: Mapped[int]
    reported_active_tasks: Mapped[int] = mapped_column(server_default=FetchedValue())
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    last_heartbeat_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
    heartbeat_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Capability(Base):
    __tablename__ = "worker_capabilities"
    __table_args__ = {"schema": "registry"}
    organization_id: Mapped[UUID] = mapped_column(primary_key=True)
    worker_session_id: Mapped[UUID] = mapped_column(primary_key=True)
    task_version_id: Mapped[UUID] = mapped_column(primary_key=True)
    routing_group: Mapped[str]
    registered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=FetchedValue()
    )
