from datetime import datetime
from uuid import UUID
from typing import Literal
from pydantic import Field
from orchestra_contracts.registry import Object
from .identity import Read, Listing

type Status = Literal["ONLINE", "DRAINING", "OFFLINE", "STARTING"]


class Definitions(Listing):
    category: Literal["BUILTIN", "CUSTOM"] | None = None
    search: str | None = Field(default=None, max_length=200)
    availability: bool | None = None


class Workers(Listing):
    status: Status | None = None
    capability_version_id: UUID | None = None
    search: str | None = Field(default=None, max_length=150)


class TaskDefinition(Read):
    id: UUID
    name: str
    category: str
    created_at: datetime
    latest_version: str | None


class TaskVersion(Read):
    id: UUID
    task_definition_id: UUID
    name: str
    version: str
    description: str
    input_schema: Object
    output_schema: Object
    execution_mode: str
    default_settings: Object
    contract_fingerprint: str
    created_at: datetime
    available_worker_count: int
    available: bool


class WorkerView(Read):
    id: UUID
    name: str
    status: Status
    session_id: UUID | None
    concurrency_limit: int
    active_tasks: int
    last_heartbeat_at: datetime | None
    heartbeat_expires_at: datetime | None
    created_at: datetime


class CapabilityView(Read):
    task_version_id: UUID
    task_name: str
    task_version: str
    routing_group: str
    registered_at: datetime
