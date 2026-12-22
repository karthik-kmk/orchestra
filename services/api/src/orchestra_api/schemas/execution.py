from uuid import UUID
from datetime import datetime
from orchestra_contracts.attempts import LogEntry, Level
from orchestra_contracts.events import DecimalString
from typing import Any, Literal
from pydantic import BaseModel, Field, AwareDatetime
from orchestra_contracts.registry import Object
from orchestra_contracts.events import TaskState, WorkflowState
from .identity import Listing, Write


class Create(Write):
    workflow_version_id: UUID
    inputs: Object = Field(default_factory=dict)


class Rerun(Write):
    inputs: Object = Field(default_factory=dict)


class Cancellation(Write):
    reason: str | None = Field(default=None, max_length=500)


class Accepted(BaseModel):
    id: UUID
    status: Literal["PENDING"] = "PENDING"
    accepted_at: AwareDatetime


class Action(BaseModel):
    resource_id: UUID
    action: Literal["cancel"] = "cancel"
    accepted_at: AwareDatetime


type Trigger = Literal["API", "MANUAL", "SCHEDULE"]
type AttemptStatus = Literal[
    "DISPATCHED",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
    "SUPERSEDED",
    "LOST",
    "TIMED_OUT",
]


class Runs(Listing):
    workflow_id: UUID | None = None
    workflow_version_id: UUID | None = None
    status: WorkflowState | None = None
    trigger_type: Trigger | None = None
    since: AwareDatetime | None = Field(default=None, alias="from")
    to: AwareDatetime | None = None


class Tasks(Listing):
    status: TaskState | None = None
    node_id: str | None = None


class Attempts(Listing):
    status: AttemptStatus | None = None


class Events(Listing):
    type: str | None = None
    task_id: UUID | None = None


class State(BaseModel):
    id: UUID
    state_version: str
    created_at: AwareDatetime
    started_at: AwareDatetime | None
    completed_at: AwareDatetime | None


class Execution(State):
    workflow_version_id: UUID
    triggered_by: UUID | None
    trigger_type: Trigger
    status: WorkflowState
    inputs: Object
    failure_reason: str | None
    counts: dict[str, int]


class Task(State):
    workflow_execution_id: UUID
    node_id: str
    task_version_id: UUID
    status: TaskState
    priority: int
    resolved_inputs: Object | None
    output: Any
    unresolved_dependencies: int
    attempt_count: int
    max_attempts: int
    next_retry_at: AwareDatetime | None
    wait_reason: str | None
    error_details: Object | None


class Attempt(BaseModel):
    id: UUID
    task_execution_id: UUID
    dispatch_generation: str
    attempt_number: int | None
    worker_session_id: UUID | None
    status: AttemptStatus
    dispatched_at: AwareDatetime
    claimed_at: AwareDatetime | None
    deadline_at: AwareDatetime | None
    completed_at: AwareDatetime | None
    error_code: str | None
    error_details: Object | None
    result: Any


class History(BaseModel):
    id: str
    workflow_execution_id: UUID
    task_execution_id: UUID | None
    task_attempt_id: UUID | None
    event_type: str
    old_state: str | None
    new_state: str | None
    details: Object
    created_at: AwareDatetime


class LogFilters(Listing):
    level: Level | None = None
    sequence_after: DecimalString | None = None


class TaskLog(LogEntry):
    received_at: datetime
