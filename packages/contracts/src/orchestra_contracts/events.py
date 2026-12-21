from typing import Literal, Annotated, Any
from uuid import UUID, uuid4
from datetime import datetime, UTC
from pydantic import BaseModel, Field, AwareDatetime, SecretStr
from .registry import Object

COMMANDS = "orchestra.workflow.commands.v1"
RESULTS = "orchestra.task.events.v1"
EVENTS = "orchestra.workflow.events.v1"
CONTROL = "orchestra.task.control.v1"
DLQ = "orchestra.dead-letter.v1"
type DecimalString = Annotated[str, Field(pattern=r"^[0-9]{1,19}$")]
type WorkflowState = Literal[
    "PENDING", "RUNNING", "CANCELLING", "CANCELLED", "SUCCEEDED", "FAILED"
]
type TaskState = Literal[
    "PENDING",
    "READY",
    "DISPATCHED",
    "RUNNING",
    "RETRY_WAIT",
    "SUCCEEDED",
    "FAILED",
    "SKIPPED",
    "CANCELLED",
]


class Envelope(BaseModel):
    event_id: UUID
    event_type: str
    schema_version: Literal[1]
    occurred_at: AwareDatetime
    producer: Literal["api", "worker", "orchestrator", "scheduler"]
    organization_id: UUID
    correlation_id: UUID
    causation_id: UUID | None
    workflow_execution_id: UUID
    traceparent: str | None
    tracestate: str | None = None
    payload: Object


def event(
    kind: str,
    org: UUID,
    run: UUID,
    payload: BaseModel,
    source: Envelope | None = None,
    **fields: Any,
) -> Envelope:
    if source:
        fields.update(
            causation_id=source.event_id,
            correlation_id=source.correlation_id,
            traceparent=source.traceparent,
            tracestate=source.tracestate,
        )
    defaults: Object = dict(
        producer="orchestrator", correlation_id=run, causation_id=None, traceparent=None
    )
    defaults.update(fields)
    return Envelope(
        event_id=uuid4(),
        event_type=kind,
        organization_id=org,
        workflow_execution_id=run,
        schema_version=1,
        occurred_at=datetime.now(UTC),
        payload=payload.model_dump(mode="json"),
        **defaults,
    )


class Start(BaseModel):
    workflow_version_id: UUID
    trigger_type: Literal["MANUAL", "API", "SCHEDULE"]
    triggered_by: UUID | None
    source_id: UUID
    inputs: Object


class Cancel(BaseModel):
    requested_by: UUID
    reason: str | None


class Attempt(BaseModel):
    task_execution_id: UUID
    attempt_id: UUID


class Dispatch(Attempt):
    dispatch_generation: DecimalString
    task_version_id: UUID
    task_type: str
    task_version: str
    routing_group: str
    inputs: Object
    timeout_seconds: int
    priority: int
    claim_by: AwareDatetime
    idempotency_key: str


class Owner(Attempt):
    worker_session_id: UUID
    fencing_token: DecimalString


class Control(Owner):
    reason: str


class Result(Owner):
    claim_proof: SecretStr
    finished_at: AwareDatetime


class ArtifactUpload(BaseModel):
    artifact_id: UUID
    object_key: str
    content_type: str
    size_bytes: DecimalString
    checksum_sha256: str


class Success(Result):
    output: Any
    artifacts: list[ArtifactUpload] = Field(default_factory=list)


class TaskError(BaseModel):
    code: str
    classification: Literal[
        "RETRYABLE",
        "NON_RETRYABLE",
        "VALIDATION",
        "TIMEOUT",
        "CANCELLED",
        "INFRASTRUCTURE",
        "WORKER_LOST",
    ]
    message: str
    details: Object | None = None


class Failure(Result):
    error: TaskError


class Cancelled(Result):
    reason: str


class Lifecycle(BaseModel):
    workflow_status: WorkflowState
    task_execution_id: UUID | None
    attempt_id: UUID | None
    task_status: TaskState | None
    state_version: DecimalString
    reason: str | None
    occurred_transition_at: AwareDatetime


class Started(Lifecycle):
    workflow_version_id: UUID


class Finished(Lifecycle):
    counts: dict[str, int]


class Failed(Finished):
    error: TaskError | None


class Changed(Lifecycle):
    previous_status: TaskState | WorkflowState | None


class Skipped(Lifecycle):
    skip_reason: str


class Retry(Lifecycle):
    next_retry_at: AwareDatetime
    attempt_count: int


class Claimed(Lifecycle):
    worker_session_id: UUID
    attempt_number: int


class Expired(Lifecycle):
    worker_session_id: UUID
    fencing_token: DecimalString


def counts(statuses: list[str]) -> dict[str, int]:
    return {
        "total": len(statuses),
        **{
            s.lower(): statuses.count(s)
            for s in (
                "PENDING",
                "READY",
                "DISPATCHED",
                "RUNNING",
                "RETRY_WAIT",
                "SUCCEEDED",
                "FAILED",
                "SKIPPED",
                "CANCELLED",
            )
        },
    }
