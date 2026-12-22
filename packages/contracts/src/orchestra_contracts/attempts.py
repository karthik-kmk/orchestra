from typing import Literal, Annotated
from uuid import UUID
from pydantic import Field, AwareDatetime
from .registry import Object, Wire
from .events import DecimalString

type Counter = Annotated[str, Field(pattern="^[1-9][0-9]{0,18}$")]


class ClaimRequest(Wire):
    worker_session_id: UUID
    dispatch_generation: Counter


class ClaimResponse(Wire):
    attempt_id: UUID
    task_execution_id: UUID
    attempt_number: int
    fencing_token: Counter
    lease_expires_at: AwareDatetime
    deadline_at: AwareDatetime
    claim_proof: str = Field(repr=False, min_length=32)


class LeaseRenewRequest(Wire):
    worker_session_id: UUID
    fencing_token: Counter


class LeaseRenewResponse(Wire):
    attempt_id: UUID
    fencing_token: Counter
    lease_expires_at: AwareDatetime
    deadline_at: AwareDatetime
    status: Literal["RUNNING"] = "RUNNING"


type Level = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class LogEntry(Wire):
    sequence_number: DecimalString
    level: Level
    message: str = Field(max_length=8192)
    attributes: Object = Field(default_factory=dict)
    emitted_at: AwareDatetime


class Logs(LeaseRenewRequest):
    logs: list[LogEntry] = Field(max_length=100)


class LogResponse(Wire):
    accepted: int
    duplicates: int
    dropped: int


class ArtifactReference(Wire):
    artifact_id: UUID
    content_type: str = Field(
        pattern=r"^[a-zA-Z0-9.+-]+/[a-zA-Z0-9.+-]+$", max_length=200
    )
    size_bytes: DecimalString
    checksum_sha256: str = Field(pattern="^[a-f0-9]{64}$")


MAX_ARTIFACT = 8 * 1024 * 1024


def object_key(org: UUID, attempt: UUID, artifact: UUID) -> str:
    return f"{org}/{attempt}/{artifact}"
