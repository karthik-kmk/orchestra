from datetime import datetime
from typing import Literal, Annotated, Self
from uuid import UUID
from pydantic import (
    BaseModel,
    AwareDatetime,
    Field,
    StrictBool,
    StringConstraints,
    model_validator,
    field_validator,
    JsonValue,
)

Kind = Literal["ONCE", "CRON"]
Overlap = Literal["ALLOW", "SKIP", "QUEUE"]
Misfire = Literal["SKIP", "LATEST", "CATCH_UP"]
Name = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=150, pattern=r"^[^\x00]+$"
    ),
]
Zone = Annotated[Name, Field(max_length=80)]
Cap = Annotated[int, Field(strict=True, ge=1, le=100)]
State = Literal["QUEUED", "ACCEPTED", "SKIPPED"]


class Fields(BaseModel, extra="forbid"):
    @field_validator("run_at", mode="before", check_fields=False)
    @classmethod
    def timestamp(cls, v: object) -> object:
        if (
            v is not None
            and not isinstance(v, datetime)
            and (not isinstance(v, str) or "T" not in v)
        ):
            raise ValueError
        return v


class ScheduleCreate(Fields):
    id: UUID
    name: Name
    workflow_version_id: UUID
    schedule_type: Kind
    cron_expression: Name | None = None
    run_at: AwareDatetime | None = None
    timezone: Zone = "UTC"
    inputs: dict[str, JsonValue] = {}
    overlap_policy: Overlap
    misfire_policy: Misfire
    max_catch_up: Cap = 10
    enabled: StrictBool = True

    @model_validator(mode="after")
    def pair(self) -> Self:
        if (self.schedule_type == "ONCE") != (self.run_at is not None) or (
            self.schedule_type == "CRON"
        ) != (self.cron_expression is not None):
            raise ValueError
        return self


class SchedulePatch(Fields):
    name: Name | None = None
    workflow_version_id: UUID | None = None
    schedule_type: Kind | None = None
    cron_expression: Name | None = None
    run_at: AwareDatetime | None = None
    timezone: Zone | None = None
    inputs: dict[str, JsonValue] | None = None
    overlap_policy: Overlap | None = None
    misfire_policy: Misfire | None = None
    max_catch_up: Cap | None = None
    enabled: StrictBool | None = None

    @model_validator(mode="after")
    def check(self) -> Self:
        if not self.model_fields_set or any(
            getattr(self, k) is None
            for k in self.model_fields_set - {"cron_expression", "run_at"}
        ):
            raise ValueError
        return self


class Schedule(ScheduleCreate):
    created_by: UUID
    revision: str
    next_run_at: AwareDatetime | None
    last_scheduled_at: AwareDatetime | None
    created_at: AwareDatetime
    updated_at: AwareDatetime
    archived_at: AwareDatetime | None


class Occurrence(BaseModel):
    id: UUID
    schedule_id: UUID
    scheduled_at: AwareDatetime
    workflow_version_id: UUID
    schedule_revision: str
    execution_id: UUID
    status: State
    reason: str | None
    created_at: AwareDatetime
    accepted_at: AwareDatetime | None


class Actor(BaseModel, extra="forbid"):
    actor_user_id: UUID
    organization_id: UUID


class Mutation[T](Actor):
    body: T
