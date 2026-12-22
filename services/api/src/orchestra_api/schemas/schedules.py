from uuid import UUID
from pydantic import AwareDatetime, Field
from orchestra_contracts.schedules import Kind, State
from .identity import Listing


class Filters(Listing):
    enabled: bool | None = None
    workflow_version_id: UUID | None = None
    schedule_type: Kind | None = None
    archived: bool | None = None


class History(Listing):
    status: State | None = None
    start: AwareDatetime | None = Field(None, alias="from")
    to: AwareDatetime | None = None
