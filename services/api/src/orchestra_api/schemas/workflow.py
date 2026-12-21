from typing import Annotated, Literal, Self
from uuid import UUID
from datetime import datetime
from pydantic import Field, model_validator, BeforeValidator
from orchestra_contracts.registry import Wire, Object, bounded, canonical
from .identity import Name, Listing, Read

type NodeId = Annotated[str, Field(min_length=1, max_length=150)]


class Retry(Wire):
    max_attempts: int = Field(strict=True, ge=1, le=100)
    initial_delay_seconds: int = Field(strict=True, ge=0)
    max_delay_seconds: int = Field(strict=True, le=86400)
    backoff: Literal["exponential"]
    jitter: bool = Field(strict=True)


class Node(Wire):
    id: NodeId
    type: str = Field(max_length=200)
    task_version: str = Field(max_length=80)
    depends_on: list[NodeId] = Field(default_factory=list, max_length=500)
    inputs: Object = Field(default_factory=dict)
    condition: Object | None = None
    timeout_seconds: int | None = Field(default=None, strict=True)
    priority: int | None = Field(default=None, strict=True)
    retry: Retry | None = None


class Edge(Wire):
    source: str = Field(alias="from")
    to: str
    condition: Object


class Graph(Wire):
    name: Name
    parameters_schema: Object = Field(
        default_factory=lambda: {"type": "object", "properties": {}}
    )
    tasks: list[Node] = Field(max_length=500)
    edges: list[Edge] = Field(default_factory=list, max_length=4000)

    @model_validator(mode="before")
    @classmethod
    def limits(cls, data: object) -> object:
        bounded(data)
        if len(canonical(data)) > 524288:
            raise ValueError("Definition too large")
        return data

    def document(self) -> Object:
        return self.model_dump(by_alias=True, exclude_none=True)


class Position(Wire):
    x: float = Field(strict=True)
    y: float = Field(strict=True)


class DraftPut(Wire):
    definition: Graph
    editor_layout: dict[str, Position] = Field(default_factory=dict, max_length=500)


class Create(Wire):
    name: Name
    description: str = Field(default="", max_length=10000)
    definition: Graph | None = None
    editor_layout: dict[str, Position] = Field(default_factory=dict, max_length=500)


class Patch(Wire):
    name: Name | None = None
    description: str | None = Field(default=None, max_length=10000)

    @model_validator(mode="after")
    def changes(self) -> Self:
        if not self.model_fields_set or any(
            getattr(self, k) is None for k in self.model_fields_set
        ):
            raise ValueError("Provide a change")
        return self


class Clone(Wire):
    name: Name
    version: int | None = Field(None, strict=True, ge=1)


class Import(Wire):
    format: Literal["yaml", "json"]
    content: str
    name: Name | None = None


class Validate(Wire):
    definition: Object | None = None


class Issue(Wire):
    path: str
    code: str
    message: str


class Result(Wire):
    valid: bool = True
    errors: list[Issue] = Field(default_factory=list)
    warnings: list[Issue] = Field(default_factory=list)


class Search(Listing):
    search: str | None = Field(None, max_length=200)
    archived: bool | None = None


class WorkflowView(Read):
    id: UUID
    name: str
    description: str
    created_by: UUID
    created_at: datetime
    updated_at: datetime
    archived_at: datetime | None
    latest_version: int | None = None


class DraftView(Read):
    workflow_id: UUID
    definition: Object
    editor_layout: Object
    revision: Annotated[str, BeforeValidator(str)]
    updated_by: UUID
    updated_at: datetime


class Summary(Read):
    id: UUID
    workflow_id: UUID
    version: int
    published_at: datetime
    published_by: UUID


class VersionView(Summary):
    definition: Graph
    editor_layout: Object
    definition_hash: Annotated[str, BeforeValidator(bytes.hex)]
