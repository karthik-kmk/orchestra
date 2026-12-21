from typing import Annotated, Literal
from uuid import UUID
from fastapi import APIRouter, Header, Response, Query, Path
import yaml
from orchestra_contracts.registry import canonical
from ..dependencies import Editor, Reader
from ...schemas.workflow import (
    Create,
    Import,
    Search,
    WorkflowView,
    Patch,
    DraftView,
    DraftPut,
    Result,
    Validate,
    VersionView,
    Summary,
    Clone,
)
from ...schemas.identity import Page, Write, Listing
from ...services.workflows import WorkflowService, view
from ...engine.documents import parse

router = APIRouter(prefix="/workflows", tags=["Workflows"])
Match = Annotated[str | None, Header(alias="If-Match")]


@router.post("", status_code=201)
async def create(ctx: Editor, data: Create, response: Response) -> WorkflowView:
    w = await WorkflowService(ctx).create(data)
    response.headers["Location"] = f"/api/v1/workflows/{w.id}"
    return w


@router.post("/import", status_code=201)
async def load(ctx: Editor, data: Import, response: Response) -> WorkflowView:
    graph = parse(data)
    return await create(
        ctx, Create(name=data.name or graph.name, definition=graph), response
    )


@router.get("")
async def listing(ctx: Reader, f: Annotated[Search, Query()]) -> Page[WorkflowView]:
    return await WorkflowService(ctx).listing(f)


@router.get("/{id}")
async def get(id: UUID, ctx: Reader) -> WorkflowView:
    service = WorkflowService(ctx)
    return view(await service.get(id), await service.repo.latest(id))


@router.patch("/{id}")
async def patch(id: UUID, ctx: Editor, data: Patch) -> WorkflowView:
    return await WorkflowService(ctx).update(id, data)


@router.get("/{id}/draft")
async def draft(id: UUID, ctx: Reader, response: Response) -> DraftView:
    row = await WorkflowService(ctx).draft(id)
    response.headers["ETag"] = f'"{row.revision}"'
    return DraftView.model_validate(row)


@router.put("/{id}/draft")
async def put(
    id: UUID, ctx: Editor, response: Response, data: DraftPut, etag: Match = None
) -> DraftView:
    row = await WorkflowService(ctx).put(id, etag, data)
    response.headers["ETag"] = f'"{row.revision}"'
    return DraftView.model_validate(row)


@router.post("/{id}/validation")
async def validate(id: UUID, ctx: Editor, data: Validate) -> Result:
    return await WorkflowService(ctx).check(id, data.definition)


@router.post("/{id}/versions", status_code=201, response_model_exclude_none=True)
async def publish(
    id: UUID, ctx: Editor, response: Response, data: Write, etag: Match = None
) -> VersionView:
    result = await WorkflowService(ctx).publish(id, etag)
    response.headers["Location"] = f"/api/v1/workflows/{id}/versions/{result.version}"
    return result


@router.get("/{id}/versions")
async def versions(
    id: UUID, ctx: Reader, f: Annotated[Listing, Query()]
) -> Page[Summary]:
    return await WorkflowService(ctx).versions(id, f)


@router.get("/{id}/versions/{version}", response_model_exclude_none=True)
async def version(
    id: UUID, version: Annotated[int, Path(ge=1, le=2147483647)], ctx: Reader
) -> VersionView:
    return VersionView.model_validate(await WorkflowService(ctx).version(id, version))


@router.post("/{id}/clone", status_code=201)
async def clone(id: UUID, ctx: Editor, data: Clone, response: Response) -> WorkflowView:
    service = WorkflowService(ctx)
    w = await service.get(id)
    src = await service.source(id, data.version)
    return await create(
        ctx,
        Create.model_validate(
            dict(
                name=data.name,
                description=w.description,
                definition=src.definition,
                editor_layout=src.editor_layout,
            )
        ),
        response,
    )


@router.post("/{id}/archive")
async def archive(id: UUID, ctx: Editor, data: Write) -> WorkflowView:
    return await WorkflowService(ctx).update(id, None)


@router.get("/{id}/export")
async def export(
    id: UUID,
    ctx: Reader,
    format: Literal["json", "yaml"] = "json",
    version: Annotated[int | None, Query(ge=1, le=2147483647)] = None,
) -> Response:
    src = await WorkflowService(ctx).source(id, version)
    content = (
        canonical(src.definition)
        if format == "json"
        else yaml.safe_dump(src.definition, sort_keys=True, allow_unicode=True).encode()
    )
    return Response(
        content,
        media_type=f"application/{format}",
        headers={"Content-Disposition": f'attachment; filename="{id}.{format}"'},
    )
