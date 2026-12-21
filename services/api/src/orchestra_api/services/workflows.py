from hashlib import sha256
from uuid import UUID, uuid4
from fastapi import HTTPException
from pydantic import ValidationError
from orchestra_contracts.registry import canonical, Object
from ..models.catalog import Workflow, Draft, Published
from ..repositories.workflow import Workflows
from ..repositories.catalog import Catalog
from ..schemas.identity import Page, Listing
from ..schemas.workflow import (
    Graph,
    Create,
    Patch,
    DraftPut,
    WorkflowView,
    Search,
    VersionView,
    Summary,
    Result,
    Issue,
)
from ..security import now, Cursor
from ..engine.graph import Validation
from .user_service import Administration


def view(w: Workflow, latest: int | None) -> WorkflowView:
    result = WorkflowView.model_validate(w)
    result.latest_version = latest
    return result


class WorkflowService:
    def __init__(self, ctx: Administration):
        self.ctx = ctx
        assert ctx.actor
        self.user = ctx.actor.id
        self.repo = Workflows(ctx.db, ctx.org)

    async def get(self, id: UUID, lock: bool = False) -> Workflow:
        w = await self.repo.workflow(id, lock)
        if not w:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        if lock and w.archived_at:
            raise HTTPException(409, "INVALID_STATE")
        return w

    async def create(self, data: Create) -> WorkflowView:
        graph = data.definition or Graph(name=data.name, tasks=[])
        w = Workflow(
            id=uuid4(),
            organization_id=self.ctx.org,
            name=data.name,
            description=data.description,
            created_by=self.user,
        )
        self.ctx.db.add(w)
        await self.ctx.db.flush()
        self.ctx.db.add(
            Draft(
                organization_id=self.ctx.org,
                workflow_id=w.id,
                definition=graph.document(),
                editor_layout=data.model_dump()["editor_layout"],
                updated_by=self.user,
            )
        )
        self.ctx.audit(self.ctx.org, "workflow.create", "workflow", w.id)
        return view(w, None)

    async def update(self, id: UUID, data: Patch | None) -> WorkflowView:
        w = await self.get(id, True)
        if data:
            for k, v in data.model_dump(exclude_unset=True).items():
                setattr(w, k, v)
        else:
            w.archived_at = now()
        w.updated_at = now()
        self.ctx.audit(
            self.ctx.org,
            "workflow.update" if data else "workflow.archive",
            "workflow",
            id,
        )
        return view(w, await self.repo.latest(id))

    async def listing(self, f: Search) -> Page[WorkflowView]:
        cursor = Cursor(self.ctx.settings, self.ctx.org, f)
        rows = await self.repo.listing(f, cursor.key)
        more = len(rows) > f.limit
        last = rows[f.limit - 1][0] if more else None
        return Page(
            items=[view(w, v) for w, v in rows[: f.limit]],
            has_more=more,
            next_cursor=cursor.encode(last.name, last.id) if last else None,
        )

    async def draft(
        self, id: UUID, write: bool = False, etag: str | None = None
    ) -> Draft:
        w = await self.get(id, write)
        d = await self.repo.draft(id, write)
        if not d:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        if write:
            if etag is None:
                raise HTTPException(428, "PRECONDITION_REQUIRED")
            if etag != f'"{d.revision}"':
                raise HTTPException(412, "REVISION_MISMATCH")
            w.updated_at = d.updated_at = now()
            d.revision += 1
            d.updated_by = self.user
        return d

    async def put(self, id: UUID, etag: str | None, data: DraftPut) -> Draft:
        d = await self.draft(id, True, etag)
        d.definition = data.definition.document()
        d.editor_layout = data.model_dump()["editor_layout"]
        return d

    async def validate(self, graph: Graph) -> Result:
        pairs = {(n.type, n.task_version) for n in graph.tasks}
        contracts = await Catalog(self.ctx.db, self.ctx.org).versions(pairs=pairs)
        settings = self.ctx.settings
        return Validation(
            graph,
            contracts,
            node_limit=settings.workflow_node_limit,
            edge_limit=settings.workflow_edge_limit,
            attempt_limit=settings.retry_attempt_limit,
            timeout_limit=settings.timeout_limit,
        ).run()

    async def check(self, id: UUID, definition: Object | None) -> Result:
        d = await self.draft(id)
        try:
            graph = Graph.model_validate(
                d.definition if definition is None else definition
            )
        except ValidationError as exc:
            return Result(
                valid=False,
                errors=[
                    Issue(
                        path=".".join(
                            map(
                                str,
                                e["loc"][:-1]
                                if e["type"] == "extra_forbidden"
                                else e["loc"],
                            )
                        )
                        or "definition",
                        code="INVALID_FIELD",
                        message="Invalid definition field",
                    )
                    for e in exc.errors()[:50]
                ],
            )
        return await self.validate(graph)

    async def publish(self, id: UUID, etag: str | None) -> VersionView:
        d = await self.draft(id, True, etag)
        graph = Graph.model_validate(d.definition)
        result = await self.validate(graph)
        if not result.valid:
            raise HTTPException(422, detail=[e.model_dump() for e in result.errors])
        number = (await self.repo.latest(id) or 0) + 1
        document = graph.document()
        v = Published(
            id=uuid4(),
            organization_id=self.ctx.org,
            workflow_id=id,
            version=number,
            definition=document,
            editor_layout=d.editor_layout,
            definition_hash=sha256(canonical(document)).digest(),
            published_by=self.user,
        )
        self.ctx.db.add(v)
        await self.ctx.db.flush()
        self.ctx.audit(self.ctx.org, "workflow.publish", "workflow_version", v.id)
        return VersionView.model_validate(v)

    async def versions(self, id: UUID, f: Listing) -> Page[Summary]:
        await self.get(id)
        cursor = Cursor(self.ctx.settings, id, f)
        rows = await self.repo.versions(id, f.limit, cursor.key)
        more = len(rows) > f.limit
        last = rows[f.limit - 1] if more else None
        return Page(
            items=[Summary.model_validate(v) for v in rows[: f.limit]],
            has_more=more,
            next_cursor=cursor.encode(str(last.version), last.id) if last else None,
        )

    async def version(self, id: UUID, number: int) -> Published:
        rows = await self.repo.versions(id, 1, [], number)
        if not rows:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        return rows[0]

    async def source(self, id: UUID, number: int | None) -> Draft | Published:
        return (
            await self.draft(id) if number is None else await self.version(id, number)
        )
