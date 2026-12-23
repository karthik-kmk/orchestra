from orchestra_common import telemetry
from hashlib import sha256
from uuid import UUID, uuid4
from fastapi import HTTPException
from jsonschema import Draft202012Validator
from pydantic import BaseModel
from orchestra_common.messaging import enqueue
from orchestra_contracts.events import event, Start, Cancel, COMMANDS, counts
from orchestra_contracts.registry import canonical, bounded
from ..repositories.execution import Executions
from ..security import Cursor, now
from ..schemas.identity import Page
from ..schemas.execution import (
    Accepted,
    Action,
    Execution,
    Task,
    Tasks,
    Runs,
    Attempts,
    Events,
    Create,
    Rerun,
)
from .user_service import Administration


class Submission:
    def __init__(self, ctx: Administration):
        self.ctx = ctx
        assert ctx.actor
        self.user = ctx.actor.id
        self.org = ctx.org
        self.repo = Executions(ctx.db)

    async def command(self, kind: str, run: UUID, payload: BaseModel) -> None:
        req = self.ctx.req
        message = event(
            kind,
            self.org,
            run,
            payload,
            producer="api",
            correlation_id=UUID(req.state.request_id),
        )
        await enqueue(self.repo, "api", COMMANDS, run, message)
        self.ctx.audit(self.org, kind, "execution", run)

    async def submit(
        self, key: str, data: Create | Rerun, original: UUID | None = None
    ) -> Accepted:
        if not key.strip():
            raise HTTPException(422, "VALIDATION_ERROR")
        try:
            bounded(data.inputs)
            inputs = canonical(data.inputs)
            if b"\\u0000" in inputs:
                raise ValueError
            if len(inputs) > 65536:
                raise HTTPException(413, "PAYLOAD_TOO_LARGE")
            digest = sha256(
                canonical(
                    [
                        str(original),
                        data.model_dump(
                            mode="json", exclude_unset=isinstance(data, Rerun)
                        ),
                    ]
                )
            ).digest()
        except ValueError:
            raise HTTPException(422, "VALIDATION_ERROR") from None
        prior = await self.repo.source(self.org, self.user, key)
        if not prior:
            if isinstance(data, Create):
                version = data.workflow_version_id
            else:
                assert original
                old = await self.get(original)
                version = old.workflow_version_id
                if "inputs" not in data.model_fields_set:
                    inputs = canonical(old.inputs)
                    data = Rerun(inputs=old.inputs)
            doc = await self.repo.definition(self.org, version)
            if not doc:
                raise HTTPException(404, "RESOURCE_NOT_FOUND")
            if doc["archived_at"]:
                raise HTTPException(409, "INVALID_STATE")
            if not Draft202012Validator(
                doc["definition"]["parameters_schema"]
            ).is_valid(data.inputs):
                raise HTTPException(422, "VALIDATION_ERROR")
            run = uuid4()
            row = await self.repo.insert(
                org=self.org,
                user=self.user,
                version=version,
                run=run,
                key=key,
                digest=digest,
                inputs=inputs.decode(),
            )
            if row:
                await self.command(
                    "workflow.start",
                    run,
                    Start(
                        workflow_version_id=version,
                        source_id=run,
                        triggered_by=self.user,
                        trigger_type="API",
                        inputs=data.inputs,
                    ),
                )
                telemetry.transition(self.ctx.db, "submission", "accepted")
                return Accepted(**row)
            prior = await self.repo.source(self.org, self.user, key)
        if not prior or prior["request_hash"] != digest:
            raise HTTPException(409, "IDEMPOTENCY_CONFLICT")
        return Accepted(**prior)

    async def cancel(self, run: UUID, reason: str | None) -> Action | Execution:
        current = await self.get(run)
        if current.status in ("CANCELLED", "CANCELLING"):
            return current
        if current.status in ("SUCCEEDED", "FAILED"):
            raise HTTPException(409, "INVALID_STATE")
        await self.command(
            "workflow.cancel", run, Cancel(requested_by=self.user, reason=reason)
        )

        return Action(resource_id=run, accepted_at=now())

    async def get(self, run: UUID) -> Execution:
        rows = await self.repo.read(self.org, run, None, Runs(), [])
        if not rows:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        return Execution(**rows[0], counts=counts(rows[0]["states"]))

    async def task(self, run: UUID, task: UUID) -> Task:
        rows = await self.repo.read(self.org, run, task, Tasks(), [], True)
        if not rows:
            raise HTTPException(404, "RESOURCE_NOT_FOUND")
        return Task(**(rows[0] | {"state_version": str(rows[0]["state_version"])}))

    async def page[T: BaseModel](
        self,
        model: type[T],
        f: Runs | Tasks | Events | Attempts,
        run: UUID | None = None,
        task: UUID | None = None,
    ) -> Page[T]:
        if isinstance(f, Events):
            task = f.task_id
        if run and task:
            await self.task(run, task)
        elif run:
            await self.get(run)
        cursor = Cursor(self.ctx.settings, task or run or self.org, f)
        rows = await self.repo.read(self.org, run, task, f, cursor.key)
        more = len(rows) > f.limit
        items = []
        for row in rows[: f.limit]:
            if isinstance(f, Runs):
                row["counts"] = counts(row["states"])
            if isinstance(f, Events):
                row["details"].pop("_trace", None)
            for name in ("state_version", "dispatch_generation", "id"):
                if name in row:
                    row[name] = str(row[name])
            items.append(model.model_validate(row))
        token = None
        if more:
            last = rows[f.limit - 1]
            token = cursor.encode(
                (last.get("created_at") or last["dispatched_at"]).isoformat(),
                int(last["id"]) if isinstance(f, Events) else UUID(last["id"]),
            )
        return Page(items=items, has_more=more, next_cursor=token)
