from datetime import datetime
from uuid import UUID
from typing import Any
from orchestra_common.sql import Queries, Row
from ..schemas.execution import Runs, Tasks, Events, Attempts

RUNS = """select r.id,r.organization_id,r.workflow_version_id,v.workflow_id,
 r.requested_by triggered_by,r.trigger_type::text trigger_type,r.inputs,r.accepted_at created_at,
 coalesce(e.status::text,'PENDING') status,coalesce(e.state_version,0)::text state_version,
 e.started_at,e.completed_at,e.failure_reason,
 array(select t.status::text from execution.task_executions t where t.workflow_execution_id=r.id) states
 from workflow.execution_requests r join workflow.workflow_versions v on v.id=r.workflow_version_id
 left join execution.workflow_executions e on e.id=r.id and e.organization_id=r.organization_id
 union all select o.execution_id,o.organization_id,o.workflow_version_id,v.workflow_id,null::uuid,'SCHEDULE',o.inputs,o.accepted_at,
 coalesce(e.status::text,'PENDING'),coalesce(e.state_version,0)::text,e.started_at,e.completed_at,e.failure_reason,
 array(select t.status::text from execution.task_executions t where t.workflow_execution_id=o.execution_id)
 from scheduling.schedule_occurrences o join workflow.workflow_versions v on v.id=o.workflow_version_id
 left join execution.workflow_executions e on e.id=o.execution_id and e.organization_id=o.organization_id where o.status='ACCEPTED'"""


class Executions(Queries):
    async def progress(self, org: UUID, run: UUID) -> Row:
        # The accepted request was scoped and checked before opening the stream.
        row = await self.one(
            """select status,state_version::text state_version
            from execution.workflow_executions where organization_id=:org and id=:run""",
            org=org,
            run=run,
        )
        return row or {"status": "PENDING", "state_version": "0"}

    async def notifications(self, org: UUID, run: UUID) -> list[Row]:
        return await self.rows(
            """select id,status,state_version::text state_version,next_retry_at
            from execution.task_executions where organization_id=:org and workflow_execution_id=:run limit 500""",
            org=org,
            run=run,
        )

    async def source(self, org: UUID, user: UUID, key: str) -> Row | None:
        return await self.one(
            """select id,accepted_at,request_hash from workflow.execution_requests where organization_id=:org and requested_by=:user and idempotency_key=:key""",
            org=org,
            user=user,
            key=key,
        )

    async def definition(self, org: UUID, version: UUID) -> Row | None:
        return await self.one(
            """select v.definition,w.archived_at from workflow.workflow_versions v join workflow.workflows w on w.id=v.workflow_id where v.organization_id=:org and v.id=:version for share of w""",
            org=org,
            version=version,
        )

    async def insert(self, **params: Any) -> Row | None:
        return await self.one(
            """insert into workflow.execution_requests(organization_id,id,workflow_version_id,requested_by,trigger_type,idempotency_key,request_hash,inputs)
    values(:org,:run,:version,:user,'API',:key,:digest,cast(:inputs as jsonb)) on conflict(organization_id,requested_by,idempotency_key) do nothing returning id,accepted_at""",
            **params,
        )

    async def read(
        self,
        org: UUID,
        run: UUID | None,
        task: UUID | None,
        f: Runs | Tasks | Attempts | Events,
        key: list[str],
        single: bool = False,
    ) -> list[Row]:
        params: Row = {"org": org, "run": run, "task": task, "limit": f.limit + 1}
        conditions = ["organization_id=:org"]
        date = "created_at"
        if isinstance(f, Runs):
            table = f"({RUNS}) runs"
            if run:
                conditions.append("id=:run")
        elif isinstance(f, Attempts):
            table = "execution.task_attempts"
            conditions.append("task_execution_id=:task")
            date = "dispatched_at"
        else:
            table = (
                "execution.execution_state_events"
                if isinstance(f, Events)
                else "execution.task_executions"
            )
            conditions.append("workflow_execution_id=:run")
            if single:
                conditions.append("id=:task")
        for field, value in f.model_dump(
            exclude_none=True, exclude={"cursor", "limit"}
        ).items():
            col = {
                "since": "created_at >=",
                "to": "created_at <=",
                "type": "event_type =",
                "task_id": "task_execution_id =",
            }.get(field, field + " =")
            conditions.append(col + " :filter_" + field)
            params["filter_" + field] = value
        order = f"{date} desc,id desc"
        if key:
            conditions.append(f"({date},id)<(:stamp,:last)")
            params.update(
                stamp=datetime.fromisoformat(key[0]),
                last=int(key[1]) if isinstance(f, Events) else UUID(key[1]),
            )
        return await self.rows(
            f"select * from {table} where {' and '.join(conditions)} order by {order} limit :limit",
            **params,
        )
