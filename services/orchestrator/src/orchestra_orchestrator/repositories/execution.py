from datetime import datetime
from uuid import UUID, uuid4
import json
from orchestra_common.sql import Queries, Row
from orchestra_contracts.events import Envelope
from sqlalchemy.ext.asyncio import AsyncSession


class RecoveryConflict(RuntimeError):
    pass


class Store(Queries):
    def __init__(self, db: AsyncSession, org: UUID, run: UUID):
        super().__init__(db)
        self.org = org
        self.run = run

    async def trace_context(self, task: UUID | None) -> Row:
        event = await self.one(
            """select details->'_trace' as context
          from execution.execution_state_events
          where organization_id=:org and workflow_execution_id=:run
            and task_execution_id is not distinct from cast(:task as uuid)
            and details ? '_trace' order by id desc limit 1""",
            org=self.org,
            run=self.run,
            task=task,
        )
        return dict(event["context"]) if event else {}

    async def receive(
        self, e: Envelope, group: str, topic: str, partition: int, offset: int
    ) -> bool:
        return bool(
            await self.one(
                """insert into messaging.orchestrator_processed_events(organization_id,consumer_name,event_id,event_type,source_topic,source_partition,source_offset)
    values(:org,:group,:id,:kind,:topic,:partition,:offset) on conflict do nothing returning event_id""",
                org=self.org,
                group=group,
                id=e.event_id,
                kind=e.event_type,
                topic=topic,
                partition=partition,
                offset=offset,
            )
        )

    async def source(self) -> Row | None:
        return await self.one(
            """select r.id source_id,r.requested_by triggered_by,r.trigger_type::text trigger_type,r.inputs,r.workflow_version_id,r.accepted_at
    from workflow.execution_requests r where organization_id=:org and id=:run
 union all select source_id,null::uuid,'SCHEDULE',inputs,workflow_version_id,accepted_at from scheduling.accepted_sources where organization_id=:org and id=:run""",
            org=self.org,
            run=self.run,
        )

    async def now(self) -> datetime:
        row = await self.one("select clock_timestamp() stamp")
        assert row
        stamp: datetime = row["stamp"]
        return stamp

    async def correct_remaining(self, task: Row, count: int) -> None:
        row = await self.one(
            """update execution.task_executions
            set unresolved_dependencies=:remaining,state_version=state_version+1
            where id=:id and status='PENDING' and state_version=:version
            returning state_version,unresolved_dependencies""",
            remaining=count,
            id=task["id"],
            version=task["state_version"],
        )
        if not row:
            raise RecoveryConflict("Dependency count conflict")
        task.update(row)

    async def cancelled(self) -> bool:
        return bool(
            await self.one(
                """select 1 from messaging.cancel_requests
            where organization_id=:org and execution_key=:key limit 1""",
                org=self.org,
                key=str(self.run),
            )
        )

    async def initialize(self) -> bool:
        return bool(
            await self.one(
                """insert into execution.workflow_executions(organization_id,id,workflow_version_id,triggered_by,trigger_type,inputs,created_at)
    select organization_id,id,workflow_version_id,requested_by,trigger_type::text::execution.trigger_type,inputs,accepted_at from workflow.execution_requests where id=:run and organization_id=:org
    union all select organization_id,id,workflow_version_id,null::uuid,'SCHEDULE'::execution.trigger_type,inputs,accepted_at from scheduling.accepted_sources where id=:run and organization_id=:org
    on conflict(id) do nothing returning id""",
                org=self.org,
                run=self.run,
            )
        )

    async def lock(self, skip: bool = False) -> Row | None:
        return await self.one(
            """select e.*,v.definition from execution.workflow_executions e join workflow.workflow_versions v on e.workflow_version_id=v.id
    where e.id=:run and e.organization_id=:org for update of e """
            + ("skip locked" if skip else ""),
            run=self.run,
            org=self.org,
        )

    async def populate(self, definition: Row) -> None:
        nodes = {n["id"]: n | {"uuid": str(uuid4())} for n in definition["tasks"]}
        rows = await self.rows(
            """insert into execution.task_executions(organization_id,id,workflow_execution_id,node_id,task_version_id,priority,unresolved_dependencies,max_attempts,timeout_seconds,retry_policy)
    select :org,cast(n->>'uuid' as uuid),:run,n->>'id',v.id,cast(n->>'priority' as integer),jsonb_array_length(n->'depends_on'),cast(n->'retry'->>'max_attempts' as integer),cast(n->>'timeout_seconds' as integer),n->'retry'
    from jsonb_array_elements(cast(:nodes as jsonb)) n join registry.task_definitions d on d.name=n->>'type' and d.organization_id=:org join registry.task_versions v on v.task_definition_id=d.id and v.version=n->>'task_version' returning id""",
            org=self.org,
            run=self.run,
            nodes=json.dumps(list(nodes.values())),
        )
        if len(rows) != len(nodes):
            raise RuntimeError("Missing published contract")
        conditions = {(e["from"], e["to"]): e["condition"] for e in definition["edges"]}
        edges = [
            dict(
                up=nodes[parent]["uuid"],
                down=n["uuid"],
                condition=conditions.get((parent, n["id"])),
            )
            for n in nodes.values()
            for parent in n["depends_on"]
        ]
        await self.execute(
            """insert into execution.task_dependencies(organization_id,workflow_execution_id,upstream_task_id,downstream_task_id,condition)
    select :org,:run,up,down,condition from jsonb_to_recordset(cast(:edges as jsonb)) as e(up uuid,down uuid,condition jsonb)""",
            org=self.org,
            run=self.run,
            edges=json.dumps(edges),
        )

    async def tasks(self) -> list[Row]:
        return await self.rows(
            """select t.*,v.input_schema,v.output_schema,v.version,d.name from execution.task_executions t join registry.task_versions v on v.id=t.task_version_id join registry.task_definitions d on d.id=v.task_definition_id where t.workflow_execution_id=:run order by t.id for update of t""",
            run=self.run,
        )

    async def dependencies(self) -> list[Row]:
        return await self.rows(
            "select * from execution.task_dependencies where workflow_execution_id=:run order by upstream_task_id,downstream_task_id for update",
            run=self.run,
        )

    async def condition_error(self, task: Row) -> None:
        await self.execute(
            "update execution.task_executions set wait_reason='CONDITION_ERROR' where id=:id",
            id=task["id"],
        )
        task["wait_reason"] = "CONDITION_ERROR"

    async def resolve(self, edge: Row, state: str) -> None:
        row = await self.one(
            """with changed as (update execution.task_dependencies set resolution=:state,resolved_at=clock_timestamp() where workflow_execution_id=:run and upstream_task_id=:up and downstream_task_id=:down and resolution='UNRESOLVED' returning downstream_task_id)
    update execution.task_executions t set unresolved_dependencies=unresolved_dependencies-1 from changed where t.id=changed.downstream_task_id returning t.id""",
            run=self.run,
            state=state,
            up=edge["upstream_task_id"],
            down=edge["downstream_task_id"],
        )
        if not row:
            raise RuntimeError("Edge already resolved")

    async def transition(self, entity: str, row: Row, new: str, changes: Row) -> Row:
        fields = ["status=:new", "state_version=state_version+1"]
        params: Row = {}
        for name, value in changes.items():
            if name in ("resolved_inputs", "error_details", "output"):
                fields.append(f"{name}=cast(:{name} as jsonb)")
                params[name] = json.dumps(value)
            elif name in (
                "attempt_count",
                "fencing_counter",
                "dispatch_generation",
                "wait_reason",
                "next_retry_at",
                "failure_reason",
            ):
                fields.append(f"{name}=:{name}")
                params[name] = value
            else:
                raise ValueError(name)
        if new in ("SUCCEEDED", "FAILED", "CANCELLED", "SKIPPED"):
            fields.append("completed_at=clock_timestamp()")
        if new == "RUNNING":
            fields.append("started_at=coalesce(started_at,clock_timestamp())")
        changed = await self.one(
            f"""update execution.{entity}_executions set {",".join(fields)}
      where id=:id and status=:old and state_version=:version returning *,clock_timestamp() transitioned""",
            new=new,
            id=row["id"],
            old=row["status"],
            version=row["state_version"],
            **params,
        )
        if not changed:
            raise RuntimeError("Transition conflict")
        return changed

    async def history(self, **params: object) -> None:
        await self.execute(
            """insert into execution.execution_state_events(organization_id,workflow_execution_id,task_execution_id,task_attempt_id,event_type,source_event_id,entity_state_version,old_state,new_state,details,created_at)
    values(:org,:run,:task,:attempt,:kind,:source,:version,:old,:new,cast(:details as jsonb),:stamp)""",
            org=self.org,
            run=self.run,
            **params,
        )

    async def current(self, task: Row) -> Row | None:
        return await self.one(
            """select * from execution.task_attempts where task_execution_id=:task and dispatch_generation=:gen and status=:status for update""",
            task=task["id"],
            gen=task["dispatch_generation"],
            status=task["status"],
        )

    async def complete(
        self, attempt: Row, state: str, result: object = None, error: str | None = None
    ) -> None:
        changed = await self.one(
            """update execution.task_attempts set status=:new,completed_at=clock_timestamp(),result=cast(:data as jsonb),error_code=:error where id=:id and status=:old returning id""",
            id=attempt["id"],
            old=attempt["status"],
            new=state,
            data=json.dumps(result),
            error=error,
        )
        if not changed:
            raise RuntimeError("Attempt conflict")

    async def release(self, attempt: Row) -> Row | None:
        await self.one(
            "select task_attempt_id from execution.task_leases where task_attempt_id=:id for update",
            id=attempt["id"],
        )
        return await self.one(
            """delete from execution.task_leases l using registry.worker_sessions s where l.task_attempt_id=:id and s.id=l.worker_session_id and s.ended_at is null and s.status in ('ONLINE','DRAINING') and s.heartbeat_expires_at>clock_timestamp() and l.expires_at>clock_timestamp() and :deadline>clock_timestamp() returning clock_timestamp() stamp""",
            id=attempt["id"],
            deadline=attempt["deadline_at"],
        )
