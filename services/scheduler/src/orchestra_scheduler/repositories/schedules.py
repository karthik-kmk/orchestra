from uuid import UUID
from datetime import datetime
from orchestra_common.sql import Queries, Row

ACTIVE = """exists(select 1 from scheduling.schedule_occurrences o left join execution.workflow_executions e
on e.id=o.execution_id and e.organization_id=o.organization_id where o.schedule_id=s.id and o.status='ACCEPTED'
and (e.id is null or e.status not in ('SUCCEEDED','FAILED','CANCELLED')))"""


class Store(Queries):
    async def now(self) -> datetime:
        r = await self.one("select clock_timestamp() stamp")
        assert r
        stamp: datetime = r["stamp"]
        return stamp

    async def lock(self, id: UUID, org: UUID) -> Row | None:
        return await self.one(
            "select * from scheduling.schedules where id=:id and organization_id=:org for update",
            id=id,
            org=org,
        )

    async def candidates(self, n: int) -> list[Row]:
        return await self.rows(
            f"""(select id,organization_id from scheduling.schedules where enabled and archived_at is null
        and next_run_at<=statement_timestamp() order by next_run_at,id limit :n)
        union all (select s.id,s.organization_id from scheduling.schedules s where enabled and archived_at is null
        and exists(select from scheduling.schedule_occurrences o where o.schedule_id=s.id and status='QUEUED')
        and not {ACTIVE} order by s.id limit :n)""",
            n=n,
        )

    async def active(self, id: UUID) -> bool:
        return bool(
            await self.one(
                f"select 1 from scheduling.schedules s where id=:id and {ACTIVE}", id=id
            )
        )

    async def release(self, id: UUID) -> Row | None:
        return await self.one(
            """update scheduling.schedule_occurrences set status='ACCEPTED',accepted_at=clock_timestamp(),reason=null
        where id=(select id from scheduling.schedule_occurrences where schedule_id=:id and status='QUEUED' order by scheduled_at limit 1)
        and status='QUEUED' returning *""",
            id=id,
        )

    async def record(self, data: Row) -> Row | None:
        return await self.one(
            """insert into scheduling.schedule_occurrences
        (organization_id,id,schedule_id,scheduled_at,workflow_version_id,inputs,schedule_revision,execution_id,status,reason,accepted_at,created_at)
        values(:organization_id,:id,:schedule_id,:scheduled_at,:workflow_version_id,cast(:inputs as jsonb),:schedule_revision,:execution_id,:status,:reason,case when cast(:accepted as boolean) then clock_timestamp() end,statement_timestamp())
        on conflict(schedule_id,scheduled_at) do nothing returning *""",
            **data,
        )

    async def save(self, params: Row, create: bool) -> Row:
        names = "name workflow_version_id schedule_type cron_expression run_at timezone inputs overlap_policy misfire_policy max_catch_up enabled next_run_at".split()
        values = ["cast(:inputs as jsonb)" if k == "inputs" else ":" + k for k in names]
        if create:
            sql = f"insert into scheduling.schedules(id,organization_id,created_by,{','.join(names)}) values(:id,:org,:actor,{','.join(values)})"
        else:
            updates = ",".join(f"{k}={v}" for k, v in zip(names, values, strict=True))
            sql = f"update scheduling.schedules set {updates},revision=revision+1,updated_at=clock_timestamp() where id=:id and organization_id=:org"
        row = await self.one(sql + " returning *", **params)
        assert row
        return row

    async def serialize_create(self, id: UUID) -> None:
        await self.execute(
            "select pg_advisory_xact_lock(hashtextextended(cast(:key as text),1))",
            key=str(id),
        )

    async def archive(self, id: UUID) -> None:
        await self.execute(
            """update scheduling.schedules set enabled=false,archived_at=clock_timestamp(),updated_at=clock_timestamp(),revision=revision+1,next_run_at=null where id=:id""",
            id=id,
        )
        await self.execute(
            """update scheduling.schedule_occurrences set status='SKIPPED',reason='ARCHIVED' where schedule_id=:id and status='QUEUED'""",
            id=id,
        )

    async def version(self, org: UUID, version_id: UUID) -> Row | None:
        return await self.one(
            """select v.definition,w.archived_at from workflow.workflow_versions v join workflow.workflows w on w.id=v.workflow_id where v.organization_id=:org and v.id=:version""",
            org=org,
            version=version_id,
        )

    async def audit(self, args: Row, action: str, request_id: str) -> None:
        await self.execute(
            """insert into audit.audit_logs(organization_id,actor_user_id,action,resource_type,resource_id,outcome,correlation_id)
        values(:org,:actor,:action,'schedule',:id,'SUCCESS',:correlation)""",
            **args,
            action=action,
            correlation=UUID(request_id),
        )

    async def advance(self, id: UUID, cursor: datetime | None, last: datetime) -> None:
        await self.execute(
            "update scheduling.schedules set next_run_at=:cursor,last_scheduled_at=:last where id=:id",
            cursor=cursor,
            last=last,
            id=id,
        )
