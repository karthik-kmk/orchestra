from uuid import uuid4
from orchestra_common.sql import Queries, Row
from .execution import Store


async def candidates(q: Queries, limit: int) -> list[Row]:
    return await q.rows(
        """select t.id,t.organization_id,t.workflow_execution_id,t.dispatch_generation
 from execution.task_executions t
 where t.status='READY' and (t.wait_reason is null or exists (
    select 1 from registry.worker_capabilities c
    join registry.worker_sessions s on s.id=c.worker_session_id
    where c.organization_id=t.organization_id and c.task_version_id=t.task_version_id
    and s.status='ONLINE' and s.ended_at is null and s.heartbeat_expires_at>statement_timestamp()
    and s.concurrency_limit>s.reported_active_tasks
    group by c.task_version_id
    having sum(s.concurrency_limit-s.reported_active_tasks)>(
        select count(*) from execution.task_executions pending
        where pending.task_version_id=t.task_version_id and pending.status='DISPATCHED')))
 order by t.priority desc,t.created_at,t.id limit :limit""",
        limit=limit,
    )


async def eligible(q: Store, task: Row) -> Row | None:
    return await q.one(
        """select t.*,v.version,d.name
    from execution.task_executions t
    join registry.task_versions v on v.id=t.task_version_id
    join registry.task_definitions d on d.id=v.task_definition_id
    where t.workflow_execution_id=:run and t.id=:id and t.status='READY'
    and t.dispatch_generation=:generation and t.attempt_count<t.max_attempts
    and t.unresolved_dependencies=0 and t.resolved_inputs is not null
    and not exists (select 1 from execution.task_dependencies e
        where e.workflow_execution_id=:run and e.downstream_task_id=t.id
        and e.resolution in ('BLOCKED','UNRESOLVED'))
    and not exists (select 1 from execution.task_attempts a
        where a.task_execution_id=t.id and a.status in ('DISPATCHED','RUNNING'))
    for update of t""",
        run=q.run,
        id=task["id"],
        generation=task["dispatch_generation"],
    )


async def capacity(q: Store, t: Row, route: str) -> bool:
    # Serialize reservations for the shared session pool across different task versions.
    await q.execute(
        "select pg_advisory_xact_lock(hashtextextended(:scope,4))", scope=str(q.org)
    )
    row = await q.one(
        """with live as (
 select s.id,greatest(0,s.concurrency_limit-greatest(s.reported_active_tasks,(
    select count(*) from execution.task_attempts a where a.worker_session_id=s.id and a.status='RUNNING'))) slots from registry.worker_sessions s
 join registry.workers w on s.worker_id=w.id
 where s.organization_id=:org and w.retired_at is null and s.status='ONLINE' and s.ended_at is null and s.heartbeat_expires_at>clock_timestamp()),
 compatible as (select l.* from live l join registry.worker_capabilities c on c.worker_session_id=l.id where c.task_version_id=:version and c.routing_group=:route),
 queued as (select task_version_id from execution.task_executions where organization_id=:org and status='DISPATCHED')
 select (select sum(slots) from compatible)>(select count(*) from queued where task_version_id=:version)
 and (select sum(slots) from live)>(select count(*) from queued) as available""",
        org=q.org,
        version=t["task_version_id"],
        route=route,
    )
    return bool(row and row["available"])


async def reserve(q: Store, t: Row, generation: int) -> Row:
    row = await q.one(
        """insert into execution.task_attempts(organization_id,id,task_execution_id,dispatch_generation,claim_by)
 values(:org,:id,:task,:generation,clock_timestamp()+interval '30 seconds') returning id,claim_by""",
        org=q.org,
        id=uuid4(),
        task=t["id"],
        generation=generation,
    )
    if not row:
        raise RuntimeError("Reservation failed")
    return row


async def queue_depth(q: Queries) -> Row:
    result = await q.one("""select
        (select count(*) from execution.workflow_executions where status in ('PENDING','RUNNING','CANCELLING')) as active_workflows,
        (select count(*) from execution.task_executions where status='READY') as ready_tasks,
        (select count(*) from execution.task_executions where status='DISPATCHED') as dispatched_tasks,
        (select count(*) from execution.task_executions where status='RETRY_WAIT') as retry_wait_tasks""")
    assert result
    return result
