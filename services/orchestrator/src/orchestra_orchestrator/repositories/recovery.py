from uuid import UUID
from orchestra_common.sql import Queries, Row


# Each due queue has an independent quota. The sweep uses a wrapping keyset
# so long-running workflows cannot monopolize dependency checks.
async def candidates(
    q: Queries, after: UUID, limit: int = 16
) -> tuple[list[Row], UUID]:
    sweep = await q.rows(
        """select w.organization_id,w.id,(
            select t.id from execution.task_executions t
            left join execution.task_attempts a on a.task_execution_id=t.id and a.status in ('RUNNING','DISPATCHED')
            left join execution.task_leases l on l.task_attempt_id=a.id
            where t.workflow_execution_id=w.id and (
                t.next_retry_at<=statement_timestamp() or
                (a.status='DISPATCHED' and a.claim_by<=statement_timestamp()) or
                (a.status='RUNNING' and least(l.expires_at,a.deadline_at)<=statement_timestamp()))
            order by t.id limit 1) as due
        from execution.workflow_executions w
        where w.status in ('PENDING','RUNNING','CANCELLING') and w.id>:after
        order by w.id limit :n""",
        after=after,
        n=limit,
    )
    rows = await q.rows(
        """(select r.organization_id,r.id,null::uuid task_id from workflow.execution_requests r
        where not exists(select 1 from execution.workflow_executions w where w.id=r.id)
        order by r.accepted_at,r.id limit :n)
        union all (select r.organization_id,r.id,null::uuid from scheduling.accepted_sources r
        where not exists(select 1 from execution.workflow_executions w where w.id=r.id)
        order by r.accepted_at,r.id limit :n)
        union all (select w.organization_id,w.id,null::uuid from execution.workflow_executions w
        where status in ('RUNNING','PENDING') and exists(select 1 from messaging.cancel_requests c
        where c.organization_id=w.organization_id and c.execution_key=w.id::text)
        order by w.created_at,w.id limit :n)
        union all (select t.organization_id,t.workflow_execution_id,t.id from execution.task_leases l
        join execution.task_executions t on t.id=l.task_execution_id
        where l.expires_at<=statement_timestamp() order by l.expires_at,t.id limit :n)
        union all (select t.organization_id,t.workflow_execution_id,t.id from execution.task_attempts a
        join execution.task_executions t on t.id=a.task_execution_id
        where a.status='DISPATCHED' and a.claim_by<=statement_timestamp() order by a.claim_by,a.id limit :n)
        union all (select organization_id,workflow_execution_id,id from execution.task_executions
        where status='RETRY_WAIT' and next_retry_at<=statement_timestamp()
        order by next_retry_at,id limit :n)""",
        n=limit,
    )
    # A busy prefix in a due index must not block unrelated parents.
    seen = {row["task_id"] for row in rows}
    for parent in sweep:
        due = parent.pop("due")
        if due and due not in seen:
            rows.append(parent | {"task_id": due})
    return rows + sweep, sweep[-1]["id"] if len(sweep) == limit else UUID(int=0)
