from uuid import UUID
from orchestra_common.sql import Queries, Row


class OverviewQueries(Queries):
    async def counts(self, org: UUID, seconds: int) -> Row:
        result = await self.one(
            """select statement_timestamp() as_of,
        (select count(*) from workflow.workflows where organization_id=:org and archived_at is null) workflows,
        (select count(*) from registry.worker_sessions s join registry.workers w on w.id=s.worker_id
         join identity.service_credentials c on c.id=w.credential_id where s.organization_id=:org
         and s.ended_at is null and s.status='ONLINE' and s.heartbeat_expires_at>statement_timestamp()
         and c.revoked_at is null and (c.expires_at is null or c.expires_at>statement_timestamp())) healthy_workers,
        (select count(*) from execution.workflow_executions where organization_id=:org and status in ('PENDING','RUNNING','CANCELLING'))
        + (select count(*) from workflow.execution_requests r where organization_id=:org and not exists
        (select from execution.workflow_executions e where e.id=r.id))
        + (select count(*) from scheduling.schedule_occurrences o where organization_id=:org and status='ACCEPTED' and not exists
        (select from execution.workflow_executions e where e.id=o.execution_id)) active_executions,
        count(*) filter(where status='SUCCEEDED') recent_succeeded,
        count(*) filter(where status='FAILED') recent_failed
        from execution.workflow_executions where organization_id=:org and completed_at>=statement_timestamp()-make_interval(secs=>:seconds)""",
            org=org,
            seconds=seconds,
        )
        assert result
        return result
