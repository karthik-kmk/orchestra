from uuid import UUID
from datetime import datetime, timedelta
from orchestra_common.sql import Row
from .execution import Store, RecoveryConflict


class Attempts(Store):
    async def expire_lease(self, attempt: Row) -> None:
        if not await self.one(
            """delete from execution.task_leases
            where task_attempt_id=:id and fencing_token=:fence
            and (expires_at<=clock_timestamp() or :deadline<=clock_timestamp())
            returning task_execution_id""",
            id=attempt["id"],
            fence=attempt["fencing_token"],
            deadline=attempt["deadline_at"],
        ):
            raise RecoveryConflict("Lease conflict")

    async def accepted_result(self, attempt: UUID) -> bool:
        return bool(
            await self.one(
                """select 1 from execution.execution_state_events
            where organization_id=:org and workflow_execution_id=:run
            and task_attempt_id=:id and old_state='RUNNING' and source_event_id is not null
            and new_state in ('SUCCEEDED','FAILED','CANCELLED','RETRY_WAIT') limit 1""",
                org=self.org,
                run=self.run,
                id=attempt,
            )
        )

    async def lock_task(self, task: UUID) -> Row | None:
        return await self.one(
            """select t.*,d.name from execution.task_executions t
    join registry.task_versions v on t.task_version_id=v.id join registry.task_definitions d on d.id=v.task_definition_id
    where t.workflow_execution_id=:run and t.id=:task for update of t""",
            run=self.run,
            task=task,
        )

    async def session(self, sid: UUID, version: UUID) -> Row | None:
        return await self.one(
            """select s.*,w.credential_id,w.retired_at from registry.worker_sessions s
    join registry.workers w on w.id=s.worker_id
    join registry.worker_capabilities c on s.id=c.worker_session_id and c.task_version_id=:version
    where s.id=:sid and s.organization_id=:org""",
            org=self.org,
            sid=sid,
            version=version,
        )

    async def capacity(self, sid: UUID, limit: int) -> bool:
        await self.execute(
            "select pg_advisory_xact_lock(hashtextextended(:session,5))",
            session=str(sid),
        )
        row = await self.one(
            """select count(*) used from execution.task_attempts where worker_session_id=:sid and status='RUNNING'""",
            sid=sid,
        )
        return bool(row and row["used"] < limit)

    async def lease(self, attempt: UUID) -> Row | None:
        return await self.one(
            "select * from execution.task_leases where task_attempt_id=:id for update",
            id=attempt,
        )

    async def acquire(
        self, t: Row, a: Row, sid: UUID, stamp: datetime, duration: int
    ) -> Row:
        deadline = stamp + timedelta(seconds=t["timeout_seconds"])
        row = await self.one(
            """update execution.task_attempts set status='RUNNING',worker_session_id=:sid,
      attempt_number=:number,fencing_token=:fence,claimed_at=:stamp,deadline_at=:deadline
      where id=:id and status='DISPATCHED' and claim_by>clock_timestamp() returning *""",
            id=a["id"],
            sid=sid,
            number=t["attempt_count"] + 1,
            fence=t["fencing_counter"] + 1,
            stamp=stamp,
            deadline=deadline,
        )
        if not row:
            return {}
        a.update(row)
        expires = min(deadline, stamp + timedelta(seconds=duration))
        await self.execute(
            """insert into execution.task_leases(organization_id,task_execution_id,task_attempt_id,worker_session_id,fencing_token,acquired_at,renewed_at,expires_at)
    values(:org,:task,:attempt,:session,:fence,:stamp,:stamp,:expires)""",
            org=self.org,
            task=t["id"],
            attempt=a["id"],
            session=sid,
            fence=a["fencing_token"],
            stamp=stamp,
            expires=expires,
        )
        return {"expires_at": expires}

    async def extend(self, a: Row, duration: int) -> Row | None:
        return await self.one(
            """update execution.task_leases set renewed_at=clock_timestamp(),
      expires_at=least(cast(:deadline as timestamptz),clock_timestamp()+interval '1 second'*:duration)
      where task_attempt_id=:id and expires_at>clock_timestamp() and :deadline>clock_timestamp() returning expires_at""",
            deadline=a["deadline_at"],
            duration=float(duration),
            id=a["id"],
        )

    async def append(self, attempt: UUID, logs: str) -> int:
        rows = await self.rows(
            """insert into execution.task_logs(organization_id,task_attempt_id,sequence_number,level,message,attributes,emitted_at)
    select :org,:attempt,sequence_number,level,message,attributes,emitted_at from jsonb_to_recordset(cast(:logs as jsonb))
    as l(sequence_number bigint,level text,message text,attributes jsonb,emitted_at timestamptz)
    on conflict(task_attempt_id,sequence_number) do nothing returning id""",
            org=self.org,
            attempt=attempt,
            logs=logs,
        )
        return len(rows)
