from uuid import UUID
from orchestra_common.sql import Queries, Row


class Outputs(Queries):
    async def attempt_exists(self, org: UUID, id: UUID) -> bool:
        return bool(
            await self.one(
                "select id from execution.task_attempts where organization_id=:org and id=:id",
                org=org,
                id=id,
            )
        )

    async def logs(
        self, org: UUID, id: UUID, seq: int, level: str | None, limit: int
    ) -> list[Row]:
        return await self.rows(
            """select sequence_number::text sequence_number,level,message,attributes,emitted_at,received_at
 from execution.task_logs l where organization_id=:org and task_attempt_id=:id and l.sequence_number>:seq
 and (cast(:level as text) is null or level=:level) order by l.sequence_number limit :limit""",
            org=org,
            id=id,
            seq=seq,
            level=level,
            limit=limit,
        )

    async def artifact(self, org: UUID, id: UUID) -> Row | None:
        return await self.one(
            """select f.* from execution.artifacts f join execution.task_attempts a on a.id=f.task_attempt_id
 join execution.task_executions t on t.id=f.task_execution_id
 where f.organization_id=:org and f.id=:id and a.status='SUCCEEDED' and t.status='SUCCEEDED' and t.dispatch_generation=a.dispatch_generation""",
            org=org,
            id=id,
        )
