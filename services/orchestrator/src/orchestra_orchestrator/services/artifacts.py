from orchestra_common.health import load
from uuid import UUID
from typing import Any
import hmac
from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession, AsyncEngine
from orchestra_common.sql import Queries
from orchestra_common.config import Storage
from orchestra_common.objects import read
from orchestra_contracts.events import Success, Envelope, ArtifactUpload
from orchestra_contracts.attempts import ArtifactReference, MAX_ARTIFACT, object_key
from .execution import proof


def references(value: Any) -> list[ArtifactReference]:
    if isinstance(value, dict) and "artifact_id" in value:
        return [ArtifactReference.model_validate(value)]
    if isinstance(value, (list, dict)):
        return [
            r
            for item in (value.values() if isinstance(value, dict) else value)
            for r in references(item)
        ]
    return []


async def verify(
    db: AsyncSession, e: Envelope, r: Success, key: bytes
) -> list[ArtifactUpload]:
    if not r.artifacts or len(r.artifacts) > 4:
        return []
    async with db.begin():
        a = await Queries(db).one(
            """select a.* from execution.task_attempts a join execution.task_executions t on a.task_execution_id=t.id
    join execution.task_leases l on l.task_attempt_id=a.id where t.workflow_execution_id=:run and a.id=:id and a.organization_id=:org and a.status='RUNNING' and l.expires_at>clock_timestamp()""",
            org=e.organization_id,
            run=e.workflow_execution_id,
            id=r.attempt_id,
        )
    if not a or not hmac.compare_digest(
        proof(key, e.organization_id, a).encode(),
        r.claim_proof.get_secret_value().encode(),
    ):
        return []
    try:
        refs = {v.artifact_id: v for v in references(r.output)}
        if len(refs) != len(r.artifacts) or len(
            set(x.artifact_id for x in r.artifacts)
        ) != len(refs):
            return []
        for item in r.artifacts:
            if (
                item.object_key
                != object_key(e.organization_id, a["id"], item.artifact_id)
                or int(item.size_bytes) > MAX_ARTIFACT
            ):
                return []
            if (
                item.model_dump(exclude={"object_key"})
                != refs[item.artifact_id].model_dump()
            ):
                return []
            await read(
                load(Storage),
                item.object_key,
                int(item.size_bytes),
                item.checksum_sha256,
                item.content_type,
            )
    except (KeyError, ValueError):
        return []
    return r.artifacts


async def authorized_read(engine: AsyncEngine, attempt: UUID, artifact: UUID) -> bytes:
    async with AsyncSession(engine) as db:
        row = await Queries(db).one(
            """select f.*,t.resolved_inputs from execution.task_attempts a join execution.task_executions t on t.id=a.task_execution_id
    join execution.artifacts f on f.workflow_execution_id=t.workflow_execution_id and f.organization_id=t.organization_id
    where a.id=:id and a.status='RUNNING' and f.id=:artifact and f.task_execution_id in (
        with recursive predecessors(id) as (
            select upstream_task_id from execution.task_dependencies where downstream_task_id=t.id and resolution='SATISFIED'
            union select e.upstream_task_id from execution.task_dependencies e join predecessors p on p.id=e.downstream_task_id where e.resolution='SATISFIED'
        ) select id from predecessors)""",
            id=attempt,
            artifact=artifact,
        )
    if not row or artifact not in {
        r.artifact_id for r in references(row["resolved_inputs"])
    }:
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    return await read(
        load(Storage),
        row["object_key"],
        row["size_bytes"],
        row["checksum_sha256"].hex(),
        row["content_type"],
    )
