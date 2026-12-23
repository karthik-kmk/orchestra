from orchestra_common import telemetry
from uuid import UUID
import re
import httpx
from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from orchestra_common.sql import Queries, Row
from orchestra_contracts.attempts import (
    ClaimRequest,
    ClaimResponse,
    LeaseRenewRequest,
    LeaseRenewResponse,
    Logs,
    LogResponse,
)
from orchestra_contracts.registry import canonical
from ..config import Settings
from ..repositories.attempts import Attempts
from ..engine.dag import guard
from .execution import Execution, proof


class Terminal(Exception):
    def __init__(self, status: str, accepted: bool):
        self.status = status
        self.accepted = accepted


async def identify(s: Settings, token: str, scope: str) -> Row:
    if not token:
        raise HTTPException(401, "INVALID_TOKEN")
    async with httpx.AsyncClient(timeout=4, trust_env=False) as client:
        response = await client.post(
            s.identity_url + "/internal/v1/credentials/introspect",
            headers={
                **telemetry.carrier(),
                "Authorization": "Bearer " + s.engine_token.get_secret_value(),
            },
            json={"token": token, "required_scope": scope},
        )
        response.raise_for_status()
        info: Row = response.json()
    if (
        not info.get("active")
        or info["principal_type"] != "WORKER"
        or scope not in info["scopes"]
    ):
        raise HTTPException(403, "FORBIDDEN")
    return info


def conflict(code: str = "CLAIM_CONFLICT") -> HTTPException:
    return HTTPException(409, code)


async def logs(q: Attempts, attempt: UUID, data: Logs) -> LogResponse:
    limits = await q.one(
        """select count(*) total,count(*) filter(where received_at>clock_timestamp()-interval '1 second') recent from execution.task_logs where task_attempt_id=:id""",
        id=attempt,
    )
    assert limits
    room = min(10000 - limits["total"], 200 - limits["recent"])
    safe: list[Row] = []
    for item in data.logs:
        raw = item.model_dump(mode="json")
        if (
            len(safe) >= room
            or int(item.sequence_number) > 2**63 - 1
            or len(canonical(raw)) > 8192
        ):
            continue
        if re.search(
            r"(?i)password|secret|token|bearer|credential|claim.proof|api.key|[a-zA-Z0-9_-]{32,}",
            item.message,
        ):
            raw["message"] = "[redacted]"
        raw["attributes"] = {
            k: v
            for k, v in item.attributes.items()
            if k in ("duration_ms", "count", "progress") and type(v) in (int, float)
        }
        raw["message"] = raw["message"].replace(chr(0), "")
        safe.append(raw)
    accepted = await q.append(attempt, canonical(safe).decode())
    return LogResponse(
        accepted=accepted,
        duplicates=len(safe) - accepted,
        dropped=len(data.logs) - len(safe),
    )


class Ownership:
    def __init__(self, engine: AsyncEngine, settings: Settings):
        self.engine = engine
        self.settings = settings

    async def organization(self, attempt: UUID) -> UUID:
        async with AsyncSession(self.engine) as db:
            row = await Queries(db).one(
                "select organization_id from execution.task_attempts where id=:id",
                id=attempt,
            )
            assert row
            return UUID(str(row["organization_id"]))

    async def apply(
        self,
        id: UUID,
        data: ClaimRequest | LeaseRenewRequest,
        token: str,
        artifact: bool = False,
    ) -> ClaimResponse | LeaseRenewResponse | LogResponse:
        claim = isinstance(data, ClaimRequest)
        scope = (
            "worker:claim"
            if claim
            else "worker:logs"
            if isinstance(data, Logs)
            else "worker:renew"
        )
        info = await identify(self.settings, token, scope)
        org = UUID(info["organization_id"])
        sid = data.worker_session_id
        async with AsyncSession(self.engine) as db, db.begin():
            ref = await Queries(db).one(
                """select t.id,t.workflow_execution_id from execution.task_attempts a join execution.task_executions t on t.id=a.task_execution_id where a.organization_id=:org and a.id=:id""",
                org=org,
                id=id,
            )
            if not ref:
                raise HTTPException(404, "RESOURCE_NOT_FOUND")
            q = Attempts(db, org, ref["workflow_execution_id"])
            parent = await q.lock()
            task = await q.lock_task(ref["id"])
            a = await q.one(
                "select * from execution.task_attempts where id=:id for update", id=id
            )
            assert task and parent and a
            lease = await q.lease(id)
            session = await q.session(sid, task["task_version_id"])
            if (
                not session
                or session["credential_id"] != UUID(info["credential_id"])
                or task["name"].rsplit(".", 1)[0] not in info["allowed_namespaces"]
            ):
                raise HTTPException(403, "FORBIDDEN")
            if isinstance(data, LeaseRenewRequest):
                if sid != a["worker_session_id"] or data.fencing_token != str(
                    a["fencing_token"]
                ):
                    raise conflict()
                if isinstance(data, Logs):
                    return await logs(q, id, data)
                if a["status"] not in ("RUNNING", "DISPATCHED"):
                    raise Terminal(a["status"], await q.accepted_result(id))
            elif str(a["dispatch_generation"]) != data.dispatch_generation:
                raise conflict("STALE_DISPATCH")
            if parent["status"] != "RUNNING":
                raise conflict(
                    "EXECUTION_CANCELLED"
                    if parent["status"] in ("CANCELLING", "CANCELLED")
                    else "STALE_DISPATCH"
                )
            if (
                task["dispatch_generation"] != a["dispatch_generation"]
                or task["status"] != a["status"]
            ):
                raise conflict("STALE_DISPATCH")
            if claim and a["status"] == "DISPATCHED":
                if not await q.capacity(sid, session["concurrency_limit"]):
                    raise conflict("CAPACITY_UNAVAILABLE")
            session = await q.session(sid, task["task_version_id"])
            stamp = await q.now()
            if (
                not session
                or session["ended_at"]
                or session["retired_at"]
                or session["heartbeat_expires_at"] <= stamp
                or session["status"] not in ("ONLINE", "DRAINING")
            ):
                raise conflict("STALE_SESSION")
            if a["status"] == "DISPATCHED" and claim:
                if session["status"] != "ONLINE":
                    raise conflict("WORKER_DRAINING")
                if (
                    lease
                    or task["attempt_count"] >= task["max_attempts"]
                    or a["claim_by"] <= stamp
                ):
                    raise conflict("STALE_DISPATCH")
                guard("attempt", "DISPATCHED", "RUNNING")
                lease = await q.acquire(
                    task, a, sid, stamp, self.settings.lease_seconds
                )
                if not lease:
                    raise conflict("STALE_DISPATCH")
                task["claimed_session"] = sid
                await Execution(q, parent, [task], None).change(
                    task,
                    "RUNNING",
                    attempt=id,
                    attempt_count=a["attempt_number"],
                    fencing_counter=a["fencing_token"],
                )
            elif (
                a["status"] != "RUNNING"
                or a["worker_session_id"] != sid
                or a["fencing_token"] != task["fencing_counter"]
                or a["attempt_number"] != task["attempt_count"]
            ):
                raise conflict()
            if not lease or lease["expires_at"] <= stamp or a["deadline_at"] <= stamp:
                raise conflict("LEASE_EXPIRED")
            if claim:
                return ClaimResponse(
                    attempt_id=id,
                    task_execution_id=task["id"],
                    attempt_number=a["attempt_number"],
                    fencing_token=str(a["fencing_token"]),
                    deadline_at=a["deadline_at"],
                    lease_expires_at=lease["expires_at"],
                    claim_proof=proof(
                        self.settings.claim_proof_key.get_secret_value().encode(),
                        org,
                        a,
                    ),
                )
            if not artifact:
                lease = await q.extend(a, self.settings.lease_seconds)
                if not lease:
                    raise conflict("LEASE_EXPIRED")
            return LeaseRenewResponse(
                attempt_id=id,
                fencing_token=str(a["fencing_token"]),
                deadline_at=a["deadline_at"],
                lease_expires_at=lease["expires_at"],
            )
