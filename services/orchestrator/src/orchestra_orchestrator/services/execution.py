from collections import defaultdict, deque
from datetime import timedelta
import hmac
import json
import random
from uuid import UUID
from typing import Any
from orchestra_common.messaging import enqueue
from orchestra_common.sql import Row
from orchestra_contracts import events as ev
from orchestra_contracts.registry import canonical
from ..engine.dag import guard, validate, Resolver
from ..repositories.execution import Store


def proof(key: bytes, org: UUID, a: Row) -> str:
    # The immutable attempt deadline is part of the MAC and verified using the DB clock.
    body = [
        str(org),
        str(a["task_execution_id"]),
        str(a["id"]),
        str(a["worker_session_id"]),
        str(a["fencing_token"]),
        a["deadline_at"].isoformat(),
    ]
    return hmac.digest(key, canonical(body), "sha256").hex()


def artifact(value: Any) -> bool:
    if isinstance(value, dict):
        return "artifact_id" in value or any(map(artifact, value.values()))
    return isinstance(value, list) and any(map(artifact, value))


class Execution:
    def __init__(
        self, q: Store, parent: Row, tasks: list[Row], source: ev.Envelope | None
    ):
        self.q = q
        self.parent = parent
        self.tasks = {t["id"]: t for t in tasks}
        self.nodes = {n["id"]: n for n in parent["definition"]["tasks"]}
        self.source = source

    async def emit(
        self,
        kind: str,
        payload: ev.Lifecycle | ev.Control | ev.Dispatch,
        topic: str = ev.EVENTS,
        key: UUID | None = None,
    ) -> None:
        msg = ev.event(kind, self.q.org, self.q.run, payload, self.source)
        await enqueue(self.q, "orchestrator", topic, key or self.q.run, msg)

    async def change(
        self,
        row: Row,
        new: str,
        reason: str | None = None,
        attempt: UUID | None = None,
        **fields: Any,
    ) -> None:
        task = row is not self.parent
        entity = "task" if task else "workflow"
        old = row["status"]
        guard(entity, old, new)
        row.update(await self.q.transition(entity, row, new, fields))
        common: Row = dict(
            workflow_status=self.parent["status"],
            task_execution_id=row["id"] if task else None,
            attempt_id=attempt,
            task_status=new if task else None,
            state_version=str(row["state_version"]),
            reason=reason,
            occurred_transition_at=row["transitioned"],
        )
        kind = entity + ".status_changed"
        payload: ev.Lifecycle = ev.Changed(**common, previous_status=old)
        if not task and new == "RUNNING":
            kind = "workflow.started"
            payload = ev.Started(
                **common, workflow_version_id=row["workflow_version_id"]
            )
        elif not task and new in ("SUCCEEDED", "FAILED", "CANCELLED"):
            kind = "workflow." + new.lower()
            common["counts"] = ev.counts([t["status"] for t in self.tasks.values()])
            payload = (
                ev.Failed(**common, error=None)
                if new == "FAILED"
                else ev.Finished(**common)
            )
        elif task and new == "RUNNING":
            kind = "task.started"
            payload = ev.Claimed(
                **common,
                worker_session_id=row["claimed_session"],
                attempt_number=row["attempt_count"],
            )
        elif new == "SKIPPED":
            kind = "task.skipped"
            payload = ev.Skipped(**common, skip_reason=reason or "INACTIVE")
        elif new == "RETRY_WAIT":
            kind = "task.retry_scheduled"
            payload = ev.Retry(
                **common,
                next_retry_at=row["next_retry_at"],
                attempt_count=row["attempt_count"],
            )
        await self.q.history(
            task=common["task_execution_id"],
            attempt=attempt,
            kind=kind,
            source=self.source.event_id if self.source else None,
            version=row["state_version"],
            old=old,
            new=new,
            stamp=row["transitioned"],
            details=json.dumps({"reason": reason} if reason else {}),
        )
        await self.emit(kind, payload)

    async def advance(self, finished: Row | None = None) -> None:
        incoming: dict[UUID, list[Row]] = defaultdict(list)
        outgoing: dict[UUID, list[Row]] = defaultdict(list)
        for edge in await self.q.dependencies():
            incoming[edge["downstream_task_id"]].append(edge)
            outgoing[edge["upstream_task_id"]].append(edge)
        resolver = Resolver(
            self.parent["inputs"],
            {
                t["node_id"]: t["output"]
                for t in self.tasks.values()
                if t["status"] == "SUCCEEDED"
            },
        )
        queue = deque(
            [finished]
            if finished
            else [t for t in self.tasks.values() if not t["unresolved_dependencies"]]
        )
        while queue:
            t = queue.popleft()
            if t["status"] == "PENDING":
                node = self.nodes[t["node_id"]]
                states = {e["resolution"] for e in incoming[t["id"]]}
                blocked = "BLOCKED" in states
                try:
                    if t["wait_reason"] == "CONDITION_ERROR":
                        raise ValueError
                    if (
                        blocked
                        or states == {"INACTIVE"}
                        or not resolver.active(node.get("condition"))
                    ):
                        why = "BLOCKED" if blocked else "INACTIVE"
                        inputs = None
                    else:
                        inputs = resolver.resolve(node["inputs"], True)
                        validate(inputs, t["input_schema"])
                except (KeyError, TypeError, ValueError):
                    # PENDING cannot fail directly. Both transitions commit together.
                    await self.change(t, "READY")
                    await self.change(
                        t,
                        "FAILED",
                        "VALIDATION",
                        error_details={"classification": "VALIDATION"},
                    )
                else:
                    if inputs is not None:
                        await self.change(t, "READY", resolved_inputs=inputs)
                        continue
                    await self.change(t, "SKIPPED", why, wait_reason=why)
            for e in outgoing[t["id"]]:
                if e["resolution"] != "UNRESOLVED":
                    continue
                downstream = self.tasks[e["downstream_task_id"]]
                if t["status"] == "FAILED" or t["wait_reason"] == "BLOCKED":
                    state = "BLOCKED"
                elif t["status"] == "SKIPPED":
                    state = "INACTIVE"
                else:
                    try:
                        state = (
                            "SATISFIED"
                            if resolver.active(e["condition"])
                            else "INACTIVE"
                        )
                    except (KeyError, TypeError, ValueError):
                        state = "BLOCKED"
                        await self.q.condition_error(downstream)
                await self.q.resolve(e, state)
                e["resolution"] = state
                downstream["unresolved_dependencies"] -= 1
                if not downstream["unresolved_dependencies"]:
                    queue.append(downstream)
        await self.finalize()

    async def finalize(self) -> None:
        states = {t["status"] for t in self.tasks.values()}
        if states - {"SKIPPED", "FAILED", "CANCELLED", "SUCCEEDED"}:
            return
        if self.parent["status"] == "CANCELLING":
            await self.change(self.parent, "CANCELLED")
        elif "FAILED" in states or any(
            t["wait_reason"] == "BLOCKED" for t in self.tasks.values()
        ):
            await self.change(
                self.parent, "FAILED", "TASK_FAILED", failure_reason="TASK_FAILED"
            )
        else:
            await self.change(self.parent, "SUCCEEDED")

    async def cancel(self) -> None:
        if self.parent["status"] not in ("PENDING", "RUNNING"):
            return
        await self.change(self.parent, "CANCELLING")
        for t in self.tasks.values():
            if t["status"] not in (
                "PENDING",
                "READY",
                "DISPATCHED",
                "RUNNING",
                "RETRY_WAIT",
            ):
                continue
            attempt = None
            if t["status"] in ("DISPATCHED", "RUNNING"):
                a = await self.q.current(t)
                if not a:
                    raise RuntimeError("Missing active attempt")
                if t["status"] == "RUNNING":
                    await self.emit(
                        "task.cancel",
                        ev.Control(
                            task_execution_id=t["id"],
                            attempt_id=a["id"],
                            worker_session_id=a["worker_session_id"],
                            fencing_token=str(a["fencing_token"]),
                            reason="WORKFLOW_CANCELLED",
                        ),
                        ev.CONTROL,
                        a["worker_session_id"],
                    )
                    continue
                guard("attempt", a["status"], "CANCELLED")
                await self.q.complete(a, "CANCELLED")
                attempt = a["id"]
            await self.change(
                t, "CANCELLED", "WORKFLOW_CANCELLED", attempt, next_retry_at=None
            )
        await self.finalize()

    async def result(
        self, r: ev.Result, key: bytes, verified: list[ev.ArtifactUpload] | None = None
    ) -> None:
        t = self.tasks.get(r.task_execution_id)
        cancelling = self.parent["status"] == "CANCELLING"
        if (
            not t
            or t["status"] != "RUNNING"
            or cancelling != isinstance(r, ev.Cancelled)
        ):
            return
        a = await self.q.current(t)
        if (
            not a
            or a["id"] != r.attempt_id
            or a["worker_session_id"] != r.worker_session_id
            or a["fencing_token"] != t["fencing_counter"]
            or str(a["fencing_token"]) != r.fencing_token
            or a["attempt_number"] != t["attempt_count"]
        ):
            return
        if not hmac.compare_digest(
            proof(key, self.q.org, a).encode(),
            r.claim_proof.get_secret_value().encode(),
        ):
            return
        output = None
        error = None
        if isinstance(r, ev.Success):
            try:
                validate(r.output, t["output_schema"])
                if (r.artifacts or artifact(r.output)) and not verified:
                    raise ValueError
                output = r.output
            except (ValueError, TypeError):
                error = "VALIDATION"
        elif isinstance(r, ev.Failure):
            error = r.error.classification
            if error == "WORKER_LOST":
                return
        released = await self.q.release(a)
        if not released:
            return
        state = "CANCELLED" if cancelling else "FAILED" if error else "SUCCEEDED"
        guard("attempt", a["status"], state)
        await self.q.complete(a, state, output, error)
        if state == "SUCCEEDED" and verified:
            for item in verified:
                await self.q.execute(
                    """insert into execution.artifacts(organization_id,id,workflow_execution_id,task_execution_id,task_attempt_id,object_key,content_type,size_bytes,checksum_sha256)
                values(:org,:id,:run,:task,:attempt,:key,:mime,:size,:checksum)""",
                    org=self.q.org,
                    id=item.artifact_id,
                    run=self.q.run,
                    task=t["id"],
                    attempt=a["id"],
                    key=item.object_key,
                    mime=item.content_type,
                    size=int(item.size_bytes),
                    checksum=bytes.fromhex(item.checksum_sha256),
                )
        fields: Row = {
            "output": output,
            "error_details": {"classification": error} if error else None,
        }
        if (
            error in ("RETRYABLE", "TIMEOUT", "INFRASTRUCTURE")
            and t["attempt_count"] < t["max_attempts"]
        ):
            policy = t["retry_policy"]
            delay = min(
                policy["max_delay_seconds"],
                policy["initial_delay_seconds"] * 2 ** (t["attempt_count"] - 1),
            )
            fields["next_retry_at"] = released["stamp"] + timedelta(
                seconds=random.uniform(0, delay) if policy["jitter"] else delay
            )
            state = "RETRY_WAIT"
        await self.change(t, state, error, a["id"], **fields)
        if cancelling:
            await self.finalize()
        elif state != "RETRY_WAIT":
            await self.advance(t)
