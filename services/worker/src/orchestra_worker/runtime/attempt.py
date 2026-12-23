from orchestra_common import telemetry as telemetry
import asyncio
import logging
from datetime import datetime, UTC
from typing import Any
from uuid import UUID
import httpx
from aiokafka.errors import KafkaError
from orchestra_contracts import events as ev
from orchestra_contracts.attempts import ClaimResponse, LeaseRenewResponse
from orchestra_contracts.registry import Object, canonical
from orchestra_sdk import lookup
from .executor import execute, isolated


def remaining(deadline: datetime) -> float:
    return (deadline - datetime.now(UTC)).total_seconds()


class Attempt:
    def __init__(
        self,
        envelope: ev.Envelope,
        dispatch: ev.Dispatch,
        claim: ClaimResponse,
        sid: UUID,
        client: httpx.AsyncClient,
        producer: Any,
        interval: float,
        limit: int,
    ):
        self.e = envelope
        self.d = dispatch
        self.claim = claim
        self.client = client
        self.producer = producer
        self.stop = asyncio.Event()
        self.sid = sid
        self.interval = interval
        self.limit = limit
        self.owner = dict(worker_session_id=str(sid), fencing_token=claim.fencing_token)
        self.expires = claim.lease_expires_at

    async def work(self) -> Object:
        entry = lookup(self.d.task_type, self.d.task_version)
        values = dict(
            **self.owner,
            organization_id=str(self.e.organization_id),
            workflow_execution_id=str(self.e.workflow_execution_id),
            task_execution_id=str(self.d.task_execution_id),
            attempt_id=str(self.d.attempt_id),
            attempt_number=self.claim.attempt_number,
            idempotency_key=self.d.idempotency_key,
            name=self.d.task_type,
            version=self.d.task_version,
            inputs=self.d.inputs,
            module=entry.function.__module__,
            limit=self.limit,
        )
        try:
            async with asyncio.timeout(
                max(0, remaining(self.claim.deadline_at) - 0.25)
            ):
                if entry.contract.execution_mode == "ASYNC":
                    return await execute(values, self.client, self.stop)
                return await isolated(
                    values,
                    self.client.headers["Authorization"][7:],
                    str(self.client.base_url),
                )
        except TimeoutError:
            return {"failure": "TIMEOUT"}
        except (ValueError, OSError):
            return {"failure": "INFRASTRUCTURE"}

    def report(self, result: Object) -> bytes:
        common: Object = dict(
            **self.owner,
            task_execution_id=self.d.task_execution_id,
            attempt_id=self.d.attempt_id,
            claim_proof=self.claim.claim_proof,
            finished_at=datetime.now(UTC),
        )
        payload: ev.Result
        if self.stop.is_set():
            kind = "task.cancelled"
            payload = ev.Cancelled(**common, reason="WORKFLOW_CANCELLED")
        elif "failure" in result:
            kind = "task.failed"
            payload = ev.Failure(
                **common,
                error=ev.TaskError(
                    code="TASK_ERROR",
                    classification=result["failure"],
                    message="Task failed",
                ),
            )
        else:
            kind = "task.succeeded"
            payload = ev.Success(
                **common, output=result["output"], artifacts=result["artifacts"]
            )
        e = ev.event(
            kind,
            self.e.organization_id,
            self.e.workflow_execution_id,
            payload,
            self.e,
            producer="worker",
        )
        for field, value in telemetry.carrier().items():
            setattr(e, field, value)
        e.payload["claim_proof"] = self.claim.claim_proof
        return canonical(e.model_dump(mode="json"))

    async def send_logs(self, entries: list[Object]) -> None:
        try:
            response = await self.client.post(
                f"{self.d.attempt_id}/logs",
                json=self.owner | {"logs": entries},
                timeout=2,
            )
            response.raise_for_status()
        except httpx.HTTPError:
            logging.warning('{"service":"worker","event":"logs_unavailable"}')

    async def run(self) -> None:
        work = asyncio.create_task(self.work())
        cancel = asyncio.create_task(self.stop.wait())
        logs = None
        wire = None
        cancelled = False
        try:
            while remaining(self.expires) > 0:
                wait = min(self.interval, remaining(self.expires) / 2)
                if wire is None and not self.stop.is_set():
                    await asyncio.wait(
                        [work, cancel],
                        timeout=wait,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                if self.stop.is_set() and not cancelled:
                    cancelled = True
                    if not work.done():
                        await asyncio.wait([work], timeout=0.15)
                        work.cancel()
                    wire = self.report({})
                elif work.done() and wire is None:
                    result = work.result()
                    logs = asyncio.create_task(self.send_logs(result.get("logs", [])))
                    wire = self.report(result)
                if remaining(self.expires) <= 0:
                    return
                if wire:
                    try:
                        async with asyncio.timeout(min(3, remaining(self.expires))):
                            with telemetry.span("publish result"):
                                await self.producer.send_and_wait(
                                    ev.RESULTS,
                                    wire,
                                    headers=telemetry.headers(),
                                    key=str(self.e.workflow_execution_id).encode(),
                                )
                        await asyncio.sleep(
                            min(0.25, max(0, remaining(self.expires) / 3))
                        )
                    except (KafkaError, TimeoutError):
                        telemetry.operations.labels("result_publish_error").inc()
                        await asyncio.sleep(0.2)
                if remaining(self.expires) <= 0:
                    return
                try:
                    async with asyncio.timeout(min(3, remaining(self.expires))):
                        response = await self.client.post(
                            f"{self.d.attempt_id}/renew-lease", json=self.owner
                        )
                    if (
                        response.status_code == 409
                        and response.json()["code"] == "EXECUTION_CANCELLED"
                    ):
                        self.stop.set()
                        continue
                    if response.status_code in (401, 403, 404, 409):
                        telemetry.operations.labels("renewal_rejected").inc()
                        return
                    response.raise_for_status()
                    lease = LeaseRenewResponse.model_validate_json(response.content)
                    if (
                        lease.attempt_id != self.d.attempt_id
                        or lease.fencing_token != self.claim.fencing_token
                    ):
                        return
                    self.expires = lease.lease_expires_at
                except (httpx.HTTPError, TimeoutError):
                    telemetry.operations.labels("renewal_error").inc()
                    await asyncio.sleep(min(0.3, max(0, remaining(self.expires))))
        finally:
            self.stop.set()
            cancel.cancel()
            work.cancel()
            await asyncio.gather(work, cancel, return_exceptions=True)
            if logs:
                await asyncio.gather(logs, return_exceptions=True)
