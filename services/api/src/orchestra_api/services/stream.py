import asyncio
import json
from collections import Counter
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import HTTPException, Request
from prometheus_client import Gauge, Counter as Metric
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import SQLAlchemyError
from starlette.responses import StreamingResponse
from starlette.types import Scope, Receive, Send, Message

from ..repositories.identity import Repository
from ..services.user_service import Administration
from .execution import Submission

active = Gauge("orchestra_streams", "Active execution streams")
opens = Metric("orchestra_stream_connections", "Execution subscriptions", ["outcome"])
users: Counter[UUID] = Counter()


def frame(name: str, run: UUID, **fields: object) -> str:
    return (
        f"event: {name}\ndata: {json.dumps(dict(execution_id=str(run), **fields))}\n\n"
    )


async def changes(req: Request, token: str, run: UUID, role: str) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    heartbeat = loop.time()
    version = ""
    known: dict[UUID, str] = {}
    while True:
        try:
            async with asyncio.timeout(5), AsyncSession(req.app.state.engine) as db:
                ctx = Administration(Repository(db), req)
                actor = await ctx.authorize(token, False)
                if actor.role != role:
                    return
                service = Submission(ctx)
                state = await service.repo.progress(service.org, run)
                tasks = await service.repo.notifications(service.org, run)
        except HTTPException:
            return
        except (SQLAlchemyError, TimeoutError, OSError):
            opens.labels("interrupted").inc()
            return
        if state["state_version"] != version:
            yield frame(
                "workflow.status_changed" if version else "execution.snapshot",
                run,
                status=state["status"],
                state_version=state["state_version"],
            )
        delta = [t for t in tasks if known.get(t["id"]) != t["state_version"]]
        if version and len(delta) > 20:
            yield frame("execution.refresh_required", run)
        elif version:
            for t in delta:
                retry = t["next_retry_at"]
                yield frame(
                    "task.retry_scheduled" if retry else "task.status_changed",
                    run,
                    task_id=str(t["id"]),
                    status=t["status"],
                    state_version=t["state_version"],
                    **({"next_retry_at": retry.isoformat()} if retry else {}),
                )
        version = state["state_version"]
        known = {t["id"]: t["state_version"] for t in tasks}
        if state["status"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            return
        if loop.time() - heartbeat >= ctx.settings.stream_heartbeat:
            yield ": heartbeat\n\n"
            heartbeat = loop.time()
        await asyncio.sleep(1)


class Subscription(StreamingResponse):
    def __init__(self, service: Submission, token: str, run: UUID):
        actor = service.ctx.actor
        assert actor
        self.user = actor.id
        super().__init__(
            changes(service.ctx.req, token, run, actor.role),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def bounded(message: Message) -> None:
            async with asyncio.timeout(10):
                await send(message)

        # Reserve atomically, after FastAPI has closed the authorization session.
        if users.total() >= 100 or users[self.user] >= 5:
            opens.labels("limited").inc()
            raise HTTPException(429, "RATE_LIMITED", headers={"Retry-After": "10"})
        users[self.user] += 1
        active.inc()
        opens.labels("opened").inc()
        try:
            await super().__call__(scope, receive, bounded)
        finally:
            active.dec()
            users[self.user] -= 1
            if not users[self.user]:
                del users[self.user]
