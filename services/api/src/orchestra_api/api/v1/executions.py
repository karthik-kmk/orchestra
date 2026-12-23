from typing import Annotated
from uuid import UUID
from fastapi import APIRouter, Header, Query, Response
from ..dependencies import Reader, Bearer
from ...services.stream import Subscription
from ...schemas.identity import Page
from ...schemas.execution import (
    Accepted,
    Action,
    Execution,
    Task,
    Tasks,
    Runs,
    Attempts,
    Events,
    Create,
    Rerun,
    History,
    Attempt,
    Cancellation,
)
from ...services.execution import Submission

router = APIRouter(prefix="/executions", tags=["Executions"])
Key = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)]


@router.post("", status_code=202)
async def submit(ctx: Reader, key: Key, data: Create, response: Response) -> Accepted:
    result = await Submission(ctx).submit(key, data)
    response.headers["Location"] = f"/api/v1/executions/{result.id}"
    return result


@router.post("/{id}/rerun", status_code=202)
async def rerun(
    ctx: Reader, id: UUID, key: Key, response: Response, data: Rerun = Rerun()
) -> Accepted:
    result = await Submission(ctx).submit(key, data, id)
    response.headers["Location"] = f"/api/v1/executions/{result.id}"
    return result


@router.post(
    "/{id}/cancel",
    status_code=202,
    response_model=Action | Execution,
    responses={200: {"model": Execution}},
)
async def cancel(
    ctx: Reader, id: UUID, response: Response, data: Cancellation = Cancellation()
) -> Action | Execution:
    result = await Submission(ctx).cancel(id, data.reason)
    if isinstance(result, Execution):
        response.status_code = 200
    return result


@router.get("")
async def listing(ctx: Reader, f: Annotated[Runs, Query()]) -> Page[Execution]:
    return await Submission(ctx).page(Execution, f)


@router.get("/{id}")
async def get(ctx: Reader, id: UUID) -> Execution:
    return await Submission(ctx).get(id)


@router.get(
    "/{id}/stream",
    response_class=Subscription,
    status_code=200,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def stream(ctx: Reader, bearer: Bearer, id: UUID) -> Subscription:
    service = Submission(ctx)
    await service.get(id)
    assert bearer
    return Subscription(service, bearer.credentials, id)


@router.get("/{id}/tasks")
async def tasks(ctx: Reader, id: UUID, f: Annotated[Tasks, Query()]) -> Page[Task]:
    return await Submission(ctx).page(Task, f, id)


@router.get("/{id}/tasks/{task_id}")
async def task(ctx: Reader, id: UUID, task_id: UUID) -> Task:
    return await Submission(ctx).task(id, task_id)


@router.get("/{id}/tasks/{task_id}/attempts")
async def attempts(
    ctx: Reader, id: UUID, task_id: UUID, f: Annotated[Attempts, Query()]
) -> Page[Attempt]:
    return await Submission(ctx).page(Attempt, f, id, task_id)


@router.get("/{id}/events")
async def events(ctx: Reader, id: UUID, f: Annotated[Events, Query()]) -> Page[History]:
    return await Submission(ctx).page(History, f, id)
