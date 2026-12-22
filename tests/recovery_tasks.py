"""Trusted functions deployed only to disposable integration workers."""

import asyncio
from orchestra_sdk import task, TaskContext
from orchestra_sdk.runner import RetryableError
from orchestra_contracts.attempts import ArtifactReference


@task(name="demo.recovery", version="1.0.0")
async def recover(context: TaskContext, mode: str) -> str:
    if context.idempotency_key != str(context.task_execution_id):
        raise ValueError
    if mode == "always" or (mode == "once" and context.attempt_number == 1):
        raise RetryableError
    if mode == "invalid":
        return 42
    if mode == "permanent":
        raise ValueError
    if mode == "slow" and context.attempt_number == 1:
        await asyncio.sleep(25)
    return context.idempotency_key


@task(name="demo.recovery_file", version="1.0.0")
async def upload(context: TaskContext) -> ArtifactReference:
    return ArtifactReference.model_validate_json(
        await context.artifacts.upload("fault.csv", b"verified\n" * 10000)
    )
