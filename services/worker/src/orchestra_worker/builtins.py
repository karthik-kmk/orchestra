"""Bounded examples with no external data dependencies."""

import asyncio
import csv
import io
import json
from typing import Annotated
from pydantic import Field
from orchestra_sdk import task, TaskContext
from orchestra_sdk.runner import RetryableError
from orchestra_contracts.attempts import ArtifactReference

Count = Annotated[int, Field(ge=1, le=1000)]
Numbers = Annotated[list[int], Field(max_length=1000)]


@task(name="builtin.generate", version="1.0.0")
def generate(count: Count = 10) -> list[dict[str, int]]:
    return [{"value": n} for n in range(1, count + 1)]


@task(name="builtin.transform", version="1.0.0")
def transform(rows: list[dict[str, int]], factor: int = 1) -> list[int]:
    return [r["value"] * factor for r in rows]


@task(name="builtin.validate", version="1.0.0")
def validate(rows: list[dict[str, int]]) -> bool:
    return all(set(row) == {"value"} and row["value"] >= 0 for row in rows)


@task(name="builtin.aggregate", version="1.0.0")
def aggregate(values: Numbers) -> dict[str, int]:
    return {"count": len(values), "sum": sum(values)}


@task(name="builtin.csv", version="1.0.0")
def parse_csv(text: str) -> list[list[str]]:
    return list(csv.reader(io.StringIO(text), strict=True))


@task(name="builtin.json", version="1.0.0")
def encode(rows: list[dict[str, int]]) -> str:
    return json.dumps(rows, sort_keys=True)


@task(name="builtin.delay", version="1.0.0")
async def delay(
    context: TaskContext, seconds: Annotated[float, Field(ge=0, le=120)]
) -> bool:
    for _ in range(int(seconds * 10)):
        if context.cancelled():
            return False
        await asyncio.sleep(0.1)
    await asyncio.sleep(seconds % 0.1)
    return True


@task(name="builtin.report", version="1.0.0")
async def report(
    context: TaskContext, rows: Annotated[int, Field(ge=1, le=50000)] = 10000
) -> ArtifactReference:
    data = (
        "number,square\n" + "".join(f"{i},{i * i}\n" for i in range(1, rows + 1))
    ).encode()
    return ArtifactReference.model_validate_json(
        await context.artifacts.upload("report.csv", data)
    )


@task(name="builtin.read_report", version="1.0.0")
async def read_report(context: TaskContext, report: ArtifactReference) -> int:
    return len(await context.artifacts.read(report.artifact_id))


@task(name="builtin.cpu", version="1.0.0")
def cpu(iterations: Annotated[int, Field(ge=1, le=5000000)] = 100000) -> int:
    return sum(i * i for i in range(iterations))


@task(name="builtin.io", version="1.0.0")
async def io_work(pages: Count = 1) -> int:
    for _ in range(pages):
        await asyncio.sleep(0.01)
    return pages


@task(name="builtin.fail", version="1.0.0")
def fail(retryable: bool = False) -> bool:
    if retryable:
        raise RetryableError
    raise ValueError
