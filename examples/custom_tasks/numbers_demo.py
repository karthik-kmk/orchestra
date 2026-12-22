import asyncio
import os
from orchestra_sdk import task
from pydantic import BaseModel, Field
from typing import Annotated


@task(
    name="demo.generate_numbers",
    version="1.0.0",
    description="Return integers from one through count.",
)
def generate_numbers(count: Annotated[int, Field(ge=1, le=10000)] = 10) -> list[int]:
    return list(range(1, count + 1))


@task(name="demo.sum_numbers", version="1.0.0", description="Sum the input integers.")
def sum_numbers(numbers: list[int]) -> int:
    return sum(numbers)


@task(
    name="demo.count_numbers", version="1.0.0", description="Count the input integers."
)
async def count_numbers(numbers: list[int]) -> int:
    # Optional bounded latency makes overlap visible during the distributed demo.
    await asyncio.sleep(min(5, max(0, float(os.getenv("DEMO_COUNT_DELAY", "0")))))
    return len(numbers)


class Totals(BaseModel):
    total: int
    count: int = Field(ge=1)


class Statistics(Totals):
    mean: float


@task(
    name="demo.combine_statistics",
    version="1.0.0",
    description="Calculate the arithmetic mean from a sum and count.",
    input_schema=Totals,
    output_schema=Statistics,
)
def combine_statistics(data: Totals) -> Statistics:
    return Statistics(**data.model_dump(), mean=data.total / data.count)
