from typing import Any

import pytest
from orchestra_contracts.registry import RegisteredTask
from orchestra_sdk import TaskContext, lookup, task
from pydantic import BaseModel


class Address(BaseModel):
    street: str


class Person(BaseModel):
    address: Address
    age: int | None = None


def test_inference() -> None:
    @task(name="test.inferred", version="1.2.0")
    async def hello(context: TaskContext, person: Person, message: str = "hi") -> str:
        return message

    entry = lookup("test.inferred", "1.2.0")
    assert entry.function is hello
    schema = entry.contract.input_schema
    assert entry.contract.execution_mode == "ASYNC"
    assert schema["required"] == ["person"] and "context" not in schema["properties"]
    assert schema["properties"]["message"]["default"] == "hi"
    assert "Address" in schema["$defs"]
    wire = entry.contract.model_dump()
    assert (
        RegisteredTask.model_validate(dict(reversed(list(wire.items())))).fingerprint()
        == entry.contract.contract_fingerprint
    )
    with pytest.raises(ValueError):
        RegisteredTask.model_validate({**wire, "description": "changed"})
    with pytest.raises(ValueError):
        task(name="test.inferred", version="1.2.0")(hello)


def test_explicit() -> None:
    @task(
        name="test.person", version="1.0.0", input_schema=Person, output_schema=Address
    )
    def address(data: Person) -> Address:
        return data.address

    contract = lookup("test.person", "1.0.0").contract
    assert (
        contract.execution_mode == "PROCESS"
        and contract.input_schema == Person.model_json_schema()
    )
    assert address(Person(address=Address(street="One"))).street == "One"


def test_invalid() -> None:
    def untyped(x: Any) -> int:
        return 0

    def variadic(*args: int) -> int:
        return 1

    def valid(x: int) -> int:
        return x

    for fn in (untyped, variadic):
        with pytest.raises(TypeError):
            task(name="sdk.bad", version="1.0.0")(fn)
    for name, v in [("bad", "1.0.0"), ("sdk.bad", "latest")]:
        with pytest.raises(ValueError):
            task(name=name, version=v)(valid)
