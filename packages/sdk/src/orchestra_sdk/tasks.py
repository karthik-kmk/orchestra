import inspect
import logging
from dataclasses import dataclass
from typing import Any, Callable, Protocol, TypeVar, get_args, get_type_hints
from uuid import UUID

from orchestra_contracts.registry import Object, RegisteredTask
from pydantic import BaseModel, ConfigDict, TypeAdapter, create_model


class Artifacts(Protocol):
    async def upload(self, name: str, content: bytes) -> str: ...
    async def read(self, artifact_id: UUID) -> bytes: ...


class TaskContext(Protocol):
    organization_id: UUID
    attempt_number: int
    fencing_token: str
    workflow_execution_id: UUID
    task_execution_id: UUID
    attempt_id: UUID
    idempotency_key: str
    logger: logging.Logger
    artifacts: Artifacts

    def cancelled(self) -> bool: ...


@dataclass(frozen=True)
class Entry:
    function: Callable[..., Any]
    contract: RegisteredTask
    context_parameter: str | None
    model: type[BaseModel]
    data_parameter: str | None
    output: TypeAdapter[Any]


_registry: dict[tuple[str, str], Entry] = {}
F = TypeVar("F", bound=Callable[..., Any])


def lookup(name: str, version: str) -> Entry:
    return _registry[name, version]


def discovered(modules: list[str]) -> list[RegisteredTask]:
    return [e.contract for e in _registry.values() if e.function.__module__ in modules]


def typed(annotation: Any) -> None:
    if annotation in (
        Any,
        inspect.Parameter.empty,
        object,
        list,
        dict,
        tuple,
        set,
        TaskContext,
    ):
        raise TypeError("Provide a concrete JSON-compatible annotation")
    for arg in get_args(annotation):
        typed(arg)


def task(
    *,
    name: str,
    version: str,
    description: str = "",
    input_schema: type[BaseModel] | None = None,
    output_schema: type[BaseModel] | None = None,
    default_settings: Object | None = None,
) -> Callable[[F], F]:
    def decorate(fn: F) -> F:
        if (
            not inspect.isfunction(fn)
            or inspect.isgeneratorfunction(fn)
            or inspect.isasyncgenfunction(fn)
        ):
            raise TypeError("Expected a regular or coroutine function")
        hints = get_type_hints(fn, include_extras=True)
        fields: dict[str, Any] = {}
        context = None
        for key, p in inspect.signature(fn).parameters.items():
            if p.kind not in (
                p.POSITIONAL_OR_KEYWORD,
                p.KEYWORD_ONLY,
            ) or key.startswith("_"):
                raise TypeError("Only named parameters are supported")
            hint = hints.get(key, p.empty)
            if hint is TaskContext:
                if context or p.default is not p.empty:
                    raise TypeError("Ambiguous context")
                context = key
                continue
            typed(hint)
            if p.default is not p.empty:
                adapter: TypeAdapter[Any] = TypeAdapter(hint)
                adapter.dump_json(adapter.validate_python(p.default, strict=True))
            fields[key] = (hint, ... if p.default is p.empty else p.default)
        result = hints.get("return", inspect.Parameter.empty)
        typed(result)
        if input_schema and (
            len(fields) != 1 or next(iter(fields.values()))[0] is not input_schema
        ):
            raise TypeError("Explicit model must match the data parameter")
        if output_schema and output_schema is not result:
            raise TypeError("Output model must match return annotation")
        model = input_schema or create_model(
            "TaskInput", __config__=ConfigDict(extra="forbid"), **fields
        )
        contract = RegisteredTask(
            name=name,
            version=version,
            description=description,
            input_schema=model.model_json_schema(),
            output_schema=TypeAdapter(output_schema or result).json_schema(
                mode="serialization"
            ),
            execution_mode="ASYNC" if inspect.iscoroutinefunction(fn) else "PROCESS",
            default_settings=default_settings or {},
        )
        contract.contract_fingerprint = contract.fingerprint()
        if (name, version) in _registry:
            raise ValueError("Task name and version already registered")
        _registry[name, version] = Entry(
            fn,
            contract,
            context,
            model,
            next(iter(fields)) if input_schema else None,
            TypeAdapter(result),
        )
        return fn

    return decorate
