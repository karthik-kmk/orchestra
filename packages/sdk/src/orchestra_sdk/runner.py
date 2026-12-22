"""Invocation against the exact local registration, shared by both execution modes."""

import inspect
from typing import Any
from jsonschema import Draft202012Validator
from pydantic import ValidationError
from orchestra_contracts.registry import Object, canonical
from .tasks import Entry, TaskContext


class ContractError(ValueError):
    pass


class RetryableError(Exception):
    pass


async def invoke(entry: Entry, inputs: Object, context: TaskContext) -> Any:
    if not Draft202012Validator(entry.contract.input_schema).is_valid(inputs):
        raise ContractError
    try:
        model = entry.model.model_validate_json(canonical(inputs))
    except ValidationError:
        raise ContractError from None
    args: Object = (
        {entry.data_parameter: model}
        if entry.data_parameter
        else {key: getattr(model, key) for key in entry.model.model_fields}
    )
    if entry.context_parameter:
        args[entry.context_parameter] = context
    result = entry.function(**args)
    if inspect.isawaitable(result):
        result = await result
    try:
        output = entry.output.dump_python(
            entry.output.validate_python(result, strict=True),
            mode="json",
            by_alias=True,
            warnings="error",
        )
        if not Draft202012Validator(entry.contract.output_schema).is_valid(output):
            raise ContractError
        canonical(output)
        return output
    except (TypeError, ValueError):
        raise ContractError from None
