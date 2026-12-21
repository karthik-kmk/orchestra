import operator
from typing import Any
from orchestra_contracts.registry import Object, canonical, bounded
from orchestra_contracts.references import REFERENCE
from jsonschema import Draft202012Validator

TRANSITIONS = {
    "workflow": {
        "PENDING": {"RUNNING", "FAILED", "CANCELLING"},
        "RUNNING": {"SUCCEEDED", "FAILED", "CANCELLING"},
        "CANCELLING": {"CANCELLED"},
    },
    "task": {
        "PENDING": {"READY", "SKIPPED", "CANCELLED"},
        "READY": {"DISPATCHED", "FAILED", "CANCELLED"},
        "DISPATCHED": {"RUNNING", "READY", "FAILED", "CANCELLED"},
        "RUNNING": {"SUCCEEDED", "FAILED", "RETRY_WAIT", "CANCELLED"},
        "RETRY_WAIT": {"READY", "CANCELLED"},
    },
    "attempt": {
        "DISPATCHED": {"RUNNING", "SUPERSEDED", "CANCELLED"},
        "RUNNING": {"SUCCEEDED", "FAILED", "TIMED_OUT", "LOST", "CANCELLED"},
    },
}


def guard(entity: str, old: str, new: str) -> None:
    if new not in TRANSITIONS[entity].get(old, set()):
        raise ValueError("Invalid transition")


def validate(value: Any, schema: Object) -> None:
    bounded(value)
    data = canonical(value)
    if (
        len(data) > 65536
        or b"\\u0000" in data
        or not Draft202012Validator(schema).is_valid(value)
    ):
        raise ValueError("Invalid inline value")


class Resolver:
    def __init__(self, inputs: Object, outputs: Object):
        self.inputs = inputs
        self.outputs = outputs

    def ref(self, text: str) -> Any:
        match = REFERENCE.fullmatch(text)
        if not match:
            raise ValueError
        parent, fields = match.groups()
        value = self.outputs[parent] if parent else self.inputs
        for field in fields.split(".")[1:]:
            value = value[field]
        return value

    def resolve(self, value: Any, root: bool = False) -> Any:
        if isinstance(value, dict):
            if not root and set(value) == {"literal"}:
                return value["literal"]
            return {k: self.resolve(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.resolve(v) for v in value]
        if isinstance(value, str) and "${" in value:
            return self.ref(value)
        return value

    def expression(self, expr: Object) -> Any:
        if set(expr) == {"literal"}:
            return expr["literal"]
        if set(expr) == {"ref"}:
            return self.ref(expr["ref"])
        op = expr["op"]
        args = expr["args"]
        if op == "and":
            return all(self.active(a) for a in args)
        if op == "or":
            return any(self.active(a) for a in args)
        if op == "not":
            return not self.active(args[0])
        a, b = map(self.expression, args)
        numeric = type(a) in (int, float) and type(b) in (int, float)
        if not numeric and (
            type(a) is not type(b)
            or isinstance(a, (dict, list))
            or (op not in ("eq", "ne") and not isinstance(a, str))
        ):
            raise ValueError
        return {
            "eq": operator.eq,
            "ne": operator.ne,
            "lt": operator.lt,
            "lte": operator.le,
            "gt": operator.gt,
            "gte": operator.ge,
        }[op](a, b)

    def active(self, expr: Object | None) -> bool:
        if expr is None:
            return True
        result = self.expression(expr)
        if not isinstance(result, bool):
            raise ValueError
        return result
