import re
from collections import deque
from typing import Any

from jsonschema import Draft202012Validator
from orchestra_contracts.registry import Object, check_schema
from pydantic import ValidationError

from ..schemas.catalog import TaskVersion
from ..schemas.workflow import Graph, Issue, Result, Retry

REFERENCE = re.compile(
    r"\$\{(?:workflow\.inputs|tasks\.([\w-]+)\.output)((?:\.[\w-]+)*)\}"
)
DEFAULT = {
    "max_attempts": 3,
    "initial_delay_seconds": 5,
    "max_delay_seconds": 60,
    "backoff": "exponential",
    "jitter": True,
}


def resolve(schema: Object, root: Object) -> Object:
    if not isinstance(schema, dict):
        return {}
    while "$ref" in schema:
        schema = root["$defs"][schema["$ref"][8:]]
    return schema


def kind(schema: Object) -> str:
    value = schema.get("type")
    return value if isinstance(value, str) else "unknown"


def compatible(source: str, target: str) -> bool:
    return (
        source == target
        or "unknown" in (source, target)
        or (source == "integer" and target == "number")
    )


class Validation:
    def __init__(
        self,
        graph: Graph,
        contracts: list[TaskVersion],
        *,
        node_limit: int = 500,
        edge_limit: int = 4000,
        attempt_limit: int = 100,
        timeout_limit: int = 86400,
    ):
        self.node_limit = node_limit
        self.edge_limit = edge_limit
        self.attempt_limit = attempt_limit
        self.timeout_limit = timeout_limit
        self.graph = graph
        self.result = Result()
        self.contracts = {(c.name, c.version): c for c in contracts}
        self.nodes = {n.id: n for n in graph.tasks}
        self.bits = {name: 1 << idx for idx, name in enumerate(self.nodes)}
        self.ancestors = {name: 0 for name in self.nodes}

    def issue(self, path: str, code: str, warning: bool = False) -> None:
        if not warning:
            self.result.valid = False
        items = self.result.warnings if warning else self.result.errors
        if len(items) < 100:
            items.append(
                Issue(path=path, code=code, message=code.replace("_", " ").capitalize())
            )

    def topology(self) -> None:
        if len(self.graph.tasks) > self.node_limit:
            self.issue("tasks", "TOO_MANY_NODES")
        if not self.nodes:
            self.issue("tasks", "EMPTY_WORKFLOW")
        children: dict[str, list[str]] = {n: [] for n in self.nodes}
        incoming = {n: 0 for n in self.nodes}
        seen: set[str] = set()
        for i, node in enumerate(self.graph.tasks):
            path = f"tasks[{i}]"
            if node.id in seen:
                self.issue(path + ".id", "DUPLICATE_ID")
            seen.add(node.id)
            if not re.fullmatch(r"[\w-]+", node.id):
                self.issue(path + ".id", "INVALID_NODE_ID")
            deps = set(node.depends_on)
            if len(deps) != len(node.depends_on):
                self.issue(path + ".depends_on", "DUPLICATE_DEPENDENCY")
            for parent in deps:
                if parent not in self.nodes:
                    self.issue(path + ".depends_on", "MISSING_DEPENDENCY")
                elif parent == node.id:
                    self.issue(path + ".depends_on", "SELF_EDGE")
                else:
                    children[parent].append(node.id)
                    incoming[node.id] += 1
        if sum(incoming.values()) > self.edge_limit:
            self.issue("tasks", "TOO_MANY_EDGES")
        queue = deque(n for n, count in incoming.items() if not count)
        while queue:
            name = queue.popleft()
            for child in children[name]:
                self.ancestors[child] |= self.ancestors[name] | self.bits[name]
                incoming[child] -= 1
                if not incoming[child]:
                    queue.append(child)
        if any(incoming.values()):
            self.issue("tasks", "CYCLE")

    def reference(self, text: str, node: str, path: str) -> tuple[Object, Object]:
        match = REFERENCE.fullmatch(text)
        if not match:
            self.issue(path, "INVALID_REFERENCE")
            return {}, {}
        parent, fields = match.groups()
        root = self.graph.parameters_schema
        if parent:
            if not self.ancestors[node] & self.bits.get(parent, 0):
                self.issue(path, "NOT_UPSTREAM")
                return {}, {}
            task = self.nodes[parent]
            c = self.contracts.get((task.type, task.task_version))
            if not c:
                return {}, {}
            root = c.output_schema
        elif not fields:
            self.issue(path, "MISSING_INPUT_FIELD")
        schema = resolve(root, root)
        for field in fields.split(".")[1:]:
            props = schema.get("properties", {})
            if field not in props:
                if (
                    props
                    or schema.get("additionalProperties") is False
                    or kind(schema) not in ("object", "unknown")
                ):
                    self.issue(path, "UNKNOWN_FIELD")
                else:
                    self.issue(path, "DEFERRED_VALIDATION", True)
                return {}, root
            schema = resolve(props[field], root)
        return schema, root

    def compare(
        self, src: Object, sroot: Object, dst: Object, droot: Object, path: str
    ) -> None:
        src, dst = resolve(src, sroot), resolve(dst, droot)
        a, b = kind(src), kind(dst)
        if any(
            k in dst and dst[k] != src.get(k)
            for k in (
                "minimum",
                "maximum",
                "pattern",
                "enum",
                "minLength",
                "maxLength",
                "minItems",
                "maxItems",
            )
        ):
            self.issue(path, "DEFERRED_VALIDATION", True)
        if not compatible(a, b):
            self.issue(path, "SCHEMA_MISMATCH")
        elif a == "array" and b == "array":
            self.compare(src.get("items", {}), sroot, dst.get("items", {}), droot, path)
        elif "unknown" in (a, b):
            self.issue(path, "DEFERRED_VALIDATION", True)
        elif a == "object":
            for field in dst.get("required", []):
                if field in src.get("properties", {}):
                    self.compare(
                        src["properties"][field],
                        sroot,
                        dst.get("properties", {}).get(field, {}),
                        droot,
                        path,
                    )
                elif src.get("additionalProperties") is False:
                    self.issue(path, "SCHEMA_MISMATCH")
                else:
                    self.issue(path, "DEFERRED_VALIDATION", True)

    def inputs(self, node: str, values: Object, root: Object, path: str) -> None:
        dynamic: set[tuple[str | int, ...]] = set()

        def visit(v: Any, schema: Object, trail: tuple[str | int, ...]) -> Any:
            schema = resolve(schema, root)
            if trail and isinstance(v, dict) and set(v) == {"literal"}:
                return v["literal"]
            if isinstance(v, str) and "${" in v:
                src, sroot = self.reference(v, node, path)
                self.compare(src, sroot, schema, root, path)
                dynamic.add(trail)
                return None
            if isinstance(v, dict):
                return {
                    k: visit(x, schema.get("properties", {}).get(k, {}), (*trail, k))
                    for k, x in v.items()
                }
            if isinstance(v, list):
                return [
                    visit(x, schema.get("items", {}), (*trail, i))
                    for i, x in enumerate(v)
                ]
            return v

        literal = visit(values, root, ())
        for err in Draft202012Validator(root).iter_errors(literal):
            trail = tuple(err.path)
            if trail in dynamic:
                continue
            if err.validator in (
                "oneOf",
                "anyOf",
                "contains",
                "uniqueItems",
                "not",
            ) and any(k[: len(trail)] == trail for k in dynamic):
                self.issue(path, "DEFERRED_VALIDATION", True)
            else:
                self.issue(path, "SCHEMA_MISMATCH")
                break

    def expression(self, expr: Any, node: str, path: str) -> str:
        if isinstance(expr, dict):
            if set(expr) == {"literal"}:
                v = expr["literal"]
                if isinstance(v, bool):
                    return "boolean"
                if isinstance(v, (int, float)):
                    return "number"
                if isinstance(v, str):
                    return "string"
                if v is None:
                    return "null"
            if set(expr) == {"ref"} and isinstance(expr["ref"], str):
                inferred = kind(self.reference(expr["ref"], node, path)[0])
                if inferred == "unknown":
                    self.issue(path, "DEFERRED_VALIDATION", True)
                return "number" if inferred == "integer" else inferred
            if set(expr) == {"op", "args"} and isinstance(expr["args"], list):
                op = expr["op"]
                args = [self.expression(a, node, path) for a in expr["args"]]
                if (
                    (op == "not" and len(args) == 1)
                    or (op in ("and", "or") and len(args) >= 2)
                ) and all(t in ("boolean", "unknown") for t in args):
                    return "boolean"
                if (
                    op in ("eq", "ne", "lt", "lte", "gt", "gte")
                    and len(args) == 2
                    and (args[0] == args[1] or "unknown" in args)
                ):
                    if op in ("eq", "ne") or all(
                        t in ("number", "string", "unknown") for t in args
                    ):
                        return "boolean"
        self.issue(path, "INVALID_EXPRESSION")
        return "invalid"

    def run(self) -> Result:
        self.topology()
        try:
            check_schema(self.graph.parameters_schema)
            if self.graph.parameters_schema.get("type", "object") != "object":
                raise ValueError
        except ValueError:
            self.issue("parameters_schema", "INVALID_SCHEMA")
            return self.result
        seen: set[tuple[str, str]] = set()
        for j, edge in enumerate(self.graph.edges):
            pair = edge.source, edge.to
            if (
                pair in seen
                or edge.to not in self.nodes
                or edge.source not in self.nodes[edge.to].depends_on
            ):
                self.issue(f"edges[{j}]", "INVALID_EDGE")
            elif self.expression(
                edge.condition, edge.to, f"edges[{j}].condition"
            ) not in ("boolean", "unknown"):
                self.issue(f"edges[{j}]", "BOOLEAN_REQUIRED")
            seen.add(pair)
        for i, n in enumerate(self.graph.tasks):
            path = f"tasks[{i}]"
            c = self.contracts.get((n.type, n.task_version))
            if not c:
                self.issue(path + ".task_version", "UNKNOWN_TASK_VERSION")
                continue
            if not c.available:
                self.issue(path, "NO_ONLINE_WORKER", True)
            if n.condition is not None and self.expression(
                n.condition, n.id, path + ".condition"
            ) not in ("boolean", "unknown"):
                self.issue(path + ".condition", "BOOLEAN_REQUIRED")
            self.inputs(n.id, n.inputs, c.input_schema, path + ".inputs")
            defaults = c.default_settings
            timeout = (
                n.timeout_seconds
                if n.timeout_seconds is not None
                else defaults.get("timeout_seconds", 60)
            )
            priority = (
                n.priority if n.priority is not None else defaults.get("priority", 0)
            )
            if type(timeout) is not int or not 1 <= timeout <= self.timeout_limit:
                self.issue(path + ".timeout_seconds", "INVALID_TIMEOUT")
            else:
                n.timeout_seconds = timeout
            if type(priority) is not int or not -10000 <= priority <= 10000:
                self.issue(path + ".priority", "INVALID_PRIORITY")
            else:
                n.priority = priority
            try:
                n.retry = n.retry or Retry.model_validate(
                    {**DEFAULT, **defaults.get("retry", {})}
                )
                if (
                    n.retry.initial_delay_seconds > n.retry.max_delay_seconds
                    or n.retry.max_attempts > self.attempt_limit
                ):
                    raise ValueError
            except (ValidationError, ValueError, TypeError):
                self.issue(path + ".retry", "INVALID_RETRY")
        return self.result
