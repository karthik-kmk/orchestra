import json
from datetime import datetime
from hashlib import sha256
from typing import Any, Literal, Self
from uuid import UUID

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from semver import Version

type Object = dict[str, Any]
NAME = r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$"


def canonical(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def bounded(value: object, depth: int = 0) -> int:
    if depth > 24:
        raise ValueError("Nesting limit")
    if isinstance(value, dict):
        if not all(isinstance(k, str) for k in value):
            raise ValueError("String keys required")
        value = list(value.values())
    count = 1
    if isinstance(value, list):
        count += sum(bounded(v, depth + 1) for v in value)
        if count > 20000:
            raise ValueError("Node limit")
    return count


def check_schema(schema: Object) -> None:
    bounded(schema)
    if len(canonical(schema)) > 65536:
        raise ValueError("Schema size")
    # Restrict references to acyclic local definitions. No URI retrieval.
    checked: set[str] = set()

    def walk(node: Any, path: set[str]) -> None:
        if isinstance(node, list):
            for item in node:
                walk(item, path)
        if not isinstance(node, dict):
            return
        if "$dynamicRef" in node or "$id" in node:
            raise ValueError("Unsupported reference")
        if "$ref" in node:
            ref = node["$ref"]
            if (
                not isinstance(ref, str)
                or not ref.startswith("#/$defs/")
                or ref in path
                or len(path) > 12
            ):
                raise ValueError("Unsafe reference")
            if ref not in checked:
                target = schema.get("$defs", {}).get(ref[8:])
                if not isinstance(target, dict):
                    raise ValueError("Missing definition")
                walk(target, path | {ref})
                checked.add(ref)
        for item in node.values():
            walk(item, path)

    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError:
        raise ValueError("Invalid JSON schema") from None
    walk(schema, set())


class Wire(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class RegisteredTask(Wire):
    name: str = Field(pattern=NAME, max_length=200)
    version: str = Field(max_length=80)
    description: str = Field(max_length=4000)
    input_schema: Object
    output_schema: Object
    execution_mode: Literal["ASYNC", "PROCESS"]
    default_settings: Object = Field(default_factory=dict)
    contract_fingerprint: str | None = None

    @field_validator("version")
    @classmethod
    def semver(cls, value: str) -> str:
        Version.parse(value)
        return value

    @model_validator(mode="after")
    def validate_contract(self) -> Self:
        if self.input_schema.get("type") != "object":
            raise ValueError("Input must be object")
        for schema in (self.input_schema, self.output_schema):
            check_schema(schema)
        bounded(self.default_settings)
        if set(self.default_settings) - {"retry", "timeout_seconds", "priority"}:
            raise ValueError("Unknown task default")
        for key, low, high in [
            ("timeout_seconds", 1, 86400),
            ("priority", -10000, 10000),
        ]:
            if key in self.default_settings:
                value = self.default_settings[key]
                if type(value) is not int or not low <= value <= high:
                    raise ValueError("Invalid task default")
        if "retry" in self.default_settings:
            retry = self.default_settings["retry"]
            if not isinstance(retry, dict) or set(retry) - {
                "initial_delay_seconds",
                "max_delay_seconds",
                "max_attempts",
                "backoff",
                "jitter",
            }:
                raise ValueError("Invalid retry")
            if retry.get("backoff", "exponential") != "exponential" or not isinstance(
                retry.get("jitter", True), bool
            ):
                raise ValueError("Invalid retry")
            for key, low, high in [
                ("max_attempts", 1, 100),
                ("initial_delay_seconds", 0, 86400),
                ("max_delay_seconds", 0, 86400),
            ]:
                value = retry.get(key, low)
                if type(value) is not int or not low <= value <= high:
                    raise ValueError("Invalid retry")
            if retry.get("max_delay_seconds", 60) < retry.get(
                "initial_delay_seconds", 5
            ):
                raise ValueError("Invalid retry")
        if (
            self.contract_fingerprint is not None
            and self.contract_fingerprint != self.fingerprint()
        ):
            raise ValueError("Fingerprint mismatch")
        return self

    def fingerprint(self) -> str:
        return sha256(
            canonical(self.model_dump(exclude={"contract_fingerprint"}))
        ).hexdigest()


class RegistrationRequest(Wire):
    worker_name: str = Field(min_length=1, max_length=150, pattern=r"^[A-Za-z0-9_.-]+$")
    registration_id: UUID
    concurrency: int = Field(strict=True, ge=1, le=1024)
    tasks: list[RegisteredTask] = Field(min_length=1, max_length=32)

    @model_validator(mode="after")
    def unique(self) -> Self:
        if len({(t.name, t.version) for t in self.tasks}) != len(self.tasks):
            raise ValueError("Duplicate contract")
        return self


class Route(Wire):
    task_version_id: UUID
    task_name: str
    task_version: str
    routing_group: str
    dispatch_topic: str
    consumer_group: str


class RegistrationResponse(Wire):
    worker_id: UUID
    session_id: UUID
    heartbeat_interval_seconds: int = 5
    lease_duration_seconds: int = 30
    lease_renewal_interval_seconds: int = 10
    capabilities: list[Route]


class Heartbeat(Wire):
    active_attempts: int = Field(strict=True, ge=0, le=2147483647)


class HeartbeatResponse(Wire):
    session_id: UUID
    desired_status: Literal["ONLINE", "DRAINING", "OFFLINE"]
    heartbeat_expires_at: datetime
    server_time: datetime


class Disconnect(Wire):
    reason: str = Field(default="", max_length=200)
