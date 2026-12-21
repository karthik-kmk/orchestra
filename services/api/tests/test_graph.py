from datetime import datetime, UTC
from uuid import uuid4
import json
from pathlib import Path
import pytest
import yaml
from fastapi import HTTPException
from orchestra_contracts.registry import Object
from orchestra_api.engine.graph import Validation
from orchestra_api.engine.documents import parse
from orchestra_api.schemas.workflow import Graph, Import
from orchestra_api.schemas.catalog import TaskVersion


def contract(name: str, source: str, target: str) -> TaskVersion:
    return TaskVersion(
        id=uuid4(),
        task_definition_id=uuid4(),
        name=name,
        version="1.0.0",
        description="",
        execution_mode="PROCESS",
        default_settings={},
        contract_fingerprint="a" * 64,
        created_at=datetime.now(UTC),
        available=False,
        available_worker_count=0,
        input_schema={
            "type": "object",
            "properties": {"x": {"type": source}},
            "additionalProperties": False,
        },
        output_schema={"type": target},
    )


def node(id: str, parents: list[str], value: object = 1) -> Object:
    return dict(
        id=id,
        type="demo.number",
        task_version="1.0.0",
        depends_on=parents,
        inputs={"x": value},
    )


def validate(nodes: list[Object]) -> set[str]:
    graph = Graph.model_validate({"name": "test", "tasks": nodes})
    result = Validation(
        graph,
        [
            contract("demo.number", "integer", "integer"),
            contract("demo.text", "string", "string"),
        ],
    ).run()
    return {e.code for e in result.errors}


def test_dag() -> None:
    assert not validate(
        [
            node("end", ["b", "c"], "${tasks.a.output}"),
            node("c", ["a"]),
            node("b", ["a"]),
            node("a", []),
            node("other", []),
        ]
    )
    assert not validate(
        [
            {
                **node("text", [], {"literal": "${tasks.missing.output}"}),
                "type": "demo.text",
            }
        ]
    )
    assert not validate(
        [
            {
                **node("b", ["a"]),
                "condition": {
                    "op": "gt",
                    "args": [{"ref": "${tasks.a.output}"}, {"literal": 1}],
                },
            },
            node("a", []),
        ]
    )


@pytest.mark.parametrize(
    ("nodes", "code"),
    [
        ([], "EMPTY_WORKFLOW"),
        ([node("a", ["b"]), node("b", ["a"])], "CYCLE"),
        ([node("a", ["a"])], "SELF_EDGE"),
        ([node("a", []), node("a", [])], "DUPLICATE_ID"),
        ([node("a", ["b"])], "MISSING_DEPENDENCY"),
        ([node("a", [], "unsafe")], "SCHEMA_MISMATCH"),
        ([node("a", []), node("b", [], "${tasks.a.output}")], "NOT_UPSTREAM"),
        (
            [node("a", []), node("b", ["a"], "${tasks.a.output.secret}")],
            "UNKNOWN_FIELD",
        ),
        (
            [
                node("a", []),
                {**node("b", ["a"], "${tasks.a.output}"), "type": "demo.text"},
            ],
            "SCHEMA_MISMATCH",
        ),
        ([{**node("a", []), "type": "missing"}], "UNKNOWN_TASK_VERSION"),
        (
            [{**node("a", []), "condition": {"op": "eval", "args": []}}],
            "INVALID_EXPRESSION",
        ),
        (
            [
                {
                    **node("a", []),
                    "condition": {
                        "op": "gt",
                        "args": [{"literal": False}, {"literal": 1}],
                    },
                }
            ],
            "INVALID_EXPRESSION",
        ),
    ],
)
def test_invalid(nodes: list[Object], code: str) -> None:
    assert code in validate(nodes)


def test_documents() -> None:
    graph = json.loads(
        (
            Path(__file__).resolve().parents[3] / "examples/custom_tasks/workflow.json"
        ).read_text()
    )["definition"]
    assert parse(Import(format="json", content=json.dumps(graph))) == parse(
        Import(format="yaml", content=yaml.safe_dump(graph))
    )
    for text in [
        "!!python/name:os.system",
        "name: test\ntasks: &tasks []\nedges: *tasks",
        "name: first\nname: second\ntasks: []",
        "[" * 40 + "]" * 40,
        "a" * 524289,
    ]:
        with pytest.raises(HTTPException):
            parse(Import(format="yaml", content=text))
    with pytest.raises(HTTPException):
        parse(
            Import(format="json", content='{"name":"first","name":"other","tasks":[]}')
        )
