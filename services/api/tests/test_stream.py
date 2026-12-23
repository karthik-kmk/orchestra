from datetime import UTC, datetime
from orchestra_api.models.identity import Account
from orchestra_api.security import access
from opentelemetry.sdk.trace import TracerProvider
import asyncio
import json
from uuid import uuid4
from unittest.mock import MagicMock, patch, AsyncMock
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession
from orchestra_api.main import create_app
from orchestra_api.services.stream import frame
from orchestra_common import telemetry


def test_stream_requires_header() -> None:
    with (
        TestClient(create_app()) as client,
        patch(
            "orchestra_api.repositories.identity.Repository.organization",
            AsyncMock(return_value=None),
        ),
    ):
        response = client.get(f"/api/v1/executions/{uuid4()}/stream")
        assert response.status_code == 401
        assert response.headers["content-type"].startswith("application/problem+json")


def test_expiry_and_scoped_lookup() -> None:
    app = create_app()
    actor = Account(id=uuid4(), organization_id=uuid4(), role="OPERATOR")
    path = f"/api/v1/executions/{uuid4()}/stream"
    with (
        TestClient(app) as client,
        patch(
            "orchestra_api.repositories.identity.Repository.organization",
            AsyncMock(return_value=None),
        ),
        patch(
            "orchestra_api.repositories.identity.Repository.principal",
            AsyncMock(return_value=actor),
        ) as principal,
        patch(
            "orchestra_api.repositories.execution.Executions.read",
            AsyncMock(return_value=[]),
        ) as read,
    ):
        with patch(
            "orchestra_api.security.now", return_value=datetime(2000, 1, 1, tzinfo=UTC)
        ):
            expired = access(app.state.settings, actor, uuid4())
        assert (
            client.get(path, headers={"Authorization": "Bearer " + expired}).status_code
            == 401
        )
        principal.assert_not_awaited()
        token = access(app.state.settings, actor, uuid4())
        denied = client.get(path, headers={"Authorization": "Bearer " + token})
        assert denied.status_code == 404
        assert read.await_args is not None
        assert read.await_args.args[0] == actor.organization_id
        assert token not in denied.text


def test_bigint_snapshot() -> None:
    run = uuid4()
    version = str(2**63 - 1)
    data = frame("execution.snapshot", run, status="RUNNING", state_version=version)
    assert data.startswith("event: execution.snapshot\ndata: ") and data.endswith(
        "\n\n"
    )
    assert json.loads(data.split("data: ")[1]) == dict(
        execution_id=str(run), status="RUNNING", state_version=version
    )


def test_context_is_scoped() -> None:
    parent = "00-" + "a" * 32 + "-" + "b" * 16 + "-01"
    provider = TracerProvider()
    with (
        patch.object(telemetry, "tracer", provider.get_tracer("test")),
        telemetry.span("consume", {"traceparent": parent, "baggage": "private"}),
    ):
        assert telemetry.ids()["trace_id"] == "a" * 32
        assert "baggage" not in telemetry.carrier()
    provider.shutdown()
    assert not telemetry.ids()
    record = MagicMock(
        headers=[("traceparent", b"x" * 513), ("authorization", b"private")]
    )
    assert telemetry.incoming(record) == {}


def test_rollback_discards_observations() -> None:
    async def check() -> None:
        async with AsyncSession() as db:
            await db.begin()
            telemetry.transition(db, "task", "RUNNING")
            await db.rollback()
            assert "orchestra_transitions" not in db.info

    asyncio.run(check())
