import json
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from orchestra_api.main import create_app


def test_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DB_PASSWORD")
    with pytest.raises(SystemExit, match="db_password"):
        create_app()


def test_safe_response(
    dependencies: dict[str, AsyncMock], capsys: pytest.CaptureFixture[str]
) -> None:
    with TestClient(create_app()) as client:
        dependencies["valkey"].return_value = False
        result = client.get("/health/ready")
        assert result.status_code == 200 and result.json()["status"] == "degraded"
        dependencies["postgres"].side_effect = TimeoutError("sensitive")
        request_id = str(uuid4())
        result = client.get("/health/ready", headers={"X-Request-ID": request_id})
        assert result.status_code == 503 and "sensitive" not in result.text
        assert result.headers["X-Request-ID"] == request_id
        logs = capsys.readouterr().out
        assert "sensitive" not in logs
        assert json.loads(logs.splitlines()[-1])["request_id"] == request_id
        assert UUID(
            client.get("/health/live", headers={"X-Request-ID": "invalid"}).headers[
                "X-Request-ID"
            ]
        )
        assert client.get("/internal/v1/attempts/test/claim").status_code == 404
