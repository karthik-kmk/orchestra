from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
from orchestra_api.main import create_app


def test_health(dependencies: dict[str, AsyncMock]) -> None:
    with TestClient(create_app()) as client:
        assert client.get("/health/live").json() == {"status": "ok"}
        assert not any(mock.called for mock in dependencies.values())
        ready = client.get("/health/ready")
        assert ready.status_code == 200
        assert set(ready.json()["dependencies"]) == {
            "kafka",
            "postgres",
            "storage",
            "valkey",
        }
        dependencies["kafka"].return_value = False
        assert client.get("/health/ready").status_code == 503
        assert client.get("/health/live").status_code == 200
        dependencies["kafka"].return_value = True
        assert client.get("/health/ready").status_code == 200
