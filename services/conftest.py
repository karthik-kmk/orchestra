from unittest.mock import AsyncMock
from secrets import token_hex
import pytest
from orchestra_common import probes


@pytest.fixture(autouse=True)
def dependencies(monkeypatch: pytest.MonkeyPatch) -> dict[str, AsyncMock]:
    for name in (
        "DB_HOST",
        "ENGINE_TOKEN",
        "WORKER_TOKEN",
        "CLAIM_PROOF_KEY",
        "KAFKA_SERVICE_PASSWORD",
        "JWT_KEY",
        "SCHEDULER_RPC_KEY",
        "KAFKA_PROBE_PASSWORD",
        "KAFKA_PROVISION_PASSWORD",
        "KAFKA_WORKER_KEY",
        "CACHE_HOST",
        "DB_PASSWORD",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
    ):
        monkeypatch.setenv(name, token_hex())
    monkeypatch.setenv("KAFKA", "kafka:9092")
    monkeypatch.setenv("STORAGE_URL", "http://storage:8333")
    # Unit health checks isolate network loops. Integration runs the actual clients.
    for module in (
        "orchestra_api.main",
        "orchestra_scheduler.main",
        "orchestra_orchestrator.main",
    ):
        monkeypatch.setattr(module + ".supervise", lambda *args, **kwargs: None)
    monkeypatch.setattr("orchestra_worker.main.install", lambda *args: None)
    mocks = {
        name: AsyncMock(return_value=True)
        for name in ("postgres", "kafka", "storage", "valkey")
    }
    for name, mock in mocks.items():
        monkeypatch.setattr(probes, name, mock)
    return mocks
