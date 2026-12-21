from unittest.mock import AsyncMock
from secrets import token_hex
import pytest
from orchestra_common import probes


@pytest.fixture(autouse=True)
def dependencies(monkeypatch: pytest.MonkeyPatch) -> dict[str, AsyncMock]:
    for name in (
        "DB_HOST",
        "JWT_KEY",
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
    mocks = {
        name: AsyncMock(return_value=True)
        for name in ("postgres", "kafka", "storage", "valkey")
    }
    for name, mock in mocks.items():
        monkeypatch.setattr(probes, name, mock)
    return mocks
