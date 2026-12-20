from secrets import token_hex
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from orchestra_api.config import Settings
from orchestra_api.main import create_app, internal_app
from orchestra_api.schemas.identity import UserPatch, Users
from orchestra_api.security import Cursor
from orchestra_common.health import load
from pydantic import ValidationError
from redis.exceptions import ConnectionError


def test_public_boundary_and_redaction() -> None:
    secret = token_hex()
    with TestClient(create_app()) as client:
        paths = client.get("/openapi.json").json()["paths"]
        assert "/api/v1/auth/login" in paths
        assert not any(p.startswith("/internal/") for p in paths)
        result = client.post(
            "/api/v1/auth/login", json={"email": "invalid", "password": secret}
        )
        assert result.status_code == 422
        assert secret not in result.text
        assert result.json()["request_id"] == result.headers["X-Request-ID"]
    with TestClient(internal_app()) as client:
        assert client.get("/api/v1/users").status_code == 404


def test_limiter_fails_closed() -> None:
    with (
        TestClient(create_app()) as client,
        patch("orchestra_api.services.auth_service.Redis") as redis,
    ):
        redis.return_value.__aenter__.return_value.eval = AsyncMock(
            side_effect=ConnectionError("private")
        )
        result = client.post(
            "/api/v1/auth/login",
            headers={"Origin": "http://localhost:5173"},
            json={"email": "user@example.org", "password": token_hex()},
        )
        assert result.status_code == 503
        assert "private" not in result.text


def test_cursor_binding() -> None:
    settings = load(Settings)
    org = uuid4()
    cursor = Cursor(settings, org, Users()).encode("sample", uuid4())
    with pytest.raises(HTTPException, match="INVALID_CURSOR"):
        Cursor(settings, uuid4(), Users(cursor=cursor))


@pytest.mark.parametrize(
    "invalid",
    [
        {},
        {"role": None},
        {"is_active": 1},
        {"organization_id": "other"},
        {"email": "other@example.org"},
    ],
)
def test_patch_validation(invalid: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        UserPatch.model_validate(invalid)
