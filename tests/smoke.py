"""Run against an already started Compose project from the repository root."""

import json
import os
import subprocess
from urllib.error import HTTPError
from urllib.request import urlopen, Request
from uuid import uuid4

api = "http://127.0.0.1:" + os.getenv("API_PORT", "8000")
ui = "http://127.0.0.1:" + os.getenv("UI_PORT", "5173")


def compose(*args: str) -> str:
    return subprocess.check_output(["docker", "compose", *args], text=True)


identity = compose(
    "exec",
    "-T",
    "postgres",
    "sh",
    "-ec",
    'PGPASSWORD="$POSTGRES_PASSWORD" psql -w -h 127.0.0.1 -U "$POSTGRES_USER" '
    '-d "$POSTGRES_DB" -Atc "SELECT current_database(), current_user"',
)
assert identity.strip() == os.getenv("POSTGRES_DB", "postgres") + "|postgres", identity

for name in ("api", "api-internal", "worker", "scheduler", "orchestrator"):
    ids = compose("ps", "-q", name).splitlines()
    assert len(ids) == (
        2
        if name == "worker"
        else int(os.getenv("SCHEDULER_REPLICAS", "1"))
        if name == "scheduler"
        else 1
    ), name
    for index in range(1, len(ids) + 1):
        result = compose(
            "exec",
            "-T",
            "--index",
            str(index),
            name,
            "python",
            "-c",
            "from urllib.request import urlopen; "
            "forbidden = __import__('os').environ.get('DB_PASSWORD'); "
            + ("assert not forbidden; " if name == "worker" else "")
            + "print(urlopen('http://localhost:8000/health/ready',timeout=5).read().decode())",
        )
        print(name, index, result.strip())
        assert json.loads(result)["status"] == "ok"

request_id = str(uuid4())
with urlopen(
    Request(api + "/health/live", headers={"X-Request-ID": request_id}), timeout=5
) as response:
    assert response.headers["X-Request-ID"] == request_id
    assert json.load(response) == {"status": "ok"}
assert b"Swagger" in urlopen(api + "/docs", timeout=5).read()
assert b"Orchestra" in urlopen(ui, timeout=5).read()
assert json.load(urlopen(ui + "/health/ready", timeout=5))["status"] == "ok"
try:
    urlopen(api + "/internal/v1/attempts/test/claim", timeout=5)
except HTTPError as exc:
    assert exc.code == 404
else:
    raise AssertionError("unexpected internal route")
try:
    urlopen(Request(api + "/internal/v1/credentials/introspect", data=b"{}"), timeout=5)
except HTTPError as exc:
    assert exc.code == 404
else:
    raise AssertionError("public introspection")
try:
    urlopen(Request(api + "/internal/v1/workers/register", data=b"{}"), timeout=5)
except HTTPError as exc:
    assert exc.code == 404
else:
    raise AssertionError("public worker registration")
print("Smoke checks passed")
