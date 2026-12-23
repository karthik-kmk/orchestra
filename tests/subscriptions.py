"""Run on the authenticated disposable demo stack with both APIs available."""

from contextlib import ExitStack
import os
import time
from uuid import uuid4
from distributed import api, post, publish, start, complete, snapshot

auth = post(
    "auth/login",
    dict(email=os.environ["ADMIN_EMAIL"], password=os.environ["ADMIN_PASSWORD"]),
)
api.headers["Authorization"] = "Bearer " + auth["access_token"]
run = start(publish("recovery"))
path = "executions/" + run + "/stream"
assert api.get(path, headers={"Authorization": "Bearer invalid"}).status_code == 401
assert api.get("executions/" + str(uuid4()) + "/stream").status_code == 404
with ExitStack() as stack:
    streams = []
    for i in range(11):
        response = stack.enter_context(api.stream("GET", path))
        if response.status_code == 429:
            assert response.headers["retry-after"] == "10"
            break
        lines = response.raise_for_status().iter_lines()
        assert next(lines) == "event: execution.snapshot"
        streams.append(lines)
    assert 5 <= len(streams) <= 10
    print("capacity reached", len(streams))
    started = time.monotonic()
    for line in streams[0]:
        if line == ": heartbeat":
            print("heartbeat", round(time.monotonic() - started, 2))
            break
    else:
        raise AssertionError("no heartbeat")
print("finished", complete(run))
run = start(publish("recovery"))
snapshot(run)
with api.stream("GET", "executions/" + run + "/stream") as response:
    lines = response.raise_for_status().iter_lines()
    assert next(lines) == "event: execution.snapshot"
    assert (
        api.post(
            "auth/logout", headers={"X-CSRF-Token": api.cookies["csrf"]}
        ).status_code
        == 204
    )
    revoked = time.monotonic()
    list(lines)
    assert time.monotonic() - revoked < 6
    print("revocation", round(time.monotonic() - revoked, 2))
assert api.get("executions/" + run + "/stream").status_code == 401
assert api.get("auth/me").status_code == 401
