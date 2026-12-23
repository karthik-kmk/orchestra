"""Exercise only a dedicated, running demo project. Run with uv run --all-packages."""

from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4
from contextlib import contextmanager
import httpx

project = os.environ["COMPOSE_PROJECT_NAME"]
if not project.startswith("orchestra-task09-") or os.environ.get(
    "COMPOSE_FILE"
) != os.pathsep.join(["docker-compose.yml", "compose.demo.yml"]):
    raise SystemExit("Use a dedicated orchestra-task09-* demo project")


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()


def compose(*args):
    return docker("compose", *args)


def sql(query):
    return compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "postgres",
        "-d",
        os.getenv("POSTGRES_DB", "postgres"),
        "-Atc",
        query,
    )


def ids(service):
    return compose("ps", "-q", service).split()


def until(fn, seconds=120):
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        if result := fn():
            return result
        time.sleep(0.75)
    raise TimeoutError(fn)


@contextmanager
def outage(container):
    assert (
        docker(
            "inspect",
            "-f",
            '{{index .Config.Labels "com.docker.compose.project"}}',
            container,
        )
        == project
    )
    start = time.monotonic()
    docker("kill", container)
    try:
        yield
    finally:
        docker("start", container)
        print("restored", container[:12], round(time.monotonic() - start, 2), "seconds")


url = "http://localhost:15173"
api = httpx.Client(
    base_url=url + "/api/v1/", headers={"Origin": url}, timeout=45, trust_env=False
)


def post(path, body, **headers):
    response = api.post(path, json=body, headers=headers)
    if response.is_error:
        raise RuntimeError(path, response.status_code, response.json().get("code"))
    return response.json()


def get(path):
    return api.get(path).raise_for_status().json()


def publish(file):
    data = json.loads(Path("examples", file + ".json").read_text())
    data["name"] = data["definition"]["name"] = data["name"] + " " + uuid4().hex[:8]
    path = "workflows/" + post("workflows", data)["id"]
    tag = api.get(path + "/draft").headers["etag"]
    return post(path + "/versions", {}, **{"If-Match": tag})["id"]


def start(version):
    return post(
        "executions",
        {"workflow_version_id": version},
        **{"Idempotency-Key": str(uuid4())},
    )["id"]


def complete(run):
    path = "executions/" + run
    until(lambda: get(path)["completed_at"])
    state = get(path)
    print(run, state["status"], state["counts"])
    assert state["status"] == "SUCCEEDED"
    history = get(path + "/events")["items"]
    assert "_trace" not in json.dumps(history)
    assert sum(e["event_type"] == "workflow.succeeded" for e in history) == 1
    return {t["node_id"]: t["output"] for t in get(path + "/tasks")["items"]}


def stats(run):
    assert complete(run)["combine_statistics"] == {
        "total": 55,
        "mean": 5.5,
        "count": 10,
    }


def snapshot(run):
    path = "executions/" + run + "/stream"
    with api.stream("GET", path, headers={"Last-Event-ID": "1"}) as r:
        lines = r.raise_for_status().iter_lines()
        assert next(lines) == "event: execution.snapshot"
        data = json.loads(next(lines)[6:])
        print("snapshot", data)
        assert data["execution_id"] == run and data["state_version"].isdigit()


def topics():
    text = compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "kafka:9092",
        "--command-config",
        "/tmp/node.properties",
        "--describe",
        "--topic",
        "orchestra.*",
    )
    assert "orchestra.task.dispatch." in text
    headers = [line for line in text.splitlines() if "ReplicationFactor" in line]
    assert headers and all(
        "ReplicationFactor: 3" in line and "min.insync.replicas=2" in line
        for line in headers
    )
    return min(
        len(line.split("Isr: ")[1].split()[0].split(","))
        for line in text.splitlines()
        if "Isr: " in line
    )


def leader():
    ip = sql(
        "select host(client_addr) from pg_stat_activity join pg_locks using(pid) where locktype='advisory' and objid=74190307 and granted"
    )
    return next(
        (
            c
            for c in ids("scheduler")
            if ip
            and ip
            in docker(
                "inspect",
                "-f",
                "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}",
                c,
            ).split()
        ),
        None,
    )


def schedule(version, kind):
    key = str(uuid4())
    body = dict(
        id=key,
        name=key,
        schedule_type=kind,
        workflow_version_id=version,
        overlap_policy="QUEUE",
        misfire_policy="CATCH_UP",
        max_catch_up=2,
    )
    if kind == "ONCE":
        body["run_at"] = (datetime.now(UTC) + timedelta(seconds=10)).isoformat()
    else:
        body["cron_expression"] = "* * * * *"
    post("schedules", body)
    return "schedules/" + key


def main():
    assert [len(ids(s)) for s in ("api", "worker", "scheduler", "orchestrator")] == [
        2
    ] * 4
    assert api.get("/executions/" + str(uuid4()) + "/stream").status_code == 401
    for path in ("/metrics", "/internal/v1/attempts"):
        assert httpx.get(url + path).status_code == 404
    compose(
        "exec",
        "-T",
        "-e",
        "ADMIN_EMAIL",
        "-e",
        "ADMIN_PASSWORD",
        "api",
        "/app/.venv/bin/python",
        "-m",
        "orchestra_api.bootstrap",
    )
    auth = post(
        "auth/login",
        dict(email=os.environ["ADMIN_EMAIL"], password=os.environ["ADMIN_PASSWORD"]),
    )
    api.headers["Authorization"] = "Bearer " + auth["access_token"]
    version = publish("custom_tasks/workflow")
    pipeline = publish("pipeline")
    recovery = publish("recovery")
    run = start(pipeline)
    snapshot(run)
    results = complete(run)
    assert results["validate"] and results["aggregate"] == {"count": 10, "sum": 110}
    ref = results["report"]
    download = "artifacts/" + ref["artifact_id"] + "/download"
    data = api.get(download).raise_for_status().content
    assert (
        data
        == (
            "number,square\n" + "".join(f"{i},{i * i}\n" for i in range(1, 10001))
        ).encode()
    )
    assert (
        sha256(data).hexdigest() == ref["checksum_sha256"]
        and len(data) == results["read_report"]
    )
    print("artifact", len(data), ref["checksum_sha256"])
    assert httpx.get(url + "/api/v1/" + download).status_code == 401
    assert topics() == 3
    print("initial ISR", 3)
    with outage(ids("kafka3")[0]):
        run = start(version)
        until(lambda: topics() == 2, 45)
        # Observe progress through a bounded outage. Require the same accepted
        # execution to finish even if a consumer group is still rebalancing.
        end = time.monotonic() + 35
        while time.monotonic() < end and not get("executions/" + run)["completed_at"]:
            time.sleep(1)
        print("during outage", run, get("executions/" + run)["status"])
        assert topics() == 2
        print("degraded ISR", 2)
    until(lambda: topics() == 3)
    print("restored ISR", 3)
    stats(run)
    with outage(ids("jaeger")[0]):
        stats(start(version))
    with outage(ids("orchestrator")[0]):
        stats(start(version))
    recover(recovery)
    schedules(version)
    print("distributed checks passed")


def recover(recovery):
    run = start(recovery)
    path = "executions/" + run
    until(lambda: get(path)["counts"]["running"])
    task = get(path + "/tasks")["items"][0]["id"]
    attempts = path + "/tasks/" + task + "/attempts"
    sid = get(attempts)["items"][0]["worker_session_id"]
    name = next(
        w["name"]
        for w in get("workers?status=ONLINE")["items"]
        if w["session_id"] == sid
    )
    owner = next(c for c in ids("worker") if name.startswith(c[:12]))
    with outage(owner):
        subprocess.run(
            ["node", "frontend/e2e/reconnect.mjs"],
            env=os.environ | {"DEMO_RUN": run},
            check=True,
            timeout=170,
        )
        snapshot(run)
        get("auth/me")
        assert complete(run)["delay"]
        fences = sql(
            f"select fencing_token from execution.task_attempts where task_execution_id='{task}' and fencing_token is not null order by attempt_number"
        ).splitlines()
        print("fences", fences)
        assert len(fences) == 2 and int(fences[1]) > int(fences[0])


def schedules(version):
    cron = schedule(version, "CRON")
    try:
        once = schedule(version, "ONCE")
        with outage(leader()):
            since = time.monotonic()
            until(leader)
            print("takeover", time.monotonic() - since)
            for item in (once, cron):
                rows = until(lambda: get(item + "/occurrences")["items"])
                assert len(set(r["scheduled_at"] for r in rows)) == len(rows)
                print(item, rows[0]["id"])
                stats(rows[0]["execution_id"])
    finally:
        api.delete(cron, headers={"If-Match": '"1"'}).raise_for_status()


if __name__ == "__main__":
    main()
