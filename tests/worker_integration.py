"""Real processes in the integration container. No worker receives DB, S3 or signing secrets."""

import asyncio
import os
import sys
import json
import hashlib
from pathlib import Path
from datetime import datetime
from uuid import uuid4
import httpx
from orchestra_api.provision_workers import provision
from fastapi import FastAPI
from orchestra_common.messaging import supervise


async def real_runs(api, admin, path, get, publisher):
    await provision()
    services = []

    async def start(app, port, **config):
        env = {
            name: os.environ[name] for name in ("PATH", "KAFKA", "KAFKA_PROBE_PASSWORD")
        }
        env.update(PYTHONPATH="/example:/tests", PYTHONUNBUFFERED="1", **config)
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "uvicorn",
            app + ":create_app",
            "--factory",
            "--port",
            str(port),
            "--no-access-log",
            "--log-level",
            "warning",
            env=env,
        )
        if port in (8100, 8110):
            services.insert(0, process)
        else:
            services.append(process)
        return process

    async def ready(port):
        async with (
            asyncio.timeout(70),
            httpx.AsyncClient(timeout=4, trust_env=False) as client,
        ):
            while True:
                if any(p.returncode is not None for p in services):
                    raise RuntimeError("Service exited")
                try:
                    if (
                        await client.get(f"http://127.0.0.1:{port}/health/ready")
                    ).status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                await asyncio.sleep(0.5)

    async def complete(url):
        async with asyncio.timeout(60):
            while True:
                execution = await get(url)
                if execution["completed_at"]:
                    assert execution["status"] == "SUCCEEDED", execution["counts"]
                    return (await get(url + "/tasks"))["items"]
                await asyncio.sleep(0.4)

    # Exercise the same supervised API publisher lifecycle as production:
    # database interruption may invalidate the publisher connection.
    publishing = FastAPI()
    supervise(publishing, "api", outbox=publisher.run)
    await publishing.router.startup()
    try:
        for port, task in [
            (8101, "sum_numbers"),
            (8102, "count_numbers"),
            (8103, None),
        ]:
            await start(
                "orchestra_worker.main",
                port,
                ENGINE_URL="http://127.0.0.1:8100",
                WORKER_NAME=f"test-runtime-{port}",
                WORKER_MODULES="numbers_demo" if task else "orchestra_worker.builtins",
                WORKER_TASKS="demo.generate_numbers,demo.combine_statistics,demo."
                + task
                if task
                else "",
                WORKER_TOKEN=os.environ["DEMO_TOKEN" if task else "STANDARD_TOKEN"],
                CONCURRENCY="1",
                RENEW_SECONDS="1",
                DEMO_COUNT_DELAY="2",
            )
        await asyncio.gather(*(ready(p) for p in (8101, 8102, 8103)))
        engine_config = dict(
            LEASE_SECONDS="5",
            RECONCILIATION_SECONDS="0.4",
            DB_HOST="postgres",
            DB_NAME="orchestra_test",
            DB_PASSWORD=os.environ["ORCHESTRATOR_PASSWORD"],
            KAFKA_SERVICE_PASSWORD=os.environ["ENGINE_KAFKA_PASSWORD"],
            **{
                k: os.environ[k]
                for k in (
                    "STORAGE_URL",
                    "AWS_ACCESS_KEY_ID",
                    "AWS_SECRET_ACCESS_KEY",
                    "ENGINE_TOKEN",
                    "CLAIM_PROOF_KEY",
                )
            },
        )
        primary = await start("orchestra_orchestrator.main", 8100, **engine_config)
        await ready(8100)
        tasks = await complete(path)
        values = {
            "generate_numbers": list(range(1, 11)),
            "sum_numbers": 55,
            "count_numbers": 10,
            "combine_statistics": {"total": 55, "count": 10, "mean": 5.5},
        }
        by_name = {t["node_id"]: t for t in tasks}
        assert {name: t["output"] for name, t in by_name.items()} == values
        from scheduler_integration import scheduled

        sample = json.loads(Path("/example/workflow.json").read_text())
        sample["name"] = sample["definition"]["name"] = "Scheduled statistics"
        scheduled_workflow = (await api("POST", "workflows", 201, json=sample)).json()
        scheduled_path = "workflows/" + scheduled_workflow["id"]
        tag = (await api("GET", scheduled_path + "/draft")).headers["etag"]
        pinned = (
            await api(
                "POST",
                scheduled_path + "/versions",
                201,
                auth=admin | {"If-Match": tag},
                json={},
            )
        ).json()
        await scheduled(
            api,
            admin,
            get,
            complete,
            pinned["id"],
            values,
            primary,
            (await get(path))["workflow_version_id"],
        )
        workers = {
            w["session_id"]: w["id"]
            for w in (await get("workers?status=ONLINE"))["items"]
        }
        attempts = {}
        for name, t in by_name.items():
            (attempt,) = (await get(path + "/tasks/" + t["id"] + "/attempts"))["items"]
            assert attempt["attempt_number"] == 1 and attempt["status"] == "SUCCEEDED"
            attempts[name] = attempt
            assert "claim_proof" not in attempt
            logs = await get("attempts/" + attempt["id"] + "/logs?limit=1")
            assert logs["items"] and logs["items"][0]["sequence_number"] == "0"
            await api("GET", "attempts/" + attempt["id"] + "/logs", 401, auth={})
            print(
                "ASSIGN",
                name,
                workers[attempt["worker_session_id"]],
                attempt["worker_session_id"],
                attempt["id"],
                flush=True,
            )
        assert len({a["id"] for a in attempts.values()}) == 4
        assert (
            attempts["sum_numbers"]["worker_session_id"]
            != attempts["count_numbers"]["worker_session_id"]
        )
        branches = [by_name[n] for n in ("sum_numbers", "count_numbers")]
        assert (
            len(
                {workers[attempts[t["node_id"]]["worker_session_id"]] for t in branches}
            )
            == 2
        )
        overlap = min(
            datetime.fromisoformat(t["completed_at"]) for t in branches
        ) - max(datetime.fromisoformat(t["started_at"]) for t in branches)
        print("PARALLEL_SECONDS", overlap.total_seconds(), flush=True)
        assert overlap.total_seconds() > 0
        for name in ("sum_numbers", "count_numbers"):
            assert datetime.fromisoformat(
                by_name[name]["started_at"]
            ) >= datetime.fromisoformat(by_name["generate_numbers"]["completed_at"])
            assert datetime.fromisoformat(
                by_name["combine_statistics"]["started_at"]
            ) >= datetime.fromisoformat(by_name[name]["completed_at"])
        sample = json.loads(Path("/example/report.json").read_text())
        created = await api("POST", "workflows", 201, json=sample)
        url = "workflows/" + created.json()["id"]
        draft = await api("GET", url + "/draft")
        version = await api(
            "POST",
            url + "/versions",
            201,
            auth=admin | {"If-Match": draft.headers["etag"]},
            json={},
        )
        accepted = await api(
            "POST",
            "executions",
            202,
            auth=admin | {"Idempotency-Key": "csv"},
            json={"workflow_version_id": version.json()["id"]},
        )
        report = "executions/" + accepted.json()["id"]
        result = {t["node_id"]: t["output"] for t in await complete(report)}
        ref = result["report"]
        download = "artifacts/" + ref["artifact_id"] + "/download"
        await api("GET", download, 401, auth={})
        await api("GET", f"artifacts/{uuid4()}/download", 404)
        data = (await api("GET", download)).content
        assert (
            data
            == (
                "number,square\n" + "".join(f"{i},{i * i}\n" for i in range(1, 10001))
            ).encode()
        )
        assert hashlib.sha256(data).hexdigest() == ref["checksum_sha256"]
        assert len(data) == result["bytes"] == int(ref["size_bytes"]) > 65536
        print(
            "ARTIFACT",
            ref["artifact_id"],
            len(data),
            ref["checksum_sha256"],
            flush=True,
        )
        delay = {
            "name": "Cancellation",
            "tasks": [
                {
                    "id": "wait",
                    "type": "builtin.delay",
                    "task_version": "1.0.0",
                    "inputs": {"seconds": 20},
                }
            ],
        }
        created = await api(
            "POST", "workflows", 201, json={"name": delay["name"], "definition": delay}
        )
        url = "workflows/" + created.json()["id"]
        draft = await api("GET", url + "/draft")
        version = await api(
            "POST",
            url + "/versions",
            201,
            auth=admin | {"If-Match": draft.headers["etag"]},
            json={},
        )
        accepted = await api(
            "POST",
            "executions",
            202,
            auth=admin | {"Idempotency-Key": "cancel-delay"},
            json={"workflow_version_id": version.json()["id"]},
        )
        url = "executions/" + accepted.json()["id"]
        async with asyncio.timeout(15):
            while not (await get(url))["counts"]["running"]:
                await asyncio.sleep(0.25)
            standard = next(
                w
                for w in (await get("workers"))["items"]
                if w["name"] == "test-runtime-8103"
            )
            await api("POST", "workers/" + standard["id"] + "/drain", json={})
            await api("POST", url + "/cancel", 202, json={})
            while (await get(url))["status"] != "CANCELLED":
                await asyncio.sleep(0.25)
        print("Real running cancellation and drain passed")
        from recovery_integration import faults

        await faults(
            api, admin, get, start, ready, services, primary, engine_config, publisher
        )
    finally:
        await publishing.router.shutdown()
        for p in reversed(services):
            if p.returncode is None:
                p.terminate()
            try:
                await asyncio.wait_for(p.wait(), 20)
            except TimeoutError:
                p.kill()
                await p.wait()
                raise
