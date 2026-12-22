import asyncio
import json
import os
import sys
import time
from pathlib import Path
from uuid import UUID, uuid4

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from orchestra_api.infrastructure.routing import account
from orchestra_sdk import RegistrationClient


def broker(credential, routes):
    first, other = routes[:2]
    user, password = account(
        os.environ["KAFKA_WORKER_KEY"], UUID(credential), first.routing_group
    )
    worker = AdminClient(
        {
            "bootstrap.servers": "kafka:9092",
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "SCRAM-SHA-256",
            "sasl.username": user,
            "sasl.password": password,
            "allow.auto.create.topics": False,
            "log_level": 0,
        }
    )
    assert (
        worker.list_topics(first.dispatch_topic, timeout=6)
        .topics[first.dispatch_topic]
        .partitions
    )
    denied = (
        worker.list_topics(other.dispatch_topic, timeout=6)
        .topics[other.dispatch_topic]
        .error
    )
    assert denied.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
    for r in routes[:2]:
        name = r.consumer_group
        for attempt in range(12):
            try:
                worker.describe_consumer_groups([name], request_timeout=5)[name].result(
                    6
                )
            except KafkaException as exc:
                expected = (
                    KafkaError.GROUP_ID_NOT_FOUND
                    if r == first
                    else KafkaError.GROUP_AUTHORIZATION_FAILED
                )
                if (
                    exc.args[0].code()
                    in (
                        KafkaError.NOT_COORDINATOR,
                        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                        KafkaError.COORDINATOR_NOT_AVAILABLE,
                    )
                    and attempt < 11
                ):
                    time.sleep(0.4)
                    continue
                assert exc.args[0].code() == expected, exc.args[0].code()
            else:
                assert r == first
            break
    print("Broker topic and group isolation passed")


async def catalog(client, call, admin, operator, developer):
    async def api(method, path, status=200, auth=admin, **kwargs):
        return await call(method, path, status, headers=auth, **kwargs)

    public = "http://localhost:8000/internal/v1/workers/register"
    assert (await client.post(public, json={})).status_code == 404
    body = dict(
        name="test-worker",
        principal_type="WORKER",
        scopes=[
            "worker:register",
            "worker:heartbeat",
            "worker:disconnect",
            "worker:claim",
            "worker:renew",
            "worker:logs",
        ],
        allowed_namespaces=["demo"],
    )
    credential = (await api("POST", "service-credentials", 201, json=body)).json()
    second = (
        await api(
            "POST",
            "service-credentials",
            201,
            json={**body, "name": "other-worker", "allowed_namespaces": ["other"]},
        )
    ).json()
    sys.path.insert(0, "/example")
    sdk = RegistrationClient(
        "http://api-internal:8000",
        credential["token"],
        "statistics-demo",
        ["numbers_demo"],
    )
    request = sdk.registration.model_dump(mode="json")
    register = "workers/register"
    unauthorized = {"Authorization": "Bearer " + second["token"]}
    assert (
        await sdk.http.post(register, json=request, headers=unauthorized)
    ).status_code == 403
    if os.getenv("TEST_INTERRUPTION"):
        r = await sdk.http.post(register, json=request)
        assert r.status_code == 503, r.status_code
        assert not (await api("GET", "workers")).json()["items"]
        print("RESTORE_BROKER", flush=True)
    response = await sdk.register()
    assert len(response.capabilities) == 4
    assert (await sdk.http.post(register, json=request)).status_code == 200
    await sdk.heartbeat()
    await asyncio.to_thread(broker, credential["id"], response.capabilities)
    worker = "workers/" + str(response.worker_id)
    assert (await api("GET", worker + "/capabilities?limit=2")).json()["has_more"]
    tasks = (
        await api("GET", "task-definitions?availability=true&limit=2", auth=operator)
    ).json()
    assert tasks["has_more"]
    assert (
        len(
            (
                await api(
                    "GET",
                    "task-definitions",
                    params={"availability": True, "cursor": tasks["next_cursor"]},
                )
            ).json()["items"]
        )
        == 2
    )
    definition = "task-definitions/" + tasks["items"][0]["id"]
    await api("GET", definition)
    assert (await api("GET", definition + "/versions")).json()["items"][0]["available"]
    detail = "task-versions/" + str(response.capabilities[0].task_version_id)
    assert (await api("GET", detail)).json()["available_worker_count"] == 1
    changed = json.loads(json.dumps(request))
    changed["tasks"][0].pop("contract_fingerprint")
    changed["tasks"][0]["description"] = "different"
    assert (await sdk.http.post(register, json=changed)).status_code == 409
    changed["registration_id"] = str(uuid4())
    changed["tasks"][0]["version"] = "2.0.0"
    results = await asyncio.gather(
        *(sdk.http.post(register, json=changed) for _ in range(2))
    )
    assert sorted(r.status_code for r in results) == [200, 201]
    assert (await sdk.http.post(register, json=request)).status_code == 409
    old = f"worker-sessions/{response.session_id}/heartbeat"
    assert (await sdk.http.post(old, json={"active_attempts": 0})).status_code == 409
    sid = changed["registration_id"]
    beat = f"worker-sessions/{sid}/heartbeat"
    assert (
        await sdk.http.post(beat, headers=unauthorized, json={"active_attempts": 0})
    ).status_code == 403
    await api("POST", worker + "/drain", 403, auth=developer, json={})
    await api("POST", worker + "/drain", auth=operator, json={})
    assert (await sdk.http.post(beat, json={"active_attempts": 0})).json()[
        "desired_status"
    ] == "DRAINING"
    disconnect = f"worker-sessions/{sid}/disconnect"
    assert (
        await sdk.http.post(disconnect, headers=unauthorized, json={})
    ).status_code == 403
    for _ in range(2):
        assert (await sdk.http.post(disconnect, json={})).status_code == 204
    assert not (await api("GET", detail)).json()["available"]
    example = json.loads(Path("/example/workflow.json").read_text())
    w = (await api("POST", "workflows", 201, auth=developer, json=example)).json()
    path = "workflows/" + w["id"]
    await api("GET", path, auth=operator)
    await api("GET", "workflows?search=Number")
    await api("PATCH", path, auth=developer, json={"description": "sample"})
    draft = await api("GET", path + "/draft")
    etag = {"If-Match": draft.headers["etag"]}
    validation = (await api("POST", path + "/validation", json={})).json()
    assert validation["valid"] and validation["warnings"], validation
    await api("POST", path + "/versions", 403, auth=operator, json={})
    await api("POST", path + "/versions", 428, json={})
    published = await asyncio.gather(
        *(
            client.post(path + "/versions", headers={**developer, **etag}, json={})
            for _ in range(2)
        )
    )
    assert sorted(r.status_code for r in published) == [201, 412], [
        r.status_code for r in published
    ]
    version = next(r.json() for r in published if r.status_code == 201)
    assert version["version"] == 1 and len(version["definition_hash"]) == 64
    await api(
        "PUT",
        path + "/draft",
        412,
        auth={**admin, **etag},
        json={"definition": example["definition"]},
    )
    draft = await api("GET", path + "/draft")
    example["definition"]["tasks"][0]["inputs"]["count"] = 12
    new = await api(
        "PUT",
        path + "/draft",
        auth={**admin, "If-Match": draft.headers["etag"]},
        json={"definition": example["definition"]},
    )
    v2 = await api(
        "POST",
        path + "/versions",
        201,
        auth={**admin, "If-Match": new.headers["etag"]},
        json={},
    )
    assert v2.json()["version"] == 2
    assert (await api("GET", path + "/versions/1")).json() == version
    assert (await api("GET", path + "/versions?limit=1")).json()["has_more"]
    await api("POST", path + "/clone", 201, json={"name": "copy", "version": 1})
    for fmt in ("json", "yaml"):
        file = await api("GET", path + "/export?format=" + fmt, auth=operator)
        copied = await api(
            "POST",
            "workflows/import",
            201,
            json={"name": fmt, "format": fmt, "content": file.text},
        )
        assert (await api("GET", "workflows/" + copied.json()["id"] + "/draft")).json()[
            "definition"
        ] == new.json()["definition"]
    invalid = json.loads(json.dumps(example["definition"]))
    invalid["tasks"][0]["inputs"]["count"] = "sensitive-fixture"
    invalid["tasks"][0]["depends_on"] = ["combine_statistics"]
    invalid_result = await api(
        "POST", path + "/validation", json={"definition": invalid}
    )
    assert (
        not invalid_result.json()["valid"]
        and "sensitive-fixture" not in invalid_result.text
    )
    assert "CYCLE" in {e["code"] for e in invalid_result.json()["errors"]}
    current = await api("GET", path + "/draft")
    bad = await api(
        "PUT",
        path + "/draft",
        auth={**developer, "If-Match": current.headers["etag"]},
        json={"definition": invalid},
    )
    failed = await api(
        "POST",
        path + "/versions",
        422,
        auth={**developer, "If-Match": bad.headers["etag"]},
        json={},
    )
    assert failed.json()["errors"] and "sensitive-fixture" not in failed.text
    assert (await api("GET", path + "/draft")).headers["etag"] == bad.headers["etag"]
    from engine_integration import scenario

    await scenario(
        api, admin, operator, version, sdk, request, credential, response.capabilities
    )
    await api("POST", path + "/archive", json={})
    await api(
        "POST",
        "executions",
        409,
        auth={**admin, "Idempotency-Key": "archived"},
        json={"workflow_version_id": version["id"]},
    )
    await api("POST", path + "/versions", 409, json={})
    assert (await api("GET", path + "/versions/1")).json() == version
    request["registration_id"] = str(uuid4())
    assert (await sdk.http.post(register, json=request)).status_code == 201
    await asyncio.sleep(16)
    assert (await api("GET", worker)).json()["status"] == "OFFLINE"
    assert (await sdk.http.post(register, json=request)).status_code == 409
    await sdk.close()
    print("Registry, expiry and workflow checks passed")
