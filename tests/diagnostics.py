"""Read-only validation of provisioned dashboards and traces after distributed.py."""

import os
import time
import httpx
from distributed import sql, until

client = httpx.Client(trust_env=False, timeout=10)


def trace(run, source):
    key = sql(
        f"select split_part(envelope->>'traceparent','-',2) from messaging.{source}_outbox where event_type='workflow.start' and partition_key='{run}'"
    )

    def lookup():
        r = client.get("http://localhost:16687/api/traces/" + key)
        if r.status_code == 404:
            return None
        spans = r.raise_for_status().json()["data"][0]["spans"]
        names = {s["operationName"] for s in spans}
        required = {
            "publish workflow.start",
            "consume workflow.start",
            "dispatch",
            "worker attempt",
            "publish result",
            "consume task.succeeded",
            "outbox workflow.succeeded",
            "schedule occurrence"
            if source == "scheduler"
            else "POST /api/v1/executions",
        }
        if not required <= names:
            return None
        by_id = {s["spanID"]: s for s in spans}
        for span in spans:
            if span["operationName"] == "consume task.succeeded":
                assert (
                    by_id[span["references"][0]["spanID"]]["operationName"]
                    == "publish result"
                )
        print("trace", run, key, len(spans), sorted(names))
        return True

    until(lookup, 20)


def dashboard():
    auth = ("admin", os.environ["DEMO_GRAFANA_PASSWORD"])
    dashboard = (
        client.get("http://localhost:13000/api/dashboards/uid/orchestra", auth=auth)
        .raise_for_status()
        .json()["dashboard"]
    )
    assert len(dashboard["panels"]) >= 19
    for panel in dashboard["panels"]:
        assert panel["targets"]
        for target in panel["targets"]:
            result = (
                client.get(
                    "http://localhost:13000/api/datasources/proxy/uid/orchestra/api/v1/query",
                    params={"query": target["expr"]},
                    auth=auth,
                )
                .raise_for_status()
                .json()["data"]["result"]
            )
            assert result, panel["title"]
            print(panel["title"], len(result), result[0]["value"][1])
    for query in (
        'sum(orchestra_published_total{kind="task.retry_scheduled"})',
        'sum(orchestra_published_total{kind="task.lease_expired"})',
        'sum(orchestra_state{signal="leader"})',
        "sum(orchestra_kafka_lag)",
        "sum(orchestra_streams)",
    ):
        samples = (
            client.get("http://localhost:19090/api/v1/query", params={"query": query})
            .raise_for_status()
            .json()["data"]["result"]
        )
        print(query, samples[0]["value"][1])


if __name__ == "__main__":
    time.sleep(6)
    dashboard()
    for service in ("api", "scheduler"):
        run = sql(
            f"select partition_key from messaging.{service}_outbox where event_type='workflow.start' order by created_at desc limit 1"
        )
        trace(run, service)
