# Replicated local demo

Development still uses docker-compose.yml, one broker, UI 5173, API 8000 and PostgreSQL 5433. Use a separate PowerShell session at the repository root for this demo. Never attach the override to an existing development project. It creates three independent KRaft data volumes. Keep the same project name and credentials when resuming. The test commands kill and restore containers in this demo only.

## Start and exercise

Use the prerequisites in README including Docker Desktop, uv, npm ci in frontend and Playwright with Chrome or Chromium. Run the following in a fresh shell. Save the generated administrator and Grafana passwords privately for subsequent sessions. The local .env supplies service credentials. Use a separate checkout and new .env for independent service secrets.

```powershell
python scripts/setup.py --extend
uv sync --locked --all-packages
$env:COMPOSE_PROJECT_NAME="orchestra-task09-local"
$env:COMPOSE_FILE="docker-compose.yml;compose.demo.yml"
$env:DEMO_GRAFANA_PASSWORD=[guid]::NewGuid().ToString("N")
$env:ADMIN_EMAIL="demo@example.com"
$env:ADMIN_PASSWORD=[guid]::NewGuid().ToString("N")
$env:UI_PORT="15173"
docker compose config --quiet
docker compose up -d --wait --wait-timeout 300 postgres kafka kafka2 kafka3 object-storage valkey
docker compose run --rm flyway migrate
docker compose run --rm flyway validate
docker compose run --rm flyway migrate
docker compose run --rm --build provision-workers
docker compose up -d --build --wait --wait-timeout 240
docker compose ps
uv run --all-packages python -u tests/distributed.py
uv run --all-packages python -u tests/diagnostics.py
uv run --all-packages python -u tests/subscriptions.py
node frontend/e2e/smoke.mjs
# The UI suite deliberately drains this worker during its operator checks.
docker compose restart statistics-count
docker compose up -d --wait --wait-timeout 120 statistics-count
```

Run the suites sequentially. The browser test drains statistics-count, so restart that deployment before any further statistics runs. Check each command succeeds before continuing. The distributed suite provisions the first administrator via the private CLI, creates fresh versioned definitions via the public API and uses actual registered workers. The CLI cannot replace an existing admin. To explore without injecting faults, run `docker compose exec api /app/.venv/bin/python -m orchestra_api.bootstrap` instead of the four test commands and supply your own credentials. Sign in at http://localhost:15173. Import the definition object from examples/pipeline.json, examples/custom_tasks/workflow.json or examples/recovery.json, publish and start with empty inputs. The CLI tests submit the entire wrapper. The pipeline validates ten rows, doubles and sums them to 110, then writes and reads a 10,000-row CSV of squares. The SDK example in examples/custom_tasks/numbers_demo.py produces total 55, count 10 and mean 5.5 on complementary worker deployments. The delay task allows three attempts. The suite exercises ONCE and every-minute UTC CRON schedules and checks occurrence outputs. If interrupted, inspect and archive any test cron in Schedules.

Use `docker compose up -d --wait` to restore interrupted services. When finished, run `docker compose down` in this same shell and close it. This preserves named volumes. Avoid volume removal and never use the development project for fault injection.

## Existing development installations

If an older Kafka container exits with SCHEDULER_BROKER_PASSWORD missing, restarting the same container keeps its old environment. From a normal development shell, follow the README startup procedure with the original .env and project name. Use `docker compose up -d --no-deps kafka` to pick up the current broker configuration with its existing data volume. The existing V012 and V013 migrations add indexes, views and grants. Provision the deployment credentials before starting the current services. Check `docker compose ps` for eleven healthy containers and run `uv run --all-packages python tests/smoke.py`. Never point the three-node override at a development volume.

## Topology and faults

Nginx on loopback 15173 serves the UI and routes public API and health requests to two replicas using Docker DNS, passive failure detection and a two-second connection timeout. A failed request can surface during address changes. Writes with ambiguous outcomes require reconciliation. The private API handles registration. Two Orchestrators share durable transactions, two Schedulers compete for the PostgreSQL advisory lock, and two standard and two custom workers share capability-specific consumer groups. PostgreSQL on loopback 15433, Valkey, SeaweedFS, the proxy and the host remain single failure domains.

All three broker/controller nodes use authenticated listeners and default-deny ACLs. Static topics use explicit replication and dynamic routes inherit broker defaults. Demo RF is 3 with minimum ISR 2 and all acknowledgements. Development uses 1 and 1. A leader loss can cause retries and group rebalances. Below quorum or minimum ISR restore brokers before expecting progress. Inspect broker health, ISR, oldest unpublished rows and committed lag. A committed submission survives publication failure. A lost worker's lease expires, the retry is persisted and the replacement has a larger fence. External side effects still require application idempotency. Missing capacity calls for checking worker readiness, registration, heartbeat and exact task version.

Broker limits are 900 MiB and 1.5 CPUs each with 128–320 MiB JVM heap. Application replicas have 512 MiB and 1.5 CPUs each. Each monitoring service has 384 MiB and one CPU. Use `docker stats --no-stream` to inspect working sets. This local profile provides no production SLA.

## Live monitoring

The browser sends Bearer credentials via fetch. Each connection checks organization ownership and receives a current snapshot including version zero for accepted requests. Every second the API revalidates the session, role and token, reads status and up to 500 task revisions in a short session and releases it before writing. Over 20 changes collapse to a refresh hint. Each process admits 100 streams and five per account. There is no subscriber queue. Heartbeats default to 15 seconds (STREAM_HEARTBEAT on the API, 1–30). Writes have a ten-second timeout. Last-Event-ID does not request guaranteed replay.

The client coalesces hints for 400 ms and reconciles through REST every 2.5 seconds while active. Reconnects use jitter, coordinated refresh and Retry-After. A 40-second idle watchdog covers broken connections. Polling continues after stream failure. For repeated 401s check the exact localhost origin and cookie settings. For missing hints check proxy buffering and the stream response content type. Terminal runs retain manual refresh. History and logs use authorized paginated endpoints.

## Diagnostics

Use [Grafana](http://localhost:13000/d/orchestra) with admin and DEMO_GRAFANA_PASSWORD, [Prometheus](http://localhost:19090/targets) and [Jaeger](http://localhost:16687). Keep the loopback-only diagnostics on a trusted machine. Prometheus and Jaeger have no application login. No private listener is published by the UI gateway. Prometheus discovers replica IPs via DNS and scrapes private port 9101 every five seconds. Retention is six hours. Grafana loads provisioning from infrastructure/grafana. If a bind-mounted dashboard edit does not appear in Docker Desktop, run `docker compose restart grafana` to reload it.

| Series prefix or suffix | Meaning |
| --- | --- |
| up, orchestra_ready, orchestra_dependency_ready | Scrape status, last readiness result and dependency probes. Missing means unknown. |
| orchestra_http_requests_total, orchestra_http_active, orchestra_http_seconds | Response counts by method, route template and status class, requests awaiting headers and time to headers. |
| orchestra_streams, orchestra_stream_connections_total | Open streams and connection outcomes per API process. |
| orchestra_committed_total | After-commit entity/status transitions. PostgreSQL history remains authoritative across restarts. |
| orchestra_published_total | Broker acknowledgements successfully marked published, grouped by event and state. Includes dispatch, retry and lease expiry. |
| orchestra_latency_seconds | Histograms for publication, dispatch to claim, attempt runtime, workflow runtime, storage and schedule lateness. Cross-host delays depend on clock alignment. |
| orchestra_state | Busy and capacity slots, scheduler leader, active workflows, ready, dispatched and retry-wait tasks, pending and claimed outbox rows and oldest age in seconds. Use max per service for shared database observations and sum for slots. Queue samples use independent two-second reads every ten seconds. |
| orchestra_kafka_lag | Assigned partition end offsets minus group commits, using the beginning offset before first commit. Sum by bounded group. Samples every ten seconds can fluctuate during rebalances. Failed samples report NaN. |
| orchestra_operations_total | Operational counts including elections, occurrence outcomes, claims, backpressure, stale and duplicate rejection, DLQ, publication and probe errors. |

Find execution_id in `docker compose logs orchestrator`, then look up the trace_id in Jaeger. Request logs also include request_id and span_id. The OTLP HTTP exporter runs when OTEL_EXPORTER_OTLP_ENDPOINT is set. The demo samples all locally rooted traces by default. Configure OTEL_TRACES_SAMPLER and OTEL_TRACES_SAMPLER_ARG for lower sampling. Batches hold at most 64 spans with a 512-span queue and two-second export timeout. Jaeger keeps up to 5,000 traces in memory. During an outage examine export errors, restore the backend and check new spans. Lost diagnostic spans are not replayed.

Trace context travels via HTTP and Kafka headers, persisted event envelopes and internal transition metadata excluded from public history. Async dispatch and reconciliation resume from that metadata. A reconciliation that initializes a run before its command arrives can start a separate trace. Correlate by execution ID in that case. Diagnostics never decide claims or completion.

For TASK-10 manual review use the three definitions above, inspect live and terminal graphs in both themes, download the CSV, inspect attempts and history during a worker loss, and compare scheduler occurrences with the dashboard and Jaeger. Automated screenshots are written under frontend/test-results.

## Automated evidence from 23 December 2026

The Windows host reported 17,024,741,376 bytes of RAM. Docker Desktop reported 16 logical CPUs and 7.682 GiB. One docker stats sample during worker startup totaled 2,843 MiB across 22 demo containers. This is a point sample with shared infrastructure, not a peak or a load benchmark. The second integration project used separate containers and credentials.

| Check | Observation |
| --- | --- |
| Pipeline | 8411471e-cd75-4976-a196-69f4086823de completed six tasks. CSV length 134290 and SHA-256 f540b48db1343641c47ab52524b40b783993c40e3ef8d5914cac7362d6ecbefe. Trace 757b2906a43381193545fbe76c399a60 had 146 spans including upload and download. |
| Kafka | 21 Orchestra topics and __consumer_offsets showed RF 3. Topic descriptions included minimum ISR 2. Execution 524de2ab-c530-4154-a241-91b6fbede44f returned 55 / 10 / 5.5 during a broker outage. ISR went 3 → 2 → 3. An earlier outage took over 120 seconds and the execution recovered after restoration. Client metadata refresh now runs every ten seconds. |
| Diagnostic and compute loss | 2d5fd758-9668-4775-899d-174b7c375d87 completed without Jaeger. 768769e0-bf71-49ab-98d1-617ea54c7be8 completed with one Orchestrator stopped. |
| API and worker loss | Browser SSE moved to the other API in 1.257 s including fault injection. The first attempt of 78ff5899-295d-44ba-bf52-9e21ba7e7c2a was lost, the next fence rose from 1 to 2. From first claim to successful completion took 58.566 s. Trace 83bdcd5e6ace9c8386dd12d3d91f8b1b included lease expiry, retry, result consumption and workflow success in 74 spans. |
| Scheduler | Standby acquired leadership in 1.891 s. ONCE occurrence 3ec2c02b-1049-5cf2-ba84-4aeb931a4ba1 produced f9758c7b-9830-590d-967b-cd74dda5d6a6. CRON occurrence bc2ef756-1973-5e1a-b38b-32e17b7ab010 produced 1343dfea-c980-5bcb-8a37-5dbc4b15fc9b. Both returned the expected statistics. CRON trace 1dafb894fe002008155d4c62b023b3e2 had 94 spans. |
| Diagnostics | All 19 panels returned series through Grafana's datasource proxy. At one post-fault sample there were 11 scrape targets, one leader, one published retry and one lease expiry. Aggregate consumer lag settled to zero. A separate browser test reconnected in 3.123 s, then blocked all notifications during retry and completion. Polling reconciled attempt two and the terminal timeline (frontend/test-results/recovery-polling.png). The stream test admitted ten connections across two replicas, returned 429 on the next and observed a heartbeat. Revocation closed the test connection in 0.88 s. |

The final repeat reconnected in 1.207 s. Recovery execution bff87eca-ec2d-4bf6-8175-0d6ddc216d25 produced trace 95b33acb7e47fded49780143ed049d09 (73 spans). The browser displayed attempt two and terminal history with the stream blocked. CRON occurrence b67427ac-f154-5158-8757-4bc7be5540f5 produced execution 61286b1b-4406-53e6-bed4-f3439a0df7e0 and trace 7a65babf60aade03ace6ef2aa722c961 (95 spans). API submission or schedule occurrence led through outbox publication, command consumption, dispatch, claim, worker attempt, result publication, consumption and finalization. The test checked parent span IDs on the result consumer. The 19-panel check returned 11 scrape targets, four shared queue series, six worker slots and zero total lag. The observed p50/p95/p99 time to HTTP headers across instrumented services was 8.8/131.7/243.3 ms over the last two minutes including probes. These are diagnostic samples outside a controlled load test.

These IDs identify local test observations only. Traces disappear on Jaeger restart. The checks print new identifiers each time. The existing isolated integration suite separately verifies stale reports, foreign ownership, group failover, concurrent claims, database interruption and rollback. Run it with `uv run --all-packages python tests/run_integration.py` from a development shell. Append `--ui` for the development smoke and browser suite. Screenshots include frontend/test-results/execution-Dark-390.png and execution-Light-1440.png.

Pinned additions use Apache-2.0 for OpenTelemetry, Jaeger and Prometheus, Apache-2.0 and BSD-2-Clause for prometheus-client, AGPL-3.0 for Grafana and BSD-2-Clause for Nginx.
