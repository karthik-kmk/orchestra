# TASK-09 — Observability and Integration

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-08 (automated acceptance approved)  
**Next:** TASK-10 — Production Hardening and Release

## 1. Objective

Make the complete Orchestra application demonstrable and diagnosable end to end. Connect real-time execution updates, durable execution history, correlated logs, operational metrics and distributed traces. Prove the replicated system works using a self-contained local demonstration profile, real workflow inputs/outputs, and controlled component failures.

This milestone must make the distributed systems guarantees visible, not merely add monitoring containers or static dashboards.

## 2. Design authority and baseline

Read AGENTS.md, docs/BRD.md, docs/HLD.md (especially deployment profiles), docs/LLD.md, docs/DATABASE.md, docs/API_CONTRACTS.md (especially sections 10–12) and docs/IMPLEMENTATION_PLAN.md TASK-09. Inspect the existing repo and use the established N-tier services, shared packages, contracts, runtime roles and frontend features.

TASK-08 baseline: complete React UI, secure session handling and RBAC, actual SDK-derived DAG authoring, workflow/scheduler/worker/admin actions, snapshot polling and authorized artifacts/logs. Final real-stack Playwright workflow produced {total:55,count:10,mean:5.5}; 15 frontend tests, 71 Python tests, strict mypy on 105 files, 13 validated migrations, zero reported npm vulnerabilities. Final browser regression passed. Preserve the polished dark/light/system design, all existing data and volumes, and existing public and internal contracts.

Use open-source local tooling only; no paid service, AI or external credentials. Existing default local development setup remains usable, including PostgreSQL host port 5433 and separate runtime roles. Prefer no migration; if essential, explain it and use new forward-only Flyway migration per AGENTS.md. Never edit V001–V013.

User manual verification remains deferred to TASK-10. TASK-09 automated end-to-end/failure tests are mandatory. Formal performance benchmark, final release security hardening and manual sign-off remain TASK-10.

## 3. Authenticated real-time execution updates

### 3.1 Server SSE endpoint

Implement the locked GET /api/v1/executions/{id}/stream contract. Reuse existing authorization and execution repositories, not a second source of truth.

- Authenticate Bearer access token and authorize organization/resource before returning stream. Handle accepted-but-uninitialized executions. Reject invalid/expired tokens, unauthorized/cross-tenant access according to normal API problem details. Never pass tokens via URL.
- Return text/event-stream, Cache-Control: no-cache, no compression/proxy buffering that delays events. Emit initial execution.snapshot notification and heartbeat comments (proposed 15s, configurable). Support authorized notification types and payloads from API_CONTRACTS.md: workflow.status_changed, task.status_changed, task.retry_scheduled, execution.refresh_required. Use decimal-string state versions; never leak claim proofs, raw input/log payloads or storage secrets.
- Treat notifications as invalidation hints, not complete durable history or authoritative state. Read committed DB state/history using bounded queries. If Valkey ephemeral fanout is used, scope channels and handle missed/duplicate/reordered updates and outage; no correctness dependency on cache. A bounded authoritative DB-based polling notification approach is acceptable if efficient and documented. Do not use max(BIGINT event ID) alone to guarantee ordered delivery: sequences may allocate before commit. Last-Event-ID is advisory; reconnect may send fresh snapshot.
- Recheck authorization and current role/session policy at bounded intervals and close on token expiry, revocation/deactivation, authorization loss, shutdown or disconnect. Release resources promptly, do not hold a DB transaction/connection for entire stream. Bound concurrent streams, per-user/global limits where appropriate, subscriber queues, query/refetch cadence and maximum event size; slow clients must not cause unlimited memory growth.
- Support multiple API replicas. Each may serve connection without sticky session and without shared process memory; reconnection to another replica must recover from durable state. Keep normal API readiness/liveness and error handling. No new public internal event endpoints.

### 3.2 Frontend live monitoring

Integrate fetch-based SSE into existing typed API/auth/query architecture. Native EventSource cannot attach the required Authorization header; use authenticated fetch stream, safe incremental SSE parser, AbortController and existing refresh coordination.

- On detail entry and reconnect authenticate, fetch authoritative execution/tasks snapshot, subscribe and reconcile notifications/refetch with throttled, coalesced invalidation. Handle split UTF-8/chunks, multiline data, heartbeat, unknown/malformed events, duplicate/stale/out-of-order notifications and version gaps safely. Do not let older REST responses regress a newer displayed state. Continue bounded periodic snapshot reconciliation even when connected.
- On disconnect, network error, proxy timeout or expired token use bounded exponential reconnect backoff with jitter and coordinated refresh. Honor Retry-After; 403/terminal auth failure stop stream and follow existing protected-route handling. Cancel old connections/timers/refetches on navigation/logout/session replacement; do not create duplicate streams on rerenders. When stream unavailable, retain bounded snapshot polling from TASK-08 and show honest fallback/stale status. Do not pretend polling is live SSE.
- Update DAG states, worker assignments where actually available, attempt counts/retry due, execution history, timeline and selected task/log views with real data. Logs remain authorized paginated API data, not necessarily lossless realtime; tail/follow as appropriate. Preserve graph selection/zoom, scroll and user edits. Display discreet connection state (live/reconnecting/polling/offline), last refresh and terminal state; stop unnecessary polling when terminal, provide refresh.
- Show artifact links and trace correlation/links only when real authorized data supports them. Prefer existing execution/correlation identifiers; do not invent trace IDs or expose private claim/lease data. Any necessary additive API field must follow locked contract approval rules with tests and docs. External local Grafana/Jaeger links must be configured, usable only in intended local/admin diagnostic context; no arbitrary URL injection or embedded credentials. Preserve responsive design/accessibility and authentic errors.

## 4. Observability instrumentation

### 4.1 Prometheus metrics

Use consistent shared instrumentation with validated settings. Scrape API, Orchestrator, Scheduler, Worker replicas and relevant broker/consumer statistics. Private metrics endpoints or dedicated internal listener only; public ingress must not expose /metrics or private service routes. Use process-safe metric registration in each service, correct aggregation across replicas, and clear metric names/units. Metrics must reflect actual operations and committed results, not fixture counters or UI-derived guesses.

Required operational coverage (choose consistent explicit metric names and document semantics):
- API request counts, errors/status classes, active requests, request-duration histograms by normalized route/method; readiness/dependency indicators and SSE active/reconnect/failed streams as measurable.
- Workflow acceptance and terminal status, task dispatch/claim/completion, retries scheduled, lease expiry/recovery, stale/duplicate results, cancellation/DLQ, dispatch queue delay and execution/attempt duration histograms. Distinguish transport messages, claimed attempts and committed logical outcomes; increment transition metrics after successful commit, avoid retry double-counting within process where practical. Document process-restart/aggregation limitations; DB remains authoritative for exact audit counts.
- Outbox pending/claimed age/backlog, publication attempts/failures and latency; Kafka consumer lag (actual broker/end-offset vs committed offset or supported exporter), delivery/processing failures. Avoid synthetic lag based on message timestamps. Label per bounded logical group/service; dynamic task-version routes and topics can proliferate, so aggregate/filter and cap tracked series. Explain units and missing-data behavior.
- Scheduler role/leadership, transition count, occurrence acceptance/skip/queue, misfire and schedule lateness; distinguish leader-only gauge from sum across replicas.
- Worker availability and active slots/capacity/utilization, claims/results/errors, task duration, renewal/ownership loss, backpressure and bounded buffer observations. If combining worker registry and runtime signals, label source semantics; avoid double-counting. Expose storage operation errors/latency and DB dependency/pool health as appropriate.
- Use counters/gauges/histograms correctly, seconds/bytes/count units, meaningful histogram buckets. No execution ID, task ID, worker session UUID, raw URL, email, token, unbounded exception text, arbitrary custom task name or input as metric label. Use bounded status/classification/operation/service dimensions; replica identity may be assigned by scrape target. Never add metrics writes to correctness-critical DB transactions. Monitoring failure must not stop workflows or block results.

### 4.2 Grafana

Provision actual Prometheus datasource and reproducible dashboards from tracked local configuration; no manual dashboard setup required. Pin images/versions after compatibility checks; use local auth/credentials from supported configuration and no public unauthenticated diagnostic exposure.

Create coherent dashboards or organized sections:
1. Platform health: API request rate/error rate and p50/p95/p99, service/replica readiness, active workflow/worker state.
2. Workflow/worker operations: queue depth/delay, throughput with clear meaning, execution/attempt duration, retries, lost leases, task outcome, worker utilization.
3. Kafka and reliability: consumer lag, outbox backlog/age, publication failures, stale/duplicate protection, DLQ/recovery.
4. Scheduler: leader indicator, occurrence outcomes, queued/missed schedules, lateness and failover events.

Use appropriate PromQL rate/increase/histogram quantile and aggregation, handle restarts and absent series honestly (no fake zeros where unavailable). Use consistent units, time range and labels, sensible refresh. Verify each core panel returns actual sample series after demo workload/failure. Document datasource/metric map and how to open dashboards. Do not add a separate custom dashboard that pretends to replace Grafana or expose unrestricted Prometheus querying via public API.

### 4.3 OpenTelemetry + Jaeger and correlated logs

Use OpenTelemetry instrumentation and local Jaeger trace backend with compatible OTLP path; optional collector only if useful for reliable bounded export/config. Preserve existing structured JSON logs and request IDs.

- Trace API ingress, internal HTTP, durable submission/outbox, broker send/receive/processing, Orchestrator initialization/dispatch/result/finalization, scheduler occurrence/start, worker claim/task execution/result publication and artifact operations (reasonable granularity). Include meaningful service name, instance identity, environment, span status and bounded safe attributes.
- Propagate W3C traceparent/tracestate across HTTP and Kafka headers, and persist necessary context across asynchronous durable outbox boundaries using existing approved metadata fields. Do not invent trace context when absent; validate and cap externally supplied headers, avoid sensitive baggage, never treat trace context as authentication. Preserve stable event/correlation/causation IDs and execution/task/attempt IDs. Use span links/parent relationships appropriate to fan-out, retries, redelivery and delayed asynchronous processing; don't keep a single span open for days or claim retries are exactly once.
- Ensure context survives producer restart/outbox recovery, worker subprocess boundaries where applicable, and has clean detach/reset in async processing. At minimum link a real workflow from API acceptance through Kafka, Orchestrator, worker task and result acceptance. Scheduled execution trace originates at occurrence processing; show route to terminal result. Separate retry attempts and worker losses distinguishable by safe attributes and logs.
- Add trace_id/span_id to correlated structured logs when available, and appropriate request/correlation/workflow/task/attempt identifiers without changing contracts or leaking tokens, cookies, passwords, raw sensitive parameters, claim proof or presigned credentials. Never attach raw HTTP bodies, secrets or arbitrary log messages as trace attributes. Ensure trace/debug endpoints stay local or appropriately protected.
- Configurable sampling/export, bounded batch queue, timeout, retry and clean shutdown. Local demo sampling sufficient to reliably diagnose tested workflow (document sampling); Jaeger/collector or metrics outage must degrade telemetry without slowing/blocking correctness-critical application work. Test service continues with telemetry disabled or unavailable. Don't claim traces provide complete audit coverage.

## 5. Distributed Docker Compose demonstration profile

Retain current one-broker development stack and procedures. Add an explicit, independently runnable distributed profile/override consistent with locked HLD:

| Component | Demo count |
|---|---:|
| Frontend | 1 |
| Public API | 2 |
| Orchestrator | 2 |
| Scheduler | 2 |
| Workers | 3+ (standard/custom compatible workers as needed) |
| Kafka KRaft brokers | 3 |
| PostgreSQL, Valkey, SeaweedFS | Shared single instances |
| Prometheus, Grafana, Jaeger | Local observability stack |

Use explicit Compose commands and non-colliding ports/networks/volumes, scalable service names, private internal routes, health checks and readiness. Run demo on target 16 GB machine with resource-conscious memory/CPU/JVM heap and telemetry retention defaults; record observed resource consumption and any hardware constraint, not imaginary throughput. Keep startup bounded, image versions pinned, Flyway startup/migrate idempotent. Separate project/volumes for isolated tests; never repurpose an existing single-broker Kafka volume into a new cluster or wipe user data.

- Provide appropriate local ingress/reverse proxy for two API instances, same-origin UI/API where appropriate, correct auth cookies, forwarded origins/headers, body/timeouts and streaming without proxy buffering. Ensure public ingress denies internal coordination and metrics routes, preserve all existing authorized frontend actions and role checks. Use documented health-aware routing/failure behavior; no requirement for sticky SSE. Keep private identity/scheduler/orchestrator routing functioning across replicas.
- Configure three KRaft nodes with unique IDs, consistent cluster ID/quorum/bootstrap/listeners and broker authentication/ACLs. For demo application topics (including dynamically provisioned dispatch routes) use replication factor 3, min ISR 2 and producers acks=all; verify actual topic configs/replica assignment, internal topic durability settings and ACL provisioning. Preserve single-broker dev RF=1/min ISR=1. Do not silently relax RF/min ISR or bypass auth to make failure test pass.
- Verify one broker loss with remaining quorum/ISR: observe leader movement, lag/outbox recovery and actual workflow progress or bounded transient failure and recovery according to config. Restore broker and verify ISR recovery. If quorum/ISR unavailable, accepted work remains durable, resume after restoration; no claim of uninterrupted availability below minimum. Check Kafka metadata/resolution from each service and all replicas.
- Verify concurrent API instances sharing identity/session DB/token signing config, Scheduler election, Orchestrator locking and worker routing under load of demo workflows. No hardcoded replica endpoint preventing failover. Protect local observability links and credentials; document default/optional ports and how to avoid collisions.
- Document explicitly: replicated compute/messaging demonstration is not full platform HA. PostgreSQL/Valkey/SeaweedFS and local machine are shared failure domains; recovery can require dependency restoration. No Kubernetes or cloud deployment in this task.

## 6. Demo workflows and user experience

Provide reproducible, version-controlled, safe example workflow definitions and SDK code/registration instructions, using actual registered task contracts and no external services. Prefer reusing existing examples and built-in tasks instead of new parallel demo infrastructure.

Include:
- Built-in data pipeline (generate, transform/validate, parallel branch, aggregate, report artifact). Known deterministic outputs/size/checksum or independently computed expected result.
- Custom statistics SDK workflow already verified (55/10/5.5), demonstrating exact version registration, schema-driven authoring and execution on compatible workers.
- A bounded recovery demo with retryable failure and/or long-running task for controlled worker kill and reassignment; inspect attempts/fence via authorized diagnostics, retry wait and final result. No arbitrary shell execution in production UI; inject faults via isolated Compose/demo commands.
- Schedule demo with ONCE and CRON plus visible occurrence history/overlap behavior where useful.

Provide one clear launch/setup path (PowerShell-friendly) including credentials/bootstrap, worker registration, sample import/publication, runs, monitoring URLs and cleanup. Prefer idempotent safe setup and explicitly prompt/generate secrets rather than commit credentials. Do not automatically create test users or demos inside existing user development data without user action. Demo artifacts/tests must be isolated, with bounded workload and predictable expected results.

Keep Orchestra's existing premium SaaS UI consistent; add only necessary live status and monitoring navigation/linking. No fake charts, decorative telemetry counters or misleading availability badges. Manual visual review is still deferred to TASK-10; automated visual regression on affected pages remains required.

## 7. Required automated verification

Retain all TASK-01–08 checks. Add deterministic tests for stream auth, parsing/reconnect/resync, version/order safety and teardown; bounded subscribers and telemetry label/redaction/trace propagation; actual metrics semantics, role gauges and configuration. Use fixtures only for deterministic races/negative paths, not fake successful demo or fabricated dashboard evidence.

Run isolated real distributed profile and actual browser workflows with two API, two Orchestrator, two Scheduler, three or more workers and three brokers. Capture real sanitized evidence, bounded condition-based polling, cleanup in finally blocks. Do not stop user's original stack or delete its data.

| Scenario | Required evidence |
|---|---|
| Live UI | Real workflow created/published/run via browser; SSE active, graph/timeline/task status and retry/attempt details converge to actual persisted state without manual refresh. Test both themes and responsive affected views. |
| SSE reconnect / missed updates | Interrupt stream or API replica while task transitions; reconnect (including another replica), fresh snapshot and periodic refresh restore correct final status. Duplicate/out-of-order/version-gap notifications cannot regress UI; polling fallback works. |
| SSE security and resource limits | Missing/invalid/expired token, cross-org/resource denial, authorization revocation, refresh and logout/session replacement; heartbeat, disconnect cleanup, bounded concurrent streams, no tokens in URLs/logs. |
| Trace end to end | Real execution/correlation/trace IDs and Jaeger evidence of API -> outbox/Kafka -> Orchestrator -> worker -> result/finalization, actual span relationships/links. Scheduled run and retry path traceable; context preserved on redelivery/restart. |
| Metrics / dashboards | Actual Prometheus scrape of replicas, workload and injected failure generate nonempty expected metric series; real consumer lag, dispatch/queue latency, worker utilization, retry/lease expiry and scheduler role. Verify Grafana queries/panels, no high-cardinality labels/secrets. |
| Telemetry outage | Stop diagnostic backend/export path in isolated stack; workflow correctness and latency remain bounded, logs/health report degradation as applicable, telemetry resumes. No persistent unbounded export backlog. |
| Broker failure | Prove topic RF=3/min ISR=2, kill one broker, run or recover actual workflow and verify no duplicate logical result; restore broker and ISR; check lag/backlog. Distinguish transient from unavailable quorum/ISR. |
| Worker / Orchestrator failure | Kill owning worker during execution; replacement claim higher fence, stale result rejected; restart Orchestrator and verify accepted workflow recovery; observe retry/lease metrics and UI updates. |
| Scheduler failover | Kill leader while recurring schedule active; standby takes over, unique occurrences, correct real execution outputs and metrics. |
| Multi-API ingress | Both replicas serve authenticated requests, fail one while using UI/refresh/SSE; routing recovers, no public private routes/metrics; consistent sessions and authorized actions. |
| Complete demo | Built-in artifact, SDK custom, scheduled and recovery workflows, verified actual outputs/history, authorized downloads. Playwright end-to-end on demo profile incl auth, real authoring and monitoring; existing UI admin/security regressions preserved. |

Capture identifiers, measured local failover/reconnect/recovery time, actual metric samples and trace span evidence, screenshot paths or sanitized reports. Record hardware and configuration; not production SLA. Do not silently skip three-broker or multi-replica testing due to resources; adjust bounded configuration and report unresolved limitation if blocked.

Run all existing checks plus new suites:
- uv sync --locked --all-packages, Ruff lint/format, strict mypy (approved Docker fallback), Python pytest.
- Existing integration/fault suite, frontend browser suite, new true distributed integration/E2E suite; document commands.
- Flyway migrate, validate, repeat migrate, previous checksums unchanged.
- Docker Compose config for development and demo, smoke checks for both, confirm actual replica counts/health and no disposable resources left.
- Frontend lint, strict typecheck, Vitest, production build, npm audit, accessibility/responsive regression for affected screens.
- git diff --check; no secrets or bulky evidence in Git; update CI for reproducible appropriate checks without requiring expensive full demo on every unit run (document opt-in integration command).

## 8. Documentation and acceptance criteria

Update README and concise observability/demo docs with architecture, actual launch commands, port map, resource settings, metrics dictionary, Grafana/Jaeger instructions, sample workflow setup, failure demonstrations and expected outcomes, SSE reconnect behavior, trace/log correlation, cleanup and limits. Add troubleshooting for failed broker quorum, unavailable telemetry, auth/SSE and unavailable workers. Clearly separate default development and replicated demo, and preserve local data. Manual testing checklist for TASK-10 references these docs; do not claim user manual verification.

- [ ] Authenticated SSE contract implemented across replicas, bounded and secure, with real frontend reconnect/snapshot reconciliation and polling fallback.
- [ ] Prometheus metrics and provisioned Grafana dashboards show real workload, latency, consumer lag, worker utilization, outbox/recovery/retry and Scheduler signals.
- [ ] OpenTelemetry traces in Jaeger and structured logs correlate real workflows across REST/outbox/Kafka/Orchestrator/worker boundaries with safe metadata.
- [ ] Distributed demo profile actually runs approved replica counts, three Kafka brokers and appropriate durability configuration, private routing and resource limits.
- [ ] Real built-in/custom/scheduled/recovery demos execute and remain diagnosable; controlled broker, worker, Scheduler, Orchestrator and API failures recover according to policy without duplicate committed logical results.
- [ ] Telemetry unavailability does not compromise workflow correctness; security/role boundaries and existing UI design retained.
- [ ] All previous regressions and new integration/Playwright/visual checks pass, evidence is reproducible and isolated resources cleaned up.
- [ ] README/demo and monitoring docs updated with actual measurements, failure limits and deferred manual checks.

## 9. Completion report and boundaries

Return implementation summary, exact automated verification counts, actual demo topology/health, workflow/occurrence IDs and expected vs actual results, real SSE reconnect evidence, trace IDs/span path and Grafana metric evidence, broker/topic/ISR and leader/worker/API recovery observations, resource measurements, migration/configuration choices and any limitations or unmet criteria.

No production SLA, exactly-once arbitrary Python or full infrastructure HA claims. Do not implement TASK-10 formal load benchmark/release hardening, cloud deployment or new product features. Do not commit/push, generate TASK-10 or claim manual testing. Await review of automated completion summary.

If usage limit interrupts implementation, preserve working tree and isolated test state safely; resume incomplete work after inspection, without resetting existing changes or skipping acceptance criteria.
