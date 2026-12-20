# Orchestra — Implementation Plan

**Version:** 1.0.0  
**Status:** Approved plan; implementation not started  
**Release:** 1

## 1. Delivery approach

Deliver Orchestra in exactly ten consolidated implementation tasks. Preserve the full approved product scope and production-oriented quality requirements; reduce planning and task-file overhead, not engineering standards.

Each task represents a working, verifiable milestone. Complete backend capabilities first, then the complete frontend, integration, resilience and final release.

### Design authority

- `docs/BRD.md` — product requirements and release scope.
- `docs/HLD.md` — service boundaries, stack, deployment and folder structure.
- `docs/LLD.md` — execution algorithms, SDK, state transitions and failure handling.
- `docs/DATABASE.md` — schemas, constraints, migrations, permissions and transactions.
- `docs/API_CONTRACTS.md` — API, internal coordination, Kafka and SSE contracts.
- `AGENTS.md` — implementation conventions and Codex instructions (to be finalized before coding).

Ensure the approved LLD is present as an actual Markdown file in the repository before implementation. Resolve any conflicting design constraints explicitly; do not silently change approved behavior.

### Task file strategy

**Generate each TASK-XX.md only when that task is about to start, as with ContextOps.** Do not create all ten task files up front. This roadmap defines their boundaries; later task files can incorporate lessons from verified earlier tasks, without changing approved architecture implicitly.

No nested task hierarchy or additional numbered stages. A task may contain a small checklist of implementation items, but it remains one Codex implementation unit.

Each task file includes objective, references, scope, constraints, automated verification, manual verification, expected behavior and acceptance criteria. Do not pre-create empty placeholder code or future task documents.

## 2. Roadmap

| Task | Milestone | Depends on |
|---|---|---|
| TASK-01 | Project foundation | Approved documentation and AGENTS.md |
| TASK-02 | Database and identity | TASK-01 |
| TASK-03 | Workflow management and SDK | TASK-02 |
| TASK-04 | Orchestration engine | TASK-03 |
| TASK-05 | Distributed worker execution | TASK-04 |
| TASK-06 | Reliability and recovery | TASK-05 |
| TASK-07 | Distributed scheduler | TASK-06 |
| TASK-08 | Frontend application | TASK-07 |
| TASK-09 | Observability and integration | TASK-08 |
| TASK-10 | Production hardening and release | TASK-09 |

The order is deliberate. Interfaces introduced early may remain unused by production flows until their implementing task. Test incomplete boundaries with explicit test fixtures, never insecure production shortcuts or fabricated UI data.

## 3. TASK-01 — Project foundation

**Objective:** Start an independently deployable local system following the approved monorepo structure.

**Scope:**
- N-tier service/package skeletons, Python 3.12, uv workspaces, shared utilities/contracts/SDK package locations.
- FastAPI Control Plane API, Orchestrator, Scheduler and Worker entry points; React/TypeScript/Vite frontend skeleton.
- Docker Compose development infrastructure: PostgreSQL 17 (host 5433 to container 5432), Kafka KRaft, Valkey, local S3-compatible object storage; Flyway service/bootstrap wiring.
- Separate configuration, credentials, Dockerfiles, volumes, networks and environment examples. Public ingress excludes internal endpoints.
- Health/readiness endpoints, structured logging, correlation IDs, Ruff/mypy/pytest, frontend lint/typecheck/test/build and initial CI checks.

**Verification:**
- Clean checkout starts infrastructure and service skeletons using documented commands.
- Swagger reachable, frontend renders its shell, configuration fails clearly when invalid.
- Stop PostgreSQL or another required dependency: affected readiness becomes unavailable and recovers after restoration without unnecessary liveness failure or process restart.
- Run automated checks and Docker Compose configuration validation.

**Acceptance:** Local foundation runs reproducibly; every service has a clear boundary; no business logic is prematurely implemented.

## 4. TASK-02 — Database and identity

**Objective:** Establish durable storage and authenticated platform access.

**Scope:**
- Implement approved V001–V010 Flyway migration sequence, roles, enums, tables, tenant-scoped FKs, uniqueness, indexes and least-privilege grants.
- SQLAlchemy mappings/repositories for identity and persistence required now; add domain-specific mappings as related tasks are implemented. Flyway alone manages schema.
- Organization and initial administrator provisioning. Email/password authentication, Argon2id, JWT access tokens, rotating opaque refresh tokens, session revocation, CSRF protection, RBAC and audit logging.
- Scoped service credentials and authenticated internal verification; keep worker credentials separate from user sessions and broker credentials.

**Verification:**
- Clean migration and validation succeed; running migration again makes no unexpected schema changes.
- Database integration tests verify unique/foreign-key/tenant constraints, denied cross-owner writes and credential-hash access.
- Through Swagger or HTTP client: login, protected request, refresh, logout and role denial; exercise token reuse and CSRF rejection.
- Verify no runtime role can create or alter objects.

**Acceptance:** Authorized users and services can authenticate; invalid credentials, forbidden actions and invalid persistence are rejected. Full approved schema exists and migrations are reproducible.

## 5. TASK-03 — Workflow management and SDK

**Objective:** Allow developers to register executable task contracts and build immutable workflows.

**Scope:**
- SDK decorator, task context, callable discovery, type-hint/Pydantic schema generation and canonical contract fingerprints.
- Automatic authenticated worker registration, session identity, capability metadata and routing definitions; setup broker permissions before reporting ready. Use a registration-only test/demo harness until full worker execution is implemented.
- Task registry, contract versioning, metadata retention and conflict detection.
- Workflow CRUD, drafts, optimistic revisions, version publication, cloning, archival, YAML/JSON import/export.
- DAG validation using Kahn's algorithm, restricted conditional expressions, upstream output references and parameter/schema validation.

**Verification:**
- Register example custom task via SDK; task contract appears through API without redeploying platform modules.
- Repeated identical registration is safe; conflicting contract is rejected.
- Create graph with parallel branches and join; publish version; edit draft without changing published version.
- Invalid cycle, unknown dependency, invalid schema, stale revision and unsafe YAML are rejected.

**Acceptance:** A trusted custom task becomes discoverable and a valid versioned workflow can reference it. No browser-uploaded Python execution.

## 6. TASK-04 — Orchestration engine

**Objective:** Implement durable event-driven workflow coordination independently of real worker runtime.

**Scope:**
- Workflow/task/attempt state-machine rules, execution request idempotency, persistent initialization and dependency tracking.
- Kafka commands, result consumers, versioned envelopes, outbox publishers and durable processed-event deduplication.
- READY task selection, bounded dispatch, dispatch generations, task input resolution and conditional branch/join behavior.
- Atomic transitions, optimistic versions, dependency resolution and durable lifecycle events.
- Workflow completion and cancel-before-initialization correctness.

**Verification:**
- Trigger published workflow; inspect accepted request, outbox and initialized execution rows.
- Use isolated test fixtures with controlled valid transitions/results; do not add an authentication or lease-validation bypass to production endpoints.
- Demonstrate parallel eligibility and dependent-node ordering; duplicate start/result cannot double-initialize or decrement dependencies twice.
- Integration test transaction rollback, duplicate outbox publication, consumer restart and conditional skip/join behavior.

**Acceptance:** Persistent DAG engine is correct and testable; compatible dispatch messages and state transitions are durable. Real worker execution is completed in TASK-05.

## 7. TASK-05 — Distributed worker execution

**Objective:** Run real built-in and custom functions on multiple independently scalable worker instances.

**Scope:**
- Standard/custom worker runtime, built-in task library, registration and compatible Kafka routing.
- Atomic claims, attempt numbers, current leases, monotonic fencing tokens and claim proofs.
- Heartbeats, session-scoped capability validation, periodic lease renewal, concurrency slots, independent Kafka polling and result delivery.
- Async and isolated process execution, validated inputs/results, structured task logs and artifact upload/reference handling.
- SDK example custom worker project.

**Verification:**
- Start multiple workers; execute data-generation and processing workflow end to end through API.
- Run parallel tasks on available workers and prove dependency ordering from history.
- Register custom function without platform code changes; execute through capability routing.
- Test concurrent claim contention, stale dispatch and incompatible worker rejection.
- Produce large artifact; verify authorized download and accepted-attempt ownership.

**Acceptance:** Real workflows execute across compatible workers using durable state, valid leases and versioned contracts; complete result history is persisted.

## 8. TASK-06 — Reliability and recovery

**Objective:** Complete failure handling and correctness under concurrent execution and component outages.

**Scope:**
- Reconciliation of expired leases, unclaimed dispatches, due retries, initialization and stalled completion/cancellation.
- Persisted retry policies, exponential backoff/jitter, attempt budget, timeouts and classified failures.
- Stale-fence rejection, worker session restart, duplicate/out-of-order events and dead-letter handling.
- Workflow cancellation, graceful draining, cooperative/isolated process termination and controlled backpressure.
- Result acknowledgement ambiguity, broker/database/storage interruption and recoverable outbox publishing.

**Verification:**
- Kill worker while task runs; replacement attempt acquires a higher fencing token; stale result cannot overwrite accepted outcome.
- Force failure until retry budget is exhausted; inspect all attempt records, backoff and terminal failure.
- Cancel queued/running workflow; verify no new claims, valid terminal states and explicit limits on external side-effect rollback.
- Restart Orchestrator and simulate Kafka/database interruption; accepted workflows recover according to policy.
- Concurrent event, retry, lease expiry and cancellation tests pass.

**Acceptance:** No silent loss of durably accepted workflows within the modeled failure scenarios. No duplicate committed logical effects from stale results. Do not claim exactly-once arbitrary Python execution.

## 9. TASK-07 — Distributed scheduler

**Objective:** Provide reliable scheduled execution using multiple coordinated Scheduler instances.

**Scope:**
- Timezone-aware one-time and cron scheduling; schedule CRUD through owner-mediated authenticated internal API.
- Dedicated PostgreSQL session advisory-lock election and safe leadership loss.
- Durable occurrence deduplication, cursor advancement and transactional start-command outbox.
- ALLOW, SKIP, QUEUE overlap policies and bounded missed-run handling.
- Schedule archival, pinned versions, parameter validation and occurrence history.

**Verification:**
- Create one-time and recurring schedules; inspect occurrences and resulting executions.
- Start two Scheduler replicas; identify leader, terminate it and verify standby takeover.
- Verify uniqueness of scheduled occurrences through failover and accepted-but-not-initialized overlap cases.
- Test overlap policies, missed-run behavior, timezone/DST rules, update revision conflict and archive.

**Acceptance:** Scheduled workflows trigger reliably; Scheduler failover cannot produce duplicate logical occurrences.

## 10. TASK-08 — Frontend application

**Objective:** Provide the complete polished UI over implemented backend contracts.

**Scope:**
- React feature-based structure, responsive layouts, dark/light/system themes and accessible navigation.
- Login, refresh coordination, logout, RBAC UI behavior and protected routes.
- Overview, task library, dynamic schema-based forms, visual React Flow DAG editor, conditional edges, input mapping, retry and timeout controls.
- Workflow draft/publish/import/export, executions and attempts, schedules, workers and drainage, users, credentials and administration.
- Execution details, logs/artifacts and baseline snapshot refresh. Live SSE integration and observability completion in TASK-09.

**Verification:**
- Login and build a workflow visually from SDK-registered task metadata. No hardcoded custom task forms.
- Configure upstream output references, publish, execute and inspect real results.
- Import/export round trip; show validation and revision-conflict errors.
- Verify schedule management, user permission restrictions, worker actions, empty/error/loading states and responsive layout.
- Frontend unit and component tests, typecheck, lint and production build pass.

**Acceptance:** A user can operate the core product through the UI without constructing REST requests manually. UI uses real backend data.

## 11. TASK-09 — Observability and integration

**Objective:** Connect the complete system and make its distributed behavior visible and diagnosable.

**Scope:**
- Authenticated SSE with snapshots, reconnect, token refresh and missed-update reconciliation.
- Live DAG state, execution timelines, logs, retries, worker assignments, trace and artifact links.
- Prometheus instrumentation, Grafana dashboards and OpenTelemetry traces in Jaeger.
- Propagate request/correlation and trace context across REST, outbox, Kafka and workers.
- Distributed Compose demo profile (replicas and three Kafka brokers), resource-conscious configuration, ingress routing.
- Complete built-in and custom demonstration workflows; Playwright end-to-end verification.

**Verification:**
- Follow one workflow across API, Kafka, Orchestrator and Worker spans and structured logs.
- Disconnect SSE and reconnect; authoritative snapshot restores correct status.
- Observe worker utilization, consumer lag, dispatch/queue latency, retries and recovery metrics.
- Start demo profile; test workflow, custom task, schedule and failure recovery from the complete application.

**Acceptance:** The complete product is demonstrable locally and observable end to end. Demo profile does not imply PostgreSQL or object storage high availability.

## 12. TASK-10 — Production hardening and release

**Objective:** Prove reliability and scalability, address observed weaknesses, and publish a reproducible project.

**Scope:**
- Locust workloads, worker scaling comparisons, throughput and p95/p99 latency measurements.
- Toxiproxy network faults, worker/scheduler/orchestrator termination, Kafka broker fault demo, duplicate delivery and recovery tests.
- Database query analysis, index and batching improvements justified by measurements; resource limits for target local machine.
- Security review: permissions, token handling, input/schema limits, artifact authorization, service credentials, Kafka ACLs, redaction and dependency issues.
- Final CI/CD checks, reproducible clean start, README, architecture diagrams, examples, demo instructions and measured benchmark report.
- Document limitations and failure domains honestly. No mandatory external/cloud services or paid accounts.

**Verification:**
- Run full backend, frontend, integration, E2E and resilience suites.
- Compare fixed workload at different worker counts with identical test conditions; record throughput, latency, queue lag, resource use and bottlenecks.
- Quantify recovery time after controlled faults under the configured replication/availability assumptions.
- Fresh clone starts with documented commands and reproduces all supported demos. Check no credentials or generated local secret files are committed.

**Acceptance:** Repository is release-ready for the approved R1 scope, with measured results and documented limitations. Do not substitute invented targets for measurements or declare full infrastructure HA.

## 13. Working procedure and definition of done

For each task, in order:

1. Generate just its consolidated Markdown file using completed-task findings and authoritative design.
2. Feed the task and repository instructions to Codex. Implement only the current milestone and its necessary dependencies.
3. Run automated tests and static checks; fix regressions.
4. Perform manual verification against documented expected behavior.
5. Review changed files, migration compatibility, architecture, security and remaining limitations.
6. User commits and pushes to GitHub manually.
7. Mark the task complete only after evidence passes; then generate the next task file.

Record commands executed, results, known limitations and files changed. A passing build alone is not acceptance. Tests that require later functionality are explicitly deferred with ownership; never mock a completed functionality in the final demo.

No artificial sub-stages, no premature creation of all task files, no unnecessary refactors. If a discovered issue changes approved requirements or contracts, agree on the change and update the relevant design document before implementing it.

## 14. Task file template

```markdown
# TASK-XX — Title

## Objective
## References
## Implementation Scope
## Architectural Constraints
## Automated Verification
## Manual Verification
## Expected Behaviour
## Acceptance Criteria
```

## 15. Effort and progress

Indicative effort allocation: foundation/database/identity 20%; workflow/SDK 10%; distributed execution/reliability/scheduler 40%; frontend 15%; observability/release 15%. This is a prioritization guide, not a fixed schedule.

- [ ] TASK-01 — Project foundation
- [ ] TASK-02 — Database and identity
- [ ] TASK-03 — Workflow management and SDK
- [ ] TASK-04 — Orchestration engine
- [ ] TASK-05 — Distributed worker execution
- [ ] TASK-06 — Reliability and recovery
- [ ] TASK-07 — Distributed scheduler
- [ ] TASK-08 — Frontend application
- [ ] TASK-09 — Observability and integration
- [ ] TASK-10 — Production hardening and release

The approved plan does not assert that any task is implemented or benchmarked. Finalize AGENTS.md and ensure all design Markdown files exist before beginning TASK-01.
