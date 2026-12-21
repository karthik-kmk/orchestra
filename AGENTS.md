# Orchestra — Repository Instructions for Codex

## 1. Project objective

Orchestra is a self-hosted distributed workflow orchestration platform. It lets developers register Python tasks, define and publish DAG workflows, execute them across independent workers, schedule runs and observe reliable execution.

Build a complete production-oriented R1 application, not a disposable POC. Distributed execution, coordination, consistency, failure recovery and scalability are the primary engineering focus.

Constraints:
- No AI, LLM features or mandatory external APIs, cloud accounts or paid services.
- Use open-source packages and infrastructure; verify licenses and pin compatible versions.
- Implement the core orchestration, worker coordination and scheduling logic ourselves. Do not delegate it to Celery, Airflow, Temporal or similar workflow engines.
- One organization with multiple users in R1; preserve organization ownership in the design. Do not claim complete multi-tenant isolation or full infrastructure HA.
- Use the approved N-tier service architecture. Avoid speculative features, excessive abstraction and unrelated refactoring.

## 2. Read the design before coding

The following files are the authoritative approved design:

| File | Authority |
|---|---|
| docs/BRD.md | Product requirements and release boundaries |
| docs/HLD.md | Overall architecture, stack, service boundaries and folder structure |
| docs/LLD.md | Execution algorithms, SDK, state machines and recovery |
| docs/DATABASE.md | PostgreSQL tables, constraints, indexes, migrations and grants |
| docs/API_CONTRACTS.md | REST, internal APIs, Kafka events and SSE contracts |
| docs/IMPLEMENTATION_PLAN.md | Exactly ten implementation milestones and dependencies |
| tasks/TASK-XX.md | Current task scope and acceptance criteria |

Read these files, including relevant diagrams and constraints, before implementation. If required documents are missing or two requirements conflict, flag the issue and request clarification where it changes the design. Do not silently override approved contracts. Task files narrow implementation scope; they do not authorize architectural drift. Explicit user-approved changes take precedence and must be reflected in the corresponding documentation.

## 3. One task at a time

- Implement only the currently requested TASK-XX and necessary prerequisites.
- Do not generate the remaining task files in advance. The user generates each task document as the previous task is verified.
- Do not introduce nested stages, redundant documentation, or speculative empty modules.
- Inspect existing code, working tree and completed tasks before editing. Preserve user changes.
- Follow the task's scope and acceptance criteria. Ask before expanding the milestone or making significant design changes.
- Complete automated checks and provide manual verification steps with expected behavior.
- Never mark a task complete when required checks still fail or are unverified.
- Manual verification is deferred to TASK-10. Automated verification remains mandatory per milestone. The user performs final manual verification and commits/pushes to GitHub. Do not commit, push or open a PR unless expressly instructed.
- Do not run destructive database resets, remove volumes or overwrite user data without explicit permission.

## 4. Stack and repository structure

- Python 3.12, uv workspaces, FastAPI, Pydantic, SQLAlchemy and asyncpg.
- PostgreSQL 17; Flyway migrations; host port 5433 maps to container 5432.
- Apache Kafka in KRaft mode; Valkey for non-authoritative ephemeral operations.
- Locally hosted S3-compatible object storage.
- React, TypeScript, Vite, React Flow.
- Prometheus, Grafana, OpenTelemetry, Jaeger.
- pytest, Ruff, mypy, Vitest, Playwright, Locust, Toxiproxy, Docker Compose and GitHub Actions.

Follow the approved HLD tree:

```text
orchestra/
├── services/
│   ├── api/
│   ├── orchestrator/
│   ├── scheduler/
│   └── worker/
├── packages/
│   ├── common/
│   ├── contracts/
│   └── sdk/
├── frontend/
├── migrations/
│   └── sql/
├── infrastructure/
├── tests/
├── examples/
├── scripts/
├── docs/
├── tasks/
├── .github/workflows/
├── docker-compose.yml
├── pyproject.toml
├── uv.lock
├── .env.example
├── AGENTS.md
└── README.md
```

Use the detailed service trees in HLD.md. Each service has its own src package, entry point, environment configuration, dependency declarations, Dockerfile and unit tests. Shared code contains only generic utilities, versioned contracts and SDK declarations. Never import another service's internal implementation.

## 5. Backend engineering rules

- Keep REST routes, Kafka consumers and scheduling entry points thin; delegate business logic to services.
- Services own use cases, validation, transaction boundaries and state changes.
- Repositories own queries and persistence; do not hide orchestration business rules in repositories.
- SQLAlchemy models represent persistence; Pydantic schemas represent request/response and internal contracts. Never return raw ORM objects as public contracts.
- Keep DAG, state-machine, cron and execution algorithms independently testable in engine modules.
- Avoid unnecessary abstract base classes, factories, and interfaces with only speculative uses. Use explicit dependency injection where it improves testability.
- Use precise type annotations, descriptive names, and focused functions. No broad exception swallowing or silent failure.
- Use async I/O for appropriate database, HTTP and Kafka operations. Do not block event loops with CPU-heavy code.
- Enforce bounded concurrency, batch sizes, network timeouts and backoff. Never hold DB transactions open while making network calls.
- Use structured, classified errors and the approved API problem format. Keep public/internal REST prefixes distinct.
- Use uv to manage Python dependencies and the lockfile. Use the repository's chosen frontend lockfile and package manager consistently.

## 6. Database invariants

- Flyway exclusively creates and evolves the schema. Never invoke ORM create_all/drop_all in application startup.
- Preserve applied migration checksums. Use a new versioned migration for schema changes; do not rewrite migrations already applied in shared environments.
- Follow DATABASE.md for PostgreSQL types, keys, indexes, organization-scoped references and immutable history.
- API owns identity, workflow and registry; Orchestrator owns execution state and leases; Scheduler owns schedules/occurrences. Use owner-mediated commands/REST for cross-service mutations.
- Use restricted service roles. Runtime roles do not own DDL. Workers have no PostgreSQL credentials.
- Database transactions, constraints, row-level locks, optimistic state versions and unique keys enforce correctness. Check affected-row counts and classify conflicts.
- Use consistent parent-first lock ordering and short transactions; recheck eligibility after locking.
- Use database-authoritative time for leases and scheduler coordination. After waiting for locks, use a current database clock for expiry validation rather than stale transaction-start time.
- Do not change organization ownership, published contracts or terminal execution state in place.
- Do not remove data for convenience; retention and deletion must follow approved policy.

## 7. Distributed execution invariants

These rules are non-negotiable:

1. PostgreSQL is authoritative durable state. Kafka carries commands and events; Valkey cannot determine leases, ownership or execution correctness.
2. Use transactional outbox and durable consumer deduplication. Business update and resulting outbox/inbox records commit together. Broker acknowledgements alone do not prove durable execution completion.
3. Assume at-least-once delivery, duplicate and out-of-order messages. Do not claim exactly-once arbitrary Python execution. Commit only contiguous, durably handled Kafka offsets.
4. Published workflow versions and task contracts are immutable. Each execution references exactly one published version.
5. Distinguish logical task execution, dispatch generation and actual attempt. Superseded unclaimed dispatches do not consume execution-attempt budget.
6. A worker must successfully claim a compatible attempt before executing. Maintain one valid lease per logical task; validate session, current attempt, monotonically increasing fence, deadline and state before accepting results.
7. Never reset fencing counters or allow expired leases to be renewed. Reject stale results, even if a stale worker completed its function.
8. Persist retry timing, dependency resolution, cancellation and reconciliation state. Repeated completion cannot resolve an edge twice. Terminal states cannot be reopened.
9. Scheduler leadership uses a dedicated advisory-lock database session; durable schedule-occurrence uniqueness protects failover.
10. Recovery mechanisms must handle worker loss, Orchestrator restarts, unclaimed dispatches, due retries and lost control notifications. Do not silently drop accepted work.
11. Enforce capability-based dispatch routing; compatible workers consume the relevant groups only. Keep worker polling/heartbeats independent of task functions.
12. Use bounded queues, configurable concurrency, safe shutdown and backpressure. No correctness-critical dependency on cache availability.
13. Cancellation is cooperative with enforced isolated-process termination where applicable. It cannot undo external side effects. Fencing protects committed Orchestra state, not arbitrary external systems.

## 8. SDK and task execution

- SDK is an installable Python package, not a service.
- Implement decorator-based registration, function discovery, typed/Pydantic schema generation and immutable task contract fingerprints.
- Trusted worker deployments auto-register metadata and supported versions. The platform stores metadata, not Python source code.
- Built-in and custom tasks use the same contracts. Actual callable logic lives in worker deployments.
- Do not allow arbitrary browser-submitted code, eval/exec or unsafe YAML construction.
- Validate resolved inputs and task results against exact registered schemas. Large outputs use attempt-scoped immutable artifacts; never accept an artifact from a stale/foreign attempt.
- Inject TaskContext without exposing it as user-configurable input. Logical idempotency key remains stable across retries.
- Never describe process isolation as a security sandbox. Custom task functions are trusted and may run more than once.

## 9. Security and API rules

- Public JWT Bearer access tokens are short-lived; frontend keeps them in memory. Refresh tokens are opaque, rotating and revocable, hashed server-side, and stored in HttpOnly cookies with Secure under HTTPS. Apply approved CSRF/Origin checks to cookie-authenticated endpoints.
- Validate credentials, organization, permissions and resource ownership server-side; do not trust client-side roles, session IDs or organization IDs.
- Separate user authentication, worker/service credentials, broker ACLs and database roles. Internal interfaces are not exposed via public ingress.
- Follow API_CONTRACTS.md exactly for field names/types, preconditions, idempotency keys, state transitions, event versions and BIGINT string encoding. Use 202 only after durable acceptance.
- Do not hardcode secrets, API keys or passwords in source, examples or CI. Commit .env.example with safe placeholders, not .env.
- Redact passwords, tokens, claim proofs, credentials and sensitive task values from logs, traces and problem responses.
- Use safe schema/graph parsing and configurable limits. Validate artifact access and ownership.
- Do not weaken authentication, fencing or authorization to make tests/demo pass. Use explicit isolated test fixtures for incomplete features.

## 10. Frontend rules

- For TASK-08, aim for a clean, modern, classy, futuristic 2026 SaaS aesthetic. Use restrained color and typography, polished light/dark/system themes, dense readable workflow and monitoring views, and clear interaction states. Avoid a generic template appearance.

- Follow feature-based React architecture from HLD.md; use TypeScript, reusable components and consistent theme tokens.
- Provide a modern, polished UI supporting light/dark/system themes, accessibility, responsive layouts and loading/empty/error states.
- Use real API contracts and backend data. Test fixtures and examples must not impersonate live metrics.
- Use React Flow for the visual DAG editor. Keep visual layout separate from canonical executable definition.
- Build task configuration dynamically from registered JSON Schema; support literal values and upstream output mapping. New custom task contracts require no frontend code changes.
- Implement validation, stale draft conflict handling, authenticated navigation and RBAC-aware controls.
- SSE client attaches Bearer authentication and reconnects with snapshot reconciliation. Notifications are hints, not authoritative state; never assume all events were delivered.
- Coordinate token refresh and handle expired sessions. Do not persist credentials in browser localStorage.

## 11. Observability, infrastructure and quality

- All services emit structured JSON logs with service, request/correlation, execution and attempt identifiers where relevant.
- Propagate OpenTelemetry trace context across HTTP and Kafka. Use Prometheus and Grafana; do not use execution IDs as high-cardinality metric labels.
- Liveness checks process responsiveness; readiness checks required dependencies. Avoid restart loops during dependency outages.
- Development and distributed demo profiles must remain fully self-hosted. Demo uses multiple service replicas and Kafka brokers; document single-instance infrastructure limitations.
- Add unit tests for pure logic, integration tests for real PostgreSQL/Kafka behavior, E2E tests for complete workflows and resilience tests for faults.
- Follow task-specific checks, plus existing relevant regression suites. Run Ruff, mypy, pytest, frontend lint/typecheck/test/build, Flyway validation and Docker Compose config checks when applicable.
- Verify actual resource consumption and benchmark performance with Locust and controlled fault injection. Record workload, replica counts, throughput, p95/p99, error rates, recovery and limits; never invent results.
- Do not skip failing tests, weaken assertions or disable lint/typechecking to hide defects. Explain any environment limitation and provide exact follow-up verification.

## 12. Completion report for each task

Return a concise implementation summary:

1. What was implemented and important files changed.
2. Commands executed and actual results (including failed/not-run checks).
3. Manual verification steps and expected behavior, preferably with concrete commands or endpoints usable from the user's Windows/PowerShell environment.
4. Relevant limitations, decisions and deviations from approved documents.
5. Whether acceptance criteria are satisfied, or what must still be fixed.

Stop after the requested task. Await user verification before starting the next task.

## 13. Definition of done

The active task's acceptance criteria are implemented and evidenced; relevant tests, checks and migrations pass; architectural/security/consistency invariants are preserved; documentation reflects actual behavior; no secret or unrelated change is committed. Anything unverified must be stated clearly rather than presented as complete.
