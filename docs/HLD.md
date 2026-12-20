# Orchestra — High-Level Design

**Version:** 1.0.0  
**Status:** Approved  
**Scope:** Release 1  
**Requirements:** `docs/BRD.md`

## 1. Purpose and scope

Orchestra is a self-hosted distributed workflow orchestration platform with a visual DAG editor, YAML/JSON import/export, built-in tasks and trusted custom Python tasks. Release 1 supports one organization with multiple users and preserves a path to multi-tenancy. No AI, external API credentials or paid services are required. The orchestration engine is implemented by Orchestra, not delegated to Celery, Temporal or Airflow.

## 2. Architectural principles

- Monorepo with independently deployable backend services and a separate frontend.
- N-tier layered architecture within each service; no cross-service imports of internal business logic.
- PostgreSQL is the authoritative durable state store; Kafka is the asynchronous event backbone; Valkey is for ephemeral operations.
- At-least-once delivery, idempotent state transitions, transactional outbox and durable consumer deduplication.
- Immutable published workflow versions, persistent execution state machines and database-backed task leases with fencing.
- Independent worker scaling, recovery from individual service failures and explicit limits on execution guarantees.
- Approximately ten consolidated implementation tasks; detailed algorithms and contracts belong in subsequent design documents.

## 3. System architecture

```mermaid
flowchart TD
    UI[React frontend] -->|REST and SSE| API[Control Plane API]
    API -->|Commands via outbox| K[Kafka]
    S[Scheduler replicas] -->|Scheduled triggers via outbox| K
    K --> O[Orchestrator replicas]
    O -->|Task dispatch via outbox| K
    K --> W[Worker replicas]
    W -->|Task results| K
    W -->|Registration and heartbeat| API
    API --> PG[(PostgreSQL)]
    O --> PG
    S --> PG
    API --> V[(Valkey)]
    W --> B[(Local object storage)]
    API --> B
```

Arrows are logical communication paths, not exhaustive network or deployment specifications. All services emit structured logs, metrics and traces.

### 3.1 Service responsibilities

| Service | Responsibilities | Scaling |
|---|---|---|
| Control Plane API | Authentication, authorization, users, workflow CRUD/versioning, task registry, execution requests and cancellation, schedules, history, monitoring and audit APIs | Horizontal |
| Orchestrator | Initialize executions, resolve DAG dependencies, dispatch ready tasks, consume results, evaluate conditions, coordinate retries, persist transitions and recover interrupted executions | Horizontal, coordinated |
| Scheduler | Cron and one-time triggers, delayed executions, timezone handling, overlap policies and missed schedule recovery | Multiple replicas with leader election |
| Worker | Register capabilities, consume compatible tasks, execute functions, report results, heartbeat, enforce concurrency and timeouts, drain gracefully | Horizontal, capability-based |

The API does not execute tasks or resolve DAG dependencies. Workers do not directly mutate orchestration tables. Functional modules do not automatically become separate microservices.

## 4. Internal architecture

| Layer/package | Responsibility |
|---|---|
| API / consumers / background entry points | Transport, request validation, authentication dependencies and invocation of services |
| Services | Business logic, coordination, transaction boundaries and state transitions |
| Repositories | Database queries and persistence |
| Models | SQLAlchemy ORM mappings |
| Schemas | Pydantic request, response and internal schemas |
| Engine | Independently testable DAG, state machine, scheduling and execution algorithms |
| Infrastructure | Database, Kafka, Valkey, object storage and telemetry clients |

Routes and consumers must not contain business logic. Services must not contain raw database queries. Repositories must not implement business rules. ORM models must not be returned directly through APIs. Flyway exclusively manages schema changes. Avoid circular dependencies and unnecessary abstractions. Workers do not need a repository or ORM layer by default.

## 5. Repository structure

Use `uv` workspaces. Each backend service has its own entry point, configuration, package dependencies, Dockerfile and unit tests. The following is the approved target structure; create files as needed rather than scaffolding empty modules prematurely.

```text
orchestra/
├── services/
│   ├── api/
│   │   ├── src/orchestra_api/
│   │   │   ├── api/
│   │   │   │   ├── v1/
│   │   │   │   │   ├── auth.py
│   │   │   │   │   ├── users.py
│   │   │   │   │   ├── workflows.py
│   │   │   │   │   ├── executions.py
│   │   │   │   │   ├── schedules.py
│   │   │   │   │   ├── tasks.py
│   │   │   │   │   ├── workers.py
│   │   │   │   │   └── router.py
│   │   │   │   └── dependencies.py
│   │   │   ├── services/
│   │   │   │   ├── auth_service.py
│   │   │   │   ├── user_service.py
│   │   │   │   ├── workflow_service.py
│   │   │   │   ├── execution_service.py
│   │   │   │   ├── schedule_service.py
│   │   │   │   └── task_service.py
│   │   │   ├── repositories/
│   │   │   ├── models/
│   │   │   ├── schemas/
│   │   │   ├── infrastructure/
│   │   │   ├── middleware/
│   │   │   ├── security/
│   │   │   ├── exceptions/
│   │   │   ├── config.py
│   │   │   └── main.py
│   │   ├── tests/unit/
│   │   ├── Dockerfile
│   │   └── pyproject.toml
│   ├── orchestrator/
│   │   ├── src/orchestra_orchestrator/
│   │   │   ├── consumers/
│   │   │   │   ├── execution_consumer.py
│   │   │   │   └── task_event_consumer.py
│   │   │   ├── services/
│   │   │   │   ├── orchestration_service.py
│   │   │   │   ├── dependency_service.py
│   │   │   │   ├── dispatch_service.py
│   │   │   │   ├── retry_service.py
│   │   │   │   └── recovery_service.py
│   │   │   ├── engine/
│   │   │   │   ├── dag.py
│   │   │   │   ├── state_machine.py
│   │   │   │   └── condition_evaluator.py
│   │   │   ├── repositories/
│   │   │   ├── models/
│   │   │   ├── schemas/
│   │   │   ├── infrastructure/
│   │   │   ├── exceptions/
│   │   │   ├── config.py
│   │   │   └── main.py
│   │   ├── tests/unit/
│   │   ├── Dockerfile
│   │   └── pyproject.toml
│   ├── scheduler/
│   │   ├── src/orchestra_scheduler/
│   │   │   ├── services/
│   │   │   │   ├── scheduler_service.py
│   │   │   │   ├── trigger_service.py
│   │   │   │   └── recovery_service.py
│   │   │   ├── engine/
│   │   │   │   ├── cron_evaluator.py
│   │   │   │   └── schedule_policy.py
│   │   │   ├── repositories/
│   │   │   ├── models/
│   │   │   ├── schemas/
│   │   │   ├── infrastructure/
│   │   │   ├── exceptions/
│   │   │   ├── config.py
│   │   │   └── main.py
│   │   ├── tests/unit/
│   │   ├── Dockerfile
│   │   └── pyproject.toml
│   └── worker/
│       ├── src/orchestra_worker/
│       │   ├── consumers/task_consumer.py
│       │   ├── services/
│       │   │   ├── execution_service.py
│       │   │   ├── registration_service.py
│       │   │   ├── heartbeat_service.py
│       │   │   └── lifecycle_service.py
│       │   ├── engine/
│       │   │   ├── executor.py
│       │   │   ├── concurrency.py
│       │   │   └── timeout.py
│       │   ├── tasks/
│       │   │   ├── builtin/
│       │   │   └── registry.py
│       │   ├── schemas/
│       │   ├── infrastructure/
│       │   ├── exceptions/
│       │   ├── config.py
│       │   └── main.py
│       ├── tests/unit/
│       ├── Dockerfile
│       └── pyproject.toml
├── packages/
│   ├── common/
│   │   ├── src/orchestra_common/
│   │   │   ├── logging/
│   │   │   ├── telemetry/
│   │   │   ├── config/
│   │   │   └── utilities/
│   │   └── pyproject.toml
│   ├── contracts/
│   │   ├── src/orchestra_contracts/
│   │   │   ├── commands/
│   │   │   ├── events/
│   │   │   ├── enums/
│   │   │   └── envelope.py
│   │   └── pyproject.toml
│   └── sdk/
│       ├── src/orchestra_sdk/
│       │   ├── decorators.py
│       │   ├── registry.py
│       │   ├── context.py
│       │   └── types.py
│       ├── tests/
│       └── pyproject.toml
├── frontend/
│   ├── public/
│   ├── src/
│   │   ├── app/
│   │   │   ├── router/
│   │   │   ├── providers/
│   │   │   └── layouts/
│   │   ├── features/
│   │   │   ├── auth/
│   │   │   ├── dashboard/
│   │   │   ├── workflows/
│   │   │   ├── workflow-editor/
│   │   │   ├── executions/
│   │   │   ├── schedules/
│   │   │   ├── workers/
│   │   │   ├── task-library/
│   │   │   ├── monitoring/
│   │   │   ├── users/
│   │   │   └── settings/
│   │   ├── shared/
│   │   │   ├── components/
│   │   │   ├── hooks/
│   │   │   ├── api/
│   │   │   ├── types/
│   │   │   ├── utils/
│   │   │   └── constants/
│   │   ├── styles/
│   │   └── main.tsx
│   ├── tests/
│   ├── package.json
│   ├── vite.config.ts
│   ├── tsconfig.json
│   └── Dockerfile
├── migrations/
│   ├── sql/
│   └── flyway.conf
├── infrastructure/
│   ├── docker/
│   ├── kafka/
│   ├── postgres/
│   ├── valkey/
│   ├── storage/
│   ├── prometheus/
│   ├── grafana/
│   └── tracing/
├── tests/
│   ├── integration/
│   ├── e2e/
│   ├── performance/
│   └── resilience/
├── examples/
│   ├── workflows/
│   └── custom_tasks/
├── docs/
│   ├── BRD.md
│   ├── HLD.md
│   ├── LLD.md
│   ├── DATABASE.md
│   ├── API_CONTRACTS.md
│   └── IMPLEMENTATION_PLAN.md
├── tasks/
├── scripts/
├── .github/workflows/
├── docker-compose.yml
├── pyproject.toml
├── uv.lock
├── .env.example
├── .gitignore
├── AGENTS.md
└── README.md
```

Shared packages contain only versioned contracts, generic utilities and the developer SDK. They must not contain service-specific business logic. The frontend uses feature-based organization and supports dark and light themes.

## 6. Database architecture

One PostgreSQL instance, with service-owned schemas: `identity`, `workflow`, `registry`, `execution`, `scheduling`, `audit`, `messaging`. Each service uses restricted credentials; no service directly modifies another service's owned tables. Flyway uses a separate migration identity. API reads of execution state and schedule-management operations must respect ownership through explicitly defined read permissions or owner-mediated commands. Messaging tables require ownership isolation per producer/consumer. Exact grants, table ownership and read models are deferred to DATABASE.md and LLD.md.

Transactions atomically persist business changes and outbox records. Outbox publication can duplicate messages; consumers must deduplicate durably and commit offsets only after successful durable handling. No distributed transaction spanning Kafka and PostgreSQL is assumed.

## 7. Communication and Kafka

| Path | Protocol |
|---|---|
| Frontend to API | REST |
| API to orchestrator | Kafka |
| Scheduler to orchestrator | Kafka |
| Orchestrator to worker | Kafka |
| Worker to orchestrator | Kafka |
| Worker registration and heartbeat | Internal REST |
| API to frontend live updates | SSE |

Kafka uses KRaft, consumer groups, versioned envelopes, at-least-once delivery, workflow execution ID partition keys for orchestration events, capability-based task routing, transactional outbox and durable idempotency records. Unrecoverable messaging failures go to dead-letter topics; task terminal failures remain durable execution state. Kafka ordering is per partition, not global. Capability routing must prevent incompatible workers from consuming work they cannot execute. Exact topic layout, retry/backpressure policies, offset handling and event contracts belong in LLD/API_CONTRACTS. SSE authentication and reconnection must be compatible with Bearer tokens; native EventSource header limitations must be addressed in LLD. No gRPC initially.

## 8. Distributed coordination

| Concern | Mechanism |
|---|---|
| Scheduler leader election | PostgreSQL advisory locks |
| Task ownership | Database-backed leases |
| Stale worker protection | Fencing tokens |
| Concurrent updates | Optimistic locking |
| Worker health | Heartbeats with expiration |
| Duplicate processing | Durable idempotency records |
| API rate limiting and caching | Valkey |

Correctness must not depend on Valkey availability. Scheduler leadership requires a dedicated lock-holding session and loss-of-leadership handling. Durable schedule occurrence deduplication is required even during failover. Lease acquisition, renewal, expiry and fencing checks must be atomic where applicable. Fencing prevents stale results from being committed to Orchestra; it cannot undo arbitrary external effects. Exact algorithms and timing values are deferred to LLD.

## 9. Workflow execution

```mermaid
flowchart TD
    A[Execution request] --> B[Initialize durable execution state]
    B --> C[Resolve ready tasks]
    C --> D[Dispatch compatible tasks]
    D --> E[Workers execute]
    E --> F[Persist results and transitions]
    F --> G{Execution terminal?}
    G -->|No| C
    G -->|Yes| H[Finalize execution]
```

Published versions are immutable. Validate DAGs before publication; independent tasks can run concurrently and dependent tasks run only when their conditions are satisfied. Persist workflow/task state, retries and outputs. Recover interrupted executions from durable state. Cancellation is cooperative with enforced timeouts where possible. Support manual, API and scheduled triggers, configurable retries, exponential backoff, conditional branches and terminal failure handling. Arbitrary Python functions may run more than once; exactly-once external side effects are not guaranteed. State transitions and task contracts must make idempotency explicit.

## 10. Worker architecture

Hybrid model: standard workers bundle built-in tasks; trusted custom workers register versioned Python functions through the Orchestra SDK. Route by supported task type/version. I/O-bound tasks use async execution; CPU-bound tasks use separate processes. Use configurable concurrency, process-level isolation, heartbeats, lease expiry, timeouts and graceful draining. Process isolation is not a security sandbox; arbitrary browser-uploaded code is not supported. Worker result delivery must tolerate retries and crashes without relying on direct writes to orchestration tables. Detailed dispatch, result acknowledgement and recovery protocols belong in LLD.

## 11. Artifact storage

Use locally hosted S3-compatible object storage for large task outputs, datasets, files and reports. PostgreSQL stores metadata, durable state and small structured outputs. Kafka carries references rather than large binary payloads. Exact storage product, size thresholds, retention, access policy and orphan cleanup are deferred to detailed design.

## 12. Security

- Email/password authentication with Argon2id password hashing.
- Short-lived JWT Bearer access tokens (proposed default: 15 minutes), held in frontend memory.
- Rotating, revocable refresh tokens in secure HttpOnly cookies; protect cookie-authenticated endpoints against CSRF.
- RBAC: Administrator, Developer, Operator; enforce permissions server-side.
- Separate service credentials and restricted database roles; no secrets committed to source control.
- Environment-based local configuration; secure transport and deployment-specific secret management for non-local environments.
- Persistent security and administrative audit events.
- Trusted worker deployments only; validate task inputs and authorize artifact access.

Exact token claims, refresh rotation, cookie settings, service authentication and permission matrix belong in LLD and API contracts.

## 13. Technology stack and quality

| Area | Selection |
|---|---|
| Backend | Python 3.12, FastAPI, Pydantic |
| Persistence | PostgreSQL, SQLAlchemy, asyncpg, Flyway |
| Messaging | Apache Kafka (KRaft) |
| Ephemeral state | Valkey |
| Artifacts | Local S3-compatible object storage |
| Frontend | React, TypeScript, Vite, React Flow |
| Authentication | JWT, Argon2id |
| Packaging | uv workspaces |
| Logging | Structured JSON; request, execution and task IDs |
| Metrics | Prometheus, Grafana |
| Tracing | OpenTelemetry, Jaeger |
| Tests | pytest, Vitest, Playwright |
| Performance and resilience | Locust, Toxiproxy |
| Quality and CI/CD | Ruff, mypy, GitHub Actions |
| Deployment | Docker Compose |

Use open-source components with no mandatory paid services. Exact versions and resource limits will be validated during implementation.

## 14. Deployment profiles

| Component | Development | Distributed demo |
|---|---:|---:|
| Frontend | 1 | 1 |
| API | 1 | 2 |
| Orchestrator | 1 | 2 |
| Scheduler | 1 | 2 |
| Workers | 2 | 3+ |
| Kafka brokers | 1 | 3 |
| PostgreSQL, Valkey, object storage | Shared local instances | Shared local instances |
| Observability | As needed | Full stack |

Compose profiles/configurations support independent scaling and self-contained demos. The demo profile needs appropriate Kafka replication and acknowledgement settings to demonstrate broker failure tolerance. Multiple API replicas require a suitable ingress/routing mechanism; exact configuration is deferred. Benchmark resource consumption on the target 16 GB development machine before finalizing limits. This is not full infrastructure HA: PostgreSQL and other single-instance dependencies remain failure domains. Do not claim availability during their outage; verify recovery after restoration.

## 15. Verification and demonstration goals

| Scenario | Expected result |
|---|---|
| Worker crashes during a task | Expired lease allows reassignment; stale results rejected |
| Active scheduler fails | Another replica takes leadership without duplicate schedule occurrence |
| Orchestrator restarts | Execution resumes from durable state |
| Duplicate event | No duplicate committed state transition |
| Task fails repeatedly | Configured retry/backoff followed by terminal failure |
| Independent DAG branches | Execute concurrently subject to capacity |
| Dependent tasks | Respect dependency and branch conditions |
| Large workload | Controlled backpressure; measure throughput and latency |
| Add workers | Measure scaling benefit and bottlenecks |
| Network fault | Bounded timeouts and recovery without silent loss of accepted work |
| Kafka broker failure in demo profile | Continue or recover according to replication and availability configuration |
| Local installation | Run sample workflows without external credentials |

Record throughput, queue delay, execution latency (including p95/p99), failure recovery time and resource consumption. Numeric performance targets are not yet approved and must be based on defined workloads and measurements.

## 16. Approval record and next design work

All eleven HLD decisions are approved: monorepo/N-tier; PostgreSQL service-owned schemas; REST/Kafka/SSE; Kafka event architecture; database-backed coordination; persistent DAG execution; hybrid workers; local object storage; JWT/RBAC; observability/testing; Compose profiles.

This document locks high-level choices, not detailed algorithms or unverified performance guarantees. LLD must finalize execution and task state machines, routing and worker claim protocols, scheduler recovery, cancellation, backpressure, outbox/inbox behavior and security details. DATABASE.md defines tables, constraints, ownership and migrations. API_CONTRACTS.md defines REST, SSE and event contracts. IMPLEMENTATION_PLAN.md consolidates delivery into approximately ten tasks with acceptance criteria and manual verification. AGENTS.md records implementation rules for Codex.
