# TASK-04 — Orchestration Engine

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-03 (automated verification reviewed)  
**Next:** TASK-05 — Distributed Worker Execution

## 1. Objective

Implement the core durable, event-driven DAG execution engine. A user submits a published workflow, the API durably accepts it, and Orchestrator initializes its execution, resolves dependencies, dispatches eligible tasks through Kafka and processes valid task results.

The engine must be correct with concurrent Orchestrator replicas, duplicate/reordered events and process interruptions. Real worker function execution and the public/internal claim/renewal endpoints are TASK-05; this task verifies the engine using isolated, valid attempt fixtures.

## 2. References and baseline

Read AGENTS.md and all design documents; focus on LLD.md execution state machines, dependency resolution, messaging and cancellation; DATABASE.md execution/messaging schemas and transaction invariants; API_CONTRACTS.md sections 5, 10 and common conventions; IMPLEMENTATION_PLAN.md TASK-04.

Preserve TASK-01–03 behavior: PostgreSQL database postgres on host 5433, V001–V010, runtime roles, private identity listener, authenticated Kafka with route-specific ACLs, SDK fingerprints, immutable workflow versions, session/capability registry, SeaweedFS and existing frontend. Use the established N-tier structure and uv workspace. No reimplementation of the registry, no unnecessary services, no deletion of volumes or data.

Manual verification is now deferred until TASK-10. Automated verification remains mandatory at each milestone. Reflect this approved process change in the repository instructions if needed; preserve the ten-task plan and user-managed Git pushes.

## 3. Implementation scope

### 3.1 Execution submission and read API

Implement the following public routes under /api/v1 according to API_CONTRACTS.md:

| Method | Route | Success |
|---|---|---|
| POST | /executions | 202 ExecutionAccepted + Location |
| GET | /executions | 200 paginated execution history |
| GET | /executions/{id} | 200 Execution |
| POST | /executions/{id}/cancel | 202 or approved idempotent response |
| POST | /executions/{id}/rerun | 202 ExecutionAccepted |
| GET | /executions/{id}/tasks | 200 paginated tasks |
| GET | /executions/{id}/tasks/{task_id} | 200 TaskExecution |
| GET | /executions/{id}/tasks/{task_id}/attempts | 200 paginated attempts |
| GET | /executions/{id}/events | 200 paginated durable history |

- Reuse current authentication/RBAC, organization filtering, request correlation, safe validation errors and cursor pagination. Admin, Developer and Operator can trigger/rerun/cancel per approved matrix. Check nested resource ownership.
- Validate the published workflow version, nonarchived logical workflow and input parameters against its schema. Never execute a mutable draft. Rerun creates a new run of the original pinned version, with original inputs unless explicitly replaced.
- Require Idempotency-Key for submission/rerun. Canonical request hash scoped to organization/requester and operation; identical replays return the original preallocated execution UUID and acceptance, changed request returns 409. Concurrent identical submissions produce one request and one logical start command.
- Commit the API-owned execution request and API outbox event together before returning 202. Broker availability is not required for a successful durable acceptance. API must not insert or modify Orchestrator-owned execution state.
- GET/list merge accepted but not initialized requests with execution rows without duplicate runs. Expose PENDING with zero counts before initialization. Preserve correct filters and cursor order across the transition.
- Cancel emits a durable workflow.cancel command, not a direct state update. Handle cancellation arriving before workflow.start, duplicate cancellation, terminal states and completion races consistently.

SSE, attempt logs and artifact download endpoints are deferred to their designated tasks.

### 3.2 Durable execution state and initialization

Implement Orchestrator-side models, repositories, services, consumers and independently testable engine algorithms. Follow HLD service structure and existing DB grants.

- Implement workflow/task/attempt state machines exactly matching DATABASE.md and LLD.md. Restrict valid transitions; use explicit state versions, timestamps and history. Terminal states never reopen.
- Consume workflow.start, verify organization, source request and pinned immutable version, initialize execution with its preallocated UUID, create task executions and relational dependency edges, resolve roots, persist lifecycle notifications and inbox record atomically.
- Each DAG node is represented once per workflow execution. Repeated start events, including different event IDs for the same execution, must not duplicate tasks, dependencies or durable effects. An execution initialized as cancelled must never be restarted by a delayed start.
- Independent nodes become eligible concurrently. Persist unresolved dependency counts and per-edge resolution (UNRESOLVED/SATISFIED/INACTIVE/BLOCKED); resolve each outgoing edge at most once. A duplicate result must not decrement a dependency twice.
- Apply approved conditional-node/edge rules, restricted AST evaluation, branch activation and join logic. Resolve inactive/skipped branches transitively; active required failed dependencies block downstream; no indefinite wait on skipped nodes. Treat input/condition errors through explicit state transitions.
- Resolve workflow parameters and upstream output references structurally, including literal escape handling and whole-output references. Reuse TASK-03 schema/definition semantics instead of introducing a second grammar. Validate fully resolved input against the pinned input schema before dispatch.
- Finalize the workflow transactionally when all applicable logical tasks reach terminal states. Preserve independent branch completion, failure and cancellation rules. Store durable history for accepted transitions only.

### 3.3 Bounded task dispatch

- Select READY tasks in priority/creation order using bounded scans and parent-first locking with FOR UPDATE SKIP LOCKED where appropriate. Recheck workflow state, task eligibility, active dependencies, concurrency/capacity and current dispatch generation under lock. Do not lock task first and then parent.
- Use task registry's exact version and deterministic routing group/topic. Registration health/capacity is advisory, not authority to run a function. If no compatible live capacity exists, leave task READY with a useful wait reason and re-evaluate using bounded periodic dispatch. Never route to an incompatible worker.
- Generate a new dispatch generation and DISPATCHED attempt per eligible task, set task DISPATCHED and insert task.dispatch outbox atomically. Attempt number/fencing token/owner remain unset until actual claim; unclaimed dispatch does not consume attempt budget. Prevent multiple active attempts with DB constraints and state guards.
- Preserve resolved input, timeout, priority, durable claim-by timestamp and stable logical idempotency key. Use exact shared command schema. No function source in Kafka. Do not execute Python in Orchestrator.
- Scope a dispatch batch so a registration-only demonstrator cannot cause unbounded queued dispatches. Production worker consumption and lease recovery remain TASK-05/06.

### 3.4 Kafka transport, outbox and inbox

Implement shared versioned Pydantic event envelopes and command/result/lifecycle schemas from API_CONTRACTS.md. Use existing broker configuration, authenticated service principals and restricted ACLs; no worker admin credentials.

| Topic | Purpose |
|---|---|
| orchestra.workflow.commands.v1 | Start/cancel commands |
| orchestra.task.dispatch.{routing_group}.v1 | Compatible task dispatch |
| orchestra.task.events.v1 | Worker result reports |
| orchestra.workflow.events.v1 | Authoritative lifecycle events |
| orchestra.task.control.v1 | Worker-directed control (delivery completed later) |
| orchestra.dead-letter.v1 | Restricted malformed/unrecoverable message quarantine |

- API and Orchestrator publish through their own outbox tables. Claim bounded pending/expired claims in short DB transactions, assign claim ID/expiry, publish outside transaction using stable event ID, mark published only after broker ack and only for matching claim ID. Backoff on transient failures. Never lose durable pending work on publisher crash or outage.
- Use approved partition keys and stable consumer groups, including workflow execution ID for commands/results/lifecycle and task execution ID for dispatch. Configure correct authenticated Kafka connectivity and producer acknowledgements for dev. Ordering is per partition, not across topics; database invariants remain authoritative.
- Consumer processing: validate envelope, begin transaction, durable dedup record scoped to logical handler, apply guarded business change and resulting outbox records, commit; only then advance contiguous Kafka offsets. Handle consumer rebalance, shutdown and restart safely. Do not ack uncommitted work.
- Handle malformed/unsupported events via bounded safe quarantine/DLQ with sanitized data, preserve diagnostics and do not loop on permanently invalid messages. Transient infrastructure failure remains retryable; full resilience/replay tooling is TASK-06.
- Carry correlation/causation IDs and tracing fields; emit structured logs. No secrets or claim proofs in application logs.
- Start real Orchestrator consumer/dispatch/publisher loops and API outbox publisher using lifecycle supervision, bounded batches and graceful shutdown. If the public API has multiple replicas, concurrency-safe claims prevent conflicting publication. Preserve liveness/readiness contracts; do not claim processing readiness for a dead consumer loop.

### 3.5 Result processing, cancellation and task boundary

Result reports are not authoritative until accepted by Orchestrator.

- Implement guarded result handling with exact event payloads and trusted claim-proof verification boundary. Verify current workflow/task/attempt, matching worker session, current fencing token, unexpired lease and deadline, valid state and output schema in the authoritative transition; locking and DB clock follow DATABASE.md. Never trust a worker's finished_at timestamp to extend ownership.
- Complete attempt and logical task, remove lease, resolve outgoing dependency edges, update workflow and insert durable history/outbox in one transaction. Duplicate/stale/forged results are safe rejected/no-op outcomes, never committed success. Validate output size and references; artifact result support is TASK-05.
- On retryable valid failure, persist the approved retry classification and RETRY_WAIT/next_retry_at when budget allows; otherwise FAILED. The full due-retry/recovery loop, expired leases, unclaimed dispatch reclamation and fault injection are TASK-06. State machines must support these future transitions, not fabricate recovery.
- Implement durable cancellation intent, including cancel before initialization, PENDING/READY/undispatched logical tasks and outstanding unclaimed dispatch invalidation. Parent-first locking prevents new dispatch after cancellation. For running attempts preserve CANCELLING semantics, emit control intent via outbox where appropriate; cooperative worker termination, renewal cancellation and timeout recovery complete in TASK-05/06. Do not declare CANCELLED while valid nonterminal work remains.
- Keep the claim/renewal API, real executor, process isolation, heartbeat-to-lease lifecycle and worker result publisher for TASK-05. Isolated test fixtures may create a valid claimed attempt/lease and produce correctly signed test results via the production verifier contract; no public or internal test-bypass endpoint, no unrestricted result acceptance, no fake production worker or synthetic user-visible successes. If proof verification requires a helper/key configuration now, implement the minimum real contract that TASK-05 will use.

## 4. Out of scope

- Real built-in/custom task function execution, worker claim and renewal endpoints, artifact upload/download, worker runtime (TASK-05).
- Comprehensive retry scheduling, expired lease recovery, network fault scenarios and backpressure hardening (TASK-06).
- Scheduler leader election/cron, full UI, SSE, observability stack and final load testing.
- Changing or deleting applied Flyway V001–V010. If an actual schema defect blocks implementation, propose an explicit correction and new versioned migration; do not silently weaken constraints.

## 5. Mandatory automated verification

Run existing static checks, unit tests, real isolated PostgreSQL/Kafka integration, Flyway validation, Compose config, smoke tests and frontend regression. Use Docker strict mypy if native Windows remains blocked.

New tests must cover:
- Idempotent accepted request/replay with same key and conflicting hash, concurrent submit, unauthorized access, invalid params, archived version and rerun.
- Durable 202 when Kafka unavailable, pending read/list before initialization, correct transition to a single initialized execution.
- Duplicate start with same/different event IDs, concurrent initialization, rollback of inbox/business/outbox transaction.
- Sequential DAG, parallel fan-out/fan-in, multiple roots, conditional inactive branches, join with skipped branch, failed dependency, invalid references/schema, finalization.
- Concurrent dispatch across two Orchestrator instances, one active attempt per logical task, priority and bounded selection, no compatible worker, no attempt budget consumed by unclaimed dispatch.
- Outbox crash/republication (simulate failure after broker ack before marking published), reclaimed publisher claim, stable event ID, broker restoration and no silent loss.
- Consumer restart/rebalance and offset commit after DB commit only; duplicate/reordered event handling and malformed quarantine.
- Valid test-claimed result accepted; same result delivered repeatedly cannot double-resolve edges; invalid proof, stale fence, expired lease and inactive workflow cannot commit effects. Use isolated real DB fixtures, not production bypasses.
- Cancel-before-start, cancel-before-dispatch, duplicate cancel, conflict with terminal state and cancellation/dispatch races. Document deferred running cancellation behavior.
- Regression: previous SDK registration, workflow version immutability, identity, Kafka ACL and health behavior still pass.

Provide actual results and reproducible commands for the automated engine scenario using the existing four-task demo DAG. Tests must demonstrate real Kafka/DB state boundaries, not only in-memory calls. Do not claim end-to-end worker execution yet.

## 6. Deferred manual verification — TASK-10

Document in README the steps to submit the published sample workflow with Idempotency-Key, inspect execution/tasks/attempts/history via Swagger and replay submission. Include expected progression PENDING -> initialized RUNNING with READY/DISPATCHED tasks, then correct downstream completion once real workers are implemented. Include cancellation and duplicate checks.

The user will perform these manual tests after the full project is assembled. For this milestone use automated integration evidence instead.

## 7. Acceptance criteria

- [ ] Execution submission, read/history, rerun and cancellation routes implement approved contracts and permissions.
- [ ] Accepted requests, DAG state and dependency transitions are durable and idempotent.
- [ ] Concurrent eligible dispatch produces one active attempt and correct Kafka route.
- [ ] Transactional outbox/inbox and consumer offset handling verified under duplicate delivery/rollback/restart.
- [ ] Valid fixture results drive fan-out/fan-in and terminal workflow state; stale results cannot commit.
- [ ] Cancellation before initialization/dispatch is safe.
- [ ] Real isolated DB/Kafka integration and previous regression checks pass.
- [ ] No premature worker runtime, scheduler, frontend or test-only production bypass.
- [ ] Deferred manual verification and remaining TASK-05/06 limitations are documented.

## 8. Codex completion report

Return implemented scope, actual tests and counts, integration evidence for durability/concurrency, any migrations, decisions, limitations and unmet criteria. Do not commit/push or start TASK-05. Wait for review of the automated summary; user manages Git push. Manual testing is deferred to TASK-10.
