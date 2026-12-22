# TASK-06 — Reliability and Recovery

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-05 (automated acceptance criteria reviewed and approved)  
**Next:** TASK-07 — Distributed Scheduler

## 1. Objective

Make accepted workflows recover automatically from worker loss, connection interruptions, duplicated or reordered messages, missed dispatches, and Orchestrator restarts. Complete durable retry scheduling and reconciliation without weakening task ownership, cancellation, data isolation, or the existing DAG engine.

By the end of this task, demonstrate real workflows recovering from controlled failures using the local Docker Compose stack, actual worker processes, PostgreSQL, Kafka and SeaweedFS. No required external services.

**Guarantee:** Under the modeled recoverable failures, durably accepted workflows must not be silently lost. Logical result acceptance is protected by transactions, idempotency and fencing. Arbitrary Python execution and external side effects are not exactly-once; retryable functions must be safe to execute more than once.

## 2. Design authority and baseline

Read AGENTS.md, docs/BRD.md, docs/HLD.md, docs/LLD.md, docs/DATABASE.md (particularly section 12), docs/API_CONTRACTS.md (particularly sections 5, 8–10, 12) and docs/IMPLEMENTATION_PLAN.md TASK-06. Inspect the real repository and reuse existing services, shared contracts, repositories and state-transition functions. If a locked contract conflicts with the implementation, report it rather than silently redefining it.

TASK-05 reported:
- Real execution across two custom workers and one standard worker, including parallel DAG branches, persisted attempts/logs and verified final output.
- Atomic claims, lease renewal, signed claim proofs, fencing, worker isolation, bounded execution, stable result event IDs and contiguous Kafka offset handling.
- Real large artifact upload/download, checksum validation and accepted-attempt ownership.
- 44 passing Python tests, strict mypy on 84 files and successful integration/smoke suites.
- Flyway V001–V011 validated; no TASK-05 migration.

Preserve these capabilities, all development data, service credentials, volumes and existing public/internal contracts. PostgreSQL local administrator connection remains postgres/postgres/postgres on host 5433; runtime roles stay scoped. Manual verification remains deferred to TASK-10.

## 3. Implementation scope

### 3.1 Durable reconciliation

Run a bounded, cancellable periodic reconciliation loop in the existing Orchestrator, independently of Kafka consumer delivery. It must resume on process startup and after recoverable infrastructure outages; avoid overlapping local ticks and busy polling. Follow locked defaults and configuration (reconciliation 5s, lease 30s, renewal 10s, heartbeat 5s, unhealthy after 15s unless approved configuration overrides them). Allow shorter validated intervals in isolated tests.

Use PostgreSQL as the correctness authority, never Valkey locks or an in-memory timer. Multiple Orchestrator instances must safely reconcile concurrently without requiring a singleton. Use existing due-time indexes where applicable and bounded, deterministic candidate selection with fair progression. Avoid repeatedly selecting unready items at the expense of other candidates.

For each candidate:
- Discover IDs without holding task locks; acquire workflow, task rows in consistent UUID order, attempts/leases and affected dependency rows in the established parent-first order. Use SKIP LOCKED where appropriate and recheck all eligibility predicates.
- Use authoritative database time after locks are acquired (clock_timestamp() where required). No network calls while holding transition locks.
- Reuse guarded transitions; commit changed state, state_version increments, dependency effects, execution history and corresponding outbox events in the same transaction. Roll back the entire transition on failure.
- Treat stale scans, concurrent completion and already-reconciled candidates as safe no-ops. Handle transient DB errors with bounded retry/backoff and retain readiness semantics.

Implement reconciliation paths for:
1. Expired RUNNING leases and exceeded deadlines.
2. Overdue unclaimed DISPATCHED attempts.
3. Due RETRY_WAIT tasks.
4. Accepted but uninitialized execution requests, including cancellation before start.
5. READY tasks, dependency resolution/finalization and stalled workflow completion or cancellation, where applicable.

Recover initialization from the authoritative durable submission/source and existing outbox using authorized source checks; never fabricate an execution from an unverified event. Preserve pinned immutable version, input and original execution ID. Do not start scheduler occurrence processing in this task. Use existing source-validation grants and approved cancellation marker/source path. If dependency counters can drift, verify against durable edge resolutions under locks and repair only deterministically; surface invariant violations rather than inventing success.

### 3.2 Expired ownership and unclaimed dispatch recovery

For a RUNNING attempt:
- Recheck current attempt, lease, fence, task/workflow state, lease expiry and deadline under lock. Renewal before expiry must not be mistaken for loss. Use the approved precedence for timeout versus lease loss; classify overdue deadline TIMED_OUT and lost lease LOST, respecting cancellation.
- Invalidate the authoritative lease, finalize the attempt and record the reason. Select RETRY_WAIT or terminal FAILED/CANCELLED as appropriate to the pinned retry policy, classification, budget and parent state.
- Preserve attempt history, attempt number and fencing_counter. Replacement claim must acquire a strictly higher fence. Never let a late worker renew, publish an authoritative output or attach an authoritative artifact to a superseded attempt.
- Superseded/revoked worker sessions cannot renew or claim. Their running work recovers according to expiry and cancellation policy; offline heartbeat alone must not create competing live ownership.

For an unclaimed DISPATCHED attempt whose claim_by has passed:
- Under the same guarded transitions mark the old attempt SUPERSEDED, return the logical task to a dispatchable state (unless cancelled/terminal), and let bounded normal dispatch issue a fresh generation and stable outbox event.
- Never increment attempt_count or fencing_counter for an unclaimed dispatch. Preserve its historical row. Old messages cannot claim a newer generation.
- Respect capacity, compatible worker availability, existing backpressure and attempt budget. A temporarily unavailable worker must not consume execution attempts or cause immediate endless redispatch.

### 3.3 Retry policies and terminal failure

Complete the existing persisted retry path; do not implement a separate retry engine.

- Use the effective policy pinned at workflow publication; validate max_attempts, initial_delay_seconds, max_delay_seconds, exponential backoff and jitter according to locked LLD/API. Defaults are 3 attempts, initial delay 5s, max delay 60s, jitter enabled unless overridden.
- Compute capped exponential backoff from the number of actual claimed attempts using the approved jitter algorithm. Bound arithmetic and jitter by policy; make the random source/time testable. Persist the chosen next_retry_at once on transition, not recalculate it after restart or scan.
- Use TaskError classifications and approved retry matrix. Retryable errors, infrastructure failures and worker loss follow their policy; handle TIMEOUT as defined by the locked policy. Validation/nonretryable failures cannot bypass the matrix. Cancellation never creates a retry. A worker report alone cannot authoritatively declare another owner's loss.
- Retrying a logical node preserves task_execution_id and SDK logical idempotency key, but gets a new attempt/generation and new fence at claim. Do not advance downstream dependency resolution while the upstream is retrying.
- Atomically schedule RETRY_WAIT, clear current ownership, record error/attempt history and emit task.retry_scheduled. At next_retry_at or later, the bounded reconciler transitions the eligible task to READY; normal dispatcher produces the next attempt. Clear next_retry_at when leaving RETRY_WAIT.
- When max_attempts is exhausted or a failure is terminal, finalize the task and propagate failure/skip semantics exactly as the existing DAG contract requires. Other independent required branches follow the locked workflow policy; do not invent a new fail-fast rule.
- Never reopen terminal tasks or workflows. Rerun is the existing explicit separate execution operation.

### 3.4 Cancellation, draining and termination

Review and complete the existing TASK-04/05 cancellation implementation without changing the API.

- Handle cancellation arriving before initialization, while READY, DISPATCHED, RUNNING, RETRY_WAIT and while completing. Authoritative parent lock and transition ordering resolve races. Repeated commands are idempotent.
- After authoritative cancellation begins, no new claims, retry dispatches or normal ownership renewals are allowed. Recover pending cancellation from DB even when worker control notification is absent.
- Cancel unclaimed work and due retries, clear retry timestamps as appropriate, send best-effort fenced control notification to running owners using existing outbox contract; use lease/deadline reconciliation to finalize stalled cancellation. Reject late success that loses the authoritative transition race.
- Verify SDK cooperative async cancellation and termination of isolated synchronous processes, including graceful draining and bounded shutdown. Draining workers take no new claims but may finish current owned work within configured grace. Abrupt process loss must recover even without disconnect or final result.
- Document that cancellation does not guarantee rollback of arbitrary external effects or forcible interruption of every possible user function.

### 3.5 Delivery, dead letters and outage behavior

Reuse stable logical consumer inbox identities, transactional outbox publisher and worker result buffer.

- Verify outbox rows can be recovered after publisher crash, claim expiry or ambiguous broker acknowledgement. Publish outside DB transactions; only matching publisher claim_id can mark sent. Keep event IDs stable and preserve retry/backoff state.
- A consumer commits a Kafka offset only after durable inbox/state/outbox handling, a definitive safe no-op, or durable quarantine. Maintain contiguous offsets across asynchronous processing and rebalance. Transient DB/broker/storage failures must retry safely, not be classified as poison input or silently acknowledged.
- Duplicate and out-of-order commands/results, late results and stale fences must not reapply logical effects or regress terminal state; keep safe diagnostic records without leaking claim secrets.
- Finish dead-letter handling per API_CONTRACTS.md section 10.6. Use the existing restricted orchestra.dead-letter.v1 path and messaging.dead_letter envelope with original source topic/partition/offset, original identifiers when verifiable, consumer, sanitized reason and bounded redacted original payload or secured quarantine reference. Unknown organization uses restricted infrastructure quarantine; do not invent tenant ownership. Make quarantine durable before acknowledging source; recovery after a crash may redeliver but must not repeatedly apply business effects. Ensure poison messages do not permanently block later valid records. Normal task failures, valid stale/duplicate reports and transient dependency outages are not poison messages.
- No blind replay endpoint or automatic replay of old results/dispatches. Valid redelivery goes through original idempotency, transition and fence checks.
- Exercise worker result acknowledgement ambiguity: broker acknowledgement is not committed success. Worker retries bounded buffered results with stable IDs and renews until authoritative accepted-result status, lost ownership or deadline. Stop local execution where possible when ownership is no longer confirmed.
- PostgreSQL outage: do not acknowledge uncommitted work or invent claims; liveness remains process-based, readiness reflects unavailable dependency, consumers/publishers/reconcilers recover without requiring manual state repair.
- Kafka outage: durably accepted commands and outbox events remain pending, resume after recovery; prevent unbounded local buffers or tight retry loops.
- SeaweedFS outage: transient verification/upload/download errors follow approved retry behavior. No output becomes authoritative before artifact verification and fenced commit; recheck ownership after external I/O. Unauthorized or orphan artifact access remains denied. Do not expand into storage lifecycle/retention infrastructure.

### 3.6 Diagnostics and configuration

Use current N-tier layering (API/internal coordination, services, repositories, shared contracts). Integrate into supervised service lifecycle with explicit timeouts, bounded batches, backoff and dependency recovery. Expose useful structured logs with correlation, execution, task and attempt IDs for lease expiry, dispatch supersession, retry scheduling, stale results, cancellation, DLQ and recovery; never log tokens, claim proofs or raw sensitive payloads. Maintain existing public execution/task/attempt/history responses and authoritative lifecycle events (including task.lease_expired and task.retry_scheduled). Do not build full observability UI or metrics stack yet.

Use validated existing settings and add only necessary configuration; document defaults and test overrides in .env.example/README. No new infrastructure dependency. Prefer existing V001–V011 schema and constraints; if a schema/grant/index change is essential, explain necessity and use a new forward-only Flyway migration, never modify applied migrations or grant broad permissions. Follow AGENTS.md and obtain any required design approval before changing locked contracts.

## 4. Required automated verification

Retain TASK-01–05 tests. Add focused deterministic unit tests for retry calculation (zero initial delay, cap, jitter enabled/disabled, attempt budget and overflow protection), classification matrix, transition guards, and recovery candidate eligibility. Use test hooks/clocks only in test scope; production correctness uses DB time.

Build repeatable, bounded integration/fault-injection tests using isolated DB, Kafka topics/groups, workers and object storage. Use real worker processes and actual workflow submission, not only simulated result fixtures. Use bounded condition-based polling instead of arbitrary long sleeps. Inject races through controlled barriers or explicitly scoped fixtures. Avoid stopping or corrupting the user's running development stack, deleting its volumes, or exposing credentials. Clean up test resources in finally blocks and confirm cleanup.

| Scenario | Mandatory evidence |
|---|---|
| Kill worker abruptly after durable claim | Lease expires, old attempt terminal LOST/TIMED_OUT per policy, retry due persisted, replacement process claims with higher fence and workflow succeeds; stale result cannot change output or artifact authority. |
| Unclaimed dispatch expires | Old generation SUPERSEDED; new generation dispatched and claimed when compatible worker available; no attempt-budget or fence consumption before claim; late old dispatch rejected. |
| Retry then success | Real retryable callable fails first and later succeeds; identical logical idempotency key, distinct claimed attempts/fences, persisted backoff respected, downstream runs only after accepted success. |
| Exhaust retry budget | Real always-failing callable produces exactly configured claimed attempts, correct delays, terminal FAILED, correct dependent/independent branch semantics; no further dispatch. |
| Nonretryable / validation / timeout | Classification follows locked policy; enforce deadline; expired owner cannot renew or commit; no unintended retry. |
| Multiple reconcilers | Run concurrent real Orchestrator instances or processes sharing DB; race lease expiry, retry promotion, claim, renewal and result; one logical effect, no duplicate active attempt, correct counts and no unhandled deadlock. |
| Cancellation races | Queued/uninitialized, dispatched, running and retry-wait workflows; race cancel with result and recovery; no claims after authoritative cancel, correct final states even when control event is missed. |
| Worker restart/drain | Superseded session cannot renew/claim; graceful owner drain and abrupt loss converge correctly. |
| Orchestrator restart | Interrupt after durably accepting work and while retry is pending; restart/replacement recovers same execution, same due time and history without duplicate initialization. |
| Kafka interrupt / publisher ambiguity | Accepted outbox survives broker loss; recover publisher claim and publish with same event ID; duplicate consumption safe; later valid records progress. |
| PostgreSQL interrupt | Required service readiness changes without liveness failure; no commit of unhandled offset; resume accepted workflow after restoration. |
| Object storage interrupt | Actual artifact workflow encounters transient storage failure; retry/recovery according to policy; unauthorized/stale artifact never authoritative; verified successful download after restoration when expected. |
| Invalid event / DLQ | Malformed or permanently invalid source record safely quarantined and offset advances only after durable handling; valid subsequent record processed; no sensitive/cross-tenant leak; valid business failure not DLQ. |
| Result acknowledgement ambiguity | Test publish retry/duplicate result, lost response and stale owner; at most one committed logical outcome, no false success from broker ack alone. |

Use actual isolated fault injection for component interruptions and worker process kill. Signed fixtures are permitted for deterministic stale-result/race assertions, not as substitutes for the successful replacement-worker execution. Record actual attempt IDs, fence values, worker IDs, timestamps, final status, and observed recovery intervals in the completion report. Verify recovery both after restarting service instances and after transient connections return without process restart where applicable.

Run the project's existing full checks (adapt exact commands to AGENTS.md and current README):
- uv locked installation; Ruff check and format check; strict mypy for all Python packages/services (approved Docker fallback on Windows); pytest.
- Existing integration runner plus newly added fault suite, with documented repeatable command.
- Flyway migrate, validate and repeat migration; verify no modification to existing checksums.
- Docker Compose configuration and isolated rebuilt stack smoke test; confirm cleanup.
- Frontend lint/typecheck/Vitest/build regression; git diff --check.

Fix regressions rather than skipping tests. Do not mark a scenario verified on inspection alone. Report exact passing/failing/skipped counts and any environment limitation.

## 5. Documentation and deferred manual verification

Update README with PowerShell commands for isolated reliability tests and their expected state transitions, plus a repeatable real demo of worker kill/replacement, retry exhaustion, cancellation and broker restart for TASK-10. Explain how to inspect attempts, lease/fence history, retry timing, DLQ and results through existing authorized interfaces. Warn that abrupt faults should target disposable test/demo stacks only. Document failure model, at-least-once execution, idempotent task design, limits of external side-effect rollback, and observed recovery timings (not production SLA claims). Update approved docs only for authorized necessary changes.

No manual tests now. Automated fault-injection and real recovery verification are mandatory now.

## 6. Acceptance criteria

- [ ] Independent durable reconciler safely handles expired ownership, overdue dispatch, due retries, initialization, dependency completion and cancellation across replicas.
- [ ] Real abrupt worker failure recovers using a new claim and higher fence; stale result and artifact writes cannot become authoritative.
- [ ] Persisted capped retry policies and classified failures enforce attempt budget, correct due times and terminal DAG propagation; restart does not reset backoff.
- [ ] Cancellation and draining remain correct under concurrent completion/recovery and missing control events.
- [ ] Outbox/inbox, result ambiguity, offset handling and DLQ preserve recoverability and reject invalid effects; no business failures misclassified as DLQ.
- [ ] Real isolated Kafka/PostgreSQL/SeaweedFS interruptions and Orchestrator restart tests show accepted workflows converge according to policy, without state repair.
- [ ] All previous regression checks and new deterministic unit, concurrency and real fault-injection tests pass; test resources are safely cleaned up.
- [ ] README records reproduction, observed evidence, guarantee limits and deferred manual tests; no future milestone implementation.

## 7. Boundaries and completion report

Do not implement TASK-07 distributed scheduling, TASK-08 frontend, TASK-09 full observability, or TASK-10 release hardening. Do not introduce paid APIs, mandatory external services, or a new orchestration engine. Preserve security boundaries and least privilege. No destructive commands against development data.

Return implementation summary, test results, scenario-by-scenario actual recovery evidence (including higher fence, retry timing/budget, final states, DLQ and outage restoration), migrations if any, configuration choices, limitations and unmet criteria. If interrupted, resume existing work on next invocation; never reset the working tree or repeat completed steps unnecessarily.

Do not commit/push, generate TASK-07, or claim manual verification. Wait for review of the automated completion summary.
