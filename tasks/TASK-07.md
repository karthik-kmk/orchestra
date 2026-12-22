# TASK-07 — Distributed Scheduler

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-06 (automated acceptance criteria approved)  
**Next:** TASK-08 — Frontend Application

## 1. Objective

Trigger published workflows reliably at configured times using independently deployed Scheduler replicas, PostgreSQL-backed leadership and durable scheduled occurrences. Demonstrate scheduled execution across real workers, safe standby takeover after leader failure, and correct overlap/misfire semantics without duplicate logical occurrences.

The Scheduler owns schedule configuration and occurrence creation. The Orchestrator remains responsible for workflow execution; the Scheduler never executes tasks directly.

## 2. Design authority and baseline

Read AGENTS.md and all locked design docs, especially:
- docs/HLD.md and docs/LLD.md: Scheduler boundaries, election, schedule computation, overlap and misfire algorithms.
- docs/DATABASE.md: scheduling schema, grants, indexes and section 12.5.
- docs/API_CONTRACTS.md: sections 2, 6, 9.4, 10 and 12.
- docs/IMPLEMENTATION_PLAN.md: TASK-07.

Inspect existing code and contracts before writing. Reuse N-tier API/service/repository structure, shared schemas and authentication, existing outbox/inbox infrastructure, workflow version/input validation, health configuration and execution source checks.

TASK-06 regression baseline: 56 Python tests, strict mypy on 88 files, real crash recovery with higher fencing token, concurrent Orchestrator recovery, retry and cancellation handling, Kafka/PostgreSQL/SeaweedFS outage verification. V012 adds cancellation lookup; V001–V011 unchanged.

Preserve all existing development data, Docker volumes, service-specific credentials and Flyway checksums. Local administrator connection remains postgres/postgres/postgres on host port 5433. No mandatory external service or paid API. No frontend implementation in this task. Manual verification is deferred to TASK-10.

## 3. Implementation scope

### 3.1 Public scheduling API and internal owner-mediated mutations

Implement the six approved public endpoints under /api/v1:

| Method | Path | Result |
|---|---|---|
| POST | /schedules | 201 Schedule; 200 compatible replay |
| GET | /schedules | 200 paginated schedules |
| GET | /schedules/{id} | 200 Schedule + ETag |
| PATCH | /schedules/{id} | 200 Schedule + ETag |
| DELETE | /schedules/{id} | 204 archive |
| GET | /schedules/{id}/occurrences | 200 paginated occurrences |

Use the exact ScheduleCreate, SchedulePatch, Schedule, Occurrence and Page contracts, approved RBAC permissions and problem details. Support documented list filters (enabled, workflow_version_id, schedule_type, archived) and history filters (status, from, to), stable pagination and deterministic ordering. Check organization and resource access for every operation including nested occurrence history. Keep BIGINT revisions as decimal JSON strings.

ScheduleCreate includes client-generated UUID id, name, pinned workflow_version_id, schedule_type ONCE or CRON, mutually consistent cron_expression/run_at, IANA timezone (default UTC), inputs, overlap_policy ALLOW/SKIP/QUEUE, misfire_policy SKIP/LATEST/CATCH_UP, max_catch_up (default 10), and enabled (default true). Return normalized fields, creator, revision, cursor and history timestamps as defined in the API contract. Validate name uniqueness within the organization for nonarchived schedules, published immutable workflow version, input schema, required/forbidden schedule fields, timezone, policy and bounded catch-up. Reject unsupported fields and inconsistent patches. Never silently choose the latest workflow version.

Create uses the stable client ID; compatible accessible replay returns 200 without adding a schedule or resetting cursor. A reused ID with conflicting current content returns 409; never leak another organization's resource. PATCH and DELETE require If-Match (428 absent, 412 stale), compare revision while holding the schedule row lock, and increment revision atomically when applicable. Concurrent updates cannot both win. Explicit nulls and type changes obey SchedulePatch. Archive is a soft delete, disables scheduling, marks queued unaccepted occurrences SKIPPED with reason, and does not cancel accepted runs. Repeat archive obeys the locked contract.

Use existing private service routing/authentication conventions for:
- POST /internal/v1/schedules
- PATCH /internal/v1/schedules/{id}
- DELETE /internal/v1/schedules/{id}

Control Plane API validates/authenticates public requests and delegates authorized actor_user_id and organization_id using a separate tightly scoped API service credential. Scheduler accepts only the trusted Control Plane principal and validated delegated actor context, checks ownership/version/tenant consistency, and owns the write transaction. Do not trust caller-provided actor headers on public ingress. Preserve If-Match and response status/ETag/problem details; set bounded internal RPC timeouts and classify dependency unavailability using approved errors. No public internal-route exposure or API direct schedule DML. Reads use approved API DB permissions. Preserve/audit mutations according to the locked identity/audit design. Never grant worker credentials access to scheduler administration.

### 3.2 Time semantics and schedule calculation

Implement only locked ONCE and CRON types (no additional interval type or proprietary cron extensions).
- ONCE requires an offset-aware future run_at on create or when changing the time, with no cron expression. Normalize to UTC; once exhausted it is not eligible. Do not reject ordinary metadata edits merely because a previously scheduled time has passed; follow locked lifecycle rules.
- CRON uses standard five-field minute resolution and a valid IANA timezone. Evaluate in the configured local zone, persist all occurrence identities and cursor timestamps in UTC. Reject invalid expressions, unsupported seconds/year fields and unknown zones. Use an openly licensed dependency if needed, pin it in the uv workspace and ensure timezone data exists in Docker and Windows.
- Skip nonexistent spring-forward local minutes. For repeated fall-back local minutes, emit both distinct UTC occurrences once each, in chronological UTC order. Handle non-hour offsets such as Asia/Kolkata. Do not rely on naive datetimes or a library's default DST behavior without testing.
- Compute next_run_at from the persisted cursor and schedule definition, not from wall-clock restart time. Use authoritative PostgreSQL time for due checks and bounded clock/iteration helpers for deterministic unit tests. Cursor moves forward for processed/skipped occurrences. Never repeatedly process same timestamp after restart or busy-loop on an exhausted one-time schedule.
- Apply edits, disable/re-enable, changed recurrence and version/input updates according to the approved LLD, under the same row lock as occurrence generation. Updates affect future occurrences; never rewrite accepted pinned records. Preserve queued snapshots unless locked lifecycle explicitly requires skip/retirement. Re-enable does not accidentally recreate prior occurrences. Document exact effective rules.
- Apply the approved definition of misfire/grace window; ordinary polling latency must not cause every current due occurrence to be skipped. If the locked docs omit a numeric grace, choose a bounded configurable default consistent with scheduler tick and document it explicitly as an implementation default, not an approved requirement.

### 3.3 PostgreSQL leader election and failover

Use PostgreSQL session-scoped advisory lock with one stable application-defined key for Scheduler leadership, as mandated by DATABASE.md. No Redis/Valkey distributed lock or additional coordination service.

- Each replica runs a supervised election loop. Acquire leadership on a dedicated nonpooled connection/session with bounded retry/backoff; contenders remain healthy standby instances.
- Leadership-critical due/queue processing and commit must use that exact lock-holding DB session, not a separately pooled session after a leader flag check. Never transparently reconnect the leader connection and continue as if it owns lock. On loss/connection error, stop leader work immediately, discard local leadership state, release/close session where applicable, and reacquire election before scheduling.
- Keep leadership across short committed transactions; no transaction spanning the polling interval, RPC or Kafka publication. Avoid advisory-lock reentrancy leakage. Graceful shutdown exits loop and releases leadership by closing dedicated session; abrupt worker/process death or DB session termination must let a standby acquire automatically.
- Ensure followers can serve authorized schedule mutations without owning scheduling leadership, synchronized by schedule row locks. Only leader generates due occurrences/releases queues. Outbox publishing remains independently recoverable and safe across replicas.
- Add appropriate configuration, readiness/liveness behavior, and structured role transition logs with replica identity. Healthy standby is not a failed readiness check merely because it lacks the lock. DB failure affects readiness, not process liveness; report actual dependency status per contract. No public admin endpoint that can force leadership.

### 3.4 Durable occurrence generation and transactional publication

Reuse scheduling.schedules, scheduling.schedule_occurrences, Scheduler outbox and existing indexes/constraints. Use bounded due candidate scans ordered by cursor/ID with fair progress and row locks. Recheck archived/enabled state, revision, eligibility and authoritative DB time under lock. Mutations and generation must not race past one another. No network calls holding schedule locks.

For each logical scheduled UTC instant, persist the occurrence ID, schedule ID, scheduled_at, pinned version and inputs, schedule_revision, preallocated execution UUID, status, reason and accepted_at per schema. Preserve UQ(schedule_id, scheduled_at) and UQ(execution_id). Duplicate processing is safe and must reuse existing identity without emitting another logical occurrence. QUEUED/ACCEPTED/SKIPPED are occurrence states, not execution states.

For accepted occurrence, atomically:
1. Insert or transition the occurrence to ACCEPTED and set accepted_at.
2. Write one durable workflow.start command to the Scheduler outbox with stable deterministic event identity/idempotency for this occurrence and preallocated execution ID.
3. Advance schedule cursor and last_scheduled_at consistently (when processing due instant; queued release does not re-advance due cursor).

Use approved Kafka envelope and topic, producer scheduler, trigger_type SCHEDULE, source_id = occurrence ID, workflow_version_id and inputs from occurrence snapshot, triggered_by per locked contract, correlation/causation as defined. No creation of manual execution request rows to bypass scheduling source authority. SKIPPED and unaccepted QUEUED occurrences emit no start command. Roll back all effects if transaction fails. Publish using existing outbox claim-and-ack mechanics outside transaction; broker unavailability cannot erase already accepted occurrences.

Extend or complete Orchestrator workflow.start validation for schedule source: verify accepted occurrence, exact organization/version/inputs/execution ID and trigger metadata via approved scoped reads/view. Existing idempotent initialization, inbox and TASK-06 recovery must handle a durably accepted schedule with delayed or duplicated command, including interruption between acceptance and initialization. Execution APIs list resulting scheduled runs correctly; retain cancellation and history behavior. No second execution engine.

### 3.5 Overlap policies and misfires

Follow the locked LLD policy ordering and reason names. Use a schedule row lock when deciding overlap or launching queued work; read execution state using approved grants. A prior ACCEPTED occurrence with no execution row yet **counts as nonterminal active**, including during broker outage or delayed initialization. All nonterminal execution states (including cancellation in progress) count active until authoritative terminal state. Only same schedule's prior occurrences participate; unrelated manual executions and other schedules are not a global workflow mutex.

| Overlap policy | Behavior |
|---|---|
| ALLOW | Accept each eligible occurrence regardless of active prior run. |
| SKIP | Persist SKIPPED occurrence with overlap reason when a prior run is active; no command. |
| QUEUE | Persist QUEUED occurrence with pinned snapshot and preallocated execution ID; release oldest eligible queued occurrence once no prior accepted execution is active. |

Queue release must preserve occurrence-time ordering, process bounded batches, avoid starvation of other schedules, and create one ACCEPTED transition + command atomically under lock. New due occurrences must not jump the queue. If queued schedule is archived, skip unaccepted queued rows atomically and preserve accepted executions. Respect disable/re-enable behavior from LLD and avoid releasing archived/disabled rows against approved policy. Recover queue after leader crash without in-memory timers.

Implement misfire policies for missed scheduled instants:
- SKIP discards missed instants according to locked grace/recording semantics.
- LATEST accepts only the most recent eligible missed instant (subject to overlap).
- CATCH_UP accepts at most configured max_catch_up in the approved order (subject to overlap); handle excess missed instants using the approved skip/cursor rule.

Persist skipped history/reasons as specified, including suppressed overlap or misfire when required. Do not let repeated ticks circumvent catch-up limit for a single missed-run window or let large historical gaps generate unbounded memory, transactions or scans. If a policy detail is unspecified, explicitly choose and document a deterministic bounded behavior consistent with approved contracts; do not silently redefine an approved rule. Handle ONCE missed while Scheduler down per policy, and avoid double-running after restart, concurrent edit or DST fold.

### 3.6 Reliability, permissions and documentation

- Scheduler uses orchestra_scheduler scoped DB role; API read-only on scheduling tables, Orchestrator only approved source validation read. Workers no DB credentials. Verify separate service authentication and Kafka producer ACLs. No broad grants or signing/admin secrets passed to worker.
- Preserve V001–V012. Reuse existing schema/grants; if an additional index, view or narrowly scoped permission is necessary, explain need and use forward-only V013+ Flyway migration per AGENTS.md. Obtain required approval before modifying locked design. No table recreation or migration checksum edits.
- Configure leader acquisition backoff, scheduling poll and batch limits, bounded catch-up and RPC timeouts using existing validated settings. Update Compose to support two Scheduler replicas without host port collisions or conflicting names; ensure any API-to-Scheduler private routing works with healthy replicas and failure behavior is documented. Keep local development defaults suitable for user's hardware.
- Structured logs for leadership acquisition/loss, occurrence acceptance/skip/queue, misfires, queue release, publication retry and reconciliation; correlation/occurrence/execution IDs, no secrets or raw sensitive inputs. Full metrics/UI are later tasks.

## 4. Required automated verification

Add deterministic unit tests for cron validation, UTC cursor computation, IANA timezones, DST gap and fold, ONCE lifecycle, misfire selection and cap, overlap policy, revision validation, stable occurrence/command identity, and DB connection loss/election lifecycle. Use fixed time and controlled test clocks; production uses authoritative DB time.

Use isolated real PostgreSQL/Kafka, two Scheduler processes or containers, Orchestrator and actual worker processes. Test real scheduled workflow completion, not only fixture insertion or mock messages. Bounded condition-based polling, no destructive operations against development stack; clean up all test resources in finally blocks.

| Scenario | Required evidence |
|---|---|
| Public/internal CRUD | Create ONCE and CRON, normalized cursor, validation failures, list/get/filter/history and ETag; compatible create replay and conflicting replay; concurrent stale revision and archive. |
| Authorization | Public RBAC and tenant scope, denied forged/delegated credentials, private routes unpublished, API direct writes denied, Scheduler role/ACL isolation. |
| Real ONCE and CRON | At least one real one-time run and recurring minute occurrences reach successful terminal execution with correct inputs/outputs, trigger_type SCHEDULE and stable occurrence linkage; exhausted ONCE does not fire again. |
| Two replicas / leader kill | Record leader and standby process IDs, terminate leader abruptly, observe takeover without manual intervention, verify exactly one accepted occurrence/command identity per eligible scheduled instant and resulting logical execution. |
| Leadership session loss | Terminate lock-holding DB session independently of process; former leader must stop work until valid reacquisition. Verify no stale leader writes and healthy standby readiness. |
| Transaction interruption | Roll back occurrence/cursor/outbox transaction and recover on rescan; crash after commit before publication, restart and verify same durable occurrence/execution IDs. |
| ALLOW / SKIP / QUEUE | Overlapping real slow runs, no-init ACCEPTED case during paused Orchestrator or Kafka outage, skip never starts, queued runs released FIFO only after terminal predecessor. Test queue release and leader loss race. |
| Archive / edit | Archive queued occurrences without changing accepted runs; race mutation vs generation; new revision affects only future snapshots, existing version/inputs remain pinned; disable/re-enable behavior. |
| Misfires | SKIP, LATEST and bounded CATCH_UP after downtime including cap overflow, durable cursor on restart and no infinite replay; ONCE missed run per contract. |
| Timezones / DST | UTC and Asia/Kolkata; known spring gap skipped, both fall fold UTC instants represented exactly once; output in UTC. |
| Kafka outage and duplicate command | Acceptance remains durable with original outbox event pending, resumes after restoration; duplicate command cannot initialize multiple executions. |
| PostgreSQL outage | Liveness stays process-based, readiness fails safely, no leadership assumed while disconnected; recover and process missed occurrences according to policy. |
| Regression | TASK-01–06 execution, auth, worker and failure suites remain passing; scheduled execution cancellation and history use existing APIs. |

For cron integration use real persisted due cursors and at least one authentic minute-boundary run; deterministic bounded fixtures/test time may supplement long misfire/DST simulations, not substitute for real two-replica failover. Do not insert fabricated successful execution rows as proof. Verify DB uniqueness and actual occurrence IDs, outbox IDs, execution IDs, leader transitions, scheduled_at/accepted_at, queue ordering and terminal outputs. Record observed failover latency with test config, not a production SLA.

Run existing full checks:
- uv locked installation; Ruff lint/format; strict mypy (approved Docker fallback for Windows); pytest.
- Full integration/fault suite and scheduler integration; document exact commands.
- Flyway migrate, validate, repeat migration; prior checksums unchanged.
- Docker Compose config, smoke test with two Scheduler replicas and workers, readiness/role evidence; cleanup confirmed.
- Frontend lint, typecheck, Vitest, production build; git diff --check.

Report exact result counts and outstanding failures. Do not claim test scenarios verified by inspection or substitute synthetic UI data.

## 5. Documentation and deferred manual verification

Update README with exact PowerShell commands and sample API bodies for creating one-time/cron schedules, If-Match updates, observing occurrence history and resulting workflow executions, starting two Scheduler replicas, identifying leader and safely testing failover on a disposable stack, and reproducing overlap/misfire tests. Describe default timezone, DST rules, policy semantics, error handling, known limits and actual failover timings. Update design docs only for authorized necessary changes. Explain distinction between one logical occurrence/committed execution identity and at-least-once Kafka delivery / arbitrary task execution.

Manual verification remains deferred to TASK-10. Automated end-to-end scheduling and real failover verification are mandatory now.

## 6. Acceptance criteria

- [ ] All approved schedule public/internal endpoints, revision guards, idempotent create, authorization, filtering and archive behavior implemented.
- [ ] ONCE and five-field CRON calculate correct UTC occurrences with IANA timezone support, DST gaps/folds and durable cursor.
- [ ] Actual two-replica session advisory-lock election, abrupt leader/session loss and safe standby takeover verified.
- [ ] Occurrence, cursor and start outbox committed atomically; duplicate/failover paths cannot create duplicate logical occurrences or executions; actual scheduled workflows succeed.
- [ ] ALLOW/SKIP/QUEUE and bounded SKIP/LATEST/CATCH_UP behavior correctly implemented, including accepted but uninitialized prior execution and pinned queued snapshots.
- [ ] Kafka/DB outages, edit/archive races and restart recover safely; existing Orchestrator reliability and worker boundaries preserved.
- [ ] All regression and new automated tests pass; migration/permissions verified and disposable resources cleaned up.
- [ ] README documents commands, actual evidence, limitations and deferred manual checks; no future milestone work.

## 7. Completion report and boundaries

Return implementation summary, actual verification counts, API and security evidence, real occurrence/execution IDs and outputs, leader/standby IDs and observed failover time, overlap/misfire/DST results, outage recovery evidence, migrations/configuration choices and any limitations or unmet criteria.

Do not implement TASK-08 frontend, TASK-09 observability/integration or TASK-10 hardening. No new mandatory infrastructure, no arbitrary new schedule types. Do not commit/push, generate TASK-08, or claim manual verification completed. Await review of the automated summary.

If usage limits interrupt implementation, preserve the working tree and resume from completed work on the next invocation without resetting changes or skipping acceptance criteria.
