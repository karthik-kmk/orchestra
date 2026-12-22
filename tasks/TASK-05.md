# TASK-05 — Distributed Worker Execution

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-04 (automated verification reviewed)  
**Next:** TASK-06 — Reliability and Recovery

## 1. Objective

Execute real published workflows end to end across independently deployed standard and custom Python workers. Workers must discover their registered callables, consume compatible Kafka dispatches, atomically claim attempts, renew durable leases, execute functions within bounded concurrency, validate outputs and report results to the Orchestrator.

Replace the TASK-04 signed result fixtures in the end-to-end success scenario with actual worker execution. Keep fixtures only for isolated negative/race tests. PostgreSQL and the Orchestrator remain authoritative for committed results.

## 2. References and baseline

Read AGENTS.md and all approved design documents, especially LLD.md worker/SDK, execution, lease and artifact sections; DATABASE.md execution and grant/transaction invariants; API_CONTRACTS.md sections 5, 8–10; IMPLEMENTATION_PLAN.md TASK-05.

Preserve working TASK-01–04 infrastructure and contracts: database postgres on host 5433, service-specific credentials, V001–V011 (V011 source-validation grant), authenticated private API listener and Kafka route ACLs, SeaweedFS, SDK registry/fingerprints, durable DAG engine, outbox/inbox and guarded result processing. Inspect existing implementation before making changes. Do not recreate or delete volumes, relax authorization, alter applied migration checksums or introduce a second execution engine.

Manual verification is deferred until TASK-10. All mandatory automated checks remain in scope.

## 3. Implementation scope

### 3.1 Atomic claim and lease coordination (Orchestrator)

Expose the approved internal routes on the private service network only:

| Method | Route | Contract |
|---|---|---|
| POST | /internal/v1/attempts/{id}/claim | ClaimRequest / ClaimResponse |
| POST | /internal/v1/attempts/{id}/renew-lease | LeaseRenewRequest / LeaseRenewResponse |
| POST | /internal/v1/attempts/{id}/logs | Batched attempt logs |

Follow API_CONTRACTS.md exactly. Workers authenticate with scoped service credentials; validate active credential, organization, worker identity, session and capability. Reuse TASK-02/03 internal verification; no direct worker DB access.

- Claim in one short PostgreSQL transaction. Acquire workflow, task and attempt/lease locks in approved order. Recheck workflow permits dispatch, task and attempt are current and DISPATCHED, generation matches, claim deadline is valid, session live/non-draining and supports exact task version, credential owns session, concurrency and attempt budget allow claim.
- Atomically increment task attempt_count and monotonically increasing fencing_counter, assign attempt number/owner/token, transition attempt and task RUNNING, set deadline and create one authoritative lease. Persist history/outbox in same transaction. Return 200 only after durable commit.
- Same worker session and generation retry receives equivalent still-valid claim; conflicting session, stale generation, cancelled/expired/superseded dispatch and unavailable capacity return classified errors without starting work. Never reset the counter or reuse a fence after ownership loss.
- Issue signed claim proof through the existing TASK-04 verifier contract; bind organization, task, attempt, session and fence, expiring no later than deadline. Signing key belongs only to Orchestrator replicas, separate from user JWT keys; workers receive proof, not signing key. No proof in public API or logs.
- Lease duration default 30s, renewal every 10s, configurable and capped by execution deadline. Compare current database clock after locking. Renewal validates same owner/fence, unexpired lease, active session/credential and authoritative state. Do not resurrect an expired lease. Heartbeat is separate from lease renewal.
- On terminal attempt return classified ATTEMPT_TERMINAL with safe status and accepted-result indication according to contract; on cancellation, expiry or supersession notify worker via authoritative response. An ambiguous timeout does not imply ownership renewal succeeded.
- Log ingestion: authenticated matching historical attempt/session/fence, bounded size/rate/batches, dedup by sequence number, safe redaction, append-only permitted writes. Late bounded logs do not mutate task state. Log failure must not block task completion.

### 3.2 Worker runtime and registration

Implement services/worker and SDK runner using approved N-tier structure. Reuse decorator registry and registration client from TASK-03.

- Standard worker loads built-in modules; custom worker loads explicitly configured developer modules and exact registered versions without changing API, Orchestrator or frontend. Provide a reusable installable worker runtime entry point and custom project example. Never download/execute arbitrary source from platform.
- Each replica has unique worker identity and process/session registration ID; don't share a session across replicas. Start registration and heartbeat loops, obtain verified routes and state, and consume only compatible dispatch topics/groups. Use separate scoped HTTP worker credentials and broker principals established in TASK-03; do not grant broker-admin credentials, DB credentials or Orchestrator signing secrets to workers.
- Provide secure, reproducible local provisioning for standard and demo workers using untracked secrets; no hardcoded application/admin/worker passwords. Reconcile route readiness before consuming. Keep registration-only demonstrator separate from actual worker, or explicitly replace with actual runner once enabled; avoid fake active task reports.
- Worker availability and local slot count reported truthfully. Heartbeats default every 5s, health timeout 15s; draining/credential revocation/supersession stops new claims. Graceful shutdown stops consumption, renews owned tasks within bounded grace, publishes final outcomes and disconnects. Full abrupt-crash recovery is TASK-06.
- Maintain health probes and supervised loops. Poll Kafka independently from task execution and heartbeat/lease renewal; bounded timeouts, concurrency slots, queues and result buffer. Pause/resume partitions under saturation while maintaining group membership.
- Validate exact task/version/routing group and dispatch schema before claim. Reserve local slot first. Claim through private Orchestrator endpoint. Do not execute until successful valid durable claim. Track local in-flight attempt/generation so duplicate dispatch or repeated claim response cannot launch the callable twice in the same process.
- Commit contiguous offsets only after durable claim or definitive safe stale/duplicate rejection. Transient failure must not acknowledge work prematurely; explicitly handle rebalance, revoked partition and out-of-order local processing. Once claimed, DB lease—not Kafka offset—represents ownership.

### 3.3 Python execution and task context

- Resolve the exact callable from the local registry. Validate/deserialise inputs with the registered contract, apply declared defaults correctly, inject TaskContext, invoke function and validate/serialize output. Match SDK registration schema for simple typed signatures, Pydantic input/output models and sync/async modes.
- Implement ASYNC for cooperative async I/O and separately managed subprocess execution for synchronous/CPU-bound functions. Keep Kafka polling, leases and heartbeats responsive. Use portable process startup compatible with Windows and container Linux; explicitly handle serialization, child process failure and resource cleanup. Do not assume cancelling an asyncio Future kills a process.
- Enforce execution deadline/timeout, bounded memory/payload limits and cooperative cancellation. Isolated subprocess can be terminated after grace period. On uncertain/lost lease, stop affected execution where possible and never publish an authoritative success based on stale ownership. Full reconciliation after worker crash remains TASK-06.
- Implement real TaskContext: organization/workflow/task/attempt identifiers, attempt number, stable idempotency key, structured task logger, cancellation check and scoped artifact helpers. Stable logical idempotency key does not change on retry; attempt ID/fence do.
- Classify task exceptions, validation and timeout/infrastructure failures according to TaskError contract. Never expose raw secrets or unsafe exception objects. Task logs via authenticated bounded batches. No arbitrary browser code or claim that process isolation is an untrusted-code sandbox.
- Implement the approved built-in catalog with local-only inputs: dataset generation, structured transformation/validation, numeric aggregation, CSV/JSON processing, controlled delay, report generation, CPU/I/O workload and controlled failure simulation. Conditional nodes remain engine-evaluated; any built-in conditional helper uses the same restricted semantics, never eval/exec. Keep operations practical, bounded and deterministic where suitable; define explicit versions/schemas and register through the same SDK as custom tasks.

### 3.4 Result delivery and state integration

- Publish task.succeeded, task.failed or task.cancelled to orchestra.task.events.v1 via exact shared contract. Include current owner/session, fencing token and claim proof. Use stable event ID across publication retries; never claim broker ack equals durable success.
- Continue lease renewal while awaiting accepted terminal result within valid ownership/deadline. A bounded result buffer survives transient publishing failures within the process; no claim of a durable worker-local buffer unless one is implemented. Terminal renewal response communicates outcome; stop retrying after ownership invalidation. Release slots/resources safely.
- Reuse TASK-04 guarded result transaction and durable outbox/inbox. Ensure real claimed attempts transition correctly, leases are removed, accepted result/output/history and downstream dependencies commit together. Reject forged, stale, expired or duplicate results without affecting accepted state.
- Handle cooperative task.cancel signals via approved worker-directed topic and target session filtering. Renewal response/authoritative state is the fallback if control message is missed. Running cancellation must not silently report success after cancellation wins. Final robust timeout/cancellation reconciliation and retries are TASK-06.
- Valid task failures use existing persisted retry classification/next_retry_at. TASK-06 adds due-retry and expired/unclaimed recovery loops; do not prematurely claim automatic crash recovery is complete.

### 3.5 Artifacts and task logs

Keep PostgreSQL as authority for artifact metadata; use existing local SeaweedFS S3-compatible storage.

- Implement SDK upload/read helpers using authorized attempt-scoped object keys, exact ownership and integrity metadata (UUID, content type, size, SHA-256). Use restricted storage access or owner-issued scoped upload/download access; no publicly writable bucket, no cross-organization access, no worker access to another attempt's arbitrary output.
- Upload large/file outputs before submitting result, use immutable attempt-scoped keys and reference metadata in Kafka (not binary payload). Validate existence, allowed key/prefix, size/checksum and exact attempt ownership before final state transition; perform network/storage verification outside short DB write transactions and recheck current ownership under lock. Maintain output schema validity when representing artifact references. Explicitly support artifact-reference outputs in demo schema; if automatic bulk JSON spill is used, preserve original logical input/output schema and resolve references with bounded authorized retrieval, not raw type conversion.
- Only accepted current attempt can commit artifact metadata/output reference. A rejected/stale attempt may leave an orphan object but it cannot become authoritative; retention cleanup is later resilience/hardening work. Keep inline threshold configurable (approved initial target 64 KiB), reject or externalize excessive payload safely.
- Implement public authenticated read endpoints according to API_CONTRACTS.md:
  - GET /api/v1/attempts/{id}/logs (cursor/sequence filtering, bounded)
  - GET /api/v1/artifacts/{id}/download (authorized stream, content metadata and sanitized file disposition)
- Verify authorization by run/attempt/organization; stale/nonaccepted uploads must not be downloadable by guessed IDs. No plaintext storage credentials in response, history or logs. Preserve existing service-owned DB writes and approved read grants.

## 4. Real end-to-end example

Extend examples/custom_tasks from TASK-03 into an executable SDK worker deployment, without introducing platform-specific business logic.

Use the existing published four-task statistics DAG on fixed inputs:

    demo.generate_numbers
         /          \
    demo.sum_numbers  demo.count_numbers
         \          /
    demo.combine_statistics

Run the actual functions on at least two independently running compatible worker instances. Verify results against deterministic inputs, correct sum/count, dependent start after required predecessors, distinct worker/session and attempt IDs in execution history. A controlled integration workload may use small delays and worker concurrency one to demonstrate parallel branches on separate workers; do not claim Kafka guarantees strict balancing for every workflow.

Add a second built-in workflow that produces an artifact (e.g. generated CSV/report) and downloads it through authorized API. Verify bytes/checksum and correct association with accepted attempt. Supply reproducible Docker/uv/PowerShell commands for both custom and built-in demo with secure credentials.

## 5. Out of scope

- Recovery scans for expired leases, overdue unclaimed dispatch, due retries, comprehensive fault injection and DLQ replay (TASK-06).
- Cron/scheduler behavior, full frontend, SSE, full observability stack and benchmark program (later tasks).
- Modifying applied V001–V011, bypassing signed proof/lease checks or creating production fixture endpoints. If an actual schema/grant correction is required, document it and use a new approved migration.

## 6. Mandatory automated verification

Run existing Ruff lint/format, strict mypy (Docker fallback for Windows), pytest, real isolated PostgreSQL/Kafka integration, Flyway validation, Compose config, smoke and frontend regression. Extend real integration tests; worker success path must not use direct DB insertion of fake claimed results.

Add tests for:
- Concurrent claims from two sessions; one valid lease; idempotent same claimant response; mismatched credential/namespace/session, incompatible version, draining worker, stale generation, expired claim, cancelled workflow and exhausted budget rejected.
- Renewal bounded by deadline; expiry cannot be resurrected; stale fence, revoked/superseded sessions rejected; terminal status reports accepted-result outcome.
- Multiple workers and real end-to-end custom DAG with parallel fan-out/join and actual expected output; independent worker IDs, durable attempt history, correct dependency order. Register new custom callable without platform code changes.
- Standard built-in tasks, SDK argument/context injection, async and process execution, classified exception, output-schema validation, timeout and cooperative cancellation.
- Duplicate dispatch after claim, contended claim, local in-flight guard, consumer backpressure and contiguous offset behavior; duplicate result cannot double-commit. No execution of incompatible tasks.
- Result publish failure followed by successful retry within valid ownership; continued renewals, stable event ID, stale/lost ownership cannot commit result.
- Large artifact/report upload, validation/checksum, authorized download and bytes equality; forbidden unrelated/stale artifact access; bounded, deduplicated task log ingestion.
- Worker graceful drain/shutdown and heartbeat health; preservation of TASK-01–04 regressions, scope/ACL enforcement and migration validation.

Keep tests bounded and isolated from the user's development data. Record actual results, worker count and observed attempt assignments. Full chaos/load benchmark belongs to TASK-06/10, not this milestone.

## 7. Deferred manual verification — TASK-10

Document exact local commands and expected results in README for starting standard/custom workers, registering SDK functions, submitting the four-task sample via execution API, inspecting attempts/logs, downloading generated reports, and observing parallel branches.

Manual testing is deferred until the complete project is assembled. Automated end-to-end verification with real workers is mandatory now.

## 8. Acceptance criteria

- [ ] Authenticated private claim, renewal and log contracts enforce durable exclusive ownership and monotonic fencing.
- [ ] Standard/custom independent worker replicas execute exact registered functions through Kafka routing and real claims; workers have no DB or signing/admin secrets.
- [ ] Real sample workflow completes with correct outputs and verifiable parallel execution/attempt history.
- [ ] Bounded async/process runtime, deadlines, context, validated results and safe graceful drain work.
- [ ] Result publication and acceptance handle duplicates and stale ownership safely.
- [ ] Real artifacts, authorized downloads and attempt logs work; stale uploads cannot become authoritative.
- [ ] Existing automated checks and new isolated real worker integration tests pass.
- [ ] Remaining crash recovery/retry/reconciliation limitations explicitly documented; no TASK-06 or frontend work started.

## 9. Codex completion report

Return concise implementation scope, actual automated checks/results, real workflow output and attempt/worker evidence, artifact verification, migration changes (if any), limitations and unmet acceptance criteria. Do not commit/push, generate TASK-06 or claim manual verification was performed. Wait for review of the automated summary.
