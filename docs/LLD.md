
# Orchestra — Low-Level Design

**Version:** 1.0.0
**Status:** Approved — implementation pending
**Release:** 1
**References:** BRD.md, HLD.md

## 1. Purpose

This document defines the internal behavior of Orchestra's distributed workflow execution platform.

The implementation must follow the approved N-tier architecture, service boundaries and technology stack defined in HLD.md.

Core orchestration, scheduling, coordination and recovery logic must be implemented by Orchestra rather than delegated to an existing workflow engine.

---

## 2. Workflow Definition

### 2.1 Definition Model

A workflow is a Directed Acyclic Graph (DAG).

Each task node contains:

- Unique node identifier.
- Registered task type.
- Exact task version.
- Input configuration.
- Upstream dependencies.
- Conditional execution rules.
- Timeout configuration.
- Retry policy.
- Priority.

YAML and JSON representations must map to the same canonical definition.

Example:

```yaml
name: data-processing

tasks:
  - id: generate
    type: builtin.generate_data
    task_version: "1.0.0"
    inputs:
      records: 10000

  - id: aggregate
    type: builtin.aggregate
    task_version: "1.0.0"
    depends_on:
      - generate
    inputs:
      data: "${tasks.generate.output}"
    timeout_seconds: 60
    priority: 5
    retry:
      max_attempts: 3
      initial_delay_seconds: 5
      max_delay_seconds: 60
```

### 2.2 Workflow Validation

Before publication, validate:

- Unique node identifiers.
- Valid dependency references.
- Absence of cycles.
- Registered task types and versions.
- Input schema compatibility.
- Valid upstream output references.
- Conditional expressions.
- Retry, timeout and priority limits.
- Configurable workflow size limits.

Use Kahn's algorithm for topological sorting and cycle detection.

Time complexity: O(V + E).
Space complexity: O(V + E).

Use safe YAML parsing. Do not permit arbitrary object construction or Python execution through workflow definitions.

### 2.3 Workflow Versioning

A workflow has a mutable draft and immutable published versions.

Every execution references an exact published version.

Updating a draft or publishing another version must not affect existing executions.

Archiving a workflow prevents new executions but preserves historical versions and runs.

### 2.4 Input Resolution

Task inputs support:

- Static values.
- Workflow execution parameters.
- References to upstream task outputs.
- Artifact references.

References must resolve only to permitted upstream nodes.

Validate resolved inputs immediately before dispatch and again inside the worker.

Missing or incompatible required inputs produce a classified execution error rather than an unhandled exception.

### 2.5 Conditional Execution

Conditions use a restricted, deterministic expression evaluator.

Python eval(), exec() and arbitrary function invocation are prohibited.

Conditional edges determine which branches are active.

Inactive branches are marked SKIPPED. A join waits until all incoming dependencies have been resolved, then evaluates the active branches.

If no incoming branch is active, the downstream node is skipped.

A failure on an active required dependency prevents the downstream node from executing.

---

## 3. Execution Domain Model

### 3.1 Core Entities

| Entity | Responsibility |
|---|---|
| Workflow | Logical workflow identity |
| WorkflowVersion | Immutable executable definition |
| WorkflowExecution | Individual workflow run |
| TaskExecution | Logical execution of a DAG node |
| TaskAttempt | Individual execution attempt |
| TaskDefinition | Registered executable task contract |
| Worker | Worker instance and capabilities |
| Schedule | Time-based execution configuration |
| Artifact | Persisted task output reference |
| OutboxEvent | Durable unpublished message |
| ProcessedEvent | Consumer deduplication record |

Every entity requiring organization isolation carries organization ownership.

Release 1 operates with a single organization.

### 3.2 Workflow Execution States

- PENDING
- RUNNING
- CANCELLING
- SUCCEEDED
- FAILED
- CANCELLED

Allowed transitions:

| Current | Allowed next states |
|---|---|
| PENDING | RUNNING, FAILED, CANCELLING |
| RUNNING | SUCCEEDED, FAILED, CANCELLING |
| CANCELLING | CANCELLED |

SUCCEEDED, FAILED and CANCELLED are terminal.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING
    PENDING --> FAILED
    PENDING --> CANCELLING
    RUNNING --> SUCCEEDED
    RUNNING --> FAILED
    RUNNING --> CANCELLING
    CANCELLING --> CANCELLED
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

### 3.3 Task Execution States

- PENDING
- READY
- DISPATCHED
- RUNNING
- RETRY_WAIT
- SUCCEEDED
- FAILED
- SKIPPED
- CANCELLED

| Current | Allowed next states |
|---|---|
| PENDING | READY, SKIPPED, CANCELLED |
| READY | DISPATCHED, FAILED, CANCELLED |
| DISPATCHED | RUNNING, READY, FAILED, CANCELLED |
| RUNNING | SUCCEEDED, FAILED, RETRY_WAIT, CANCELLED |
| RETRY_WAIT | READY, CANCELLED |

Terminal task states:

- SUCCEEDED
- FAILED
- SKIPPED
- CANCELLED

An expired or invalidated dispatch may return to READY before an attempt begins.

### 3.4 Task Attempts

Each actual execution attempt has a separate record.

Attempt information includes:

- Attempt ID and number.
- Associated task execution.
- Assigned worker and worker session.
- Fencing token.
- Lease expiry.
- Start and completion timestamps.
- Execution deadline.
- Result or failure information.
- Attempt status.

Attempt statuses:

- DISPATCHED
- RUNNING
- SUCCEEDED
- FAILED
- TIMED_OUT
- LOST
- CANCELLED
- SUPERSEDED

A retry creates a new attempt rather than overwriting historical attempt data.

Only one attempt may hold a valid execution lease for a logical task at a time.

### 3.5 State Transition Rules

All correctness-critical transitions are owned by the Orchestrator.

Transitions must be:

- Validated against the state machine.
- Atomic.
- Idempotent where applicable.
- Protected against concurrent modification.
- Recorded with timestamps and failure reasons.

Terminal states cannot be reopened.

Re-running a workflow creates a new workflow execution.

---

## 4. Orchestration Engine

### 4.1 Execution Submission

The API validates:

- Authentication and permissions.
- Published workflow version.
- Execution parameters.
- Idempotency key.
- Request limits.

The submission and start command are persisted durably in one transaction.

The API returns an accepted execution identifier without waiting for completion.

The Orchestrator initializes the execution idempotently using that identifier.

### 4.2 Execution Initialization

1. Receive workflow start command.
2. Check durable consumer deduplication.
3. Load the immutable workflow version.
4. Create workflow execution state.
5. Create task execution records.
6. Initialize dependency tracking.
7. Mark root tasks READY.
8. Persist lifecycle events in the outbox.
9. Commit the transaction.

Repeated start commands must not create duplicate executions.

### 4.3 Dependency Resolution

Use a persisted dependency model containing:

- Upstream and downstream node references.
- Dependency resolution state.
- Conditional branch activation.
- Remaining unresolved dependency count.

Processing a terminal task resolves its outgoing dependencies.

A downstream task is eligible when:

- All required dependencies have resolved.
- Applicable upstream tasks succeeded.
- Its execution condition is satisfied.
- The workflow is not cancelling or terminal.

Each dependency must be resolved at most once.

Dependency counters are updated transactionally and must never become negative.

### 4.4 Dispatch Eligibility

A READY task is dispatchable when:

- Retry waiting period has elapsed.
- Workflow execution remains active.
- Compatible worker capacity is available.
- Configured concurrency limits permit execution.
- Inputs have been resolved successfully.

Unavailable worker capabilities leave tasks waiting with a visible reason.

### 4.5 Workflow Finalization

When task state changes:

1. Resolve affected downstream nodes.
2. Propagate blocked or skipped dependencies.
3. Evaluate newly eligible tasks.
4. Check remaining nonterminal tasks.
5. Finalize the workflow when appropriate.

Default finalization rules:

- SUCCEEDED: all applicable tasks succeeded or were legitimately skipped.
- FAILED: at least one required task permanently failed.
- CANCELLED: cancellation has been accepted and all tasks are terminal.

Independent branches may finish after another branch fails.

The workflow must not become terminal while it still has active logical tasks.

### 4.6 Concurrent Orchestrators

Multiple Orchestrator instances operate concurrently.

Use:

- PostgreSQL transactions.
- Row-level locking.
- Optimistic version checks.
- Unique constraints.
- Consistent lock acquisition order.
- Durable event deduplication.

Partitioning reduces concurrent processing contention but is not the sole correctness mechanism.

Never depend on in-memory workflow state for recovery.

---

## 5. Kafka Messaging

### 5.1 Logical Topics

| Topic | Purpose |
|---|---|
| orchestra.workflow.commands | Start and cancel commands |
| orchestra.task.dispatch.* | Capability-based task dispatch |
| orchestra.task.events | Attempt results and lifecycle events |
| orchestra.workflow.events | Workflow lifecycle updates |
| orchestra.task.control.* | Worker-directed control messages |
| orchestra.dead-letter | Unrecoverable messaging failures |

Physical topic names, partitions, schemas and retention policies are defined in API_CONTRACTS.md.

### 5.2 Event Envelope

Every message includes:

- Unique event ID.
- Event type.
- Schema version.
- Producer identity.
- Timestamp.
- Correlation ID.
- Causation ID.
- Organization ID.
- Workflow execution ID where applicable.
- Payload.
- Distributed tracing context.

An event ID remains unchanged across publication retries.

### 5.3 Partitioning

Use workflow execution ID as the partition key for workflow commands and orchestration events.

Dispatch topics are organized by compatible execution routing groups.

Workers within the same dispatch consumer group must support every task contract routed to that group.

Kafka guarantees ordering within individual partitions, not across topics or all partitions.

State validation remains necessary for delayed and out-of-order messages.

### 5.4 Delivery Semantics

Orchestra provides at-least-once message delivery.

Do not claim exactly-once execution of arbitrary Python functions.

Duplicate delivery must not cause duplicate committed state transitions.

### 5.5 Transactional Outbox

Persist business state changes and outgoing messages in the same PostgreSQL transaction.

Each producing service runs its own outbox publisher.

Publisher lifecycle:

1. Claim unpublished records safely.
2. Publish to Kafka.
3. Wait for broker acknowledgement.
4. Mark the record published.
5. Retry unsuccessful publications.

Use bounded batches and recoverable publication claims.

A crash between Kafka acknowledgement and database update may cause duplicate publication.

Consumers must handle this safely.

### 5.6 Consumer Deduplication

Database-backed consumer lifecycle:

1. Receive message.
2. Begin database transaction.
3. Insert or check processed-event record.
4. Apply valid business transition.
5. Persist resulting outbox events.
6. Commit database transaction.
7. Commit Kafka offset.

Deduplication is scoped to the logical consumer.

Offsets may advance only through successfully handled contiguous records.

Consumer rebalance and shutdown must not acknowledge unprocessed records.

### 5.7 Messaging Failures

Invalid or unsupported messages may be routed to a dead-letter topic.

Transient infrastructure failures are retried with bounded backoff.

A failed task is not automatically a dead-letter message. Business failures and messaging failures are separate concerns.

Dead-letter replay must preserve correlation and respect existing execution state.

---

## 6. Distributed Task Dispatch

### 6.1 Dispatch Lifecycle

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant DB as PostgreSQL
    participant K as Kafka
    participant W as Worker

    O->>DB: Create attempt and outbox record
    O->>K: Publish dispatch from outbox
    K->>W: Deliver compatible dispatch
    W->>O: Claim attempt via internal REST
    O->>DB: Atomically acquire lease
    O-->>W: Lease and fencing token
    W->>W: Execute registered function
    W->>O: Renew lease periodically
    W->>K: Publish attempt result
    K->>O: Deliver result
    O->>DB: Validate fencing and commit result
    O->>DB: Resolve downstream dependencies
```

### 6.2 Dispatch Message

Contains:

- Task execution ID.
- Attempt ID.
- Task type and version.
- Routing group.
- Resolved inputs or artifact references.
- Timeout.
- Priority.
- Correlation and tracing information.

Dispatch messages do not contain executable Python source code.

### 6.3 Worker Claim Protocol

Before execution, the worker reserves an available local execution slot.

It then calls an authenticated internal Orchestrator endpoint to claim the attempt.

The Orchestrator atomically verifies:

- Attempt remains dispatchable.
- Worker session is valid.
- Worker supports the task version.
- Workflow permits execution.
- Attempt has not been claimed by another worker.

Successful claim returns:

- Attempt ownership.
- Lease expiration.
- Fencing token.
- Execution deadline.

Repeated claim requests from the same worker session return the existing valid claim where appropriate.

Incompatible, cancelled, superseded or already-owned dispatches are rejected.

The worker may acknowledge a dispatch after its claim is durably established. Recovery then depends on the authoritative lease record, not solely on Kafka redelivery.

### 6.4 Dispatch Recovery

A dispatch that remains unclaimed beyond a configurable deadline must be reconciled.

If still valid, re-advertise its durable dispatch or supersede it with a new dispatch generation.

A stale message must not claim a superseded attempt.

A duplicate dispatch must never start a second valid execution of an already claimed attempt.

### 6.5 Backpressure

Apply backpressure through:

- Bounded local worker concurrency.
- Bounded dispatch and result buffers.
- Kafka consumer pause/resume.
- Configurable per-workflow concurrency.
- Dispatch batch limits.
- Worker capability and health information.
- Admission control for excessive submissions.

Kafka polling must remain independent of long-running task functions.

Priority is enforced during selection of eligible READY tasks. It does not guarantee strict global execution ordering after dispatch.

---

## 7. Worker Architecture

### 7.1 Worker Components

| Component | Responsibility |
|---|---|
| Task consumer | Receives compatible task dispatches |
| Local registry | Resolves registered Python functions |
| Execution service | Manages attempt lifecycle |
| Executor | Runs synchronous or asynchronous tasks |
| Concurrency manager | Controls available execution slots |
| Heartbeat service | Reports worker health |
| Lease manager | Renews active execution leases |
| Lifecycle service | Startup, draining and shutdown |
| Result publisher | Delivers results to Kafka |

### 7.2 Registration

During startup, the worker:

1. Loads task modules.
2. Discovers decorated task functions.
3. Generates task metadata and schemas.
4. Authenticates with the platform.
5. Registers its capabilities and concurrency.
6. Receives a worker session identity.
7. Starts heartbeat and Kafka consumer loops.

A worker restart creates a new session.

Previous sessions must not retain ownership implicitly.

### 7.3 Worker States

- STARTING
- ONLINE
- DRAINING
- OFFLINE

A DRAINING worker stops accepting new attempts while continuing active attempts where possible.

Worker health is distinct from task lease validity.

A missed worker heartbeat alone is not sufficient to accept a conflicting attempt result or transfer task ownership.

### 7.4 Execution Modes

- Asynchronous execution for I/O-bound tasks.
- Separate processes for CPU-bound tasks.
- Isolated process execution where enforced termination is required.

Blocking operations must not block the worker's Kafka polling or heartbeat loops.

Process isolation controls lifecycle and resource usage but is not a sandbox for untrusted code.

### 7.5 Graceful Shutdown

1. Mark worker DRAINING.
2. Stop accepting new dispatches.
3. Continue renewing active leases.
4. Wait within the configured shutdown grace period.
5. Publish completed results.
6. Cancel or terminate remaining isolated executions.
7. Release resources and close connections.

Unfinished attempts remain recoverable through lease expiry.

---

## 8. Distributed Coordination and Recovery

### 8.1 Task Leases

PostgreSQL is the authoritative source of task ownership.

Each active lease contains:

- Task execution ID.
- Attempt ID.
- Worker session ID.
- Fencing token.
- Expiration timestamp.

Lease acquisition and renewal are atomic operations.

Use database time for lease comparisons.

Worker clocks must not determine authoritative lease validity.

### 8.2 Fencing Tokens

Every new ownership acquisition receives a monotonically increasing fencing token scoped to the logical task execution.

Example:

- Worker A owns task with token 41.
- Worker A stops renewing its lease.
- Orchestra invalidates the attempt.
- Worker B acquires a replacement attempt with token 42.
- Results from token 41 are rejected.

Result acceptance verifies:

- Current attempt identity.
- Current fencing token.
- Worker session ownership.
- Valid lease and execution state.
- Cancellation and deadline conditions.

Validation and state updates occur in the same transaction.

Fencing prevents stale workers from committing Orchestra state. It does not automatically undo external side effects.

### 8.3 Timing Defaults

| Setting | Initial default |
|---|---:|
| Worker heartbeat interval | 5 seconds |
| Worker unhealthy threshold | 15 seconds |
| Lease duration | 30 seconds |
| Lease renewal interval | 10 seconds |
| Recovery scan interval | 5 seconds |

All timing values are configurable and must be validated through resilience tests.

### 8.4 Recovery Process

The Orchestrator runs a bounded periodic reconciliation process.

It scans for:

- Expired execution leases.
- Unclaimed dispatches.
- Due retries.
- Incomplete execution initialization.
- READY tasks awaiting capacity.
- Stalled cancellation.
- Executions requiring finalization.

Concurrent recovery processes claim or lock eligible records safely.

Expired running attempts are marked LOST.

The task is retried if its attempt budget permits; otherwise it enters FAILED.

### 8.5 Failure Matrix

| Failure | Recovery |
|---|---|
| Worker crash | Lease expiration and replacement attempt |
| Network partition | Lease expiry and stale-result rejection |
| Orchestrator crash | Consumer rebalance and durable reconciliation |
| Scheduler crash | Advisory-lock failover |
| Kafka outage | Retain unpublished durable outbox records |
| PostgreSQL outage | Pause correctness-critical processing |
| Valkey outage | Degrade caching and rate-limiting behavior |
| Duplicate event | Durable deduplication |
| Out-of-order event | State and fencing validation |
| Object storage outage | Classified retryable artifact failure |

A worker that cannot renew its lease should stop the affected execution where possible.

A worker should retain a completed result in its bounded result buffer while attempting publication and continue renewing ownership until the result is resolved or ownership is lost.

A worker crash before durable result acceptance may cause repeated task execution.

### 8.6 Consistency Rules

- PostgreSQL owns durable execution state.
- Kafka transports commands and events.
- Valkey does not determine task ownership.
- Database and Kafka transactions are not assumed to be atomic together.
- Infrastructure outages must not silently discard accepted workflows.

---

## 9. Scheduler

### 9.1 Schedule Types

Support:

- One-time execution.
- Recurring cron execution.
- Timezone-aware execution.
- Schedule enable, disable and update.

A schedule references a published workflow version and a validated input configuration.

### 9.2 Leader Election

Multiple scheduler instances compete for a PostgreSQL advisory lock.

The leader holds the lock using a dedicated database session.

Loss of that session causes loss of leadership.

A scheduler without valid leadership must stop generating scheduled occurrences.

### 9.3 Occurrence Processing

1. Acquire scheduler leadership.
2. Select due schedules in bounded batches.
3. Calculate scheduled occurrences.
4. Apply missed-run and overlap policies.
5. Persist occurrence records and start commands.
6. Advance schedule position.
7. Commit transaction.

A unique constraint on schedule ID and scheduled occurrence prevents duplicate occurrence creation.

The workflow start command uses a deterministic idempotency identifier derived from the occurrence.

### 9.4 Overlap Policies

- ALLOW: permit overlapping runs.
- SKIP: discard the occurrence when a previous run remains active.
- QUEUE: persist the occurrence until the previous run completes.

Overlap decisions must account for accepted and queued executions, not only currently running executions.

### 9.5 Missed Execution Policies

Support configurable policies:

- Skip missed occurrences.
- Execute the latest missed occurrence.
- Catch up within a bounded limit.

Store occurrence timestamps in UTC.

Retain the configured IANA timezone for cron evaluation.

Document daylight-saving behavior and test ambiguous or nonexistent local times.

---

## 10. Retries, Timeouts and Cancellation

### 10.1 Retry Policy

Each node may configure:

- Maximum attempts.
- Initial delay.
- Maximum delay.
- Exponential backoff.
- Jitter.

Maximum attempts includes the initial attempt.

Formula:

delay = min(max_delay, initial_delay * 2^(attempt_number - 1))

This delay is calculated after a failed attempt.

Apply configured jitter within the maximum delay bound.

### 10.2 Durable Retries

Retries are scheduled using a persisted next_retry_at timestamp.

The Orchestrator moves due RETRY_WAIT tasks to READY.

Workers must not retain an execution slot or sleep while waiting for a future retry.

### 10.3 Error Classification

- RETRYABLE
- NON_RETRYABLE
- VALIDATION
- TIMEOUT
- CANCELLED
- INFRASTRUCTURE
- WORKER_LOST

Retryable execution failures, timeouts and lost workers consume the configured attempt budget.

An invalid dispatch before an attempt begins must not repeatedly consume the execution attempt budget.

### 10.4 Timeouts

Each running attempt has an execution deadline.

Workers enforce local execution timeouts.

The Orchestrator also validates deadlines during lease renewal, recovery and result acceptance.

Asynchronous tasks use cooperative cancellation.

Isolated task processes may be terminated after a configured grace period.

### 10.5 Cancellation

When cancellation is accepted:

1. Move workflow to CANCELLING.
2. Prevent new dispatches and retries.
3. Cancel pending and undispatched tasks.
4. Invalidate or cancel outstanding dispatches.
5. Request cancellation of running attempts.
6. Wait for termination acknowledgement or invalidate expired ownership.
7. Finalize the workflow as CANCELLED.

Workers receive best-effort worker-directed control messages.

Lease renewal and coordination responses communicate authoritative cancellation state even when a control message is missed.

Completed task outputs remain available.

Cancellation does not roll back previously committed external effects.

---

## 11. Orchestra SDK

### 11.1 Purpose

The SDK allows developers to introduce executable business logic without modifying the Orchestra API, Orchestrator or frontend.

The SDK is an installable Python package, not a standalone service.

Location:

packages/sdk/src/orchestra_sdk/

### 11.2 Decorator-Based Task Registration

Example:

```python
from orchestra_sdk import task, TaskContext
from pydantic import BaseModel


class SalaryInput(BaseModel):
    base_salary: float
    bonus: float = 0
    deductions: float = 0


class SalaryOutput(BaseModel):
    net_salary: float


@task(
    name="payroll.calculate_salary",
    version="1.0.0",
    description="Calculate employee net salary",
    input_schema=SalaryInput,
    output_schema=SalaryOutput,
)
def calculate_salary(
    data: SalaryInput,
    context: TaskContext,
) -> SalaryOutput:
    context.logger.info("Calculating salary")

    return SalaryOutput(
        net_salary=(
            data.base_salary
            + data.bonus
            - data.deductions
        )
    )
```

The decorator registers the callable and its metadata in a local task registry when its module is imported.

The actual function remains in the worker deployment.

### 11.3 Automatic Schema Generation

Support schema generation from:

- Python type annotations.
- Function signatures.
- Pydantic input models.
- Pydantic output models.

Explicit schema declarations take precedence over inferred schemas.

Exclude injected execution context parameters from user-configurable input schemas.

Functions with unsupported annotations or ambiguous signatures fail registration with actionable errors.

Use JSON Schema as the portable task contract.

### 11.4 Task Metadata

Each registered contract includes:

- Namespaced task name.
- Semantic version.
- Description.
- Input JSON Schema.
- Output JSON Schema.
- Execution mode.
- Contract fingerprint.
- Task category.
- Default execution settings where applicable.

Task contracts are immutable for a given name and version.

A changed executable contract requires a new version.

Developers must also change versions when business logic changes incompatibly, even when the schema remains the same.

Schema fingerprints detect metadata conflicts but do not prove two functions implement identical logic.

### 11.5 Automatic Platform Registration

```mermaid
sequenceDiagram
    participant D as Developer
    participant SDK as Orchestra SDK
    participant W as Custom Worker
    participant API as Orchestra API
    participant DB as PostgreSQL
    participant UI as Workflow Editor

    D->>SDK: Define decorated Python task
    SDK->>SDK: Register function and generate schemas
    W->>API: Authenticate and register capabilities
    API->>DB: Persist task contracts
    API-->>W: Registration accepted
    UI->>API: Retrieve task library
    API-->>UI: Task metadata and JSON Schemas
    UI->>UI: Generate configuration forms
```

Registration must:

- Authenticate the worker.
- Authorize its task namespace.
- Validate metadata and schemas.
- Detect conflicting task contracts.
- Persist compatible registrations idempotently.
- Associate worker sessions with capabilities.
- Preserve task metadata when workers disconnect.

The worker must not accept dispatches until registration succeeds.

### 11.6 Task Execution Context

Expose:

- Organization ID.
- Workflow execution ID.
- Task execution ID.
- Attempt ID.
- Attempt number.
- Stable logical idempotency key.
- Structured logger.
- Cancellation status.
- Artifact utilities.

The logical idempotency key remains stable across retries of the same task execution.

Attempt IDs remain unique.

Custom functions are responsible for using the idempotency key when interacting with external systems.

### 11.7 Runtime Validation

Before invoking the task:

1. Resolve task name and exact version.
2. Deserialize and validate inputs.
3. Inject execution context.
4. Execute the callable.
5. Validate the output contract.
6. Serialize the result or create an artifact.
7. Report success or classified failure.

Unregistered or incompatible functions must not be executed.

### 11.8 Custom Worker Deployment

A developer creates a Python project:

```text
payroll-worker/
├── tasks.py
├── main.py
├── pyproject.toml
└── Dockerfile
```

The project installs compatible Orchestra SDK and worker runtime packages.

The worker loads its task modules and starts using authenticated platform configuration.

The developer does not need to upload Python code to the platform or manually create matching task definitions in the UI.

### 11.9 Built-in Tasks

Standard workers provide:

- Dataset generation.
- Structured data transformation.
- Schema validation.
- Numerical aggregation.
- CSV and JSON processing.
- Conditional evaluation.
- Controlled delay.
- Report generation.
- CPU and I/O workload simulation.
- Controlled failure simulation.

Built-in tasks use the same registration and execution contracts as custom tasks.

---

## 12. Artifact Management

### 12.1 Storage Strategy

Persist small structured outputs in PostgreSQL.

Store large outputs and generated files in local S3-compatible object storage.

Kafka messages contain metadata and references rather than large binary payloads.

### 12.2 Artifact Metadata

An artifact includes:

- Artifact ID.
- Organization ownership.
- Workflow execution ID.
- Task execution and attempt IDs.
- Object storage key.
- Content type.
- Size.
- Checksum.
- Creation timestamp.

### 12.3 Artifact Consistency

Workers upload artifacts using attempt-scoped immutable keys.

The Orchestrator validates artifact references before committing corresponding task results.

Artifacts from superseded or rejected attempts must not become the authoritative output of a task.

Orphaned uploads are cleaned up through a retention-based reconciliation process.

Artifact reads and downloads require authorization.

Storage thresholds, retention periods and exact object storage implementation are finalized through technical configuration.

---

## 13. Frontend Design

Follow the feature-based React architecture defined in HLD.md.

### 13.1 Application Modules

- Authentication.
- Overview dashboard.
- Workflows.
- Visual workflow editor.
- Task library.
- Executions.
- Schedules.
- Workers.
- Monitoring.
- User administration.
- Settings.

### 13.2 Workflow Editor

Use React Flow for graph editing.

Support:

- Drag and drop task nodes.
- Connect dependency edges.
- Configure task inputs.
- Map upstream outputs.
- Configure conditional branches.
- Configure retries, priorities and timeouts.
- Validate workflow definitions.
- Import/export YAML and JSON.
- Save drafts and publish versions.

The canonical workflow definition remains independent of visual node coordinates.

Presentation layout metadata may be stored separately.

### 13.3 Schema-Driven Task Configuration

Generate task forms dynamically from registered JSON Schemas.

Support:

- Strings, numbers and booleans.
- Enumerations.
- Arrays and nested objects.
- Required and optional properties.
- Schema defaults.
- Static input mode.
- Upstream output reference mode.

Provide structured JSON editing for supported schemas that cannot be adequately represented by simple form controls.

The backend remains authoritative for validation.

Adding a new custom task must not require frontend code changes.

### 13.4 Task Library

Display:

- Task name and description.
- Version.
- Input and output contracts.
- Built-in or custom category.
- Compatible worker availability.
- Registration information.

Offline task capabilities remain discoverable.

### 13.5 Live Execution Updates

Use Server-Sent Events for live execution updates.

Use a fetch-based SSE client to attach Bearer authentication headers.

Support reconnect, event identifiers and execution snapshot refresh when replay is unavailable.

The UI must not rely on SSE as the authoritative execution store.

Execution detail views include:

- Live DAG state.
- Task attempts.
- Worker assignments.
- Timing information.
- Retry counts.
- Inputs and outputs.
- Failure reasons.
- Logs and trace links.

---

## 14. Authentication and Authorization

### 14.1 User Authentication

Use email and password authentication.

Passwords are hashed using Argon2id.

Issue signed short-lived JWT access tokens.

Suggested defaults:

- Access token lifetime: 15 minutes.
- Refresh token lifetime: 7 days.

Access tokens include user identity, organization identity, session identity, expiration and authorization context.

Validate token signatures, issuer, audience and expiration.

### 14.2 Token Storage

Frontend access tokens remain in memory.

API requests use:

Authorization: Bearer <access_token>

Refresh tokens are opaque, cryptographically random values.

Store refresh tokens in Secure HttpOnly cookies in HTTPS deployments.

Store only hashed refresh token values in PostgreSQL.

### 14.3 Refresh Token Rotation

Every successful refresh:

1. Validates the current session and token.
2. Invalidates the consumed refresh token.
3. Issues a replacement refresh token.
4. Issues a new access token.

Rotation must be atomic.

Reuse of an already-consumed refresh token revokes the affected session family.

The frontend coordinates concurrent refresh requests.

Logout revokes the refresh session.

Previously issued access tokens may remain valid until expiration unless an explicit revocation mechanism is enforced.

### 14.4 CSRF and Browser Security

Bearer-authenticated API requests do not rely on automatically attached authentication cookies.

Cookie-authenticated endpoints require appropriate CSRF protection and Origin validation.

Configure restrictive CORS, cookie SameSite settings and HTTPS for deployment.

Do not place access or refresh tokens in URLs or logs.

Local development security exceptions must be explicit and limited to local development.

### 14.5 RBAC

| Capability | Admin | Developer | Operator |
|---|---|---|---|
| Manage users | Yes | No | No |
| Manage service credentials | Yes | No | No |
| Create and publish workflows | Yes | Yes | No |
| Trigger workflows | Yes | Yes | Yes |
| Configure schedules | Yes | Yes | No |
| Monitor execution | Yes | Yes | Yes |
| Cancel execution | Yes | Yes | Yes |
| Drain workers | Yes | No | Yes |
| View administrative audit | Yes | No | No |

Authorization is enforced server-side.

This is the initial permission matrix; resource-level rules are finalized in API contracts.

### 14.6 Service Authentication

Internal services and workers use separate service credentials.

Worker credentials are scoped to authorized capabilities and namespaces.

Credentials must be revocable and stored securely.

Internal claim, renewal, heartbeat and registration endpoints are not public administrative endpoints.

Kafka clients use service-specific authorization and restricted topic permissions.

### 14.7 Audit Logging

Record significant events:

- Authentication and session changes.
- User and permission changes.
- Workflow publication and archival.
- Execution initiation and cancellation.
- Schedule changes.
- Worker registration and administrative actions.
- Service credential changes.

Never record raw passwords, tokens or sensitive task values.

---

## 15. Observability

### 15.1 Structured Logging

All services emit structured JSON logs.

Correlation fields include:

- Request ID.
- Correlation ID.
- Workflow execution ID.
- Task execution ID.
- Attempt ID.
- Worker ID.
- Service name.

Sensitive values must be redacted.

Task logs must be bounded and associated with the relevant attempt.

### 15.2 Metrics

| Component | Metrics |
|---|---|
| API | Request rate, errors, p95/p99 latency |
| Orchestrator | Active workflows, transition rate, dispatch latency |
| Kafka | Consumer lag, publication failures |
| Outbox | Pending records, oldest unpublished age |
| Worker | Utilization, active attempts, execution latency |
| Scheduler | Trigger delay, missed occurrences |
| Reliability | Retries, expired leases, recovered tasks |
| Infrastructure | CPU, memory, connections, storage |

Use Prometheus and Grafana.

Do not use execution IDs or attempt IDs as high-cardinality metric labels.

### 15.3 Distributed Tracing

Use OpenTelemetry with Jaeger.

Propagate trace context through REST requests and Kafka message headers.

Trace:

- Execution submission.
- Execution initialization.
- Dependency resolution.
- Task dispatch.
- Worker execution.
- Result processing.
- Workflow completion.

Long-running asynchronous operations may use linked spans rather than indefinitely open parent spans.

### 15.4 Health Endpoints

Each service exposes liveness and readiness checks.

Liveness indicates the process is functioning.

Readiness reflects dependencies required for the service to perform its responsibilities.

Dependency outages must not automatically cause unnecessary restart loops.

Valkey failures should be reflected as degraded functionality where appropriate.

---

## 16. Data Ownership and Transactions

| Domain | Authoritative owner |
|---|---|
| Identity and sessions | Control Plane API |
| Workflow definitions | Control Plane API |
| Task registry and worker registration | Control Plane API |
| Execution state and task leases | Orchestrator |
| Schedules and occurrences | Scheduler |
| Audit records | Authorized audit producers/API |
| Outbox and deduplication | Respective producing/consuming services |

Each service has restricted database credentials.

The API uses explicitly authorized reads or owner-mediated commands to access scheduling and execution functionality.

Workers must not directly modify orchestration tables.

Transaction boundaries belong in the service layer.

Repositories perform persistence and queries without embedding orchestration business logic.

Flyway exclusively manages schema evolution.

Detailed table ownership, grants, constraints and indexes are specified in DATABASE.md.

---

## 17. Testing Strategy

### 17.1 Unit Tests

Cover:

- DAG validation and cycle detection.
- Dependency resolution.
- State transitions.
- Conditional evaluation.
- Retry calculations.
- Schedule evaluation.
- SDK registration.
- Input/output validation.

Core algorithms must be independently testable without infrastructure.

### 17.2 Integration Tests

Cover:

- PostgreSQL transactions and locking.
- Transactional outbox.
- Consumer deduplication.
- Concurrent task claims.
- Lease renewal and fencing.
- Scheduler leadership.
- Authentication and token rotation.
- Artifact persistence.
- Custom worker registration.

### 17.3 End-to-End Tests

Cover:

- Login and authorization.
- Workflow creation and publication.
- Built-in task workflows.
- Custom SDK task discovery.
- Parallel execution.
- Scheduling.
- Cancellation.
- Retry and failure inspection.
- Live execution monitoring.

### 17.4 Resilience Tests

Verify:

- Worker termination during execution.
- Scheduler leader termination.
- Orchestrator restart during processing.
- Duplicate Kafka delivery.
- Expired lease and stale worker results.
- Kafka unavailability.
- PostgreSQL interruption and recovery.
- Network latency and disconnection.
- Valkey interruption.
- Outbox publisher crash after broker acknowledgement.

Use Toxiproxy and controlled container termination.

### 17.5 Performance Tests

Measure:

- Submission throughput.
- Task processing throughput.
- Queue latency.
- End-to-end execution latency.
- P95 and P99 latency.
- Horizontal scaling efficiency.
- Recovery time.
- Infrastructure resource usage.

Use reproducible Locust workloads.

Performance targets and capacity claims must be supported by measured results.

---

## 18. Demonstration Requirements

The completed platform must support a fully local demonstration using Docker Compose.

Provide sample workflows demonstrating:

1. Sequential execution.
2. Parallel execution and joins.
3. Conditional branching.
4. Custom Python task registration.
5. Automatic dynamic task configuration forms.
6. Worker crash and automatic recovery.
7. Scheduler leader failover.
8. Automatic retries.
9. Duplicate event handling.
10. Horizontal worker scaling.

No paid APIs, external credentials or AI dependencies are required.

---

## 19. Engineering Rules

- Follow the approved N-tier service structure.
- Keep API routes and consumers thin.
- Place business logic in service and engine layers.
- Keep database queries in repositories.
- Do not import another service's internal implementation.
- Version shared contracts.
- Use durable state for recovery.
- Never assume Kafka delivery is exactly once.
- Do not depend on Valkey for execution correctness.
- Do not execute browser-submitted Python code.
- Do not claim process isolation is a security sandbox.
- Preserve immutable workflow and task contracts.
- Maintain automated tests and structured observability.

---

## 20. Remaining Design Documents

DATABASE.md:

- Tables and relationships.
- Entity constraints.
- Indexes.
- Database ownership and grants.
- Migration sequence.
- ER diagrams.

API_CONTRACTS.md:

- REST endpoints and schemas.
- Internal coordination endpoints.
- SDK registration protocol.
- SSE events.
- Kafka topics and event payloads.
- Error contracts.

IMPLEMENTATION_PLAN.md:

- Approximately ten consolidated implementation tasks.
- Implementation dependencies.
- Acceptance criteria.
- Manual verification.

AGENTS.md:

- Codex implementation instructions.
- Architecture and coding conventions.
- Testing requirements.
- Documentation authority.
