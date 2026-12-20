# Orchestra — API and Event Contracts

**Version:** 1.0.0  
**Status:** Approved design; implementation pending  
**Release:** 1  
**References:** BRD.md, HLD.md, LLD.md, DATABASE.md

## 1. Scope and contract authority

This specification defines the public REST API, internal coordination interfaces, Kafka event contracts and frontend SSE protocol. Use Pydantic models for runtime validation and OpenAPI generation. Shared event models and envelopes belong in packages/contracts; the SDK exposes task registration declarations and the worker runtime consumes these contracts. Services must not import one another's business logic.

All example UUID aliases in schema descriptions are placeholders, not valid wire values. The tables and field definitions below are normative; illustrative examples are not additional requirements. Generate OpenAPI and versioned JSON Schema artifacts from the implemented models. This is not an already running API or generated OpenAPI specification.

## 2. Common REST conventions

| Concern | Contract |
|---|---|
| Public prefix | /api/v1 |
| Internal prefix | /internal/v1 (never exposed by public ingress) |
| Format | application/json, except explicitly declared file or SSE formats |
| Authentication | Public JWT Bearer token; internal scoped service credentials |
| Identifiers | UUID strings unless specified otherwise |
| Dates | ISO 8601 UTC timestamps; cron uses IANA timezone |
| Request correlation | X-Request-ID response header; accept a safe UUID request ID or generate one |
| Errors | application/problem+json |
| Pagination | Cursor-based |
| Mutation concurrency | Strong ETag and If-Match for mutable drafts and schedules |
| Async work | 202 Accepted after durable submission; Location header |
| API documentation | FastAPI OpenAPI, Swagger; restrict internal docs to internal network |

### 2.1 Notation

Types: uuid, string, integer, number, boolean, datetime, object (JSON object), json (any JSON value), array<T>, enum. Fields followed by ? are optional; fields marked nullable may be null. Unless explicitly optional or nullable, fields are required and non-null. Reject unknown fields in write requests and v1 commands; clients should ignore unknown additive response fields. JSON object limits, string lengths and numeric bounds match DATABASE.md. Validate input types strictly, avoid implicit coercion of task inputs, and reject non-finite numbers.

Organization ID derives from the authenticated principal. Return only authorized tenant-scoped resources. Do not accept arbitrary organization ownership in public bodies. IDs in nested paths must belong to the specified parent.

### 2.2 Collection response

```json
{
  "items": [],
  "next_cursor": null,
  "has_more": false
}
```

Query parameters: limit (integer, default 25, range 1–100); cursor (opaque string); sort (only documented resource-specific values). Cursors encode the stable sort key and tie-breaking ID, bind to the organization/filter/sort, and are integrity protected. Invalid or mismatched cursor: 400. Default order for history is descending created_at, id; versions descending version; name lists ascending name, id. No mandatory total count. Do not use offset for large histories.

### 2.3 Errors

```json
{
  "type": "urn:orchestra:errors:workflow-cycle-detected",
  "title": "Invalid workflow definition",
  "status": 422,
  "detail": "The workflow contains a circular dependency.",
  "code": "WORKFLOW_CYCLE_DETECTED",
  "request_id": "95d18210-6c9f-4a83-bf36-10ce69a34234",
  "errors": [
    {
      "path": "tasks[2].depends_on",
      "code": "CYCLE",
      "message": "The dependency introduces a cycle."
    }
  ]
}
```

errors is optional; each item has path, code, message strings. Use sanitized messages; never expose stack traces, SQL, credentials, raw tokens or private payload details.

| HTTP | Meaning / example codes |
|---|---|
| 200 | Successful read, update or idempotent action |
| 201 | Resource created; Location identifies resource |
| 202 | Durable asynchronous request accepted |
| 204 | Successful action with no body |
| 400 | INVALID_CURSOR, INVALID_REQUEST, INVALID_FILTER |
| 401 | AUTHENTICATION_REQUIRED, INVALID_TOKEN |
| 403 | FORBIDDEN, CSRF_REJECTED, NAMESPACE_FORBIDDEN |
| 404 | RESOURCE_NOT_FOUND (also for inaccessible organization) |
| 409 | IDEMPOTENCY_CONFLICT, INVALID_STATE, CONTRACT_CONFLICT, CLAIM_CONFLICT |
| 412 | REVISION_MISMATCH |
| 413 | PAYLOAD_TOO_LARGE |
| 422 | VALIDATION_ERROR, WORKFLOW_CYCLE_DETECTED, SCHEMA_MISMATCH |
| 428 | PRECONDITION_REQUIRED where If-Match is mandatory |
| 429 | RATE_LIMITED, include Retry-After where meaningful |
| 503 | DEPENDENCY_UNAVAILABLE, CAPACITY_UNAVAILABLE; Retry-After where appropriate |

Use 401 with WWW-Authenticate for invalid/missing Bearer tokens. A missing mandatory idempotency header is 422. Successful accepted work is not returned as failed merely because Kafka is unavailable after durable commit.

### 2.4 Optimistic concurrency and idempotency

Draft and schedule GET responses include ETag (quoted revision). PUT/PATCH and publish operations require matching If-Match. Lock resource and compare revision in the same transaction. Missing header 428; mismatch 412. Increment draft revision on successful publication as well as edit so retrying the original publication precondition cannot produce duplicate publication. Clients refetch after ambiguous response. For workflow metadata and user fields, PATCH performs atomic field updates; no unsupported fields or state transitions.

Submission POST /executions and /executions/{id}/rerun require Idempotency-Key (nonblank <=200 characters). Scope by organization and requester. Canonically hash operation, relevant resource identity and request parameters. The API transaction inserts workflow.execution_requests and an outbox command together. Identical replay returns original 202 submission; changed hash returns 409. Rerun uses a new execution ID, original version, and original inputs unless explicit replacement supplied. Cancel requests use deterministic command IDs per execution or deduplicating state guards; repeated cancellation does not reopen or multiply attempts.

## 3. Authentication and authorization

### 3.1 Public identity routes

| Method / path | Request | Success |
|---|---|---|
| POST /auth/login | LoginRequest | 200 AuthResponse + refresh/CSRF cookies |
| POST /auth/refresh | no body; refresh cookie + CSRF header | 200 AuthResponse + rotated cookies |
| POST /auth/logout | no body; refresh cookie + CSRF header | 204; revoke session and clear cookies |
| GET /auth/me | Bearer token | 200 User |
| GET /users | list filters role?, active?, search? | 200 Page<User> |
| POST /users | UserCreate | 201 User |
| GET /users/{id} | UUID path | 200 User |
| PATCH /users/{id} | UserPatch | 200 User |

LoginRequest: email:string, password:string. Use Argon2id; generic credential errors; bounded rate limiting. No public self-registration in R1; bootstrap initial administrator securely and allow authorized administration.
AuthResponse: access_token:string, token_type:"Bearer", expires_in:integer seconds (default 900), user:User.
User: id:uuid, email:string, display_name:string, role:ADMIN|DEVELOPER|OPERATOR, is_active:boolean, created_at:datetime, updated_at:datetime.
UserCreate: email, display_name, password, role; active?:boolean default true.
UserPatch: display_name?, role?, is_active?, password?; at least one, no null. Password change revokes affected refresh sessions. Prevent deactivation/removal of the last active admin transactionally.

Refresh tokens are random opaque secrets; store digests only. Use HttpOnly refresh cookie (Secure on HTTPS), scoped to /api/v1/auth, SameSite=Lax by default. Use a separately readable CSRF token bound cryptographically to the refresh session and submitted as X-CSRF-Token; validate Origin for cookie-authenticated actions including login (login uses Origin check before cookie creation). CORS only permits configured UI origins and credentials where needed. Keep access token in memory; no URLs/localStorage. Rotate refresh token atomically; reuse revokes session family. Serialize frontend refresh operations. Logout clears cookies using matching attributes. Already signed access tokens may remain valid until expiration unless revocation is checked; enforce disabled account and current role/session policy server-side for protected operations, with no unsafe stale authorization cache.

JWT claims: sub (user ID), org_id, sid, role, iss, aud, iat, exp, jti. Verify signature with allowed algorithm, issuer, audience, time and identity. Default refresh lifetime seven days; server enforces session expiration. Deployment secrets via configuration; no hardcoded keys.

### 3.2 RBAC

| Permission | Admin | Developer | Operator |
|---|---|---|---|
| Own profile / read workflows, task definitions | Yes | Yes | Yes |
| User and service credential management | Yes | No | No |
| Create/edit/clone/archive/publish workflows, import | Yes | Yes | No |
| Export workflow definitions | Yes | Yes | Yes |
| Submit, rerun, cancel executions | Yes | Yes | Yes |
| View execution details, authorized outputs/logs | Yes | Yes | Yes |
| Read schedules | Yes | Yes | Yes |
| Create/edit/archive schedules | Yes | Yes | No |
| View workers and capabilities | Yes | Yes | Yes |
| Drain workers | Yes | No | Yes |
| Admin audit logs | Yes | No | No |

Single organization R1; all access tenant scoped. Avoid logging raw task inputs; users with execution read permission see permitted outputs, and sensitive data requires redaction/product policy. No worker credential may call administrative user routes.

### 3.3 Internal service authentication

Use Authorization: Bearer <service credential> with high-entropy opaque token formatted as credential identifier + secret. API validates digest and active scope/organization; internal services may call API's authenticated introspection endpoint (below), using their own service credential verified against trusted deployment configuration or approved service credential verifier. No recursive introspection. Service-to-service channels are authenticated and protected in deployed environments. Worker identity binds to registered credential and live session. Restrict Kafka topic/group ACLs separately; worker REST credentials are not Kafka passwords. No public ingress access to internal endpoints.

POST /internal/v1/credentials/introspect (API; authenticated platform services only): {token:string, required_scope?:string}. 200 {active:boolean, credential_id?:uuid, organization_id?:uuid, principal_type?:SERVICE|WORKER, scopes?:array<string>, allowed_namespaces?:array<string>}. Inactive returns active:false only. Never echo secret or log body. Fail closed on verification failure; no stale positive cache beyond explicit revocation policy.

## 4. Workflow definitions and management

### 4.1 Canonical workflow contract

WorkflowDefinition:
- name:string (1–200); parameters_schema?:object (JSON Schema, default empty object schema).
- tasks:array<TaskNode> (nonempty, bounded).
- edges?:array<ConditionalEdge> (default []); optional when dependencies have no conditions.

TaskNode:
- id:string (1–150, unique within graph).
- type:string (namespace-qualified registered name), task_version:string (exact registered semantic version).
- depends_on?:array<string> (unique upstream node IDs, default []).
- inputs?:object (default {}).
- condition?:object|null (restricted expression AST).
- timeout_seconds?:integer (positive; default task contract or platform default).
- priority?:integer (default 0).
- retry?:RetryPolicy.

ConditionalEdge: from:string, to:string, condition:object (restricted expression AST). An edge condition refers to an existing depends_on pair, at most one per pair. Nodes and edges must form an acyclic graph. RetryPolicy: max_attempts:integer >=1, initial_delay_seconds:integer >=0, max_delay_seconds:integer >= initial_delay_seconds, backoff:"exponential", jitter:boolean. Initial default max_attempts=3, delay=5, max=60, jitter=true unless task contract overrides. Bounds configurable. Retry attempts include first claim, not superseded dispatch messages.

Input values may be literal JSON or full-string references: ${workflow.inputs.field} or ${tasks.node_id.output.field}, including whole output ${tasks.node_id.output}. Resolve references structurally, never execute expressions or interpolate arbitrary source. References must target upstream nodes; validate known schema compatibility and validate resolved data before dispatch. JSON strings starting with reference syntax require escaping by explicit literal wrapper {"literal": value} if needed; reference wrapper/literal handling must round-trip in YAML and UI. Conditional AST supports typed literal, input/output reference, comparisons eq/ne/lt/lte/gt/gte, and/or/not; reject unknown operators, unsafe evaluation, missing operands and inappropriate types. A node condition is evaluated after dependency resolution; active required failed dependencies block downstream.

Publish fills effective task defaults and pins exact task contract versions; execution always uses immutable version. Editor layout is separate object mapping node IDs to {x:number,y:number}; optional, ignored by engine.

### 4.2 REST routes

| Method / path | Request | Success |
|---|---|---|
| POST /workflows | WorkflowCreate | 201 Workflow |
| GET /workflows | search?, archived? | 200 Page<Workflow> |
| GET /workflows/{id} | — | 200 Workflow |
| PATCH /workflows/{id} | WorkflowPatch | 200 Workflow |
| GET /workflows/{id}/draft | — | 200 WorkflowDraft + ETag |
| PUT /workflows/{id}/draft | DraftPut + If-Match | 200 WorkflowDraft + ETag |
| POST /workflows/{id}/validation | {definition?:WorkflowDefinition} | 200 ValidationResult |
| POST /workflows/{id}/versions | {} + If-Match draft | 201 WorkflowVersion |
| GET /workflows/{id}/versions | cursor/limit | 200 Page<WorkflowVersionSummary> |
| GET /workflows/{id}/versions/{version} | version positive integer | 200 WorkflowVersion |
| POST /workflows/{id}/clone | {name:string, version?:integer} | 201 Workflow |
| POST /workflows/{id}/archive | {} | 200 Workflow |
| POST /workflows/import | WorkflowImport | 201 Workflow |
| GET /workflows/{id}/export | version?:integer, format:json|yaml default json | 200 file |

WorkflowCreate: name:string, description?:string, definition?:WorkflowDefinition, editor_layout?:object. Create draft atomically; allow incomplete draft (including empty task list) while structural shape is valid. Publish validation enforces nonempty graph and all semantic rules.
WorkflowPatch: name?, description?; one or more. Archived workflows reject edits/publication.
Workflow: id:uuid, name:string, description:string, created_by:uuid, created_at:datetime, updated_at:datetime, archived_at:datetime|null, latest_version:integer|null.
WorkflowDraft: workflow_id:uuid, definition:object, editor_layout:object, revision:string, updated_by:uuid, updated_at:datetime.
DraftPut: definition:object, editor_layout?:object (default {}). Saving a structurally valid but incomplete draft is permitted.
WorkflowVersionSummary: id:uuid, workflow_id:uuid, version:integer, published_at:datetime, published_by:uuid.
WorkflowVersion: summary fields plus definition:WorkflowDefinition, editor_layout:object, definition_hash:string (hex SHA-256).
ValidationResult: valid:boolean, errors:array<FieldError>, warnings:array<FieldError>. Validation endpoint returns 200 valid:false for semantic issues; publish fails 422. Offline capability is a warning, not invalid registration.
WorkflowImport: format:"json"|"yaml", content:string, name?:string. Parse with safe parser; import as draft, no automatic publish. Enforce byte/depth/node limits, reject unknown unsafe YAML tags. Clone copies specified immutable version (or current draft if version absent) to new draft. Archive prevents new triggers (including queued, not-yet-accepted schedule occurrences); accepted runs finish normally. Export current draft if version absent; send attachment content application/json or application/yaml with sanitized filename.

## 5. Execution API

### 5.1 Submission

POST /executions; mandatory Idempotency-Key.

```json
{
  "workflow_version_id": "c9621b42-50eb-4e40-995b-502fdd7411b8",
  "inputs": {"record_count": 10000}
}
```

ExecutionCreate: workflow_version_id:uuid, inputs?:object default {}. Validate published version, authorization, active workflow and parameters. Transactionally persist request + outbox. Do not perform DAG orchestration in API.

Response 202 ExecutionAccepted + Location: /api/v1/executions/{id}

```json
{
  "id": "b86a3c53-a89e-4fdc-bf24-51d668174873",
  "status": "PENDING",
  "accepted_at": "2026-12-20T10:30:00Z"
}
```

ExecutionAccepted: id:uuid, status:"PENDING" (acknowledgement), accepted_at:datetime. Idempotent replay returns original acknowledgement; use GET for current status. Between commit and initialization, GET/list expose accepted request as pending using preallocated ID. Avoid duplicates when execution row appears.

### 5.2 Routes

| Method / path | Request/filter | Success |
|---|---|---|
| POST /executions | ExecutionCreate + Idempotency-Key | 202 ExecutionAccepted |
| GET /executions | workflow_id?, workflow_version_id?, status?, trigger_type?, from?, to? | 200 Page<Execution> |
| GET /executions/{id} | — | 200 Execution |
| POST /executions/{id}/cancel | {reason?:string} | 202 ActionAccepted or 200 already cancelling/cancelled |
| POST /executions/{id}/rerun | {inputs?:object} + Idempotency-Key | 202 ExecutionAccepted |
| GET /executions/{id}/tasks | status?, node_id? | 200 Page<TaskExecution> |
| GET /executions/{id}/tasks/{task_id} | — | 200 TaskExecution |
| GET /executions/{id}/tasks/{task_id}/attempts | status? | 200 Page<TaskAttempt> |
| GET /executions/{id}/events | type?, task_id? | 200 Page<ExecutionEvent> |
| GET /executions/{id}/stream | authorized SSE | 200 text/event-stream |
| GET /attempts/{id}/logs | level?, sequence_after? | 200 Page<TaskLog> |
| GET /artifacts/{id}/download | — | 200 streamed file |

Cancellation sends durable workflow.cancel command. ActionAccepted: resource_id:uuid, action:"cancel", accepted_at:datetime; for already cancelling/cancelled return current Execution (200). Terminal succeeded/failed returns 409. PENDING but not initialized cancellations must be honored by Orchestrator even if received before start: reconcile the durable request and initialize/cancel idempotently or record a durable cancellation marker via the execution row. No lost cancellation from cross-topic or publication races. A cancellation racing with existing completion is resolved by authoritative transition order; acceptance means requested, not guaranteed cancellation.

Execution: id:uuid, workflow_version_id:uuid, trigger_type:MANUAL|API|SCHEDULE, triggered_by:uuid|null, status:WorkflowState, inputs:object, state_version:string, created_at:datetime, started_at:datetime|null, completed_at:datetime|null, failure_reason:string|null, counts:object{total, pending, ready, dispatched, running, retry_wait, succeeded, failed, skipped, cancelled} all nonnegative integers. Pre-initialization counts are zero; status PENDING, state_version="0". WorkflowState matches execution enum in DATABASE.md.
TaskExecution: id:uuid, workflow_execution_id:uuid, node_id:string, task_version_id:uuid, status:TaskState, priority:integer, resolved_inputs:object|null, output:json, unresolved_dependencies:integer, attempt_count:integer, max_attempts:integer, next_retry_at:datetime|null, state_version:string, wait_reason:string|null, error_details:object|null, created_at:datetime, started_at:datetime|null, completed_at:datetime|null. TaskState matches DATABASE.md.
TaskAttempt: id:uuid, task_execution_id:uuid, dispatch_generation:integer, attempt_number:integer|null, worker_session_id:uuid|null, status:AttemptState, dispatched_at:datetime, claimed_at:datetime|null, deadline_at:datetime|null, completed_at:datetime|null, error_code:string|null, error_details:object|null, result:json. No private claim token in public API.
ExecutionEvent: id:string (decimal BIGINT), workflow_execution_id:uuid, task_execution_id:uuid|null, task_attempt_id:uuid|null, event_type:string, old_state:string|null, new_state:string|null, details:object, created_at:datetime.
TaskLog: sequence_number:string, level:string, message:string, attributes:object, emitted_at:datetime, received_at:datetime. Sort by sequence_number ascending; no log completeness guarantee if cap reached. Use decimal JSON strings for BIGINT fields consistently (numeric history IDs, fences, state/revision counters, dispatch generations and sequence numbers); parse exactly. Lifecycle attempt counts and bounded config integers remain JSON numbers.

ArtifactReference: {artifact_id:uuid, content_type:string, size_bytes:string, checksum_sha256:string}. Artifact downloads verify organization and accepted attempt ownership; stream authorized object with Content-Type, Content-Disposition, and size when known. Do not expose long-lived storage credentials or object keys in public output. Return 503 for temporarily unavailable artifact storage.

## 6. Scheduling API

| Method / path | Request | Success |
|---|---|---|
| POST /schedules | ScheduleCreate | 201 Schedule; 200 compatible replay |
| GET /schedules | enabled?, workflow_version_id?, schedule_type?, archived? | 200 Page<Schedule> |
| GET /schedules/{id} | — | 200 Schedule + ETag |
| PATCH /schedules/{id} | SchedulePatch + If-Match | 200 Schedule + ETag |
| DELETE /schedules/{id} | If-Match | 204 (archive) |
| GET /schedules/{id}/occurrences | status?, from?, to? | 200 Page<Occurrence> |

ScheduleCreate: id:uuid (client-generated stable create identifier), name:string, workflow_version_id:uuid, schedule_type:ONCE|CRON, cron_expression?:string, run_at?:datetime, timezone?:string default UTC, inputs?:object default {}, overlap_policy:ALLOW|SKIP|QUEUE, misfire_policy:SKIP|LATEST|CATCH_UP, max_catch_up?:integer default 10, enabled?:boolean default true. ONCE requires future run_at and no cron; CRON requires valid cron expression and no run_at. Validate pinned version and inputs. Duplicate ID with identical original accessible state returns 200; different current content returns 409, never creates duplicate. Define cron five-field minute resolution; evaluate in configured IANA timezone; skip nonexistent local times, repeat ambiguous local time for each distinct UTC occurrence. Test DST.
SchedulePatch: any mutable ScheduleCreate field except id; one or more, explicit null only for cron_expression/run_at when changing type. If changing schedule type, supply consistent pair. Updates affect future occurrences, not accepted runs.
Schedule: ScheduleCreate fields normalized including nullable cron_expression/run_at, created_by:uuid, revision:string, next_run_at:datetime|null, last_scheduled_at:datetime|null, created_at:datetime, updated_at:datetime, archived_at:datetime|null.
Occurrence: id:uuid, schedule_id:uuid, scheduled_at:datetime, workflow_version_id:uuid, schedule_revision:string, execution_id:uuid, status:QUEUED|ACCEPTED|SKIPPED, reason:string|null, created_at:datetime, accepted_at:datetime|null.

API forwards authenticated principal and validated mutation to Scheduler internal interface, using separate service credential. Scheduler authorizes delegated organization/user context from trusted API and owns transactions. Reads use approved DB permissions. Archive disables scheduling; queued unaccepted occurrences are skipped; never undo accepted executions. Internal route mirrors public body and preconditions (section 9).

## 7. Task registry, worker administration and credentials

| Method / path | Query/request | Success |
|---|---|---|
| GET /task-definitions | category?, search?, availability? | 200 Page<TaskDefinition> |
| GET /task-definitions/{id} | — | 200 TaskDefinition |
| GET /task-definitions/{id}/versions | — | 200 Page<TaskVersion> |
| GET /task-versions/{id} | — | 200 TaskVersion |
| GET /workers | status?, capability_version_id?, search? | 200 Page<Worker> |
| GET /workers/{id} | — | 200 Worker |
| GET /workers/{id}/capabilities | — | 200 Page<Capability> |
| POST /workers/{id}/drain | {} | 200 Worker |
| GET /service-credentials | principal_type?, active? | 200 Page<ServiceCredential> |
| POST /service-credentials | CredentialCreate | 201 CredentialCreated |
| POST /service-credentials/{id}/revoke | {} | 204 |
| GET /audit-logs | action?, actor_id?, resource_type?, from?, to? | 200 Page<AuditLog> |
| GET /overview | — | 200 Overview |

TaskDefinition: id:uuid, name:string, category:BUILTIN|CUSTOM, created_at:datetime, latest_version:string|null.
TaskVersion: id:uuid, task_definition_id:uuid, name:string, version:string, description:string, input_schema:object, output_schema:object, execution_mode:ASYNC|PROCESS, default_settings:object, contract_fingerprint:string, created_at:datetime, available_worker_count:integer, available:boolean. Availability is derived from compatible live ONLINE worker sessions; not a correctness guarantee. Preserve offline metadata.
Worker: id:uuid, name:string, status:STARTING|ONLINE|DRAINING|OFFLINE, session_id:uuid|null, concurrency_limit:integer, active_tasks:integer, last_heartbeat_at:datetime|null, heartbeat_expires_at:datetime|null, created_at:datetime. active_tasks is advisory, may be derived from current leases.
Capability: task_version_id:uuid, task_name:string, task_version:string, routing_group:string, registered_at:datetime.
Drain marks current worker session DRAINING; heartbeat responds with desired status. Orchestrator rejects new claims from draining session; already-owned leases may renew to finish unless another condition revokes them.
CredentialCreate: name:string, principal_type:SERVICE|WORKER, scopes:array<string>, allowed_namespaces?:array<string>, expires_at?:datetime|null. Validate against known scopes and operator policy; worker principal cannot receive platform-only scopes.
ServiceCredential: id:uuid, name:string, principal_type, scopes, allowed_namespaces, created_at:datetime, expires_at:datetime|null, revoked_at:datetime|null, last_used_at:datetime|null.
CredentialCreated: ServiceCredential fields plus token:string, returned only once. Never return digest. Revocation prevents future authorized registration/claim/renewal through service-auth checks; active tasks recover through lease rules.
AuditLog: id:string, actor_user_id:uuid|null, actor_credential_id:uuid|null, action:string, resource_type:string, resource_id:uuid|null, outcome:SUCCESS|DENIED|FAILURE, correlation_id:uuid|null, details:object, created_at:datetime.
Overview: counts object {workflows, active_executions, healthy_workers, recent_succeeded, recent_failed}, recent_execution_window_seconds:integer, as_of:datetime. Use bounded indexed queries; detailed throughput charts come from Prometheus/Grafana, not fabricated API statistics.

## 8. SDK task and worker registration protocol

The SDK decorator registers callable and schema metadata locally on module import. No source code upload. Pydantic-to-JSON-Schema conversion and function-signature inference exclude TaskContext parameters. Canonical metadata fingerprint is SHA-256 of deterministic serialization of namespace name, exact version, description, input/output schemas, execution_mode and default_settings. SDK and API use identical normalization; API recomputes it and rejects conflicts for same name/version. Version changes require a new contract; identical schema does not prove identical code.

### 8.1 Register

POST /internal/v1/workers/register (API, worker:register scope).

RegistrationRequest:
- worker_name:string; registration_id:uuid (new per process start, stable across retry; also proposed worker session ID).
- concurrency:integer >0.
- tasks:array<RegisteredTask>, nonempty, unique name/version.
- RegisteredTask: name:string, version:string, description:string, input_schema:object, output_schema:object, execution_mode:ASYNC|PROCESS, default_settings?:object default {}, contract_fingerprint?:string.

RegistrationResponse (201 new or 200 same registration):
- worker_id:uuid, session_id:uuid, heartbeat_interval_seconds:integer (5), lease_duration_seconds:integer (30), lease_renewal_interval_seconds:integer (10).
- capabilities:array<{task_version_id:uuid, task_name:string, task_version:string, routing_group:string, dispatch_topic:string, consumer_group:string}>.

Validate credential ownership and namespace scope, create/reuse immutable contracts, associate capabilities and create new session atomically with registry updates. Retry of identical current session is idempotent; conflicting registration ID returns 409. A new registration supersedes old session for same stable worker; old session cannot receive new claims or renew ownership. Existing attempts recover through lease expiration. A superseded registration ID cannot reactivate a session.

Provision Kafka topic and compatible group permissions through authorized infrastructure admin client before advertising usable capabilities. Provisioning is idempotent and may be reconciled if DB/broker operations fail independently. Do not mark session ONLINE until topics/permissions ready. Failed setup returns 503 and may be retried using same registration_id. Kafka connection credentials are provisioned separately for worker deployments. SDK receives route names, not broker admin secrets.

### 8.2 Heartbeat and disconnect

| Route | Body | Success |
|---|---|---|
| POST /internal/v1/worker-sessions/{id}/heartbeat | {active_attempts:integer >=0} | 200 HeartbeatResponse |
| POST /internal/v1/worker-sessions/{id}/disconnect | {reason?:string} | 204 |

HeartbeatResponse: session_id:uuid, desired_status:ONLINE|DRAINING|OFFLINE, heartbeat_expires_at:datetime, server_time:datetime. DB clock determines expiration; default unhealthy after 15s. Match credential/session ownership. Heartbeat does not renew task leases. Repeated disconnect is idempotent; stale session cannot modify new session. Drain indicated in heartbeat response; cancel/renewal remains authoritative.

## 9. Internal execution and scheduler interfaces

### 9.1 Atomic task claim

POST /internal/v1/attempts/{id}/claim (Orchestrator; worker:claim scope).

ClaimRequest: worker_session_id:uuid, dispatch_generation:string (decimal BIGINT).
ClaimResponse: attempt_id:uuid, task_execution_id:uuid, attempt_number:integer, fencing_token:string (decimal BIGINT), lease_expires_at:datetime, deadline_at:datetime, claim_proof:string.

Claim verifies credential/session match, active worker, compatible exact contract, dispatch generation, claim deadline, active workflow and attempt budget. Acquire under parent-first transaction and update attempt, task, lease, history/outbox together. Return 200 only after durable lease acquisition. Same claimant/session and generation receives equivalent current valid claim; conflicting/stale/cancelled/expired attempts return 409 with code CLAIM_CONFLICT, STALE_DISPATCH, EXECUTION_CANCELLED or LEASE_EXPIRED. Unknown ID 404. Infrastructure failure 503. No execution before valid claim.

Claim proof is a signed, scoped Orchestrator-issued token binding organization, task, attempt, session and fence; expiration no later than attempt deadline. It authenticates result ownership on the shared Kafka result topic in addition to live database fencing checks. Never log it or return it to public API clients. Use a deployment-managed signing key distinct from user JWT key; regenerate equivalent proof on idempotent claim. Neither claim proof nor broker acknowledgement replaces durable lease validation. Proof binds trusted worker behavior; it is not arbitrary-code sandboxing.

### 9.2 Lease renewal

POST /internal/v1/attempts/{id}/renew-lease (Orchestrator).
Request: worker_session_id:uuid, fencing_token:string.
Response 200: {attempt_id:uuid, fencing_token:string, lease_expires_at:datetime, deadline_at:datetime, status:"RUNNING"}.
Renew only current unexpired owner, capped at authoritative deadline. Cancelling, superseded, expired or wrong owner returns 409 with classified code; credential mismatch 403. If attempt already terminal, return 409 ATTEMPT_TERMINAL with safe terminal status and accepted_result flag (whether its result was accepted). Worker can use this to stop result buffering. Network timeout is not confirmation of renewal; retry within known lease window and stop executing where possible if ownership cannot be confirmed.

### 9.3 Task logs

POST /internal/v1/attempts/{id}/logs: {worker_session_id:uuid, fencing_token:string, logs:array<LogEntry>}.
LogEntry: sequence_number:string (nonnegative decimal BIGINT), level:DEBUG|INFO|WARNING|ERROR|CRITICAL, message:string, attributes?:object default {}, emitted_at:datetime.
200 {accepted:integer, duplicates:integer, dropped:integer}. Authenticate attempt owner and verify historical attempt/session association (allow bounded late logs from that attempt; never modify task state). Enforce rate, batch and retention limits. Duplicates by attempt/sequence are ignored; logs are best effort, task completion must not wait for them.

### 9.4 Scheduler owner-mediated routes

Scheduler receives trusted service credential and delegated actor context: organization_id:uuid and actor_user_id:uuid in an internal wrapper, plus the public ScheduleCreate/SchedulePatch body (DELETE has metadata only). Accept only Control Plane API principal for these routes; enforce actor authorization through trusted delegation. Forward revision precondition unchanged.
- POST /internal/v1/schedules: 201 Schedule or 200 compatible replay.
- PATCH /internal/v1/schedules/{id}: 200 Schedule + ETag.
- DELETE /internal/v1/schedules/{id}: 204.
Return public-compatible problem details. Do not expose DB write access to API. Scheduler consumes its own durable schedule occurrence and produces workflow.start.

## 10. Kafka transport and routing

### 10.1 Topics and consumer groups

| Topic | Producer | Consumer group / purpose | Partition key |
|---|---|---|---|
| orchestra.workflow.commands.v1 | API, Scheduler outboxes | orchestra-orchestrator-commands-v1 | workflow_execution_id |
| orchestra.task.dispatch.{routing_group}.v1 | Orchestrator outbox | orchestra-workers-{routing_group}-v1 | task_execution_id |
| orchestra.task.events.v1 | Worker result publishers | orchestra-orchestrator-results-v1 | workflow_execution_id |
| orchestra.workflow.events.v1 | Orchestrator outbox | Each interested service owns independent stable group | workflow_execution_id |
| orchestra.task.control.v1 | Orchestrator outbox | worker-session-specific listener (broadcast with target filter) | worker_session_id |
| orchestra.dead-letter.v1 | Authorized failing consumers | diagnostic consumer | original key or event_id |

Routing group is a stable Kafka-safe identifier derived from organization ID/exact task_version ID (or explicitly validated compatible bundle; default one exact contract per group). Do not use ambiguous truncation of semantic versions. Enforce topic length and configured number of groups. All consumers in a dispatch group must support every routed contract. Workers with multiple capabilities join multiple relevant groups. No incompatible worker consumes another group's work. Worker-directed control uses an independent group for each active worker session; each filters its target session. Control is best-effort, not the cancellation authority; lease renewal and DB state carry authoritative control. Clean up expired control groups per retention. The demo may use modest partitions (e.g. 3 for command/result and 1–3 per route), configurable. Three-broker profile uses RF=3/min ISR=2 and acks=all; dev single broker RF=1/min ISR=1. Configure retention to support replay and outage windows. Limit topic proliferation for local hardware.

### 10.2 Common envelope

```json
{
  "event_id": "c9621b42-50eb-4e40-995b-502fdd7411b8",
  "event_type": "workflow.start",
  "schema_version": 1,
  "occurred_at": "2026-12-20T10:30:00Z",
  "producer": "api",
  "organization_id": "1fa59440-7397-4673-b002-891fc7930fd4",
  "correlation_id": "111cc4be-c1be-4057-8b7b-4b045577076c",
  "causation_id": null,
  "workflow_execution_id": "b86a3c53-a89e-4fdc-bf24-51d668174873",
  "traceparent": null,
  "payload": {
    "workflow_version_id": "a3bdc742-93ad-4621-aa18-47c82b202b80",
    "trigger_type": "MANUAL",
    "triggered_by": "c25abc47-87bd-4e87-8c1b-b3556b9d0272",
    "source_id": "b86a3c53-a89e-4fdc-bf24-51d668174873",
    "inputs": {"record_count": 10000}
  }
}
```

Required envelope: event_id:uuid, event_type:string, schema_version:integer (=1), occurred_at:datetime, producer:api|scheduler|orchestrator|worker, organization_id:uuid, correlation_id:uuid, causation_id:uuid|null, workflow_execution_id:uuid|null (required non-null for execution messages), traceparent:string|null, payload:object. Optional tracestate:string. Validate producer against allowed topic and event type; shared worker result requires claim proof. event_id is stable over retries and outbox republishes. Envelope timestamp is informational, never the authority for lease validity. Topic major version changes for incompatible contract changes. Additive response/event evolution requires tolerant readers or coordinated schema rollout before producer changes.

### 10.3 Commands

| Event | Payload fields (in addition to envelope) |
|---|---|
| workflow.start | workflow_version_id:uuid, trigger_type:MANUAL/API/SCHEDULE, triggered_by:uuid|null, source_id:uuid, inputs:object |
| workflow.cancel | requested_by:uuid, reason:string|null |
| task.dispatch | task_execution_id:uuid, attempt_id:uuid, dispatch_generation:string, task_version_id:uuid, task_type:string, task_version:string, routing_group:string, inputs:object, timeout_seconds:integer, priority:integer, claim_by:datetime, idempotency_key:string |
| task.cancel | task_execution_id:uuid, attempt_id:uuid, worker_session_id:uuid, fencing_token:string, reason:string |

Workflow start source_id equals execution request ID for manual/API or occurrence ID for schedules. Envelope execution ID is preallocated by source. Initialize idempotently; validate source, pinned version and organization. Cancel may be delivered before start; see section 5.2. Dispatch contains resolved input values or validated artifact references; never executable code. Stable logical task idempotency_key across retries may be the task execution UUID. Worker reserves local slot, claims atomically before execution, then acknowledges consumed dispatch offset after durable claim (or definitive stale/duplicate rejection). Retry transient claim failures without acknowledging. If claim succeeds and worker crashes, lease recovery owns re-execution.

### 10.4 Worker results

Common result fields: task_execution_id:uuid, attempt_id:uuid, worker_session_id:uuid, fencing_token:string, claim_proof:string, finished_at:datetime.
- task.succeeded: common + output:json, artifacts:array<ArtifactUpload> (default []).
- task.failed: common + error:TaskError.
- task.cancelled: common + reason:string.

TaskError: code:string, classification:RETRYABLE|NON_RETRYABLE|VALIDATION|TIMEOUT|CANCELLED|INFRASTRUCTURE|WORKER_LOST, message:string, details?:object. Worker cannot authoritatively declare a different owner's LOST attempt; Orchestrator derives loss. Orchestrator validates retry policy/classification and output schema.
ArtifactUpload: artifact_id:uuid, object_key:string, content_type:string, size_bytes:string, checksum_sha256:string. Validate attempt-scoped key, organization, metadata and storage existence before accepting reference. ArtifactReference in output matches committed artifact identity.

Publish result with stable event ID and wait for broker acknowledgement, retaining bounded buffer across transient failures while ownership remains valid. Broker ack alone does not mean durable task success. Continue renewal until accepted result or ownership lost/deadline. Reject overdue or superseded results safely; consumers commit offsets after durable handling including classified stale no-op; no automatic retry loop for invalid result. Worker crash before durable acceptance may cause re-execution. Stale results cannot change task output or artifact authority.

### 10.5 Authoritative lifecycle notifications

Only Orchestrator emits after durable state update, using outbox. Common payload fields: workflow_status:WorkflowState, task_execution_id:uuid|null, attempt_id:uuid|null, task_status:TaskState|null, state_version:string, reason:string|null, occurred_transition_at:datetime.

| Event | Additional payload |
|---|---|
| workflow.started | workflow_version_id:uuid |
| workflow.succeeded | counts:object |
| workflow.failed | counts:object, error:TaskError|null |
| workflow.cancelled | counts:object |
| task.started | worker_session_id:uuid, attempt_number:integer |
| task.retry_scheduled | next_retry_at:datetime, attempt_count:integer |
| task.lease_expired | worker_session_id:uuid, fencing_token:string |
| task.skipped | skip_reason:string |
| task.status_changed | previous_status:TaskState|null |
| workflow.status_changed | previous_status:WorkflowState|null |

The generic status_changed events cover intermediate/terminal transitions not separately named. When both generic and specialized events are emitted, consumers must not double-apply state effects; notifications are for projection/visibility, not triggers for repeating orchestration. Worker task.succeeded/failed/cancelled are result reports on task.events, not authoritative lifecycle events.

### 10.6 Dead letters

DLQ envelope: new unique event_id, type messaging.dead_letter, same organization/correlation when verifiable, causation_id original event ID when parseable. Payload: source_topic:string, source_partition:integer, source_offset:string, original_event_id:uuid|null, original_key:string|null, consumer_name:string, error_code:string, error_message:string (sanitized), rejected_at:datetime, original_envelope:object|null (redacted or secured bounded quarantine reference if sensitive/unparseable). Malformed events without verified organization use a distinct restricted infrastructure quarantine path; never fabricate tenant ownership. DLQ acknowledgement only after durable quarantine/publication; malformed records must not block a partition permanently. Business failure is not DLQ. Do not blindly replay old dispatch/result messages; replay valid records through the same idempotency/state/fence guards, with original event ID when re-delivering the same event.

### 10.7 Delivery and ordering

At-least-once delivery. Consumer uses stable logical handler inbox record, applies state and outbox in one DB transaction, then commits contiguous Kafka offsets. Kafka ordering is per partition, not across topics; validate every transition regardless. Producer idempotence + acknowledgements alone are not exactly-once logical execution. Outbox claim expiry and retries can republish old events. Worker polling remains independent of function execution; bounded concurrency, pause/resume and contiguous offset commits handle out-of-order local completion and rebalance. Use bounded buffers and explicit backoff; never silently discard accepted tasks on broker outages.

## 11. SSE and frontend reconciliation

GET /api/v1/executions/{id}/stream; Bearer-authenticated fetch-based SSE (native EventSource does not support arbitrary Authorization header). Response Content-Type: text/event-stream, Cache-Control: no-cache; disable proxy buffering for this route. Periodic heartbeat comments (proposed 15s). Close stream at token expiry or authorization loss; client refreshes then reconnects with backoff.

On connect, authorize organization/resource and deliver snapshot notification:
```text
event: execution.snapshot
data: {"execution_id":"b86a3c53-a89e-4fdc-bf24-51d668174873","status":"RUNNING","state_version":"3"}
```

Subsequent notifications:
```text
event: task.status_changed
data: {"execution_id":"b86a3c53-a89e-4fdc-bf24-51d668174873","task_id":"a3bdc742-93ad-4621-aa18-47c82b202b80","status":"RUNNING","state_version":"2"}
```

Event types: execution.snapshot, workflow.status_changed, task.status_changed, task.retry_scheduled, execution.refresh_required. Payload includes execution_id, relevant task_id?, status?, state_version? and next_retry_at? where applicable. Treat notifications as invalidations/hints; client fetches GET execution and tasks on initial connection, reconnect, version gaps and bounded periodic reconciliation. API reads authorized durable execution state/event history and can use Valkey ephemeral fanout as optimization only. Never assume BIGINT identity allocation reflects commit order; do not implement guaranteed replay using max(id) alone. R1 does not guarantee delivery/replay of all SSE notifications; Last-Event-ID, if provided, is advisory and may cause a fresh snapshot instead. Polling reconciliation and full snapshots ensure UI recovers from missed notifications/replica restarts. Throttle refetch bursts and cap concurrent SSE connections.

## 12. Health, observability and limits

Each service exposes GET /health/live (200 if process responsive) and GET /health/ready (200 if required dependencies usable, 503 otherwise). Body {status:"ok"|"degraded"|"unavailable", dependencies?:object}; no secrets or infrastructure credentials. Liveness never depends on Kafka/DB availability; readiness reflects responsibilities. Metrics endpoint on internal network, Prometheus scrape, OpenTelemetry trace propagation over HTTP and Kafka headers. Logs correlate request ID, correlation ID, workflow and attempt IDs. Avoid high-cardinality metric labels or raw secrets.

Initial configurable defaults (not benchmarked): REST page size 25 max 100; regular JSON body max 1 MiB; workflow import max 2 MiB; inline task payload/output target 64 KiB before artifact use; Kafka message max chosen to fit bounded envelope; task log batch max 100 entries with per-entry UTF-8 max 8 KiB; heartbeat 5s, unhealthy 15s, lease 30s, renew 10s, reconciliation 5s. Enforce graph/node, task schema depth, concurrency and topic-count limits through configuration based on testing. Reject oversized HTTP requests 413, classify oversized task output with artifact fallback or nonretryable error. Admission throttling should not lose accepted data. Valkey caches/rate limits can degrade; authentication and correctness-critical admission rules fail safely where necessary.

## 13. Contract acceptance tests

- JWT access, rotation, token reuse, CSRF and permission failures.
- Public/internal ingress separation and scoped service credential revocation.
- Workflow draft optimistic locking; publish validation and immutable versions.
- YAML/JSON round trip; conditional and output-reference validation.
- Same execution idempotency key replay and conflicting reuse.
- Durable accepted submission during Kafka outage; pending read before initialization.
- Schedule owner delegation; occurrence deduplication; cancel-before-start handling.
- Custom decorator metadata auto-registration; fingerprint conflict; incompatible route never consumes.
- Repeated worker registration; superseded session and draining behavior.
- Concurrent claim, duplicate claim, generation mismatch, expired lease, stale fence and forged claim proof.
- Worker crash after durable claim; replay result; timeout versus success race.
- Kafka schema validation, DLQ behavior, inbox/outbox crash recovery and partition offset safety.
- SSE auth, reconnection, snapshot reconciliation and missed event recovery.
- Authorized artifact downloads, bounded logs and organization isolation.
- OpenAPI generated from code matches approved route/body/status definitions.

## 14. Approval and implementation notes

All ten API and event contract decisions are approved. Additional implementation defaults specified here include administrator-provisioned users, minimal overview/audit routes, registration IDs for safe retries, per-contract deterministic routing, signed attempt claim proofs, explicit BIGINT string encoding and bounded SSE snapshot reconciliation. These refine the approved interfaces rather than introducing extra services. Security and runtime behavior must be verified with integration and resilience tests; no live endpoints, Kafka topics, generated OpenAPI document or performance benchmarks exist yet. If a contract change alters database requirements, update DATABASE.md and Flyway migrations explicitly rather than silently deviating.
