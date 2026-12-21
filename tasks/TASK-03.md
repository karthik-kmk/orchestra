# TASK-03 — Workflow Management and SDK

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-02 (verified and pushed)  
**Next:** TASK-04 — Orchestration Engine

## 1. Objective

Implement the developer-facing Orchestra SDK and the Control Plane's versioned task registry and workflow management. A trusted developer must be able to define a typed Python task using a decorator, register its contract through a worker, discover it in the API, and publish an immutable, validated DAG referencing that task.

No actual distributed task execution yet. The task-registration demonstrator advertises contracts and maintains registration health; it is not a task executor.

## 2. References and existing state

Read AGENTS.md and all approved docs, especially LLD.md (SDK, DAG validation and versioning), DATABASE.md (workflow and registry), API_CONTRACTS.md sections 4, 7, 8 and routing, and IMPLEMENTATION_PLAN.md TASK-03.

Preserve existing TASK-01/02 implementation: PostgreSQL 17 database postgres, host port 5433, scoped runtime roles, existing V001–V010 migrations, identity and private API listener, Kafka KRaft, Valkey, SeaweedFS and frontend shell. Use the existing authenticated internal listener for worker registration; do not create another unnecessary service. Do not reset data, alter already-applied migration checksums or introduce ORM schema creation.

## 3. Implementation scope

### SDK and shared contracts

- Implement packages/sdk/src/orchestra_sdk, installable through the existing uv workspace. Add decorator, local registry, schema inference, task context declarations and registration client. Shared cross-service wire DTOs belong in packages/contracts, not the API's internal modules.
- The public SDK interface must support @task(name=..., version=..., description=..., input_schema=..., output_schema=...) and simple typed signatures with automatic schema inference. Support sync and async callables, explicit Pydantic models and versioned JSON-compatible input/output contracts. Default execution_mode: ASYNC for coroutine functions, PROCESS for synchronous functions.
- Inspect function parameters and return annotations, generate deterministic JSON Schema from Pydantic, support defaults and required fields, and exclude TaskContext injection from input schema. Reject unsupported or ambiguous signatures, untyped contracts, conflicting local registrations and malformed names/versions at registration. No arbitrary browser-uploaded code.
- Implement local task lookup by exact name/version and canonical SHA-256 metadata fingerprint according to API_CONTRACTS.md. Deterministic normalization is shared between SDK and API; server recomputes independent of a supplied fingerprint. A schema fingerprint is not executable-code attestation.
- TaskContext declares execution identifiers, stable logical idempotency key, logger, cancellation and artifact interface for later runtime; avoid fake operational methods. Task execution, processing and context lifecycle belong to TASK-05.
- The registration client loads explicitly configured developer task modules, discovers decorators, submits metadata and capabilities using a scoped worker service credential, retains registration_id across retry, and supports heartbeats/disconnect. Bound HTTP timeouts and retry delays; do not log credentials.
- Provide a standalone registration-only example under examples/custom_tasks. Include a useful small local data-processing task suite with typed functions (e.g. generate integer data, sum, count, combine results). The example must not require external services or paid credentials. Its functions may be unit tested directly, but it must not consume task dispatch or execute workflows until TASK-05.

### Task registry and worker registration

Implement API models, repositories, domain services and routes in the existing N-tier structure using registry tables created in TASK-02.

Public prefix /api/v1:

| Method | Route |
|---|---|
| GET | /task-definitions |
| GET | /task-definitions/{id} |
| GET | /task-definitions/{id}/versions |
| GET | /task-versions/{id} |
| GET | /workers |
| GET | /workers/{id} |
| GET | /workers/{id}/capabilities |
| POST | /workers/{id}/drain |

Internal prefix /internal/v1 on existing private listener only:

| Method | Route |
|---|---|
| POST | /workers/register |
| POST | /worker-sessions/{id}/heartbeat |
| POST | /worker-sessions/{id}/disconnect |

Use exact request/response/status definitions from API_CONTRACTS.md.

- Validate service credential principal, organization, allowed task namespaces and scopes. Built-in namespace reserved to explicitly authorized platform workers. Never accept code or executable source from REST.
- Persist task definitions and immutable task versions; registration of the same name/version/fingerprint is idempotent, conflicting metadata returns 409. New version creates another immutable contract. Preserve offline task versions.
- Register stable worker identity with process-scoped registration/session ID, concurrency and capabilities. Retry of same registration returns existing valid session; a superseded session cannot reactivate. New registration atomically supersedes old session. Reject unauthorized heartbeat/disconnect. Use DB clock for heartbeat expiration, default 5s interval/15s threshold.
- Implement worker status, read APIs, availability and drain intent. Availability means compatible live ONLINE registration and not proof of execution capability in this milestone; show registration-only status in demonstrator documentation. Do not invent active attempts. Actual lease/drain execution behavior comes in TASK-05/06.
- Persist routing group per exact registered contract as specified in API_CONTRACTS.md (safe deterministic identifier derived from organization/task_version_id). Return version-specific dispatch topic and consumer group. One group must not receive incompatible task types.
- Provision Kafka topic/group permissions using restricted infrastructure administration. Ensure required broker resources and authorized worker principal access exist before ONLINE registration; never provide worker broker-admin credentials. If the TASK-01 local broker lacks required authentication/ACL wiring, add the minimal compatible configuration for this milestone and document the separate Kafka principal from HTTP service credentials. Do not silently use unrestricted shared workers as the production design.
- Broker setup and DB writes are separate failure domains: no network calls inside DB transactions; use safe idempotent provisioning/reconciliation, avoid falsely reporting usable capability when provisioning fails, return retryable 503, retry the same registration_id. Do not create unlimited topics; enforce configured limits and topic naming. No Kafka task publishing/consuming in this milestone.
- Registry lists use cursor pagination and approved filters. All reads/mutations are organization scoped; reuse existing RBAC and error response conventions. Audit significant registration conflicts/administrative actions without leaking secrets.

### Workflow definition and graph validation

Use workflow.workflows, workflow.workflow_drafts and workflow.workflow_versions from the existing schema.

- Store canonical executable graph in JSONB; preserve editor layout as separate visual metadata.
- Build validated shared or API-side canonical workflow schemas according to API_CONTRACTS.md: parameter schema, task IDs, exact task name/version, dependency references, static inputs, output references, conditions, timeout, priority and retry policy. Published versions fill effective defaults and pin exact task contracts.
- Implement Kahn's algorithm for topological sort/cycle detection, O(V+E). Validate unique IDs, known dependencies, self edges, duplicates, explicit registered versions, conditional edge pairs, nonempty graph at publication and graph size limits.
- Allow structurally valid incomplete drafts; publishing requires semantic validity. Validate literal input against JSON Schema, distinguish literal wrapper from structural references, reject references to self/non-upstream/unknown outputs. Traverse actual dependency graph, not array ordering. Detect definite schema incompatibility; handle ambiguous dynamic data through explicit deferred runtime validation and warnings. Parameter and output reference resolution at runtime is TASK-04.
- Validate restricted condition AST (typed literals, approved references, comparisons and boolean operators) and syntax/type constraints. No eval, exec, arbitrary Python or unsafe YAML. Actual branch state transition is TASK-04.
- Offline workers are a warning, not invalid task metadata. Input/output schema and version metadata remain discoverable.
- Validate import size/depth/node limits; safe parse YAML/JSON; reject unsafe tags, duplicate keys/ambiguous graph IDs and malformed definitions. Avoid YAML alias expansion or excessively deep/broad inputs. Preserve canonical round-trip; export downloadable JSON/YAML with sanitized filenames.
- Return field-level error paths and useful sanitized messages for invalid submissions and publication. Improve the shared validation error handler if needed: include safe path/code/message, never raw passwords/tokens or input values. This addresses the generic 422 observed in TASK-02.

### Workflow management API

Implement exact routes and payloads from API_CONTRACTS.md:

| Method | Route |
|---|---|
| POST | /workflows |
| GET | /workflows |
| GET | /workflows/{id} |
| PATCH | /workflows/{id} |
| GET | /workflows/{id}/draft |
| PUT | /workflows/{id}/draft |
| POST | /workflows/{id}/validation |
| POST | /workflows/{id}/versions |
| GET | /workflows/{id}/versions |
| GET | /workflows/{id}/versions/{version} |
| POST | /workflows/{id}/clone |
| POST | /workflows/{id}/archive |
| POST | /workflows/import |
| GET | /workflows/{id}/export |

- Admin and Developer can create/edit/clone/import/archive/publish; Operator has authorized read/export only. Enforce tenant ownership server-side.
- Creation atomically creates logical workflow and draft. Use draft revision ETag/If-Match; missing precondition 428, stale 412. Lock workflow and draft in a consistent order, validate/publish atomically, allocate monotonic version, persist immutable canonical definition/hash and increment draft revision so ambiguous retried publication cannot create duplicate versions.
- Concurrent publication or editing must not lose updates or mutate existing versions. Enforce DB grants/constraints and service guards; do not grant UPDATE/DELETE on published definitions or task versions.
- Clone from specified published version or current draft, archive prevents subsequent edits/publication/new submissions per design; actual execution/scheduler enforcement remains later tasks. Retain published and historical records.
- Validation endpoint returns 200 with valid/errors/warnings; publishing invalid graph returns 422. Audit publication and archive, return consistent API problem details.

## 4. Out of scope

- Execution submission, workflow/task state machine, transactional Kafka outbox, dispatch and dependency-state transitions (TASK-04).
- Real task execution, claims, leases, artifact handling, retry results, executable built-in task runtime (TASK-05+).
- Scheduling, full UI/authentication forms, visual DAG editor and schema-driven forms (TASK-07/08). Only task schema metadata required by future UI is exposed here; preserve current frontend shell.
- Do not claim registration-only worker is an executing worker, or simulate production execution with fabricated results.

## 5. Automated verification

Run all existing backend/frontend checks, Flyway validation and infrastructure smoke test. Use Docker strict mypy as previously established if Windows restriction remains.

Add unit/integration tests for:
- SDK decorator and schema generation with typed functions, Pydantic models, defaults, optional/nested values and TaskContext exclusion; unsupported signatures fail; deterministic fingerprint.
- Real authenticated registration through internal listener, repeat same registration, changed contract rejection, additional version, worker namespace and credential authorization, concurrent registration, prior-session rejection, heartbeats, expiry, disconnect and drain.
- Real broker topic provisioning, compatible group restrictions and retry after broker failure; no ONLINE advertisement before provisioning completes. Verify unauthorized access to unrelated topic/group is denied with actual configured broker permissions.
- Registry offline metadata, capability isolation, pagination and all public/internal authorization boundaries.
- Graph validation: sequence, fan-out/fan-in, disconnected roots, cycle, self-edge, missing dependency, duplicated IDs, unknown task versions, unsafe expressions, invalid literals, references to non-upstream tasks and schema mismatch.
- YAML/JSON import/export equivalence, unsafe tags and bounds, literal reference escape.
- Optimistic draft conflict, concurrent publish, stable immutable version/hash, clone/archive, audit and organization-scoped permissions.
- Validation error details exclude sensitive values.
- Isolated real PostgreSQL integration tests; leave development data untouched. Use a new versioned migration only if genuinely required by a documented approved correction, not to rewrite V001–V010.

## 6. Manual verification (Windows PowerShell + Swagger)

Codex must provide exact commands for its example SDK project and registration client, using the existing private listener/network. Do not expose internal listener publicly just for the demo.

### A. Register custom task

1. Login using existing admin in http://localhost:8000/docs; authorize token.
2. Create an authorized WORKER service credential with the exact implemented registration/heartbeat/disconnect scopes and example namespace (e.g. demo). Return plaintext token once; supply it via untracked local env/secret, never paste into committed example code.
3. Run the example registration-only worker using the documented Docker/uv command. It loads the annotated/decorated functions automatically; no separate manual task registration in UI.
4. GET /api/v1/task-definitions and task-version detail. Expected: exact names/versions, JSON input/output schema, fingerprints and compatible worker registration.
5. Start same instance retry or use documented re-registration test. Same immutable contracts are reused, no duplicate rows; changed schema under identical version rejected (409).
6. Stop demonstrator; after heartbeat TTL the worker is offline, but task contracts remain discoverable.

### B. Create, validate and publish DAG

Use actual example task names and exact schemas reported by Codex. The intended sample is:
generate_numbers -> sum_numbers / count_numbers -> combine_statistics.

1. Create workflow POST /api/v1/workflows with a draft definition referencing the registered versions; use real JSON from example.
2. Include a literal generator count and upstream output references on parallel nodes, and a join referencing sum/count outputs.
3. Validate definition. Expected valid:true. Create a cycle in a copied draft/validation request; expected valid:false and a clear field-level reason.
4. GET draft, copy ETag, publish POST /workflows/{id}/versions with matching If-Match. Expected version 1 (201). Retry with same stale ETag -> 412.
5. Modify draft with new ETag, publish again. Expected version 2 while GET version 1 shows unchanged canonical definition. Clone and import/export YAML/JSON.
6. Login as Operator; task/workflow read allowed, publishing refused 403.
7. Do not trigger an execution in this task; actual workflow run is a subsequent milestone.

### C. Confirm persistence and regression

In DBeaver using local administrator connection (database postgres):

```sql
SELECT name, category FROM registry.task_definitions;
SELECT task_definition_id, version FROM registry.task_versions;
SELECT name, archived_at FROM workflow.workflows;
SELECT workflow_id, version, published_at
FROM workflow.workflow_versions ORDER BY workflow_id, version;
```

Expected: real registered contracts and published workflow versions from prior checks. Existing identity and migration functionality remains intact.

```powershell
docker compose ps
docker compose run --rm flyway validate
python tests/smoke.py
```

Use actual repository commands for isolated integration tests. Preserve the working frontend shell.

## 7. Acceptance criteria

- [ ] Installable decorator-based SDK generates portable typed input/output schemas and deterministic fingerprints.
- [ ] Trusted developer registration creates versioned discoverable task contracts without API/frontend code changes.
- [ ] Authenticated worker session/capability registration, heartbeat, offline state, namespace authorization and routing provisioning work safely.
- [ ] Workflow CRUD, drafts, validation, clone/archive and YAML/JSON import/export implemented.
- [ ] DAG validation and restricted reference/condition validation work, without executing user code.
- [ ] Publish immutability, optimistic concurrency and concurrent version allocation verified.
- [ ] Admin/Developer/Operator and organization filters enforced.
- [ ] Existing V001–V010 migration integrity, auth, health and frontend checks preserved.
- [ ] Reproducible example and actual backend tests pass; manual checks remain for user verification.
- [ ] No execution engine or premature frontend functionality introduced.

## 8. Completion report

Return concise implementation summary, actual tests/results, migration changes (if any), exact example registration and workflow request commands, manual verification with expected behavior, limitations and unmet criteria. Do not commit/push or start TASK-04 before user verification.
