# Orchestra

Self-hosted workflow orchestration with identity, SDK registration, immutable workflow publication and durable DAG dispatch. Standard and custom Python workers execute published versions. The Orchestrator reconciles stalled work and retries automatically. Scheduler replicas coordinate one-time and cron runs through PostgreSQL. The browser workspace supports authoring, monitoring and administration.

## Live monitoring and replicated demo

Execution details use authenticated server-sent notifications with periodic snapshot reconciliation. The [demo guide](docs/OBSERVABILITY.md) covers the isolated three-broker stack, operational dashboards, traces, workflow examples, automated failover checks and cleanup. Use the development commands below for the single-broker setup.

## Browser workspace

Start the stack and bootstrap the administrator using the PowerShell sections below. Open http://localhost:5173 and sign in with that account. Keep the configured origin and browser URL consistent for cookie rotation. Access tokens stay in memory. Tabs coordinate refresh with Web Locks where available and notify each other of logout through BroadcastChannel. Only theme and navigation preferences use local storage.

All three roles can inspect resources, export workflows and run, cancel or rerun executions. Developers and administrators author workflows and manage schedules. Operators and administrators can drain a worker. Administrators manage users, issue and revoke service credentials and inspect audit records. Copy an issued secret once into the deployment's secret store before dismissing it. Draining allows owned tasks to finish.

### Build a statistics workflow

1. After provisioning workers, run `docker compose --profile statistics up -d --build statistics-sum statistics-count`. The SDK decorators in `examples/custom_tasks/numbers_demo.py` register versioned metadata at worker startup. Check the Task Library for four online demo contracts, their schemas and supported versions.
2. Create a workflow and add an integer parameter named `count`. Add `demo.generate_numbers` from the palette. Set its count mapping to Reference and select `${workflow.inputs.count}`.
3. Add `demo.sum_numbers` and `demo.count_numbers`. In each inspector add generate_numbers as an upstream dependency and map numbers to its entire output. Add `demo.combine_statistics`, connect both branches and map total to the sum output and count to the count output. Optionally add a gte condition comparing the count output with the literal 1.
4. Review retry limits and timeouts. Auto layout, save, validate and publish. Use the version selector to choose version 1 and run with count 10. The final task should show total 55, count 10 and mean 5.5. Manage exports JSON or YAML. Import creates a draft. If a revision changes, compare the server copy before reapplying local edits.
5. Select nodes on the execution graph or use the task selector. Inspect inputs, attempts, partial logs and events. Download accepted artifacts from Output (64 MiB browser limit). Cancellation cannot undo external effects. Reruns use the pinned version.
6. In Schedules choose a published version, inputs, an offset-qualified ONCE time or five-field CRON and IANA zone. Review overlap and misfire policies, then follow accepted occurrences to executions. The server calculates the next run. Disable or archive to stop new scheduling.

### Frontend implementation and checks

Feature pages under `frontend/src/features` share typed transport, React Query, React Flow and schema controls. Layout is separate from execution definitions. JSON Schema controls cover primitives, nested objects, arrays, enums, nullable values, defaults and local definitions. Use Edit JSON for complex unions and undeclared fields. Validation hints complement server validation. Collection lookups stop after ten pages of 100, with up to four concurrent version lookups. Execution detail resolves immutable version IDs through public workflow summaries.

Choose Dark, Light or System in the header or open Account settings from your initials to review your role, change theme or sign out. The CSS tokens use graphite and off-white surfaces, indigo actions, cyan activity and named status badges. Active execution snapshots poll every 2.5 seconds, execution lists every 6 seconds, worker detail every 10 seconds, schedules and overview every 15 seconds, occurrences every 5 seconds and readiness every 30 seconds. Background polling pauses in hidden tabs. Terminal runs refresh details then stop interval polling. Live execution hints use authenticated SSE. Polling continues during reconnects. Manual release verification remains deferred to TASK-10.

```powershell
Push-Location frontend
npm.cmd ci
npm.cmd run lint
npm.cmd run typecheck
npm.cmd test -- --run
npm.cmd run build
npm.cmd audit
# If local Chrome is unavailable
npx.cmd playwright install chromium
Pop-Location
uv run --locked --all-packages python scripts/frontend_contracts.py
uv run --locked --all-packages python tests/run_integration.py --ui
```

The generator reads the local FastAPI OpenAPI document. Builds use checked-in types. The UI test uses an isolated Compose project with temporary accounts and loopback ports 15177 and 18007. Playwright writes PNGs under ignored `frontend/test-results` at widths 1440, 1024 and 390. Keep screenshots local and inspect for sensitive data before sharing. React Flow, TanStack Query, Ajv, ajv-formats, openapi-typescript and Prettier use MIT licenses. Playwright uses Apache-2.0 and @axe-core/playwright uses MPL-2.0.

## Run locally in PowerShell

Use Docker Desktop with Linux containers and Compose v2.24.4+, Python 3.12, uv (tested with 0.12.23) and Node 24.15 with npm. Start in the repository root. Allow network access for the initial image and package downloads.

```powershell
python scripts/setup.py --extend
docker compose config --quiet
docker compose up -d --wait postgres
docker compose exec -T postgres sh /docker-entrypoint-initdb.d/init.sh
docker compose run --rm flyway migrate
docker compose run --rm flyway validate
docker compose run --rm flyway info
docker compose run --rm --build provision-workers
docker compose up -d --build --scale worker=2 --wait --wait-timeout 200
docker compose ps
python tests/smoke.py
```

The setup command creates .env or appends missing keys, including JWT_KEY and READONLY_PASSWORD. It preserves existing lines. Keep this file private and backed up with persistent volumes. The local PostgreSQL database, administrator and development password are all `postgres` on loopback only. Never use these defaults in deployment. The idempotent role script creates missing roles without rotating existing credentials. Editing .env alone cannot change stored passwords. Do not share environment dumps or expanded Compose configuration.

Expect eleven healthy containers. Bootstrap the administrator as described below, sign in and open [Overview](http://localhost:5173) for API dependency status. Refresh to recheck. Try the Light, Dark and System buttons, then visit [/missing](http://localhost:5173/missing) and return home. [Swagger](http://localhost:8000/docs) lists public identity and health routes. Vite proxies the public /api/v1 routes and both health paths to the API. No internal service is published.

| Loopback port | Override in PowerShell before startup | Target |
|---|---|---|
| 5173 | $env:UI_PORT='5174' | Vite 5173 |
| 8000 | $env:API_PORT='8001' | API 8000 |
| 5433 | $env:PG_PORT='5434' | PostgreSQL 5432 |

Use the same shell for smoke tests and adjust manual URLs if overridden. Leave unrelated containers running. For DBeaver use 127.0.0.1, postgres, orchestra_api and API_PASSWORD from .env. SELECT 1 should return 1. Only the migrator has database CREATE among the application roles. Workers receive no DB settings and are outside the database network.

## Database and identity

Flyway owns the seven application schemas and 31 base tables. Check public.flyway_schema_history in DBeaver for versions 001 through 013. Re-running migrate should report no changes. The migrator owns application objects. Log in separately as orchestra_api to check the following query. Both permission columns should be false.

```sql
SELECT current_user, has_schema_privilege(current_user, 'execution', 'CREATE'),
       has_table_privilege(current_user, 'execution.workflow_executions', 'UPDATE');
SELECT id, email, role FROM identity.users;
```

Use orchestra_readonly with READONLY_PASSWORD for execution.run_diagnostics and registry.worker_diagnostics. The worker has no database login. Scheduler can read only organization_id, id and status from workflow_executions.

### Provision and sign in

```powershell
docker compose exec api /app/.venv/bin/python -m orchestra_api.bootstrap
```

Enter the initial administrator email and a unique password of 12?256 characters at the hidden password prompt. Running this again with the same email preserves the original password. A different existing account cannot be promoted by this command. For automation inject ADMIN_EMAIL and ADMIN_PASSWORD into the provisioning process only. There is no public registration.

Use the localhost spelling above for Swagger. POST /api/v1/auth/login accepts email and password. Use the returned access_token in Authorize to call /api/v1/auth/me. Administrators can create users with email, display_name, password, role (ADMIN, DEVELOPER or OPERATOR) and optional active. Check GET /api/v1/users?limit=1 and pass next_cursor as cursor with the same filters. PATCH /api/v1/users/{id} accepts display_name, role, is_active and password. Password changes and disabling revoke sessions. A Developer or Operator can access their own profile and receives 403 on administration routes.

PowerShell verification with an in-memory cookie jar, using a test account

```powershell
$base = 'http://localhost:8000/api/v1'
$origin = 'http://localhost:5173'
$login = Get-Credential -Message 'Enter Orchestra email and password'
$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession
$auth = Invoke-RestMethod "$base/auth/login" -Method Post -Headers @{Origin=$origin} -WebSession $session -ContentType 'application/json' -Body (@{email=$login.UserName;password=$login.GetNetworkCredential().Password} | ConvertTo-Json)
Invoke-RestMethod "$base/auth/me" -Headers @{Authorization="Bearer $($auth.access_token)"}
$csrf = $session.Cookies.GetCookies([uri]"$base/auth/refresh")['csrf'].Value
$auth = Invoke-RestMethod "$base/auth/refresh" -Method Post -WebSession $session -Headers @{Origin=$origin;'X-CSRF-Token'=$csrf}
$csrf = $session.Cookies.GetCookies([uri]"$base/auth/logout")['csrf'].Value
Invoke-RestMethod "$base/auth/logout" -Method Post -WebSession $session -Headers @{Origin=$origin;'X-CSRF-Token'=$csrf}
Remove-Variable auth,csrf,login,session
```

Expect a user, then rotated cookies and a 204 logout. Login requires a configured Origin. Refresh and logout additionally require the current readable csrf cookie value in X-CSRF-Token. The refresh cookie is HttpOnly under /api/v1/auth. Missing CSRF yields 403. Never retry consumed refresh tokens. Reuse revokes the whole family. Access JWTs last 900 seconds and sessions expire after seven days. The API verifies current account and session state on every protected request.

Set API_ORIGIN and UI_ORIGIN to exact HTTPS origins behind deployed TLS ingress. The API origin controls Secure cookies. Use same-site deployment, keep the internal API private and protect service traffic with TLS. Valkey throttles login to ten attempts per normalized email and sixty per source IP per minute. New logins fail closed with 503 if the limiter is unavailable. Health remains degraded and existing sessions can still authenticate.

### Service credentials

As Admin POST /api/v1/service-credentials with each of the following example request bodies. Use unique names. Save each returned token privately at creation. Later listing returns metadata only.

```json
{"name":"platform-check","principal_type":"SERVICE","scopes":["credentials:introspect"]}
```
```json
{"name":"demo-worker","principal_type":"WORKER","scopes":["worker:claim"],"allowed_namespaces":["demo"]}
```

Platform scopes are credentials:introspect, schedules:manage and executions:control. Worker scopes are worker:register, worker:heartbeat, worker:disconnect, worker:claim, worker:renew and worker:logs. Worker credentials require explicit lowercase dotted namespaces. builtin, builtins, system and orchestra roots are reserved. These are application permissions, separate from broker ACLs. Optional expires_at is an ISO UTC timestamp.

From the orchestrator container, start an interactive Python shell with `docker compose exec orchestrator python`. Enter the following, supplying tokens only at the hidden prompts.

```python
from getpass import getpass
import json, urllib.request as http
caller = getpass("SERVICE token: ")
target = getpass("WORKER token: ")
req = http.Request("http://api-internal:8000/internal/v1/credentials/introspect", json.dumps(dict(token=target, required_scope="worker:claim")).encode(), {"Authorization":"Bearer "+caller,"Content-Type":"application/json"})
print(json.load(http.urlopen(req, timeout=5)))
```

Expect active true with demo as the authorized namespace. Consumers must enforce returned namespaces. The public API returns 404 for this endpoint. Revoke with POST /api/v1/service-credentials/{id}/revoke and body {}. Repeat the final print to see only active false. Check GET /api/v1/audit-logs for administrative and security events. The internal listener uses the API image, its own private network path and API database role. It has no host port.

### Isolated verification

```powershell
python tests/run_integration.py
```

This command creates a unique Compose project with random test credentials, a temporary PostgreSQL and Kafka data directories and no published ports. It runs bootstrap, migrate, validate and migrate again, then exercises the public ASGI application and networked internal listener with real PostgreSQL and Valkey. It removes only its test containers and networks. The suite checks runtime privileges, constraints, rollback, rotation races, last-admin protection, rate limits, credentials and auditing. No demo accounts are inserted in the development database.

## Run the standard and custom workers

The startup sequence uses `scripts/setup.py --extend` to generate independent, untracked service, worker and signing credentials. Run `docker compose run --rm --build provision-workers` after migration on new and existing checkouts. The one-shot identity command installs digests for the Orchestrator introspection principal, the reserved builtin worker and the demo namespace worker. Repeating the command preserves existing credentials and refuses revoked ones. Keep .env private. Do not regenerate it over an existing deployment.

Two standard workers start with the default profile. To execute the statistics sample, start both custom services **before publishing and submitting**. Stop any registration-only client first.

```powershell
uv sync --locked --all-packages
docker compose --profile statistics up -d --build statistics-sum statistics-count
docker compose --profile statistics ps
docker compose --profile statistics logs --tail 15 statistics-sum statistics-count
```

Check `GET /api/v1/workers?status=ONLINE` with an authenticated account. Wait for statistics-sum and statistics-count. Both load [numbers_demo.py](examples/custom_tasks/numbers_demo.py) and support generation and joining. Each advertises one of the parallel branches, with concurrency one. The demo count task simulates two seconds of asynchronous latency to make overlap visible. Kafka makes no general promise of even distribution.

The reusable entry point is `uv run --locked --package orchestra-worker orchestra-worker` in a deployment with network access to the internal listeners and broker. The Compose examples configure these addresses. Set WORKER_MODULES to a comma-separated list of installed modules on PYTHONPATH. WORKER_TASKS optionally selects functions by registered name. Supply a distinct WORKER_NAME per replica and a privately injected WORKER_TOKEN with all six worker scopes for the exact namespaces. Kafka accounts are limited to registered routes, result publication and session control. Workers have no database, signing, storage or broker administration secrets.

Built-ins cover generation, transformation, validation, aggregation, CSV, JSON, delay, report generation and reading, CPU and I/O work and failure simulation. Conditions use the Orchestrator expression evaluator. Async functions must cooperate with cancellation. Sync tasks run in fresh Python processes with termination on cancellation or timeout and a 512 MiB address-space cap on Linux. Process isolation is not a security sandbox. Use trusted code, avoid sensitive log values, and use the stable TaskContext idempotency key for external side effects. The SDK artifact upload helper returns an ArtifactReference JSON string. Declare that schema explicitly and pass the returned reference to dependent tasks for authorized reads.

### Optional registration-only inspection

Follow the startup commands above after upgrading an existing checkout. The setup command preserves existing credentials and adds the missing Kafka secrets. Wait for Kafka and the internal API to be healthy.

Sign in as an administrator at [Swagger](http://localhost:8000/docs). Use POST /api/v1/service-credentials once with this body.

```json
{
  "name": "statistics-demo-registration",
  "principal_type": "WORKER",
  "scopes": ["worker:register", "worker:heartbeat", "worker:disconnect"],
  "allowed_namespaces": ["demo"]
}
```

Copy the one-time token privately. In a separate PowerShell window run the following command from the repository root. Enter the token at the hidden prompt. The registration service has no published port or database credentials.

```powershell
docker compose run --rm --build registration
```

The [registration client](examples/custom_tasks/register.py) loads only [numbers_demo](examples/custom_tasks/numbers_demo.py). It advertises four contracts at version 1.0.0. It reports zero active attempts every five seconds. It does not consume Kafka messages or execute tasks. Keep it running while inspecting GET /api/v1/task-definitions?availability=true and GET /api/v1/workers. Use the definition ID for GET /api/v1/task-definitions/{id}/versions and the worker ID for GET /api/v1/workers/{id}/capabilities.

Ctrl+C requests a disconnect. If the process is killed, the registration becomes offline after 15 seconds. Contracts remain discoverable and can still be published with an offline warning. Use the same worker token when restarting the same named worker. For a different identity, supply a distinct name with `docker compose run --rm -e WORKER_NAME=another-demo registration`. Every process gets a new session ID. Network retries keep the original registration ID.

The SDK can also be imported in a Python 3.12 uv environment after `uv sync --locked --all-packages`. Use `@task(name="demo.example", version="1.0.0")` on typed functions. For explicit Pydantic input models use a single data parameter and optional TaskContext. Exact namespace matching is enforced. Use a new semantic version for changed metadata. The SHA-256 fingerprint covers sorted, compact UTF-8 JSON metadata and excludes the fingerprint field. It does not verify callable code.

## Publish the sample DAG

Use an Admin or Developer account. In Swagger paste [workflow.json](examples/custom_tasks/workflow.json) into POST /api/v1/workflows, or run the commands below once per unique workflow name. The sample generates integers from 1 through 10, sends the array to parallel sum and count nodes, and joins their outputs in combine_statistics. Only definition validation and publication occur here.

```powershell
$base = 'http://localhost:8000/api/v1'
$login = Get-Credential -Message 'Enter Orchestra email and password'
$auth = Invoke-RestMethod "$base/auth/login" -Method Post -Headers @{Origin='http://localhost:5173'} -ContentType 'application/json' -Body (@{email=$login.UserName;password=$login.GetNetworkCredential().Password} | ConvertTo-Json)
$headers = @{Authorization="Bearer $($auth.access_token)"}
$sample = Get-Content -Raw examples/custom_tasks/workflow.json
$workflow = Invoke-RestMethod "$base/workflows" -Method Post -Headers $headers -ContentType 'application/json' -Body $sample
$url = "$base/workflows/$($workflow.id)"
Invoke-RestMethod "$url/validation" -Method Post -Headers $headers -ContentType 'application/json' -Body '{}'
$draft = Invoke-WebRequest "$url/draft" -UseBasicParsing -Headers $headers
$match = $headers + @{'If-Match'=[string]$draft.Headers['ETag']}
$v1 = Invoke-RestMethod "$url/versions" -Method Post -Headers $match -ContentType 'application/json' -Body '{}'
$v1 | Select-Object version, definition_hash
```

Expect valid true, version 1 and a 64-character hash. Repeating the publish with the old header returns 412. Missing If-Match returns 428. Use the quotes in the ETag. A cycle can be tested without saving by sending the following validation request.

```powershell
$bad = ($sample | ConvertFrom-Json).definition
$bad.tasks[0].depends_on = @('combine_statistics')
Invoke-RestMethod "$url/validation" -Method Post -Headers $headers -ContentType 'application/json' -Body (@{definition=$bad} | ConvertTo-Json -Depth 30)
```

Expect valid false and a CYCLE error. Edit and republish with a fresh revision, then compare the immutable first version.

```powershell
$draft = Invoke-WebRequest "$url/draft" -UseBasicParsing -Headers $headers
$edit = $draft.Content | ConvertFrom-Json
$edit.definition.tasks[0].inputs.count = 20
$body = @{definition=$edit.definition;editor_layout=$edit.editor_layout} | ConvertTo-Json -Depth 30
$saved = Invoke-WebRequest "$url/draft" -UseBasicParsing -Method Put -Headers ($headers + @{'If-Match'=[string]$draft.Headers['ETag']}) -ContentType 'application/json' -Body $body
$v2 = Invoke-RestMethod "$url/versions" -Method Post -Headers ($headers + @{'If-Match'=[string]$saved.Headers['ETag']}) -ContentType 'application/json' -Body '{}'
(Invoke-RestMethod "$url/versions/1" -Headers $headers).definition_hash -eq $v1.definition_hash
Invoke-RestMethod "$url/clone" -Method Post -Headers $headers -ContentType 'application/json' -Body '{"name":"Statistics copy","version":1}'
foreach ($format in 'json','yaml') {
    $file = Invoke-WebRequest "$url/export?version=1&format=$format" -UseBasicParsing -Headers $headers
    $text = if ($file.Content -is [byte[]]) { [Text.Encoding]::UTF8.GetString($file.Content) } else { $file.Content }
    $body = @{format=$format;content=$text;name="Imported $format"} | ConvertTo-Json
    Invoke-RestMethod "$base/workflows/import" -Method Post -Headers $headers -ContentType 'application/json' -Body $body
}
Remove-Variable auth,headers,match,login
```

Exports contain the executable graph only. Draft layout and revision remain separate. Imports create new drafts. An Operator can read and export workflows, but cannot publish. Administrators and Operators can drain a worker with POST /api/v1/workers/{id}/drain and body {}.

**Graph rules.** Full-string references use `${workflow.inputs.field}`, `${tasks.node.output}` or a dotted output property. Use `{"literal":"${tasks.node.output}"}` to preserve a reference-looking string. Conditions use expressions such as `{"op":"gt","args":[{"ref":"${tasks.count_numbers.output}"},{"literal":0}]}`. Allowed operators are eq, ne, lt, lte, gt, gte, and, or and not. Uncertain schema compatibility produces deferred-validation warnings. Resolved data validation belongs to execution. Defaults are 60 seconds, priority zero and three attempts with exponential backoff from 5 to 60 seconds and jitter. Lower the default ceilings with WORKFLOW_NODE_LIMIT (500), WORKFLOW_EDGE_LIMIT (4000), RETRY_ATTEMPT_LIMIT (100) and TIMEOUT_LIMIT (86400 seconds). Imports are capped at 512 KiB, depth 24 and 20,000 JSON values. YAML tags, aliases, duplicate keys and duplicate imported node IDs are rejected.

**Local Kafka access.** The private broker uses KRaft, default-deny ACLs and SASL_PLAINTEXT on the development network. The node identity bootstraps the provisioner's cluster Alter/Describe and prefixed dispatch topic Create/Describe rights. Treat this infrastructure identity as sensitive. Only the private API receives provisioning credentials and the worker key. Health clients use an independent metadata-only probe. The private API provisions a separate SCRAM-SHA-256 principal for each worker credential ID and exact organization/version route. It grants literal Read on that topic and group alone. No worker receives the provisioner password, worker derivation key or node password. The registration example needs only its HTTP credential. Broker secret distribution and decommissioning are separate deployment operations. Revoking an HTTP token does not erase Kafka ACLs.

The local single provisioning process checks ROUTE_LIMIT (default 128) against broker metadata. Topic and ACL creation can survive a database rollback. Retry with the same request to reconcile stable identifiers. No automated orphan cleanup or distributed quota across replicas is claimed. Each route uses one partition and replication factor one. The isolated integration suite pauses only its own Kafka container and verifies retry, topic and group authorization, expiry and publication races. It takes longer than the unit suite.

## Execution checks

For an existing checkout, run `python scripts/setup.py --extend` once to generate separate Kafka API, Kafka Orchestrator and claim proof secrets. Recreate the Kafka container with `docker compose up -d --wait kafka` to install the topic ACLs, run `docker compose run --rm flyway migrate` and rebuild the services with `docker compose up -d --build --wait`. Keep the existing volumes. V011 grants the Orchestrator read access to the seven source fields it needs for initialization and early cancellation. V012 exposes only the organization and execution key for durable API cancellation commands through messaging.cancel_requests. The idempotency key, request hash and API outbox payloads remain private to the API.

Automated verification uses `uv run --locked --all-packages python tests/run_integration.py`. The disposable Compose project has its own database, broker and credentials. The statistics scenario pauses Kafka during submission, reclaims an acknowledged outbox reservation and restarts a consumer. Two custom worker processes run the four Python functions and a third standard worker uploads and reads a CSV through the private artifact proxy. The suite prints assignments and checks output, dependency timing, ownership, logs and artifact checksums.

### Manual verification deferred to TASK-10

Use the authenticated PowerShell session and published sample from the preceding section. Swagger at http://localhost:8000/docs also accepts the access token through Authorize. Use the version UUID from publication, not the workflow UUID.

```powershell
$submitHeaders = $headers + @{'Idempotency-Key'=[guid]::NewGuid().ToString()}
$body = @{workflow_version_id=$v1.id; inputs=@{}} | ConvertTo-Json
$accepted = Invoke-RestMethod "$base/executions" -Headers $submitHeaders -Method Post -ContentType application/json -Body $body
$replay = Invoke-RestMethod "$base/executions" -Headers $submitHeaders -Method Post -ContentType application/json -Body $body
$accepted.id -eq $replay.id
$run = "$base/executions/$($accepted.id)"
Invoke-RestMethod $run -Headers $headers
$tasks = (Invoke-RestMethod "$run/tasks" -Headers $headers).items
$tasks | Select-Object node_id,status,attempt_count,wait_reason
$root = ($tasks | Where-Object node_id -eq generate_numbers).id
Invoke-RestMethod "$run/tasks/$root/attempts" -Headers $headers
Invoke-RestMethod "$run/events" -Headers $headers
```

Both submissions return 202 with the same PENDING acknowledgement. Changing inputs with that key returns 409. GET /api/v1/executions shows one run. A pending read can have zero tasks until initialization. Repeat GET after the workflow enters RUNNING. The root remains READY without capacity or DISPATCHED with a compatible registration. Its attempt number stays null until claim. With the custom workers online, expect parallel sum and count followed by the join with total 55, count 10 and mean 5.5.

For a cancellation check, submit with a fresh key while workers are offline and POST `{"reason":"manual check"}` to /api/v1/executions/{id}/cancel. Expect 202, then CANCELLED and 200 on repeat. Completed successes and failures return 409. Running work remains CANCELLING until acknowledged or recovered. The reconciler handles due retries, expired leases and unclaimed dispatch recovery. POST /api/v1/executions/{id}/rerun with a fresh key and `{}` creates another run against the original version and inputs.

### Inspect attempts and download the built-in report

After the run succeeds, match each branch's worker_session_id to the worker listing and check that the attempt IDs differ. Both branches must finish before the join starts. Logs use increasing sequence numbers and support `sequence_after` and `level` filters. The following commands reuse the authenticated variables above.

```powershell
foreach ($task in (Invoke-RestMethod "$run/tasks" -Headers $headers).items) {
    $attempts = (Invoke-RestMethod "$run/tasks/$($task.id)/attempts" -Headers $headers).items
    $attempts | Select-Object id,worker_session_id,attempt_number,status,claimed_at,completed_at
    foreach ($attempt in $attempts) {
        (Invoke-RestMethod "$base/attempts/$($attempt.id)/logs" -Headers $headers).items
    }
}
$report = Get-Content -Raw examples/custom_tasks/report.json
$wf = Invoke-RestMethod "$base/workflows" -Headers $headers -Method Post -ContentType application/json -Body $report
$draft = Invoke-WebRequest "$base/workflows/$($wf.id)/draft" -UseBasicParsing -Headers $headers
$match = $headers + @{'If-Match'=[string]$draft.Headers['ETag']}
$version = Invoke-RestMethod "$base/workflows/$($wf.id)/versions" -Headers $match -Method Post -ContentType application/json -Body '{}'
$payload = @{workflow_version_id=$version.id} | ConvertTo-Json
$start = Invoke-RestMethod "$base/executions" -Headers ($headers + @{'Idempotency-Key'=[guid]::NewGuid().ToString()}) -Method Post -ContentType application/json -Body $payload
$reportRun = "$base/executions/$($start.id)"
for ($i=0; $i -lt 60; $i++) {
    $state = Invoke-RestMethod $reportRun -Headers $headers
    if ($state.completed_at) { break }
    Start-Sleep 1
}
if ($state.status -ne 'SUCCEEDED') { throw $state.status }
$ref = ((Invoke-RestMethod "$reportRun/tasks?node_id=report" -Headers $headers).items)[0].output
$file = Join-Path $env:TEMP "$($ref.artifact_id).csv"
Invoke-WebRequest "$base/artifacts/$($ref.artifact_id)/download" -UseBasicParsing -Headers $headers -OutFile $file
(Get-Item $file).Length
(Get-FileHash $file -Algorithm SHA256).Hash -eq $ref.checksum_sha256
```

Expect 134290 bytes and True. Inline output defaults to 65536 bytes. Larger files use explicit references, up to four uploads of 8 MiB each per result. Automatic JSON spill is unsupported. Results are retried from bounded process memory while ownership is confirmed. Cancellation cannot undo external effects. A crash can leave an expired lease, unclaimed dispatch or orphan file. Automatic recovery, due retries and orphan cleanup remain deferred.

## Health and recovery

All services use port 8000 inside their containers. GET /health/live checks process responsiveness. GET /health/ready runs concurrent probes with a three-second budget and shares in-flight checks. Required failure returns 503. An optional failure alone returns 200 degraded. Clients are closed after each probe and the next request checks again.

| Process | Required probes and future purpose | Optional |
|---|---|---|
| API | PostgreSQL SELECT 1 for metadata, Kafka metadata for commands, signed S3 ListBuckets for artifact access | Valkey PING for rate limiting and caching |
| Orchestrator | PostgreSQL for execution state, Kafka for dispatch and results | — |
| Scheduler | PostgreSQL for schedules, Kafka for triggers | — |
| Worker | Kafka, registration and storage master availability | — |

The smoke script checks every backend replica from inside its container, worker database credential absence, Swagger, request IDs, public route isolation, the shell and proxy. Run after startup or recovery.

```powershell
curl.exe -i -H "X-Request-ID: 95d18210-6c9f-4a83-bf36-10ce69a34234" localhost:8000/health/live
docker compose logs --tail 10 api
docker compose exec valkey valkey-cli ping
docker compose exec kafka sh /setup/ready.sh
docker compose exec worker python -c "import urllib.request as u; print(u.urlopen('http://localhost:8000/health/ready').read())"
docker compose run --rm flyway info
docker compose run --rm flyway validate
```

Expect a matching header and JSON log ID, PONG, successful topic listing (possibly empty), worker storage and Kafka ok, and twelve successful migrations. Flyway uses orchestra_migrator and migrations/sql. Repeat migrate to verify V012 is current. No application startup runs DDL.

To check temporary loss, use one of postgres, kafka, object-storage or valkey at a time. Wait for recovery before repeating.

```powershell
$dependency = 'postgres'
docker inspect --format '{{.State.StartedAt}}' (docker compose ps -q api)
try {
  docker compose stop $dependency
  curl.exe -i localhost:8000/health/live
  curl.exe -i localhost:8000/health/ready
} finally {
  docker compose start $dependency
}
docker compose up -d --wait --wait-timeout 120
python tests/smoke.py
docker inspect --format '{{.State.StartedAt}}' (docker compose ps -q api)
```

Expect liveness 200 throughout, readiness as above and the same API start time. Shut down with `docker compose down` to preserve volumes.

## Development checks

```powershell
uv sync --locked --all-packages
uv run --all-packages ruff check .
uv run --all-packages ruff format --check .
uv run --all-packages mypy services packages
uv run --all-packages python -m pytest
Push-Location frontend
npm.cmd ci
npm.cmd run lint
npm.cmd run typecheck
npm.cmd run test -- --run
npm.cmd run build
Pop-Location
```

If Windows Application Control blocks mypy, run the same check against read-only source mounts after building the API image with the default Compose project name.

```powershell
docker run --rm --user 0 -v "${PWD}/packages:/app/packages:ro" -v "${PWD}/services:/app/services:ro" -v "${PWD}/pyproject.toml:/app/pyproject.toml:ro" orchestra-api uv run --locked --all-packages mypy services packages
```

Unit tests mock network adapters. CI repeats static checks, unit tests, frontend build and Compose validation and the isolated database/identity suite. Run the separate smoke test for actual infrastructure. To iterate on the UI, stop the Compose frontend and run npm.cmd run dev in frontend with the API running. Set API_TARGET to the API origin if its port differs.

## Development limits

Kafka 4.1.1 runs a single KRaft broker on kafka:9092. Valkey uses private Compose networking. Kafka uses SASL and ACLs over a local-only unencrypted transport. Require TLS for deployments. SeaweedFS 4.17 ([Apache 2.0](https://github.com/seaweedfs/seaweedfs/blob/master/LICENSE)) runs in mini mode with shared local development S3 credentials at object-storage:8333. Its container health probe checks the master. API readiness additionally checks signed S3 access. Workers check the storage master and registration loops and access files only through the Orchestrator. Allow persistent disk for artifacts, broker logs and the database. A TASK-01 idle Docker stats sample measured about 114 MiB for storage and 1.25 GiB for the ten containers combined, excluding Docker overhead. This is not a capacity benchmark. There is no infrastructure failover.

The registry uses confluent-kafka (Apache-2.0), semver (BSD), jsonschema and PyYAML (MIT). Identity uses SQLAlchemy, PyJWT and argon2-cffi (MIT) and email-validator (Unlicense). Runtime libraries include FastAPI, pydantic-settings and redis-py (MIT), Uvicorn (BSD-3-Clause), asyncpg, aiokafka and boto3 (Apache-2.0), React and React Router (MIT) and Lucide (ISC). See uv.lock and frontend/package-lock.json for resolved versions.

## Reliability and recovery

Run migrations through V012 before starting the new Orchestrator. Every replica scans independently on startup and then waits `RECONCILIATION_SECONDS` (default 5, range 0.2 to 300) between completed scans. Each scan takes up to 16 candidates from each due queue plus a rotating window of 16 active workflows. PostgreSQL time under the workflow lock decides eligibility. The ordinary READY dispatcher still checks compatible capacity. Defaults are a 30 second claim window, 30 second lease, 10 second renewal, 5 second worker heartbeat and 15 second heartbeat expiry. Heartbeat loss alone cannot transfer an unexpired lease.

A missed claim becomes SUPERSEDED without spending an attempt. An expired running lease becomes LOST, or TIMED_OUT when the deadline has passed. Cancellation wins when the parent is already CANCELLING. Otherwise retryable failures, infrastructure failures, timeouts and worker loss use the published attempt budget. The default includes the first claim and allows three attempts total. Backoff starts at five seconds and doubles to a maximum of 60 seconds. Full jitter draws uniformly from zero to the capped delay. The transaction stores the chosen due time once. A retry keeps the logical task ID and uses a fresh generation, attempt ID and higher fence. Validation and permanent errors fail immediately. Blocked descendants skip and independent branches finish.

Execution is at least once. Use TaskContext.idempotency_key with durable external uniqueness or an idempotent destination. Fencing protects Orchestra's committed state. Cancellation cannot undo external writes or guarantee that uncooperative Python code stops. Use trusted tasks. Single-instance storage, database and broker services must return with their durable data intact. There is no automatic DLQ replay or orphan cleanup.

### Disposable fault demonstration for TASK-10

Use only the isolated runner for abrupt faults. Never target a development project or its volumes. From the repository root in PowerShell with Docker Desktop running, execute the following automated scenario.

```powershell
uv sync --locked --all-packages
uv run --locked --all-packages python tests/run_integration.py
if ($LASTEXITCODE) { throw 'Integration verification failed' }
```

The runner creates a random Compose project with fresh credentials, temporary storage and no published ports. It migrates and validates PostgreSQL, pauses and resumes Kafka, verifies an ambiguous publisher acknowledgement, then submits real workflows. It kills the claiming worker, starts a replacement, suspends consumption across an accelerated claim deadline, kills both Orchestrators during retry wait and starts a replacement. It exhausts a three-claim budget, cancels pending and active work, and pauses and restores storage, PostgreSQL and Kafka separately. The test uses a 5 second lease, 1 second renewal and 0.4 second scans. Watch for `RECOVERY` lines containing execution, attempt, state, fence, worker, UTC claim/completion and error values. Expect LOST then SUCCEEDED with fences 1 and 2, SUPERSEDED then SUCCEEDED with only one claim, and three FAILED attempts with one and two second minimum delays. The runner tears down its temporary project in a finally block.

One isolated run on 2026-12-22 killed the worker at 01:55:47.236 UTC. The first attempt became LOST at 01:55:52.249, retry was due at 01:55:53.247 and the replacement completed at 01:56:00.694. This 13.46 second interval includes worker startup and Kafka group membership with the shortened test settings. It is a local observation without a production latency guarantee.

For an authorized application run, reuse the authenticated PowerShell variables above while the run is active.

```powershell
(Invoke-RestMethod "$run/tasks" -Headers $headers).items |
    Select-Object node_id,status,attempt_count,max_attempts,next_retry_at,output
(Invoke-RestMethod "$run/events?limit=100" -Headers $headers).items |
    Select-Object created_at,event_type,task_execution_id,task_attempt_id,old_state,new_state
```

Use the attempt and log commands above for claim and completion times. The public API omits fencing tokens and proofs. The isolated harness reads fences with the Orchestrator role. Operators can correlate task.lease_expired and task.retry_scheduled with attempt history. Inspect sanitized messaging.dead_letter diagnostics through the restricted orchestra.dead-letter.v1 topic with an authorized diagnostic principal. The harness checks actual publication and prints DLQ offsets. Unverified organizations stay null on infrastructure quarantine records. Worker, user and public API credentials cannot read the topic. Resume valid records through normal delivery and ownership checks.

### Broker restart exercise for TASK-10

For a process restart in addition to the runner's pause/resume test, use a separate disposable checkout with fresh credentials. In a dedicated PowerShell session set the following before following the startup, sign-in and statistics publication steps. Keep these variables for that entire demo. Adjust the login origin and API base to the selected ports.

```powershell
$demo = "orchestra-fault-" + [guid]::NewGuid().ToString("N").Substring(0,8)
$env:COMPOSE_PROJECT_NAME = $demo
$env:PG_PORT = '15433'
$env:API_PORT = '18000'
$env:UI_PORT = '15173'
```

After both custom workers register and the sample is published, use the same shell. This uses the demo broker's persistent volume. Never restart the temporary Kafka instance used by the automated runner, which stores its data in memory.

```powershell
if ($demo -notmatch '^orchestra-fault-[a-f0-9]{8}$') { throw 'Missing isolated project' }
docker compose -p $demo stop kafka
try {
    $submitHeaders = $headers + @{'Idempotency-Key'=[guid]::NewGuid().ToString()}
    $body = @{workflow_version_id=$v1.id; inputs=@{}} | ConvertTo-Json
    $accepted = Invoke-RestMethod "$base/executions" -Headers $submitHeaders -Method Post -ContentType application/json -Body $body
    $run = "$base/executions/$($accepted.id)"
} finally {
    docker compose -p $demo up -d --wait --wait-timeout 180 kafka
}
Invoke-RestMethod $run -Headers $headers
docker compose -p $demo logs --tail 40 orchestrator
```

Expect durable acceptance while Kafka is down. Follow the same execution ID through the task and event queries above until the join returns total 55, count 10 and mean 5.5. After the demo use `docker compose -p $demo --profile statistics down` to stop this project and leave volumes intact.

## TASK-07 distributed schedules

For an existing checkout run the local setup sequence above, including `python scripts/setup.py --extend`. It appends independent Scheduler RPC and Kafka secrets without replacing existing credentials. Rebuild services and let Compose recreate Kafka with the additional principal. Retain database and broker volumes. Flyway V013 exposes only accepted schedule sources to the Orchestrator and indexes the recovery scan. The API can read scheduling tables. Its private RPC key authorizes delegation to the Scheduler, which owns mutations and success audits. Scheduler Kafka access is limited to writing workflow commands. The broker still uses the local development network and SASL_PLAINTEXT. Use trusted networks.

After migrations and worker provisioning, start two replicas and inspect the latest role transitions and PostgreSQL session IDs.

```powershell
docker compose up -d --build --scale worker=2 --scale scheduler=2 --wait --wait-timeout 200
docker compose logs scheduler | Select-String 'leader|standby|leadership_lost'
docker compose exec -T postgres psql -U postgres -d postgres -c "SELECT pid, granted FROM pg_locks WHERE locktype='advisory' AND objid=74190307"
$env:SCHEDULER_REPLICAS = '2'
python tests/smoke.py
Remove-Item Env:SCHEDULER_REPLICAS
```

One dedicated session holds the lock. Both replicas can serve writes and publish outbox events. A standby can be ready. During dependency failure check `/health/live` and `/health/ready` separately. Compose DNS can briefly route a request to a failing replica. After a 503 or timeout, retry creation with identical content and ID. For an ambiguous edit or archive, refetch before retrying. Missing If-Match returns 428 and a stale revision returns 412. Conflicting IDs or active names return 409. Invalid fields, times or inputs return 422.

### Manual checks deferred to TASK-10

Include the [replicated demo and observability checklist](docs/OBSERVABILITY.md) when reviewing the release.

Use the sign-in example above for a fresh administrator or developer token. Choose an existing published version that accepts empty inputs and has compatible workers, such as the statistics workflow with the statistics workers running. Operators may read schedules and history.

```powershell
$base = 'http://localhost:8000/api/v1'
$headers = @{Authorization="Bearer $($auth.access_token)"}
$versionId = Read-Host 'Published workflow version UUID'
$defaults = @{workflow_version_id=$versionId; inputs=@{}; overlap_policy='QUEUE'; misfire_policy='CATCH_UP'; max_catch_up=2}
$once = $defaults + @{id=[guid]::NewGuid().ToString(); name='Statistics once'; schedule_type='ONCE'; run_at=[DateTimeOffset]::UtcNow.AddMinutes(2).ToString('o')}
$cron = $defaults + @{id=[guid]::NewGuid().ToString(); name='Statistics every minute'; schedule_type='CRON'; cron_expression='* * * * *'; timezone='Asia/Kolkata'}
foreach ($body in @($once,$cron)) {
    Invoke-RestMethod "$base/schedules" -Method Post -Headers $headers -ContentType 'application/json' -Body ($body | ConvertTo-Json)
}
$url = "$base/schedules/$($cron.id)"
$current = Invoke-WebRequest $url -Headers $headers -UseBasicParsing
$guard = $headers + @{'If-Match'=[string]$current.Headers.ETag}
Invoke-RestMethod $url -Method Patch -Headers $guard -ContentType 'application/json' -Body '{"max_catch_up":3}'
Invoke-RestMethod "$base/schedules?enabled=true&archived=false" -Headers $headers
```

Wait for a minute boundary, then inspect the newest accepted run. An accepted execution can initially show PENDING with state version "0". Archive the schedules after observing both runs.

```powershell
$history = Invoke-RestMethod "$url/occurrences?status=ACCEPTED&limit=10" -Headers $headers
$history.items
$execution = "$base/executions/$($history.items[0].execution_id)"
Invoke-RestMethod $execution -Headers $headers
Invoke-RestMethod "$execution/tasks" -Headers $headers
Invoke-RestMethod "$base/executions?trigger_type=SCHEDULE" -Headers $headers
foreach ($body in @($once,$cron)) {
    $resource = "$base/schedules/$($body.id)"
    $current = Invoke-WebRequest $resource -Headers $headers -UseBasicParsing
    Invoke-RestMethod $resource -Method Delete -Headers ($headers + @{'If-Match'=[string]$current.Headers.ETag})
}
```

### Scheduling rules

* ONCE requires a future offset-aware timestamp. Its cursor becomes null after processing. Editing metadata leaves an exhausted run exhausted. CRON uses minute, hour, day of month, month and day of week in an IANA zone, default UTC. Lists, ranges, numeric steps and three-letter day/month names are supported. Sunday is 0 or 7. Restricted day-of-month and weekday fields match either. Spring gaps are skipped. Repeated local minutes yield both UTC instants in order. History filters use scheduled time with inclusive from and exclusive to. History sorts by creation time and ID descending. Schedules sort by name and ID ascending.
* Changing type requires both time fields, with null for the unused one. Changing recurrence or re-enabling cron computes the next future instant from database time. Disabled schedules suspend generation and queue release. A disabled ONCE retains its cursor and applies misfire policy on re-enable. Other edits retain the cursor. New occurrences use the latest committed configuration under the row lock. Existing snapshots keep their version, inputs, revision and execution ID. Archive disables the schedule and skips queued rows with ARCHIVED. Accepted runs continue. Repeat DELETE with the current revision returns 204.
* The implementation defaults are a one-second poll, two-second election retry, 24 candidates per queue, 30 seconds of grace and a five-second RPC timeout. Configure SCHEDULER_POLL_SECONDS, SCHEDULER_ELECTION_SECONDS, SCHEDULE_BATCH, SCHEDULER_GRACE_SECONDS and SCHEDULER_TIMEOUT. Current slots within grace remain eligible. Older slots form a single missed window. SKIP discards it, LATEST selects the newest missed slot and CATCH_UP selects the oldest slots up to max_catch_up (1 to 100, default 10). For bounded storage and work a discarded contiguous range gets one SKIPPED/MISFIRE record at its final instant. The cursor advances past the window in the same transaction. A missed ONCE runs under LATEST or CATCH_UP and is skipped under SKIP.
* After misfire selection, ALLOW accepts concurrent runs. SKIP records OVERLAP when another accepted execution of that schedule is active. QUEUE releases the oldest waiting snapshot after predecessors finish. Missing execution rows and cancellation in progress count as active. Occurrence uniqueness, deterministic command identity and the Orchestrator inbox protect a single committed execution identity. Kafka can redeliver and Python side effects can repeat. Task functions need idempotency.

### Reproduce the automated fault tests

```powershell
uv run --locked --all-packages python -m pytest services/scheduler -q
uv run --locked --all-packages python tests/run_integration.py --smoke
uv run --locked --all-packages python tests/run_integration.py
```

Both Compose checks use separate random projects and temporary data. Smoke mode uses localhost ports 18007 and 15177. The full suite finds the advisory-lock holder by PostgreSQL client address, matches its container only within the test project, kills it, measures takeover and restarts it. Use that command for safe failure injection. It also terminates the leadership session, rolls back an occurrence transaction, observes a real cron boundary, backdates isolated cursors for overlap and misfire cases and pauses Kafka and the Orchestrator to test uninitialized executions and FIFO recovery. It cleans up in finally blocks. Do not inject faults into the development project.

With the default polling and election settings on Docker Desktop, terminating the database session moved leadership from backend 117 to 119 in 0.204 seconds. Killing container a947a0773e2b moved leadership to backend 203 on c6489b636ded in 1.605 seconds including CLI overhead. A previous run measured 1.213 and 2.468 seconds respectively. These measurements give no availability guarantee. PostgreSQL and Kafka remain single instances in this configuration.

The 2026-12-22 disposable run produced these identities. Both statistics workflows returned total 55, count 10 and mean 5.5, including after command replay.

| Trigger | Scheduled UTC | Accepted UTC | Occurrence | Published command | Execution |
|---|---|---|---|---|---|
| ONCE | 15:18:46.106747 | 15:18:46.976821 | b21baa73-8212-54c5-9fbf-70d3b9bdf1a0 | 4784ee4e-4171-5d8b-b5a2-ca8b30b841cf | b523ab75-f9f4-5003-9489-334ebbdf9391 |
| CRON | 15:19:00 | 15:19:00.019276 | 200ca4e8-ecb9-5d85-9a0a-e0a744bcaa48 | 88df9312-a330-53c9-8437-e1683371a7e4 | 9da55fd4-7a69-5768-9400-9a7197e1b90f |

Publication resumed with command d774addb-7295-580c-8fd7-f88e13736e5d after Kafka restoration. Queued occurrence 6c058585-4df8-5914-9ff1-855d85d291ff retained its original revision, version and inputs and was accepted after the predecessor completed. An ONCE slot due while PostgreSQL was paused recovered as occurrence bccdd938-fd1d-5007-a173-11aaf92d6cdf and completed execution 4d8a0e99-a620-5f06-9b8c-3ba8607e2087. The Scheduler principal had one literal WRITE grant on orchestra.workflow.commands.v1. HTTPX 0.28.1 uses BSD-3-Clause. The tzdata 2025.3 fallback uses Apache-2.0.
