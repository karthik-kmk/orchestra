# Orchestra

Self-hosted workflow orchestration. PostgreSQL and identity are implemented. Orchestrator, Scheduler and Workers still expose foundation health checks only. Workflow management, execution and the authentication UI come later.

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
docker compose up -d --build --scale worker=2 --wait --wait-timeout 120
docker compose ps
python tests/smoke.py
```

The setup command creates .env or appends missing keys, including JWT_KEY and READONLY_PASSWORD. It preserves existing lines. Keep this file private and backed up with persistent volumes. The local PostgreSQL database, administrator and development password are all `postgres` on loopback only. Never use these defaults in deployment. The idempotent role script creates missing roles without rotating existing credentials. Editing .env alone cannot change stored passwords. Do not share environment dumps or expanded Compose configuration.

Expect eleven healthy containers. Open [Overview](http://localhost:5173) for API dependency status. Refresh to recheck. Try the Light, Dark and System buttons, then visit [/missing](http://localhost:5173/missing) and return home. [Swagger](http://localhost:8000/docs) lists public identity and health routes. Vite proxies only the two health paths to the API. No internal service is published.

| Loopback port | Override in PowerShell before startup | Target |
|---|---|---|
| 5173 | $env:UI_PORT='5174' | Vite 5173 |
| 8000 | $env:API_PORT='8001' | API 8000 |
| 5433 | $env:PG_PORT='5434' | PostgreSQL 5432 |

Use the same shell for smoke tests and adjust manual URLs if overridden. Leave unrelated containers running. For DBeaver use 127.0.0.1, postgres, orchestra_api and API_PASSWORD from .env. SELECT 1 should return 1. Only the migrator has database CREATE among the application roles. Workers receive no DB settings and are outside the database network.

## Database and identity

Flyway owns the seven application schemas and 31 base tables. Check public.flyway_schema_history in DBeaver for versions 001 through 010. Re-running migrate should report no changes. The migrator owns application objects. Log in separately as orchestra_api to check the following query. Both permission columns should be false.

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

Platform scopes are credentials:introspect, schedules:manage and executions:control. Worker scopes are worker:register, worker:heartbeat, worker:claim, worker:renew and worker:logs. Worker credentials require explicit lowercase dotted namespaces. builtin, builtins, system and orchestra roots are reserved. These are application permissions, separate from broker ACLs. Optional expires_at is an ISO UTC timestamp.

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

This command creates a unique Compose project with random test credentials, a temporary PostgreSQL data directory and no published ports. It runs bootstrap, migrate, validate and migrate again, then exercises the public ASGI application and networked internal listener with real PostgreSQL and Valkey. It removes only its test containers and networks. The suite checks runtime privileges, constraints, rollback, rotation races, last-admin protection, rate limits, credentials and auditing. No demo accounts are inserted in the development database.

## Health and recovery

All services use port 8000 inside their containers. GET /health/live checks process responsiveness. GET /health/ready runs concurrent probes with a three-second budget and shares in-flight checks. Required failure returns 503. An optional failure alone returns 200 degraded. Clients are closed after each probe and the next request checks again.

| Process | Required probes and future purpose | Optional |
|---|---|---|
| API | PostgreSQL SELECT 1 for metadata, Kafka metadata for commands, signed S3 ListBuckets for artifact access | Valkey PING for rate limiting and caching |
| Orchestrator | PostgreSQL for execution state, Kafka for dispatch and results | — |
| Scheduler | PostgreSQL for schedules, Kafka for triggers | — |
| Worker | Kafka for dispatch and results, S3 for artifacts | — |

The smoke script checks every backend replica from inside its container, worker credential absence, Swagger, request IDs, public route isolation, the shell and proxy. Run after startup or recovery.

```powershell
curl.exe -i -H "X-Request-ID: 95d18210-6c9f-4a83-bf36-10ce69a34234" localhost:8000/health/live
docker compose logs --tail 10 api
docker compose exec valkey valkey-cli ping
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec worker python -c "import urllib.request as u; print(u.urlopen('http://localhost:8000/health/ready').read())"
docker compose run --rm flyway info
docker compose run --rm flyway validate
```

Expect a matching header and JSON log ID, PONG, successful topic listing (possibly empty), worker storage and Kafka ok, and ten successful migrations. Flyway uses orchestra_migrator and migrations/sql. Repeat migrate to verify V010 is current. No application startup runs DDL.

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

Kafka 4.1.1 runs a single KRaft broker on kafka:9092. Valkey and Kafka use private Compose networking without production authentication or ACLs. SeaweedFS 4.17 ([Apache 2.0](https://github.com/seaweedfs/seaweedfs/blob/master/LICENSE)) runs in mini mode with shared local development S3 credentials at object-storage:8333. Its container health probe checks the master. API and worker readiness additionally require successful signed S3 access. Allow persistent disk for artifacts, broker logs and the database. A TASK-01 idle Docker stats sample measured about 114 MiB for storage and 1.25 GiB for the ten containers combined, excluding Docker overhead. This is not a capacity benchmark. There is no infrastructure failover.

Identity uses SQLAlchemy, PyJWT and argon2-cffi (MIT) and email-validator (Unlicense). Runtime libraries include FastAPI, pydantic-settings and redis-py (MIT), Uvicorn (BSD-3-Clause), asyncpg, aiokafka and boto3 (Apache-2.0), React and React Router (MIT) and Lucide (ISC). See uv.lock and frontend/package-lock.json for resolved versions.
