# TASK-01 — Project Foundation

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** Approved design documents and root AGENTS.md  
**Next:** TASK-02 — Database and Identity

## 1. Objective

Create a runnable, self-hosted Orchestra monorepo with independently deployable backend services, a React application shell, local infrastructure, validated configuration, structured logs and health checks.

This is the foundation milestone only. Do not implement authentication, domain migrations, workflow orchestration, task execution, scheduling or SDK business logic yet.

## 2. References

Read AGENTS.md and the following before changing code:
- docs/BRD.md
- docs/HLD.md (especially service boundaries, detailed folder structure and deployment profiles)
- docs/LLD.md
- docs/DATABASE.md
- docs/API_CONTRACTS.md (health, logging and common HTTP conventions)
- docs/IMPLEMENTATION_PLAN.md (TASK-01)

Preserve the existing documents and user changes. Ensure the Orchestra LLD is present, not the ContextOps LLD.

## 3. Implementation scope

### Repository and application skeletons

- Establish the HLD monorepo structure using Python 3.12 and uv workspaces. Root pyproject.toml and uv.lock must be committed-ready; each service/package has its own pyproject.toml and src package.
- Create services/api (orchestra_api), services/orchestrator (orchestra_orchestrator), services/scheduler (orchestra_scheduler) and services/worker (orchestra_worker), with independently runnable entry points, configuration and unit tests.
- Use the approved N-tier layout. Implement only modules needed now (entry points, configuration, health, infrastructure and middleware); do not generate dozens of empty future routes, services or repositories.
- Establish packages/common, packages/contracts and packages/sdk as importable workspace packages. Common may hold reusable logging/configuration/health utilities; no service-specific business logic in shared packages. SDK and contracts stay minimal until later tasks.
- Use FastAPI for the public API and minimal internal health interfaces for the other services. Orchestrator/Scheduler/Worker may use lightweight FastAPI health servers with lifecycle hooks; no fake execution loops. Each service has its own Dockerfile.
- Create README with prerequisites, local startup/shutdown, actual ports, development commands and current scope. Add .gitignore, .env.example and safe local configuration instructions. Never overwrite an existing .env or include secrets in source control.

### Docker Compose development infrastructure

Create the lightweight default development configuration from HLD.md:

| Compose service | Instances | Purpose |
|---|---:|---|
| postgres | 1 | PostgreSQL 17, postgres, persistent volume |
| kafka | 1 | Apache Kafka in KRaft mode, persistent volume |
| valkey | 1 | Ephemeral cache/rate-limit infrastructure |
| object-storage | 1 | Locally hosted open-source S3-compatible storage, persistent volume |
| api | 1 | Control Plane API |
| orchestrator | 1 | Orchestration service skeleton |
| scheduler | 1 | Scheduler service skeleton |
| worker | 2 | Identical independent worker skeletons |
| frontend | 1 | React frontend shell |
| flyway | one-shot, explicit invocation | Migration runner wiring for TASK-02 |

- PostgreSQL mapping must be 5433:5432; do not bind host 5432. Use service names for container networking.
- Proposed public local ports: API 8000, frontend 5173. Bind local development ports to loopback where practical; document actual values and override options. Do not stop unrelated containers using those ports.
- Kafka must have correct internal listeners for containers and an optional explicitly configured local listener if needed. Single-broker dev settings must be compatible with the single broker. No ZooKeeper. Configure real broker readiness, not only a running process or TCP port.
- Use pinned compatible image/dependency versions (not latest). Select a maintained open-source S3-compatible implementation consistent with HLD; record selection, license and local resource needs. No cloud storage account.
- Create persistent volumes for durable components and an internal network. Do not publish ports for Orchestrator/Scheduler/Worker internal interfaces; public ingress must not expose /internal/v1. Do not set fixed container_name on scalable services.
- Configure distinct DB connection settings/credentials for API, Orchestrator and Scheduler, with minimal connectivity-only roles if needed for health checks. Workers must have no DB credentials or direct PostgreSQL access. Full role grants and domain tables belong to TASK-02.
- Wire Flyway configuration, migration directory and an explicit one-shot migration command using the migration identity. In this task, validate connectivity and wiring; no V001–V010 domain migrations, no artificial empty migration, no ORM create_all. Do not make initial startup depend on nonexistent migrations.
- Make a safe local configuration path for infrastructure credentials and broker/storage probes. Use local-only dev credentials generated/configured outside committed code. Do not claim production ACL or authentication setup before TASK-02/03.
- Keep the resource footprint practical for a 16 GB development machine. Full three-broker/observability demo profile is TASK-09. Do not start Grafana, Jaeger or other heavy components prematurely.

### Health, settings and logging

- Use typed environment configuration with startup validation and clear safe errors. Each service owns its settings and only receives required secrets.
- Expose GET /health/live and GET /health/ready, following API_CONTRACTS.md. Liveness = process responsive (200), independent of downstream dependencies. Readiness = actual required dependency connectivity (200 or 503), with bounded timeouts. Do not disclose connection strings, tokens or exception internals.
- Probe actual dependencies as appropriate for each service's intended infrastructure: PostgreSQL for API/Orchestrator/Scheduler, Kafka for services that will publish/consume, object storage for worker/authorized artifact pathways, Valkey as an ephemeral dependency where applicable. Worker must not probe PostgreSQL. Do not fail readiness solely because optional cache is unavailable. Clearly document per-service required versus optional checks and their reasons.
- Probes must be functional: database SELECT 1, Kafka broker metadata/administrative readiness operation, Valkey ping, authenticated S3-compatible connectivity/bucket check as appropriate. Use bounded checks and release resources; no artificial always-healthy stubs.
- Services remain live during temporary dependency outages and readiness returns to 200 after restoration without process restart. Health status concerns foundation infrastructure only, not future business capabilities.
- Structured JSON logging includes timestamp, service, level, message and correlation/request ID when applicable. API accepts a valid X-Request-ID or generates one and returns it; invalid IDs are replaced safely. No secrets in logs.
- Configure graceful startup/shutdown of clients. Do not create databases or schemas implicitly in startup.

### Frontend shell

- React + TypeScript + Vite, feature-based organization from HLD, frontend Dockerfile and pinned lockfile.
- Provide a clean responsive Orchestra workspace shell with sidebar, overview route, not-found route and Light/Dark/System theme selection. Show actual development shell/health status if connected, not fabricated workflow counts or worker metrics.
- Keep authentication, DAG editor, dynamic task forms and full product pages for their approved later tasks.
- Set up a basic API client/base URL (same-origin proxy or configured local API address) without premature auth logic. Configure CORS only for the explicit local frontend origin if needed; avoid wildcard credentials.

### Quality and CI

- Configure Ruff lint/format check, mypy, pytest; tests for config validation, health behavior, request ID propagation and safe logging, with mocked dependency adapters in unit tests.
- Configure frontend lint, TypeScript checks, Vitest and production build; test shell rendering, routing and theme behavior.
- Add initial GitHub Actions CI for repeatable static checks, unit tests, frontend build and Compose configuration validation. Do not require paid services.
- Add a repeatable Compose smoke test or documented script for actual infrastructure and service health. Clearly distinguish unit tests from real integration/manual checks.

## 4. Out of scope

- V001–V010 schema migrations, complete DB permissions, user provisioning/authentication/RBAC (TASK-02).
- SDK decorators, task registry, workflow CRUD/validation (TASK-03).
- Kafka business events, outbox, DAG execution (TASK-04).
- Real task execution, leases, claims and worker registration (TASK-05).
- Recovery algorithms, scheduling, full frontend or production-scale monitoring.
- Generating future task files or changing approved architecture.

## 5. Automated verification

Run the applicable checks using actual workspace/package scripts. Suggested root commands (adjust to the implemented configuration and document exact verified commands):

```powershell
uv sync --all-packages
uv run --all-packages ruff check .
uv run --all-packages ruff format --check .
uv run --all-packages mypy services packages
uv run --all-packages pytest
docker compose config --quiet
```

From frontend/ (npm assumed; use the chosen lockfile/package manager consistently):

```powershell
npm ci
npm run lint
npm run typecheck
npm run test -- --run
npm run build
```

Run a real Compose smoke test in addition to unit tests if Docker is accessible. Do not mark checks as passed if they were not run. Provide exact command equivalents if naming or package layout differs.

## 6. Manual verification (Windows PowerShell)

Perform these after Codex finishes. Use the actual documented Compose service names and local ports; the commands below assume the names/defaults in section 3.

### A. Start the full development foundation

```powershell
docker compose config --quiet
docker compose up -d --build --scale worker=2
docker compose ps
```

Expected: PostgreSQL, Kafka, Valkey, object storage, API, Orchestrator, Scheduler, two workers and frontend run. Flyway is an explicit one-shot, not an extra long-running service. Health checks become healthy after bounded startup time. No schema creation from app processes.

### B. Public API, database and frontend

```powershell
curl.exe -i http://localhost:8000/health/live
curl.exe -i http://localhost:8000/health/ready
curl.exe -i -H "X-Request-ID: 95d18210-6c9f-4a83-bf36-10ce69a34234" http://localhost:8000/health/live
```

Expected: 200 for both health endpoints; correlation ID returned in response headers and in corresponding structured logs.

- Open http://localhost:8000/docs — Swagger loads with implemented endpoints only.
- Open http://localhost:5173 — shell renders; sidebar, overview, not-found and theme switch work. No fake product data.
- In DBeaver connect to localhost:5433, postgres, using your local configured credential. Run SELECT 1;. Expected: 1. Domain schema remains for TASK-02.
- Verify the other service health endpoints using container-local probes or a documented internal smoke command. They must not require host-published internal ports.
- Confirm GET /internal/v1/attempts/test/claim through public ingress is not routed to an internal service.

### C. Database outage and recovery

Only stop the Orchestra project's service, not another project.

```powershell
docker compose stop postgres
curl.exe -i http://localhost:8000/health/live
curl.exe -i http://localhost:8000/health/ready
docker compose start postgres
```

Expected: liveness remains 200; readiness becomes 503 with a safe dependency status. After PostgreSQL is healthy again, readiness returns to 200 without restarting the API. Repeat the readiness check after startup settles. Verify API container start time or ID did not change.

Also stop/restart Kafka and Valkey separately, checking affected service readiness and recovery according to documented required/optional dependencies. Valkey loss must not be treated as execution correctness failure. Restore all services after testing.

### D. Logs and infrastructure

```powershell
docker compose logs --tail 30 api orchestrator scheduler worker
docker compose exec valkey valkey-cli ping
docker compose ps
```

Expected: structured JSON logs, safe error messages, PONG (use configured auth if enabled), two worker replicas and no unexpected restart loops. Use the documented Kafka metadata and object storage probe commands to confirm actual connectivity.

## 7. Acceptance criteria

- [ ] Approved monorepo and independently deployable services/packages, no speculative empty business modules.
- [ ] Python 3.12 uv workspace and frontend lockfile reproduce installs.
- [ ] Compose development stack starts locally with one Kafka broker and two worker instances, PostgreSQL host port 5433.
- [ ] DB, Kafka, Valkey and object storage pass functional connectivity checks.
- [ ] Health endpoints distinguish process liveness from dependency readiness and recover without restarting services.
- [ ] Worker has no direct database credentials; internal routes are not publicly exposed.
- [ ] Swagger, React shell, routing and theme switching work.
- [ ] Structured logs correlate requests and exclude secrets.
- [ ] Flyway wired for TASK-02; no unauthorized schema creation or domain implementation.
- [ ] Automated checks pass or explicit environment blockers are reported; actual manual verification is pending user review.
- [ ] README contains reproducible PowerShell-friendly startup, validation and shutdown instructions.

## 8. Codex completion report

Return: implementation summary, key files, exact commands and test results, manual verification steps with expected outcomes, decisions/limitations and any unmet acceptance criteria.

Do not commit or push, generate TASK-02, or mark the task complete before user verification.
