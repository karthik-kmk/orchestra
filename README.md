# Orchestra

Self-hosted workflow orchestration, currently at the project foundation milestone. The four Python processes serve health checks only. There is no identity, workflow execution, scheduling, registration, domain schema or monitoring stack yet.

## Run locally in PowerShell

Use Docker Desktop with Linux containers and Compose v2, Python 3.12, uv (tested with 0.12.23) and Node 24.15 with npm. Start in the repository root. Allow network access for the initial image and package downloads.

```powershell
if (!(Test-Path .env)) { python scripts/setup.py }
docker compose config --quiet
docker compose up -d --build --scale worker=2 --wait --wait-timeout 120
docker compose ps
python tests/smoke.py
```

The generator exclusively creates .env with local database and administrator name postgres. The local administrator password defaults to the same value as the username. Use this predictable credential only for isolated loopback development. Service, migration and storage credentials remain independently randomized. Keep this file private and retain it alongside persistent volumes. PostgreSQL provisions roles on first initialization only. Editing .env later does not rotate those passwords or rename databases. For an existing installation, stop the database clients and connect to template1 as the administrator. Preserve any existing target database under an unused name before renaming the application database to postgres. Use psql `\password postgres` to synchronize the administrator password, then rebuild the stack. Avoid sharing expanded Compose config or environment dumps.

Expect ten healthy containers. Open [Overview](http://localhost:5173) for API dependency status. Refresh to recheck. Try the Light, Dark and System buttons, then visit [/missing](http://localhost:5173/missing) and return home. [Swagger](http://localhost:8000/docs) lists two health routes. Vite proxies only the two health paths to the API. No internal service is published.

| Loopback port | Override in PowerShell before startup | Target |
|---|---|---|
| 5173 | $env:UI_PORT='5174' | Vite 5173 |
| 8000 | $env:API_PORT='8001' | API 8000 |
| 5433 | $env:PG_PORT='5434' | PostgreSQL 5432 |

Use the same shell for smoke tests and adjust manual URLs if overridden. Leave unrelated containers running. For DBeaver use 127.0.0.1, postgres, orchestra_api and API_PASSWORD from .env. SELECT 1 should return 1. Only the migrator has database CREATE among the application roles. Workers receive no DB settings and are outside the database network.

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

Expect a matching header and JSON log ID, PONG, successful topic listing (possibly empty), worker storage and Kafka ok, and zero migrations. Flyway uses orchestra_migrator and migrations/sql. When approved migrations exist, invoke `docker compose run --rm flyway migrate` explicitly.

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

Unit tests mock network adapters. CI repeats static checks, unit tests, frontend build and Compose validation. Run the separate smoke test for actual infrastructure. To iterate on the UI, stop the Compose frontend and run npm.cmd run dev in frontend with the API running. Set API_TARGET to the API origin if its port differs.

## Development limits

Kafka 4.1.1 runs a single KRaft broker on kafka:9092. Valkey and Kafka use private Compose networking without production authentication or ACLs. SeaweedFS 4.17 ([Apache 2.0](https://github.com/seaweedfs/seaweedfs/blob/master/LICENSE)) runs in mini mode with shared local development S3 credentials at object-storage:8333. Its container health probe checks the master. API and worker readiness additionally require successful signed S3 access. Allow persistent disk for artifacts, broker logs and the database. One idle Docker stats sample measured about 114 MiB for storage and 1.25 GiB for the ten containers combined, excluding Docker overhead. This is not a capacity benchmark. There is no infrastructure failover.

Runtime libraries include FastAPI, pydantic-settings and redis-py (MIT), Uvicorn (BSD-3-Clause), asyncpg, aiokafka and boto3 (Apache-2.0), React and React Router (MIT) and Lucide (ISC). See uv.lock and frontend/package-lock.json for resolved versions.
