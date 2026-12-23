FROM python:3.12.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.9.26 /uv /bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY packages packages
COPY services services
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --package orchestra-api --no-editable
FROM base AS integration
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --package orchestra-api --package orchestra-orchestrator --package orchestra-worker --package orchestra-sdk --package orchestra-scheduler --no-editable
USER 10001
FROM base AS runtime
USER 10001
CMD ["/app/.venv/bin/uvicorn","orchestra_api.main:create_app","--factory","--host","0.0.0.0","--timeout-graceful-shutdown","6","--no-access-log","--log-level","warning"]
