FROM python:3.12.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9.26 /uv /bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY packages packages
COPY services services
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --package orchestra-orchestrator --no-editable
USER 10001
CMD ["/app/.venv/bin/uvicorn","orchestra_orchestrator.main:create_app","--factory","--host","0.0.0.0","--no-access-log","--log-level","warning"]
