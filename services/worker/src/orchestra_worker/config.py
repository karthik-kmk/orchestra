from orchestra_common.config import Broker, Password
from pydantic import Field


class Settings(Broker):
    worker_token: Password
    worker_name: str = ""
    worker_modules: str = "orchestra_worker.builtins"
    worker_tasks: str = ""
    identity_url: str = "http://api-internal:8000"
    engine_url: str = "http://orchestrator:8000"
    concurrency: int = Field(default=2, ge=1, le=32)
    heartbeat_seconds: float = Field(default=5, ge=1, le=10)
    renew_seconds: float = Field(default=10, ge=0.25, le=20)
    grace_seconds: float = Field(default=8, ge=0, le=60)
    inline_bytes: int = Field(default=65536, ge=1024, le=65536)
