from orchestra_common.config import Broker, Database, Password, Host, Storage
from pydantic import Field, SecretStr


class Settings(Broker, Database, Storage):
    stream_heartbeat: int = Field(15, ge=1, le=30)
    scheduler_rpc_key: Password = Field(min_length=32)
    scheduler_timeout: float = Field(5, gt=0, le=30)
    kafka_service_password: Password
    cache_host: Host
    workflow_node_limit: int = Field(default=500, ge=1, le=500)
    workflow_edge_limit: int = Field(default=4000, ge=1, le=4000)
    retry_attempt_limit: int = Field(default=100, ge=1, le=100)
    timeout_limit: int = Field(default=86400, ge=1, le=86400)
    jwt_key: SecretStr = Field(min_length=32)
    ui_origin: str = Field(
        default="http://localhost:5173", pattern=r"^https?://[a-zA-Z0-9.-]+(:[0-9]+)?$"
    )
    api_origin: str = Field(
        default="http://localhost:8000", pattern=r"^https?://[a-zA-Z0-9.-]+(:[0-9]+)?$"
    )
    access_seconds: int = Field(default=900, ge=1, le=3600)
    session_seconds: int = Field(default=604800, ge=60, le=2592000)


class Internal(Database):
    kafka: str
    kafka_provision_password: SecretStr = Field(min_length=16)
    kafka_worker_key: SecretStr = Field(min_length=32)
    route_limit: int = Field(default=128, ge=1, le=1000)
