from orchestra_common.config import Broker, Database, Host, Storage
from pydantic import Field, SecretStr


class Settings(Broker, Database, Storage):
    cache_host: Host
    jwt_key: SecretStr = Field(min_length=32)
    ui_origin: str = Field(
        default="http://localhost:5173", pattern=r"^https?://[a-zA-Z0-9.-]+(:[0-9]+)?$"
    )
    api_origin: str = Field(
        default="http://localhost:8000", pattern=r"^https?://[a-zA-Z0-9.-]+(:[0-9]+)?$"
    )
    access_seconds: int = Field(default=900, ge=1, le=3600)
    session_seconds: int = Field(default=604800, ge=60, le=2592000)
