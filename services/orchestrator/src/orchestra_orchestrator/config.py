from orchestra_common.config import Broker, Database, Password

from pydantic import Field, SecretStr


class Settings(Broker, Database):
    kafka_service_password: Password
    engine_token: Password
    identity_url: str = "http://api-internal:8000"
    reconciliation_seconds: float = Field(default=5, ge=0.2, le=300)
    lease_seconds: int = Field(default=30, ge=3, le=300)
    inline_bytes: int = Field(default=65536, ge=1024, le=65536)
    claim_proof_key: SecretStr = Field(min_length=32)
