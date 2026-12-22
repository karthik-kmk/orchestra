from orchestra_common.config import Broker, Database, Password
from pydantic import Field


class Settings(Broker, Database):
    scheduler_rpc_key: Password = Field(min_length=32)
    kafka_service_password: Password
    poll_seconds: float = Field(1, ge=0.1, le=15)
    election_seconds: float = Field(2, ge=0.2, le=30)
    grace_seconds: int = Field(30, ge=1, le=300)
    schedule_batch: int = Field(24, ge=1, le=100)
