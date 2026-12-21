from orchestra_common.config import Broker, Database, Password

from pydantic import Field, SecretStr


class Settings(Broker, Database):
    kafka_service_password: Password
    claim_proof_key: SecretStr = Field(min_length=32)
