from pydantic import HttpUrl, SecretStr, Field
from pydantic_settings import BaseSettings
from typing import Annotated

Host = Annotated[str, Field(pattern=r"^[a-zA-Z0-9.-]+$")]
Password = Annotated[SecretStr, Field(min_length=1)]


class Broker(BaseSettings):
    kafka_probe_password: Password
    kafka: str = Field(
        pattern=r"^[a-zA-Z0-9.-]+:[1-9][0-9]{0,4}(,[a-zA-Z0-9.-]+:[1-9][0-9]{0,4}){0,2}$"
    )


class Database(BaseSettings):
    db_host: Host
    db_name: str = Field(default="postgres", pattern=r"^[A-Za-z_][A-Za-z_0-9-]{0,62}$")
    db_password: Password


class Storage(BaseSettings):
    storage_url: HttpUrl
    aws_access_key_id: Password
    aws_secret_access_key: Password
