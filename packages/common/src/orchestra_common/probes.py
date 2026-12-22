from contextlib import closing
import asyncio
import asyncpg
import boto3
from aiokafka.client import AIOKafkaClient
from botocore.config import Config
from redis.asyncio import Redis
from .config import Database, Storage


async def postgres(settings: Database, user: str) -> bool:
    conn = await asyncpg.connect(
        host=settings.db_host,
        user=user,
        password=settings.db_password.get_secret_value(),
        database=settings.db_name,
        timeout=2,
    )
    try:
        return bool(await conn.fetchval("SELECT 1") == 1)
    finally:
        await conn.close(timeout=0.5)


async def kafka(address: str, password: str) -> bool:
    client = AIOKafkaClient(
        bootstrap_servers=address,
        request_timeout_ms=1800,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username="probe",
        sasl_plain_password=password,
    )
    try:
        await client.bootstrap()
        return bool(client.cluster.brokers())
    finally:
        await client.close()


async def valkey(host: str) -> bool:
    async with Redis(host=host, socket_timeout=1) as client:
        pong = client.ping()
        return pong if isinstance(pong, bool) else await pong


async def storage(settings: Storage | None) -> bool:
    if settings is None:
        import os
        import urllib.request

        def master() -> bool:
            with urllib.request.urlopen(
                os.getenv(
                    "STORAGE_HEALTH_URL", "http://object-storage:9333/cluster/status"
                ),
                timeout=2,
            ) as response:
                return bool(response.status == 200)

        return await asyncio.to_thread(master)

    def check() -> bool:
        with closing(
            boto3.session.Session().client(
                "s3",
                endpoint_url=str(settings.storage_url),
                region_name="us-east-1",
                aws_access_key_id=settings.aws_access_key_id.get_secret_value(),
                aws_secret_access_key=settings.aws_secret_access_key.get_secret_value(),
                config=Config(
                    connect_timeout=1, read_timeout=1, retries={"max_attempts": 0}
                ),
            )
        ) as client:
            return bool(
                client.list_buckets()["ResponseMetadata"]["HTTPStatusCode"] == 200
            )

    return await asyncio.to_thread(check)
