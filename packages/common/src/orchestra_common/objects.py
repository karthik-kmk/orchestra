from .telemetry import storage
import asyncio
from hashlib import sha256
from contextlib import closing
from typing import Any
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from .config import Storage

BUCKET = "orchestra-artifacts"


def client(s: Storage) -> Any:
    return boto3.session.Session().client(
        "s3",
        endpoint_url=str(s.storage_url),
        region_name="us-east-1",
        aws_access_key_id=s.aws_access_key_id.get_secret_value(),
        aws_secret_access_key=s.aws_secret_access_key.get_secret_value(),
        config=Config(connect_timeout=2, read_timeout=5, retries={"max_attempts": 1}),
    )


async def upload(s: Storage, key: str, data: bytes, mime: str) -> None:
    def send() -> None:
        with closing(client(s)) as store:
            try:
                store.head_bucket(Bucket=BUCKET)
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                    raise
                try:
                    store.create_bucket(Bucket=BUCKET)
                except ClientError as error:
                    if error.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                        raise
            store.put_object(
                Bucket=BUCKET, Key=key, Body=data, ContentType=mime, IfNoneMatch="*"
            )

    with storage("upload"):
        await asyncio.to_thread(send)


async def read(s: Storage, key: str, size: int, checksum: str, mime: str) -> bytes:
    def fetch() -> bytes:
        with closing(client(s)) as store:
            try:
                response = store.get_object(Bucket=BUCKET, Key=key)
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                    raise ValueError("Missing artifact") from None
                raise
            with closing(response["Body"]) as stream:
                if response["ContentLength"] != size or response["ContentType"] != mime:
                    raise ValueError("Metadata mismatch")
                data: bytes = stream.read(size + 1)
                if len(data) != size or sha256(data).hexdigest() != checksum:
                    raise ValueError("Integrity mismatch")
                return data

    with storage("download"):
        return await asyncio.to_thread(fetch)
