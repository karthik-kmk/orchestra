from datetime import UTC, datetime
from uuid import UUID
from typing import cast
from orchestra_contracts.attempts import Level
import asyncio
import logging
import mimetypes
import httpx
from orchestra_contracts.events import ArtifactUpload
from orchestra_contracts.attempts import LogEntry, MAX_ARTIFACT
from orchestra_contracts.registry import Object
from orchestra_sdk.tasks import Artifacts
from orchestra_sdk.runner import RetryableError


class Buffer(logging.Handler):
    def __init__(self, entries: list[Object]):
        super().__init__()
        self.entries = entries

    def emit(self, record: logging.LogRecord) -> None:
        if len(self.entries) >= 100:
            return
        self.entries.append(
            LogEntry(
                sequence_number=str(len(self.entries)),
                level=cast(Level, record.levelname),
                message=record.getMessage()[:1024],
                emitted_at=datetime.now(UTC),
            ).model_dump(mode="json")
        )


class Files:
    def __init__(self, client: httpx.AsyncClient, path: str, params: dict[str, str]):
        self.client = client
        self.path = path
        self.params = params
        self.uploads: list[ArtifactUpload] = []

    async def upload(self, name: str, content: bytes) -> str:
        if len(content) > MAX_ARTIFACT or len(self.uploads) >= 4:
            raise ValueError
        mime = (
            "text/csv"
            if name.endswith(".csv")
            else mimetypes.guess_type(name)[0] or "application/octet-stream"
        )
        response = await self.client.post(
            self.path,
            params=self.params,
            content=content,
            headers={"Content-Type": mime},
            timeout=10,
        )
        if response.status_code >= 500:
            raise RetryableError
        response.raise_for_status()
        item = ArtifactUpload.model_validate_json(response.content)
        self.uploads.append(item)
        return item.model_dump_json(exclude={"object_key"})

    async def read(self, artifact_id: UUID) -> bytes:
        response = await self.client.get(
            f"{self.path}/{artifact_id}", params=self.params, timeout=10
        )
        if response.status_code >= 500:
            raise RetryableError
        response.raise_for_status()
        if len(response.content) > MAX_ARTIFACT:
            raise ValueError
        return response.content


class Context:
    def __init__(self, values: Object, client: httpx.AsyncClient, stop: asyncio.Event):
        self.organization_id: UUID = UUID(values["organization_id"])
        self.workflow_execution_id: UUID = UUID(values["workflow_execution_id"])
        self.task_execution_id: UUID = UUID(values["task_execution_id"])
        self.attempt_id: UUID = UUID(values["attempt_id"])
        self.attempt_number: int = values["attempt_number"]
        self.idempotency_key: str = values["idempotency_key"]
        self.fencing_token: str = values["fencing_token"]
        self.stop = stop
        self.logs: list[Object] = []
        self.logger = logging.Logger("task", logging.DEBUG)
        self.logger.addHandler(Buffer(self.logs))
        self.files = Files(
            client,
            f"{self.attempt_id}/artifacts",
            dict(
                worker_session_id=values["worker_session_id"],
                fencing_token=self.fencing_token,
            ),
        )
        self.artifacts: Artifacts = self.files

    def cancelled(self) -> bool:
        return self.stop.is_set()
