import asyncio
from importlib import import_module
from uuid import uuid4

import httpx
from orchestra_contracts.registry import (
    HeartbeatResponse,
    Object,
    RegistrationRequest,
    RegistrationResponse,
)

from .tasks import discovered


class RegistrationClient:
    def __init__(
        self,
        url: str,
        token: str,
        worker_name: str,
        modules: list[str],
        concurrency: int = 1,
    ):
        for module in modules:
            import_module(module)
        self.registration = RegistrationRequest(
            worker_name=worker_name,
            registration_id=uuid4(),
            tasks=discovered(modules),
            concurrency=concurrency,
        )
        self.http = httpx.AsyncClient(
            base_url=url.rstrip("/") + "/internal/v1/",
            headers={"Authorization": "Bearer " + token},
            timeout=httpx.Timeout(25, connect=3),
            trust_env=False,
        )

    async def post(self, path: str, data: Object) -> httpx.Response:
        for attempt in range(4):
            try:
                response = await self.http.post(path, json=data)
                if response.status_code != 503 or attempt == 3:
                    response.raise_for_status()
                    return response
            except httpx.TransportError:
                if attempt == 3:
                    raise
            await asyncio.sleep(0.5 * 2**attempt)
        raise RuntimeError("Registration unavailable")

    async def register(self) -> RegistrationResponse:
        result = await self.post(
            "workers/register", self.registration.model_dump(mode="json")
        )
        return RegistrationResponse.model_validate_json(result.content)

    async def heartbeat(self, active_attempts: int = 0) -> HeartbeatResponse:
        result = await self.post(
            f"worker-sessions/{self.registration.registration_id}/heartbeat",
            {"active_attempts": active_attempts},
        )
        return HeartbeatResponse.model_validate_json(result.content)

    async def disconnect(self) -> None:
        await self.post(
            f"worker-sessions/{self.registration.registration_id}/disconnect", {}
        )

    async def close(self) -> None:
        await self.http.aclose()
