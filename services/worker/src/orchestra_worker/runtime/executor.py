import asyncio
import sys
import json
import os
from importlib import import_module
import httpx
from orchestra_sdk import lookup
from orchestra_sdk.runner import invoke, ContractError, RetryableError
from orchestra_contracts.registry import Object, canonical, bounded
from .context import Context


async def execute(
    values: Object, client: httpx.AsyncClient, stop: asyncio.Event
) -> Object:
    entry = lookup(values["name"], values["version"])
    ctx = Context(values, client, stop)
    ctx.logger.info("Attempt started")
    result: Object = {}
    try:
        output = await invoke(entry, values["inputs"], ctx)
        bounded(output)
        if len(canonical(output)) > values["limit"]:
            raise ContractError
        result.update(
            output=output,
            artifacts=[item.model_dump(mode="json") for item in ctx.files.uploads],
        )
    except ContractError:
        result["failure"] = "VALIDATION"
    except (RetryableError, httpx.TransportError):
        result["failure"] = "RETRYABLE"
    except TimeoutError:
        result["failure"] = "TIMEOUT"
    except Exception:
        result["failure"] = "NON_RETRYABLE"
    ctx.logger.info("Attempt failed" if "failure" in result else "Attempt finished")
    return result | {"logs": ctx.logs}


async def isolated(values: Object, token: str, url: str) -> Object:
    from orchestra_common.telemetry import carrier

    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "orchestra_worker.runtime.executor",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env={
            k: v
            for k, v in os.environ.items()
            if k not in ("WORKER_TOKEN", "KAFKA_PROBE_PASSWORD")
        },
    )
    try:
        raw, _ = await process.communicate(canonical([values, token, url, carrier()]))
        if process.returncode or len(raw) > 600000:
            return {"failure": "INFRASTRUCTURE"}
        result: Object = json.loads(raw)
        return result
    finally:
        if process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(process.wait(), 1)
            except TimeoutError:
                process.kill()
                await process.wait()


async def child() -> None:
    if sys.platform.startswith("linux"):
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (512 * 1024**2, 512 * 1024**2))
    values, token, url, trace_headers = json.load(sys.stdin.buffer)
    stream = sys.stdout.buffer
    sys.stdout = sys.stderr
    import_module(values["module"])
    async with httpx.AsyncClient(
        base_url=url,
        headers={"Authorization": "Bearer " + token, **trace_headers},
        trust_env=False,
    ) as client:
        result = await execute(values, client, asyncio.Event())
    stream.write(canonical(result))


if __name__ == "__main__":
    asyncio.run(child())
