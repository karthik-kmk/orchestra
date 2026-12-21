import asyncio
import os
from getpass import getpass
from orchestra_sdk import RegistrationClient


async def main() -> None:
    client = RegistrationClient(
        "http://api-internal:8000",
        os.getenv("WORKER_TOKEN") or getpass("Worker HTTP token: "),
        os.getenv("WORKER_NAME", "statistics-demo"),
        ["numbers_demo"],
    )
    registered = False
    try:
        response = await client.register()
        registered = True
        print(
            "Registration only. No task execution.",
            response.model_dump_json(),
            flush=True,
        )
        while True:
            await asyncio.sleep(response.heartbeat_interval_seconds)
            status = await client.heartbeat()
            print(status.desired_status, flush=True)
            if status.desired_status != "ONLINE":
                break
    finally:
        try:
            if registered:
                await client.disconnect()
        finally:
            await client.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
