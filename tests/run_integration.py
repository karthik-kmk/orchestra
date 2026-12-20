"""Start a unique disposable Compose project without host ports or persistent data."""

import os
from secrets import token_hex
import subprocess

project = "orchestra-test-" + token_hex(6)
env = dict(os.environ, POSTGRES_DB="orchestra_test", POSTGRES_USER="postgres")
for key in (
    "POSTGRES_PASSWORD",
    "API_PASSWORD",
    "MIGRATOR_PASSWORD",
    "SCHEDULER_PASSWORD",
    "ORCHESTRATOR_PASSWORD",
    "READONLY_PASSWORD",
    "JWT_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
):
    env[key] = token_hex(32)


def compose(*args: str) -> None:
    subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            project,
            "-f",
            "docker-compose.yml",
            "-f",
            "tests/compose.yml",
            *args,
        ],
        check=True,
        env=env,
    )


try:
    compose(
        "up",
        "-d",
        "--build",
        "--wait",
        "--wait-timeout",
        "90",
        "postgres",
        "valkey",
        "api-internal",
    )
    compose("exec", "-T", "postgres", "sh", "/docker-entrypoint-initdb.d/init.sh")
    for command in ("migrate", "validate", "migrate"):
        compose("run", "--rm", "flyway", command)
    compose("run", "--build", "--rm", "integration")
finally:
    compose("down")
