"""Start a unique disposable Compose project without host ports or persistent data."""

import os
from secrets import token_hex
from uuid import uuid4
import subprocess

project = "orchestra-test-" + token_hex(6)
env = dict(os.environ, POSTGRES_DB="orchestra_test", POSTGRES_USER="postgres")
for credential in ("ENGINE_TOKEN", "STANDARD_TOKEN", "DEMO_TOKEN"):
    env[credential] = f"{uuid4()}.{token_hex(48)}"
for key in (
    "POSTGRES_PASSWORD",
    "API_PASSWORD",
    "MIGRATOR_PASSWORD",
    "SCHEDULER_PASSWORD",
    "ORCHESTRATOR_PASSWORD",
    "READONLY_PASSWORD",
    "KAFKA_API_PASSWORD",
    "KAFKA_ORCHESTRATOR_PASSWORD",
    "CLAIM_PROOF_KEY",
    "JWT_KEY",
    "KAFKA_NODE_PASSWORD",
    "KAFKA_PROVISION_PASSWORD",
    "KAFKA_PROBE_PASSWORD",
    "KAFKA_WORKER_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
):
    env[key] = token_hex(32)


def command(*args: str) -> list[str]:
    return [
        "docker",
        "compose",
        "-p",
        project,
        "-f",
        "docker-compose.yml",
        "-f",
        "tests/compose.yml",
        *args,
    ]


def compose(*args: str) -> None:
    subprocess.run(command(*args), check=True, env=env)


try:
    compose(
        "up",
        "-d",
        "--build",
        "--wait",
        "--wait-timeout",
        "180",
        "postgres",
        "valkey",
        "object-storage",
        "kafka",
        "api-internal",
    )
    compose("exec", "-T", "postgres", "sh", "/docker-entrypoint-initdb.d/init.sh")
    for action in ("migrate", "validate", "migrate"):
        compose("run", "--rm", "flyway", action)
    compose("build", "integration")
    compose("pause", "kafka")
    paused = True
    faults = set()
    try:
        with subprocess.Popen(
            command("run", "--rm", "-T", "-e", "TEST_INTERRUPTION=1", "integration"),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=env,
        ) as proc:
            assert proc.stdout
            for line in proc.stdout:
                for component in ("postgres", "object-storage", "kafka"):
                    for action in ("pause", "unpause"):
                        if line.strip() == f"FAULT {action} {component}":
                            compose(action, component)
                            if action == "pause":
                                faults.add(component)
                            else:
                                faults.discard(component)
                            assert proc.stdin
                            proc.stdin.write("done\n")
                            proc.stdin.flush()
                print(line, end="")
                if line.strip() == "PAUSE_BROKER":
                    compose("pause", "kafka")
                    paused = True
                    assert proc.stdin
                    proc.stdin.write("paused\n")
                    proc.stdin.flush()
                if line.strip() == "RESTORE_BROKER":
                    compose("unpause", "kafka")
                    paused = False
            if proc.wait() or paused:
                raise SystemExit("Integration verification failed")
    finally:
        for component in faults:
            compose("unpause", component)
        if paused:
            compose("unpause", "kafka")
finally:
    compose("down")
