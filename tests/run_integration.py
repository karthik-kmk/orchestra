"""Disposable Compose project with temporary data. Only smoke mode publishes loopback ports."""

import os
import sys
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
    "KAFKA_SCHEDULER_PASSWORD",
    "SCHEDULER_RPC_KEY",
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


ui = sys.argv[1:] == ["--ui"]
smoke = ui or sys.argv[1:] == ["--smoke"]
if smoke:
    env.update(
        API_PORT="18007",
        UI_PORT="15177",
        COMPOSE_PROJECT_NAME=project,
        COMPOSE_FILE=os.pathsep.join(["docker-compose.yml", "tests/compose.yml"]),
        SCHEDULER_REPLICAS="2",
    )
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
    if smoke:
        compose("run", "--rm", "--build", "provision-workers")
        compose(
            "up",
            "-d",
            "--build",
            "--wait",
            "--wait-timeout",
            "200",
            "--scale",
            "scheduler=2",
            "--scale",
            "worker=2",
            "api",
            "orchestrator",
            "scheduler",
            "worker",
            "frontend",
        )
        compose("logs", "scheduler")
        subprocess.run([sys.executable, "tests/smoke.py"], env=env, check=True)
        if ui:
            env.update(ADMIN_EMAIL="ui@example.com", ADMIN_PASSWORD=token_hex(24))
            compose(
                "exec",
                "-T",
                "-e",
                "ADMIN_EMAIL",
                "-e",
                "ADMIN_PASSWORD",
                "api",
                "/app/.venv/bin/python",
                "-m",
                "orchestra_api.bootstrap",
            )
            compose(
                "up", "-d", "--build", "--wait", "statistics-sum", "statistics-count"
            )
            subprocess.run(
                ["node", "frontend/e2e/smoke.mjs"],
                env={
                    **os.environ,
                    **{k: env[k] for k in ("ADMIN_EMAIL", "ADMIN_PASSWORD", "UI_PORT")},
                },
                check=True,
                timeout=480,
            )
        sys.exit(0)
    compose("build", "integration", "scheduler")
    compose("up", "-d", "--wait", "--scale", "scheduler=2", "scheduler")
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
                if line.strip() == "RESTART_STANDBY":
                    compose("start", "scheduler")
                    assert proc.stdin
                    proc.stdin.write("done\n")
                    proc.stdin.flush()
                if line.strip() == "KILL_LEADER":
                    addr = subprocess.check_output(
                        command(
                            "exec",
                            "-T",
                            "postgres",
                            "psql",
                            "-U",
                            "postgres",
                            "-d",
                            "orchestra_test",
                            "-Atc",
                            "select host(client_addr) from pg_stat_activity join pg_locks using(pid) where locktype='advisory' and objid=74190307 and granted",
                        ),
                        env=env,
                        text=True,
                    ).strip()
                    ids = subprocess.check_output(
                        command("ps", "-q", "scheduler"), env=env, text=True
                    ).split()
                    assert addr and len(ids) == 2
                    for cid in ids:
                        ips = subprocess.check_output(
                            [
                                "docker",
                                "inspect",
                                "--format",
                                "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}",
                                cid,
                            ],
                            text=True,
                        ).split()
                        if addr in ips:
                            print("kill", cid, "replicas", ids, flush=True)
                            subprocess.run(["docker", "kill", cid], check=True)
                            break
                    else:
                        raise AssertionError(addr)
                    assert proc.stdin
                    proc.stdin.write("done\n")
                    proc.stdin.flush()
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
    compose("--profile", "statistics", "down")
