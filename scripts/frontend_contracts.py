"""Generate frontend types without a running server or real credentials."""

import os
import json
from pathlib import Path
from secrets import token_hex
import subprocess
import shutil
from orchestra_api.main import create_app

for name in (
    "SCHEDULER_RPC_KEY",
    "JWT_KEY",
    "DB_PASSWORD",
    "DB_HOST",
    "CACHE_HOST",
    "KAFKA_SERVICE_PASSWORD",
    "KAFKA_PROBE_PASSWORD",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
):
    os.environ[name] = token_hex(32)
os.environ.update(KAFKA="kafka:9092", STORAGE_URL="http://storage:8333")
schema = create_app().openapi()
root = Path("frontend")
out = root / "src/types"
out.mkdir(exist_ok=True)
cmd = shutil.which("node")
assert cmd
subprocess.run(
    [
        cmd,
        str(root / "node_modules/openapi-typescript/bin/cli.js"),
        "-o",
        str(out / "api.d.ts"),
    ],
    input=json.dumps(schema),
    text=True,
    check=True,
)
