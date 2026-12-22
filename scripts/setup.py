import argparse
from uuid import uuid4
from pathlib import Path
from secrets import token_hex

root = Path(__file__).resolve().parents[1]
template = (root / ".env.example").read_text().splitlines()
settings = dict(line.split("=", 1) for line in template)
# Local development only. Runtime and migration passwords stay independent.
settings["POSTGRES_PASSWORD"] = settings["POSTGRES_USER"]
parser = argparse.ArgumentParser()
parser.add_argument(
    "--extend",
    action="store_true",
    help="Append missing settings without changing existing lines",
)
args = parser.parse_args()
path = root / ".env"
existing = path.read_text() if args.extend and path.exists() else ""
keys = {line.partition("=")[0].strip() for line in existing.splitlines()}
with path.open("a" if args.extend else "x", encoding="ascii") as env:
    if existing and not existing.endswith("\n"):
        print(file=env)
    for key, value in settings.items():
        if key not in keys:
            if key in ("ENGINE_TOKEN", "STANDARD_TOKEN", "DEMO_TOKEN"):
                value = f"{uuid4()}.{token_hex(48)}"
            print(f"{key}={value or token_hex(32)}", file=env)
