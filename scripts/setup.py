from pathlib import Path
from secrets import token_hex

root = Path(__file__).resolve().parents[1]
template = (root / ".env.example").read_text().splitlines()
settings = dict(line.split("=", 1) for line in template)
# Local development only. Runtime and migration passwords stay independent.
settings["POSTGRES_PASSWORD"] = settings["POSTGRES_USER"]
with (root / ".env").open("x", encoding="ascii") as env:
    for key, value in settings.items():
        print(f"{key}={value or token_hex(16)}", file=env)
