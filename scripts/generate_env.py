#!/usr/bin/env python3
"""Generate a .env file from .env.example with fresh random passwords."""

import secrets
import string
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_EXAMPLE = ROOT_DIR / ".env.example"
ENV_FILE = ROOT_DIR / ".env"


def random_secret(length: int = 24) -> str:
    # Alphanumeric only to avoid URL-encoding issues in SQLAlchemy / HTTP URIs
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def main() -> None:
    if not ENV_EXAMPLE.exists():
        raise FileNotFoundError(f"Missing {ENV_EXAMPLE}")

    lines = ENV_EXAMPLE.read_text(encoding="utf-8").splitlines()
    out_lines = []
    for line in lines:
        if "=" in line and not line.lstrip().startswith("#"):
            key, val = line.split("=", 1)
            if val.strip() == "change_me":
                # NiFi single-user password requires >= 12 chars
                out_lines.append(f"{key}={random_secret(24)}")
                continue
        out_lines.append(line)

    ENV_FILE.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
    print(f"Generated {ENV_FILE} with random passwords.")


if __name__ == "__main__":
    main()
