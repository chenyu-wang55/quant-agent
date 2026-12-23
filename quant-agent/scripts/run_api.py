"""Authenticated loopback API startup using the repository runtime and private config."""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LOCAL_FIELDS = {"QUANT_AGENT_ACCESS_PASSWORD", "QUANT_AGENT_AUTH_SIGNING_SECRET", "DATABASE_URL", "DATA_PROVIDER",
                "QUANT_AGENT_LOG_FILE", "QUANT_AGENT_LOG_LEVEL", "QUANT_AGENT_LOG_FORMAT",
                "QUANT_AGENT_COOKIE_SECURE"}


def local_settings(root: Path) -> dict[str, str]:
    path = root / ".env.local"
    if path.is_symlink():
        raise ValueError("private API configuration cannot be a symbolic link")
    values = {}
    if path.is_file():
        for line in path.read_text().splitlines():
            match = re.fullmatch(r"\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=\s*(.*?)\s*", line)
            if match and match[1] in LOCAL_FIELDS:
                values[match[1]] = match[2].strip().strip("\"'")
    for key in LOCAL_FIELDS:
        if os.getenv(key):
            values[key] = os.environ[key]
    if len(values.get("QUANT_AGENT_ACCESS_PASSWORD", "")) < 12:
        raise ValueError("configure QUANT_AGENT_ACCESS_PASSWORD in .env.local (at least 12 characters)")
    if len(values.get("QUANT_AGENT_AUTH_SIGNING_SECRET", "")) < 32:
        raise ValueError("configure QUANT_AGENT_AUTH_SIGNING_SECRET in .env.local (at least 32 characters)")
    values.setdefault("DATABASE_URL", "sqlite:///" + str(root / "quant_agent_v2.db"))
    values.setdefault("DATA_PROVIDER", "yfinance")
    values.setdefault("QUANT_AGENT_LOG_FORMAT", "json")
    values.setdefault("QUANT_AGENT_LOG_FILE", str(root / "artifacts/runtime/api.json.log"))
    # This launcher is restricted to plain HTTP on loopback. Preserve the
    # authentication module's HTTPS cookie default for all other deployments.
    values.setdefault("QUANT_AGENT_COOKIE_SECURE", "0")
    return values


def main() -> int:
    parser = argparse.ArgumentParser(description="Start the authenticated local quant API")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--check", action="store_true", help="validate startup settings without running services")
    args = parser.parse_args()
    try:
        for flag in ("QUANT_AGENT_DISABLE_AUTH", "QUANT_AGENT_TEST_MODE"):
            if os.getenv(flag, "").strip().lower() in {"1", "true", "yes", "on"}:
                raise ValueError(f"unset {flag} before starting the authenticated API")
        if Path(sys.prefix).resolve() != (ROOT / ".venv").resolve() or sys.version_info < (3, 11, 5):
            raise ValueError("run with the repository .venv/bin/python; bootstrap_runtime.py repairs migrated environments")
        if not 1 <= args.port <= 65535:
            raise ValueError("API port must be between 1 and 65535")
        values = local_settings(ROOT)
        if args.check:
            print(json.dumps({"status": "configured", "host": "127.0.0.1", "port": args.port,
                              "auth_configured": True, "project_environment": True}))
            return 0
        os.environ.update(values)
        import uvicorn
        uvicorn.run("apps.api.main:app", host="127.0.0.1", port=args.port)
        return 0
    except (ValueError, OSError) as exc:
        print(json.dumps({"status": "blocked", "reason": str(exc)}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
