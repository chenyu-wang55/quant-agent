"""Start the password-free loopback observer; no operational trading API is loaded."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--refresh-minutes", type=int, default=15, help="0 disables free-data refresh, not viewing")
    args = parser.parse_args()
    if (Path(sys.prefix).resolve() != (ROOT / ".venv").resolve() or not 1 <= args.port <= 65535
            or not 0 <= args.refresh_minutes <= 1440):
        parser.error("use repository .venv Python, a valid port, and refresh minutes 0–1440")
    os.environ["QUANT_OBSERVER_REFRESH_MINUTES"] = str(args.refresh_minutes)
    import uvicorn
    uvicorn.run("apps.observer.main:app", host="127.0.0.1", port=args.port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
