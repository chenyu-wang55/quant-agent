"""Build auditable historical virtual trading and start/update a forward account."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.research.paper_runtime import (  # noqa: E402
    build_replays,
    initialize_forward,
    refresh_forward,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/price_research")
    parser.add_argument("--refresh", action="store_true", help="request fresh free prices for the prospective account")
    args = parser.parse_args()
    try:
        replay = build_replays(args.output_dir)
        forward = initialize_forward(args.output_dir)
        result = {"replay_id": replay["replay_id"], "cases": [{"label": r["label"], "sessions": r["sessions"],
                   "metrics": r["metrics"], "orders": len(r["orders"])} for r in replay["cases"]],
                  "forward_started_at": forward["started_at"], "execution_allowed": False}
        if args.refresh:
            result["refresh"] = refresh_forward(args.output_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"status": "blocked", "reason": type(exc).__name__, "execution_allowed": False}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
