"""Use the existing local Codex login to interpret an immutable real study."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.ingestion.sec_facts import FreeDataError  # noqa: E402
from services.research.codex_analysis import analyze_research  # noqa: E402
from services.research.price_publication import RUN_ID  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/price_research")
    parser.add_argument("--run-id", help="defaults to latest successful immutable run")
    parser.add_argument("--timeout", type=int, default=240)
    args = parser.parse_args(argv)
    try:
        run_id = args.run_id
        if not run_id:
            attempt = json.loads((args.output_dir / "latest_attempt.json").read_bytes())
            if attempt.get("status") != "completed_research":
                raise ValueError("latest study has not completed")
            run_id = attempt.get("run_id")
        if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id) or not 10 <= args.timeout <= 600:
            raise ValueError("invalid run id or timeout")
        path = args.output_dir / "runs" / run_id / "report.json"
        if path.is_symlink() or path.parent.is_symlink():
            raise ValueError("unsafe research path")
        result = analyze_research(json.loads(path.read_bytes()), args.output_dir.resolve(), timeout=args.timeout)
        print(json.dumps({k: result[k] for k in ("status", "analysis_id", "source_run_id", "execution_allowed")}, indent=2))
        print(args.output_dir / "analysis" / run_id / result["analysis_id"] / "analysis.md")
        return 0
    except Exception as exc:
        print(json.dumps({"status": "analysis_blocked",
                          "reason": str(exc) if isinstance(exc, FreeDataError) else type(exc).__name__,
                          "execution_allowed": False}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
