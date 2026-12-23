from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import Response

from services.research.codex_analysis import latest_analysis
from services.research.price_data import REAL_PRICE_SOURCES, digest
from services.research.price_publication import RUN_ID, writer_active
from services.research.price_schedule import freshness

router = APIRouter(tags=["price-research"])
_LATEST = Path(__file__).resolve().parents[3] / "artifacts/price_research/latest.json"


@router.get("/research/price-only/latest")
def latest_price_research() -> dict:
    attempt_path = _LATEST.with_name("latest_attempt.json")
    attempt = None
    if attempt_path.exists():
        try:
            if attempt_path.is_symlink():
                raise ValueError("unsafe attempt file")
            attempt = json.loads(attempt_path.read_bytes())
            if not isinstance(attempt, dict) or attempt.get("status") not in {"collecting", "blocked", "completed_research"}:
                raise ValueError("invalid attempt status")
            if attempt.get("status") in {"collecting", "blocked"}:
                status = attempt["status"]
                if status == "collecting" and attempt.get("schema_version") == 2 and not writer_active(_LATEST.parent):
                    status = "interrupted"
                return {"status": status, "reason": attempt.get("reason"), "execution_allowed": False,
                        "selection": None, "backtest": None, "last_success_available": _LATEST.is_file()}
        except (ValueError, OSError, TypeError) as exc:
            raise HTTPException(status_code=503, detail="price research attempt status is invalid") from exc
    if not _LATEST.is_file() and not (attempt and attempt.get("schema_version") == 2):
        return {"status": "awaiting_real_data", "execution_allowed": False, "selection": None, "backtest": None}
    if _LATEST.is_symlink():
        raise HTTPException(status_code=503, detail="price research report integrity check failed")
    try:
        report_path = _LATEST
        if attempt and attempt.get("schema_version") == 2:
            run_id = attempt.get("run_id", "")
            if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
                raise ValueError("invalid research pointer")
            report_path = _LATEST.parent / "runs" / run_id / "report.json"
        if report_path.is_symlink() or report_path.parent.is_symlink():
            raise ValueError("unsafe research report")
        raw = report_path.read_bytes()
        if attempt and attempt.get("schema_version") == 2 and hashlib.sha256(raw).hexdigest() != attempt.get("report_sha256"):
            raise ValueError("research report bytes differ from publication pointer")
        result = json.loads(raw)
        if not isinstance(result, dict) or not isinstance(result.get("production_acceptance"), dict):
            raise ValueError("invalid research report structure")
        if (result.get("schema_version") != 1 or result.get("status") != "completed_research"
                or result.get("source_kind") not in REAL_PRICE_SOURCES or result.get("execution_allowed") is not False
                or result.get("production_acceptance", {}).get("passed") is not False):
            raise ValueError("ineligible research report")
        expected = "price_study_" + digest({key: value for key, value in result.items() if key != "run_id"})[:24]
        if result.get("run_id") != expected:
            raise ValueError("price research report fingerprint mismatch")
        if attempt and attempt.get("run_id") != result.get("run_id"):
            raise ValueError("latest report differs from latest completed attempt")
        timing = freshness(result["selection"]["data_date"], datetime.now(timezone.utc))
        if timing["status"] == "stale":
            return {"status": "stale", "run_id": result["run_id"], "freshness": timing,
                    "execution_allowed": False, "selection": None, "backtest": None,
                    "historical_report": result}
        return {**result, "freshness": timing}
    except (ValueError, OSError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=503, detail="price research report is invalid") from exc


@router.get("/research/price-only/analysis")
def price_codex_analysis() -> dict:
    study = latest_price_research()
    report = study.get("historical_report", study)
    if report.get("status") != "completed_research":
        return {"status": "awaiting_real_research", "research_status": study["status"], "execution_allowed": False}
    report = {key: value for key, value in report.items() if key != "freshness"}
    try:
        result = latest_analysis(_LATEST.parent, report)
        return {**result, "research_status": study["status"]}
    except (ValueError, OSError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=503, detail="Codex analysis integrity check failed") from exc


@router.get("/research/price-only/files/{filename}")
def price_research_file(filename: str) -> Response:
    if filename not in {"report.json", "report.md", "trades.csv", "equity.csv"}:
        raise HTTPException(status_code=404, detail="unknown research file")
    study = latest_price_research()
    report = study.get("historical_report", study)
    if report.get("status") != "completed_research":
        raise HTTPException(status_code=409, detail="no complete research run available")
    directory = _LATEST.parent / "runs" / report["run_id"]
    try:
        path = directory / filename
        manifest_path = directory / "manifest.json"
        if directory.is_symlink() or path.is_symlink() or manifest_path.is_symlink():
            raise ValueError("unsafe archive")
        raw = path.read_bytes()
        info = json.loads(manifest_path.read_bytes())[filename]
        if len(raw) != info["bytes"] or hashlib.sha256(raw).hexdigest() != info["sha256"]:
            raise ValueError("archive hash mismatch")
        return Response(content=raw, media_type="application/octet-stream",
                        headers={"Content-Disposition": f'attachment; filename="{filename}"'})
    except (ValueError, OSError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=503, detail="research archive integrity check failed") from exc
