"""Private paper archives and a bounded free-data refresh cycle."""
from __future__ import annotations

import fcntl
import json
import os
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

from services.ingestion.sec_facts import FreeDataError
from services.ingestion.yahoo_prices import YahooPriceClient
from services.research.paper_simulation import advance_forward, historical_replay, new_account
from services.research.price_data import (
    REAL_PRICE_SOURCES,
    canonical,
    digest,
    load_price_dataset,
    next_session,
    save_price_dataset,
)
from services.research.price_only import PriceResearchConfig
from services.research.price_publication import private_atomic_write
from services.research.price_schedule import latest_available_session

ROOT = Path(__file__).resolve().parents[2] / "artifacts/price_research"


def read_checked(path: Path) -> dict:
    if path.is_symlink() or path.parent.is_symlink():
        raise FreeDataError("unsafe paper archive")
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict) or value.get("content_sha256") != digest({k: v for k, v in value.items() if k != "content_sha256"}):
        raise FreeDataError("paper archive content hash mismatch")
    if value.get("execution_allowed") is not False:
        raise FreeDataError("paper archive cannot authorize execution")
    return value


def write_checked(path: Path, value: dict) -> dict:
    result = {k: v for k, v in value.items() if k != "content_sha256"}
    result["content_sha256"] = digest(result)
    if path.is_symlink() or path.parent.is_symlink():
        raise FreeDataError("unsafe paper archive")
    if not path.exists() or path.read_bytes() != canonical(result):
        private_atomic_write(path, canonical(result))
    return result


@contextmanager
def paper_lock(root: Path):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(root / ".paper.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise FreeDataError("another paper refresh is running") from exc
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def study_input(root: Path):
    path = root / "latest.json"
    if path.is_symlink():
        raise FreeDataError("unsafe study pointer")
    report = json.loads(path.read_bytes())
    expected = "price_study_" + digest({k: v for k, v in report.items() if k != "run_id"})[:24]
    if (report.get("run_id") != expected or report.get("source_kind") not in REAL_PRICE_SOURCES
            or report.get("status") != "completed_research" or report.get("execution_allowed") is not False):
        raise FreeDataError("paper setup requires an intact completed real study")
    config = PriceResearchConfig.model_validate(report["config"])
    dataset = load_price_dataset(root / "datasets" / report["dataset_fingerprint"])
    return report, config, dataset


def build_replays(root: Path = ROOT) -> dict:
    with paper_lock(root / "paper"):
        report, config, dataset = study_input(root)
        end = min(config.data_end, date.fromisoformat(dataset.manifest["end"]))
        windows = [("2024", "2024 年历史模拟", date(2024, 1, 2), date(2024, 12, 31)),
                   ("2025", "2025 年历史模拟", date(2025, 1, 2), date(2025, 12, 31)),
                   ("2026", "2026 年历史模拟", date(2026, 1, 2), end),
                   ("after_freeze", "股票池冻结后回放", next_session(config.selected_on), end)]
        cases = []
        for key, label, start, finish in windows:
            finish = min(finish, end)
            if start > finish:
                continue
            replay = historical_replay(dataset, config, start, finish)
            stress = historical_replay(dataset, config, start, finish, cost_multiplier=2)
            replay.update(key=key, label=label, double_cost_metrics=stress["metrics"],
                          double_cost_total=stress["total_costs"])
            strategy, benchmark = replay["metrics"]["strategy"], replay["metrics"]["benchmark"]
            replay["evaluation"] = {"positive_return": strategy["total_return"] > 0,
                                    "beat_spy": strategy["total_return"] > benchmark["total_return"],
                                    "lower_drawdown": strategy["max_drawdown"] < benchmark["max_drawdown"],
                                    "excess_return": strategy["total_return"] - benchmark["total_return"]}
            cases.append(replay)
        result = {"schema_version": 1, "mode": "historical_replay", "strategy": config.strategy,
                  "source_run_id": report["run_id"], "dataset_fingerprint": dataset.fingerprint,
                  "config": config.model_dump(mode="json"), "cases": cases, "execution_allowed": False,
                  "conclusion_cn": "回放只用于比较收益、风险和成本，不能据此确认策略未来有效。股票池存在回溯选择和幸存者偏差。",
                  "limitations": ["historical_replay_is_not_forward_paper_evidence", "static_survivor_pool",
                                  "adjusted_economic_units_not_broker_shares", "fixed_costs_no_intraday_liquidity",
                                  "open_positions_marked_no_terminal_liquidation", "short_after_freeze_sample_not_validation"]}
        result["replay_id"] = "replay_" + digest(result)[:24]
        archive = root / "paper/replays" / (result["replay_id"] + ".json")
        sealed = write_checked(archive, result)
        write_checked(root / "paper/replay_latest.json", {"replay_id": result["replay_id"],
                                                         "archive_sha256": sealed["content_sha256"], "execution_allowed": False})
        return sealed


def initialize_forward(root: Path = ROOT, *, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    with paper_lock(root / "paper"):
        path = root / "paper/forward.json"
        if path.exists():
            return read_checked(path)
        _, config, _ = study_input(root)
        return write_checked(path, new_account(config, started_at=now))


def refresh_forward(root: Path = ROOT, *, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    with paper_lock(root / "paper"):
        path = root / "paper/forward.json"
        state = read_checked(path) if path.exists() else None
        if state is None:
            _, config, _ = study_input(root)
            state = write_checked(path, new_account(config, started_at=now))
        config = PriceResearchConfig.model_validate(state["config"])
        required = latest_available_session(now)
        status = {"started_at": now.isoformat(), "required_data_date": required.isoformat(),
                  "status": "collecting", "execution_allowed": False}
        status_path = root / "paper/refresh.json"
        write_checked(status_path, status)
        try:
            dataset_path = root / "paper/dataset_latest.json"
            dataset = None
            if dataset_path.exists():
                pointer = read_checked(dataset_path)
                if pointer["data_end"] == required.isoformat():
                    dataset = load_price_dataset(root / "datasets" / pointer["dataset_fingerprint"])
            if dataset is None:
                raw = {}
                with YahooPriceClient() as client:
                    for symbol in sorted(set(config.securities) | {config.benchmark}):
                        raw[symbol] = client.daily(symbol, config.data_start, required)
                        status["completed_symbols"] = len(raw)
                        write_checked(status_path, status)
                _, dataset = save_price_dataset(raw, start=config.data_start, end=required,
                                               output_dir=root / "datasets", source_kind="real_yahoo")
                write_checked(dataset_path, {"data_end": required.isoformat(), "dataset_fingerprint": dataset.fingerprint,
                                             "execution_allowed": False})
            updated = advance_forward(state, dataset, now)
            content_hash = digest({k: v for k, v in updated.items() if k != "content_sha256"})
            sealed = write_checked(root / "paper/forward_history" / (content_hash + ".json"), updated)
            write_checked(path, sealed)
            status.update(status="updated", data_date=required.isoformat(), finished_at=datetime.now(timezone.utc).isoformat())
        except Exception as exc:
            status.update(status="waiting_data", reason=str(exc) if isinstance(exc, FreeDataError) else type(exc).__name__,
                          finished_at=datetime.now(timezone.utc).isoformat())
        return write_checked(status_path, status)


def overview(root: Path = ROOT) -> dict:
    paper = root / "paper"
    replay = None
    if (paper / "replay_latest.json").exists():
        pointer = read_checked(paper / "replay_latest.json")
        replay_id = pointer["replay_id"]
        import re
        if not re.fullmatch(r"replay_[a-f0-9]{24}", replay_id):
            raise FreeDataError("unsafe replay ID")
        replay = read_checked(paper / "replays" / (replay_id + ".json"))
        if replay["content_sha256"] != pointer["archive_sha256"]:
            raise FreeDataError("paper replay differs from its pointer")
    forward = read_checked(paper / "forward.json") if (paper / "forward.json").exists() else None
    refresh = read_checked(paper / "refresh.json") if (paper / "refresh.json").exists() else None
    return {"schema_version": 1, "replays": replay, "forward": forward, "refresh": refresh,
            "execution_allowed": False, "read_only_observer": True}
