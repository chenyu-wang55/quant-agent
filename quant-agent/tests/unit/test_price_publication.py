import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from scripts.run_price_research import main
from services.ingestion.sec_facts import FreeDataError
from services.research.price_data import canonical, digest
from services.research.price_publication import study_writer, writer_active
from services.research.price_schedule import current_config, latest_available_session


def report(day="2026-10-12"):
    value = {"schema_version": 1, "status": "completed_research", "source_kind": "real_twelvedata",
             "execution_allowed": False, "production_acceptance": {"passed": False},
             "selection": {"data_date": day, "candidates": [], "selected_count": 0}, "backtest": {}}
    value["run_id"] = "price_study_" + digest(value)[:24]
    return value


def files(value):
    return {"report.json": canonical(value), "report.md": b"synthetic contract fixture", "trades.csv": b"", "equity.csv": b""}


def endpoint(tmp_path, monkeypatch, now="2026-10-13T14:00:00+00:00"):
    from apps.api.routes import price_research

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(now).astimezone(tz or timezone.utc)

    monkeypatch.setattr(price_research, "_LATEST", tmp_path / "latest.json")
    monkeypatch.setattr(price_research, "datetime", Clock)
    return price_research.latest_price_research


def test_cli_contender_cannot_overwrite_active_attempt(tmp_path, capsys):
    with study_writer(tmp_path) as attempt:
        before = attempt.path.read_bytes()
        assert writer_active(tmp_path)
        assert main(["--output-dir", str(tmp_path)]) == 3
        assert json.loads(capsys.readouterr().out)["status"] == "busy"
        assert attempt.path.read_bytes() == before
    assert not writer_active(tmp_path)


def test_writer_lock_excludes_an_independent_process(tmp_path):
    child = """import sys
from pathlib import Path
from services.research.price_publication import study_writer,StudyBusy
try:
    with study_writer(Path(sys.argv[1])):
        raise SystemExit('unexpected lock acquisition')
except StudyBusy:
    print('busy')
"""
    with study_writer(tmp_path) as attempt:
        before = attempt.path.read_bytes()
        result = subprocess.run([sys.executable, "-c", child, str(tmp_path)], capture_output=True, text=True, timeout=15)
        assert result.returncode == 0 and result.stdout.strip() == "busy"
        assert attempt.path.read_bytes() == before


def test_process_termination_is_reported_as_interrupted(tmp_path, monkeypatch):
    child = """import sys,time
from pathlib import Path
from services.research.price_publication import study_writer
with study_writer(Path(sys.argv[1])):
    print('started',flush=True)
    time.sleep(30)
"""
    process = subprocess.Popen([sys.executable, "-c", child, str(tmp_path)], stdout=subprocess.PIPE, text=True)
    try:
        assert process.stdout is not None and process.stdout.readline().strip() == "started"
    finally:
        process.terminate()
        process.wait(timeout=5)
        if process.stdout:
            process.stdout.close()
    result = endpoint(tmp_path, monkeypatch)()
    assert result["status"] == "interrupted" and result["selection"] is None


def test_atomic_pointer_reads_complete_run_and_preserves_increasing_generation(tmp_path, monkeypatch):
    value = report()
    with study_writer(tmp_path) as attempt:
        run = attempt.publish(value, files(value))
    assert (run / "manifest.json").is_file()
    # The compatibility copy is not the source for a v2 completed pointer.
    (tmp_path / "latest.json").write_text("corrupt compatibility file")
    get = endpoint(tmp_path, monkeypatch)
    assert get()["run_id"] == value["run_id"] and get()["freshness"]["status"] == "current"
    (tmp_path / "latest.json").unlink()
    assert get()["run_id"] == value["run_id"]
    with study_writer(tmp_path) as attempt:
        assert attempt.state["generation"] == 2
        attempt.block("source unavailable")
    result = get()
    assert result["status"] == "blocked" and result["selection"] is None


def test_stale_report_is_available_as_history_without_current_candidates(tmp_path, monkeypatch):
    value = report("2026-10-09")
    with study_writer(tmp_path) as attempt:
        attempt.publish(value, files(value))
    result = endpoint(tmp_path, monkeypatch)()
    assert result["status"] == "stale" and result["selection"] is None and result["backtest"] is None
    assert result["historical_report"]["run_id"] == value["run_id"]
    assert result["freshness"]["required_data_date"] == "2026-10-12"


def test_incomplete_existing_run_is_not_published(tmp_path):
    value = report()
    run = tmp_path / "runs" / value["run_id"]
    run.mkdir(parents=True)
    (run / "report.json").write_bytes(canonical(value))
    with pytest.raises(FreeDataError, match="incomplete"):
        with study_writer(tmp_path) as attempt:
            attempt.publish(value, files(value))
    assert not (tmp_path / "latest.json").exists()
    assert json.loads((tmp_path / "latest_attempt.json").read_bytes())["status"] == "blocked"


@pytest.mark.parametrize("cutoff,expected", [
    ("2026-10-10T16:00:00+00:00", "2026-10-08"),  # Friday EOD is not published over the weekend.
    ("2026-10-12T04:00:00+00:00", "2026-10-09"),
    ("2026-01-19T15:00:00+00:00", "2026-01-15"),  # Monday exchange holiday.
    ("2026-01-20T05:00:00+00:00", "2026-01-16"),
    ("2026-12-22T15:00:00+00:00", "2026-12-21"),
])
def test_current_date_respects_publisher_midnight_weekends_and_holidays(cutoff, expected):
    assert latest_available_session(datetime.fromisoformat(cutoff)).isoformat() == expected


def test_current_config_freezes_published_day_and_keeps_original_research_windows():
    from services.research.price_only import PriceResearchConfig
    path = Path(__file__).resolve().parents[2] / "docs/manifests/price_research_v1.json"
    base = PriceResearchConfig.model_validate_json(path.read_bytes())
    now = datetime(2026, 12, 22, 15, tzinfo=timezone.utc)
    config = current_config(base, now)
    assert config.data_end.isoformat() == "2026-12-21"
    assert config.selection_at.isoformat() == "2026-12-22T05:00:00+00:00"
    assert config.securities == base.securities and config.backtest_end == base.backtest_end
    assert current_config(base, now.replace(hour=18)) == config
