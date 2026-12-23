"""Synthetic subprocess and evidence validation; no model calls or market claims."""
import json
import sys

import pytest
from fastapi import HTTPException

from services.ingestion.sec_facts import FreeDataError
from services.research.codex_analysis import analyze_research, load_analysis, research_evidence, validate_analysis
from services.research.price_data import canonical, digest


def report():
    value = {"schema_version": 1, "source_kind": "real_yahoo", "status": "completed_research",
             "dataset_fingerprint": "synthetic-contract-test", "config": {}, "execution_allowed": False,
             "production_acceptance": {"passed": False}, "limitations": ["test_only"],
             "selection": {"candidates": [{"ticker": "AAPL", "target_weight": 0.1}]},
             "backtest": {"strategy": {"total_return": 0.1}, "trades": [{"secret": "excluded"}],
                          "equity_curve": [{"excluded": True}]}, "cost_stress": {}}
    value["run_id"] = "price_study_" + digest(value)[:24]
    return value


def body():
    finding = {"text_cn": "合成契约测试，不是实际分析。", "evidence_refs": ["/backtest/strategy/total_return"]}
    return {"summary_cn": "合成测试", "findings": [finding], "candidate_reviews": [{**finding, "ticker": "AAPL"}],
            "risks": [finding], "next_steps": [finding]}


def fake_cli(tmp_path, monkeypatch, *, tool=False, fail=False):
    path = tmp_path / "codex-stub"
    path.write_text(f"#!{sys.executable}\n" + '''import json,os,sys
from pathlib import Path
if '--version' in sys.argv:
    print('codex-cli synthetic-test');raise SystemExit(0)
if sys.argv[1:]==['login','status']:
    print('Logged in using ChatGPT');raise SystemExit(0)
assert 'OPENAI_API_KEY' not in os.environ and 'TWELVE_DATA_API_KEY' not in os.environ
assert '--ignore-user-config' in sys.argv and '--no-subagents' in sys.argv
assert sys.argv[sys.argv.index('--sandbox')+1]=='read-only'
assert 'shell_tool' in sys.argv and 'plugins' in sys.argv
prompt=sys.stdin.read()
assert 'synthetic-contract-test' in prompt and 'excluded' not in prompt
assert 'QUANT_AGENT_ACCESS_PASSWORD' not in prompt
''' + ("raise SystemExit(1)\n" if fail else "") +
                    f"Path(sys.argv[sys.argv.index('--output-last-message')+1]).write_text({json.dumps(json.dumps(body(), ensure_ascii=False))})\n" +
                    ("print(json.dumps({'type':'item.completed','item':{'type':'command_execution'}}))\n" if tool else "") +
                    "print(json.dumps({'type':'turn.completed','usage':{'input_tokens':1,'output_tokens':1}}))\n")
    path.chmod(0o700)
    monkeypatch.setattr("services.research.codex_analysis.find_codex", lambda: str(path))
    monkeypatch.setenv("OPENAI_API_KEY", "never-pass-this")
    monkeypatch.setenv("TWELVE_DATA_API_KEY", "never-pass-this-either")
    return path


def test_evidence_excludes_ledger_and_rejects_nonreal_or_mutated_report():
    value = report()
    evidence = research_evidence(value)
    assert "trades" not in evidence["backtest"] and "equity_curve" not in evidence["backtest"]
    value["dataset_fingerprint"] = "changed"
    with pytest.raises(FreeDataError):
        research_evidence(value)
    value = report()
    value["source_kind"] = "synthetic_test"
    value["run_id"] = "price_study_" + digest({k: v for k, v in value.items() if k != "run_id"})[:24]
    with pytest.raises(FreeDataError):
        research_evidence(value)


def test_analysis_rejects_nonexistent_references_and_unselected_tickers():
    evidence = research_evidence(report())
    assert validate_analysis(body(), evidence).candidate_reviews[0].ticker == "AAPL"
    invalid = body()
    invalid["findings"][0]["evidence_refs"] = ["/made_up_statistic"]
    with pytest.raises(FreeDataError, match="does not exist"):
        validate_analysis(invalid, evidence)
    invalid = body()
    invalid["candidate_reviews"][0]["ticker"] = "MSFT"
    with pytest.raises(FreeDataError, match="selected pool"):
        validate_analysis(invalid, evidence)


def test_subprocess_isolated_archive_replay_and_tamper_detection(tmp_path, monkeypatch):
    fake_cli(tmp_path, monkeypatch)
    root = tmp_path / "output"
    value = report()
    result = analyze_research(value, root, timeout=10)
    assert result["status"] == "completed_analysis" and result["execution_allowed"] is False
    assert analyze_research(value, root, timeout=10) == result
    directory = root / "analysis" / value["run_id"] / result["analysis_id"]
    assert (directory / "analysis.md").is_file()
    (directory / "evidence.json").write_bytes(b"{}")
    with pytest.raises(FreeDataError, match="integrity"):
        load_analysis(directory, value)


@pytest.mark.parametrize("tool,fail", [(True, False), (False, True)])
def test_failed_or_tool_using_codex_cannot_publish(tmp_path, monkeypatch, tool, fail):
    fake_cli(tmp_path, monkeypatch, tool=tool, fail=fail)
    with pytest.raises(FreeDataError):
        analyze_research(report(), tmp_path / "output", timeout=10)
    assert not list((tmp_path / "output").glob("analysis/*/codex_*/analysis.json"))


def test_analysis_endpoint_and_download_resolve_same_immutable_run(tmp_path, monkeypatch):
    from apps.api.routes import price_research
    from services.research.price_publication import study_writer
    value = report()
    value["selection"]["data_date"] = "2026-12-21"
    value["run_id"] = "price_study_" + digest({k: v for k, v in value.items() if k != "run_id"})[:24]
    with study_writer(tmp_path) as attempt:
        attempt.publish(value, {"report.json": canonical(value), "report.md": b"test",
                                "equity.csv": b"test", "trades.csv": b"test"})
    fake_cli(tmp_path, monkeypatch)
    analyze_research(value, tmp_path, timeout=10)
    monkeypatch.setattr(price_research, "_LATEST", tmp_path / "latest.json")
    monkeypatch.setattr(price_research, "freshness", lambda *a: {"status": "current"})
    assert price_research.price_codex_analysis()["source_run_id"] == value["run_id"]
    assert price_research.price_research_file("equity.csv").body == b"test"
    path = tmp_path / "runs" / value["run_id"] / "equity.csv"
    path.write_bytes(b"tampered")
    with pytest.raises(HTTPException) as exc:
        price_research.price_research_file("equity.csv")
    assert exc.value.status_code == 503


@pytest.mark.parametrize("model_fails,exit_code", [(False, 0), (True, 4)])
def test_combined_cli_keeps_completed_research_when_analysis_fails(tmp_path, monkeypatch, capsys, model_fails, exit_code):
    from types import SimpleNamespace

    from scripts import run_price_research

    value = report()
    value["selection"].update(data_date="2026-10-12", selected_count=1)
    value["backtest"].update(trades=[], equity_curve=[])
    value["run_id"] = "price_study_" + digest({k: v for k, v in value.items() if k != "run_id"})[:24]
    monkeypatch.setattr(run_price_research, "load_price_dataset", lambda p: SimpleNamespace(manifest={"source_kind": "real_yahoo"}))
    monkeypatch.setattr(run_price_research, "run_price_study", lambda *a: value)
    monkeypatch.setattr(run_price_research, "_report_markdown", lambda r: "synthetic test")

    def analyze(*args):
        if model_fails:
            raise FreeDataError("Codex service unavailable")
        return {"status": "completed_analysis", "analysis_id": "synthetic-test"}

    monkeypatch.setattr(run_price_research, "analyze_research", analyze)
    root = tmp_path / "output"
    assert run_price_research.main(["--dataset", "unused", "--output-dir", str(root), "--analyze"]) == exit_code
    assert json.loads((root / "latest_attempt.json").read_bytes())["status"] == "completed_research"
    assert json.loads(capsys.readouterr().out)["codex_analysis_status"] == ("analysis_blocked" if model_fails else "completed_analysis")
