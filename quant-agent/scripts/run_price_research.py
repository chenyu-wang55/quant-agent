from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.ingestion.sec_facts import FreeDataError  # noqa: E402
from services.ingestion.twelve_prices import TwelvePriceClient, read_price_key  # noqa: E402
from services.ingestion.yahoo_prices import YahooPriceClient  # noqa: E402
from services.research.codex_analysis import analyze_research  # noqa: E402
from services.research.price_data import (  # noqa: E402
    REAL_PRICE_SOURCES,
    canonical,
    digest,
    load_price_dataset,
    save_price_dataset,
)  # noqa: E402
from services.research.price_only import PriceResearchConfig, run_price_study  # noqa: E402
from services.research.price_publication import (  # noqa: E402
    StudyAttempt,
    StudyBusy,
    study_writer,
)
from services.research.price_publication import (  # noqa: E402
    private_atomic_write as _private_atomic_write,
)
from services.research.price_schedule import current_config  # noqa: E402


def _report_markdown(report: dict) -> str:
    base = report["backtest"]
    lines = ["# 日频价格研究结果", "", f"数据截止：{report['selection']['data_date']}。策略：{report['config']['strategy']}。",
             "", "这是明确股票池的技术研究版本，存在股票池选择和幸存者偏差；不能用作完整指数策略或自动交易验收。",
             "", "| 指标 | 策略 | SPY 基准 |", "|---|---:|---:|"]
    for title, key in (("累计收益", "total_return"), ("年化收益（252交易日）", "annualized_return"),
                       ("最大回撤", "max_drawdown"), ("年化波动率", "annualized_volatility")):
        lines.append(f"| {title} | {base['strategy'][key]:.2%} | {base['benchmark'][key]:.2%} |")
    lines += ["", f"策略零无风险利率 Sharpe：{base['strategy']['sharpe_zero_risk_free']:.3f}。",
              f"模拟费用/滑点：${base['total_costs']:.2f}；卖出成交腿：{base['sell_legs']}，不是独立完整交易次数。",
              "", "## 最近一期候选", "", "| 标的 | 板块 | 规则分 | 63日超额动量 | 目标权重 |", "|---|---|---:|---:|---:|"]
    for row in report["selection"]["candidates"]:
        if row["target_weight"] > 0:
            lines.append(f"| {row['ticker']} | {row['sector']} | {row['rule_score']:.4f} | {row['relative_strength_63d']:.2%} | {row['target_weight']:.0%} |")
    if report["selection"]["selected_count"] == 0:
        lines.append("| 无合格候选 | 风险状态或趋势门槛未满足 | — | — | 0% |")
    lines += ["", f"现金权重：{report['selection']['cash_weight']:.0%}。所有候选只用于研究，不生成可执行订单。",
              "", "## 成本压力", "", "| 倍数 | 策略年化 | 策略回撤 |", "|---|---:|---:|"]
    for multiplier, result in report["cost_stress"].items():
        lines.append(f"| {multiplier}× | {result['strategy']['annualized_return']:.2%} | {result['strategy']['max_drawdown']:.2%} |")
    lines += ["", "详细分段、日净值、模拟成交和输入指纹保存在 report.json；方法和限制见 docs/price_research.md。", ""]
    return "\n".join(lines)


def _csv_bytes(rows: list[dict]) -> bytes:
    buffer = io.StringIO()
    if rows:
        writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return buffer.getvalue().encode()


def _execute(args: argparse.Namespace, attempt: StudyAttempt) -> dict:
    config_raw = args.config.read_bytes()
    config = PriceResearchConfig.model_validate_json(config_raw)
    now = datetime.now(timezone.utc)
    if args.current:
        cutoff = datetime.fromisoformat(args.as_of.replace("Z", "+00:00")) if args.as_of else now
        if cutoff.tzinfo is None or cutoff > now:
            raise FreeDataError("--as-of must be a zoned time no later than now")
        config = current_config(config, cutoff)
    if config.selection_at > now:
        raise FreeDataError("selection cutoff is in the future")
    config_hash = digest(config.model_dump(mode="json"))
    frozen = args.output_dir / "frozen" / f"{config_hash}.json"
    raw_config = canonical(config.model_dump(mode="json"))
    if frozen.exists() and frozen.read_bytes() != raw_config:
        raise FreeDataError("frozen price strategy config changed")
    if not frozen.exists():
        _private_atomic_write(frozen, raw_config)
    if args.dataset:
        dataset = load_price_dataset(args.dataset)
    else:
        raw_by_symbol = {}
        source_kind = "real_yahoo" if args.source == "yahoo" else "real_twelvedata"
        client_factory = (YahooPriceClient() if args.source == "yahoo" else
                          TwelvePriceClient(read_price_key(ROOT), quota_path=args.output_dir / "quota.sqlite"))
        with client_factory as client:
            for symbol in sorted(set(config.securities) | {config.benchmark}):
                raw_by_symbol[symbol] = client.daily(symbol, config.data_start, config.data_end)
                print(json.dumps({"phase": "collecting", "symbol": symbol, "completed": len(raw_by_symbol),
                                  "required": len(config.securities) + 1}), file=sys.stderr)
        _, dataset = save_price_dataset(raw_by_symbol, start=config.data_start, end=config.data_end,
                                       output_dir=args.output_dir / "datasets", source_kind=source_kind)
    if dataset.manifest["source_kind"] not in REAL_PRICE_SOURCES:
        raise FreeDataError("synthetic or demo sources cannot produce a real research report")
    report = run_price_study(dataset, config)
    if args.config.read_bytes() != config_raw:
        raise FreeDataError("price strategy config changed during collection or calculation")
    report_dir = attempt.publish(report, {
        "report.json": canonical(report), "report.md": _report_markdown(report).encode(),
        "trades.csv": _csv_bytes(report["backtest"]["trades"]),
        "equity.csv": _csv_bytes(report["backtest"]["equity_curve"]),
    })
    summary = {"status": report["status"], "report_path": str(report_dir / "report.md"),
            "run_id": report["run_id"], "dataset_fingerprint": report["dataset_fingerprint"],
            "selection_data_date": report["selection"]["data_date"],
            "selected_count": report["selection"]["selected_count"],
            "backtest_metrics": report["backtest"]["strategy"], "execution_allowed": False}
    if args.analyze:
        try:
            analysis = analyze_research(report, args.output_dir.resolve())
            summary.update(codex_analysis_status=analysis["status"], analysis_id=analysis["analysis_id"])
        except Exception as exc:
            summary.update(codex_analysis_status="analysis_blocked",
                           analysis_reason=str(exc) if isinstance(exc, FreeDataError) else type(exc).__name__)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Free daily research; frozen replay or publisher-aware current study")
    parser.add_argument("--config", type=Path, default=ROOT / "docs/manifests/price_research_v1.json")
    parser.add_argument("--source", choices=("yahoo", "twelve"), default="yahoo", help="free native daily source")
    parser.add_argument("--dataset", type=Path, help="reuse an immutable full dataset without network")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/price_research")
    parser.add_argument("--current", action="store_true", help="derive the most recent published session and freeze its config")
    parser.add_argument("--as-of", help="zoned cutoff for --current; defaults to now")
    parser.add_argument("--analyze", action="store_true", help="analyze the completed real study using local Codex login")
    args = parser.parse_args(argv)
    if args.as_of and not args.current:
        parser.error("--as-of requires --current")
    try:
        with study_writer(args.output_dir) as attempt:
            try:
                summary = _execute(args, attempt)
            except Exception as exc:
                reason = str(exc) if isinstance(exc, FreeDataError) else type(exc).__name__
                attempt.block(reason)
                print(json.dumps({"status": "blocked", "reason": reason, "execution_allowed": False}, ensure_ascii=False))
                return 2
            print(json.dumps(summary, indent=2))
            return 4 if summary.get("codex_analysis_status") == "analysis_blocked" else 0
    except StudyBusy as exc:
        print(json.dumps({"status": "busy", "reason": str(exc), "execution_allowed": False}))
        return 3
    except (ValueError, OSError) as exc:
        print(json.dumps({"status": "blocked", "reason": type(exc).__name__, "execution_allowed": False}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
