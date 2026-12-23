from __future__ import annotations

import hashlib
import math
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from domain.entities.models import (
    BacktestRunRequest,
    BacktestRunResult,
    Direction,
    Recommendation,
    ResearchRunRequest,
    RunType,
    build_strategy_config_snapshot,
)
from services.execution.market_calendar import xnys_session
from services.ingestion.daily_bar_time import close_published_at
from services.ranking.pipeline import ResearchPipeline
from services.research.backtest_execution import BacktestExecution, entry_sessions
from services.research.backtest_execution import OpenPosition as OpenPosition
from services.research.backtest_metrics import BacktestAcceptanceThresholds as BacktestAcceptanceThresholds
from services.research.backtest_metrics import BacktestMetrics


def _frequency_to_step_days(rebalance_frequency: str) -> int:
    return {"daily": 1, "weekly": 5, "biweekly": 10, "monthly": 21}[rebalance_frequency.strip().lower()]


def _trading_days(start: datetime, end: datetime) -> list[datetime]:
    current, end_utc = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    points = []
    while current <= end_utc:
        session = xnys_session(current.date())
        if session.holiday_name == "XNYS calendar unavailable":
            raise ValueError("backtest date outside XNYS calendar coverage")
        if session.is_trading_day:
            points.append(current)
        current += timedelta(days=1)
    return points


@dataclass
class PendingEntry:
    recommendation: Recommendation
    sector: str
    last_checked_at: datetime
    valid_sessions: frozenset[date]


class BacktestEngine(BacktestExecution, BacktestMetrics):
    """Daily portfolio events and valuations with independently scheduled research decisions."""

    def run(
        self,
        request: BacktestRunRequest,
        pipeline: ResearchPipeline,
        template_request: ResearchRunRequest,
    ) -> BacktestRunResult:
        scope = getattr(pipeline.provider, "input_session", nullcontext)
        with scope():
            return self._run(request, pipeline, template_request)

    def _run(
        self,
        request: BacktestRunRequest,
        pipeline: ResearchPipeline,
        template_request: ResearchRunRequest,
    ) -> BacktestRunResult:
        point_in_time_validation: dict[str, Any] | None = None
        validate_backtest_data = getattr(pipeline.provider, "validate_backtest_data", None)
        if callable(validate_backtest_data):
            point_in_time_validation = validate_backtest_data(
                request.start_date,
                request.end_date,
            )
        if not point_in_time_validation or point_in_time_validation.get("status") != "verified":
            raise ValueError("point-in-time validation must return status=verified")
        dataset_fingerprint = str(point_in_time_validation.get("dataset_fingerprint") or "")
        if len(dataset_fingerprint) != 64:
            raise ValueError("point-in-time validation report is missing a SHA-256 dataset_fingerprint")
        backtest_template_request = template_request.model_copy(
            update={
                "run_type": RunType.BACKTEST_EVALUATION,
                "publication": template_request.publication.model_copy(update={"top_n": request.top_n}),
            }
        )
        strategy_config = build_strategy_config_snapshot(backtest_template_request)
        trading_days = _trading_days(request.start_date, request.end_date)
        if len(trading_days) < 2:
            raise ValueError("backtest needs at least two exchange sessions")
        step = _frequency_to_step_days(request.rebalance_frequency)
        config_payload = "daily-equity-v2|" + request.model_dump_json() + backtest_template_request.model_dump_json()
        config_hash = hashlib.sha256((config_payload + dataset_fingerprint).encode()).hexdigest()[:24]
        run_id = f"bt_{config_hash[:16]}"
        cash = float(request.initial_cash)
        positions: dict[str, OpenPosition] = {}
        pending: list[PendingEntry] = []
        trades: list[dict[str, Any]] = []
        equity_curve: list[dict[str, Any]] = [{"timestamp": request.start_date.astimezone(timezone.utc).isoformat(),
                                            "equity": cash, "cash": cash, "gross_exposure": 0.0,
                                            "gross_market_value": 0.0}]
        recommendation_count = opened_count = partial_fill_count = gap_fill_count = corporate_action_count = 0
        total_fees = total_slippage = total_trade_notional = 0.0
        max_gross_exposure = max_position_exposure = max_sector_exposure = 0.0

        def exposure(marks: dict[str, float]) -> None:
            nonlocal max_gross_exposure, max_position_exposure, max_sector_exposure
            values = {ticker: position.qty * marks[ticker] for ticker, position in positions.items()}
            equity = cash + sum(values.values())
            if not math.isfinite(equity) or equity <= 0 or cash < -1e-6:
                raise ValueError("backtest cash/equity invariant failed")
            sectors: dict[str, float] = {}
            for ticker, value in values.items():
                sector = positions[ticker].sector
                sectors[sector] = sectors.get(sector, 0) + value
            max_gross_exposure = max(max_gross_exposure, sum(values.values()) / equity)
            max_position_exposure = max(max_position_exposure, max(values.values(), default=0) / equity)
            max_sector_exposure = max(max_sector_exposure, max(sectors.values(), default=0) / equity)

        for index, point in enumerate(trading_days):
            # Credit overnight holders once, before sizing resting orders. Exit
            # proceeds from this bar are not available to its earlier entries.
            for ticker, position in positions.items():
                for bar in self._bars_between(pipeline, ticker, position.last_processed_at, point):
                    credit, actions = self._apply_actions(position, bar)
                    cash += credit
                    corporate_action_count += actions
            opening_marks = self._marks(positions, pipeline, point, opening=True)
            still_pending: list[PendingEntry] = []
            for order in pending:
                recommendation = order.recommendation
                ticker = recommendation.ticker.upper()
                if ticker in positions:
                    continue
                entry = self._find_entry(recommendation=recommendation, pipeline=pipeline,
                                         point=order.last_checked_at, trading_days=request.entry_valid_trading_days,
                                         through=point, valid_sessions=order.valid_sessions)
                order.last_checked_at = point
                if entry is None:
                    if point < close_published_at(max(order.valid_sessions)):
                        still_pending.append(order)
                    continue
                bar, raw_fill, gap_fill = entry
                fill_price = raw_fill * (1 + request.slippage_bps / 10_000)
                gross = sum(position.qty * opening_marks[name] for name, position in positions.items())
                sector_gross = sum(position.qty * opening_marks[name] for name, position in positions.items()
                                   if position.sector == order.sector)
                equity = cash + gross
                fee_rate = request.transaction_cost_bps / 10_000
                # Include the fee's reduction of equity in allocation caps.
                max_notional = min(
                    equity * request.max_position_pct / (1 + request.max_position_pct * fee_rate),
                    max(0, equity * request.max_gross_exposure_pct - gross) / (1 + request.max_gross_exposure_pct * fee_rate),
                    max(0, equity * request.max_sector_exposure_pct - sector_gross) / (1 + request.max_sector_exposure_pct * fee_rate),
                    cash / (1 + fee_rate),
                )
                if max_notional <= 0 or fill_price <= 0:
                    continue
                target_qty = max_notional / fill_price
                fill_qty = min(target_qty, max(0, bar.volume * request.max_volume_participation))
                if fill_qty <= 0:
                    continue
                partial_fill_count += int(fill_qty + 1e-12 < target_qty)
                gap_fill_count += int(gap_fill)
                notional = fill_qty * fill_price
                fee = notional * fee_rate
                slippage = fill_qty * max(0, fill_price - raw_fill)
                cash -= notional + fee
                total_fees += fee
                total_slippage += slippage
                total_trade_notional += notional
                positions[ticker] = OpenPosition(
                    ticker=ticker, qty=fill_qty, entry_price=fill_price, entry_at=bar.timestamp.astimezone(timezone.utc),
                    stop_loss=recommendation.stop_loss, tp1=recommendation.tp1, tp2=recommendation.tp2,
                    confidence=recommendation.confidence, recommendation_id=recommendation.id,
                    source_snapshot_id=recommendation.source_snapshot_id, last_processed_at=bar.timestamp.astimezone(timezone.utc),
                    sector=order.sector, entry_fee=fee, entry_session_pending=True,
                    entry_at_open=abs(raw_fill - bar.open) < 1e-10,
                )
                opening_marks[ticker] = fill_price
                trades.append({"side": "buy", "ticker": ticker, "qty": fill_qty,
                               "entry_at": bar.timestamp.astimezone(timezone.utc).isoformat(),
                               "decision_at": recommendation.generated_at.isoformat(),
                               "entry_price": fill_price, "raw_price": raw_fill, "fee": fee,
                               "slippage": slippage, "gap_fill": gap_fill, "confidence": recommendation.confidence,
                               "recommendation_id": recommendation.id, "source_snapshot_id": recommendation.source_snapshot_id})
                opened_count += 1
                exposure(opening_marks)
            pending = still_pending
            exposure(opening_marks)
            cash, exits, stats = self._advance_positions(positions=positions, cash=cash, pipeline=pipeline,
                                                        through=point, request=request,
                                                        force_liquidation=index == len(trading_days) - 1)
            trades.extend(exits)
            total_fees += stats["fees"]
            total_slippage += stats["slippage"]
            total_trade_notional += stats["notional"]
            partial_fill_count += int(stats["partial_fills"])
            gap_fill_count += int(stats["gap_fills"])
            corporate_action_count += int(stats["corporate_actions"])
            marks = self._marks(positions, pipeline, point)
            exposure(marks)
            equity, gross = self._portfolio_value(cash, positions, pipeline, point)
            row = {"timestamp": point.isoformat(), "equity": equity, "cash": cash,
                   "gross_exposure": gross / equity, "gross_market_value": gross}
            if equity_curve[-1]["timestamp"] == row["timestamp"]:
                equity_curve[-1] = row
            else:
                equity_curve.append(row)
            if index % step == 0 and index < len(trading_days) - 1:
                output = pipeline.run(backtest_template_request.model_copy(update={
                    "as_of": point, "source_snapshot_id": f"backtest:{config_hash}:{point.date().isoformat()}"}))
                recommendations = output.result.recommendations
                recommendation_count += len(recommendations)
                sectors = {item.ticker.upper(): item.sector or "Unknown"
                           for item in pipeline.provider.get_universe(template_request.universe, point)}
                pending = [PendingEntry(rec, sectors.get(rec.ticker.upper(), "Unknown"), point,
                                        entry_sessions(rec.generated_at, request.entry_valid_trading_days))
                           for rec in recommendations if rec.direction == Direction.BUY and rec.ticker.upper() not in positions]

        returns = self._equity_returns(equity_curve)
        benchmark_returns = self._benchmark_returns(
            pipeline, request.benchmark, [datetime.fromisoformat(str(point["timestamp"])) for point in equity_curve]
        )
        metrics = self._metrics(
            returns=returns,
            benchmark_returns=benchmark_returns,
            periods_per_year=252.0,
        )
        final_equity = float(equity_curve[-1]["equity"] if equity_curve else request.initial_cash)
        avg_equity = (
            sum(float(point["equity"]) for point in equity_curve) / len(equity_curve)
            if equity_curve
            else request.initial_cash
        )
        closed_trades = [trade for trade in trades if trade.get("side") == "sell"]
        metrics.update(
            {
                "periods": float(len(returns)),
                "valuation_sessions": float(len(trading_days)),
                "recommendation_count": float(recommendation_count),
                "traded_count": float(opened_count),
                "closed_trade_count": float(len(closed_trades)),
                "fill_rate": round(opened_count / recommendation_count if recommendation_count else 0.0, 6),
                "final_equity": round(final_equity, 6),
                "total_return": round(final_equity / request.initial_cash - 1.0, 6),
                "turnover": round(total_trade_notional / max(avg_equity, 0.01), 6),
                "total_fees": round(total_fees, 6),
                "total_slippage": round(total_slippage, 6),
                "partial_fill_count": float(partial_fill_count),
                "gap_fill_count": float(gap_fill_count),
                "corporate_action_count": float(corporate_action_count),
                "max_gross_exposure": round(max_gross_exposure, 6),
                "max_position_exposure": round(max_position_exposure, 6),
                "max_sector_exposure": round(max_sector_exposure, 6),
                "ending_open_position_count": float(len(positions)),
            }
        )

        segments = self._segment_metrics(
            returns,
            benchmark_returns,
            closed_trades,
            equity_curve,
            request.train_fraction,
            request.validation_fraction,
            252.0,
        )
        calibration = self._confidence_calibration(closed_trades, request.confidence_bins)
        market_regimes = self._market_regime_metrics(
            returns,
            benchmark_returns,
            252.0,
        )
        acceptance = self._acceptance(
            segments=segments,
            metrics=metrics,
            thresholds=BacktestAcceptanceThresholds(),
        )
        return BacktestRunResult(
            run_id=run_id,
            created_at=datetime.now(timezone.utc),
            config_hash=config_hash,
            strategy_config_id=strategy_config.strategy_config_id,
            dataset_fingerprint=dataset_fingerprint,
            metrics=metrics,
            notes=(
                "Point-in-time event-driven portfolio backtest using XNYS sessions, cash and "
                "overlapping positions, volume-limited fills, gap-aware exits, bilateral fees, "
                "slippage, dividends and split adjustments."
            ),
            segments=segments,
            calibration=calibration,
            market_regimes=market_regimes,
            acceptance=acceptance,
            equity_curve=equity_curve,
            trades=trades,
            assumptions={
                "calendar": "XNYS",
                "engine_version": "daily-equity-v2",
                "valuation_frequency": "daily",
                "trade_timestamps": "daily_bar_observation_times_not_intraday_fill_times",
                "entry_order": "lower_zone_buy_trigger_with_open_gap_fills",
                "entry_orders_expire_at_next_rebalance": True,
                "same_session_entry_exit_ambiguity": "stop_first_conservative",
                "residual_exit_order": "market_at_next_available_open",
                "terminal_liquidation_ignores_volume_cap": True,
                "same_bar_stop_target_priority": "stop_first_conservative",
                "transaction_cost_bps_each_side": request.transaction_cost_bps,
                "slippage_bps_each_side": request.slippage_bps,
                "max_volume_participation": request.max_volume_participation,
                "point_in_time_data_required": True,
                "survivorship_bias_control": "provider must supply dated constituent membership",
                "point_in_time_validation": point_in_time_validation,
            },
        )
