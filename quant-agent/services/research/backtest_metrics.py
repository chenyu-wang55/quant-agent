from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from services.ranking.pipeline import ResearchPipeline


def _std(values: list[float]) -> float:
    if len(values) < 2:
        return 0.0
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / (len(values) - 1))


def _max_drawdown(returns: list[float]) -> float:
    equity = 1.0
    peak = 1.0
    maximum = 0.0
    for value in returns:
        equity *= 1.0 + value
        peak = max(peak, equity)
        if peak > 0:
            maximum = max(maximum, (peak - equity) / peak)
    return maximum


def _annualized_return(returns: list[float], periods_per_year: float) -> float:
    if not returns or periods_per_year <= 0:
        return 0.0
    equity = math.prod(1.0 + value for value in returns)
    if equity <= 0:
        return -1.0
    return equity ** (periods_per_year / len(returns)) - 1.0



@dataclass(frozen=True)
class BacktestAcceptanceThresholds:
    min_out_of_sample_trades: int = 100
    max_out_of_sample_drawdown: float = 0.15
    min_out_of_sample_profit_factor: float = 1.20
    min_out_of_sample_sharpe: float = 0.80
    max_position_exposure: float = 0.10
    max_sector_exposure: float = 0.30
    min_out_of_sample_payoff_ratio: float = 1.50
    min_out_of_sample_expectancy_after_cost: float = 0.0



class BacktestMetrics:
    """Daily equity and sell-leg metrics shared by the portfolio simulation."""

    @staticmethod
    def _equity_returns(equity_curve: list[dict[str, Any]]) -> list[float]:
        values = [float(point["equity"]) for point in equity_curve]
        return [values[index] / max(values[index - 1], 0.01) - 1.0 for index in range(1, len(values))]


    def _benchmark_returns(
        self,
        pipeline: ResearchPipeline,
        benchmark: str,
        points: list[datetime],
    ) -> list[float]:
        prices: list[float] = []
        for point in points:
            bars = pipeline.provider.get_benchmark_bars(benchmark, point, lookback_days=5)
            eligible = [bar for bar in bars if bar.timestamp.astimezone(timezone.utc) <= point]
            if not eligible:
                raise ValueError("benchmark is missing a valuation observation")
            bar = eligible[-1]
            price = float(bar.adjusted_close or bar.close)
            if not math.isfinite(price) or price <= 0:
                raise ValueError("invalid benchmark valuation price")
            prices.append(price)
        return [prices[index] / max(prices[index - 1], 0.01) - 1.0 for index in range(1, len(prices))]


    @staticmethod
    def _metrics(
        *,
        returns: list[float],
        benchmark_returns: list[float],
        periods_per_year: float,
    ) -> dict[str, float]:
        average = sum(returns) / len(returns) if returns else 0.0
        volatility = _std(returns)
        benchmark_average = sum(benchmark_returns) / len(benchmark_returns) if benchmark_returns else 0.0
        annualized = _annualized_return(returns, periods_per_year)
        benchmark_annualized = _annualized_return(benchmark_returns, periods_per_year)
        excess = [value - benchmark for value, benchmark in zip(returns, benchmark_returns)]
        excess_volatility = _std(excess)
        return {
            "avg_period_return": round(average, 6),
            "avg_period_benchmark_return": round(benchmark_average, 6),
            "hit_rate": round(sum(value > 0 for value in returns) / len(returns) if returns else 0.0, 6),
            "volatility": round(volatility, 6),
            "sharpe": round(
                average / volatility * math.sqrt(periods_per_year) if volatility else 0.0,
                6,
            ),
            "annualized_return": round(annualized, 6),
            "annualized_benchmark_return": round(benchmark_annualized, 6),
            "alpha_annualized": round(annualized - benchmark_annualized, 6),
            "information_ratio": round(
                (sum(excess) / len(excess)) / excess_volatility * math.sqrt(periods_per_year)
                if excess and excess_volatility
                else 0.0,
                6,
            ),
            "max_drawdown": round(_max_drawdown(returns), 6),
            "benchmark_max_drawdown": round(_max_drawdown(benchmark_returns), 6),
        }


    def _segment_metrics(
        self,
        returns: list[float],
        benchmark_returns: list[float],
        trades: list[dict[str, Any]],
        equity_curve: list[dict[str, Any]],
        train_fraction: float,
        validation_fraction: float,
        periods_per_year: float,
    ) -> dict[str, dict[str, Any]]:
        train_end = int(len(returns) * train_fraction)
        validation_end = train_end + int(len(returns) * validation_fraction)
        ranges = {
            "train": (0, train_end),
            "validation": (train_end, validation_end),
            "out_of_sample": (validation_end, len(returns)),
        }
        result: dict[str, dict[str, Any]] = {}
        for name, (start, end) in ranges.items():
            values = returns[start:end]
            benchmarks = benchmark_returns[start:end]
            metrics: dict[str, Any] = self._metrics(
                returns=values,
                benchmark_returns=benchmarks,
                periods_per_year=periods_per_year,
            )
            metrics["periods"] = len(values)
            start_at = self._curve_timestamp(equity_curve, start)
            end_at = self._curve_timestamp(equity_curve, end)
            segment_trades = [
                trade
                for trade in trades
                if self._timestamp_in_segment(trade.get("exit_at"), start_at, end_at, start == 0)
            ]
            metrics.update(self._trade_metrics(segment_trades))
            metrics["start_at"] = start_at.isoformat() if start_at else None
            metrics["end_at"] = end_at.isoformat() if end_at else None
            result[name] = metrics
        return result


    @staticmethod
    def _curve_timestamp(equity_curve: list[dict[str, Any]], index: int) -> datetime | None:
        if not equity_curve:
            return None
        bounded = min(max(index, 0), len(equity_curve) - 1)
        value = datetime.fromisoformat(str(equity_curve[bounded]["timestamp"]))
        return value.astimezone(timezone.utc)


    @staticmethod
    def _timestamp_in_segment(
        value: Any,
        start_at: datetime | None,
        end_at: datetime | None,
        include_start: bool,
    ) -> bool:
        if not value or start_at is None or end_at is None:
            return False
        timestamp = datetime.fromisoformat(str(value)).astimezone(timezone.utc)
        lower = timestamp >= start_at if include_start else timestamp > start_at
        return lower and timestamp <= end_at


    @staticmethod
    def _trade_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
        pnls = [float(trade.get("realized_pnl") or 0.0) for trade in trades]
        returns = [float(trade.get("realized_return") or 0.0) for trade in trades]
        wins = [value for value in pnls if value > 0]
        losses = [value for value in pnls if value < 0]
        gross_profit = sum(wins)
        gross_loss = abs(sum(losses))
        average_win = sum(wins) / len(wins) if wins else 0.0
        average_loss = abs(sum(losses) / len(losses)) if losses else 0.0
        profit_factor = gross_profit / gross_loss if gross_loss else None
        payoff_ratio = average_win / average_loss if average_loss else None
        return {
            "trade_count": len(trades),
            "win_rate": round(len(wins) / len(pnls), 6) if pnls else 0.0,
            "gross_profit": round(gross_profit, 6),
            "gross_loss": round(gross_loss, 6),
            "profit_factor": round(profit_factor, 6) if profit_factor is not None else None,
            "profit_factor_infinite": bool(gross_profit > 0 and gross_loss == 0),
            "payoff_ratio": round(payoff_ratio, 6) if payoff_ratio is not None else None,
            "payoff_ratio_infinite": bool(average_win > 0 and average_loss == 0),
            "expectancy_after_cost": round(sum(returns) / len(returns), 6) if returns else 0.0,
        }


    def _market_regime_metrics(
        self,
        returns: list[float],
        benchmark_returns: list[float],
        periods_per_year: float,
    ) -> dict[str, dict[str, Any]]:
        grouped: dict[str, tuple[list[float], list[float]]] = {
            "bull": ([], []),
            "sideways": ([], []),
            "bear": ([], []),
        }
        for value, benchmark in zip(returns, benchmark_returns):
            regime = "bull" if benchmark > 0.01 else "bear" if benchmark < -0.01 else "sideways"
            grouped[regime][0].append(value)
            grouped[regime][1].append(benchmark)
        return {
            name: {
                "periods": len(values),
                **self._metrics(
                    returns=values,
                    benchmark_returns=benchmarks,
                    periods_per_year=periods_per_year,
                ),
            }
            for name, (values, benchmarks) in grouped.items()
        }


    @staticmethod
    def _acceptance(
        *,
        segments: dict[str, dict[str, Any]],
        metrics: dict[str, float],
        thresholds: BacktestAcceptanceThresholds,
    ) -> dict[str, Any]:
        out_of_sample = segments.get("out_of_sample", {})
        checks: dict[str, dict[str, Any]] = {
            "out_of_sample_trade_count": {
                "passed": int(out_of_sample.get("trade_count") or 0)
                >= thresholds.min_out_of_sample_trades,
                "actual": int(out_of_sample.get("trade_count") or 0),
                "minimum": thresholds.min_out_of_sample_trades,
            },
            "out_of_sample_max_drawdown": {
                "passed": float(out_of_sample.get("max_drawdown") or 0.0)
                <= thresholds.max_out_of_sample_drawdown,
                "actual": float(out_of_sample.get("max_drawdown") or 0.0),
                "maximum": thresholds.max_out_of_sample_drawdown,
            },
            "out_of_sample_profit_factor": BacktestMetrics._ratio_check(
                out_of_sample,
                "profit_factor",
                "profit_factor_infinite",
                thresholds.min_out_of_sample_profit_factor,
            ),
            "out_of_sample_sharpe": {
                "passed": float(out_of_sample.get("sharpe") or 0.0)
                >= thresholds.min_out_of_sample_sharpe,
                "actual": float(out_of_sample.get("sharpe") or 0.0),
                "minimum": thresholds.min_out_of_sample_sharpe,
            },
            "max_position_exposure": {
                "passed": float(metrics.get("max_position_exposure") or 0.0)
                <= thresholds.max_position_exposure,
                "actual": float(metrics.get("max_position_exposure") or 0.0),
                "maximum": thresholds.max_position_exposure,
            },
            "max_sector_exposure": {
                "passed": float(metrics.get("max_sector_exposure") or 0.0)
                <= thresholds.max_sector_exposure,
                "actual": float(metrics.get("max_sector_exposure") or 0.0),
                "maximum": thresholds.max_sector_exposure,
            },
            "out_of_sample_payoff_ratio": BacktestMetrics._ratio_check(
                out_of_sample,
                "payoff_ratio",
                "payoff_ratio_infinite",
                thresholds.min_out_of_sample_payoff_ratio,
            ),
            "out_of_sample_expectancy_after_cost": {
                "passed": float(out_of_sample.get("expectancy_after_cost") or 0.0)
                > thresholds.min_out_of_sample_expectancy_after_cost,
                "actual": float(out_of_sample.get("expectancy_after_cost") or 0.0),
                "minimum_exclusive": thresholds.min_out_of_sample_expectancy_after_cost,
            },
        }
        reasons = [name for name, check in checks.items() if not bool(check["passed"])]
        return {
            "passed": not reasons,
            "evaluated_segment": "out_of_sample",
            "checks": checks,
            "reasons": reasons,
        }


    @staticmethod
    def _ratio_check(
        values: dict[str, Any],
        ratio_name: str,
        infinite_name: str,
        minimum: float,
    ) -> dict[str, Any]:
        infinite = bool(values.get(infinite_name))
        raw = values.get(ratio_name)
        actual = float(raw) if raw is not None else None
        return {
            "passed": infinite or (actual is not None and actual >= minimum),
            "actual": "infinite" if infinite else actual,
            "minimum": minimum,
        }


    @staticmethod
    def _confidence_calibration(trades: list[dict[str, Any]], bins: int) -> dict[str, Any]:
        if not trades:
            return {"sample_count": 0, "brier_score": None, "ece": None, "bins": []}
        observations = [
            (max(0.0, min(1.0, float(trade["confidence"]))), float(trade["realized_return"]) > 0) for trade in trades
        ]
        brier = sum((confidence - float(won)) ** 2 for confidence, won in observations) / len(observations)
        rows: list[dict[str, Any]] = []
        ece = 0.0
        for index in range(bins):
            low = index / bins
            high = (index + 1) / bins
            members = [
                (confidence, won)
                for confidence, won in observations
                if low <= confidence < high or (index == bins - 1 and confidence == 1.0)
            ]
            if not members:
                continue
            avg_confidence = sum(item[0] for item in members) / len(members)
            win_rate = sum(float(item[1]) for item in members) / len(members)
            ece += abs(avg_confidence - win_rate) * len(members) / len(observations)
            rows.append(
                {
                    "lower": low,
                    "upper": high,
                    "count": len(members),
                    "avg_confidence": round(avg_confidence, 6),
                    "win_rate": round(win_rate, 6),
                }
            )
        return {
            "sample_count": len(observations),
            "brier_score": round(brier, 6),
            "ece": round(ece, 6),
            "bins": rows,
        }
