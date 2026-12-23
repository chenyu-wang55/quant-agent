"""Daily fills and position accounting, including idempotent corporate actions."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from domain.entities.models import BacktestRunRequest, MarketBar, Recommendation
from services.execution.market_calendar import xnys_session
from services.ranking.pipeline import ResearchPipeline

EASTERN = ZoneInfo("America/New_York")


def entry_sessions(decision_at: datetime, count: int) -> frozenset[date]:
    day = decision_at.astimezone(EASTERN).date()
    result = []
    for offset in range(count * 4 + 20):
        candidate = day + timedelta(days=offset)
        if xnys_session(candidate).is_trading_day and datetime.combine(candidate, time(9, 30), EASTERN) > decision_at:
            result.append(candidate)
            if len(result) == count:
                return frozenset(result)
    raise ValueError("cannot determine the entry order's exchange sessions")


@dataclass
class OpenPosition:
    ticker: str
    qty: float
    entry_price: float
    entry_at: datetime
    stop_loss: float
    tp1: float
    tp2: float
    confidence: float
    recommendation_id: str
    source_snapshot_id: str
    last_processed_at: datetime
    sector: str = "Unknown"
    entry_fee: float = 0.0
    bars_held: int = 0
    dividends: float = 0.0
    last_actions_at: datetime | None = None
    entry_session_pending: bool = False
    entry_at_open: bool = True
    pending_exit_reason: str | None = None


class BacktestExecution:
    @staticmethod
    def _bars_between(pipeline: ResearchPipeline, ticker: str, start: datetime, end: datetime) -> list[MarketBar]:
        days = max(30, (end.date() - start.date()).days * 2 + 30)
        bars = pipeline.provider.get_bars(ticker=ticker, as_of=end, lookback_days=days)
        lower, upper = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
        return sorted([bar for bar in bars if lower < bar.timestamp.astimezone(timezone.utc) <= upper],
                      key=lambda bar: bar.timestamp)

    def _find_entry(self, *, recommendation: Recommendation, pipeline: ResearchPipeline, point: datetime,
                    trading_days: int, through: datetime,
                    valid_sessions: frozenset[date] | None = None) -> tuple[MarketBar, float, bool] | None:
        window_end = min(through, point + timedelta(days=max(7, trading_days * 3)))
        seen = 0
        for bar in self._bars_between(pipeline, recommendation.ticker, point, window_end):
            if not xnys_session(bar.timestamp.date()).is_trading_day:
                continue
            opening = datetime.combine(bar.timestamp.date(), time(9, 30), EASTERN)
            if opening <= recommendation.generated_at or opening > through:
                continue
            if valid_sessions is not None and bar.timestamp.date() not in valid_sessions:
                continue
            seen += 1
            if seen > trading_days:
                break
            if bar.open > recommendation.entry_zone_high:
                return bar, bar.open, True
            if recommendation.entry_zone_low <= bar.open <= recommendation.entry_zone_high:
                return bar, bar.open, False
            if bar.open < recommendation.entry_zone_low <= bar.high:
                # A resting buy trigger at the lower edge is reachable. A zone
                # midpoint outside the observed range cannot be a raw fill.
                return bar, recommendation.entry_zone_low, False
        return None

    @staticmethod
    def _apply_actions(position: OpenPosition, bar: MarketBar) -> tuple[float, int]:
        stamp = bar.timestamp.astimezone(timezone.utc)
        if position.last_actions_at is not None and stamp <= position.last_actions_at:
            return 0.0, 0
        position.last_actions_at = stamp
        count, cash = 0, 0.0
        if bar.split_factor > 0 and abs(bar.split_factor - 1) > 1e-12:
            position.qty *= bar.split_factor
            position.entry_price /= bar.split_factor
            position.stop_loss /= bar.split_factor
            position.tp1 /= bar.split_factor
            position.tp2 /= bar.split_factor
            count += 1
        if bar.dividend:
            cash = position.qty * bar.dividend
            position.dividends += cash
            count += 1
        return cash, count

    @staticmethod
    def _exit_quote(position: OpenPosition, bar: MarketBar, request: BacktestRunRequest,
                    *, intraday_entry: bool = False) -> tuple[float, str] | None:
        if position.pending_exit_reason:
            return bar.open, position.pending_exit_reason + "_residual"
        if not intraday_entry and bar.open <= position.stop_loss:
            return bar.open, "stop_gap"
        if not intraday_entry and bar.open >= position.tp2:
            return bar.open, "target2_gap"
        if bar.low <= position.stop_loss:
            return position.stop_loss, "stop"
        if bar.high >= position.tp2:
            return position.tp2, "target2"
        if bar.high >= position.tp1:
            return position.tp1, "target1"
        if position.bars_held >= request.max_holding_trading_days:
            return bar.close, "max_holding"
        return None

    @staticmethod
    def _sell(position: OpenPosition, bar: MarketBar, raw_exit: float, reason: str,
              request: BacktestRunRequest, *, force: bool = False) -> tuple[float, dict[str, Any] | None, dict[str, float]]:
        stats = {"fees": 0.0, "slippage": 0.0, "notional": 0.0, "partial_fills": 0.0,
                 "gap_fills": 0.0, "corporate_actions": 0.0}
        qty = position.qty if force else min(position.qty, max(0, bar.volume * request.max_volume_participation))
        if qty <= 0:
            return 0.0, None, stats
        price = raw_exit * (1 - request.slippage_bps / 10_000)
        notional = qty * price
        fee = notional * request.transaction_cost_bps / 10_000
        fraction = qty / position.qty
        dividends, entry_fee = position.dividends * fraction, position.entry_fee * fraction
        pnl = (price - position.entry_price) * qty - fee - entry_fee + dividends
        partial = qty + 1e-12 < position.qty
        slippage = qty * max(0, raw_exit - price)
        trade = {"side": "sell", "ticker": position.ticker, "qty": qty,
                 "entry_at": position.entry_at.isoformat(), "exit_at": bar.timestamp.astimezone(timezone.utc).isoformat(),
                 "entry_price": position.entry_price, "exit_price": price, "raw_price": raw_exit,
                 "reason": reason, "entry_fee": entry_fee, "fee": fee, "slippage": slippage,
                 "dividends": dividends, "realized_pnl": pnl,
                 "realized_return": pnl / max(position.entry_price * qty, 0.01),
                 "confidence": position.confidence, "recommendation_id": position.recommendation_id,
                 "source_snapshot_id": position.source_snapshot_id}
        position.qty -= qty
        position.dividends -= dividends
        position.entry_fee -= entry_fee
        if partial and position.pending_exit_reason is None:
            position.pending_exit_reason = reason
        stats.update(fees=fee, slippage=slippage, notional=notional, partial_fills=float(partial),
                     gap_fills=float(reason.endswith("_gap")))
        return notional - fee, trade, stats

    def _advance_positions(self, *, positions: dict[str, OpenPosition], cash: float, pipeline: ResearchPipeline,
                           through: datetime, request: BacktestRunRequest,
                           force_liquidation: bool) -> tuple[float, list[dict[str, Any]], dict[str, float]]:
        completed: list[dict[str, Any]] = []
        stats = {"fees": 0.0, "slippage": 0.0, "notional": 0.0, "partial_fills": 0.0,
                 "gap_fills": 0.0, "corporate_actions": 0.0}
        for ticker, position in list(positions.items()):
            bars = self._bars_between(pipeline, ticker, position.last_processed_at, through)
            if position.entry_session_pending:
                entry = pipeline.provider.get_bars(ticker, through, lookback_days=5)
                bars = [bar for bar in entry if bar.timestamp == position.entry_at] + bars
            for bar in bars:
                is_entry = position.entry_session_pending and bar.timestamp == position.entry_at
                if is_entry:
                    # The new buyer did not hold the stock across the ex-date.
                    position.last_actions_at = bar.timestamp.astimezone(timezone.utc)
                credit, actions = self._apply_actions(position, bar)
                cash += credit
                stats["corporate_actions"] += actions
                position.bars_held += 1
                position.last_processed_at = bar.timestamp.astimezone(timezone.utc)
                position.entry_session_pending = False
                quote = self._exit_quote(position, bar, request, intraday_entry=is_entry and not position.entry_at_open)
                if quote is None:
                    continue
                if position.pending_exit_reason is None:
                    position.pending_exit_reason = quote[1]
                credit, trade, values = self._sell(position, bar, *quote, request)
                cash += credit
                if trade:
                    completed.append(trade)
                for key in stats:
                    stats[key] += values[key]
                if position.qty <= 1e-12:
                    positions.pop(ticker, None)
                    break
            if force_liquidation and ticker in positions:
                recent = pipeline.provider.get_bars(ticker, through, lookback_days=5)
                eligible = [bar for bar in recent if position.entry_at <= bar.timestamp <= through]
                if not eligible:
                    raise ValueError(f"no terminal valuation bar for {ticker}")
                last = max(eligible, key=lambda bar: bar.timestamp)
                # A terminal close is an execution, never another action pass.
                credit, trade, values = self._sell(position, last, last.close, "end_of_test", request, force=True)
                cash += credit
                if trade:
                    completed.append(trade)
                for key in stats:
                    stats[key] += values[key]
                positions.pop(ticker)
        completed.sort(key=lambda row: (row["exit_at"], row["ticker"]))
        return cash, completed, stats

    @staticmethod
    def _marks(positions: dict[str, OpenPosition], pipeline: ResearchPipeline, as_of: datetime,
               *, opening: bool = False) -> dict[str, float]:
        marks = {}
        for ticker, position in positions.items():
            eligible = [bar for bar in pipeline.provider.get_bars(ticker, as_of, lookback_days=5)
                        if bar.timestamp <= as_of]
            if not eligible:
                raise ValueError(f"no valuation bar for {ticker}")
            bar = max(eligible, key=lambda item: item.timestamp)
            marks[ticker] = bar.open if opening else bar.close
        return marks

    def _portfolio_value(self, cash: float, positions: dict[str, OpenPosition], pipeline: ResearchPipeline,
                         as_of: datetime) -> tuple[float, float]:
        marks = self._marks(positions, pipeline, as_of)
        gross = sum(position.qty * marks[ticker] for ticker, position in positions.items())
        return cash + gross, gross

    def _sector_gross(self, positions: dict[str, OpenPosition], pipeline: ResearchPipeline,
                      as_of: datetime) -> dict[str, float]:
        marks = self._marks(positions, pipeline, as_of)
        values: dict[str, float] = {}
        for ticker, position in positions.items():
            values[position.sector] = values.get(position.sector, 0) + position.qty * marks[ticker]
        return values
