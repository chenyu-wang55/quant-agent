from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from domain.entities.models import BacktestRunRequest, Direction, MarketBar, ResearchRunRequest, RunType
from services.research.backtest_engine import BacktestEngine, OpenPosition

START = datetime(2026, 4, 6, 20, tzinfo=timezone.utc)


def bar(offset=1, **overrides):
    return MarketBar(ticker="TEST", timestamp=START + timedelta(days=offset),
                     **{"open": 100, "high": 101, "low": 99, "close": 100, "volume": 1_000_000, **overrides})


class Provider:
    def __init__(self, bars):
        self.bars = bars

    def get_bars(self, ticker, as_of, lookback_days=260):
        return [item for item in self.bars if item.timestamp <= as_of]

    def get_benchmark_bars(self, ticker, as_of, lookback_days=260):
        return [item.model_copy(update={"open": 100, "high": 100, "low": 100, "close": 100, "adjusted_close": 100})
                for item in self.get_bars(ticker, as_of)]

    def validate_backtest_data(self, *args):
        return {"status": "verified", "dataset_fingerprint": "a" * 64}

    def get_universe(self, *args):
        return [SimpleNamespace(ticker="TEST", sector="Technology")]


def recommendation(stop=10):
    return SimpleNamespace(ticker="TEST", entry_zone_low=99, entry_zone_high=101, stop_loss=stop, tp1=1000, tp2=2000,
                           direction=Direction.BUY, confidence=0.5, id="test-rec", source_snapshot_id="test-source",
                           generated_at=START)


class Pipeline:
    def __init__(self, bars, stop=10):
        self.provider = Provider(bars)
        self.calls = 0
        self.stop = stop

    def run(self, request):
        self.calls += 1
        return SimpleNamespace(result=SimpleNamespace(recommendations=[recommendation(self.stop)] if self.calls == 1 else []))


def request(**overrides):
    return BacktestRunRequest(**{"start_date": START, "end_date": START + timedelta(days=4),
                                 "transaction_cost_bps": 0, "slippage_bps": 0, "max_holding_trading_days": 100,
                                 "max_position_pct": 1, "max_sector_exposure_pct": 1,
                                 "max_volume_participation": 1, **overrides})


def position(**overrides):
    return OpenPosition(**{"ticker": "TEST", "qty": 10, "entry_price": 100, "entry_at": START,
                           "stop_loss": 10, "tp1": 1000, "tp2": 2000, "confidence": 0.5,
                           "recommendation_id": "test", "source_snapshot_id": "test", "last_processed_at": START,
                           **overrides})


def test_entry_zone_boundary_must_be_reachable_in_the_observed_bar():
    item = bar(open=99, high=101, low=98)
    rec = recommendation()
    rec.entry_zone_low, rec.entry_zone_high = 100, 110
    entry = BacktestEngine()._find_entry(recommendation=rec, pipeline=Pipeline([item]), point=START,
                                       trading_days=3, through=item.timestamp)
    assert entry is not None and entry[1] == 100
    assert item.low <= entry[1] <= item.high


def test_postopen_decision_never_fills_at_an_earlier_same_day_open():
    point = START.replace(hour=16)
    rec = recommendation()
    rec.generated_at = point
    pipeline = Pipeline([bar(0), bar(1)])
    engine = BacktestEngine()
    assert engine._find_entry(recommendation=rec, pipeline=pipeline, point=point,
                              trading_days=3, through=bar(0).timestamp) is None
    entry = engine._find_entry(recommendation=rec, pipeline=pipeline, point=point,
                               trading_days=3, through=bar(1).timestamp)
    assert entry is not None and entry[0].timestamp == bar(1).timestamp


def test_expired_order_cannot_fill_after_its_three_exchange_sessions():
    bars = [bar(0), *[bar(day, open=50, high=51, low=49, close=50) for day in [1, 2, 3]], bar(4)]
    result = BacktestEngine().run(request(), Pipeline(bars), ResearchRunRequest(
        run_type=RunType.RESEARCH_BATCH, objective="order expiry fixture", as_of=START))
    assert not result.trades


@pytest.mark.parametrize("dividend,split,expected_cash,expected_qty", [(1, 0, 1010, 10), (0, 2, 2000, 20)])
def test_terminal_liquidation_never_reapplies_an_already_processed_action(dividend, split, expected_cash, expected_qty):
    item = bar(dividend=dividend, split_factor=split)
    pipeline = Pipeline([item])
    positions = {"TEST": position()}
    engine = BacktestEngine()
    cash, _, first = engine._advance_positions(positions=positions, cash=0, pipeline=pipeline, through=item.timestamp,
                                              request=request(), force_liquidation=False)
    final, trades, last = engine._advance_positions(positions=positions, cash=cash, pipeline=pipeline,
                                                  through=item.timestamp, request=request(), force_liquidation=True)
    assert final == pytest.approx(expected_cash) and trades[0]["qty"] == expected_qty
    assert first["corporate_actions"] == 1 and last["corporate_actions"] == 0
    assert sum(row["dividends"] for row in trades) == 10 * dividend
    assert not positions


def test_partial_exit_advances_each_session_and_retains_triggered_market_order():
    bars = [bar(day, open=80, high=85, low=79, close=82, volume=10) for day in [1, 2, 3]]
    positions = {"TEST": position(stop_loss=90)}
    cash, trades, stats = BacktestEngine()._advance_positions(
        positions=positions, cash=0, pipeline=Pipeline(bars), through=bars[-1].timestamp,
        request=request(max_volume_participation=0.1), force_liquidation=False)
    assert [row["qty"] for row in trades] == [1, 1, 1]
    assert trades[1]["reason"].endswith("_residual")
    assert cash == 240 and positions["TEST"].qty == 7
    assert positions["TEST"].last_processed_at == bars[-1].timestamp
    assert stats["partial_fills"] == 3


def test_daily_valuation_detects_drawdown_between_monthly_decisions():
    bars = [bar(0), bar(1, high=101, low=49, close=50), bar(2), bar(3), bar(4)]
    result = BacktestEngine().run(request(), Pipeline(bars), ResearchRunRequest(
        run_type=RunType.RESEARCH_BATCH, objective="daily valuation fixture", as_of=START))
    assert result.metrics["max_drawdown"] == pytest.approx(0.5)
    assert len(result.equity_curve) == 5
    assert result.assumptions["valuation_frequency"] == "daily"
    assert result.equity_curve[-1]["equity"] == request().initial_cash


def test_open_entry_stops_on_its_entry_bar_and_ledger_reconciles():
    bars = [bar(0), bar(1, open=100, high=105, low=80, close=95), bar(2), bar(3), bar(4)]
    result = BacktestEngine().run(request(), Pipeline(bars, stop=90), ResearchRunRequest(
        run_type=RunType.RESEARCH_BATCH, objective="same-session fixture", as_of=START))
    buy, sell = result.trades
    assert buy["entry_at"] == sell["exit_at"] and sell["reason"] == "stop"
    assert sell["raw_price"] == 90
    assert result.metrics["final_equity"] == pytest.approx(90_000)
    assert sum(row["realized_pnl"] for row in result.trades if row["side"] == "sell") == pytest.approx(-10_000)


def test_new_ex_date_buyer_does_not_receive_overnight_dividend():
    bars = [bar(0), bar(1, dividend=2), bar(2, dividend=1), bar(3), bar(4)]
    result = BacktestEngine().run(request(), Pipeline(bars), ResearchRunRequest(
        run_type=RunType.RESEARCH_BATCH, objective="dividend fixture", as_of=START))
    assert result.metrics["final_equity"] == pytest.approx(101_000)
    assert sum(row.get("dividends", 0) for row in result.trades) == 1000


def test_costs_split_dividends_and_terminal_cash_reconcile_with_realized_pnl():
    bars = [bar(0), bar(1), bar(2, open=50, high=51, low=49, close=50, dividend=1, split_factor=2),
            bar(3, open=50, high=51, low=49, close=50), bar(4, open=50, high=51, low=49, close=50)]
    result = BacktestEngine().run(request(transaction_cost_bps=10, slippage_bps=5), Pipeline(bars), ResearchRunRequest(
        run_type=RunType.RESEARCH_BATCH, objective="cash reconciliation fixture", as_of=START))
    sells = [row for row in result.trades if row["side"] == "sell"]
    realized = sum(row["realized_pnl"] for row in sells)
    assert result.metrics["final_equity"] == pytest.approx(request().initial_cash + realized)
    assert result.equity_curve[-1]["cash"] == pytest.approx(result.equity_curve[-1]["equity"])
    assert result.metrics["corporate_action_count"] == 2
    assert result.metrics["total_fees"] == pytest.approx(sum(row["fee"] for row in result.trades), abs=1e-5)


def test_missing_or_invalid_benchmark_is_not_forward_filled():
    pipeline = Pipeline([bar(0)])
    pipeline.provider.get_benchmark_bars = lambda *args, **kwargs: []
    with pytest.raises(ValueError, match="missing"):
        BacktestEngine()._benchmark_returns(pipeline, "SPY", [START])
    pipeline.provider.get_benchmark_bars = lambda *args, **kwargs: [bar(0, close=float("nan"))]
    with pytest.raises(ValueError, match="invalid"):
        BacktestEngine()._benchmark_returns(pipeline, "SPY", [START])


@pytest.mark.parametrize("change", [{"transaction_cost_bps": float("nan")}, {"slippage_bps": 10_000},
                                    {"rebalance_frequency": "monthyl"}, {"start_date": START.replace(tzinfo=None)}])
def test_invalid_backtest_inputs_fail_before_simulation(change):
    with pytest.raises(ValueError):
        request(**change)
