"""Deterministic synthetic contracts; actual market acceptance is archived separately."""
import copy
import math
from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

from services.ingestion.sec_facts import FreeDataError
from services.research.paper_runtime import paper_lock, read_checked, write_checked
from services.research.paper_simulation import (
    advance_forward,
    execute_plan,
    historical_replay,
    mark_account,
    new_account,
    next_open,
)
from services.research.price_data import EASTERN, PriceBar, PriceDataset, next_session, sessions
from services.research.price_only import PriceResearchConfig


@pytest.fixture(scope="module")
def config():
    return PriceResearchConfig(selected_on=date(2017, 10, 13), securities={"AAPL": "Tech", "JPM": "Finance"},
                               data_start=date(2015, 1, 1), data_end=date(2018, 12, 31),
                               backtest_start=date(2016, 1, 4), validation_start=date(2017, 1, 1),
                               holdout_start=date(2018, 1, 1), backtest_end=date(2018, 12, 31),
                               selection_at=datetime(2019, 1, 2, 13, tzinfo=timezone.utc))


@pytest.fixture(scope="module")
def dataset():
    bars = {}
    dates = sessions(date(2015, 1, 1), date(2018, 12, 31))
    for symbol, growth in [("AAPL", .0008), ("JPM", .0006), ("SPY", .0002)]:
        values = []
        for i, day in enumerate(dates):
            price = 100 * math.exp(i * growth) * (1 + .001 * math.sin(i))
            available = datetime.combine(next_session(day), datetime.min.time(), EASTERN).astimezone(timezone.utc)
            values.append(PriceBar(day, price * .999, price * 1.01, price * .99, price, 1_000_000, available))
        bars[symbol] = tuple(values)
    # The real label exercises the forward contract with synthetic fixtures.
    return PriceDataset(bars, "synthetic-contract", {"source_kind": "real_yahoo"})


def clip(dataset, end):
    return replace(dataset, bars={s: tuple(b for b in bars if b.day <= end) for s, bars in dataset.bars.items()})


def test_virtual_buy_mark_sell_reconciles_known_amounts(config, dataset):
    state = new_account(config, started_at=datetime(2018, 1, 2, 13, tzinfo=timezone.utc))
    rows = {s: {b.day: b for b in bars} for s, bars in dataset.bars.items()}
    day, sale_day = date(2018, 1, 2), date(2018, 1, 3)
    rows["AAPL"][day] = replace(rows["AAPL"][day], open=100, close=110)
    rows["AAPL"][sale_day] = replace(rows["AAPL"][sale_day], open=90, close=90)
    plan = {"decision_at": "2018-01-02T13:00:00+00:00", "data_date": "2017-12-29", "session": "2018-01-02",
            "weights": {"AAPL": .1}, "plan_id": "fixture"}
    execute_plan(state, plan, day, rows, config)
    point = mark_account(state, day, rows, config)
    assert state["cash"] == 89985 and state["positions"]["AAPL"]["units"] == 100
    assert point["equity"] == 100985 and point["holdings"][0]["unrealized_pnl"] == 985
    sale = {**plan, "decision_at": "2018-01-03T13:00:00+00:00", "session": "2018-01-03", "weights": {}}
    execute_plan(state, sale, sale_day, rows, config)
    mark_account(state, sale_day, rows, config)
    assert state["positions"] == {} and state["cash"] == 98971.5
    assert state["realized_pnl"] == -1028.5 and state["total_costs"] == 28.5


def test_replay_is_deterministic_keeps_open_positions_and_cost_stress(config, dataset):
    start, end = date(2018, 1, 2), date(2018, 3, 29)
    result = historical_replay(dataset, config, start, end)
    assert historical_replay(dataset, config, start, end) == result
    assert result["mode"] == "historical_replay" and result["open_positions"]
    assert result["end_positions_liquidated"] is False
    assert result["terminal_exit_costs_included"] is False
    assert all(o["decision_at"] < o["date"] + "T14:30" for o in result["orders"])
    stress = historical_replay(dataset, config, start, end, cost_multiplier=2)
    assert stress["metrics"]["strategy"]["total_return"] < result["metrics"]["strategy"]["total_return"]
    last = result["equity_curve"][-1]
    assert math.isclose(last["equity"] - config.initial_cash,
                        result["realized_pnl"] + sum(h["unrealized_pnl"] for h in last["holdings"]), abs_tol=1e-6)
    assert math.isclose(sum(o["costs"] for o in result["orders"]), result["total_costs"], abs_tol=1e-6)


def test_future_prices_cannot_change_earlier_replay_equity(config, dataset):
    before = historical_replay(dataset, config, date(2018, 1, 2), date(2018, 3, 29))
    changed = replace(dataset, bars={s: tuple(replace(b, close=b.close*10, open=b.open*10, high=b.high*10, low=b.low*10)
                    if b.day >= date(2018, 3, 1) else b for b in bars) for s, bars in dataset.bars.items()})
    after = historical_replay(changed, config, date(2018, 1, 2), date(2018, 3, 29))
    assert [p for p in before["equity_curve"] if p["date"] < "2018-03-01"] == [p for p in after["equity_curve"] if p["date"] < "2018-03-01"]


def test_forward_records_plan_before_open_and_fills_only_when_published(config, dataset):
    start = datetime(2018, 1, 2, 13, tzinfo=timezone.utc)
    original = new_account(config, started_at=start)
    first = advance_forward(original, clip(dataset, date(2017, 12, 29)), start)
    assert original["pending_plan"] is None and original["orders"] == []
    assert first["pending_plan"]["session"] == "2018-01-02" and first["orders"] == []
    assert first["cash"] == 100000
    next_day = datetime(2018, 1, 3, 13, tzinfo=timezone.utc)
    second = advance_forward(first, clip(dataset, date(2018, 1, 2)), next_day)
    assert second["orders"] and all(o["date"] == "2018-01-02" for o in second["orders"])
    assert second["pending_plan"] is None and second["last_valued_date"] == "2018-01-02"
    assert advance_forward(second, clip(dataset, date(2018, 1, 2)), next_day) == second


def test_late_start_never_backfills_missed_open(config, dataset):
    late = datetime(2018, 1, 2, 16, tzinfo=timezone.utc)
    account = advance_forward(new_account(config, started_at=late), clip(dataset, date(2017, 12, 29)), late)
    assert account["pending_plan"]["session"] == "2018-01-03"
    updated = advance_forward(account, clip(dataset, date(2018, 1, 3)), datetime(2018, 1, 4, 13, tzinfo=timezone.utc))
    assert all(o["date"] == "2018-01-03" for o in updated["orders"])
    assert updated["equity_curve"][0]["date"] == "2018-01-02" and updated["equity_curve"][0]["equity"] == 100000


@pytest.mark.parametrize("kind", ["stale", "future", "synthetic", "policy"])
def test_forward_bad_inputs_leave_original_account_unchanged(config, dataset, kind):
    now = datetime(2018, 1, 3, 13, tzinfo=timezone.utc)
    account = new_account(config, started_at=now)
    data = clip(dataset, date(2018, 1, 2))
    if kind == "stale":
        data = clip(dataset, date(2017, 12, 29))
    elif kind == "future":
        data = clip(dataset, date(2018, 1, 3))
    elif kind == "synthetic":
        data = replace(data, manifest={"source_kind": "synthetic_test"})
    elif kind == "policy":
        account["config"]["max_position_weight"] = .05
    before = copy.deepcopy(account)
    with pytest.raises(FreeDataError):
        advance_forward(account, data, now)
    assert account == before


def test_changed_adjustment_vintage_requires_reconciliation(config, dataset):
    start = datetime(2018, 1, 2, 13, tzinfo=timezone.utc)
    account = advance_forward(new_account(config, started_at=start), clip(dataset, date(2017, 12, 29)), start)
    account = advance_forward(account, clip(dataset, date(2018, 1, 2)), datetime(2018, 1, 3, 13, tzinfo=timezone.utc))
    revised = clip(dataset, date(2018, 1, 3))
    revised = replace(revised, bars={s: tuple(replace(b, close=b.close*.99) if b.day == date(2018, 1, 2) else b for b in bars) for s, bars in revised.bars.items()})
    before = copy.deepcopy(account)
    with pytest.raises(FreeDataError, match="vintage_changed"):
        advance_forward(account, revised, datetime(2018, 1, 4, 13, tzinfo=timezone.utc))
    assert account == before


def test_plan_rejects_same_open_or_excess_weight(config, dataset):
    rows = {s: {b.day: b for b in bars} for s, bars in dataset.bars.items()}
    now = datetime(2018, 1, 2, 13, tzinfo=timezone.utc)
    plan = {"decision_at": "2018-01-02T14:30:00+00:00", "data_date": "2017-12-29", "session": "2018-01-02", "weights": {"AAPL": .1}}
    with pytest.raises(FreeDataError, match="precede"):
        execute_plan(new_account(config, started_at=now), plan, date(2018, 1, 2), rows, config)
    plan.update(decision_at=now.isoformat(), weights={"AAPL": .5})
    with pytest.raises(FreeDataError, match="position"):
        execute_plan(new_account(config, started_at=now), plan, date(2018, 1, 2), rows, config)


def test_next_open_handles_weekend_holiday_and_after_open():
    assert next_open(datetime(2018, 1, 12, 16, tzinfo=timezone.utc)) == date(2018, 1, 16)
    assert next_open(datetime(2018, 1, 16, 13, tzinfo=timezone.utc)) == date(2018, 1, 16)


def test_private_paper_hash_symlink_and_lock_fail_closed(tmp_path):
    path = tmp_path / "paper.json"
    value = write_checked(path, {"cash": 100000, "execution_allowed": False})
    assert read_checked(path) == value
    path.write_bytes(path.read_bytes().replace(b"100000", b"900000"))
    with pytest.raises(FreeDataError, match="hash"):
        read_checked(path)
    with paper_lock(tmp_path):
        with pytest.raises(FreeDataError, match="another"):
            with paper_lock(tmp_path):
                pass
    target = tmp_path / "link.json"
    target.symlink_to(path)
    with pytest.raises(FreeDataError, match="unsafe"):
        read_checked(target)


def seed_study(tmp_path, monkeypatch, config, dataset):
    from services.research import paper_runtime
    from services.research.price_data import canonical, digest
    value = {"status": "completed_research", "source_kind": "real_yahoo", "execution_allowed": False,
             "config": config.model_dump(mode="json"), "dataset_fingerprint": "synthetic-contract"}
    value["run_id"] = "price_study_" + digest(value)[:24]
    (tmp_path / "latest.json").write_bytes(canonical(value))
    monkeypatch.setattr(paper_runtime, "load_price_dataset", lambda path: dataset)
    return value


def test_runtime_archive_replay_pointer_and_existing_account_never_reset(tmp_path, monkeypatch, config, dataset):
    from services.research import paper_runtime
    data = replace(dataset, manifest={**dataset.manifest, "end": "2018-12-31"})
    seed_study(tmp_path, monkeypatch, config, data)
    result = paper_runtime.build_replays(tmp_path)
    assert len(result["cases"]) == 1 and result["cases"][0]["mode"] == "historical_replay"
    start = datetime(2018, 1, 2, 13, tzinfo=timezone.utc)
    account = paper_runtime.initialize_forward(tmp_path, now=start)
    assert paper_runtime.initialize_forward(tmp_path, now=start.replace(day=3)) == account
    view = paper_runtime.overview(tmp_path)
    assert view["replays"]["replay_id"] == result["replay_id"] and view["forward"]["started_at"] == start.isoformat()
    pointer = tmp_path / "paper/replay_latest.json"
    before = read_checked(pointer)
    write_checked(pointer, {**before, "archive_sha256": "changed"})
    with pytest.raises(FreeDataError, match="pointer"):
        paper_runtime.overview(tmp_path)


def test_free_refresh_commits_archives_then_state_and_failure_preserves_account(tmp_path, monkeypatch, config, dataset):
    from services.research import paper_runtime
    seed_study(tmp_path, monkeypatch, config, dataset)
    calls = []

    class NativeFixture:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def daily(self, symbol, start, end):
            calls.append(symbol)
            return b"synthetic-native-response-contract"

    monkeypatch.setattr(paper_runtime, "YahooPriceClient", NativeFixture)
    monkeypatch.setattr(paper_runtime, "save_price_dataset", lambda raw, **kw: (tmp_path, clip(dataset, kw["end"])))
    start = datetime(2018, 1, 2, 13, tzinfo=timezone.utc)
    first = paper_runtime.refresh_forward(tmp_path, now=start)
    assert first["status"] == "updated"
    path = tmp_path / "paper/forward.json"
    assert read_checked(path)["pending_plan"]["session"] == "2018-01-02"
    next_day = datetime(2018, 1, 3, 13, tzinfo=timezone.utc)
    assert paper_runtime.refresh_forward(tmp_path, now=next_day)["status"] == "updated"
    state = read_checked(path)
    assert state["orders"] and len(calls) == 6
    # Same published day reuses the archived complete dataset, with no extra requests.
    monkeypatch.setattr(paper_runtime, "load_price_dataset", lambda p: clip(dataset, date(2018, 1, 2)))
    assert paper_runtime.refresh_forward(tmp_path, now=next_day)["status"] == "updated"
    assert read_checked(path) == state and len(calls) == 6
    assert (tmp_path / "paper/forward_history" / (state["content_sha256"] + ".json")).is_file()

    def fail(*args):
        raise FreeDataError("incomplete daily prices")

    monkeypatch.setattr(NativeFixture, "daily", fail)
    failed = paper_runtime.refresh_forward(tmp_path, now=next_day.replace(day=4))
    assert failed["status"] == "waiting_data" and failed["reason"] == "incomplete daily prices"
    assert read_checked(path) == state


def test_study_setup_rejects_mutation_and_observer_defaults_are_empty(tmp_path, monkeypatch, config, dataset):
    from services.research import paper_runtime
    from services.research.price_data import canonical
    assert paper_runtime.overview(tmp_path)["forward"] is None
    value = seed_study(tmp_path, monkeypatch, config, dataset)
    value["config"]["initial_cash"] = 200000
    (tmp_path / "latest.json").write_bytes(canonical(value))
    with pytest.raises(FreeDataError, match="intact"):
        paper_runtime.study_input(tmp_path)
