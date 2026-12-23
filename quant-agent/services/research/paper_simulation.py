"""Isolated virtual portfolio accounting for replay and prospectively recorded plans.

No broker, operational database, approvals or execution adapters are imported.
Prices and units are vendor-adjusted economic units, never real broker shares.
"""
from __future__ import annotations

import copy
import math
from datetime import date, datetime, time, timezone
from uuid import uuid4

from services.ingestion.sec_facts import FreeDataError
from services.research.price_data import EASTERN, REAL_PRICE_SOURCES, PriceDataset, digest, next_session, sessions
from services.research.price_only import PriceResearchConfig, _metrics, rank_prices
from services.research.price_schedule import latest_available_session


def session_open(day: date) -> datetime:
    return datetime.combine(day, time(9, 30), EASTERN).astimezone(timezone.utc)


def next_open(now: datetime) -> date:
    local_day = now.astimezone(EASTERN).date()
    if sessions(local_day, local_day) and session_open(local_day) > now:
        return local_day
    return next_session(local_day)


def new_account(config: PriceResearchConfig, *, started_at: datetime) -> dict:
    if started_at.tzinfo is None:
        raise FreeDataError("paper account start must have a timezone")
    return {"schema_version": 1, "mode": "forward_paper", "account_id": "virtual_" + uuid4().hex[:16],
            "started_at": started_at.astimezone(timezone.utc).isoformat(), "config": config.model_dump(mode="json"),
            "policy_fingerprint": digest(config.model_dump(mode="json")), "cash": config.initial_cash,
            "positions": {}, "benchmark_units": 0.0, "benchmark_cash": config.initial_cash,
            "total_costs": 0.0, "realized_pnl": 0.0, "orders": [], "equity_curve": [], "decisions": [],
            "pending_plan": None, "last_rebalance_session": None, "last_valued_date": None, "marks": {},
            "execution_allowed": False, "units_kind": "vendor_adjusted_economic_units"}


def _scope(dataset: PriceDataset, config: PriceResearchConfig) -> dict:
    if set(dataset.bars) != set(config.securities) | {config.benchmark}:
        raise FreeDataError("paper dataset differs from the frozen pool")
    return {symbol: {bar.day: bar for bar in bars} for symbol, bars in dataset.bars.items()}


def _trade(account: dict, symbol: str, units: float, price: float, side: str, day: date,
           plan: dict, config: PriceResearchConfig, cost_multiplier: float) -> None:
    if units <= 1e-8:
        return
    notional = units * price
    fee = notional * config.transaction_cost_bps * cost_multiplier / 10_000
    slip = notional * config.slippage_bps * cost_multiplier / 10_000
    costs, pnl = fee + slip, None
    positions = account["positions"]
    if side == "BUY":
        account["cash"] -= notional + costs
        position = positions.setdefault(symbol, {"units": 0.0, "cost_basis": 0.0})
        position["units"] += units
        position["cost_basis"] += notional + costs
    else:
        position = positions[symbol]
        basis = position["cost_basis"] * units / position["units"]
        pnl = notional - costs - basis
        account["cash"] += notional - costs
        account["realized_pnl"] += pnl
        position["units"] -= units
        position["cost_basis"] -= basis
        if position["units"] < 1e-8:
            del positions[symbol]
    account["total_costs"] += costs
    record = {"date": day.isoformat(), "ticker": symbol, "side": side, "units": units,
              "reference_price": price, "notional": notional, "fees": fee, "slippage": slip,
              "costs": costs, "realized_pnl": pnl, "decision_at": plan["decision_at"],
              "data_date": plan["data_date"], "plan_id": plan["plan_id"], "status": "simulated_fill",
              "execution_allowed": False}
    record["order_id"] = "sim_" + digest(record)[:24]
    account["orders"].append(record)


def execute_plan(account: dict, plan: dict, day: date, rows: dict, config: PriceResearchConfig,
                 *, cost_multiplier: float = 1) -> None:
    if (datetime.fromisoformat(plan["decision_at"]) >= session_open(day) or plan["session"] != day.isoformat()
            or date.fromisoformat(plan["data_date"]) >= day):
        raise FreeDataError("paper decision must precede its planned session open")
    if not math.isfinite(cost_multiplier) or cost_multiplier <= 0:
        raise FreeDataError("invalid paper cost multiplier")
    weights = plan["weights"]
    sector_weights: dict[str, float] = {}
    for symbol, weight in weights.items():
        if symbol not in config.securities or not math.isfinite(weight) or not 0 < weight <= config.max_position_weight:
            raise FreeDataError("paper target violates the frozen position policy")
        sector = config.securities[symbol]
        sector_weights[sector] = sector_weights.get(sector, 0) + weight
    if (sum(weights.values()) > config.max_gross_weight + 1e-8 or len(weights) > config.top_n
            or any(w > config.max_sector_weight + 1e-8 for w in sector_weights.values())):
        raise FreeDataError("paper target violates sector or total exposure policy")
    positions = account["positions"]
    opening = account["cash"] + sum(p["units"] * rows[s][day].open for s, p in positions.items())
    desired = {s: opening * weight / rows[s][day].open for s, weight in weights.items()}
    for symbol in sorted(list(positions)):
        sale = max(0, positions[symbol]["units"] - desired.get(symbol, 0))
        _trade(account, symbol, sale, rows[symbol][day].open, "SELL", day, plan, config, cost_multiplier)
    per_side = (config.transaction_cost_bps + config.slippage_bps) * cost_multiplier / 10_000
    for symbol in weights:
        price = rows[symbol][day].open
        purchase = max(0, desired[symbol] - positions.get(symbol, {}).get("units", 0))
        purchase = min(purchase, max(0, account["cash"]) / (price * (1 + per_side)))
        _trade(account, symbol, purchase, price, "BUY", day, plan, config, cost_multiplier)
    if not account["benchmark_units"]:
        account["benchmark_units"] = config.initial_cash / (rows[config.benchmark][day].open * (1 + per_side))
        account["benchmark_cash"] = 0.0
    account["last_rebalance_session"] = day.isoformat()


def mark_account(account: dict, day: date, rows: dict, config: PriceResearchConfig) -> dict:
    holdings = []
    for symbol, position in sorted(account["positions"].items()):
        price = rows[symbol][day].close
        value = position["units"] * price
        holdings.append({"ticker": symbol, "sector": config.securities[symbol], **position,
                         "mark": price, "market_value": value, "unrealized_pnl": value - position["cost_basis"]})
    equity = account["cash"] + sum(p["market_value"] for p in holdings)
    if account["cash"] < -1e-6 or equity <= 0 or not math.isfinite(equity):
        raise FreeDataError("paper cash or valuation invariant failed")
    if not math.isclose(equity - config.initial_cash, account["realized_pnl"] +
                        sum(p["unrealized_pnl"] for p in holdings), abs_tol=1e-5):
        raise FreeDataError("paper realized/unrealized P&L does not reconcile")
    benchmark = account["benchmark_cash"] + account["benchmark_units"] * rows[config.benchmark][day].close
    peak = max([config.initial_cash, equity, *[p["equity"] for p in account["equity_curve"]]])
    previous = account["equity_curve"][-1]["equity"] if account["equity_curve"] else config.initial_cash
    for holding in holdings:
        holding["weight"] = holding["market_value"] / equity
    point = {"date": day.isoformat(), "equity": equity, "cash": account["cash"], "benchmark_equity": benchmark,
             "benchmark80_equity": config.initial_cash * 0.2 + benchmark * 0.8,
             "drawdown": equity / peak - 1, "daily_return": equity / previous - 1,
             "gross_exposure": 1 - account["cash"] / equity, "holdings": holdings,
             "realized_pnl": account["realized_pnl"], "total_costs": account["total_costs"]}
    account["equity_curve"].append(point)
    account["last_valued_date"] = day.isoformat()
    account["marks"] = {symbol: rows[symbol][day].close for symbol in {*account["positions"], config.benchmark}}
    return point


def _plan(ranking: dict, day: date, dataset: PriceDataset) -> dict:
    result = {"session": day.isoformat(), "decision_at": ranking["decision_at"], "data_date": ranking["data_date"],
              "weights": {r["ticker"]: r["target_weight"] for r in ranking["candidates"] if r["target_weight"] > 0},
              "market_regime": ranking["market_regime"], "dataset_fingerprint": dataset.fingerprint,
              "execution_allowed": False}
    result["plan_id"] = "plan_" + digest(result)[:24]
    return result


def historical_replay(dataset: PriceDataset, config: PriceResearchConfig, start: date, end: date,
                      *, cost_multiplier: float = 1) -> dict:
    rows = _scope(dataset, config)
    dates = sessions(start, end)
    if not dates or any(set(dates) - prices.keys() for prices in rows.values()):
        raise FreeDataError("paper replay requires complete real daily coverage")
    account = new_account(config, started_at=session_open(dates[0]))
    # A replay uses historical decisions; it is never relabeled prospective.
    account["mode"] = "historical_replay"
    for index, day in enumerate(dates):
        if index % config.rebalance_sessions == 0:
            ranking = rank_prices(dataset, config, datetime.combine(day, time(9, 15), EASTERN))
            plan = _plan(ranking, day, dataset)
            execute_plan(account, plan, day, rows, config, cost_multiplier=cost_multiplier)
            account["decisions"].append(plan)
        mark_account(account, day, rows, config)
    points = account["equity_curve"]
    metrics = {field: _metrics(points, column, config.initial_cash) for field, column in
               (("strategy", "equity"), ("benchmark", "benchmark_equity"), ("benchmark80", "benchmark80_equity"))}
    previous = config.initial_cash
    monthly: dict[str, float] = {}
    for point in points:
        month = point["date"][:7]
        monthly[month] = monthly.get(month, 1.0) * point["equity"] / previous
        previous = point["equity"]
    return {"mode": "historical_replay", "start": dates[0].isoformat(), "end": dates[-1].isoformat(),
            "sessions": len(points), "cost_multiplier": cost_multiplier, "initial_cash": config.initial_cash,
            "metrics": metrics, "monthly_returns": {k: v - 1 for k, v in monthly.items()},
            "total_costs": account["total_costs"], "realized_pnl": account["realized_pnl"],
            "open_positions": points[-1]["holdings"], "equity_curve": points, "orders": account["orders"],
            "decisions": account["decisions"], "end_positions_liquidated": False,
            "terminal_exit_costs_included": False, "execution_allowed": False,
            "source_kind": dataset.manifest["source_kind"], "dataset_fingerprint": dataset.fingerprint}


def advance_forward(original: dict, dataset: PriceDataset, now: datetime) -> dict:
    if original.get("mode") != "forward_paper":
        raise FreeDataError("historical replay cannot become a forward account")
    if now.tzinfo is None or now < datetime.fromisoformat(original["started_at"]):
        raise FreeDataError("invalid forward paper clock")
    if dataset.manifest["source_kind"] not in REAL_PRICE_SOURCES:
        raise FreeDataError("forward paper requires real archived prices")
    account = copy.deepcopy(original)
    config = PriceResearchConfig.model_validate(account["config"])
    if digest(account["config"]) != account["policy_fingerprint"]:
        raise FreeDataError("forward paper policy changed")
    rows = _scope(dataset, config)
    required = latest_available_session(now)
    if any(not values or max(values) != required for values in rows.values()):
        raise FreeDataError("forward paper is waiting for complete current daily prices")
    if any(prices[required].available_at > now for prices in rows.values()):
        raise FreeDataError("forward paper cannot use unpublished prices")
    if account["last_valued_date"]:
        previous = date.fromisoformat(account["last_valued_date"])
        for symbol, old_price in account["marks"].items():
            if previous not in rows[symbol] or not math.isclose(rows[symbol][previous].close, old_price, rel_tol=1e-7):
                raise FreeDataError("adjustment_vintage_changed; paper account requires reconciliation")
    begin = (next_session(date.fromisoformat(account["last_valued_date"])) if account["last_valued_date"]
             else datetime.fromisoformat(account["started_at"]).astimezone(EASTERN).date())
    if begin <= required:
        for day in sessions(begin, required):
            if any(day not in values for values in rows.values()):
                raise FreeDataError("forward paper valuation gap")
            plan = account["pending_plan"]
            if plan and plan["session"] == day.isoformat():
                execute_plan(account, plan, day, rows, config)
                account["pending_plan"] = None
            mark_account(account, day, rows, config)
    planned_day = next_open(now)
    last = account["last_rebalance_session"]
    due = last is None or len(sessions(date.fromisoformat(last), planned_day)) - 1 >= config.rebalance_sessions
    if account["pending_plan"] is None and due:
        ranking = rank_prices(dataset, config, now)
        plan = _plan(ranking, planned_day, dataset)
        account["pending_plan"] = plan
        account["decisions"].append(plan)
    account["last_dataset_fingerprint"] = dataset.fingerprint
    account["data_available_through"] = required.isoformat()
    return account
