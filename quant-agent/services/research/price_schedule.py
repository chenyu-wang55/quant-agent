"""Trading-session and publisher-aware dates for current daily research."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from services.execution.market_calendar import xnys_session
from services.ingestion.sec_facts import FreeDataError
from services.research.price_data import EASTERN, next_session
from services.research.price_only import PriceResearchConfig


def publication_at(day: date) -> datetime:
    return datetime.combine(next_session(day), datetime.min.time(), EASTERN).astimezone(timezone.utc)


def latest_available_session(now: datetime) -> date:
    if now.tzinfo is None:
        raise FreeDataError("current research time requires an explicit timezone")
    local = now.astimezone(EASTERN)
    for offset in range(1, 20):
        candidate = local.date() - timedelta(days=offset)
        session = xnys_session(candidate)
        if session.holiday_name == "XNYS calendar unavailable":
            raise FreeDataError("current research date is outside the exchange calendar")
        if session.is_trading_day and publication_at(candidate) <= now:
            return candidate
    raise FreeDataError("cannot identify a published daily-price session")


def current_config(config: PriceResearchConfig, now: datetime) -> PriceResearchConfig:
    day = latest_available_session(now)
    payload = config.model_dump(mode="json")
    payload.update(data_end=day.isoformat(), selection_at=publication_at(day).isoformat())
    return PriceResearchConfig.model_validate(payload)


def freshness(data_date: str, now: datetime) -> dict:
    required = latest_available_session(now)
    actual = date.fromisoformat(data_date)
    if actual > required:
        raise FreeDataError("report uses a daily session not yet published")
    return {"status": "current" if actual == required else "stale",
            "required_data_date": required.isoformat(), "data_date": actual.isoformat(),
            "checked_at": now.astimezone(timezone.utc).isoformat()}
