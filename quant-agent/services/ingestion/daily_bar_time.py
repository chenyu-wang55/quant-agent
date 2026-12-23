"""Conservative daily-bar availability for close-published vendors."""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from services.execution.market_calendar import xnys_session


def close_published_at(day: date) -> datetime:
    session = xnys_session(day)
    if not session.is_trading_day:
        raise ValueError("daily vendor price is not an XNYS trading session")
    close = time.fromisoformat(session.close_time)
    return (datetime.combine(day, close, ZoneInfo("America/New_York")) + timedelta(minutes=15)).astimezone(timezone.utc)
