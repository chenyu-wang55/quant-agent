"""Free native Yahoo chart evidence, fully adjusted economic price units.

The next-session midnight delay is a conservative research convention, not a
claim that Yahoo publishes immutable historical point-in-time vintages.
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx2 as httpx

from services.ingestion.free_sources import normalized_ticker
from services.ingestion.sec_facts import FreeDataError
from services.research.price_data import EASTERN, PriceBar, next_session, sessions


def normalize_yahoo(payload: dict[str, Any], symbol: str, start: date, end: date) -> tuple[PriceBar, ...]:
    try:
        chart = payload["chart"]
        if chart.get("error") is not None or len(chart["result"]) != 1:
            raise ValueError("chart error or ambiguous result")
        result = chart["result"][0]
        meta = result["meta"]
        if (meta["symbol"] != normalized_ticker(symbol) or meta["currency"] != "USD"
                or meta["exchangeTimezoneName"] != "America/New_York" or meta["dataGranularity"] != "1d"
                or meta["instrumentType"] not in {"EQUITY", "ETF"}):
            raise ValueError("symbol, currency, timezone or frequency mismatch")
        timestamps = result["timestamp"]
        quote = result["indicators"]["quote"][0]
        adjusted = result["indicators"]["adjclose"][0]["adjclose"]
        fields = ("open", "high", "low", "close", "volume")
        if not timestamps or len(adjusted) != len(timestamps) or any(len(quote[k]) != len(timestamps) for k in fields):
            raise ValueError("incomplete price columns")
        expected = sessions(start, end)
        if not expected:
            raise ValueError("no exchange sessions")
        expected_set = set(expected)
        following = dict(zip(expected[:-1], expected[1:]))
        following[expected[-1]] = next_session(expected[-1])
        bars = {}
        for index, timestamp in enumerate(timestamps):
            if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
                raise ValueError("invalid timestamp")
            day = datetime.fromtimestamp(timestamp, timezone.utc).astimezone(EASTERN).date()
            if not start <= day <= end:
                continue
            if day not in expected_set or day in bars:
                raise ValueError("duplicate or non-session date")
            if adjusted[index] is None or any(quote[key][index] is None for key in fields):
                raise FreeDataError(f"{symbol} incomplete daily prices on {day}; no price filling allowed")
            values = {key: float(quote[key][index]) for key in fields}
            adjclose = float(adjusted[index])
            if (not all(math.isfinite(v) for v in [*values.values(), adjclose])
                    or min(values[k] for k in fields if k != "volume") <= 0
                    or adjclose <= 0 or values["volume"] < 0):
                raise ValueError("invalid price or adjustment")
            if (values["high"] < max(values["open"], values["close"])
                    or values["low"] > min(values["open"], values["close"])
                    or values["high"] < values["low"]):
                raise ValueError("inconsistent OHLC")
            # Yahoo quote OHLC is split-adjusted. Apply its native dividend
            # adjustment factor uniformly; do not credit dividends again.
            factor = adjclose / values["close"]
            for key in fields:
                if key != "volume":
                    values[key] *= factor
            available = datetime.combine(following[day], datetime.min.time(), EASTERN).astimezone(timezone.utc)
            bars[day] = PriceBar(day=day, available_at=available, **values)
        missing = expected_set - bars.keys()
        if missing:
            raise FreeDataError(f"{symbol} missing {len(missing)} research sessions, first {min(missing)}")
        return tuple(bars[day] for day in expected)
    except FreeDataError:
        raise
    except (KeyError, TypeError, ValueError, IndexError, OverflowError) as exc:
        raise FreeDataError("Yahoo native chart failed daily-price validation") from exc


class YahooPriceClient:
    """One bounded request per symbol; no identity rotation or limit retries."""

    def __init__(self, *, transport: httpx.BaseTransport | None = None):
        self.client = httpx.Client(timeout=40, transport=transport, follow_redirects=False,
                                   headers={"User-Agent": "quant-agent-personal-research/1.0"})

    def __enter__(self) -> YahooPriceClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.client.close()

    def daily(self, symbol: str, start: date, end: date) -> bytes:
        symbol = normalized_ticker(symbol)
        params = {"period1": int(datetime.combine(start, datetime.min.time(), timezone.utc).timestamp()),
                  "period2": int(datetime.combine(end + timedelta(days=1), datetime.min.time(), timezone.utc).timestamp()),
                  "interval": "1d", "events": "div,splits", "includeAdjustedClose": "true"}
        try:
            response = self.client.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}", params=params)
        except httpx.HTTPError as exc:
            raise FreeDataError("Yahoo daily request failed") from exc
        if response.status_code != 200:
            raise FreeDataError(f"Yahoo daily source unavailable (HTTP {response.status_code}); stopped without retry")
        try:
            payload = json.loads(response.content)
        except (ValueError, TypeError) as exc:
            raise FreeDataError("Yahoo daily response is not valid native JSON") from exc
        normalize_yahoo(payload, symbol, start, end)
        return response.content
