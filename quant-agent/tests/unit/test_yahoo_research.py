"""Synthetic native-transport contracts, not real market acceptance evidence."""
import copy
from datetime import date, datetime, timezone

import httpx2 as httpx
import pytest

from services.ingestion.sec_facts import FreeDataError
from services.ingestion.yahoo_prices import YahooPriceClient, normalize_yahoo
from services.research.price_data import canonical, load_price_dataset, save_price_dataset


def native():
    return {"chart": {"error": None, "result": [{
        "meta": {"symbol": "AAPL", "currency": "USD", "exchangeTimezoneName": "America/New_York",
                 "dataGranularity": "1d", "instrumentType": "EQUITY"},
        "timestamp": [int(datetime(2025, 1, d, 14, 30, tzinfo=timezone.utc).timestamp()) for d in (2, 3)],
        "indicators": {"quote": [{"open": [100, 100], "high": [110, 110], "low": [90, 90],
                                  "close": [100, 100], "volume": [1000, 1000]}],
                       "adjclose": [{"adjclose": [50, 100]}]},
    }]}}


def normalize(payload):
    return normalize_yahoo(payload, "AAPL", date(2025, 1, 2), date(2025, 1, 3))


def test_native_adjustment_applies_to_all_ohlc_and_no_double_dividend():
    payload = native()
    payload["chart"]["result"][0]["events"] = {"dividends": {"x": {"amount": 50}}}
    bars = normalize(payload)
    assert (bars[0].open, bars[0].high, bars[0].low, bars[0].close) == (50, 55, 45, 50)
    assert bars[0].volume == 1000 and bars[1].close == 100
    assert bars[1].available_at.isoformat() == "2025-01-06T05:00:00+00:00"


@pytest.mark.parametrize("kind", ["null_close", "null_adjusted", "nan", "missing", "duplicate", "timezone",
                                  "currency", "symbol", "frequency", "ohlc", "error", "short_column"])
def test_invalid_native_evidence_is_never_filled_or_accepted(kind):
    payload = native()
    result = payload["chart"]["result"][0]
    quote = result["indicators"]["quote"][0]
    if kind == "null_close":
        quote["close"][-1] = None
    elif kind == "null_adjusted":
        result["indicators"]["adjclose"][0]["adjclose"][-1] = None
    elif kind == "nan":
        quote["volume"][-1] = float("nan")
    elif kind == "missing":
        result["timestamp"][1] += 86400 * 3
    elif kind == "duplicate":
        result["timestamp"][1] = result["timestamp"][0]
    elif kind in {"timezone", "currency", "symbol", "frequency"}:
        key = {"timezone": "exchangeTimezoneName", "frequency": "dataGranularity"}.get(kind, kind)
        result["meta"][key] = "INVALID"
    elif kind == "ohlc":
        quote["high"][-1] = 1
    elif kind == "error":
        payload["chart"]["error"] = {"description": "unavailable"}
    elif kind == "short_column":
        quote["open"].pop()
    with pytest.raises(FreeDataError):
        normalize(payload)


def test_real_yahoo_archive_preserves_native_bytes_and_detects_mutation(tmp_path):
    raw = canonical(native())
    path, dataset = save_price_dataset({"AAPL": raw}, start=date(2025, 1, 2), end=date(2025, 1, 3),
                                      output_dir=tmp_path, source_kind="real_yahoo")
    assert dataset.manifest["source_kind"] == "real_yahoo"
    assert dataset.manifest["adjustment_method"] == "native_adjclose_over_close_applied_to_OHLC"
    assert (path / "AAPL.json").read_bytes() == raw
    assert load_price_dataset(path).bars == dataset.bars
    changed = copy.deepcopy(native())
    changed["chart"]["result"][0]["indicators"]["quote"][0]["close"][0] = 99
    (path / "AAPL.json").write_bytes(canonical(changed))
    with pytest.raises(FreeDataError, match="bytes changed"):
        load_price_dataset(path)


def test_client_preserves_response_and_request_contract():
    def handle(request):
        assert request.url.host == "query1.finance.yahoo.com"
        assert request.url.params["period2"] == str(int(datetime(2025, 1, 4, tzinfo=timezone.utc).timestamp()))
        assert request.url.params["includeAdjustedClose"] == "true"
        return httpx.Response(200, content=canonical(native()))

    with YahooPriceClient(transport=httpx.MockTransport(handle)) as client:
        assert client.daily("AAPL", date(2025, 1, 2), date(2025, 1, 3)) == canonical(native())


@pytest.mark.parametrize("status", [401, 403, 429, 500])
def test_client_stops_on_limit_or_source_failure_without_retry(status):
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(status)

    with YahooPriceClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(FreeDataError, match=str(status)):
            client.daily("AAPL", date(2025, 1, 2), date(2025, 1, 3))
    assert len(calls) == 1


def test_client_distinguishes_invalid_json_from_incomplete_data():
    for body, reason in [(b"<html>unavailable</html>", "native JSON"),
                         (canonical(native()).replace(b'100,\n', b'null,\n', 1), "incomplete daily")]:
        with YahooPriceClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=body))) as client:
            with pytest.raises(FreeDataError, match=reason):
                client.daily("AAPL", date(2025, 1, 2), date(2025, 1, 3))
