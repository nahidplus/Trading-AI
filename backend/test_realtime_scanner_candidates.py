import pandas as pd
from datetime import datetime, timezone
from decimal import Decimal

from backend.scanner.realtime_scanner import RealtimeScanner
from backend.scanner.pair_processor import PairProcessor
from backend.scanner.display_formatter import DisplayFormatter
from backend.exchanges.binance.client import BinanceClient


def test_scanner_normalizes_duplicate_and_invalid_candidates():
    assert RealtimeScanner._normalize_symbols([
        "AAAUSDT",
        "AAAUSDT",
        None,
        "",
        "INVALID",
        "BBBUSDT",
    ]) == ["AAAUSDT", "BBBUSDT"]


def test_scanner_handles_empty_candidates():
    assert RealtimeScanner._normalize_symbols([]) == []
    assert RealtimeScanner._normalize_symbols(None) == []


def test_normal_scanner_persists_and_explicit_scan_can_disable_persistence():
    assert RealtimeScanner.__init__.__defaults__ == (None, True)


def test_directional_alignment_is_additive_pair_metadata():
    results = {
        timeframe: {
            "status": "NO_CROSS",
            "analysis": {
                "trend": {"trend": "BULLISH"}
            }
        }
        for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d")
    }

    alignment = RealtimeScanner._directional_alignment(results)

    assert alignment["direction"] == "BULLISH"
    assert alignment["aligned"] is True
    assert alignment["available_timeframes"] == [
        "1m", "5m", "15m", "1h", "4h", "1d"
    ]


def test_directional_alignment_reports_mixed_and_unavailable():
    mixed = {
        "1m": {
            "analysis": {"trend": {"trend": "BULLISH"}}
        },
        "15m": {
            "analysis": {"trend": {"trend": "BEARISH"}}
        }
    }

    assert RealtimeScanner._directional_alignment(mixed)["direction"] == "MIXED"
    assert RealtimeScanner._directional_alignment({})["direction"] == "UNAVAILABLE"


def test_pair_processor_maps_only_saved_crossovers_to_analysis_signals():
    assert PairProcessor._analysis_signal({
        "status": "SAVED",
        "direction": "UP"
    }) == "LONG"
    assert PairProcessor._analysis_signal({
        "status": "SAVED",
        "direction": "DOWN"
    }) == "SHORT"
    assert PairProcessor._analysis_signal({
        "status": "FILTERED",
        "direction": "UP"
    }) == "NONE"


def test_pair_processor_enrichment_preserves_pipeline_result(monkeypatch):
    processor = PairProcessor()
    candle_calls = []
    pipeline_calls = []
    pipeline_result = {
        "status": "SAVED",
        "direction": "UP",
        "candles_ago": 1,
        "event_time": 123,
        "alert": True,
        "previous_cross_gap": None,
        "recent_crosses": 0,
    }
    frame = pd.DataFrame({
        "open_time": list(range(10)),
        "close": [100.0] * 10,
        "volume": [10.0] * 10,
    })

    monkeypatch.setattr(
        processor.client,
        "candles",
        lambda **kwargs: candle_calls.append(kwargs) or []
    )
    monkeypatch.setattr(
        processor.processor,
        "process",
        lambda raw: frame.copy()
    )
    def process_pipeline(**kwargs):
        pipeline_calls.append(kwargs)
        return pipeline_result.copy()

    monkeypatch.setattr(
        processor.pipeline,
        "process",
        process_pipeline
    )

    result = processor.process(
        "BTCUSDT",
        "1m",
        persist=False
    )

    for key, value in pipeline_result.items():
        assert result[key] == value

    assert result["analysis"]["signal"]["signal"] == "LONG"
    assert result["analysis"]["signal"]["source"] == "scanner"
    assert candle_calls == [{
        "symbol": "BTCUSDT",
        "interval": "1m",
        "limit": 100
    }]
    assert len(pipeline_calls) == 1
    assert pipeline_calls[0]["persist"] is False


def test_pair_processor_analysis_failure_is_non_blocking(monkeypatch):
    processor = PairProcessor()
    pipeline_result = {
        "status": "SAVED",
        "direction": "DOWN",
        "candles_ago": 0,
        "event_time": 456,
        "alert": True,
        "previous_cross_gap": None,
        "recent_crosses": 0,
    }
    frame = pd.DataFrame({
        "open_time": list(range(10)),
        "close": [100.0] * 10,
        "volume": [10.0] * 10,
    })

    monkeypatch.setattr(
        processor.client,
        "candles",
        lambda **kwargs: []
    )
    monkeypatch.setattr(
        processor.processor,
        "process",
        lambda raw: frame.copy()
    )
    monkeypatch.setattr(
        processor.pipeline,
        "process",
        lambda **kwargs: pipeline_result.copy()
    )

    def fail_analysis(*args, **kwargs):
        raise RuntimeError("analysis failed")

    monkeypatch.setattr(
        "backend.scanner.pair_processor.analyze_market",
        fail_analysis
    )

    result = processor.process(
        "BTCUSDT",
        "1m",
        persist=False
    )

    for key, value in pipeline_result.items():
        assert result[key] == value

    assert result["analysis"] is None
    assert result["analysis_error"] == "analysis failed"


def test_binance_client_parses_current_funding_snapshot(monkeypatch):
    client = BinanceClient()
    monkeypatch.setattr(
        client.rest,
        "get_premium_index_raw",
        lambda symbol: (
            b'{"symbol":"BTCUSDT","lastFundingRate":"0.00010000",'
            b'"nextFundingTime":1786457700000}'
        ),
    )

    result = client.get_funding_rate("BTCUSDT")

    assert result["funding_rate"] == "0.00010000"
    assert result["next_funding_time"] == datetime(
        2026, 8, 11, 14, 15, tzinfo=timezone.utc
    )


def test_funding_formatter_shows_signed_percent_and_countdown():
    text = DisplayFormatter.funding_text(
        {
            "funding_rate": "0.00010000",
            "next_funding_time": datetime(
                2026, 8, 11, 14, 15, tzinfo=timezone.utc
            ),
        },
        now=datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc),
    )

    assert text == "Funding Rate: +0.0100%\nNext Funding: 2h 15m"


def test_pair_processor_funding_failure_is_non_blocking(monkeypatch):
    processor = PairProcessor()
    monkeypatch.setattr(
        processor.client,
        "get_funding_rate",
        lambda symbol: (_ for _ in ()).throw(RuntimeError("funding unavailable")),
    )

    result = processor.funding("BTCUSDT")

    assert result["funding_rate"] is None
    assert result["next_funding_time"] is None
    assert result["error"] == "funding unavailable"
    assert DisplayFormatter.funding_text(result) == (
        "Funding Rate: Unavailable\nNext Funding: Unavailable"
    )


def test_binance_client_parses_current_open_interest(monkeypatch):
    client = BinanceClient()
    monkeypatch.setattr(
        client.rest,
        "get_open_interest_raw",
        lambda symbol: (
            b'{"symbol":"BTCUSDT","openInterest":"352145.230",'
            b'"time":1786449600000}'
        ),
    )

    result = client.get_open_interest("BTCUSDT")

    assert result["open_interest"] == "352145.230"
    assert result["open_interest_time"] == datetime(
        2026, 8, 11, 12, 0, tzinfo=timezone.utc
    )


def test_open_interest_formatter_preserves_decimal_value_and_time():
    text = DisplayFormatter.open_interest_text({
        "open_interest": "352145.230",
        "open_interest_time": datetime(
            2026, 8, 11, 12, 0, tzinfo=timezone.utc
        ),
    })

    assert text == (
        "Open Interest: 352145.230\n"
        "OI Time: 2026-08-11 12:00:00 UTC"
    )


def test_pair_processor_open_interest_failure_is_non_blocking(monkeypatch):
    processor = PairProcessor()
    monkeypatch.setattr(
        processor.client,
        "get_open_interest",
        lambda symbol: (_ for _ in ()).throw(RuntimeError("oi unavailable")),
    )

    result = processor.open_interest("BTCUSDT")

    assert result["open_interest"] is None
    assert result["open_interest_time"] is None
    assert result["error"] == "oi unavailable"
    assert DisplayFormatter.open_interest_text(result) == (
        "Open Interest: Unavailable"
    )


def test_binance_client_calculates_oi_changes_from_sorted_raw_series(monkeypatch):
    client = BinanceClient()
    calls = []

    def history(symbol, period, limit):
        calls.append((symbol, period, limit))
        return (
            b'[{"symbol":"BTCUSDT","sumOpenInterest":"120.0",'
            b'"sumOpenInterestValue":"0","timestamp":2000},'
            b'{"symbol":"BTCUSDT","sumOpenInterest":"100.0",'
            b'"sumOpenInterestValue":"0","timestamp":1000}]'
        )

    monkeypatch.setattr(client.rest, "get_open_interest_hist_raw", history)

    result = client.get_open_interest_changes("BTCUSDT")

    assert result["changes"] == {
        "15m": Decimal("20.0"),
        "1h": Decimal("20.0"),
        "4h": Decimal("20.0"),
    }
    assert result["errors"] == {}
    assert calls == [
        ("BTCUSDT", "15m", 2),
        ("BTCUSDT", "1h", 2),
        ("BTCUSDT", "4h", 2),
    ]


def test_open_interest_formatter_adds_changes_before_timestamp():
    text = DisplayFormatter.open_interest_text(
        {
            "open_interest": "2787985.52",
            "open_interest_time": datetime(
                2026, 8, 12, 13, 32, 48, tzinfo=timezone.utc
            ),
        },
        {
            "changes": {
                "15m": Decimal("0.8"),
                "1h": Decimal("-1.2"),
                "4h": Decimal("3.5"),
            }
        },
    )

    assert text == (
        "Open Interest: 2787985.52\n"
        "OI Change:\n"
        "15m: +0.80%\n"
        "1h: -1.20%\n"
        "4h: +3.50%\n"
        "OI Time: 2026-08-12 13:32:48 UTC"
    )


def test_open_interest_change_failures_are_partial_and_non_blocking(monkeypatch):
    client = BinanceClient()

    def history(symbol, period, limit):
        if period == "1h":
            raise RuntimeError("history unavailable")
        return (
            b'[{"sumOpenInterest":"100","timestamp":1},'
            b'{"sumOpenInterest":"110","timestamp":2}]'
        )

    monkeypatch.setattr(client.rest, "get_open_interest_hist_raw", history)

    result = client.get_open_interest_changes("BTCUSDT")

    assert result["changes"]["15m"] == Decimal("10.0")
    assert result["changes"]["1h"] is None
    assert result["changes"]["4h"] == Decimal("10.0")
    assert result["errors"] == {"1h": "history unavailable"}
