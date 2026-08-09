import pandas as pd

from backend.scanner.realtime_scanner import RealtimeScanner
from backend.scanner.pair_processor import PairProcessor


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
