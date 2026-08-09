from datetime import datetime, timezone

import pytest

from backend.scanner.timeframe_top_movers import (
    TIMEFRAME_MINUTES,
    TimeframeTopMovers,
    print_timeframe_top_movers,
)


REFERENCE_TIME = 28_800_000


class FakeSymbols:
    def build(self):
        return ["AAAUSDT", "BBBUSDT", "CCCUSDT", "AAAUSDT", "BAD"]


class FakeClient:
    def __init__(self):
        self.calls = []
        self.changes = {
            "AAAUSDT": 10,
            "BBBUSDT": -20,
            "CCCUSDT": 15,
        }

    def ticker_24hr(self):
        raise AssertionError("injected symbol providers must not fetch tickers")

    def candles(self, symbol, interval, limit, end_time):
        self.calls.append((symbol, interval, limit, end_time))
        duration = TIMEFRAME_MINUTES[interval] * 60 * 1000
        start_price = 100
        reference_price = start_price * (1 + self.changes[symbol] / 100)
        return [
            candle(REFERENCE_TIME - 2 * duration, start_price),
            candle(REFERENCE_TIME - duration, reference_price),
        ]


class TickerUniverseClient(FakeClient):
    def ticker_24hr(self):
        return [
            {"symbol": "AAAUSDT", "priceChangePercent": "-99999"},
            {"symbol": "BBBUSDT", "priceChangePercent": "99999"},
            {"symbol": "NOTUSDT", "priceChangePercent": "99999"},
        ]


def candle(open_time, close):
    return [open_time, "0", "0", "0", str(close), "0"]


def make_engine(client=None, **kwargs):
    return TimeframeTopMovers(
        client=client or FakeClient(),
        symbols_provider=FakeSymbols(),
        **kwargs,
    )


def test_percentage_calculation_positive_and_negative():
    duration = 15 * 60 * 1000
    positive = [
        candle(REFERENCE_TIME - 2 * duration, 100),
        candle(REFERENCE_TIME - duration, 125),
    ]
    negative = [
        candle(REFERENCE_TIME - 2 * duration, 100),
        candle(REFERENCE_TIME - duration, 80),
    ]

    assert TimeframeTopMovers._movement(positive, 15, REFERENCE_TIME) == 25
    assert TimeframeTopMovers._movement(negative, 15, REFERENCE_TIME) == -20


def test_mixed_sign_results_rank_by_absolute_movement():
    result = make_engine().get(limit=3, reference_time=REFERENCE_TIME)

    for movers in result["timeframes"].values():
        assert [mover["symbol"] for mover in movers] == [
            "BBBUSDT",
            "CCCUSDT",
            "AAAUSDT",
        ]
        assert [mover["change_percent"] for mover in movers] == pytest.approx(
            [-20, 15, 10]
        )


def test_all_timeframes_share_reference_timestamp_and_closed_boundary():
    client = FakeClient()
    result = make_engine(client=client).get(limit=1, reference_time=REFERENCE_TIME)

    assert result["reference_time"] == REFERENCE_TIME
    assert set(result["timeframes"]) == {"15m", "30m", "1h", "4h"}
    assert all(call[2:] == (2, REFERENCE_TIME - 1) for call in client.calls)


def test_latest_closed_common_boundary_uses_largest_timeframe():
    now = datetime.fromtimestamp((REFERENCE_TIME + 1234) / 1000, timezone.utc)
    engine = make_engine(clock=lambda: now)

    assert engine.resolve_reference_time() == REFERENCE_TIME


def test_injected_reference_time_must_be_aligned_to_common_boundary():
    engine = make_engine()

    with pytest.raises(ValueError, match="not aligned"):
        engine.get(reference_time=REFERENCE_TIME + 1)


def test_historical_datetime_reference_time_uses_production_path():
    client = FakeClient()
    reference = datetime.fromtimestamp(REFERENCE_TIME / 1000, timezone.utc)

    result = make_engine(client=client).get(limit=1, reference_time=reference)

    assert result["reference_time"] == REFERENCE_TIME
    assert len(client.calls) == 12


def test_24h_price_change_percent_is_not_used_for_ranking():
    client = TickerUniverseClient()
    engine = TimeframeTopMovers(client=client)

    result = engine.get(limit=2, reference_time=REFERENCE_TIME)

    assert [item["symbol"] for item in result["timeframes"]["15m"]] == [
        "BBBUSDT",
        "AAAUSDT",
    ]
    assert [
        item["change_percent"]
        for item in result["timeframes"]["15m"]
    ] == pytest.approx([-20, 10])


def test_repeated_historical_scans_are_deterministic():
    engine = make_engine()

    first = engine.get(limit=3, reference_time=REFERENCE_TIME)
    second = engine.get(limit=3, reference_time=REFERENCE_TIME)

    assert first == second


def test_output_has_four_sections_and_excludes_one_day(capsys):
    result = make_engine().get(limit=1, reference_time=REFERENCE_TIME)

    print_timeframe_top_movers(result)
    output = capsys.readouterr().out

    assert "15M TOP MOVERS" in output
    assert "30M TOP MOVERS" in output
    assert "1H TOP MOVERS" in output
    assert "4H TOP MOVERS" in output
    assert "1D TOP MOVERS" not in output
