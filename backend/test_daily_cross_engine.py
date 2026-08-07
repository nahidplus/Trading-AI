import time

from backend.daily.daily_cross_engine import DailyCrossEngine
from backend.database.daily_cross_journal import DailyCrossJournal


DAY_MS = 24 * 60 * 60 * 1000


class FakeBinanceClient:

    def __init__(self, candles):

        self.candles_data = candles

    def candles(self, symbol, interval, limit):

        assert symbol == "BTCUSDT"
        assert interval == "1d"
        assert limit == 200

        return self.candles_data


class FakeWatchlistBuilder:

    def build(self):

        return ["BTCUSDT"]


def make_candles():

    start = int(time.time() * 1000) - 90 * DAY_MS
    closes = [100] * 30 + [80] * 30 + [120] * 30

    return [
        [
            start + index * DAY_MS,
            str(close),
            str(close + 1),
            str(close - 1),
            str(close),
            "1000",
            start + (index + 1) * DAY_MS - 1,
            "100000",
            10,
            "500",
            "50000",
            "0",
        ]
        for index, close in enumerate(closes)
    ]


def test_daily_cross_is_persistent_and_idempotent(tmp_path):
    journal = DailyCrossJournal(tmp_path / "daily_cross.db")
    engine = DailyCrossEngine(
        client=FakeBinanceClient(make_candles()),
        watchlist_builder=FakeWatchlistBuilder(),
        journal=journal,
    )

    first_result = engine.scan()
    second_result = engine.scan()

    assert len(first_result) == 1
    assert first_result[0]["direction"] == "UP"
    assert first_result[0]["saved"] is True
    assert first_result[0]["days_since"] >= 0
    assert second_result[0]["saved"] is False
    assert len(engine.get_events("BTCUSDT")) == 1
