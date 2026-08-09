from backend.cache.file_cache import FileCache
from backend.market_data.public_market_data_delivery import (
    PublicMarketDataDelivery,
)


FOUR_HOURS_MS = 4 * 60 * 60 * 1000


class MutableClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value


class FakePublicMarketData:
    def __init__(self, clock):
        self.clock = clock
        self.top_mover_calls = []
        self.ticker_calls = 0
        self.fail_top_movers = False
        self.fail_tickers = False

    def resolve_top_movers_reference_time(self, reference_time=None):
        if reference_time is not None:
            if reference_time % FOUR_HOURS_MS:
                raise ValueError("reference_time is not aligned")
            return reference_time
        now_ms = int(self.clock() * 1000)
        return now_ms - (now_ms % FOUR_HOURS_MS)

    def get_top_movers(self, reference_time=None):
        self.top_mover_calls.append(reference_time)
        if self.fail_top_movers:
            raise RuntimeError("top movers failed")
        return {
            "15m": [{"symbol": f"M{reference_time}"}],
            "30m": [],
            "1h": [],
            "4h": [],
        }

    def get_ticker_rankings(self):
        self.ticker_calls += 1
        if self.fail_tickers:
            raise RuntimeError("tickers failed")
        return {
            "top_gainers": [{"symbol": f"G{self.ticker_calls}"}],
            "top_losers": [{"symbol": f"L{self.ticker_calls}"}],
        }


def make_delivery(tmp_path, clock, market_data=None):
    market_data = market_data or FakePublicMarketData(clock)
    cache = FileCache(
        cache_dir=tmp_path,
        clock=clock,
        error_retry_seconds=30,
    )
    return (
        PublicMarketDataDelivery(
            market_data=market_data,
            cache=cache,
            clock=clock,
        ),
        market_data,
    )


def test_delivery_preserves_public_response_contract(tmp_path):
    clock = MutableClock(FOUR_HOURS_MS / 1000)
    delivery, _ = make_delivery(tmp_path, clock)

    result = delivery.get()

    assert set(result) == {"top_movers", "top_gainers", "top_losers"}
    assert set(result["top_movers"]) == {"15m", "30m", "1h", "4h"}
    assert "1d" not in result["top_movers"]


def test_top_movers_reuse_same_boundary_and_refresh_new_boundary(tmp_path):
    clock = MutableClock((FOUR_HOURS_MS + 1000) / 1000)
    delivery, market_data = make_delivery(tmp_path, clock)

    first = delivery.get()
    clock.value += 60
    second = delivery.get()
    clock.value = ((2 * FOUR_HOURS_MS) + 1000) / 1000
    third = delivery.get()

    assert first["top_movers"] == second["top_movers"]
    assert third["top_movers"] != first["top_movers"]
    assert market_data.top_mover_calls == [FOUR_HOURS_MS, 2 * FOUR_HOURS_MS]


def test_historical_reference_time_has_deterministic_cache_key(tmp_path):
    clock = MutableClock(100_000)
    delivery, market_data = make_delivery(tmp_path, clock)

    first = delivery.get(reference_time=FOUR_HOURS_MS)
    clock.value += 10_000
    second = delivery.get(reference_time=FOUR_HOURS_MS)
    delivery.get(reference_time=2 * FOUR_HOURS_MS)

    assert first["top_movers"] == second["top_movers"]
    assert market_data.top_mover_calls == [FOUR_HOURS_MS, 2 * FOUR_HOURS_MS]


def test_ticker_rankings_reuse_for_60_seconds_and_refresh_together(tmp_path):
    clock = MutableClock((FOUR_HOURS_MS / 1000) + 1)
    delivery, market_data = make_delivery(tmp_path, clock)

    first = delivery.get()
    clock.value += 30
    second = delivery.get()
    clock.value += 30
    third = delivery.get()

    assert first["top_gainers"] == second["top_gainers"]
    assert first["top_losers"] == second["top_losers"]
    assert third["top_gainers"] != first["top_gainers"]
    assert third["top_losers"] != first["top_losers"]
    assert market_data.ticker_calls == 2


def test_cache_is_reused_by_new_delivery_instance(tmp_path):
    clock = MutableClock((FOUR_HOURS_MS / 1000) + 1)
    first, market_data = make_delivery(tmp_path, clock)
    first_result = first.get()

    second, _ = make_delivery(tmp_path, clock, market_data=market_data)
    second_result = second.get()

    assert second_result == first_result
    assert market_data.top_mover_calls == [FOUR_HOURS_MS]
    assert market_data.ticker_calls == 1


def test_delivery_returns_stale_sections_when_refresh_fails(tmp_path):
    clock = MutableClock((FOUR_HOURS_MS / 1000) + 1)
    delivery, market_data = make_delivery(tmp_path, clock)
    first = delivery.get()

    market_data.fail_top_movers = True
    market_data.fail_tickers = True
    clock.value = ((2 * FOUR_HOURS_MS) + 1) / 1000
    second = delivery.get()

    assert second == first
    assert market_data.top_mover_calls == [FOUR_HOURS_MS, 2 * FOUR_HOURS_MS]
    assert market_data.ticker_calls == 2
