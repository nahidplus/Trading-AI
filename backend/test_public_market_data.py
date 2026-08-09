from backend.market_data.public_market_data import PublicMarketData


class FakeTimeframeMovers:
    def __init__(self, result):
        self.result = result
        self.calls = []

    def get(self, limit, reference_time):
        self.calls.append((limit, reference_time))
        return self.result


class FakeTickerMovers:
    def __init__(self, result):
        self.result = result
        self.calls = []

    def get(self, limit):
        self.calls.append(limit)
        return self.result


def test_public_interface_has_fixed_sections_and_delegates():
    timeframe = FakeTimeframeMovers({
        "timeframes": {
            "15m": [{"symbol": "A", "change_percent": 1}],
            "30m": [{"symbol": "B", "change_percent": -2}],
            "1h": [{"symbol": "C", "change_percent": 3}],
            "4h": [{"symbol": "D", "change_percent": -4}],
            "1d": [{"symbol": "UNEXPECTED"}],
        }
    })
    tickers = FakeTickerMovers({
        "gainers": [{"rank": 1, "symbol": "GAIN", "change": 9}],
        "losers": [{"rank": 1, "symbol": "LOSS", "change": -8}],
    })

    result = PublicMarketData(
        timeframe_movers=timeframe,
        ticker_movers=tickers,
    ).get(reference_time=123)

    assert set(result) == {"top_movers", "top_gainers", "top_losers"}
    assert set(result["top_movers"]) == {"15m", "30m", "1h", "4h"}
    assert "1d" not in result["top_movers"]
    assert result["top_gainers"] == [{"rank": 1, "symbol": "GAIN", "change": 9}]
    assert result["top_losers"] == [{"rank": 1, "symbol": "LOSS", "change": -8}]
    assert timeframe.calls == [(10, 123)]
    assert tickers.calls == [50]


def test_public_interface_preserves_underlying_records_and_limits():
    timeframe_records = {
        "15m": [{"rank": index, "symbol": f"M{index}"} for index in range(20)],
    }
    ticker_records = {
        "gainers": [{"rank": index, "symbol": f"G{index}"} for index in range(60)],
        "losers": [{"rank": index, "symbol": f"L{index}"} for index in range(60)],
    }

    result = PublicMarketData(
        timeframe_movers=FakeTimeframeMovers({"timeframes": timeframe_records}),
        ticker_movers=FakeTickerMovers(ticker_records),
    ).get()

    assert len(result["top_movers"]["15m"]) == 10
    assert len(result["top_gainers"]) == 50
    assert len(result["top_losers"]) == 50
    assert result["top_movers"]["15m"][0] is timeframe_records["15m"][0]
    assert result["top_gainers"][0] is ticker_records["gainers"][0]


def test_malformed_or_empty_underlying_results_are_safe():
    result = PublicMarketData(
        timeframe_movers=FakeTimeframeMovers(None),
        ticker_movers=FakeTickerMovers({"gainers": None, "losers": "bad"}),
    ).get()

    assert result == {
        "top_movers": {"15m": [], "30m": [], "1h": [], "4h": []},
        "top_gainers": [],
        "top_losers": [],
    }


def test_public_interface_is_read_only_aggregation():
    class NoWriteEngine(FakeTimeframeMovers):
        def get(self, limit, reference_time):
            assert limit == 10
            return {"timeframes": {}}

    result = PublicMarketData(
        timeframe_movers=NoWriteEngine(None),
        ticker_movers=FakeTickerMovers({}),
    ).get()

    assert result["top_gainers"] == []
    assert result["top_losers"] == []
