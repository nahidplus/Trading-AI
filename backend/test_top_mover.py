from backend.scanner.top_mover import TopMover


class FakeClient:
    def ticker_24hr(self):
        return [
            {
                "symbol": "AAAUSDT",
                "priceChangePercent": "5.5",
                "lastPrice": "10",
                "quoteVolume": "1000",
            },
            {
                "symbol": "BBBUSDT",
                "priceChangePercent": "12.25",
                "lastPrice": "20",
                "quoteVolume": "2000",
            },
            {
                "symbol": "CCCUSDT",
                "priceChangePercent": "-3.5",
                "lastPrice": "30",
                "quoteVolume": "3000",
            },
            {
                "symbol": "DDDUSDT",
                "priceChangePercent": "-9.75",
                "lastPrice": "40",
                "quoteVolume": "4000",
            },
            {
                "symbol": "EEEUSDC",
                "priceChangePercent": "50",
                "lastPrice": "50",
                "quoteVolume": "5000",
            },
            {"symbol": "BROKENUSDT", "priceChangePercent": "invalid"},
        ]


def test_top_mover_ranks_futures_gainers_and_losers():
    result = TopMover(client=FakeClient()).get(limit=2)

    assert [item["symbol"] for item in result["gainers"]] == [
        "BBBUSDT",
        "AAAUSDT",
    ]
    assert [item["symbol"] for item in result["losers"]] == [
        "DDDUSDT",
        "CCCUSDT",
    ]
    assert [item["rank"] for item in result["gainers"]] == [1, 2]
    assert result["losers"][0]["change"] == -9.75
    assert result["gainers"][0]["price"] == 20.0
    assert result["gainers"][0]["quote_volume"] == 2000.0


def test_top_mover_rejects_invalid_limit():
    try:
        TopMover(client=FakeClient()).get(limit=0)
    except ValueError as error:
        assert str(error) == "limit must be at least 1"
    else:
        raise AssertionError("Expected ValueError")
