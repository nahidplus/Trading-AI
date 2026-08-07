from backend.exchanges.binance.client import BinanceClient

from backend.config.watchlist import (
    EXCLUDED_PAIRS,
    EXCLUDED_QUOTES,
    TARGET_SCAN_COUNT,
)


class WatchlistBuilder:

    def __init__(self):

        self.client = BinanceClient()

    def build(self):

        tickers = self.client.ticker_24hr()

        futures = []

        for item in tickers:

            symbol = item["symbol"]

            if not symbol.endswith("USDT"):
                continue

            skip = False

            for quote in EXCLUDED_QUOTES:

                if symbol.endswith(quote):
                    skip = True
                    break

            if skip:
                continue

            if symbol in EXCLUDED_PAIRS:
                continue

            futures.append(
                (
                    symbol,
                    float(item["quoteVolume"])
                )
            )

        futures.sort(
            key=lambda x: x[1],
            reverse=True
        )

        return [
            symbol
            for symbol, _
            in futures[:TARGET_SCAN_COUNT]
        ]