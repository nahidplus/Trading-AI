from backend.config.watchlist import EXCLUDED_PAIRS, EXCLUDED_QUOTES
from backend.exchanges.binance.client import BinanceClient


class TopMover:
    """Rank Binance Futures USDT contracts by 24-hour price change."""

    def __init__(self, client=None):
        self.client = client or BinanceClient()

    def get(self, limit=10):
        if limit < 1:
            raise ValueError("limit must be at least 1")

        gainers = []
        losers = []

        for ticker in self.client.ticker_24hr():
            symbol = ticker.get("symbol", "")

            if not self._is_included(symbol):
                continue

            try:
                change = float(ticker["priceChangePercent"])
                price = float(ticker["lastPrice"])
                quote_volume = float(ticker["quoteVolume"])
            except (KeyError, TypeError, ValueError):
                continue

            mover = {
                "symbol": symbol,
                "change": change,
                "price": price,
                "quote_volume": quote_volume,
            }

            if change > 0:
                gainers.append(mover)
            elif change < 0:
                losers.append(mover)

        gainers.sort(key=lambda mover: mover["change"], reverse=True)
        losers.sort(key=lambda mover: mover["change"])

        return {
            "gainers": self._rank(gainers[:limit]),
            "losers": self._rank(losers[:limit]),
        }

    @staticmethod
    def _is_included(symbol):
        return (
            symbol.endswith("USDT")
            and symbol not in EXCLUDED_PAIRS
            and not any(symbol.endswith(quote) for quote in EXCLUDED_QUOTES)
        )

    @staticmethod
    def _rank(movers):
        return [
            {"rank": rank, **mover}
            for rank, mover in enumerate(movers, start=1)
        ]

    def print(self, limit=10):
        movers = self.get(limit)

        self._print_section("TOP GAINERS", movers["gainers"])
        print()
        self._print_section("TOP LOSERS", movers["losers"])

        return movers

    @staticmethod
    def _print_section(title, movers):
        print(title)
        print(f"{'#':<4}{'Symbol':<16}{'Change':>10}{'Price':>16}{'Volume (USDT)':>20}")
        print("-" * 66)

        for mover in movers:
            print(
                f"{mover['rank']:<4}"
                f"{mover['symbol']:<16}"
                f"{mover['change']:>+9.2f}%"
                f"{mover['price']:>16g}"
                f"{mover['quote_volume']:>20,.0f}"
            )


def main():
    TopMover().print()


if __name__ == "__main__":
    main()
