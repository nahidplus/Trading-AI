from datetime import datetime, timezone

from backend.config.watchlist import EXCLUDED_PAIRS, EXCLUDED_QUOTES
from backend.exchanges.binance.client import BinanceClient


TIMEFRAME_MINUTES = {
    "15m": 15,
    "30m": 30,
    "1h": 60,
    "4h": 240,
}


class TimeframeTopMovers:
    """Rank Futures symbols using closed historical candle movement.

    Prices are candle closes. ``reference_time`` is an open-time boundary,
    and the measured interval is the fully closed candle ending at that
    boundary: start is the close at T - 2*duration and reference is the close
    at T - duration. When omitted, T is the latest boundary before now for the
    largest requested timeframe, keeping all timeframe windows aligned.
    """

    def __init__(self, client=None, symbols_provider=None, clock=None):
        self.client = client or BinanceClient()
        self.symbols_provider = symbols_provider
        self.clock = clock or (lambda: datetime.now(timezone.utc))

    def get(self, limit=10, reference_time=None):
        self._validate_limit(limit)
        reference_time = self.resolve_reference_time(reference_time)
        symbols = self._eligible_symbols()
        result = {}

        for timeframe, minutes in TIMEFRAME_MINUTES.items():
            movers = []

            for symbol in symbols:
                try:
                    candles = self.client.candles(
                        symbol=symbol,
                        interval=timeframe,
                        limit=2,
                        end_time=reference_time - 1,
                    )
                    movement = self._movement(
                        candles,
                        minutes,
                        reference_time,
                    )
                except (KeyError, TypeError, ValueError, IndexError):
                    continue

                if movement is not None:
                    movers.append({
                        "symbol": symbol,
                        "change_percent": movement,
                    })

            movers.sort(
                key=lambda mover: abs(mover["change_percent"]),
                reverse=True,
            )
            result[timeframe] = [
                {"rank": rank, **mover}
                for rank, mover in enumerate(movers[:limit], start=1)
            ]

        return {
            "reference_time": reference_time,
            "timeframes": result,
        }

    def resolve_reference_time(self, reference_time=None):
        if reference_time is not None:
            reference_time = self._timestamp_ms(reference_time)
            if reference_time % self._largest_interval_ms() != 0:
                raise ValueError("reference_time is not aligned to a candle boundary")
            return reference_time

        now_ms = int(self.clock().timestamp() * 1000)
        interval_ms = self._largest_interval_ms()
        return now_ms - (now_ms % interval_ms)

    def _eligible_symbols(self):
        if self.symbols_provider is None:
            # The 24-hour endpoint is used only as an available Futures symbol
            # universe. Ranking is calculated exclusively from candle closes.
            symbols = [
                ticker.get("symbol")
                for ticker in self.client.ticker_24hr()
                if isinstance(ticker, dict)
            ]
        else:
            symbols = self.symbols_provider.build()
        return [
            symbol
            for symbol in dict.fromkeys(symbols)
            if self._is_eligible_symbol(symbol)
        ]

    @staticmethod
    def _is_eligible_symbol(symbol):
        return (
            isinstance(symbol, str)
            and symbol.endswith("USDT")
            and symbol not in EXCLUDED_PAIRS
            and not any(symbol.endswith(quote) for quote in EXCLUDED_QUOTES)
        )

    @staticmethod
    def _movement(candles, duration_minutes, reference_time):
        if not isinstance(candles, list):
            return None

        interval_ms = duration_minutes * 60 * 1000
        starts = {
            reference_time - (2 * interval_ms),
            reference_time - interval_ms,
        }
        closes = {}

        for candle in candles:
            if not isinstance(candle, (list, tuple)) or len(candle) < 5:
                continue
            open_time = int(candle[0])
            if open_time in starts:
                closes[open_time] = float(candle[4])

        start_price = closes.get(reference_time - (2 * interval_ms))
        reference_price = closes.get(reference_time - interval_ms)

        if start_price is None or reference_price is None or start_price == 0:
            return None

        return ((reference_price - start_price) / start_price) * 100

    def _largest_interval_ms(self):
        return max(TIMEFRAME_MINUTES.values()) * 60 * 1000

    @staticmethod
    def _validate_limit(limit):
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be a positive integer")

    @staticmethod
    def _timestamp_ms(value):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return int(value.timestamp() * 1000)
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError("reference_time must be a timestamp or datetime")
        return int(value)


def print_timeframe_top_movers(movers):
    for timeframe in TIMEFRAME_MINUTES:
        print(f"{timeframe.upper()} TOP MOVERS")
        print(f"{'#':<4}{'Symbol':<16}{'Change':>14}")
        print("-" * 34)
        for mover in movers["timeframes"][timeframe]:
            print(
                f"{mover['rank']:<4}"
                f"{mover['symbol']:<16}"
                f"{mover['change_percent']:>+12.4f}%"
            )
        print()


def main():
    print_timeframe_top_movers(TimeframeTopMovers().get())


if __name__ == "__main__":
    main()
