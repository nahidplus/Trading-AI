from backend.exchanges.binance.rest import BinanceREST


class BinanceClient:

    def __init__(self):

        self.rest = BinanceREST()

    def candles(
        self,
        symbol,
        interval,
        limit=100,
        end_time=None
    ):

        return self.rest.get_klines(
            symbol,
            interval,
            limit,
            end_time
        )

    def ticker_24hr(self):

        return self.rest.get_24hr_tickers()

    def get_symbol_ticker(self, symbol):
        data = self.rest.get_24hr_ticker(symbol)

        volume = float(data.get("quoteVolume", 0))

        if volume >= 1_000_000_000:
            volume_text = f"{volume/1_000_000_000:.1f}B"
        elif volume >= 1_000_000:
            volume_text = f"{volume/1_000_000:.0f}M"
        else:
            volume_text = f"{volume:,.0f}"

        return {
            "price": float(data.get("lastPrice", 0)),
            "change": float(data.get("priceChangePercent", 0)),
            "volume": volume_text,
        }
