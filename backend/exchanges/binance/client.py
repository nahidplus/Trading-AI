from .rest import BinanceREST


class BinanceClient:

    def __init__(self):
        self.rest = BinanceREST()

    def candles(self, symbol, interval, limit=100):
        return self.rest.get_klines(
            symbol,
            interval,
            limit
        )