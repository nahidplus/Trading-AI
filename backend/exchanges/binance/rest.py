import requests


class BinanceREST:

    BASE_URL = "https://fapi.binance.com"

    def __init__(self):
        pass

    def get_klines(self, symbol="BTCUSDT", interval="1m", limit=100):
        endpoint = "/fapi/v1/klines"

        params = {
            "symbol": symbol,
            "interval": interval,
            "limit": limit
        }

        response = requests.get(
            self.BASE_URL + endpoint,
            params=params
        )

        response.raise_for_status()

        return response.json()