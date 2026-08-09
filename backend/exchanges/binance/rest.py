import requests

from requests.adapters import HTTPAdapter

from urllib3.util.retry import Retry


class BinanceREST:

    BASE_URL = "https://fapi.binance.com"

    def __init__(self):

        self.session = requests.Session()

        retry = Retry(

            total=3,

            backoff_factor=0.5,

            status_forcelist=[
                429,
                500,
                502,
                503,
                504
            ],

            allowed_methods=[
                "GET"
            ]

        )

        adapter = HTTPAdapter(

            max_retries=retry,

            pool_connections=20,

            pool_maxsize=20

        )

        self.session.mount(
            "https://",
            adapter
        )

        self.session.headers.update({

            "User-Agent": "Trading-AI/1.0"

        })

    def get_klines(

        self,

        symbol="BTCUSDT",

        interval="1m",

        limit=100,
        end_time=None

    ):

        endpoint = "/fapi/v1/klines"

        params = {
            "symbol": symbol,
            "interval": interval,
            "limit": limit,
        }

        if end_time is not None:
            params["endTime"] = end_time

        response = self.session.get(

            self.BASE_URL + endpoint,

            params=params,

            timeout=10

        )

        response.raise_for_status()

        return response.json()

    def get_24hr_tickers(self):

        endpoint = "/fapi/v1/ticker/24hr"

        response = self.session.get(

            self.BASE_URL + endpoint,

            timeout=10

        )

        response.raise_for_status()

        return response.json()

    def get_24hr_ticker(self, symbol):
        endpoint = "/fapi/v1/ticker/24hr"

        response = self.session.get(
            self.BASE_URL + endpoint,
            params={"symbol": symbol},
            timeout=10,
        )

        response.raise_for_status()

        return response.json()
