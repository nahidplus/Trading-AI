from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages


client = BinanceClient()


raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(raw_data)


df = add_moving_averages(df)


print(
    df[
        [
            "timestamp",
            "close",
            "EMA7",
            "EMA25"
        ]
    ].tail(10)
)