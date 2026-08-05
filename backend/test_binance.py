from exchanges.binance.client import BinanceClient


client = BinanceClient()

data = client.candles(
    "BTCUSDT",
    "1m",
    5
)

print(data)

from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe


client = BinanceClient()

raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(raw_data)


print(df.head())

print("\nLatest Close Price:")
print(df.iloc[-1]["close"])