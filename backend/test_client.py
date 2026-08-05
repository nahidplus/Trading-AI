from exchanges.binance.client import BinanceClient
from data.processor import MarketDataProcessor


client = BinanceClient()

processor = MarketDataProcessor()


raw = client.candles(
    symbol="HEIUSDT",
    interval="1m",
    limit=5
)


df = processor.process(raw)


print(df)

print()

print(df.dtypes)

print(df["open_time"].dtype)
print(df["open_time"].tolist())