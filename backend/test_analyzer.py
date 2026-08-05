from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from core.analyzer import analyze_market


client = BinanceClient()


raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(raw_data)


df = add_moving_averages(df)


result = analyze_market(df)


print(result)