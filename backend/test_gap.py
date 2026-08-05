from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from strategies.crossover import detect_crossover
from strategies.candle_gap import candle_gap_filter

client = BinanceClient()

raw = client.candles(
    "BTCUSDT",
    "1m",
    200
)

df = klines_to_dataframe(raw)
df = add_moving_averages(df)

signal = detect_crossover(df)

print("Signal:")
print(signal)

gap = candle_gap_filter(
    df,
    signal["signal"],
    "1m"
)

print("\nGap Filter:")
print(gap)