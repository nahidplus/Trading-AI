from exchanges.binance.client import BinanceClient
from indicators.moving_average import add_moving_averages
from behaviour.ema_behavior import EMABehaviorAnalyzer

import pandas as pd


client = BinanceClient()

# প্রথমে HEIUSDT দিয়েই test করি
candles = client.candles(
    "HEIUSDT",
    "1m",
    100
)

df = pd.DataFrame(
    candles,
    columns=[
        "open_time",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "close_time",
        "quote_asset_volume",
        "number_of_trades",
        "taker_buy_base",
        "taker_buy_quote",
        "ignore"
    ]
)

df["close"] = df["close"].astype(float)

df = add_moving_averages(df)

ema7 = df["EMA7"].dropna().tolist()
ema25 = df["EMA25"].dropna().tolist()

engine = EMABehaviorAnalyzer(
    ema7,
    ema25
)

print()

print("EMA Behavior")
print("=" * 40)

print(engine.gap_distance())

print(engine.gap_closing_speed())

print(engine.ema_energy())

print(engine.cross_probability())

print()

print(df.tail(10))

print()

print(df[["close","EMA7","EMA25"]].tail(10))