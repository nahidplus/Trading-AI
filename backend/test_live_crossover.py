from exchanges.binance.client import BinanceClient
from indicators.moving_average import add_moving_averages
from behaviour.crossover_detector import CrossoverDetector
from database.crossover_journal import (
    create_crossover_table,
    save_crossover_event
)

import pandas as pd
import time


create_crossover_table()

client = BinanceClient()


symbol = "HEIUSDT"

candles = client.candles(
    symbol,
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


detector = CrossoverDetector(
    ema7,
    ema25
)


signal = detector.check_cross()


print("Crossover Result")
print("================")


if signal:

    print("Cross:", signal)


    save_crossover_event(
        symbol=symbol,
        timeframe="1m",
        direction=signal,
        event_time=int(time.time()*1000),
        ema7=ema7[-1],
        ema25=ema25[-1]
    )

    print("Saved to journal")


else:

    print("No crossover")