from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from core.analyzer import analyze_market


def analyze_multi_timeframe(symbol="BTCUSDT"):

    client = BinanceClient()


    timeframes = [
        "1m",
        "15m",
        "1h"
    ]


    results = {}


    for timeframe in timeframes:

        raw_data = client.candles(
            symbol,
            timeframe,
            100
        )


        df = klines_to_dataframe(raw_data)


        df = add_moving_averages(df)


        analysis = analyze_market(df)


        results[timeframe] = analysis


    return results