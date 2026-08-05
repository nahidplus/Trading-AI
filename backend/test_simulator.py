from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from backtest.simulator import simulate_trade



client = BinanceClient()


raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(
    raw_data
)



result = simulate_trade(
    df,
    10,
    "LONG",
    64000,
    63800,
    64400
)



print(result)