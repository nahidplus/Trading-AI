from exchanges.binance.client import BinanceClient
from backtest.engine import run_backtest



client = BinanceClient()


data = client.candles(
    "BTCUSDT",
    "1m",
    200
)


results = run_backtest(
    data
)


print("Backtest Result")
print("================")


for item in results[-10:]:

    print(item)