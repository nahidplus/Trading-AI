from exchanges.binance.client import BinanceClient
from backtest.engine import run_backtest
from backtest.analyzer import analyze_results



client = BinanceClient()


data = client.candles(
    "BTCUSDT",
    "1m",
    1000
)



trades = run_backtest(
    data
)



print("Trades:")
print("================")


for trade in trades:
    print(trade)



print("\nAnalysis:")
print("================")


report = analyze_results(
    trades
)


print(report)