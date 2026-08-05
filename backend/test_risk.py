from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from strategies.crossover import detect_crossover
from risk.risk_manager import calculate_risk


client = BinanceClient()


raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(raw_data)


df = add_moving_averages(df)


result = detect_crossover(df)


risk = calculate_risk(
    df,
    result["signal"]
)


print(risk)