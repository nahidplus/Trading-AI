from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from strategies.crossover import detect_crossover
from scoring.signal_score import calculate_score
from strategies.trend import detect_trend
from strategies.crossover_filter import analyze_crossover_strength
from strategies.confirmation import check_confirmation


client = BinanceClient()


raw_data = client.candles(
    "BTCUSDT",
    "1m",
    100
)


df = klines_to_dataframe(raw_data)


df = add_moving_averages(df)


result = detect_crossover(df)


print("Signal:", result["signal"])
print("Price:", result["price"])
print("MA7:", result["ma7"])
print("MA25:", result["ma25"])

trend_result = detect_trend(df)


print("\nMarket Trend:")
print(trend_result["trend"])


print("Trend Reasons:")

for reason in trend_result["reasons"]:
    print("-", reason)


print("\nLast 5 candles:")
print(
    df[
        [
            "timestamp",
            "close",
            "EMA7",
            "EMA25"
        ]
    ].tail(5)
)


score = calculate_score(
    df,
    result["signal"]
)


print("\nSignal Score:")
print(score["score"], "/100")


print("\nReasons:")

for reason in score["reasons"]:
    print("-", reason)

crossover_strength = analyze_crossover_strength(
    df,
    result["signal"]
)


print("\nCrossover Strength:")
print(
    crossover_strength["strength"],
    "/10"
)


print(
    "Status:",
    crossover_strength["status"]
)


print("\nCrossover Reasons:")

for reason in crossover_strength["reasons"]:
    print("-", reason)    

confirmation = check_confirmation(
    df,
    result["signal"],
    10
)


print("\nConfirmation:")
print(
    confirmation["status"]
)


print(
    "Candle Count:",
    confirmation["candle_count"]
)


print("\nConfirmation Reasons:")

for reason in confirmation["reasons"]:
    print("-", reason)    