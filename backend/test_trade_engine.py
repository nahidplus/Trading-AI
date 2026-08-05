from core.trade_engine import run_trade_engine


result = run_trade_engine(
    "BTCUSDT"
)


print("TRADE ENGINE")
print("================")


print("\nDecision:")
print(
    result["decision"]
)


print("\nRisk:")
print(
    result["risk"]
)