from core.multi_timeframe import analyze_multi_timeframe
from ai.decision_engine import make_decision


market = analyze_multi_timeframe(
    "BTCUSDT"
)


decision = make_decision(
    market
)


print("AI Decision")
print("================")

print(
    "Decision:",
    decision["decision"]
)

print(
    "Confidence:",
    decision["confidence"],
    "%"
)


print("\nReasons:")

for reason in decision["reasons"]:
    print("-", reason)