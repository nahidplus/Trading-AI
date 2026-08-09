from behaviour.acceptance import check_acceptance
import pandas as pd


data = {
    "open":  [100, 101, 102, 103, 104],
    "high":  [102, 103, 104, 105, 106],
    "low":   [99, 100, 101, 102, 103],
    "close": [101, 102, 103, 104, 105],
    "EMA7":   [98, 99, 100, 101, 102]
}

df = pd.DataFrame(data)

result = check_acceptance(df)

print("\nAcceptance Test")
print("=" * 40)

for key, value in result.items():
    print(f"{key}: {value}")