import pandas as pd

from behaviour.slope import analyze_ma7_slope


data = {

    "EMA7": [

        100.00,

        100.20,

        100.45,

        100.80,

        101.10,

        101.35,

        101.70,

        102.00

    ]

}

df = pd.DataFrame(data)

result = analyze_ma7_slope(df)

print("\nMA7 Behaviour Test")
print("=" * 40)

for key, value in result.items():
    print(f"{key}: {value}")