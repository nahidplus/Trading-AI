import pandas as pd

from behaviour.consistency import analyze_consistency



data = {

    "EMA7": [

        100,

        100.20,

        100.45,

        100.80,

        101.10,

        101.35

    ]

}


df = pd.DataFrame(data)



result = analyze_consistency(df)



print("\nMA7 Consistency Test")

print("=" * 40)



for key, value in result.items():

    print(f"{key}: {value}")