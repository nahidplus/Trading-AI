from core.multi_timeframe import analyze_multi_timeframe
from utils.formatter import format_analysis


result = analyze_multi_timeframe(
    "BTCUSDT"
)


for timeframe, analysis in result.items():

    print("\n================")
    print(timeframe)
    print("================")

    print(
        format_analysis(
            analysis,
            "BTCUSDT"
        )
    )