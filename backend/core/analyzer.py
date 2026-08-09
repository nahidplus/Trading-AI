from backend.strategies.crossover import detect_crossover
from backend.strategies.trend import detect_trend
from backend.strategies.crossover_filter import analyze_crossover_strength
from backend.strategies.confirmation import check_confirmation
from backend.scoring.signal_score import calculate_score


def analyze_market(df, signal_override=None):

    # 1. Detect signal
    if signal_override is None:
        signal_result = detect_crossover(df)
    else:
        if signal_override not in {"LONG", "SHORT", "NONE"}:
            raise ValueError(
                f"Unsupported signal override: {signal_override}"
            )

        current = df.iloc[-1]

        signal_result = {
            "signal": signal_override,
            "ma7": current["EMA7"],
            "ma25": current["EMA25"],
            "price": current["close"],
            "source": "scanner"
        }

    signal = signal_result["signal"]


    # 2. Detect trend
    trend_result = detect_trend(df)


    # 3. Calculate signal score
    score_result = calculate_score(
        df,
        signal
    )


    # 4. Analyze crossover strength
    strength_result = analyze_crossover_strength(
        df,
        signal
    )


    # 5. Confirmation check
    confirmation_result = check_confirmation(
        df,
        signal
    )


    return {

        "signal": signal_result,

        "trend": trend_result,

        "score": score_result,

        "strength": strength_result,

        "confirmation": confirmation_result

    }
