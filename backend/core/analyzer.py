from strategies.crossover import detect_crossover
from strategies.trend import detect_trend
from strategies.crossover_filter import analyze_crossover_strength
from strategies.confirmation import check_confirmation
from scoring.signal_score import calculate_score


def analyze_market(df):

    # 1. Detect signal
    signal_result = detect_crossover(df)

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