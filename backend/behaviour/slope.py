"""
=========================================
MA7 Slope Analyzer
=========================================

Version:
v1.1

Features
--------
✓ Average slope (last 5 MA7 values)
✓ Direction
✓ Strength
✓ Score
"""



def calculate_slope(df, lookback=5):
    """
    Calculate average MA7 slope
    using the last N candles.
    """

    ma = df["EMA7"]

    if len(ma) < lookback:
        return 0

    slopes = []

    start = len(ma) - lookback

    for i in range(start + 1, len(ma)):

        previous = ma.iloc[i - 1]
        current = ma.iloc[i]

        if previous == 0:
            continue

        slope = (
            (current - previous)
            / previous
        ) * 100

        slopes.append(slope)

    if len(slopes) == 0:
        return 0

    return sum(slopes) / len(slopes)



def detect_direction(slope):

    if slope > 0:
        return "UP"

    elif slope < 0:
        return "DOWN"

    return "FLAT"



def detect_strength(slope):

    value = abs(slope)

    if value >= 0.30:
        return "EXPLOSIVE"

    elif value >= 0.15:
        return "STRONG"

    elif value >= 0.07:
        return "MEDIUM"

    elif value >= 0.02:
        return "WEAK"

    return "FLAT"



def calculate_score(strength):

    scores = {

        "FLAT": 0,

        "WEAK": 5,

        "MEDIUM": 10,

        "STRONG": 18,

        "EXPLOSIVE": 25

    }

    return scores.get(strength, 0)



def analyze_ma7_slope(df):

    slope = calculate_slope(df)

    direction = detect_direction(slope)

    strength = detect_strength(slope)

    score = calculate_score(strength)

    return {

        "direction": direction,

        "strength": strength,

        "slope": round(slope, 4),

        "score": score

    }