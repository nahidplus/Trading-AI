"""
=========================================
MA7 Consistency Analyzer
=========================================

Version:
v1.0

Purpose:
Measure the quality of MA7 movement.

Features:
✓ Direction consistency
✓ Smoothness measurement
✓ Consistency score
✓ Trend quality classification

Principle:
No decision based on a single candle.
Every analysis uses a behaviour window.
=========================================
"""


def calculate_moves(df, lookback=5):
    """
    Calculate MA7 percentage movements.
    """

    ma = df["EMA7"]

    if len(ma) < lookback:
        return []

    moves = []

    start = len(ma) - lookback

    for i in range(start + 1, len(ma)):

        previous = ma.iloc[i - 1]
        current = ma.iloc[i]

        if previous == 0:
            continue

        move = (
            (current - previous)
            / previous
        ) * 100

        moves.append(move)

    return moves



def calculate_direction_consistency(moves):
    """
    Measure whether movement direction
    is consistent.
    """

    if not moves:
        return 0

    positive = 0

    negative = 0

    for move in moves:

        if move > 0:
            positive += 1

        elif move < 0:
            negative += 1


    dominant = max(
        positive,
        negative
    )

    return round(
        (dominant / len(moves)) * 100,
        2
    )



def calculate_smoothness(moves):
    """
    Measure how stable the movement is.

    Less variation = higher score.
    """

    if len(moves) <= 1:
        return 100


    differences = []

    for i in range(1, len(moves)):

        diff = abs(
            moves[i] - moves[i-1]
        )

        differences.append(diff)


    average_difference = (
        sum(differences)
        /
        len(differences)
    )


    # Simple scoring model
    score = 100 - (
        average_difference * 200
    )


    if score < 0:
        score = 0


    return round(score, 2)



def calculate_consistency_score(
        direction,
        smoothness
):

    score = (
        (direction * 0.6)
        +
        (smoothness * 0.4)
    )

    return round(score, 2)



def classify_quality(score):

    if score >= 90:
        return "HIGH"

    elif score >= 70:
        return "MEDIUM"

    elif score >= 50:
        return "LOW"

    return "POOR"



def analyze_consistency(
        df,
        lookback=5
):

    moves = calculate_moves(
        df,
        lookback
    )


    direction = calculate_direction_consistency(
        moves
    )


    smoothness = calculate_smoothness(
        moves
    )


    score = calculate_consistency_score(
        direction,
        smoothness
    )


    quality = classify_quality(
        score
    )


    return {

        "direction_consistency": direction,

        "smoothness": smoothness,

        "consistency_score": score,

        "quality": quality,

        "details": {

            "positive_moves":
                len([x for x in moves if x > 0]),

            "negative_moves":
                len([x for x in moves if x < 0]),

            "total_moves":
                len(moves)
        }
    }