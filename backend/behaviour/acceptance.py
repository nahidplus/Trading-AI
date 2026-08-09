"""
Acceptance Detector

Checks whether recent candles are accepting MA7
instead of only touching it.
"""


def count_low_above_ma7(df):
    """
    Count consecutive candles whose LOW is above MA7.
    Starts from the latest candle and moves backwards.
    """

    count = 0

    for i in range(len(df) - 1, -1, -1):

        candle = df.iloc[i]

        if candle["low"] > candle["EMA7"]:
            count += 1
        else:
            break

    return count


def count_body_above_ma7(df):
    """
    Count consecutive candles whose BODY is above MA7.
    """

    count = 0

    for i in range(len(df) - 1, -1, -1):

        candle = df.iloc[i]

        if (
            candle["open"] > candle["EMA7"]
            and candle["close"] > candle["EMA7"]
        ):
            count += 1
        else:
            break

    return count


def calculate_score(low_count, body_count):

    score = 0

    # Low Score

    if low_count >= 4:
        score += 20

    elif low_count == 3:
        score += 15

    elif low_count == 2:
        score += 10

    elif low_count == 1:
        score += 5

    # Body Score

    if body_count >= 3:
        score += 10

    elif body_count == 2:
        score += 6

    elif body_count == 1:
        score += 3

    return score


def check_acceptance(df):

    low_count = count_low_above_ma7(df)

    body_count = count_body_above_ma7(df)

    score = calculate_score(
        low_count,
        body_count
    )

    accepted = low_count >= 3

    return {
        "accepted": accepted,
        "low_count": low_count,
        "body_count": body_count,
        "score": score
    }