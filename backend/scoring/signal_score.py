def calculate_score(df, signal):

    if signal == "NONE":
        return {
            "score": 0,
            "reasons": [
                "No crossover signal"
            ]
        }

    score = 0
    reasons = []

    current = df.iloc[-1]


    # 1. Crossover signal
    if signal != "NONE":
        score += 30
        reasons.append("MA7/MA25 crossover")


    # 2. Price confirmation
    if signal == "LONG":

        if current["close"] > current["EMA25"]:
            score += 20
            reasons.append("Price above MA25")


    elif signal == "SHORT":

        if current["close"] < current["EMA25"]:
            score += 20
            reasons.append("Price below MA25")


    # 3. MA distance
    ma_difference = abs(
        current["EMA7"] - current["EMA25"]
    )

    if ma_difference > 5:
        score += 20
        reasons.append("Strong MA separation")


    # 4. Volume confirmation

    avg_volume = (
        df["volume"]
        .tail(20)
        .mean()
    )

    if current["volume"] > avg_volume:
        score += 30
        reasons.append("Volume increase")


    return {
        "score": score,
        "reasons": reasons
    }