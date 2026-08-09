def analyze_crossover_strength(df, signal):

    if signal == "NONE":
        return {
            "strength": 0,
            "status": "No crossover",
            "reasons": [
                "No active crossover signal"
            ]
        }


    current = df.iloc[-1]

    strength = 0
    reasons = []


    # 1. Price confirmation
    if signal == "LONG":

        if current["close"] > current["EMA25"]:
            strength += 3
            reasons.append(
                "Price above MA25"
            )


    elif signal == "SHORT":

        if current["close"] < current["EMA25"]:
            strength += 3
            reasons.append(
                "Price below MA25"
            )


    # 2. MA separation check
    ma_difference = abs(
        current["EMA7"] - current["EMA25"]
    )


    if ma_difference > 5:
        strength += 3
        reasons.append(
            "MA separation is strong"
        )


    # 3. Recent candle momentum

    last_candles = df.tail(3)

    if signal == "LONG":

        if (
            last_candles["close"].iloc[-1]
            >
            last_candles["close"].iloc[0]
        ):
            strength += 2
            reasons.append(
                "Recent upward momentum"
            )


    elif signal == "SHORT":

        if (
            last_candles["close"].iloc[-1]
            <
            last_candles["close"].iloc[0]
        ):
            strength += 2
            reasons.append(
                "Recent downward momentum"
            )


    if strength >= 7:
        status = "Strong"

    elif strength >= 4:
        status = "Moderate"

    else:
        status = "Weak"


    return {
        "strength": strength,
        "status": status,
        "reasons": reasons
    }