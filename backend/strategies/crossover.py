def detect_crossover(df):

    previous = df.iloc[-2]
    current = df.iloc[-1]

    result = {
        "signal": "NONE",
        "ma7": current["EMA7"],
        "ma25": current["EMA25"],
        "price": current["close"]
    }

    if (
        previous["EMA7"] < previous["EMA25"]
        and current["EMA7"] > current["EMA25"]
    ):
        result["signal"] = "LONG"

    elif (
        previous["EMA7"] > previous["EMA25"]
        and current["EMA7"] < current["EMA25"]
    ):
        result["signal"] = "SHORT"

    return result