def detect_crossover(df):

    previous = df.iloc[-2]
    current = df.iloc[-1]

    result = {
        "signal": "NONE",
        "ma7": current["MA7"],
        "ma25": current["MA25"],
        "price": current["close"]
    }

    if (
        previous["MA7"] < previous["MA25"]
        and current["MA7"] > current["MA25"]
    ):
        result["signal"] = "LONG"

    elif (
        previous["MA7"] > previous["MA25"]
        and current["MA7"] < current["MA25"]
    ):
        result["signal"] = "SHORT"

    return result