def detect_trend(df):

    current = df.iloc[-1]

    price = current["close"]
    ma7 = current["EMA7"]
    ma25 = current["EMA25"]


    trend = "NEUTRAL"
    reasons = []


    if ma7 > ma25 and price > ma25:
        trend = "BULLISH"
        reasons.append("MA7 above MA25")
        reasons.append("Price above MA25")


    elif ma7 < ma25 and price < ma25:
        trend = "BEARISH"
        reasons.append("MA7 below MA25")
        reasons.append("Price below MA25")


    else:
        trend = "SIDEWAYS"
        reasons.append("Mixed MA condition")


    return {
        "trend": trend,
        "price": price,
        "ma7": ma7,
        "ma25": ma25,
        "reasons": reasons
    }