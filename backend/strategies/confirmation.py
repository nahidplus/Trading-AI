def check_confirmation(df, signal, required_candles=10):

    if signal == "NONE":
        return {
            "status": "NO SIGNAL",
            "confirmed": False,
            "candle_count": 0,
            "reasons": [
                "No crossover signal"
            ]
        }


    count = 0
    reasons = []


    recent = df.tail(required_candles)


    if signal == "LONG":

        for _, row in recent.iterrows():

            if row["EMA7"] > row["EMA25"]:
                count += 1
            else:
                count = 0


        if count >= required_candles:
            confirmed = True
            status = "CONFIRMED"
            reasons.append(
                "MA7 stayed above MA25"
            )

        else:
            confirmed = False
            status = "WEAK"
            reasons.append(
                "Not enough candles after crossover"
            )


    elif signal == "SHORT":

        for _, row in recent.iterrows():

            if row["EMA7"] < row["EMA25"]:
                count += 1
            else:
                count = 0


        if count >= required_candles:
            confirmed = True
            status = "CONFIRMED"
            reasons.append(
                "MA7 stayed below MA25"
            )

        else:
            confirmed = False
            status = "WEAK"
            reasons.append(
                "Not enough candles after crossover"
            )


    return {
        "status": status,
        "confirmed": confirmed,
        "candle_count": count,
        "reasons": reasons
    }