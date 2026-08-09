def candle_gap_filter(df, signal, timeframe="1m"):

    if signal == "NONE":

        return {
            "valid": False,
            "gap": 0,
            "required": 0,
            "reason": "No signal"
        }

    # Timeframe অনুযায়ী minimum gap
    if timeframe == "1m":
        required = 30

    elif timeframe == "15m":
        required = 10

    elif timeframe == "1h":
        required = 5

    else:
        required = 30

    count = 0

    # LONG signal
    if signal == "LONG":

        for i in range(len(df) - 2, -1, -1):

            row = df.iloc[i]

            if row["EMA7"] < row["EMA25"]:

                count += 1

            else:

                break

    # SHORT signal
    elif signal == "SHORT":

        for i in range(len(df) - 2, -1, -1):

            row = df.iloc[i]

            if row["EMA7"] > row["EMA25"]:

                count += 1

            else:

                break

    return {

        "valid": count >= required,

        "gap": count,

        "required": required,

        "reason": (
            "Gap OK"
            if count >= required
            else "Gap too small"
        )

    }