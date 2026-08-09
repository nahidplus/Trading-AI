def find_crossover_candle(df, signal):

    if signal == "NONE":
        return None


    for i in range(len(df)-1, 0, -1):

        previous = df.iloc[i-1]
        current = df.iloc[i]


        if signal == "LONG":

            if (
                previous["EMA7"] < previous["EMA25"]
                and current["EMA7"] > current["EMA25"]
            ):
                return current


        elif signal == "SHORT":

            if (
                previous["EMA7"] > previous["EMA25"]
                and current["EMA7"] < current["EMA25"]
            ):
                return current


    return None



def calculate_risk(df, signal, reward_ratio=2):

    if signal == "NONE":

        return {
            "status": "NO TRADE",
            "entry": None,
            "stop_loss": None,
            "take_profit": None,
            "risk_reward": None
        }

    crossover_candle = find_crossover_candle(
        df,
        signal
    )

    if crossover_candle is None:

        return {
            "status": "WAITING CONFIRMATION",
            "entry": None,
            "stop_loss": None,
            "take_profit": None,
            "risk_reward": None
        }

    entry = df.iloc[-1]["close"]

    if signal == "LONG":

        stop_loss = crossover_candle["low"]

        risk = entry - stop_loss

        if risk <= 0:

            return {
                "status": "INVALID",
                "entry": None,
                "stop_loss": None,
                "take_profit": None,
                "risk_reward": None
            }

        take_profit = (
            entry + (risk * reward_ratio)
        )

    elif signal == "SHORT":

        stop_loss = crossover_candle["high"]

        risk = stop_loss - entry

        if risk <= 0:

            return {
                "status": "INVALID",
                "entry": None,
                "stop_loss": None,
                "take_profit": None,
                "risk_reward": None
            }

        take_profit = (
            entry - (risk * reward_ratio)
        )

    return {

        "status": "READY",

        "entry": round(entry, 2),

        "stop_loss": round(stop_loss, 2),

        "take_profit": round(take_profit, 2),

        "risk_reward": f"1:{reward_ratio}"

    }