def add_moving_averages(df):

    df["EMA7"] = (
        df["close"]
        .ewm(span=7, adjust=False)
        .mean()
    )

    df["EMA25"] = (
        df["close"]
        .ewm(span=25, adjust=False)
        .mean()
    )

    return df