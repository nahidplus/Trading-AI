import pandas as pd


def add_moving_averages(df):

    df["MA7"] = (
        df["close"]
        .rolling(window=7)
        .mean()
    )

    df["MA25"] = (
        df["close"]
        .rolling(window=25)
        .mean()
    )

    return df