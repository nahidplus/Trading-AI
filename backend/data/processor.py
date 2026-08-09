import pandas as pd


class MarketDataProcessor:

    COLUMNS = [
        "open_time",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "close_time",
        "quote_asset_volume",
        "number_of_trades",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
        "ignore"
    ]


    def process(
        self,
        raw_candles
    ):

        return klines_to_dataframe(raw_candles)


def klines_to_dataframe(raw_candles):
    """Convert raw Binance kline payload into a DataFrame.

    Backwards-compatible module-level helper used by the older
    strategy, backtest and test code.

    Produces the same columns as ``MarketDataProcessor.process`` plus a
    ``timestamp`` column (aliasing ``open_time``) which the older code
    expects. The canonical EMA columns are ``EMA7`` / ``EMA25`` and are
    added later by ``indicators.moving_average.add_moving_averages``.
    """

    df = pd.DataFrame(
        raw_candles,
        columns=MarketDataProcessor.COLUMNS
    )

    numeric_columns = [
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_asset_volume",
        "taker_buy_base_volume",
        "taker_buy_quote_volume"
    ]

    for column in numeric_columns:

        df[column] = df[column].astype(float)

    integer_columns = [
        "open_time",
        "close_time",
        "number_of_trades"
    ]

    for column in integer_columns:

        df[column] = df[column].astype("int64")

    df = df.sort_values(
        "open_time"
    ).reset_index(
        drop=True
    )

    df.drop(
        columns=["ignore"],
        inplace=True
    )

    # Backwards-compatible timestamp column for older callers.
    df["timestamp"] = df["open_time"]

    return df