print(">>> USING processor.py <<<")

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

        df = pd.DataFrame(
            raw_candles,
            columns=self.COLUMNS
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

        print(df["open_time"].dtype)
        print(df["open_time"].head())
        
        return df