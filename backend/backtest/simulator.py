def simulate_trade(
        df,
        entry_index,
        signal,
        entry,
        stop_loss,
        take_profit
):


    for i in range(entry_index + 1, len(df)):

        candle = df.iloc[i]


        high = candle["high"]

        low = candle["low"]



        # LONG trade

        if signal == "LONG":


            if low <= stop_loss:

                return {
                    "result": "LOSS",
                    "exit_price": stop_loss,
                    "exit_index": i
                }


            if high >= take_profit:

                return {
                    "result": "WIN",
                    "exit_price": take_profit,
                    "exit_index": i
                }



        # SHORT trade

        elif signal == "SHORT":


            if high >= stop_loss:

                return {
                    "result": "LOSS",
                    "exit_price": stop_loss,
                    "exit_index": i
                }


            if low <= take_profit:

                return {
                    "result": "WIN",
                    "exit_price": take_profit,
                    "exit_index": i
                }



    return {

        "result": "OPEN",

        "exit_price": None,

        "exit_index": None

    }