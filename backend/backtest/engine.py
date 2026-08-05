from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from strategies.crossover import detect_crossover
from risk.risk_manager import calculate_risk
from backtest.simulator import simulate_trade


def run_backtest(raw_data):

    df = klines_to_dataframe(raw_data)
    df = add_moving_averages(df)

    trades = []

    i = 30

    while i < len(df):

        current_df = df.iloc[:i + 1]

        signal_result = detect_crossover(current_df)

        signal = signal_result["signal"]

        if signal in ["LONG", "SHORT"]:

            risk = calculate_risk(
                current_df,
                signal
            )

            if risk["status"] == "READY":

                trade_result = simulate_trade(
                    df,
                    i,
                    signal,
                    risk["entry"],
                    risk["stop_loss"],
                    risk["take_profit"]
                )

                trades.append({

                    "time": current_df.iloc[-1]["timestamp"],

                    "signal": signal,

                    "entry": risk["entry"],

                    "stop_loss": risk["stop_loss"],

                    "take_profit": risk["take_profit"],

                    "result": trade_result["result"],

                    "exit_price": trade_result["exit_price"]

                })

                # যদি trade close হয়ে যায়,
                # তাহলে exit candle-এর পর থেকে search শুরু হবে

                if trade_result["exit_index"] is not None:

                    i = trade_result["exit_index"] + 1

                    continue

        i += 1

    return trades