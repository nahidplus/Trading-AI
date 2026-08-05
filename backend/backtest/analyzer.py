def analyze_results(trades):


    total = len(trades)

    wins = 0
    losses = 0
    open_trades = 0


    for trade in trades:


        if trade["result"] == "WIN":

            wins += 1


        elif trade["result"] == "LOSS":

            losses += 1


        elif trade["result"] == "OPEN":

            open_trades += 1



    closed_trades = wins + losses


    if closed_trades > 0:

        win_rate = (
            wins / closed_trades
        ) * 100

    else:

        win_rate = 0



    return {

        "total_trades": total,

        "wins": wins,

        "losses": losses,

        "open_trades": open_trades,

        "win_rate": round(
            win_rate,
            2
        )

    }