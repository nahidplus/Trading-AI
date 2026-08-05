from backtest.analyzer import analyze_results



sample_trades = [

    {
        "result": "WIN"
    },

    {
        "result": "LOSS"
    },

    {
        "result": "WIN"
    },

    {
        "result": "OPEN"
    }

]


result = analyze_results(
    sample_trades
)


print(result)