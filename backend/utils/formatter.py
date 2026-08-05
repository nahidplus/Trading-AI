def format_analysis(result, symbol="BTCUSDT"):

    signal = result["signal"]
    trend = result["trend"]
    score = result["score"]
    strength = result["strength"]
    confirmation = result["confirmation"]


    output = f"""
{symbol} Market Analysis
========================

Signal:
{signal["signal"]}


Price:
{signal["price"]:.2f}


MA7:
{signal["ma7"]:.2f}


MA25:
{signal["ma25"]:.2f}


Trend:
{trend["trend"]}


Trend Reason:
"""

    for reason in trend["reasons"]:
        output += f"- {reason}\n"


    output += f"""

Confidence Score:
{score["score"]}/100


Score Reason:
"""

    for reason in score["reasons"]:
        output += f"- {reason}\n"


    output += f"""

Crossover Strength:
{strength["strength"]}/10

Status:
{strength["status"]}


Confirmation:
{confirmation["status"]}

Candle Count:
{confirmation["candle_count"]}


Confirmation Reason:
"""

    for reason in confirmation["reasons"]:
        output += f"- {reason}\n"


    return output