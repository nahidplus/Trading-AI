def generate_trade_report(result):

    symbol = result["symbol"]

    decision = result["decision"]
    risk = result["risk"]
    market = result["market"]


    one_min = market["1m"]
    fifteen_min = market["15m"]
    one_hour = market["1h"]


    report = f"""
================================
{symbol} AI TRADING REPORT
================================


TIMEFRAME ANALYSIS
------------------

1 Minute Trend:
{one_min["trend"]["trend"]}


15 Minute Trend:
{fifteen_min["trend"]["trend"]}


1 Hour Trend:
{one_hour["trend"]["trend"]}



AI DECISION
-----------

Decision:
{decision["decision"]}


Confidence:
{decision["confidence"]}%


Reason:
"""


    for reason in decision["reasons"]:
        report += f"- {reason}\n"



    report += f"""



RISK MANAGEMENT
---------------

Status:
{risk["status"]}


Entry:
{risk["entry"]}


Stop Loss:
{risk["stop_loss"]}


Take Profit:
{risk["take_profit"]}


Risk Reward:
{risk["risk_reward"]}



================================
"""


    return report