from core.multi_timeframe import analyze_multi_timeframe
from ai.decision_engine import make_decision
from risk.risk_manager import calculate_risk
from exchanges.binance.client import BinanceClient
from data.processor import klines_to_dataframe
from indicators.moving_average import add_moving_averages
from database.trade_journal import save_trade


def run_trade_engine(symbol="BTCUSDT"):


    # Multi timeframe analysis

    market_data = analyze_multi_timeframe(
        symbol
    )


    # AI decision

    decision = make_decision(
        market_data
    )


    # Get 1m dataframe for risk calculation

    client = BinanceClient()


    raw_data = client.candles(
        symbol,
        "1m",
        100
    )


    df = klines_to_dataframe(
        raw_data
    )


    df = add_moving_averages(
        df
    )


    signal = market_data["1m"]["signal"]["signal"]


    # Risk calculation

    risk = calculate_risk(
        df,
        signal
    )


    # Save trade to journal

    if decision["decision"] in ["LONG", "SHORT"]:

        save_trade(
            symbol,
            decision["decision"],
            decision["confidence"],
            risk["entry"],
            risk["stop_loss"],
            risk["take_profit"],
            risk["risk_reward"]
        )


    return {

        "symbol": symbol,

        "decision": decision,

        "risk": risk,

        "market": market_data

    }