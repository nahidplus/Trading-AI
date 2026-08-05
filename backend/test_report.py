from core.trade_engine import run_trade_engine
from utils.trade_report import generate_trade_report


result = run_trade_engine(
    "BTCUSDT"
)


report = generate_trade_report(
    result
)


print(report)