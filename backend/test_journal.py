from database.trade_journal import (
    create_table,
    save_trade,
    get_trades
)


create_table()


save_trade(
    "BTCUSDT",
    "LONG",
    80,
    64000,
    63800,
    64400,
    "1:2"
)


trades = get_trades()


for trade in trades:
    print(trade)