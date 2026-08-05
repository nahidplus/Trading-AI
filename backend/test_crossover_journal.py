from database.crossover_journal import (
    create_crossover_table,
    save_crossover_event
)


create_crossover_table()


save_crossover_event(
    symbol="HEIUSDT",
    timeframe="1m",
    direction="UP",
    event_time=1785951000000,
    ema7=0.23578,
    ema25=0.23570
)


print("Crossover event saved successfully")