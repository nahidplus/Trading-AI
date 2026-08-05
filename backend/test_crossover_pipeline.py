from core.crossover_pipeline import CrossoverPipeline
from database.crossover_journal import create_crossover_table
import time


create_crossover_table()


pipeline = CrossoverPipeline()


ema7 = [
    0.22,
    0.23,
    0.24,
    0.26,
    0.27
]


ema25 = [
    0.25,
    0.24,
    0.235,
    0.23,
    0.22
]


result = pipeline.process(
    symbol="HEIUSDT",
    timeframe="1m",
    ema7=ema7,
    ema25=ema25,
    event_time=int(time.time()*1000)
)


print(result)

result2 = pipeline.process(
    symbol="HEIUSDT",
    timeframe="1m",
    ema7=ema7,
    ema25=ema25,
    event_time=int(time.time()*1000)
)

print(result2)