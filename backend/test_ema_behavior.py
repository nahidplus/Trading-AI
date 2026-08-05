from behaviour.ema_behavior import EMABehaviorAnalyzer

ema7 = [
    10.10,
    10.18,
    10.30,
    10.48,
    10.70
]

ema25 = [
    10.60,
    10.55,
    10.50,
    10.48,
    10.46
]

engine = EMABehaviorAnalyzer(ema7, ema25)

print(engine.gap_distance())
print(engine.gap_closing_speed())
print(engine.ema_energy())
print(engine.cross_probability())