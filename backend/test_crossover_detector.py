from behaviour.crossover_detector import CrossoverDetector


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


detector = CrossoverDetector(
    ema7,
    ema25
)


print(
    detector.find_latest_cross()
)