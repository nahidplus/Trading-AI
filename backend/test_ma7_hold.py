from behaviour.ma7_hold import MA7HoldAnalyzer

candles = [

    {
        "high":100,
        "low":95,
        "ma7":94
    },

    {
        "high":100,
        "low":94,
        "ma7":95
    },

    {
        "high":100,
        "low":90,
        "ma7":92
    },

    {
        "high":100,
        "low":80,
        "ma7":92
    },

    {
        "high":100,
        "low":95,
        "ma7":95
    }

]

analyzer = MA7HoldAnalyzer()

result = analyzer.analyze(candles)

print()

print("MA7 Hold Test")

print("="*40)

for key, value in result.items():

    print(f"{key}: {value}")