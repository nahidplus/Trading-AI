from behaviour.crossover_filter import CrossoverFilter


filter = CrossoverFilter(
    min_cross_gap=30,
    max_crosses_30m=3
)


# Case 1: Valid new crossover

cross = {
    "direction": "UP",
    "candles_ago": 0
}


result = filter.validate(
    cross,
    previous_cross_gap=50,
    recent_cross_count=1
)


print("VALID TEST")
print(result)



# Case 2: Previous cross too close

result = filter.validate(
    cross,
    previous_cross_gap=10,
    recent_cross_count=1
)


print("\nRECENT CROSS TEST")
print(result)



# Case 3: Too many cross

result = filter.validate(
    cross,
    previous_cross_gap=50,
    recent_cross_count=4
)


print("\nNOISE TEST")
print(result)