from behaviour.crossover_history import CrossoverHistory
import time


history = CrossoverHistory()


now = int(time.time() * 1000)


history.add_cross(
    "HEIUSDT",
    "UP",
    now - 20 * 60 * 1000
)


history.add_cross(
    "HEIUSDT",
    "DOWN",
    now - 10 * 60 * 1000
)


history.add_cross(
    "HEIUSDT",
    "UP",
    now
)


print("RAW HISTORY:")
print(history.history)


print(
    "RECENT:"
)

print(
    history.get_recent_crosses(
        "HEIUSDT",
        30,
        now
    )
)


print(
    "Count:",
    history.count_recent_crosses(
        "HEIUSDT",
        30,
        now
    )
)


print(
    "Last:",
    history.get_last_cross(
        "HEIUSDT"
    )
)