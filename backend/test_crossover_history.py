from backend.behaviour.crossover_history import CrossoverHistory


MINUTE_MS = 60 * 1000
NOW = 1_700_000_000_000


def test_previous_cross_gap_is_timeframe_aware():
    cases = [
        ("1m", 30, 30),
        ("5m", 75, 15),
        ("15m", 90, 6),
        ("1d", 2_880, 2),
    ]

    for timeframe, elapsed_minutes, expected_candles in cases:
        history = CrossoverHistory()
        history.add_cross(
            "HEIUSDT",
            timeframe,
            "UP",
            NOW - elapsed_minutes * MINUTE_MS,
        )

        assert history.get_previous_cross_gap(
            "HEIUSDT",
            timeframe,
            NOW,
        ) == expected_candles
