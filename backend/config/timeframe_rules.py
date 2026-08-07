TIMEFRAME_RULES = {

    "1m": {
        "alert_age": 3,
        "cross_gap": 30,
        "candle_minutes": 1,
        "priority": 1
    },

    "5m": {
        "alert_age": 3,
        "cross_gap": 15,
        "candle_minutes": 5,
        "priority": 2
    },

    "15m": {
        "alert_age": 2,
        "cross_gap": 6,
        "candle_minutes": 15,
        "priority": 3
    },

    "1h": {
        "alert_age": 1,
        "cross_gap": 0,
        "candle_minutes": 60,
        "priority": 4
    },

    "4h": {
        "alert_age": 1,
        "cross_gap": 0,
        "candle_minutes": 240,
        "priority": 5
    },

    "1d": {
        "alert_age": 1,
        "cross_gap": 0,
        "candle_minutes": 1440,
        "priority": 6
    }

}
