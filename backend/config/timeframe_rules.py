TIMEFRAME_RULES = {

    "1m": {
        "alert_age": 3,
        "cross_gap": 30,
        "priority": 1
    },

    "5m": {
        "alert_age": 3,
        "cross_gap": 15,
        "priority": 2
    },

    "15m": {
        "alert_age": 2,
        "cross_gap": 6,
        "priority": 3
    },

    "1h": {
        "alert_age": 1,
        "cross_gap": 0,
        "priority": 4
    },

    "4h": {
        "alert_age": 1,
        "cross_gap": 0,
        "priority": 5
    },

    "1d": {
        "alert_age": 1,
        "cross_gap": 0,
        "priority": 6
    }

}