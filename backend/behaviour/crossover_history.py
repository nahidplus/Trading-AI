from collections import defaultdict
import time

from backend.config.timeframe_rules import TIMEFRAME_RULES


class CrossoverHistory:

    def __init__(self):
        self.history = defaultdict(list)

    def _key(
        self,
        symbol,
        timeframe
    ):
        return f"{symbol}_{timeframe}"

    def add_cross(
        self,
        symbol,
        timeframe,
        direction,
        timestamp=None
    ):

        if timestamp is None:
            timestamp = int(time.time() * 1000)

        key = self._key(symbol, timeframe)

        self.history[key].append(
            {
                "direction": direction,
                "timestamp": timestamp
            }
        )

    def get_recent_crosses(
        self,
        symbol,
        timeframe,
        minutes=30,
        current_time=None
    ):

        key = self._key(symbol, timeframe)

        if key not in self.history:
            return []

        if current_time is None:
            current_time = int(time.time() * 1000)

        limit = minutes * 60 * 1000

        recent = []

        for cross in self.history[key]:

            if current_time - cross["timestamp"] <= limit:
                recent.append(cross)

        return recent

    def count_recent_crosses(
        self,
        symbol,
        timeframe,
        minutes=30,
        current_time=None
    ):

        return len(

            self.get_recent_crosses(
                symbol,
                timeframe,
                minutes,
                current_time
            )

        )

    def get_last_cross(
        self,
        symbol,
        timeframe
    ):

        key = self._key(symbol, timeframe)

        if key not in self.history:
            return None

        if len(self.history[key]) == 0:
            return None

        return self.history[key][-1]

    def get_previous_cross_gap(
        self,
        symbol,
        timeframe,
        current_timestamp
    ):

        last_cross = self.get_last_cross(
            symbol,
            timeframe
        )

        if last_cross is None:
            return None

        gap_ms = (
            current_timestamp
            -
            last_cross["timestamp"]
        )

        rule = TIMEFRAME_RULES.get(timeframe)

        if rule is None:
            raise ValueError(f"Unsupported timeframe: {timeframe}")

        candle_ms = rule["candle_minutes"] * 60 * 1000

        gap_candles = gap_ms // candle_ms

        return gap_candles
