from collections import defaultdict
import time


class CrossoverHistory:

    def __init__(self):
        self.history = defaultdict(list)


    def add_cross(
        self,
        symbol,
        direction,
        timestamp=None
    ):

        if timestamp is None:
            timestamp = int(time.time() * 1000)


        self.history[symbol].append(
            {
                "direction": direction,
                "timestamp": timestamp
            }
        )


    def get_recent_crosses(
        self,
        symbol,
        minutes=30,
        current_time=None
    ):

        if symbol not in self.history:
            return []


        if current_time is None:
            current_time = int(time.time() * 1000)


        limit = minutes * 60 * 1000


        recent = []


        for cross in self.history[symbol]:

            if (
                current_time - cross["timestamp"]
                <= limit
            ):
                recent.append(cross)


        return recent



    def count_recent_crosses(
        self,
        symbol,
        minutes=30,
        current_time=None
    ):

        return len(
            self.get_recent_crosses(
                symbol,
                minutes,
                current_time
            )
        )



    def get_last_cross(
        self,
        symbol
    ):

        if symbol not in self.history:
            return None


        if len(self.history[symbol]) == 0:
            return None


        return self.history[symbol][-1]



    def get_previous_cross_gap(
        self,
        symbol,
        current_timestamp
    ):

        last_cross = self.get_last_cross(
            symbol
        )


        if last_cross is None:
            return None


        gap_ms = (
            current_timestamp
            -
            last_cross["timestamp"]
        )


        # 1 minute candle gap
        gap_candles = (
            gap_ms // (60 * 1000)
        )


        return gap_candles