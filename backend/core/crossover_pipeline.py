from backend.behaviour.crossover_filter import CrossoverFilter
from backend.behaviour.crossover_history import CrossoverHistory
from backend.behaviour.crossover_detector import CrossoverDetector
from backend.config.timeframe_rules import TIMEFRAME_RULES
from backend.database.crossover_journal import save_crossover_event


class CrossoverPipeline:

    def __init__(self):

        self.history = CrossoverHistory()

        self.filter = CrossoverFilter(
            min_cross_gap=0,
            max_crosses_30m=3
        )

    def process(
        self,
        symbol,
        timeframe,
        ema7,
        ema25,
        event_time=None,
        open_times=None,
        persist=True
    ):

        detector = CrossoverDetector(
            ema7,
            ema25
        )

        cross = detector.find_latest_cross()

        if not cross:

            return {
                "status": "NO_CROSS"
            }

        # Event identity (Phase 2B): event_time must be the crossover candle's
        # open_time, NOT the scan/wall-clock time. Resolve it from the candle
        # open times when available, so repeated scans of the same crossover
        # map to the same (symbol, timeframe, event_time) key.
        resolved_event_time = event_time

        if (
            open_times is not None
            and cross["index"] < len(open_times)
        ):
            resolved_event_time = int(open_times[cross["index"]])

        if resolved_event_time is None:
            return {
                "status": "ERROR",
                "message": "Missing event time (no candle open_time available)"
            }

        # Journal the EMA values AT the crossover candle (not the last value),
        # so new rows are directly reconciliable to the source candle.
        ema7_at_cross = ema7[cross["index"]] if cross["index"] < len(ema7) else ema7[-1]
        ema25_at_cross = ema25[cross["index"]] if cross["index"] < len(ema25) else ema25[-1]

        rule = TIMEFRAME_RULES.get(timeframe)

        if rule is None:
            return {
                "status": "ERROR",
                "message": f"Unsupported timeframe: {timeframe}"
            }

        previous_cross_gap = (
            self.history.get_previous_cross_gap(
                symbol,
                timeframe,
                resolved_event_time
            )
        )

        recent_count = (
            self.history.count_recent_crosses(
                symbol,
                timeframe,
                30,
                resolved_event_time
            )
        )

        validation = self.filter.validate(
            cross_data=cross,
            previous_cross_gap=previous_cross_gap,
            recent_cross_count=recent_count,
            min_cross_gap=rule["cross_gap"]
        )

        if not validation["valid"]:

            return {
                "status": "FILTERED",
                "reason": validation["reason"],
                "data": validation
            }

        self.history.add_cross(
            symbol,
            timeframe,
            cross["direction"],
            resolved_event_time
        )

        if persist:
            save_crossover_event(
                symbol=symbol,
                timeframe=timeframe,
                direction=cross["direction"],
                event_time=resolved_event_time,
                ema7=ema7_at_cross,
                ema25=ema25_at_cross
            )

        # ---------------------------------------
        # Timeframe Based Alert Logic
        # ---------------------------------------

        alert = False

        if cross["candles_ago"] <= rule["alert_age"]:

            alert = True

            return {

                "status": "SAVED",

                "direction": cross["direction"],

                "candles_ago": cross["candles_ago"],

                "event_time": resolved_event_time,

                "alert": alert,

                "previous_cross_gap": previous_cross_gap,

                "recent_crosses": recent_count

            }

        return {
            "status": "SAVED",
            "direction": cross["direction"],
            "candles_ago": cross["candles_ago"],
            "event_time": resolved_event_time,
            "alert": alert,
            "previous_cross_gap": previous_cross_gap,
            "recent_crosses": recent_count
        }
