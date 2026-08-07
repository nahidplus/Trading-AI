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
        event_time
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
                event_time
            )
        )

        recent_count = (
            self.history.count_recent_crosses(
                symbol,
                timeframe,
                30,
                event_time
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
            event_time
        )

        save_crossover_event(
            symbol=symbol,
            timeframe=timeframe,
            direction=cross["direction"],
            event_time=event_time,
            ema7=ema7[-1],
            ema25=ema25[-1]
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

                "alert": alert,

                "previous_cross_gap": previous_cross_gap,

                "recent_crosses": recent_count

            }

        return {
            "status": "SAVED",
            "direction": cross["direction"],
            "candles_ago": cross["candles_ago"],
            "alert": alert,
            "previous_cross_gap": previous_cross_gap,
            "recent_crosses": recent_count
        }
