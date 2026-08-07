class CrossoverFilter:

    def __init__(
        self,
        min_cross_gap=30,
        max_crosses_30m=3
    ):

        self.min_cross_gap = min_cross_gap
        self.max_crosses_30m = max_crosses_30m


    def validate(
        self,
        cross_data,
        previous_cross_gap=None,
        recent_cross_count=0,
        min_cross_gap=None
    ):

        if not cross_data:

            return {
                "valid": False,
                "reason": "NO_CROSS"
            }


        # Rule 1:
        # Previous crossover too close

        required_gap = (
            self.min_cross_gap
            if min_cross_gap is None
            else min_cross_gap
        )

        if (
            previous_cross_gap is not None
            and previous_cross_gap < required_gap
        ):

            return {
                "valid": False,
                "reason": "RECENT_PREVIOUS_CROSS",
                "previous_cross_gap": previous_cross_gap
            }


        # Rule 2:
        # Too many crosses = sideways/noise

        if recent_cross_count >= self.max_crosses_30m:

            return {
                "valid": False,
                "reason": "HIGH_NOISE",
                "recent_crosses": recent_cross_count
            }


        return {
            "valid": True,
            "reason": "VALID_CROSS",
            "direction": cross_data["direction"],
            "candles_ago": cross_data["candles_ago"],
            "recent_crosses": recent_cross_count
        }
