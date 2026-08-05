def make_decision(multi_result):

    one_min = multi_result["1m"]
    fifteen_min = multi_result["15m"]
    one_hour = multi_result["1h"]


    decision = "WAIT"
    confidence = 0
    reasons = []


    signal = one_min["signal"]["signal"]


    trend_1m = one_min["trend"]["trend"]
    trend_15m = fifteen_min["trend"]["trend"]
    trend_1h = one_hour["trend"]["trend"]


    confirmation = one_min["confirmation"]["confirmed"]

    score = one_min["score"]["score"]


    # LONG Logic

    if signal == "LONG":

        if (
            trend_15m == "BULLISH"
            and trend_1h == "BULLISH"
            and confirmation
        ):
            decision = "LONG"
            confidence = 80

            reasons.append(
                "Higher timeframe bullish"
            )

            reasons.append(
                "Confirmed LONG crossover"
            )


    # SHORT Logic

    elif signal == "SHORT":

        if (
            trend_15m == "BEARISH"
            and trend_1h == "BEARISH"
            and confirmation
        ):
            decision = "SHORT"
            confidence = 80

            reasons.append(
                "Higher timeframe bearish"
            )

            reasons.append(
                "Confirmed SHORT crossover"
            )


    # WAIT explanation

    if decision == "WAIT":

        confidence = 0

        reasons.append(
            "No valid multi-timeframe setup"
        )


    return {
        "decision": decision,
        "confidence": confidence,
        "reasons": reasons
    }