"""
MA7 Hold Quality Analyzer

Purpose:
    Measures how well recent candles are holding above MA7.

Author:
    Trading-AI

Version:
    1.0
"""


class MA7HoldAnalyzer:

    def __init__(self):
        pass

    def candle_hold_score(self, high, low, ma7):
        """
        Returns hold score for a single candle.

        Score:
            100 = Fully above MA7
             90 = <=10% penetration
             70 = <=20%
             50 = <=30%
              0 = >30%
        """

        # Perfect hold
        if low >= ma7:
            return 100, 0

        candle_range = high - low

        # Avoid division by zero
        if candle_range == 0:
            return 100 if low >= ma7 else 0, 100

        penetration = ma7 - low

        penetration_percent = (penetration / candle_range) * 100

        if penetration_percent <= 10:
            score = 90

        elif penetration_percent <= 20:
            score = 70

        elif penetration_percent <= 30:
            score = 50

        else:
            score = 0

        return score, penetration_percent

    def analyze(self, candles):
        """
        candles = [
            {
                "high": ...,
                "low": ...,
                "ma7": ...
            }
        ]
        """

        scores = []
        penetrations = []

        for candle in candles:

            score, penetration = self.candle_hold_score(
                candle["high"],
                candle["low"],
                candle["ma7"]
            )

            scores.append(score)
            penetrations.append(penetration)

        hold_score = sum(scores) / len(scores)

        average_penetration = sum(penetrations) / len(penetrations)

        if hold_score >= 90:
            quality = "VERY_HIGH"

        elif hold_score >= 75:
            quality = "HIGH"

        elif hold_score >= 60:
            quality = "MEDIUM"

        elif hold_score >= 40:
            quality = "LOW"

        else:
            quality = "VERY_LOW"

        return {

            "hold_score": round(hold_score, 2),

            "quality": quality,

            "average_penetration": round(
                average_penetration,
                2
            ),

            "details": scores
        }