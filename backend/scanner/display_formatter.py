from colorama import Fore
from colorama import Style


class DisplayFormatter:


    def direction(self, direction):

        if direction == "UP":

            return (

                Fore.GREEN

                + f"{'↑ UP':<18}"

                + Style.RESET_ALL

            )

        elif direction == "DOWN":

            return (

                Fore.RED

                + f"{'↓ DOWN':<18}"

                + Style.RESET_ALL

            )

        return f"{'-':<18}"


    def alert(self, alert):

        if alert:

            return (

                Fore.YELLOW

                + "YES"

                + Style.RESET_ALL

            )

        return ""


    def pair_title(

        self,

        symbol,

        volume,

        price,

        change

    ):

        if change >= 0:

            change_text = (

                Fore.GREEN

                + f"+{change:.2f}%"

                + Style.RESET_ALL

            )

        else:

            change_text = (

                Fore.RED

                + f"{change:.2f}%"

                + Style.RESET_ALL

            )

        left = f"{symbol} ({volume})"

        right = f"Price : {price} ({change_text})"

        return f"{left:<35}{right:>35}"


    def table_header(self):

        print(

            f"{'Timeframe':<15}"

            f"{'Direction':<18}"

            f"{'Age':<10}"

            f"{'Alert':<10}"

            f"{'Trend':<12}"

            f"{'Score':<8}"

            f"{'Strength':<12}"

            f"{'Confirm'}"

        )

        print("-" * 100)


    def table_row(

        self,

        timeframe,

        direction,

        age,

        alert,

        analysis=None

    ):

        fields = self.analysis_fields(analysis)

        print(

            f"{timeframe:<15}"

            f"{self.direction(direction)}"

            f"{age:<10}"

            f"{self.alert_column(alert)}"

            f"{fields['trend']:<12}"

            f"{fields['score']:<8}"

            f"{fields['strength']:<12}"

            f"{fields['confirmation']}"

        )

    def alert_column(self, alert):

        if alert:
            return self.alert(alert) + (" " * 7)

        return " " * 10


    def filtered(

        self,

        timeframe,

        analysis=None

    ):

        self.status_row(
            timeframe,
            "FILTERED",
            analysis
        )


    def no_cross(

        self,

        timeframe,

        analysis=None

    ):

        self.status_row(
            timeframe,
            "NO CROSS",
            analysis
        )


    def error(

        self,

        timeframe

    ):

        print(

            f"{timeframe:<15}"

            "ERROR"

        )

    def status_row(

        self,

        timeframe,

        status,

        analysis=None

    ):

        fields = self.analysis_fields(analysis)

        print(

            f"{timeframe:<15}"

            f"{status:<38}"

            f"{fields['trend']:<12}"

            f"{fields['score']:<8}"

            f"{fields['strength']:<12}"

            f"{fields['confirmation']}"

        )

    @staticmethod
    def analysis_fields(analysis):

        if not isinstance(analysis, dict):
            return {
                "trend": "-",
                "score": "-",
                "strength": "-",
                "confirmation": "-"
            }

        trend = analysis.get("trend") or {}
        score = analysis.get("score") or {}
        strength = analysis.get("strength") or {}
        confirmation = analysis.get("confirmation") or {}

        return {
            "trend": trend.get("trend", "-"),
            "score": score.get("score", "-"),
            "strength": strength.get("status", "-"),
            "confirmation": confirmation.get("status", "-")
        }

    @staticmethod
    def alignment_text(alignment):

        direction = alignment["direction"]

        if direction == "UNAVAILABLE":
            return "MTF Alignment : UNAVAILABLE"

        groups = []

        for label, key in (
            ("Bullish", "bullish_timeframes"),
            ("Bearish", "bearish_timeframes"),
            ("Sideways", "sideways_timeframes")
        ):
            timeframes = alignment[key]

            if timeframes:
                groups.append(
                    f"{label}: {', '.join(timeframes)}"
                )

        detail = " | ".join(groups)

        return f"MTF Alignment : {direction} | {detail}"
