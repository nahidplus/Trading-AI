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

            f"{'Alert'}"

        )

        print("-" * 50)


    def table_row(

        self,

        timeframe,

        direction,

        age,

        alert

    ):

        print(

            f"{timeframe:<15}"

            f"{self.direction(direction)}"

            f"{age:<10}"

            f"{self.alert(alert)}"

        )


    def filtered(

        self,

        timeframe

    ):

        print(

            f"{timeframe:<15}"

            "FILTERED"

        )


    def no_cross(

        self,

        timeframe

    ):

        print(

            f"{timeframe:<15}"

            "NO CROSS"

        )


    def error(

        self,

        timeframe

    ):

        print(

            f"{timeframe:<15}"

            "ERROR"

        )