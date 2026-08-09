import time

from colorama import init

from backend.scanner.pair_processor import PairProcessor
from backend.scanner.display_formatter import DisplayFormatter
from backend.scanner.scanner_summary import ScannerSummary

from backend.behaviour.alert_manager import AlertManager

from backend.config.watchlist_builder import WatchlistBuilder

init(autoreset=True)


TIMEFRAMES = [

    "1m",

    "5m",

    "15m",

    "1h",

    "4h",

    "1d"

]


class RealtimeScanner:


    def __init__(self, candidate_source=None, persist=True):

        self.processor = PairProcessor()

        self.formatter = DisplayFormatter()

        self.summary = ScannerSummary()

        self.alert_manager = AlertManager()

        self.watchlist_builder = candidate_source or WatchlistBuilder()

        self.persist = persist


    def scan(self):

        try:
            watchlist = self.watchlist_builder.build()
        except Exception as error:
            print(f"Unable to load scan candidates: {error}")
            self.summary.print()
            return

        watchlist = self._normalize_symbols(watchlist)

        print()

        print("=" * 60)

        print(

            "Realtime EMA Multi-Timeframe Scanner"

        )

        print("=" * 60)

        print()

        print(

            f"Pairs Loaded : {len(watchlist)}"

        )

        print()

        # ==========================================================
# PART 2 START
# ==========================================================

        for symbol in watchlist:

            self.summary.add_pair()

            self.alert_manager.reset()

            results = {}

            for timeframe in TIMEFRAMES:

                result = self.processor.process(

                    symbol,

                    timeframe,

                    persist=self.persist

                )

                results[timeframe] = result

                self.alert_manager.process(

                    timeframe,

                    result

                )

                time.sleep(0.05)

            ticker = self.processor.client.get_symbol_ticker(symbol)

            volume = ticker["volume"]

            price = ticker["price"]

            change = ticker["change"]

            print("=" * 60)

            print(

                self.formatter.pair_title(

                    symbol,

                    volume,

                    price,

                    change

                )

            )

            print("=" * 60)

            print()

            self.formatter.table_header()

            for timeframe in TIMEFRAMES:

                result = results[timeframe]

                if result["status"] == "SAVED":

                    self.formatter.table_row(

                        timeframe,

                        result["direction"],

                        result["candles_ago"],

                        result["alert"]

                    )

                elif result["status"] == "FILTERED":

                    self.formatter.filtered(

                        timeframe

                    )

                elif result["status"] == "NO_CROSS":

                    self.formatter.no_cross(

                        timeframe

                    )

                else:

                    self.formatter.error(

                        timeframe

                    )

            print()

            self.summary.add_results(
                results.values()
            )

            print(

                "Alert Trigger : "

                + self.alert_manager.trigger_text()

            )

            print()

# ==========================================================
# PART 2 END
# ==========================================================

        self.summary.print()

    @staticmethod
    def _normalize_symbols(symbols):
        if not isinstance(symbols, (list, tuple)):
            return []

        return list(dict.fromkeys(
            symbol
            for symbol in symbols
            if isinstance(symbol, str)
            and symbol
            and symbol.endswith("USDT")
        ))


def main():

    scanner = RealtimeScanner()

    scanner.scan()


if __name__ == "__main__":

    main()
