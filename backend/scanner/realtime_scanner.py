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
            funding = self.processor.funding(symbol)
            open_interest = self.processor.open_interest(symbol)
            open_interest_changes = self.processor.open_interest_changes(symbol)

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

                        result["alert"],

                        result.get("analysis")

                    )

                elif result["status"] == "FILTERED":

                    self.formatter.filtered(

                        timeframe,

                        result.get("analysis")

                    )

                elif result["status"] == "NO_CROSS":

                    self.formatter.no_cross(

                        timeframe,

                        result.get("analysis")

                    )

                else:

                    self.formatter.error(

                        timeframe

                    )

            print()

            print(self.formatter.funding_text(funding))

            print()

            print(self.formatter.open_interest_text(
                open_interest,
                open_interest_changes,
            ))

            print()

            alignment = self._directional_alignment(
                results
            )

            print(
                self.formatter.alignment_text(
                    alignment
                )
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

    @staticmethod
    def _directional_alignment(results):

        bullish = []
        bearish = []
        sideways = []
        available = []

        for timeframe in TIMEFRAMES:
            result = results.get(timeframe, {})
            analysis = result.get("analysis")

            if not isinstance(analysis, dict):
                continue

            trend_data = analysis.get("trend") or {}
            trend = trend_data.get("trend")

            if trend not in {
                "BULLISH",
                "BEARISH",
                "SIDEWAYS",
                "NEUTRAL"
            }:
                continue

            available.append(timeframe)

            if trend == "BULLISH":
                bullish.append(timeframe)
            elif trend == "BEARISH":
                bearish.append(timeframe)
            else:
                sideways.append(timeframe)

        if not available:
            direction = "UNAVAILABLE"
            aligned = False
        elif len(bullish) == len(available):
            direction = "BULLISH"
            aligned = True
        elif len(bearish) == len(available):
            direction = "BEARISH"
            aligned = True
        elif len(sideways) == len(available):
            direction = "SIDEWAYS"
            aligned = False
        else:
            direction = "MIXED"
            aligned = False

        return {
            "direction": direction,
            "aligned": aligned,
            "bullish_timeframes": bullish,
            "bearish_timeframes": bearish,
            "sideways_timeframes": sideways,
            "available_timeframes": available
        }


def main():

    scanner = RealtimeScanner()

    scanner.scan()


if __name__ == "__main__":

    main()
