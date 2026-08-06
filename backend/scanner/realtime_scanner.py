import time

from exchanges.binance.client import BinanceClient
from data.processor import MarketDataProcessor
from indicators.moving_average import add_moving_averages
from core.crossover_pipeline import CrossoverPipeline
from config.watchlist_builder import WatchlistBuilder


class RealtimeScanner:

    def __init__(self):

        self.client = BinanceClient()
        self.processor = MarketDataProcessor()
        self.pipeline = CrossoverPipeline()
        self.watchlist_builder = WatchlistBuilder()

    def process_pair(self, symbol):

        try:

            raw = self.client.candles(
                symbol=symbol,
                interval="1m",
                limit=100
            )

            df = self.processor.process(raw)

            df = add_moving_averages(df)

            result = self.pipeline.process(
                symbol=symbol,
                timeframe="1m",
                ema7=df["EMA7"].tolist(),
                ema25=df["EMA25"].tolist(),
                event_time=int(time.time() * 1000)
            )

            return result

        except Exception as e:

            return {
                "status": "ERROR",
                "message": str(e)
            }

    def scan(self):

        watchlist = self.watchlist_builder.build()

        print()
        print("=" * 60)
        print("Realtime EMA Crossover Scanner")
        print("=" * 60)
        print()

        print(f"Pairs Loaded : {len(watchlist)}")
        print()

        alert_yes = 0
        alert_no = 0
        filtered = 0
        no_cross = 0
        errors = 0

        for symbol in watchlist:

            result = self.process_pair(symbol)

            print("=" * 40)
            print(symbol)
            print()

            status = result["status"]

            if status == "SAVED":

                trend = result["trend"]

                arrow = "↑" if trend == "UP" else "↓"

                print(f"Cross Direction  : {arrow} {trend}")
                print(f"Cross Age        : {result['candles_ago']} candles")
                print()

                if result["alert"]:

                    alert_yes += 1
                    print("Alert            : YES")

                else:

                    alert_no += 1
                    print("Alert            : NO")

            elif status == "FILTERED":

                filtered += 1

                print("Status            : FILTERED")
                print(f"Reason            : {result['reason']}")

            elif status == "NO_CROSS":

                no_cross += 1

                print("Status            : NO CROSS")

            else:

                errors += 1

                print("Status            : ERROR")
                print(result["message"])

            print("=" * 40)
            print()

            time.sleep(0.05)

        print("=" * 60)
        print("SCAN SUMMARY")
        print("=" * 60)
        print()

        print(f"Pairs Scanned : {len(watchlist)}")
        print(f"Alert YES     : {alert_yes}")
        print(f"Alert NO      : {alert_no}")
        print(f"Filtered      : {filtered}")
        print(f"No Cross      : {no_cross}")
        print(f"Errors        : {errors}")

        print()
        print("=" * 60)


def main():

    scanner = RealtimeScanner()
    scanner.scan()


if __name__ == "__main__":

    main()