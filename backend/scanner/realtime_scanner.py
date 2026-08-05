import time

from exchanges.binance.client import BinanceClient

from data.processor import MarketDataProcessor

from indicators.moving_average import add_moving_averages

from core.crossover_pipeline import CrossoverPipeline

WATCHLIST = [
    "HEIUSDT",
    "SIRENUSDT",
    "1000PEPEUSDT",
    "WIFUSDT",
    "ARKUSDT",
]


class RealtimeScanner:

    def __init__(self):

        self.client = BinanceClient()

        self.processor = MarketDataProcessor()

        self.pipeline = CrossoverPipeline()


    def process_pair(
        self,
        symbol
    ):

        try:

            raw = self.client.candles(

                symbol=symbol,

                interval="1m",

                limit=100

            )


            df = self.processor.process(
                raw
            )


            df = add_moving_averages(
                df
            )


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

        print()

        print("=" * 60)

        print("Scanning...")

        print("=" * 60)

        print()


        for symbol in WATCHLIST:

            result = self.process_pair(
                symbol
            )


            if result["status"] == "NO_CROSS":

                print(
                    f"{symbol:<15}  NO CROSS"
                )


            elif result["status"] == "FILTERED":

                print(
                    f"{symbol:<15}  FILTERED  ({result['reason']})"
                )


            elif result["status"] == "SAVED":

                print(
                    f"{symbol:<15}  "
                    f"{result['direction']}  "
                    f"VALID"
                )


            
            else:

                print(f"{symbol}")

                print()

                print("ERROR")

                print(result)

                print("-" * 40)
                


def main():

    scanner = RealtimeScanner()

    scanner.scan()


if __name__ == "__main__":

    main()

    