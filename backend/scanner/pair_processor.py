from backend.exchanges.binance.client import BinanceClient
from backend.data.processor import MarketDataProcessor
from backend.indicators.moving_average import add_moving_averages
from backend.core.crossover_pipeline import CrossoverPipeline


class PairProcessor:

    def __init__(self):

        self.client = BinanceClient()

        self.processor = MarketDataProcessor()

        self.pipeline = CrossoverPipeline()

    def process(
        self,
        symbol,
        timeframe,
        persist=True
    ):

        try:

            raw = self.client.candles(

                symbol=symbol,

                interval=timeframe,

                limit=100

            )

            df = self.processor.process(raw)

            df = add_moving_averages(df)

            result = self.pipeline.process(

                symbol=symbol,

                timeframe=timeframe,

                ema7=df["EMA7"].tolist(),

                ema25=df["EMA25"].tolist(),

                event_time=None,

                open_times=df["open_time"].tolist(),

                persist=persist

            )

            return result

        except Exception as e:

            import traceback

            traceback.print_exc()

            return {

                "status": "ERROR",

                "message": str(e)

            }
