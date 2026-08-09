from backend.exchanges.binance.client import BinanceClient
from backend.data.processor import MarketDataProcessor
from backend.indicators.moving_average import add_moving_averages
from backend.core.analyzer import analyze_market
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

            try:

                signal = self._analysis_signal(result)

                result["analysis"] = analyze_market(
                    df,
                    signal_override=signal
                )

            except Exception as analysis_error:

                result["analysis"] = None

                result["analysis_error"] = str(
                    analysis_error
                )

            return result

        except Exception as e:

            import traceback

            traceback.print_exc()

            return {

                "status": "ERROR",

                "message": str(e)

            }

    @staticmethod
    def _analysis_signal(result):

        if result.get("status") != "SAVED":
            return "NONE"

        if result.get("direction") == "UP":
            return "LONG"

        if result.get("direction") == "DOWN":
            return "SHORT"

        return "NONE"
