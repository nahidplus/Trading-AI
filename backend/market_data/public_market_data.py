from backend.exchanges.binance.client import BinanceClient
from backend.scanner.timeframe_top_movers import TIMEFRAME_MINUTES, TimeframeTopMovers
from backend.scanner.top_mover import TopMover


class PublicMarketData:
    """Read-only aggregate of the public market-ranking engines."""

    MOVERS_LIMIT = 10
    GAINERS_LIMIT = 50
    LOSERS_LIMIT = 50

    def __init__(self, timeframe_movers=None, ticker_movers=None, client=None):
        client = client or BinanceClient()
        self.timeframe_movers = timeframe_movers or TimeframeTopMovers(client=client)
        self.ticker_movers = ticker_movers or TopMover(client=client)

    def get(self, reference_time=None):
        top_movers = self.get_top_movers(reference_time=reference_time)
        ticker_rankings = self.get_ticker_rankings()

        return {
            "top_movers": top_movers,
            **ticker_rankings,
        }

    def resolve_top_movers_reference_time(self, reference_time=None):
        return self.timeframe_movers.resolve_reference_time(reference_time)

    def get_top_movers(self, reference_time=None):
        timeframe_result = self.timeframe_movers.get(
            limit=self.MOVERS_LIMIT,
            reference_time=reference_time,
        )

        return self._timeframe_records(timeframe_result)

    def get_ticker_rankings(self):
        ticker_result = self.ticker_movers.get(limit=self.GAINERS_LIMIT)

        return {
            "top_gainers": self._records(ticker_result, "gainers"),
            "top_losers": self._records(ticker_result, "losers"),
        }

    @staticmethod
    def _timeframe_records(result):
        if not isinstance(result, dict):
            return {timeframe: [] for timeframe in TIMEFRAME_MINUTES}

        timeframes = result.get("timeframes")
        if not isinstance(timeframes, dict):
            return {timeframe: [] for timeframe in TIMEFRAME_MINUTES}

        return {
            timeframe: (
                timeframes.get(timeframe)
                if isinstance(timeframes.get(timeframe), list)
                else []
            )[:PublicMarketData.MOVERS_LIMIT]
            for timeframe in TIMEFRAME_MINUTES
        }

    @staticmethod
    def _records(result, section):
        if not isinstance(result, dict):
            return []

        records = result.get(section)
        if not isinstance(records, list):
            return []

        return records[:PublicMarketData.GAINERS_LIMIT]
