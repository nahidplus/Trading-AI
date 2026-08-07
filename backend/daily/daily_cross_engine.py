import time

from backend.behaviour.crossover_detector import CrossoverDetector
from backend.config.watchlist_builder import WatchlistBuilder
from backend.data.processor import MarketDataProcessor
from backend.database.daily_cross_journal import DailyCrossJournal
from backend.exchanges.binance.client import BinanceClient
from backend.indicators.moving_average import add_moving_averages


DAY_MS = 24 * 60 * 60 * 1000


class DailyCrossEngine:

    def __init__(
        self,
        client=None,
        watchlist_builder=None,
        journal=None,
    ):

        self.client = client or BinanceClient()
        self.watchlist_builder = watchlist_builder or WatchlistBuilder()
        self.processor = MarketDataProcessor()
        self.journal = journal or DailyCrossJournal()

    def scan(self):

        results = []

        for symbol in self.watchlist_builder.build():

            result = self.process_symbol(symbol)

            if result:
                results.append(result)

        return results

    def process_symbol(self, symbol):

        raw_candles = self.client.candles(
            symbol=symbol,
            interval="1d",
            limit=200,
        )

        dataframe = self.processor.process(raw_candles)
        dataframe = add_moving_averages(dataframe)

        cross = CrossoverDetector(
            dataframe["EMA7"].tolist(),
            dataframe["EMA25"].tolist(),
        ).find_latest_cross()

        if not cross:
            return None

        crossover_candle = dataframe.iloc[cross["index"]]
        crossover_time = int(crossover_candle["open_time"])

        event = {
            "symbol": symbol,
            "direction": cross["direction"],
            "crossover_time": crossover_time,
            "crossover_price": float(crossover_candle["close"]),
            "ema7": float(crossover_candle["EMA7"]),
            "ema25": float(crossover_candle["EMA25"]),
            "days_since": self._days_since(crossover_time),
        }

        event["saved"] = self.journal.save(event)

        return event

    def get_events(self, symbol=None):

        events = self.journal.list_events(symbol)

        for event in events:
            event["days_since"] = self._days_since(event["crossover_time"])

        return events

    @staticmethod
    def _days_since(crossover_time):

        return max(
            0,
            (int(time.time() * 1000) - crossover_time) // DAY_MS,
        )
