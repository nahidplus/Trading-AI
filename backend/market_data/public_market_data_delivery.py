import time

from backend.cache.file_cache import FileCache
from backend.market_data.public_market_data import PublicMarketData
from backend.scanner.timeframe_top_movers import TIMEFRAME_MINUTES


class PublicMarketDataDelivery:
    """Website-friendly cached delivery boundary for public market data."""

    TICKER_REFRESH_SECONDS = 60
    TOP_MOVERS_INTERVAL_MS = max(TIMEFRAME_MINUTES.values()) * 60 * 1000

    def __init__(self, market_data=None, cache=None, clock=None):
        self.market_data = market_data or PublicMarketData()
        self.clock = clock or time.time
        self.cache = cache or FileCache(clock=self.clock)

    def get(self, reference_time=None):
        top_movers = self._get_top_movers(reference_time)
        ticker_rankings = self._get_ticker_rankings()

        return {
            "top_movers": top_movers,
            **ticker_rankings,
        }

    def _get_top_movers(self, reference_time):
        resolved = self.market_data.resolve_top_movers_reference_time(
            reference_time
        )
        historical = reference_time is not None
        if historical:
            key = f"public_market_data:top_movers:reference:{resolved}"
            expires_at = None
        else:
            key = "public_market_data:top_movers:current"
            expires_at = (
                resolved + self.TOP_MOVERS_INTERVAL_MS
            ) / 1000

        return self.cache.get_or_refresh(
            key=key,
            generation=resolved,
            expires_at=expires_at,
            loader=lambda: self.market_data.get_top_movers(
                reference_time=resolved
            ),
        )

    def _get_ticker_rankings(self):
        now = self._now()
        generation = int(now // self.TICKER_REFRESH_SECONDS)
        expires_at = (generation + 1) * self.TICKER_REFRESH_SECONDS

        return self.cache.get_or_refresh(
            key="public_market_data:ticker_rankings:current",
            generation=generation,
            expires_at=expires_at,
            loader=self.market_data.get_ticker_rankings,
        )

    def _now(self):
        value = self.clock()
        if hasattr(value, "timestamp"):
            return value.timestamp()
        return float(value)
