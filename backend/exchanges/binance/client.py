from backend.exchanges.binance.rest import BinanceREST
import json
from datetime import datetime, timezone
from decimal import Decimal


class BinanceClient:

    def __init__(self):

        self.rest = BinanceREST()

    def candles(
        self,
        symbol,
        interval,
        limit=100,
        end_time=None
    ):

        return self.rest.get_klines(
            symbol,
            interval,
            limit,
            end_time
        )

    def ticker_24hr(self):

        return self.rest.get_24hr_tickers()

    def get_symbol_ticker(self, symbol):
        data = self.rest.get_24hr_ticker(symbol)

        volume = float(data.get("quoteVolume", 0))

        if volume >= 1_000_000_000:
            volume_text = f"{volume/1_000_000_000:.1f}B"
        elif volume >= 1_000_000:
            volume_text = f"{volume/1_000_000:.0f}M"
        else:
            volume_text = f"{volume:,.0f}"

        return {
            "price": float(data.get("lastPrice", 0)),
            "change": float(data.get("priceChangePercent", 0)),
            "volume": volume_text,
        }

    def get_funding_rate(self, symbol):
        """Return the current funding snapshot for display-only enrichment."""

        raw = self.rest.get_premium_index_raw(symbol)
        payload = json.loads(raw.decode("utf-8"))
        next_funding = payload.get("nextFundingTime")
        next_funding_time = None
        if isinstance(next_funding, int) and next_funding >= 0:
            next_funding_time = datetime.fromtimestamp(
                next_funding / 1000,
                tz=timezone.utc,
            )
        return {
            "funding_rate": payload.get("lastFundingRate"),
            "next_funding_time": next_funding_time,
        }

    def get_open_interest(self, symbol):
        """Return the current Binance Futures open-interest snapshot."""

        raw = self.rest.get_open_interest_raw(symbol)
        payload = json.loads(raw.decode("utf-8"))
        observed_at = payload.get("time")
        observed_time = None
        if isinstance(observed_at, int) and observed_at >= 0:
            observed_time = datetime.fromtimestamp(
                observed_at / 1000,
                tz=timezone.utc,
            )
        return {
            "open_interest": payload.get("openInterest"),
            "open_interest_time": observed_time,
        }

    def get_open_interest_changes(self, symbol, periods=("15m", "1h", "4h")):
        """Return within-series OI percentage changes for display only."""

        changes = {}
        errors = {}
        for period in periods:
            try:
                raw = self.rest.get_open_interest_hist_raw(
                    symbol=symbol,
                    period=period,
                    limit=2,
                )
                rows = json.loads(raw.decode("utf-8"))
                if not isinstance(rows, list) or len(rows) < 2:
                    raise ValueError("open-interest history requires two rows")
                ordered = sorted(rows, key=lambda row: row["timestamp"])
                previous = Decimal(str(ordered[-2]["sumOpenInterest"]))
                current = Decimal(str(ordered[-1]["sumOpenInterest"]))
                if previous == 0:
                    raise ValueError("previous open interest cannot be zero")
                changes[period] = (current - previous) / previous * Decimal("100")
            except Exception as error:
                changes[period] = None
                errors[period] = str(error)
        return {
            "changes": changes,
            "errors": errors,
        }
