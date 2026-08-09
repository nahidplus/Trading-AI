from backend.scanner.top_mover import TopMover


class TopMoverCandidateSource:
    """Adapt Top Mover rankings to the scanner's symbol-list interface."""

    def __init__(self, top_mover=None, limit=10):
        self.top_mover = top_mover or TopMover()
        self.limit = self._validate_limit(limit)

    def select(self, limit=None):
        selected_limit = self.limit if limit is None else self._validate_limit(limit)
        result = self.top_mover.get(limit=selected_limit)

        if not isinstance(result, dict):
            return self._empty_result()

        gainers = self._symbols(result.get("gainers"), selected_limit)
        losers = self._symbols(result.get("losers"), selected_limit)

        return {
            "gainers": gainers,
            "losers": losers,
            "combined": list(dict.fromkeys(gainers + losers)),
        }

    def build(self, limit=None):
        """Return candidates using the same interface as WatchlistBuilder."""
        return self.select(limit=limit)["combined"]

    @staticmethod
    def _symbols(movers, limit):
        if not isinstance(movers, list):
            return []

        symbols = []

        for mover in movers:
            if not isinstance(mover, dict):
                continue

            symbol = mover.get("symbol")

            if not isinstance(symbol, str) or not symbol:
                continue

            if symbol not in symbols:
                symbols.append(symbol)

            if len(symbols) == limit:
                break

        return symbols

    @staticmethod
    def _validate_limit(limit):
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be a positive integer")

        return limit

    @staticmethod
    def _empty_result():
        return {
            "gainers": [],
            "losers": [],
            "combined": [],
        }
