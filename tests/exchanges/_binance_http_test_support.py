"""Test-only construction support for deterministic Binance HTTP fakes."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Callable
from unittest.mock import patch

from backend.exchanges.binance.http_transport import (
    BINANCE_FAPI_BASE_URL,
    BinanceHttpTransport,
)


def build_binance_transport_for_test(
    client: Any,
    *,
    base_url: str = BINANCE_FAPI_BASE_URL,
    clock: Callable[[], datetime] | None = None,
) -> BinanceHttpTransport:
    """Patch only httpx construction; production still owns the concrete wrapper."""

    with (
        patch(
            "backend.exchanges.binance.http_client.httpx.AsyncHTTPTransport",
            return_value=object(),
        ),
        patch(
            "backend.exchanges.binance.http_client.httpx.AsyncClient",
            return_value=client,
        ),
    ):
        return BinanceHttpTransport(base_url=base_url, clock=clock)
