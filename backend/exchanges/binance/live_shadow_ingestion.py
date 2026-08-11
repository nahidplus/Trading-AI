"""Opt-in bridge from bounded Binance REST captures to shadow ingestion.

This module performs no work at import time. It requests exactly one public
kline row, preserves the response bytes unchanged, records receipt only after
the response completes, and delegates all identity and normalization semantics
to the existing Binance shadow adapter.
"""

from __future__ import annotations

from datetime import datetime
from typing import Callable, Protocol, runtime_checkable

from backend.domain.capability import SupportState
from backend.domain.coverage import CoverageInput, SourceHealthState
from backend.domain.temporal import canonical_utc
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_FUNDING_SOURCE,
    BINANCE_KLINE_SOURCE,
    BinanceFundingIntervalDeclaration,
    BinancePreparedShadowIngestion,
    BinancePublicRestShadowAdapter,
)


@runtime_checkable
class BinanceRawKlineClient(Protocol):
    def get_klines_raw(
        self,
        symbol: str,
        interval: str,
        limit: int,
        end_time: int | None,
    ) -> bytes:
        ...


@runtime_checkable
class BinanceRawFundingClient(Protocol):
    def get_funding_rate_raw(self, symbol: str, limit: int) -> bytes:
        ...


class BinanceLiveKlineShadowSource:
    """Capture one public kline and prepare the existing shadow pipeline input."""

    def __init__(
        self,
        client: BinanceRawKlineClient,
        adapter: BinancePublicRestShadowAdapter,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawKlineClient):
            raise TypeError("client must implement BinanceRawKlineClient")
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._client = client
        self._adapter = adapter
        self._clock = clock

    def prepare_kline(
        self,
        *,
        symbol: str,
        interval: str,
        end_time: int | None = None,
    ) -> BinancePreparedShadowIngestion:
        if end_time is not None and (
            isinstance(end_time, bool)
            or not isinstance(end_time, int)
            or end_time < 0
        ):
            raise ValueError("end_time must be null or a non-negative integer")

        raw_payload = self._client.get_klines_raw(
            symbol=symbol,
            interval=interval,
            limit=1,
            end_time=end_time,
        )
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw kline client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_kline(
            raw_payload,
            symbol=symbol,
            interval=interval,
            received_at=received_at,
            as_of=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_KLINE_SOURCE,
                    SupportState.SUPPORTED,
                    SourceHealthState.HEALTHY,
                    True,
                ),
            ),
        )


class BinanceLiveFundingShadowSource:
    """Capture two funding records using one explicit interval declaration."""

    def __init__(
        self,
        client: BinanceRawFundingClient,
        adapter: BinancePublicRestShadowAdapter,
        interval: BinanceFundingIntervalDeclaration,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawFundingClient):
            raise TypeError("client must implement BinanceRawFundingClient")
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not isinstance(interval, BinanceFundingIntervalDeclaration):
            raise TypeError("interval must be a BinanceFundingIntervalDeclaration")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._client = client
        self._adapter = adapter
        self._interval = interval
        self._clock = clock

    def prepare_funding_rate(self, *, symbol: str) -> BinancePreparedShadowIngestion:
        raw_payload = self._client.get_funding_rate_raw(symbol=symbol, limit=2)
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw funding client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_funding_rate(
            raw_payload,
            symbol=symbol,
            interval=self._interval,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_FUNDING_SOURCE,
                    SupportState.SUPPORTED,
                    SourceHealthState.HEALTHY,
                    True,
                ),
            ),
        )
