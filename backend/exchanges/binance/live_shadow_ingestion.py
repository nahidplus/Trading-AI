"""Opt-in bridge from bounded Binance REST captures to shadow ingestion.

This module performs no work at import time. Each source requests exactly one
bounded public capture, preserves the response bytes unchanged (except the
required historical row reorder), records receipt only after the response
completes, and delegates all identity and normalization semantics to the
existing Binance shadow adapter.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Callable, Protocol, runtime_checkable

from backend.domain.capability import SupportState
from backend.domain.coverage import CoverageInput, SourceHealthState
from backend.domain.temporal import canonical_utc
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_DEPTH_LIMITS,
    BINANCE_FUNDING_SOURCE,
    BINANCE_KLINE_SOURCE,
    BINANCE_LIQUIDATION_WS_SOURCE,
    BINANCE_MARK_PRICE_SOURCE,
    BINANCE_OPEN_INTEREST_HIST_SOURCE,
    BINANCE_OPEN_INTEREST_PERIODS,
    BINANCE_OPEN_INTEREST_SOURCE,
    BINANCE_ORDER_BOOK_SOURCE,
    BinanceFundingIntervalDeclaration,
    BinancePreparedShadowIngestion,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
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


@runtime_checkable
class BinanceRawLiquidationWSClient(Protocol):
    """Minimal liquidation-specific WebSocket message source.

    Returns exactly the raw bytes of the next forceOrder WS message. No
    reconnect, heartbeat, subscription or lifecycle management lives here;
    this is the narrow injected seam a future full WS transport can replace.
    """

    def next_liquidation_message(self) -> bytes:
        ...


@runtime_checkable
class BinanceRawOpenInterestClient(Protocol):
    def get_open_interest_raw(self, symbol: str) -> bytes:
        ...

    def get_open_interest_hist_raw(
        self,
        symbol: str,
        period: str,
        limit: int,
        start_time: int | None,
        end_time: int | None,
    ) -> bytes:
        ...


@runtime_checkable
class BinanceRawMarkPriceClient(Protocol):
    def get_premium_index_raw(self, symbol: str) -> bytes:
        ...


@runtime_checkable
class BinanceRawDepthClient(Protocol):
    def get_depth_raw(self, symbol: str, limit: int) -> bytes:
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


class BinanceLiveOpenInterestShadowSource:
    """Opt-in OI transport bridge; capability stays UNSUPPORTED.

    Fetches exactly one bounded public capture per call, records receipt only
    after the response completes, reorders historical rows oldest -> newest
    (Binance returns newest-first), and delegates to the existing adapter.
    Real network execution is opt-in and never exercised by the offline suite.
    """

    def __init__(
        self,
        client: BinanceRawOpenInterestClient,
        adapter: BinancePublicRestShadowAdapter,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawOpenInterestClient):
            raise TypeError("client must implement BinanceRawOpenInterestClient")
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._client = client
        self._adapter = adapter
        self._clock = clock

    def prepare_open_interest(
        self,
        *,
        symbol: str,
    ) -> BinancePreparedShadowIngestion:
        raw_payload = self._client.get_open_interest_raw(symbol=symbol)
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw open-interest client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_open_interest(
            raw_payload,
            symbol=symbol,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_OPEN_INTEREST_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
                ),
            ),
        )

    def prepare_open_interest_hist(
        self,
        *,
        symbol: str,
        period: str,
        limit: int = 2,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> BinancePreparedShadowIngestion:
        # Transport is the strict gate: exact documented period only (no
        # casefold/strip). The adapter is more lenient via _machine_id.
        if period not in BINANCE_OPEN_INTEREST_PERIODS:
            raise ValueError("period must be a documented open-interest period")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        for field_name, value in (
            ("start_time", start_time),
            ("end_time", end_time),
        ):
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ValueError(
                    f"{field_name} must be null or a non-negative integer"
                )

        raw_payload = self._client.get_open_interest_hist_raw(
            symbol=symbol,
            period=period,
            limit=limit,
            start_time=start_time,
            end_time=end_time,
        )
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw open-interest client must return bytes")
        ordered_payload = _reorder_open_interest_hist_rows(raw_payload)
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_open_interest_hist(
            ordered_payload,
            symbol=symbol,
            period=period,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_OPEN_INTEREST_HIST_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
                ),
            ),
        )


class BinanceLiveMarkPriceShadowSource:
    """Opt-in premium-index transport bridge for the SUPPORTED mark_price path.

    Fetches exactly one bounded public capture per call, records receipt only
    after the response completes, and delegates to the existing adapter. The
    funding-rate unit is pinned to the explicit per-symbol funding interval
    declaration. Real network execution is opt-in and never exercised by the
    offline suite.
    """

    def __init__(
        self,
        client: BinanceRawMarkPriceClient,
        adapter: BinancePublicRestShadowAdapter,
        interval: BinanceFundingIntervalDeclaration,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawMarkPriceClient):
            raise TypeError("client must implement BinanceRawMarkPriceClient")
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

    def prepare_premium_index(
        self,
        *,
        symbol: str,
    ) -> BinancePreparedShadowIngestion:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        raw_payload = self._client.get_premium_index_raw(symbol=symbol)
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw premium-index client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_premium_index(
            raw_payload,
            symbol=symbol,
            interval=self._interval,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_MARK_PRICE_SOURCE,
                    SupportState.SUPPORTED,
                    SourceHealthState.HEALTHY,
                    True,
                ),
            ),
        )


class BinanceLiveOrderBookShadowSource:
    """Opt-in depth transport bridge; capability stays UNSUPPORTED.

    Fetches exactly one bounded public depth snapshot per call, records
    receipt only after the response completes, and delegates to the existing
    adapter. The transport is the strict gate for the documented depth
    limits. Real network execution is opt-in and never exercised by the
    offline suite.
    """

    def __init__(
        self,
        client: BinanceRawDepthClient,
        adapter: BinancePublicRestShadowAdapter,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawDepthClient):
            raise TypeError("client must implement BinanceRawDepthClient")
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._client = client
        self._adapter = adapter
        self._clock = clock

    def prepare_order_book(
        self,
        *,
        symbol: str,
        limit: int = 5,
    ) -> BinancePreparedShadowIngestion:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        # Transport is the strict gate: exact documented limit only.
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise TypeError("limit must be an integer")
        if limit not in BINANCE_DEPTH_LIMITS:
            raise ValueError("limit must be a documented depth limit")
        raw_payload = self._client.get_depth_raw(symbol=symbol, limit=limit)
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw depth client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_order_book(
            raw_payload,
            symbol=symbol,
            limit=limit,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_ORDER_BOOK_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
                ),
            ),
        )


class BinanceLiveLiquidationWSShadowSource:
    """Opt-in liquidation WS bridge; capability stays UNSUPPORTED.

    Pulls exactly one forceOrder WS message per call (raw bytes preserved
    unchanged), records receipt only after the message is received, and
    delegates to the existing adapter. No reconnect, heartbeat, subscription
    or lifecycle management: this is the minimal liquidation-specific seam.
    Real network execution is opt-in and never exercised by the offline suite.
    """

    def __init__(
        self,
        client: BinanceRawLiquidationWSClient,
        adapter: BinancePublicRestShadowAdapter,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(client, BinanceRawLiquidationWSClient):
            raise TypeError("client must implement BinanceRawLiquidationWSClient")
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._client = client
        self._adapter = adapter
        self._clock = clock

    def prepare_liquidation_event(
        self,
        *,
        symbol: str,
    ) -> BinancePreparedShadowIngestion:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        raw_payload = self._client.next_liquidation_message()
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw liquidation WS client must return bytes")
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._adapter.prepare_liquidation_ws(
            raw_payload,
            symbol=symbol,
            received_at=received_at,
            coverage_inputs=(
                CoverageInput(
                    BINANCE_LIQUIDATION_WS_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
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


def _reorder_open_interest_hist_rows(raw_payload: bytes) -> bytes:
    """Return deterministic ascending rows from a newest-first response.

    Binance returns ``/futures/data/openInterestHist`` newest-first. The
    adapter contract requires ascending rows (last row = period end), so the
    transport reorders oldest -> newest before preparing. Numeric values and
    field completeness are preserved; only row order and JSON key order are
    canonicalized. No unit or semantic interpretation happens here.
    """

    if not isinstance(raw_payload, bytes):
        raise TypeError("raw payload must be bytes")
    try:
        rows: Any = json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.MALFORMED_JSON,
            "payload is not strict UTF-8 JSON",
        ) from error
    if (
        not isinstance(rows, list)
        or not rows
        or any(not isinstance(row, dict) for row in rows)
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "open-interest history must be a non-empty array of objects",
        )
    for row in rows:
        timestamp = row.get("timestamp")
        if isinstance(timestamp, bool) or not isinstance(timestamp, int):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "open-interest history rows require an integer timestamp",
            )
    ordered = sorted(rows, key=lambda row: row["timestamp"])
    return json.dumps(
        ordered,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
