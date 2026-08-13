"""Transport-free Binance Futures REST fixtures for shadow ingestion."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Protocol, runtime_checkable

from backend.domain.book import (
    BookIntegrityTracker,
    BookSequenceUpdate,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.domain.capability import (
    CapabilityIdentity,
    CapabilityRegistry,
    SupportState,
)
from backend.domain.coverage import CoverageInput
from backend.domain.evidence import EvidenceEnvelope, EvidenceStatus
from backend.domain.funding import FundingRateSet
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.temporal import canonical_utc, serialize_timestamp
from backend.domain.units import CanonicalQuantity, CanonicalUnit
from backend.exchanges.binance.capabilities import (
    build_binance_rest_capability_registry,
)
from backend.ingestion import (
    NormalizationResult,
    ObservationNormalizer,
    SourceObservation,
)


BINANCE_TICKER_NORMALIZER_NAME = "binance_futures_ticker_24hr_normalizer"
BINANCE_KLINE_NORMALIZER_NAME = "binance_futures_kline_normalizer"
BINANCE_FUNDING_NORMALIZER_NAME = "binance_futures_funding_rate_normalizer"
BINANCE_OPEN_INTEREST_NORMALIZER_NAME = "binance_futures_open_interest_normalizer"
BINANCE_OPEN_INTEREST_HIST_NORMALIZER_NAME = (
    "binance_futures_open_interest_hist_normalizer"
)
BINANCE_LIQUIDATION_WS_NORMALIZER_NAME = "binance_futures_liquidation_ws_normalizer"
BINANCE_MARK_PRICE_NORMALIZER_NAME = "binance_futures_premium_index_normalizer"
BINANCE_ORDER_BOOK_NORMALIZER_NAME = "binance_futures_depth_normalizer"
BINANCE_SHADOW_NORMALIZER_VERSION = "1.0"
BINANCE_TICKER_SOURCE = "binance:fapi:v1:ticker_24hr"
BINANCE_KLINE_SOURCE = "binance:fapi:v1:klines"
BINANCE_FUNDING_SOURCE = "binance:fapi:v1:fundingRate"
BINANCE_OPEN_INTEREST_SOURCE = "binance:fapi:v1:openInterest"
BINANCE_OPEN_INTEREST_HIST_SOURCE = "binance:futures:data:openInterestHist"
BINANCE_MARK_PRICE_SOURCE = "binance:fapi:v1:premiumIndex"
BINANCE_ORDER_BOOK_SOURCE = "binance:fapi:v1:depth"
# Documented USD-M futures depth request limits (GET /fapi/v1/depth).
BINANCE_DEPTH_LIMITS = frozenset({5, 10, 20, 50, 100, 500, 1000})
# Public liquidation data is delivered only over the USD-M WebSocket
# forceOrder stream (all-symbol !forceOrder@arr and <symbol>@forceOrder).
# The former REST paths (/fapi/v1/allForceOrders, /futures/data/forceOrderHist)
# were verified HTTP 404 on the live public API (P0-LIQ-LIVE-01) and are
# therefore NOT declared as sources.
BINANCE_LIQUIDATION_WS_SOURCE = "binance:fstream:forceOrder"
# Documented USD-M futures force-order status values.
BINANCE_FORCE_ORDER_STATUSES = frozenset(
    {"NEW", "PARTIALLY_FILLED", "FILLED", "CANCELED", "EXPIRED"}
)
# Documented USD-M futures open-interest-history periods.
BINANCE_OPEN_INTEREST_PERIODS = (
    "5m",
    "15m",
    "30m",
    "1h",
    "2h",
    "4h",
    "6h",
    "12h",
    "1d",
)
_MACHINE_ID = re.compile(r"^[a-z0-9][a-z0-9._:/-]*$")
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class BinanceShadowErrorCode(str, Enum):
    MALFORMED_JSON = "malformed-json"
    INVALID_STRUCTURE = "invalid-structure"
    UNSUPPORTED_METRIC = "unsupported-metric"
    UNKNOWN_SYMBOL = "unknown-symbol"
    INVALID_NUMERIC = "invalid-numeric"
    INVALID_TIMESTAMP = "invalid-timestamp"
    INVALID_IDENTITY = "invalid-identity"
    INVALID_INTERVAL = "invalid-interval"
    INVALID_PERIOD = "invalid-period"


class BinanceShadowAdapterError(ValueError):
    def __init__(self, code: BinanceShadowErrorCode, detail: str) -> None:
        if not isinstance(code, BinanceShadowErrorCode):
            raise TypeError("code must be a BinanceShadowErrorCode")
        self.code = code
        self.detail = detail
        super().__init__(f"{code.value}: {detail}")


@runtime_checkable
class BinanceInstrumentResolver(Protocol):
    def resolve(
        self,
        symbol: str,
        market_type: MarketType,
    ) -> InstrumentIdentity | None:
        ...


class StaticBinanceInstrumentResolver:
    """Explicit fixture/replay identity mapping; never slices venue symbols."""

    def __init__(self, instruments: tuple[InstrumentIdentity, ...]) -> None:
        if not isinstance(instruments, tuple) or any(
            not isinstance(item, InstrumentIdentity) for item in instruments
        ):
            raise TypeError("instruments must be an InstrumentIdentity tuple")
        mapping = {}
        for instrument in instruments:
            if instrument.venue != "binance":
                raise ValueError("all instruments must belong to binance")
            key = (instrument.venue_symbol, instrument.market_type)
            if key in mapping:
                raise ValueError("instrument resolver contains a duplicate symbol")
            mapping[key] = instrument
        self._mapping = mapping

    def resolve(
        self,
        symbol: str,
        market_type: MarketType,
    ) -> InstrumentIdentity | None:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(market_type, MarketType):
            raise TypeError("market_type must be a MarketType")
        return self._mapping.get((symbol.strip(), market_type))


@dataclass(frozen=True, slots=True)
class BinancePreparedShadowIngestion:
    observation: SourceObservation
    normalizer: ObservationNormalizer


@dataclass(frozen=True, slots=True)
class BinanceFundingIntervalDeclaration:
    """Pinned source-onboarding fact from Binance fundingInfo metadata."""

    symbol: str
    interval_seconds: int
    metadata_source: str
    metadata_field: str
    declaration_version: str
    timestamp_tolerance_ms: int = 1_000

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol is required")
        object.__setattr__(self, "symbol", self.symbol.strip())
        for field_name in (
            "interval_seconds",
            "timestamp_tolerance_ms",
        ):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{field_name} must be a positive integer")
        for field_name in (
            "metadata_source",
            "metadata_field",
            "declaration_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} is required")
            object.__setattr__(self, field_name, value.strip())

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "interval_seconds": self.interval_seconds,
            "metadata_source": self.metadata_source,
            "metadata_field": self.metadata_field,
            "declaration_version": self.declaration_version,
            "timestamp_tolerance_ms": self.timestamp_tolerance_ms,
        }


BTCUSDT_FUNDING_INTERVAL = BinanceFundingIntervalDeclaration(
    symbol="BTCUSDT",
    interval_seconds=28_800,
    metadata_source="binance:fapi:v1:fundingInfo",
    metadata_field="fundingIntervalHours",
    declaration_version="2026-08-12",
)


class BinancePublicRestShadowAdapter:
    """Build accepted generic observations from supplied Binance JSON bytes."""

    def __init__(
        self,
        resolver: BinanceInstrumentResolver,
        registry: CapabilityRegistry | None = None,
    ) -> None:
        if not isinstance(resolver, BinanceInstrumentResolver):
            raise TypeError("resolver must implement BinanceInstrumentResolver")
        if registry is None:
            registry = build_binance_rest_capability_registry()
        if not isinstance(registry, CapabilityRegistry):
            raise TypeError("registry must be a CapabilityRegistry")
        self.resolver = resolver
        self.registry = registry

    def require_supported_metric(self, metric: str) -> CapabilityIdentity:
        identity = CapabilityIdentity("binance", MarketType.PERPETUAL, metric)
        if self.registry.resolve(identity).support_state is not SupportState.SUPPORTED:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.UNSUPPORTED_METRIC,
                identity.metric,
            )
        return identity

    def prepare_ticker_24hr(
        self,
        raw_payload: bytes,
        *,
        received_at: datetime,
        source_observation_id: str,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        capability = self.require_supported_metric("ticker_24hr")
        canonical_received_at = _required_utc(received_at, "received_at")
        parsed = _parse_ticker(raw_payload)
        instrument = self._resolve(parsed["symbol"])
        _validate_ticker_fields(parsed, instrument)
        observation_id = _machine_id(source_observation_id, "source_observation_id")
        close_time = binance_millis_to_utc(parsed["closeTime"], "closeTime")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:ticker_24hr:"
                f"{instrument.venue_symbol.casefold()}:{observation_id}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_TICKER_SOURCE,
            venue="binance",
            capability=capability,
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-ticker-24hr-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=close_time,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceTicker24hrNormalizer(),
        )

    def prepare_kline(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        interval: str,
        received_at: datetime,
        as_of: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        capability = self.require_supported_metric("klines")
        canonical_received_at = _required_utc(received_at, "received_at")
        canonical_as_of = _required_utc(as_of, "as_of")
        canonical_interval = _machine_id(interval, "interval")
        row = _parse_kline(raw_payload)
        instrument = self._resolve(symbol)
        _validate_kline_fields(row, instrument)
        open_time = binance_millis_to_utc(row[0], "open_time")
        close_time = binance_millis_to_utc(row[6], "close_time")
        if close_time < open_time:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_TIMESTAMP,
                "close_time precedes open_time",
            )
        is_final = close_time <= canonical_as_of
        available_at = (
            max(close_time, canonical_received_at)
            if is_final
            else canonical_received_at
        )
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:klines:"
                f"{instrument.venue_symbol.casefold()}:{canonical_interval}:"
                f"{row[0]}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_KLINE_SOURCE,
            venue="binance",
            capability=capability,
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-kline-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=open_time,
            source_available_at=available_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceKlineNormalizer(canonical_interval, canonical_as_of),
        )

    def prepare_funding_rate(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        interval: BinanceFundingIntervalDeclaration,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        capability = self.require_supported_metric("funding_rate")
        canonical_received_at = _required_utc(received_at, "received_at")
        if not isinstance(interval, BinanceFundingIntervalDeclaration):
            raise TypeError("interval must be a BinanceFundingIntervalDeclaration")
        rows = _parse_funding_history(raw_payload)
        instrument = self._resolve(symbol)
        if interval.symbol != instrument.venue_symbol:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "funding interval symbol",
            )
        _validate_funding_history(rows, instrument, interval)
        previous, latest = rows
        funding_time = binance_millis_to_utc(latest["fundingTime"], "fundingTime")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:funding_rate:"
                f"{instrument.venue_symbol.casefold()}:{latest['fundingTime']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_FUNDING_SOURCE,
            venue="binance",
            capability=capability,
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-funding-rate-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=funding_time,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceFundingRateNormalizer(interval),
        )

    def prepare_open_interest(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        """Prepare a current-OI observation without requiring SUPPORTED status.

        The ``open_interest`` capability remains UNSUPPORTED; this prepares the
        deterministic adapter-level representation only. The shadow pipeline
        will persist RAW and then stop with CAPABILITY_UNSUPPORTED until
        onboarding evidence exists.
        """

        canonical_received_at = _required_utc(received_at, "received_at")
        payload = _parse_open_interest(raw_payload)
        instrument = self._resolve(symbol)
        _validate_open_interest_fields(payload, instrument)
        transaction_time = binance_millis_to_utc(payload["time"], "time")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:open_interest:"
                f"{instrument.venue_symbol.casefold()}:{payload['time']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_OPEN_INTEREST_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance",
                MarketType.PERPETUAL,
                "open_interest",
            ),
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-open-interest-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=transaction_time,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceOpenInterestNormalizer(),
        )

    def prepare_open_interest_hist(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        period: str,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        """Prepare a historical-OI observation without requiring SUPPORTED status.

        Same capability boundary as ``prepare_open_interest``; the pipeline
        keeps ``open_interest`` UNSUPPORTED.

        Rows must arrive in ascending timestamp order; the last row is the
        period end. Binance natively returns newest-first, so transports must
        reorder before preparing.
        """

        canonical_received_at = _required_utc(received_at, "received_at")
        canonical_period = _machine_id(period, "period")
        if canonical_period not in BINANCE_OPEN_INTEREST_PERIODS:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_PERIOD,
                period,
            )
        rows = _parse_open_interest_hist(raw_payload)
        instrument = self._resolve(symbol)
        _validate_open_interest_hist_fields(rows, instrument)
        period_end = binance_millis_to_utc(rows[-1]["timestamp"], "timestamp")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:open_interest_hist:"
                f"{instrument.venue_symbol.casefold()}:{canonical_period}:"
                f"{rows[-1]['timestamp']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_OPEN_INTEREST_HIST_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance",
                MarketType.PERPETUAL,
                "open_interest",
            ),
            received_at=canonical_received_at,
            source_schema_version="binance-futures-open-interest-hist-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=period_end,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceOpenInterestHistNormalizer(canonical_period),
        )

    def prepare_premium_index(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        interval: BinanceFundingIntervalDeclaration,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        """Prepare a premium-index observation for the SUPPORTED mark_price capability.

        Requires ``mark_price`` to be SUPPORTED and pins the funding-rate unit
        to the explicit per-symbol funding interval declaration (the same
        declaration mechanism the funding_rate capability uses).
        """

        capability = self.require_supported_metric("mark_price")
        canonical_received_at = _required_utc(received_at, "received_at")
        if not isinstance(interval, BinanceFundingIntervalDeclaration):
            raise TypeError("interval must be a BinanceFundingIntervalDeclaration")
        payload = _parse_premium_index(raw_payload)
        instrument = self._resolve(symbol)
        if interval.symbol != instrument.venue_symbol:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "premium-index funding interval symbol",
            )
        _validate_premium_index_fields(payload, instrument, interval)
        transaction_time = binance_millis_to_utc(payload["time"], "time")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:mark_price:"
                f"{instrument.venue_symbol.casefold()}:{payload['time']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_MARK_PRICE_SOURCE,
            venue="binance",
            capability=capability,
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-premium-index-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=transaction_time,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceMarkPriceNormalizer(interval),
        )

    def prepare_order_book(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        limit: int,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        """Prepare a depth-snapshot observation without requiring SUPPORTED status.

        The ``order_book`` capability remains UNSUPPORTED; this prepares the
        deterministic adapter-level representation only. The shadow pipeline
        will persist RAW and then stop with CAPABILITY_UNSUPPORTED until
        onboarding evidence exists. The REST depth snapshot carries no
        exchange event timestamp, so source_event_time stays None (no
        invented exchange timestamp) and the normalizer uses the receipt time
        as an explicit conservative proxy.
        """

        canonical_received_at = _required_utc(received_at, "received_at")
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise TypeError("limit must be an integer")
        if limit not in BINANCE_DEPTH_LIMITS:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_INTERVAL,
                "depth limit",
            )
        payload = _parse_depth(raw_payload)
        instrument = self._resolve(symbol)
        _validate_depth_fields(payload)
        snapshot = BookSequenceUpdate(
            BookUpdateKind.SNAPSHOT,
            payload["lastUpdateId"],
            payload["lastUpdateId"],
        )
        result = BookIntegrityTracker().apply(snapshot)
        if result.action is not BookUpdateAction.APPLIED:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "depth snapshot rejected by book integrity tracker",
            )
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:order_book:"
                f"{instrument.venue_symbol.casefold()}:{payload['lastUpdateId']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_ORDER_BOOK_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance",
                MarketType.PERPETUAL,
                "order_book",
            ),
            received_at=canonical_received_at,
            source_schema_version="binance-fapi-depth-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=None,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceOrderBookNormalizer(limit),
        )

    def prepare_liquidation_ws(
        self,
        raw_payload: bytes,
        *,
        symbol: str,
        received_at: datetime,
        coverage_inputs: tuple[CoverageInput, ...],
    ) -> BinancePreparedShadowIngestion:
        """Prepare a WS forceOrder observation without requiring SUPPORTED status.

        The ``liquidations`` capability remains UNSUPPORTED; this prepares the
        deterministic adapter-level representation only. The shadow pipeline
        will persist RAW and then stop with CAPABILITY_UNSUPPORTED until
        onboarding evidence exists.

        The payload is a single forceOrder WS event (``<symbol>@forceOrder``)
        or a non-empty array of events (``!forceOrder@arr``). Rows are
        canonicalized oldest -> newest; the last row is the newest event.
        """

        canonical_received_at = _required_utc(received_at, "received_at")
        rows = _parse_liquidation_ws_envelope(raw_payload)
        instrument = self._resolve(symbol)
        _validate_liquidation_fields(rows, instrument)
        newest_time = binance_millis_to_utc(rows[-1]["time"], "time")
        observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:liquidations:"
                f"{instrument.venue_symbol.casefold()}:{rows[-1]['time']}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_LIQUIDATION_WS_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance",
                MarketType.PERPETUAL,
                "liquidations",
            ),
            received_at=canonical_received_at,
            source_schema_version="binance-fstream-force-order-v1",
            coverage_inputs=coverage_inputs,
            instrument=instrument,
            source_event_time=newest_time,
            source_available_at=canonical_received_at,
        )
        return BinancePreparedShadowIngestion(
            observation,
            BinanceLiquidationWSShadowNormalizer(),
        )

    def _resolve(self, symbol: str) -> InstrumentIdentity:
        instrument = self.resolver.resolve(symbol, MarketType.PERPETUAL)
        if instrument is None:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.UNKNOWN_SYMBOL,
                symbol,
            )
        return instrument


class BinanceTicker24hrNormalizer:
    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "ticker_24hr", BINANCE_TICKER_SOURCE)
        payload = _parse_ticker(observation.raw_payload)
        _require_symbol_matches(observation, payload["symbol"])
        instrument = observation.instrument
        open_time = binance_millis_to_utc(payload["openTime"], "openTime")
        close_time = binance_millis_to_utc(payload["closeTime"], "closeTime")
        if close_time < open_time:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_TIMESTAMP,
                "closeTime precedes openTime",
            )
        value = {
            "metric": "ticker_24hr",
            "window_semantics": "rolling-24-hour",
            "instrument": instrument.to_dict(),
            "price_change": _quantity(
                payload["priceChange"],
                CanonicalUnit.price(instrument.base_asset, instrument.quote_asset),
                "priceChange",
                allow_negative=True,
            ),
            "price_change_percent": _quantity(
                payload["priceChangePercent"],
                CanonicalUnit.percentage(),
                "priceChangePercent",
                allow_negative=True,
            ),
            "weighted_average_price": _positive_price(
                payload["weightedAvgPrice"], instrument, "weightedAvgPrice"
            ),
            "last_price": _positive_price(
                payload["lastPrice"], instrument, "lastPrice"
            ),
            "last_quantity": _non_negative_base(
                payload["lastQty"], instrument, "lastQty"
            ),
            "open_price": _positive_price(
                payload["openPrice"], instrument, "openPrice"
            ),
            "high_price": _positive_price(
                payload["highPrice"], instrument, "highPrice"
            ),
            "low_price": _positive_price(
                payload["lowPrice"], instrument, "lowPrice"
            ),
            "base_volume": _non_negative_base(
                payload["volume"], instrument, "volume"
            ),
            "quote_volume": _non_negative_quote(
                payload["quoteVolume"], instrument, "quoteVolume"
            ),
            "window_open_time": serialize_timestamp(open_time, "openTime"),
            "window_close_time": serialize_timestamp(close_time, "closeTime"),
            "first_trade_id": _count(payload["firstId"], "firstId"),
            "last_trade_id": _count(payload["lastId"], "lastId"),
            "trade_count": _count(payload["count"], "count"),
        }
        freshness_ms = max(
            0,
            int((observation.received_at - close_time).total_seconds() * 1000),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=close_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_TICKER_NORMALIZER_NAME,
        )


class BinanceKlineNormalizer:
    def __init__(self, interval: str, as_of: datetime) -> None:
        self.interval = _machine_id(interval, "interval")
        self.as_of = _required_utc(as_of, "as_of")

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "klines", BINANCE_KLINE_SOURCE)
        row = _parse_kline(observation.raw_payload)
        instrument = observation.instrument
        open_time = binance_millis_to_utc(row[0], "open_time")
        close_time = binance_millis_to_utc(row[6], "close_time")
        if close_time < open_time:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_TIMESTAMP,
                "close_time precedes open_time",
            )
        is_final = close_time <= self.as_of
        available_at = (
            max(close_time, observation.received_at)
            if is_final
            else observation.received_at
        )
        value = {
            "metric": "klines",
            "instrument": instrument.to_dict(),
            "interval": self.interval,
            "open_time": serialize_timestamp(open_time, "open_time"),
            "close_time": serialize_timestamp(close_time, "close_time"),
            "is_final": is_final,
            "open": _positive_price(row[1], instrument, "open"),
            "high": _positive_price(row[2], instrument, "high"),
            "low": _positive_price(row[3], instrument, "low"),
            "close": _positive_price(row[4], instrument, "close"),
            "base_volume": _non_negative_base(row[5], instrument, "volume"),
            "quote_volume": _non_negative_quote(
                row[7], instrument, "quote_asset_volume"
            ),
            "trade_count": _count(row[8], "trade_count"),
            "taker_buy_base_volume": _non_negative_base(
                row[9], instrument, "taker_buy_base_volume"
            ),
            "taker_buy_quote_volume": _non_negative_quote(
                row[10], instrument, "taker_buy_quote_volume"
            ),
        }
        freshness_anchor = close_time if is_final else observation.received_at
        freshness_ms = max(
            0,
            int(
                (observation.received_at - freshness_anchor).total_seconds()
                * 1000
            ),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=open_time,
            available_at=available_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0 if is_final else 0.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_KLINE_NORMALIZER_NAME,
        )


class BinanceFundingRateNormalizer:
    def __init__(self, interval: BinanceFundingIntervalDeclaration) -> None:
        if not isinstance(interval, BinanceFundingIntervalDeclaration):
            raise TypeError("interval must be a BinanceFundingIntervalDeclaration")
        self.interval = interval

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "funding_rate", BINANCE_FUNDING_SOURCE)
        rows = _parse_funding_history(observation.raw_payload)
        instrument = observation.instrument
        _validate_funding_history(rows, instrument, self.interval)
        previous, latest = rows
        previous_time = binance_millis_to_utc(
            previous["fundingTime"],
            "previous_funding_time",
        )
        funding_time = binance_millis_to_utc(
            latest["fundingTime"],
            "fundingTime",
        )
        native = CanonicalQuantity(
            latest["fundingRate"],
            CanonicalUnit.rate(self.interval.interval_seconds),
        )
        funding = FundingRateSet.from_native(
            native,
            native_interval_seconds=self.interval.interval_seconds,
        )
        value = {
            "metric": "funding_rate",
            "instrument": instrument.to_dict(),
            "funding_time": serialize_timestamp(funding_time, "fundingTime"),
            "previous_funding_time": serialize_timestamp(
                previous_time,
                "previous_funding_time",
            ),
            "observed_interval_milliseconds": (
                latest["fundingTime"] - previous["fundingTime"]
            ),
            "interval_declaration": self.interval.to_dict(),
            "funding": funding.to_dict(),
            "mark_price": _positive_price(
                latest["markPrice"],
                instrument,
                "markPrice",
            ),
        }
        freshness_ms = max(
            0,
            int((observation.received_at - funding_time).total_seconds() * 1000),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=funding_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_FUNDING_NORMALIZER_NAME,
        )


class BinanceOpenInterestNormalizer:
    """Normalize one current-OI observation with an explicit unknown unit."""

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "open_interest", BINANCE_OPEN_INTEREST_SOURCE)
        payload = _parse_open_interest(observation.raw_payload)
        _require_symbol_matches(observation, payload["symbol"])
        _validate_open_interest_fields(payload, observation.instrument)
        instrument = observation.instrument
        transaction_time = binance_millis_to_utc(payload["time"], "time")
        value = {
            "metric": "open_interest",
            "instrument": instrument.to_dict(),
            "open_interest": _source_native_quantity(
                payload["openInterest"],
                "openInterest",
            ),
            "source_field": "openInterest",
            "source_unit_status": "unknown",
            "transaction_time": serialize_timestamp(
                transaction_time,
                "time",
            ),
        }
        freshness_ms = max(
            0,
            int((observation.received_at - transaction_time).total_seconds() * 1000),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=transaction_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_OPEN_INTEREST_NORMALIZER_NAME,
        )


class BinanceOpenInterestHistNormalizer:
    """Normalize historical open-interest rows with explicit unknown units."""

    def __init__(self, period: str) -> None:
        self.period = _machine_id(period, "period")
        if self.period not in BINANCE_OPEN_INTEREST_PERIODS:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_PERIOD,
                period,
            )

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "open_interest", BINANCE_OPEN_INTEREST_HIST_SOURCE)
        rows = _parse_open_interest_hist(observation.raw_payload)
        _require_symbol_matches(observation, rows[-1]["symbol"])
        _validate_open_interest_hist_fields(rows, observation.instrument)
        instrument = observation.instrument
        period_end = binance_millis_to_utc(rows[-1]["timestamp"], "timestamp")
        normalized_rows = []
        for row in rows:
            normalized_rows.append(
                {
                    "sum_open_interest": _source_native_quantity(
                        row["sumOpenInterest"],
                        "sumOpenInterest",
                    ),
                    "sum_open_interest_unit_status": "unknown",
                    "sum_open_interest_value": _source_native_quantity(
                        row["sumOpenInterestValue"],
                        "sumOpenInterestValue",
                    ),
                    "sum_open_interest_value_unit_status": "unknown",
                    "period": self.period,
                    "period_end_timestamp": serialize_timestamp(
                        binance_millis_to_utc(row["timestamp"], "timestamp"),
                        "timestamp",
                    ),
                    "source_field": "openInterestHist",
                }
            )
        value = {
            "metric": "open_interest_hist",
            "instrument": instrument.to_dict(),
            "period": self.period,
            "rows": normalized_rows,
        }
        freshness_ms = max(
            0,
            int((observation.received_at - period_end).total_seconds() * 1000),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=period_end,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=len(rows),
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_OPEN_INTEREST_HIST_NORMALIZER_NAME,
        )


class BinanceMarkPriceNormalizer:
    """Normalize one premium-index observation with typed canonical units.

    markPrice/indexPrice/estimatedSettlePrice are typed as
    CanonicalUnit.PRICE (quote per base); lastFundingRate is typed as
    CanonicalUnit.RATE pinned to the explicit funding-interval declaration
    (negatives allowed). RAW bytes remain authoritative and unchanged; no
    basis spread or derived calculations are produced.
    """

    def __init__(self, interval: BinanceFundingIntervalDeclaration) -> None:
        if not isinstance(interval, BinanceFundingIntervalDeclaration):
            raise TypeError("interval must be a BinanceFundingIntervalDeclaration")
        self.interval = interval

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "mark_price", BINANCE_MARK_PRICE_SOURCE)
        payload = _parse_premium_index(observation.raw_payload)
        _require_symbol_matches(observation, payload["symbol"])
        _validate_premium_index_fields(
            payload,
            observation.instrument,
            self.interval,
        )
        instrument = observation.instrument
        transaction_time = binance_millis_to_utc(payload["time"], "time")
        next_funding_time = binance_millis_to_utc(
            payload["nextFundingTime"],
            "nextFundingTime",
        )
        value = {
            "metric": "mark_price",
            "instrument": instrument.to_dict(),
            "mark_price": _positive_price(
                payload["markPrice"],
                instrument,
                "markPrice",
            ),
            "index_price": _positive_price(
                payload["indexPrice"],
                instrument,
                "indexPrice",
            ),
            "estimated_settle_price": _positive_price(
                payload["estimatedSettlePrice"],
                instrument,
                "estimatedSettlePrice",
            ),
            "last_funding_rate": _quantity(
                payload["lastFundingRate"],
                CanonicalUnit.rate(self.interval.interval_seconds),
                "lastFundingRate",
                allow_negative=True,
            ),
            "interval_declaration": self.interval.to_dict(),
            "next_funding_time": serialize_timestamp(
                next_funding_time,
                "nextFundingTime",
            ),
            "transaction_time": serialize_timestamp(
                transaction_time,
                "time",
            ),
            "source_field": "premiumIndex",
            "semantic_scope": (
                "observed source snapshot only; no basis spread or derived "
                "calculations"
            ),
        }
        freshness_ms = max(
            0,
            int(
                (observation.received_at - transaction_time).total_seconds()
                * 1000
            ),
        )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=transaction_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_MARK_PRICE_NORMALIZER_NAME,
        )


class BinanceOrderBookNormalizer:
    """Normalize one REST depth snapshot with source-native price levels.

    Level prices/quantities are preserved as source decimal strings; no
    aggregation, sorting, imbalance, notional-depth or liquidity metrics are
    produced. The REST snapshot carries no exchange event timestamp, so
    ``event_time_semantics`` explicitly records that the receipt time is used
    as the conservative proxy and no exchange timestamp is invented.
    """

    def __init__(self, limit: int) -> None:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise TypeError("limit must be an integer")
        if limit not in BINANCE_DEPTH_LIMITS:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_INTERVAL,
                "depth limit",
            )
        self.limit = limit

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "order_book", BINANCE_ORDER_BOOK_SOURCE)
        payload = _parse_depth(observation.raw_payload)
        _validate_depth_fields(payload)
        instrument = observation.instrument
        snapshot = BookSequenceUpdate(
            BookUpdateKind.SNAPSHOT,
            payload["lastUpdateId"],
            payload["lastUpdateId"],
        )
        tracker = BookIntegrityTracker()
        integrity = tracker.apply(snapshot)
        price_unit = CanonicalUnit.price(instrument.base_asset, instrument.quote_asset)
        quantity_unit = CanonicalUnit.base_quantity(instrument.base_asset)
        bids = [_typed_depth_level(level, "bid", price_unit, quantity_unit) for level in payload["bids"]]
        asks = [_typed_depth_level(level, "ask", price_unit, quantity_unit) for level in payload["asks"]]
        value = {
            "metric": "order_book",
            "instrument": instrument.to_dict(),
            "source_field": "depth",
            "requested_limit": self.limit,
            "last_update_id": payload["lastUpdateId"],
            "snapshot_semantics": "rest-snapshot",
            "sequence_integrity": {
                "action": integrity.action.value,
                "state": integrity.state.value,
                "last_update_id": integrity.last_update_id,
                "reason": integrity.reason.value,
            },
            "bids": bids,
            "asks": asks,
            "depth_level_count": len(bids) + len(asks),
            "unit_semantics": {
                "price": (
                    f"quote ({instrument.quote_asset}) per base "
                    f"({instrument.base_asset})"
                ),
                "quantity": f"base asset ({instrument.base_asset})",
            },
            "event_time_semantics": (
                "not-available-from-source; receipt time used as conservative "
                "proxy, no exchange timestamp invented"
            ),
            "semantic_scope": (
                "source-native snapshot representation only; no imbalance, "
                "notional-depth, liquidity, or market-impact calculations"
            ),
        }
        proxy_time = observation.received_at
        evidence = EvidenceEnvelope(
            value=value,
            event_time=proxy_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=0,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_ORDER_BOOK_NORMALIZER_NAME,
        )


def _typed_depth_level(level, side, price_unit, quantity_unit):
    price = _source_native_quantity(level[0], f"{side} price")
    quantity = _source_native_quantity(level[1], f"{side} quantity")
    return {
        "price": CanonicalQuantity(price, price_unit).to_dict(),
        "quantity": CanonicalQuantity(quantity, quantity_unit).to_dict(),
    }


class BinanceLiquidationWSShadowNormalizer:
    """Normalize one WS forceOrder observation with source-native fields."""

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        _require_metric(observation, "liquidations", BINANCE_LIQUIDATION_WS_SOURCE)
        value, newest_time, source_count = _normalized_liquidation_value(
            observation,
            metric="liquidations",
            semantic_scope=(
                "observed WS force-order execution events only; "
                "no severity inference, no invented calculations"
            ),
            provider_retention=(
                "forceOrder WS stream: real-time events only; "
                "no REST history exists on the public API"
            ),
        )
        evidence = _liquidation_evidence(
            observation,
            value,
            newest_time,
            source_count,
        )
        return _normalization_result(
            observation,
            evidence,
            BINANCE_LIQUIDATION_WS_NORMALIZER_NAME,
        )


def _normalized_liquidation_value(
    observation: SourceObservation,
    *,
    metric: str,
    semantic_scope: str,
    provider_retention: str,
) -> tuple[dict[str, Any], datetime, int]:
    """Build the shared source-native liquidation value projection."""

    rows = _parse_liquidation_ws_envelope(observation.raw_payload)
    _require_symbol_matches(observation, rows[-1]["symbol"])
    _validate_liquidation_fields(rows, observation.instrument)
    instrument = observation.instrument
    newest_time = binance_millis_to_utc(rows[-1]["time"], "time")
    normalized_rows = [
        {
            "symbol": row["symbol"],
            "price": _source_native_quantity(row["price"], "price"),
            "orig_qty": _source_native_quantity(row["origQty"], "origQty"),
            "executed_qty": _source_native_quantity(
                row["executedQty"],
                "executedQty",
            ),
            "average_price": _source_native_quantity(
                row["averagePrice"],
                "averagePrice",
            ),
            "status": row["status"],
            "event_time": serialize_timestamp(
                binance_millis_to_utc(row["time"], "time"),
                "time",
            ),
        }
        for row in rows
    ]
    value = {
        "metric": metric,
        "instrument": instrument.to_dict(),
        "semantic_scope": semantic_scope,
        "unit_semantics": {
            "price": (
                f"quote ({instrument.quote_asset}) per base "
                f"({instrument.base_asset})"
            ),
            "orig_qty": f"base asset ({instrument.base_asset})",
            "executed_qty": f"base asset ({instrument.base_asset})",
            "average_price": (
                f"quote ({instrument.quote_asset}) per base "
                f"({instrument.base_asset})"
            ),
        },
        "retention": {
            "provider_advertised": provider_retention,
            "availability": (
                "provider-advertised retention, not a guaranteed "
                "availability claim"
            ),
        },
        "rows": normalized_rows,
    }
    return value, newest_time, len(rows)


def _liquidation_evidence(
    observation: SourceObservation,
    value: dict[str, Any],
    newest_time: datetime,
    source_count: int,
) -> EvidenceEnvelope:
    freshness_ms = max(
        0,
        int((observation.received_at - newest_time).total_seconds() * 1000),
    )
    return EvidenceEnvelope(
        value=value,
        event_time=newest_time,
        available_at=observation.received_at,
        received_at=observation.received_at,
        source=observation.source,
        venue=observation.venue,
        source_count=source_count,
        freshness_ms=freshness_ms,
        quality_score=1.0,
        coverage_score=1.0,
        status=EvidenceStatus.FRESH,
    )


def binance_millis_to_utc(value: Any, field_name: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_TIMESTAMP,
            field_name,
        )
    try:
        seconds, milliseconds = divmod(value, 1000)
        return _UNIX_EPOCH + timedelta(
            seconds=seconds,
            milliseconds=milliseconds,
        )
    except (OverflowError, ValueError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_TIMESTAMP,
            field_name,
        ) from error


_TICKER_FIELDS = {
    "symbol",
    "priceChange",
    "priceChangePercent",
    "weightedAvgPrice",
    "lastPrice",
    "lastQty",
    "openPrice",
    "highPrice",
    "lowPrice",
    "volume",
    "quoteVolume",
    "openTime",
    "closeTime",
    "firstId",
    "lastId",
    "count",
}

_OPEN_INTEREST_FIELDS = {
    "symbol",
    "openInterest",
    "time",
}

_OPEN_INTEREST_HIST_FIELDS = {
    "symbol",
    "sumOpenInterest",
    "sumOpenInterestValue",
    "timestamp",
}

# The documented ``interestRate`` response field is deliberately not
# projected: the onboarding scope preserves exactly these fields. The raw
# payload bytes always retain interestRate when present.
_MARK_PRICE_FIELDS = {
    "symbol",
    "markPrice",
    "indexPrice",
    "estimatedSettlePrice",
    "lastFundingRate",
    "nextFundingTime",
    "time",
}

_DEPTH_FIELDS = {
    "lastUpdateId",
    "bids",
    "asks",
}

# forceOrder WS envelope fields (top level) and order-object fields.
_WS_LIQUIDATION_EVENT_FIELDS = {"e", "E", "o"}
_WS_LIQUIDATION_ORDER_FIELDS = {"s", "S", "o", "f", "q", "p", "ap", "X", "l", "z"}


def _parse_json(raw_payload: bytes) -> Any:
    if not isinstance(raw_payload, bytes):
        raise TypeError("raw_payload must be bytes")
    try:
        text = raw_payload.decode("utf-8")
        return json.loads(
            text,
            parse_constant=lambda value: (_raise_invalid_numeric(value)),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.MALFORMED_JSON,
            "payload is not strict UTF-8 JSON",
        ) from error


def _parse_ticker(raw_payload: bytes) -> dict[str, Any]:
    payload = _parse_json(raw_payload)
    if not isinstance(payload, dict):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "ticker payload must be an object",
        )
    missing = _TICKER_FIELDS - set(payload)
    if missing:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "ticker fields missing: " + ", ".join(sorted(missing)),
        )
    if not isinstance(payload["symbol"], str) or not payload["symbol"].strip():
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "symbol",
        )
    return payload


def _parse_kline(raw_payload: bytes) -> list[Any]:
    payload = _parse_json(raw_payload)
    if (
        not isinstance(payload, list)
        or len(payload) != 1
        or not isinstance(payload[0], list)
        or len(payload[0]) != 12
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "kline payload must contain exactly one 12-field row",
        )
    return payload[0]


def _parse_funding_history(raw_payload: bytes) -> list[dict[str, Any]]:
    payload = _parse_json(raw_payload)
    if (
        not isinstance(payload, list)
        or len(payload) != 2
        or any(not isinstance(row, dict) for row in payload)
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "funding history must contain exactly two object rows",
        )
    required = {"symbol", "fundingTime", "fundingRate", "markPrice"}
    for row in payload:
        missing = required - set(row)
        if missing:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "funding fields missing: " + ", ".join(sorted(missing)),
            )
    return payload


def _validate_funding_history(
    rows: list[dict[str, Any]],
    instrument: InstrumentIdentity,
    interval: BinanceFundingIntervalDeclaration,
) -> None:
    previous, latest = rows
    for row in rows:
        _require_symbol_value(row["symbol"], instrument)
        binance_millis_to_utc(row["fundingTime"], "fundingTime")
        _quantity(
            row["fundingRate"],
            CanonicalUnit.rate(interval.interval_seconds),
            "fundingRate",
            allow_negative=True,
        )
        _positive_price(row["markPrice"], instrument, "markPrice")
    observed_delta = latest["fundingTime"] - previous["fundingTime"]
    if observed_delta <= 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_TIMESTAMP,
            "funding history must be in ascending order",
        )
    expected_delta = interval.interval_seconds * 1_000
    if abs(observed_delta - expected_delta) > interval.timestamp_tolerance_ms:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_INTERVAL,
            "funding history spacing contradicts the interval declaration",
        )


def _parse_open_interest(raw_payload: bytes) -> dict[str, Any]:
    payload = _parse_json(raw_payload)
    if not isinstance(payload, dict):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "open-interest payload must be an object",
        )
    missing = _OPEN_INTEREST_FIELDS - set(payload)
    if missing:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "open-interest fields missing: " + ", ".join(sorted(missing)),
        )
    if not isinstance(payload["symbol"], str) or not payload["symbol"].strip():
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "symbol",
        )
    return payload


def _parse_premium_index(raw_payload: bytes) -> dict[str, Any]:
    payload = _parse_json(raw_payload)
    if not isinstance(payload, dict):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "premium-index payload must be an object",
        )
    missing = _MARK_PRICE_FIELDS - set(payload)
    if missing:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "premium-index fields missing: " + ", ".join(sorted(missing)),
        )
    if not isinstance(payload["symbol"], str) or not payload["symbol"].strip():
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "symbol",
        )
    return payload


def _parse_depth(raw_payload: bytes) -> dict[str, Any]:
    payload = _parse_json(raw_payload)
    if not isinstance(payload, dict):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "depth payload must be an object",
        )
    missing = _DEPTH_FIELDS - set(payload)
    if missing:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "depth fields missing: " + ", ".join(sorted(missing)),
        )
    return payload


def _validate_depth_fields(
    payload: dict[str, Any],
) -> None:
    last_update_id = payload["lastUpdateId"]
    if (
        isinstance(last_update_id, bool)
        or not isinstance(last_update_id, int)
        or last_update_id < 0
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "lastUpdateId",
        )
    for side in ("bids", "asks"):
        levels = payload[side]
        if not isinstance(levels, list) or not levels:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                f"depth {side} must be a non-empty array",
            )
        for level in levels:
            if not isinstance(level, list) or len(level) != 2:
                raise BinanceShadowAdapterError(
                    BinanceShadowErrorCode.INVALID_STRUCTURE,
                    f"depth {side} level must be a [price, quantity] pair",
                )
            _positive_quantity(level[0], f"{side} price")
            _source_native_quantity(level[1], f"{side} quantity")


def _positive_quantity(value: Any, field_name: str) -> str:
    """Source-native quantity that must be strictly positive."""

    result = _source_native_quantity(value, field_name)
    if Decimal(result) <= 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    return result


def _validate_premium_index_fields(
    payload: dict[str, Any],
    instrument: InstrumentIdentity,
    interval: BinanceFundingIntervalDeclaration,
) -> None:
    if (
        not isinstance(payload["symbol"], str)
        or payload["symbol"] != instrument.venue_symbol
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            "premium-index symbol",
        )
    if interval.symbol != instrument.venue_symbol:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            "premium-index funding interval symbol",
        )
    _positive_price(payload["markPrice"], instrument, "markPrice")
    _positive_price(payload["indexPrice"], instrument, "indexPrice")
    _positive_price(
        payload["estimatedSettlePrice"],
        instrument,
        "estimatedSettlePrice",
    )
    # Funding rates are legitimately signed; negatives are accepted.
    _quantity(
        payload["lastFundingRate"],
        CanonicalUnit.rate(interval.interval_seconds),
        "lastFundingRate",
        allow_negative=True,
    )
    binance_millis_to_utc(payload["nextFundingTime"], "nextFundingTime")
    binance_millis_to_utc(payload["time"], "time")


def _validate_open_interest_fields(
    payload: dict[str, Any],
    instrument: InstrumentIdentity,
) -> None:
    if (
        not isinstance(payload["symbol"], str)
        or payload["symbol"] != instrument.venue_symbol
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            "open-interest symbol",
        )
    binance_millis_to_utc(payload["time"], "time")
    _source_native_quantity(payload["openInterest"], "openInterest")


def _parse_open_interest_hist(raw_payload: bytes) -> list[dict[str, Any]]:
    payload = _parse_json(raw_payload)
    if not isinstance(payload, list) or not payload:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "open-interest history must be a non-empty array",
        )
    for row in payload:
        if not isinstance(row, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "open-interest history row must be an object",
            )
        missing = _OPEN_INTEREST_HIST_FIELDS - set(row)
        if missing:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "open-interest history fields missing: "
                + ", ".join(sorted(missing)),
            )
    return payload


def _validate_open_interest_hist_fields(
    rows: list[dict[str, Any]],
    instrument: InstrumentIdentity,
) -> None:
    previous_millis: int | None = None
    for row in rows:
        if (
            not isinstance(row["symbol"], str)
            or row["symbol"] != instrument.venue_symbol
        ):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "open-interest history symbol",
            )
        _source_native_quantity(row["sumOpenInterest"], "sumOpenInterest")
        _source_native_quantity(
            row["sumOpenInterestValue"],
            "sumOpenInterestValue",
        )
        timestamp = row["timestamp"]
        binance_millis_to_utc(timestamp, "timestamp")
        if previous_millis is not None and timestamp <= previous_millis:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_TIMESTAMP,
                "open-interest history must be in ascending order",
            )
        previous_millis = timestamp


def _source_native_quantity(
    value: Any,
    field_name: str,
    *,
    allow_negative: bool = False,
) -> str:
    """Validate a source-native quantity and return its exact lexical form.

    Validation parses with Decimal (rejecting booleans, floats, NaN/infinity,
    malformed decimals, and prohibited negative values unless
    ``allow_negative`` is set) but serialization returns the untouched source
    string so exact precision such as trailing zeros survives. No
    CanonicalUnit or CanonicalQuantity is attached: the unit is unknown, not
    dimensionless.
    """

    if isinstance(value, bool) or isinstance(value, float):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if isinstance(value, str):
        try:
            decimal_value = Decimal(value)
        except (InvalidOperation, ValueError) as error:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            ) from error
        if not decimal_value.is_finite():
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            )
        if not allow_negative and decimal_value < 0:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            )
        return value
    if isinstance(value, int):
        if not allow_negative and value < 0:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            )
        return str(value)
    raise BinanceShadowAdapterError(
        BinanceShadowErrorCode.INVALID_NUMERIC,
        field_name,
    )


def _parse_liquidation_ws_envelope(
    raw_payload: bytes,
) -> list[dict[str, Any]]:
    """Parse a forceOrder WS envelope into canonical liquidation rows.

    Accepts either a single forceOrder event object (``<symbol>@forceOrder``)
    or a non-empty array of event objects (``!forceOrder@arr``). The short WS
    fields are mapped to the canonical liquidation row shape: s -> symbol,
    p -> price, q -> origQty, z -> executedQty, ap -> averagePrice,
    X -> status, and time = o.T (order trade time) preferred, falling back
    to E (event time) when T is absent. Arrival order is preserved; the
    shared validator enforces non-decreasing time.
    """

    payload = _parse_json(raw_payload)
    events = payload if isinstance(payload, list) else [payload]
    if not events:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            "forceOrder envelope must be a non-empty array",
        )
    rows = []
    for event in events:
        if not isinstance(event, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "forceOrder event must be an object",
            )
        missing = _WS_LIQUIDATION_EVENT_FIELDS - set(event)
        if missing:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "forceOrder event fields missing: "
                + ", ".join(sorted(missing)),
            )
        if event.get("e") != "forceOrder":
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "forceOrder event type",
            )
        order = event.get("o")
        if not isinstance(order, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "forceOrder order object",
            )
        missing_order = _WS_LIQUIDATION_ORDER_FIELDS - set(order)
        if missing_order:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "forceOrder order fields missing: "
                + ", ".join(sorted(missing_order)),
            )
        rows.append(
            {
                "symbol": order["s"],
                "price": order["p"],
                "origQty": order["q"],
                "executedQty": order["z"],
                "averagePrice": order["ap"],
                "status": order["X"],
                "time": order.get("T", event.get("E")),
            }
        )
    return rows


def _validate_liquidation_fields(
    rows: list[dict[str, Any]],
    instrument: InstrumentIdentity,
) -> None:
    previous_millis: int | None = None
    for row in rows:
        if (
            not isinstance(row["symbol"], str)
            or row["symbol"] != instrument.venue_symbol
        ):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "liquidation symbol",
            )
        _source_native_quantity(row["price"], "price")
        _source_native_quantity(row["origQty"], "origQty")
        _source_native_quantity(row["executedQty"], "executedQty")
        _source_native_quantity(row["averagePrice"], "averagePrice")
        if (
            not isinstance(row["status"], str)
            or row["status"] not in BINANCE_FORCE_ORDER_STATUSES
        ):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "liquidation status",
            )
        timestamp = row["time"]
        binance_millis_to_utc(timestamp, "time")
        # Bursts legitimately share the same event millisecond, so only
        # strictly decreasing order is rejected (non-decreasing allowed).
        if previous_millis is not None and timestamp < previous_millis:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_TIMESTAMP,
                "liquidations must be in non-decreasing time order",
            )
        previous_millis = timestamp


def _require_symbol_value(
    symbol: Any,
    instrument: InstrumentIdentity,
) -> None:
    if not isinstance(symbol, str) or symbol != instrument.venue_symbol:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            "funding symbol",
        )


def _validate_ticker_fields(
    payload: dict[str, Any],
    instrument: InstrumentIdentity,
) -> None:
    _quantity(
        payload["priceChange"],
        CanonicalUnit.price(instrument.base_asset, instrument.quote_asset),
        "priceChange",
        allow_negative=True,
    )
    _quantity(
        payload["priceChangePercent"],
        CanonicalUnit.percentage(),
        "priceChangePercent",
        allow_negative=True,
    )
    for field_name in (
        "weightedAvgPrice",
        "lastPrice",
        "openPrice",
        "highPrice",
        "lowPrice",
    ):
        _positive_price(payload[field_name], instrument, field_name)
    for field_name in ("lastQty", "volume"):
        _non_negative_base(payload[field_name], instrument, field_name)
    _non_negative_quote(payload["quoteVolume"], instrument, "quoteVolume")
    for field_name in ("firstId", "lastId", "count"):
        _count(payload[field_name], field_name)


def _validate_kline_fields(
    row: list[Any],
    instrument: InstrumentIdentity,
) -> None:
    for field_name, index in (
        ("open", 1),
        ("high", 2),
        ("low", 3),
        ("close", 4),
    ):
        _positive_price(row[index], instrument, field_name)
    for field_name, index in (
        ("volume", 5),
        ("taker_buy_base_volume", 9),
    ):
        _non_negative_base(row[index], instrument, field_name)
    for field_name, index in (
        ("quote_asset_volume", 7),
        ("taker_buy_quote_volume", 10),
    ):
        _non_negative_quote(row[index], instrument, field_name)
    _count(row[8], "trade_count")


def _quantity(
    value: Any,
    unit: CanonicalUnit,
    field_name: str,
    *,
    allow_negative: bool,
) -> dict[str, Any]:
    if isinstance(value, bool) or isinstance(value, float):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    try:
        decimal_value = Decimal(value) if isinstance(value, (str, int)) else None
    except (InvalidOperation, ValueError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        ) from error
    if decimal_value is None or not decimal_value.is_finite():
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if not allow_negative and decimal_value < 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    try:
        return CanonicalQuantity(decimal_value, unit).to_dict()
    except (TypeError, ValueError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        ) from error


def _positive_price(
    value: Any,
    instrument: InstrumentIdentity,
    field_name: str,
) -> dict[str, Any]:
    result = _quantity(
        value,
        CanonicalUnit.price(instrument.base_asset, instrument.quote_asset),
        field_name,
        allow_negative=False,
    )
    if Decimal(result["value"]) <= 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    return result


def _non_negative_base(
    value: Any,
    instrument: InstrumentIdentity,
    field_name: str,
) -> dict[str, Any]:
    return _quantity(
        value,
        CanonicalUnit.base_quantity(instrument.base_asset),
        field_name,
        allow_negative=False,
    )


def _non_negative_quote(
    value: Any,
    instrument: InstrumentIdentity,
    field_name: str,
) -> dict[str, Any]:
    return _quantity(
        value,
        CanonicalUnit.quote_notional(instrument.quote_asset),
        field_name,
        allow_negative=False,
    )


def _count(value: Any, field_name: str) -> dict[str, Any]:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    return CanonicalQuantity(value, CanonicalUnit.dimensionless()).to_dict()


def _normalization_result(
    observation: SourceObservation,
    evidence: EvidenceEnvelope,
    transformation_name: str,
) -> NormalizationResult:
    return NormalizationResult(
        evidence=evidence,
        normalized_record_id=f"normalized:{observation.raw_record_id}",
        normalized_schema_version=BINANCE_SHADOW_NORMALIZER_VERSION,
        transformation_name=transformation_name,
        transformation_version=BINANCE_SHADOW_NORMALIZER_VERSION,
    )


def _require_metric(
    observation: SourceObservation,
    metric: str,
    source: str,
) -> None:
    if observation.capability.metric != metric or observation.source != source:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            metric,
        )


def _require_symbol_matches(
    observation: SourceObservation,
    symbol: str,
) -> None:
    if (
        observation.instrument is None
        or observation.instrument.venue_symbol != symbol
    ):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            symbol,
        )


def _required_utc(value: datetime, field_name: str) -> datetime:
    canonical = canonical_utc(value, field_name)
    if canonical is None:
        raise ValueError(f"{field_name} is required")
    return canonical


def _machine_id(value: str, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = value.strip().casefold()
    if not normalized or not _MACHINE_ID.fullmatch(normalized):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_IDENTITY,
            field_name,
        )
    return normalized


def _raise_invalid_numeric(value: str) -> None:
    raise BinanceShadowAdapterError(
        BinanceShadowErrorCode.INVALID_NUMERIC,
        value,
    )
