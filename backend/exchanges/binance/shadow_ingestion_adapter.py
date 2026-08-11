"""Transport-free Binance Futures REST fixtures for shadow ingestion."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Protocol, runtime_checkable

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
BINANCE_SHADOW_NORMALIZER_VERSION = "1.0"
BINANCE_TICKER_SOURCE = "binance:fapi:v1:ticker_24hr"
BINANCE_KLINE_SOURCE = "binance:fapi:v1:klines"
BINANCE_FUNDING_SOURCE = "binance:fapi:v1:fundingRate"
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
