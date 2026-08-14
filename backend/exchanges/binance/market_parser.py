"""Fixture-first parser for Binance USD-M futures ``exchangeInfo`` payloads.

The parser is deliberately isolated from the adapter and returns only the
venue-neutral canonical market metadata contracts. Unsupported or malformed
individual symbols are excluded deterministically; no Binance payload mapping
escapes this module.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from backend.domain.instrument import InstrumentIdentity, MarketType, normalize_asset_code
from backend.domain.temporal import canonical_utc
from backend.domain.universe import (
    CanonicalMarketMetadata,
    ContractForm,
    ListingExpiryInfo,
    MarketLifecycleStatus,
    UnknownValue,
)


BINANCE_MARKET_PARSER_VERSION = "binance.exchangeinfo.parser.v1"
BINANCE_EXCHANGE_INFO_SOURCE_REFERENCE = "binance:fapi/v1/exchangeInfo"

_DELIVERY_CONTRACT_TYPES = frozenset(
    {
        "CURRENT_QUARTER",
        "NEXT_QUARTER",
        "CURRENT_QUARTER_DELIVERING",
        "NEXT_QUARTER_DELIVERING",
    }
)


class BinanceMarketParserError(ValueError):
    """Raised when the exchangeInfo document cannot be structurally read."""


class BinanceExchangeInfoParser:
    """Map supported Binance exchangeInfo symbols to canonical metadata."""

    def __init__(
        self,
        *,
        parser_version: str = BINANCE_MARKET_PARSER_VERSION,
        source_metadata_reference: str = BINANCE_EXCHANGE_INFO_SOURCE_REFERENCE,
    ) -> None:
        if not isinstance(parser_version, str) or not parser_version.strip():
            raise ValueError("parser_version must be non-empty")
        if not isinstance(source_metadata_reference, str) or not source_metadata_reference.strip():
            raise ValueError("source_metadata_reference must be non-empty")
        self._parser_version = parser_version.strip()
        self._source_metadata_reference = source_metadata_reference.strip()

    def parse(
        self,
        payload: Mapping[str, Any] | str | bytes,
        *,
        event_time: datetime | None = None,
        available_at: datetime | None = None,
        received_at: datetime | None = None,
        observed_at: datetime | None = None,
        raw_lineage_reference: Any = UnknownValue.UNKNOWN,
    ) -> tuple[CanonicalMarketMetadata, ...]:
        """Return supported markets in deterministic canonical-id order.

        ``observed_at`` is an explicit convenience for fixture callers. When
        supplied, it fills any omitted temporal context; no clock is read and
        no timestamp is inferred from the Binance document.
        """

        event_time_value = _required_context_time(event_time, observed_at, "event_time")
        available_at_value = _required_context_time(available_at, observed_at, "available_at")
        received_at_value = _required_context_time(received_at, observed_at, "received_at")
        document = _decode_document(payload)
        symbols = document.get("symbols")
        if not isinstance(symbols, list):
            raise BinanceMarketParserError("exchangeInfo symbols must be a list")

        parsed: list[CanonicalMarketMetadata] = []
        for symbol in symbols:
            if not isinstance(symbol, Mapping):
                continue
            metadata = self._parse_symbol(
                symbol,
                event_time=event_time_value,
                available_at=available_at_value,
                received_at=received_at_value,
                raw_lineage_reference=raw_lineage_reference,
            )
            if metadata is not None:
                parsed.append(metadata)
        return tuple(sorted(parsed, key=lambda item: item.instrument.canonical_id))

    def _parse_symbol(
        self,
        symbol: Mapping[str, Any],
        *,
        event_time: datetime,
        available_at: datetime,
        received_at: datetime,
        raw_lineage_reference: Any,
    ) -> CanonicalMarketMetadata | None:
        try:
            venue_symbol = _required_text(symbol, "symbol")
            _required_text(symbol, "pair")
            base_asset = normalize_asset_code(symbol.get("baseAsset"), "baseAsset")
            quote_asset = normalize_asset_code(symbol.get("quoteAsset"), "quoteAsset")
            settle_asset = _settle_asset(symbol)
            contract_type = _required_text(symbol, "contractType").upper()
            status = _required_text(symbol, "status").upper()
            onboard_time = _binance_time_ms(symbol.get("onboardDate"), "onboardDate")
            delivery_value = symbol.get("deliveryDate")
            if delivery_value is not None:
                _binance_time_ms(delivery_value, "deliveryDate")
            if status != "TRADING":
                return None
            if contract_type != "PERPETUAL":
                if contract_type in _DELIVERY_CONTRACT_TYPES:
                    return None
                return None
            contract_form = _contract_form(
                base_asset=base_asset,
                quote_asset=quote_asset,
                settle_asset=settle_asset,
            )
            if contract_form is not ContractForm.LINEAR:
                return None
            instrument = InstrumentIdentity(
                venue="binance",
                market_type=MarketType.PERPETUAL,
                base_asset=base_asset,
                quote_asset=quote_asset,
                venue_symbol=venue_symbol,
            )
            return CanonicalMarketMetadata(
                instrument=instrument,
                venue_market_id=venue_symbol,
                settle_asset=settle_asset,
                lifecycle_status=MarketLifecycleStatus.ACTIVE,
                contract_form=ContractForm.LINEAR,
                perpetual=True,
                listing_expiry=ListingExpiryInfo(
                    listing_time=onboard_time,
                    expiry_time=UnknownValue.UNKNOWN,
                ),
                contract_specification_reference=UnknownValue.UNKNOWN,
                source_metadata_reference=self._source_metadata_reference,
                event_time=event_time,
                available_at=available_at,
                received_at=received_at,
                raw_lineage_reference=raw_lineage_reference,
                parser_version=self._parser_version,
            )
        except (TypeError, ValueError, OverflowError, OSError):
            return None


def parse_exchange_info(
    payload: Mapping[str, Any] | str | bytes,
    *,
    event_time: datetime | None = None,
    available_at: datetime | None = None,
    received_at: datetime | None = None,
    observed_at: datetime | None = None,
    raw_lineage_reference: Any = UnknownValue.UNKNOWN,
) -> tuple[CanonicalMarketMetadata, ...]:
    """Convenience entry point for the Binance exchangeInfo parser."""

    return BinanceExchangeInfoParser().parse(
        payload,
        event_time=event_time,
        available_at=available_at,
        received_at=received_at,
        observed_at=observed_at,
        raw_lineage_reference=raw_lineage_reference,
    )


def _decode_document(payload: Mapping[str, Any] | str | bytes) -> Mapping[str, Any]:
    if isinstance(payload, Mapping):
        document = payload
    elif isinstance(payload, bytes):
        try:
            document = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise BinanceMarketParserError("exchangeInfo payload is not valid UTF-8 JSON") from error
    elif isinstance(payload, str):
        try:
            document = json.loads(payload)
        except json.JSONDecodeError as error:
            raise BinanceMarketParserError("exchangeInfo payload is not valid JSON") from error
    else:
        raise TypeError("exchangeInfo payload must be a mapping, JSON string, or JSON bytes")
    if not isinstance(document, Mapping):
        raise BinanceMarketParserError("exchangeInfo payload must contain an object")
    return document


def _required_context_time(
    value: datetime | None,
    observed_at: datetime | None,
    field_name: str,
) -> datetime:
    candidate = value if value is not None else observed_at
    normalized = canonical_utc(candidate, field_name)
    if normalized is None:
        raise ValueError(f"{field_name} is required")
    return normalized


def _required_text(symbol: Mapping[str, Any], field_name: str) -> str:
    value = symbol.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} is required")
    return value.strip()


def _settle_asset(symbol: Mapping[str, Any]) -> str:
    if "settleAsset" in symbol:
        settle_asset = normalize_asset_code(symbol.get("settleAsset"), "settleAsset")
        if "marginAsset" in symbol:
            margin_asset = normalize_asset_code(symbol.get("marginAsset"), "marginAsset")
            if settle_asset != margin_asset:
                raise ValueError("settleAsset and marginAsset must agree")
        return settle_asset
    return normalize_asset_code(symbol.get("marginAsset"), "marginAsset")


def _contract_form(*, base_asset: str, quote_asset: str, settle_asset: str) -> ContractForm:
    if settle_asset == quote_asset:
        return ContractForm.LINEAR
    if settle_asset == base_asset:
        return ContractForm.INVERSE
    raise ValueError("settlement asset must equal quoteAsset or baseAsset")


def _binance_time_ms(value: Any, field_name: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer millisecond timestamp")
    try:
        return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=value)
    except (OverflowError, ValueError) as error:
        raise ValueError(f"{field_name} is outside the supported datetime range") from error


__all__ = (
    "BINANCE_EXCHANGE_INFO_SOURCE_REFERENCE",
    "BINANCE_MARKET_PARSER_VERSION",
    "BinanceExchangeInfoParser",
    "BinanceMarketParserError",
    "parse_exchange_info",
)
