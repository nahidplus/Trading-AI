"""Canonical trading-unit and notional-normalization primitives.

This is intentionally a small financial-semantics layer, not a general units
framework. Values are Decimal-backed and conversions only occur when their
asset, price, instrument, and contract metadata are explicit.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Mapping

from backend.domain.instrument import (
    InstrumentIdentity,
    MarketType,
    normalize_asset_code,
)


UNIT_CONTRACT_SCHEMA_VERSION = "1.0"


class UnitKind(str, Enum):
    """Stable unit meanings for canonical trading values."""

    BASE_ASSET_QUANTITY = "base_asset_quantity"
    QUOTE_NOTIONAL = "quote_notional"
    CONTRACTS = "contracts"
    PRICE = "price"
    RATIO = "ratio"
    PERCENTAGE = "percentage"
    RATE = "rate"
    DIMENSIONLESS = "dimensionless"


_UNIT_FIELDS = frozenset(
    {
        "kind",
        "base_asset",
        "quote_asset",
        "instrument",
        "rate_period_seconds",
        "schema_version",
    }
)
_QUANTITY_FIELDS = frozenset({"value", "unit", "schema_version"})
_CONTRACT_SPECIFICATION_FIELDS = frozenset(
    {"instrument", "value_per_contract", "schema_version"}
)
_SCALAR_UNIT_KINDS = frozenset(
    {
        UnitKind.RATIO,
        UnitKind.PERCENTAGE,
        UnitKind.DIMENSIONLESS,
    }
)


@dataclass(frozen=True, slots=True)
class CanonicalUnit:
    """One explicit unit meaning, including required asset or instrument context."""

    kind: UnitKind
    base_asset: str | None = None
    quote_asset: str | None = None
    instrument: InstrumentIdentity | None = None
    rate_period_seconds: int | None = None
    schema_version: str = UNIT_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.kind, UnitKind):
            raise TypeError("kind must be a UnitKind")
        if self.schema_version != UNIT_CONTRACT_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{UNIT_CONTRACT_SCHEMA_VERSION!r} for CanonicalUnit"
            )

        base_asset = (
            normalize_asset_code(self.base_asset, "base_asset")
            if self.base_asset is not None
            else None
        )
        quote_asset = (
            normalize_asset_code(self.quote_asset, "quote_asset")
            if self.quote_asset is not None
            else None
        )
        object.__setattr__(self, "base_asset", base_asset)
        object.__setattr__(self, "quote_asset", quote_asset)

        if self.instrument is not None and not isinstance(
            self.instrument,
            InstrumentIdentity,
        ):
            raise TypeError("instrument must be null or an InstrumentIdentity")
        if self.rate_period_seconds is not None and (
            isinstance(self.rate_period_seconds, bool)
            or not isinstance(self.rate_period_seconds, int)
            or self.rate_period_seconds <= 0
        ):
            raise ValueError("rate_period_seconds must be null or a positive integer")

        self._validate_semantics()

    @classmethod
    def base_quantity(cls, base_asset: str) -> CanonicalUnit:
        return cls(UnitKind.BASE_ASSET_QUANTITY, base_asset=base_asset)

    @classmethod
    def quote_notional(cls, quote_asset: str) -> CanonicalUnit:
        return cls(UnitKind.QUOTE_NOTIONAL, quote_asset=quote_asset)

    @classmethod
    def contracts(cls, instrument: InstrumentIdentity) -> CanonicalUnit:
        return cls(UnitKind.CONTRACTS, instrument=instrument)

    @classmethod
    def price(cls, base_asset: str, quote_asset: str) -> CanonicalUnit:
        return cls(
            UnitKind.PRICE,
            base_asset=base_asset,
            quote_asset=quote_asset,
        )

    @classmethod
    def rate(cls, period_seconds: int) -> CanonicalUnit:
        return cls(UnitKind.RATE, rate_period_seconds=period_seconds)

    @classmethod
    def ratio(cls) -> CanonicalUnit:
        return cls(UnitKind.RATIO)

    @classmethod
    def percentage(cls) -> CanonicalUnit:
        return cls(UnitKind.PERCENTAGE)

    @classmethod
    def dimensionless(cls) -> CanonicalUnit:
        return cls(UnitKind.DIMENSIONLESS)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "base_asset": self.base_asset,
            "quote_asset": self.quote_asset,
            "instrument": (
                self.instrument.to_dict() if self.instrument is not None else None
            ),
            "rate_period_seconds": self.rate_period_seconds,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CanonicalUnit:
        _validate_mapping_fields(payload, _UNIT_FIELDS, "unit")
        try:
            kind = UnitKind(payload["kind"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid unit kind") from error

        instrument_payload = payload["instrument"]
        instrument = (
            None
            if instrument_payload is None
            else InstrumentIdentity.from_dict(instrument_payload)
        )
        return cls(
            kind=kind,
            base_asset=payload["base_asset"],
            quote_asset=payload["quote_asset"],
            instrument=instrument,
            rate_period_seconds=payload["rate_period_seconds"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CanonicalUnit:
        return cls.from_dict(_decode_json_object(payload, "unit"))

    def _validate_semantics(self) -> None:
        has_base = self.base_asset is not None
        has_quote = self.quote_asset is not None
        has_instrument = self.instrument is not None
        has_period = self.rate_period_seconds is not None

        if self.kind is UnitKind.BASE_ASSET_QUANTITY:
            valid = has_base and not has_quote and not has_instrument and not has_period
        elif self.kind is UnitKind.QUOTE_NOTIONAL:
            valid = has_quote and not has_base and not has_instrument and not has_period
        elif self.kind is UnitKind.PRICE:
            valid = has_base and has_quote and not has_instrument and not has_period
            if valid and self.base_asset == self.quote_asset:
                raise ValueError("price base_asset and quote_asset must be different")
        elif self.kind is UnitKind.CONTRACTS:
            valid = has_instrument and not has_base and not has_quote and not has_period
        elif self.kind is UnitKind.RATE:
            valid = has_period and not has_base and not has_quote and not has_instrument
        elif self.kind in _SCALAR_UNIT_KINDS:
            valid = (
                not has_base
                and not has_quote
                and not has_instrument
                and not has_period
            )
        else:  # pragma: no cover - exhaustive guard for future enum changes
            valid = False

        if not valid:
            raise ValueError(f"metadata is invalid or incomplete for {self.kind.value}")


@dataclass(frozen=True, slots=True)
class CanonicalQuantity:
    """A finite Decimal value paired with one unambiguous canonical unit."""

    value: Decimal | int | str
    unit: CanonicalUnit
    schema_version: str = UNIT_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.unit, CanonicalUnit):
            raise TypeError("unit must be a CanonicalUnit")
        if self.schema_version != UNIT_CONTRACT_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{UNIT_CONTRACT_SCHEMA_VERSION!r} for CanonicalQuantity"
            )
        object.__setattr__(self, "value", _canonical_decimal(self.value))

    def to_dict(self) -> dict[str, Any]:
        return {
            "value": _serialize_decimal(self.value),
            "unit": self.unit.to_dict(),
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CanonicalQuantity:
        _validate_mapping_fields(payload, _QUANTITY_FIELDS, "quantity")
        if not isinstance(payload["value"], str):
            raise TypeError("serialized quantity value must be a decimal string")
        return cls(
            value=payload["value"],
            unit=CanonicalUnit.from_dict(payload["unit"]),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CanonicalQuantity:
        return cls.from_dict(_decode_json_object(payload, "quantity"))


@dataclass(frozen=True, slots=True)
class ContractSpecification:
    """Explicit adapter-supplied value represented by one venue contract."""

    instrument: InstrumentIdentity
    value_per_contract: CanonicalQuantity
    schema_version: str = UNIT_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        if self.instrument.market_type is MarketType.SPOT:
            raise ValueError("a spot instrument cannot have a contract specification")
        if not isinstance(self.value_per_contract, CanonicalQuantity):
            raise TypeError("value_per_contract must be a CanonicalQuantity")
        if self.schema_version != UNIT_CONTRACT_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{UNIT_CONTRACT_SCHEMA_VERSION!r} for ContractSpecification"
            )
        if self.value_per_contract.value <= 0:
            raise ValueError("value_per_contract must be positive")

        unit = self.value_per_contract.unit
        valid_base_value = (
            unit.kind is UnitKind.BASE_ASSET_QUANTITY
            and unit.base_asset == self.instrument.base_asset
        )
        valid_quote_value = (
            unit.kind is UnitKind.QUOTE_NOTIONAL
            and unit.quote_asset == self.instrument.quote_asset
        )
        if not (valid_base_value or valid_quote_value):
            raise ValueError(
                "value_per_contract must be denominated in the instrument base "
                "asset or quote notional"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument": self.instrument.to_dict(),
            "value_per_contract": self.value_per_contract.to_dict(),
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> ContractSpecification:
        _validate_mapping_fields(
            payload,
            _CONTRACT_SPECIFICATION_FIELDS,
            "contract specification",
        )
        return cls(
            instrument=InstrumentIdentity.from_dict(payload["instrument"]),
            value_per_contract=CanonicalQuantity.from_dict(
                payload["value_per_contract"]
            ),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> ContractSpecification:
        return cls.from_dict(_decode_json_object(payload, "contract specification"))


def base_quantity_to_quote_notional(
    base_quantity: CanonicalQuantity,
    price: CanonicalQuantity,
) -> CanonicalQuantity:
    """Convert base quantity × positive quote/base price to quote notional."""

    _require_quantity(base_quantity, "base_quantity")
    _require_quantity(price, "price")
    if base_quantity.unit.kind is not UnitKind.BASE_ASSET_QUANTITY:
        raise ValueError("base_quantity must use a base_asset_quantity unit")
    if price.unit.kind is not UnitKind.PRICE:
        raise ValueError("price must use a price unit")
    if base_quantity.unit.base_asset != price.unit.base_asset:
        raise ValueError("base quantity and price base assets must match")
    if price.value <= 0:
        raise ValueError("price must be positive")

    return CanonicalQuantity(
        value=base_quantity.value * price.value,
        unit=CanonicalUnit.quote_notional(price.unit.quote_asset),
    )


def contracts_to_quote_notional(
    contracts: CanonicalQuantity,
    contract_specification: ContractSpecification | None,
    *,
    price: CanonicalQuantity | None = None,
) -> CanonicalQuantity:
    """Convert contracts using an explicit per-contract base or quote value."""

    _require_quantity(contracts, "contracts")
    if contracts.unit.kind is not UnitKind.CONTRACTS:
        raise ValueError("contracts must use a contracts unit")
    if contract_specification is None:
        raise ValueError("contract_specification is required")
    if not isinstance(contract_specification, ContractSpecification):
        raise TypeError("contract_specification must be a ContractSpecification")
    if contracts.unit.instrument != contract_specification.instrument:
        raise ValueError("contract quantity and specification instruments must match")

    per_contract = contract_specification.value_per_contract
    converted_value = contracts.value * per_contract.value
    if per_contract.unit.kind is UnitKind.QUOTE_NOTIONAL:
        if price is not None:
            raise ValueError("price must not be supplied for quote-valued contracts")
        return CanonicalQuantity(
            converted_value,
            CanonicalUnit.quote_notional(
                contract_specification.instrument.quote_asset
            ),
        )

    if price is None:
        raise ValueError("price is required for base-valued contracts")
    base_quantity = CanonicalQuantity(
        converted_value,
        CanonicalUnit.base_quantity(contract_specification.instrument.base_asset),
    )
    quote_notional = base_quantity_to_quote_notional(base_quantity, price)
    if quote_notional.unit.quote_asset != contract_specification.instrument.quote_asset:
        raise ValueError("price quote asset must match the contract instrument")
    return quote_notional


def to_quote_notional(
    quantity: CanonicalQuantity,
    *,
    price: CanonicalQuantity | None = None,
    contract_specification: ContractSpecification | None = None,
) -> CanonicalQuantity:
    """Normalize only explicitly supported quantities to quote notional."""

    _require_quantity(quantity, "quantity")
    if quantity.unit.kind is UnitKind.QUOTE_NOTIONAL:
        if price is not None or contract_specification is not None:
            raise ValueError(
                "already-normalized quote notional accepts no conversion metadata"
            )
        return quantity
    if quantity.unit.kind is UnitKind.BASE_ASSET_QUANTITY:
        if price is None:
            raise ValueError("price is required for base quantity conversion")
        if contract_specification is not None:
            raise ValueError("contract specification is invalid for base quantity")
        return base_quantity_to_quote_notional(quantity, price)
    if quantity.unit.kind is UnitKind.CONTRACTS:
        return contracts_to_quote_notional(
            quantity,
            contract_specification,
            price=price,
        )
    raise ValueError(f"cannot convert {quantity.unit.kind.value} to quote notional")


def _canonical_decimal(value: Any) -> Decimal:
    if isinstance(value, bool):
        raise TypeError("quantity value must not be boolean")
    if isinstance(value, float):
        raise TypeError(
            "float values are not accepted; use Decimal, int, or a decimal string"
        )
    if isinstance(value, Decimal):
        decimal_value = value
    elif isinstance(value, int):
        decimal_value = Decimal(value)
    elif isinstance(value, str):
        if not value.strip():
            raise ValueError("quantity value must be a non-empty decimal string")
        try:
            decimal_value = Decimal(value.strip())
        except InvalidOperation as error:
            raise ValueError("quantity value must be a valid decimal") from error
    else:
        raise TypeError("quantity value must be Decimal, int, or a decimal string")

    if not decimal_value.is_finite():
        raise ValueError("quantity value must be finite")
    return decimal_value


def _serialize_decimal(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in {"-0", ""} else text


def _require_quantity(value: Any, field_name: str) -> None:
    if not isinstance(value, CanonicalQuantity):
        raise TypeError(f"{field_name} must be a CanonicalQuantity")


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _decode_json_object(payload: str, label: str) -> dict[str, Any]:
    if not isinstance(payload, str):
        raise TypeError("payload must be a JSON string")
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise ValueError(f"{label} JSON must contain an object")
    return decoded


def _validate_mapping_fields(
    payload: Mapping[str, Any],
    expected_fields: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    payload_fields = set(payload)
    missing_fields = expected_fields - payload_fields
    unknown_fields = payload_fields - expected_fields
    if missing_fields:
        raise ValueError(
            f"{label} payload is missing fields: "
            + ", ".join(sorted(missing_fields))
        )
    if unknown_fields:
        raise ValueError(
            f"{label} payload has unknown fields: "
            + ", ".join(sorted(str(field) for field in unknown_fields))
        )
