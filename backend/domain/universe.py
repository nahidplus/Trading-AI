"""Step-1A canonical universe contracts and pure selection skeleton.

This module is intentionally venue-neutral and side-effect free.  It defines
metadata, logical-market identity, typed turnover evidence, operation profiles,
selection policy, and deterministic selection.  It does not import adapters,
scanners, storage, caches, network clients, or logging infrastructure.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Sequence

from backend.domain.capability import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CapabilityRecord,
    CapabilityRegistry,
    SupportState,
)
from backend.domain.evidence import EvidenceStatus
from backend.domain.instrument import InstrumentIdentity, MarketType, normalize_asset_code
from backend.domain.lineage import LineageRecord, LineageReference, RecordKind, TransformationProvenance
from backend.domain.temporal import canonical_utc, parse_timestamp, serialize_timestamp
from backend.domain.units import CanonicalQuantity, CanonicalUnit, ContractSpecification, UnitKind
from backend.domain.coverage import SourceHealthState


UNIVERSE_CONTRACT_SCHEMA_VERSION = "1.0"
UNIVERSE_SELECTION_ENGINE_VERSION = "1.0"


class UnknownValue(str, Enum):
    """Explicit wire value for a fact that is not known or not declared."""

    UNKNOWN = "unknown"


class MarketLifecycleStatus(str, Enum):
    PRELISTING = "prelisting"
    ACTIVE = "active"
    HALTED = "halted"
    EXPIRED = "expired"
    DELISTED = "delisted"
    UNKNOWN = "unknown"


class ContractForm(str, Enum):
    SPOT = "spot"
    LINEAR = "linear"
    INVERSE = "inverse"
    OPTION = "option"
    UNKNOWN = "unknown"


class ContractEligibilityClass(str, Enum):
    SPOT = "spot"
    LINEAR_PERPETUAL = "linear_perpetual"
    LINEAR_FUTURE = "linear_future"
    INVERSE_PERPETUAL = "inverse_perpetual"
    INVERSE_FUTURE = "inverse_future"
    OPTION = "option"
    UNKNOWN = "unknown"


class NativeTurnoverSemantic(str, Enum):
    QUOTE_NOTIONAL = "quote_notional"
    BASE_QUANTITY = "base_quantity"
    CONTRACTS = "contracts"
    UNKNOWN = "unknown"


class TurnoverNormalizationMethod(str, Enum):
    NATIVE_QUOTE_NOTIONAL = "native_quote_notional"
    BASE_QUANTITY_TIMES_PRICE = "base_quantity_times_price"
    CONTRACTS_TIMES_SPECIFICATION_AND_PRICE = (
        "contracts_times_specification_and_price"
    )
    CONTRACTS_TIMES_QUOTE_SPECIFICATION = "contracts_times_quote_specification"
    UNKNOWN = "unknown"


class WindowKind(str, Enum):
    ROLLING = "rolling"
    INTERVAL = "interval"
    UNKNOWN = "unknown"


class RequestCostClass(str, Enum):
    FREE = "free"
    WEIGHTED = "weighted"
    PAID = "paid"
    UNKNOWN = "unknown"


class RateLimitScope(str, Enum):
    OPERATION = "operation"
    VENUE = "venue"
    ACCOUNT = "account"
    IP = "ip"
    UNKNOWN = "unknown"


class RetryAfterBehavior(str, Enum):
    IGNORE = "ignore"
    HONOR = "honor"
    HONOR_WITH_CAP = "honor_with_cap"


class HardIneligibilityRule(str, Enum):
    INACTIVE = "inactive"
    NOT_PERPETUAL = "not_perpetual"
    NON_LINEAR = "non_linear"
    WRONG_QUOTE_ASSET = "wrong_quote_asset"
    WRONG_SETTLE_ASSET = "wrong_settle_asset"
    UNKNOWN_METADATA = "unknown_metadata"
    UNKNOWN_CONTRACT_CLASS = "unknown_contract_class"
    UNSUPPORTED_TURNOVER = "unsupported_turnover"
    UNHEALTHY_SOURCE = "unhealthy_source"
    STALE_TURNOVER = "stale_turnover"
    INSUFFICIENT_COVERAGE = "insufficient_coverage"


class SelectionMembershipState(str, Enum):
    ACTIVE = "active"
    BUFFER = "buffer"
    INELIGIBLE = "ineligible"
    OUTSIDE_CAPACITY = "outside_capacity"


class SelectionReason(str, Enum):
    SELECTED_ACTIVE = "selected_active"
    SELECTED_BUFFER = "selected_buffer"
    INACTIVE_MARKET = "inactive_market"
    NOT_PERPETUAL = "not_perpetual"
    NON_LINEAR_MARKET = "non_linear_market"
    WRONG_QUOTE_ASSET = "wrong_quote_asset"
    WRONG_SETTLE_ASSET = "wrong_settle_asset"
    UNKNOWN_METADATA = "unknown_metadata"
    UNKNOWN_CONTRACT_CLASS = "unknown_contract_class"
    MISSING_METADATA = "missing_metadata"
    UNSUPPORTED_SOURCE = "unsupported_source"
    UNKNOWN_CAPABILITY = "unknown_capability"
    UNHEALTHY_SOURCE = "unhealthy_source"
    STALE_TURNOVER = "stale_turnover"
    AMBIGUOUS_TURNOVER_SEMANTICS = "ambiguous_turnover_semantics"
    INCOMPATIBLE_WINDOW = "incompatible_window"
    MISSING_HEALTH = "missing_health"
    INSUFFICIENT_COVERAGE = "insufficient_coverage"
    NO_VALID_TURNOVER = "no_valid_turnover"
    MISSING_LINEAGE = "missing_lineage"
    INVALID_NORMALIZATION_EVIDENCE = "invalid_normalization_evidence"
    FUTURE_EVIDENCE = "future_evidence"
    ENTRY_DWELL_PENDING = "entry_dwell_pending"
    EXIT_DWELL_PENDING = "exit_dwell_pending"
    RECOVERY_DWELL_HOLD = "recovery_dwell_hold"
    CAPACITY_LIMIT = "capacity_limit"
    DETERMINISTIC_TIE_BREAK = "deterministic_tie_break"


class DuplicateTurnoverObservationError(ValueError):
    """Raised when one source contributes duplicate turnover evidence."""


# ----- Small wire/validation helpers -------------------------------------------------


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _decode_object(payload: str, label: str) -> dict[str, Any]:
    if not isinstance(payload, str):
        raise TypeError("payload must be a JSON string")
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise ValueError(f"{label} JSON must contain an object")
    return decoded


def _validate_fields(
    payload: Mapping[str, Any],
    expected: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    fields = set(payload)
    missing = expected - fields
    unknown = fields - expected
    if missing:
        raise ValueError(f"{label} payload is missing fields: " + ", ".join(sorted(missing)))
    if unknown:
        raise ValueError(
            f"{label} payload has unknown fields: "
            + ", ".join(sorted(str(item) for item in unknown))
        )


def _required_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field_name} must be non-empty")
    return normalized


def _machine_id(value: Any, field_name: str) -> str:
    normalized = _required_text(value, field_name).casefold()
    allowed = frozenset("abcdefghijklmnopqrstuvwxyz0123456789._:/-")
    if normalized[0] not in allowed or any(char not in allowed for char in normalized):
        raise ValueError(f"{field_name} contains invalid identifier characters")
    return normalized


def _schema(value: Any, label: str) -> None:
    if value != UNIVERSE_CONTRACT_SCHEMA_VERSION:
        raise ValueError(
            f"schema_version must be {UNIVERSE_CONTRACT_SCHEMA_VERSION!r} for {label}"
        )


def _decimal(value: Any, field_name: str) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{field_name} must be a Decimal; floats are not accepted")
    if not value.is_finite():
        raise ValueError(f"{field_name} must be finite")
    return value


def _decimal_or_unknown(value: Any, field_name: str) -> Decimal | UnknownValue:
    if value is None:
        return UnknownValue.UNKNOWN
    if isinstance(value, UnknownValue):
        return value
    return _decimal(value, field_name)


def _decimal_wire(value: Decimal | UnknownValue) -> str:
    if value is UnknownValue.UNKNOWN:
        return UnknownValue.UNKNOWN.value
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in {"", "-0"} else text


def _parse_decimal_wire(value: Any, field_name: str) -> Decimal | UnknownValue:
    if value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    if not isinstance(value, str):
        raise TypeError(f"serialized {field_name} must be a decimal string or unknown")
    try:
        result = Decimal(value)
    except Exception as error:
        raise ValueError(f"serialized {field_name} must be a decimal string") from error
    return _decimal(result, field_name)


def _unknown_text(value: Any, field_name: str) -> str | UnknownValue:
    if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    return _required_text(value, field_name)


def _unknown_asset(value: Any, field_name: str) -> str | UnknownValue:
    if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    return normalize_asset_code(value, field_name)


def _unknown_bool(value: Any, field_name: str) -> bool | UnknownValue:
    if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    if not isinstance(value, bool):
        raise TypeError(f"{field_name} must be boolean or unknown")
    return value


def _unknown_datetime(value: Any, field_name: str) -> datetime | UnknownValue:
    if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    timestamp = canonical_utc(value, field_name)
    if timestamp is None:
        return UnknownValue.UNKNOWN
    return timestamp


def _timestamp(value: Any, field_name: str) -> datetime:
    timestamp = canonical_utc(value, field_name)
    if timestamp is None:
        raise ValueError(f"{field_name} is required")
    return timestamp


def _unknown_reference(value: Any, field_name: str) -> LineageReference | str | UnknownValue:
    if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
        return UnknownValue.UNKNOWN
    if isinstance(value, (LineageReference, str)):
        return value if isinstance(value, LineageReference) else _required_text(value, field_name)
    if isinstance(value, Mapping):
        return LineageReference.from_dict(value)
    raise TypeError(f"{field_name} must be a lineage reference, text, or unknown")


def _reference_to_dict(value: LineageReference | str | UnknownValue) -> Any:
    if value is UnknownValue.UNKNOWN:
        return UnknownValue.UNKNOWN.value
    return value.to_dict() if isinstance(value, LineageReference) else value


def _reference_from_dict(value: Any, field_name: str) -> LineageReference | str | UnknownValue:
    return _unknown_reference(value, field_name)


def _enum(value: Any, enum_type: type[Enum], field_name: str) -> Enum:
    if isinstance(value, enum_type):
        return value
    try:
        return enum_type(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field_name} contains an invalid enum value") from error


def _duration_wire(value: timedelta) -> int:
    if not isinstance(value, timedelta) or value < timedelta(0):
        raise ValueError("dwell values must be non-negative timedeltas")
    if value.microseconds or value.days < 0:
        raise ValueError("dwell values must use whole seconds")
    return value.days * 86_400 + value.seconds


def _duration_from_wire(value: Any, field_name: str) -> timedelta:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer number of seconds")
    return timedelta(seconds=value)


# ----- Canonical market metadata -----------------------------------------------------


@dataclass(frozen=True, slots=True)
class ListingExpiryInfo:
    listing_time: datetime | UnknownValue
    expiry_time: datetime | UnknownValue
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "ListingExpiryInfo")
        object.__setattr__(self, "listing_time", _unknown_datetime(self.listing_time, "listing_time"))
        object.__setattr__(self, "expiry_time", _unknown_datetime(self.expiry_time, "expiry_time"))
        if (
            self.listing_time is not UnknownValue.UNKNOWN
            and self.expiry_time is not UnknownValue.UNKNOWN
            and self.expiry_time < self.listing_time
        ):
            raise ValueError("expiry_time cannot precede listing_time")

    def to_dict(self) -> dict[str, Any]:
        return {
            "listing_time": (
                self.listing_time.value
                if self.listing_time is UnknownValue.UNKNOWN
                else serialize_timestamp(self.listing_time, "listing_time")
            ),
            "expiry_time": (
                self.expiry_time.value
                if self.expiry_time is UnknownValue.UNKNOWN
                else serialize_timestamp(self.expiry_time, "expiry_time")
            ),
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> ListingExpiryInfo:
        _validate_fields(payload, frozenset({"listing_time", "expiry_time", "schema_version"}), "listing/expiry")
        return cls(
            listing_time=(
                UnknownValue.UNKNOWN
                if payload["listing_time"] == UnknownValue.UNKNOWN.value
                else parse_timestamp(payload["listing_time"], "listing_time")
            ),
            expiry_time=(
                UnknownValue.UNKNOWN
                if payload["expiry_time"] == UnknownValue.UNKNOWN.value
                else parse_timestamp(payload["expiry_time"], "expiry_time")
            ),
            schema_version=payload["schema_version"],
        )


@dataclass(frozen=True, slots=True)
class LogicalMarketKey:
    """Venue-independent aggregation key; it never contains a venue symbol."""

    base_asset: str
    quote_asset: str
    market_type: MarketType
    settle_asset: str | UnknownValue
    contract_eligibility_class: ContractEligibilityClass
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "LogicalMarketKey")
        object.__setattr__(self, "base_asset", normalize_asset_code(self.base_asset, "base_asset"))
        object.__setattr__(self, "quote_asset", normalize_asset_code(self.quote_asset, "quote_asset"))
        if not isinstance(self.market_type, MarketType):
            raise TypeError("market_type must be a MarketType")
        object.__setattr__(self, "settle_asset", _unknown_asset(self.settle_asset, "settle_asset"))
        object.__setattr__(
            self,
            "contract_eligibility_class",
            _enum(self.contract_eligibility_class, ContractEligibilityClass, "contract_eligibility_class"),
        )
        if self.base_asset == self.quote_asset:
            raise ValueError("base_asset and quote_asset must differ")

    @property
    def canonical_id(self) -> str:
        settle = self.settle_asset.value if self.settle_asset is UnknownValue.UNKNOWN else self.settle_asset
        return ":".join(
            (
                "logical-market",
                self.schema_version,
                self.base_asset,
                self.quote_asset,
                self.market_type.value,
                str(settle),
                self.contract_eligibility_class.value,
            )
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_asset": self.base_asset,
            "quote_asset": self.quote_asset,
            "market_type": self.market_type.value,
            "settle_asset": self.settle_asset.value if self.settle_asset is UnknownValue.UNKNOWN else self.settle_asset,
            "contract_eligibility_class": self.contract_eligibility_class.value,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> LogicalMarketKey:
        _validate_fields(
            payload,
            frozenset({"base_asset", "quote_asset", "market_type", "settle_asset", "contract_eligibility_class", "schema_version"}),
            "logical market key",
        )
        return cls(
            base_asset=payload["base_asset"],
            quote_asset=payload["quote_asset"],
            market_type=_enum(payload["market_type"], MarketType, "market_type"),
            settle_asset=payload["settle_asset"],
            contract_eligibility_class=payload["contract_eligibility_class"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> LogicalMarketKey:
        return cls.from_dict(_decode_object(payload, "logical market key"))


@dataclass(frozen=True, slots=True)
class CanonicalMarketMetadata:
    instrument: InstrumentIdentity
    venue_market_id: str
    settle_asset: str | UnknownValue
    lifecycle_status: MarketLifecycleStatus
    contract_form: ContractForm
    perpetual: bool | UnknownValue
    listing_expiry: ListingExpiryInfo
    contract_specification_reference: LineageReference | str | UnknownValue
    source_metadata_reference: LineageReference | str | UnknownValue
    event_time: datetime
    available_at: datetime
    received_at: datetime
    raw_lineage_reference: LineageReference | str | UnknownValue
    parser_version: str
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "CanonicalMarketMetadata")
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        object.__setattr__(self, "venue_market_id", _required_text(self.venue_market_id, "venue_market_id"))
        object.__setattr__(self, "settle_asset", _unknown_asset(self.settle_asset, "settle_asset"))
        object.__setattr__(self, "lifecycle_status", _enum(self.lifecycle_status, MarketLifecycleStatus, "lifecycle_status"))
        object.__setattr__(self, "contract_form", _enum(self.contract_form, ContractForm, "contract_form"))
        object.__setattr__(self, "perpetual", _unknown_bool(self.perpetual, "perpetual"))
        if not isinstance(self.listing_expiry, ListingExpiryInfo):
            raise TypeError("listing_expiry must be a ListingExpiryInfo")
        object.__setattr__(self, "contract_specification_reference", _unknown_reference(self.contract_specification_reference, "contract_specification_reference"))
        object.__setattr__(self, "source_metadata_reference", _unknown_reference(self.source_metadata_reference, "source_metadata_reference"))
        object.__setattr__(self, "raw_lineage_reference", _unknown_reference(self.raw_lineage_reference, "raw_lineage_reference"))
        object.__setattr__(self, "event_time", _timestamp(self.event_time, "event_time"))
        object.__setattr__(self, "available_at", _timestamp(self.available_at, "available_at"))
        object.__setattr__(self, "received_at", _timestamp(self.received_at, "received_at"))
        object.__setattr__(self, "parser_version", _machine_id(self.parser_version, "parser_version"))

    @property
    def contract_eligibility_class(self) -> ContractEligibilityClass:
        if self.contract_form is ContractForm.LINEAR:
            if self.perpetual is True:
                return ContractEligibilityClass.LINEAR_PERPETUAL
            if self.perpetual is False:
                return ContractEligibilityClass.LINEAR_FUTURE
        elif self.contract_form is ContractForm.INVERSE:
            if self.perpetual is True:
                return ContractEligibilityClass.INVERSE_PERPETUAL
            if self.perpetual is False:
                return ContractEligibilityClass.INVERSE_FUTURE
        elif self.contract_form is ContractForm.SPOT:
            return ContractEligibilityClass.SPOT
        elif self.contract_form is ContractForm.OPTION:
            return ContractEligibilityClass.OPTION
        return ContractEligibilityClass.UNKNOWN

    @property
    def logical_market_key(self) -> LogicalMarketKey:
        return LogicalMarketKey(
            base_asset=self.instrument.base_asset,
            quote_asset=self.instrument.quote_asset,
            market_type=self.instrument.market_type,
            settle_asset=self.settle_asset,
            contract_eligibility_class=self.contract_eligibility_class,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument": self.instrument.to_dict(),
            "venue_market_id": self.venue_market_id,
            "settle_asset": self.settle_asset.value if self.settle_asset is UnknownValue.UNKNOWN else self.settle_asset,
            "lifecycle_status": self.lifecycle_status.value,
            "contract_form": self.contract_form.value,
            "perpetual": self.perpetual.value if self.perpetual is UnknownValue.UNKNOWN else self.perpetual,
            "listing_expiry": self.listing_expiry.to_dict(),
            "contract_specification_reference": _reference_to_dict(self.contract_specification_reference),
            "source_metadata_reference": _reference_to_dict(self.source_metadata_reference),
            "event_time": serialize_timestamp(self.event_time, "event_time"),
            "available_at": serialize_timestamp(self.available_at, "available_at"),
            "received_at": serialize_timestamp(self.received_at, "received_at"),
            "raw_lineage_reference": _reference_to_dict(self.raw_lineage_reference),
            "parser_version": self.parser_version,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CanonicalMarketMetadata:
        _validate_fields(
            payload,
            frozenset({
                "instrument", "venue_market_id", "settle_asset", "lifecycle_status", "contract_form", "perpetual", "listing_expiry", "contract_specification_reference", "source_metadata_reference", "event_time", "available_at", "received_at", "raw_lineage_reference", "parser_version", "schema_version",
            }),
            "market metadata",
        )
        return cls(
            instrument=InstrumentIdentity.from_dict(payload["instrument"]),
            venue_market_id=payload["venue_market_id"],
            settle_asset=payload["settle_asset"],
            lifecycle_status=payload["lifecycle_status"],
            contract_form=payload["contract_form"],
            perpetual=payload["perpetual"],
            listing_expiry=ListingExpiryInfo.from_dict(payload["listing_expiry"]),
            contract_specification_reference=_reference_from_dict(payload["contract_specification_reference"], "contract_specification_reference"),
            source_metadata_reference=_reference_from_dict(payload["source_metadata_reference"], "source_metadata_reference"),
            event_time=parse_timestamp(payload["event_time"], "event_time"),
            available_at=parse_timestamp(payload["available_at"], "available_at"),
            received_at=parse_timestamp(payload["received_at"], "received_at"),
            raw_lineage_reference=_reference_from_dict(payload["raw_lineage_reference"], "raw_lineage_reference"),
            parser_version=payload["parser_version"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CanonicalMarketMetadata:
        return cls.from_dict(_decode_object(payload, "market metadata"))


# ----- Typed turnover observations ---------------------------------------------------


@dataclass(frozen=True, slots=True)
class TurnoverWindow:
    kind: WindowKind
    label: str
    duration_seconds: int | UnknownValue
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "TurnoverWindow")
        object.__setattr__(self, "kind", _enum(self.kind, WindowKind, "window kind"))
        object.__setattr__(self, "label", _machine_id(self.label, "window label"))
        duration = self.duration_seconds
        if duration is None or duration is UnknownValue.UNKNOWN or duration == UnknownValue.UNKNOWN.value:
            duration = UnknownValue.UNKNOWN
        elif isinstance(duration, bool) or not isinstance(duration, int) or duration <= 0:
            raise ValueError("duration_seconds must be a positive integer or unknown")
        object.__setattr__(self, "duration_seconds", duration)
        if self.kind is WindowKind.UNKNOWN and self.label != UnknownValue.UNKNOWN.value:
            raise ValueError("unknown window kind must use an unknown label")

    @property
    def canonical_id(self) -> str:
        duration = self.duration_seconds.value if self.duration_seconds is UnknownValue.UNKNOWN else str(self.duration_seconds)
        return f"{self.kind.value}:{self.label}:{duration}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "label": self.label,
            "duration_seconds": self.duration_seconds.value if self.duration_seconds is UnknownValue.UNKNOWN else self.duration_seconds,
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> TurnoverWindow:
        _validate_fields(payload, frozenset({"kind", "label", "duration_seconds", "schema_version"}), "turnover window")
        return cls(payload["kind"], payload["label"], payload["duration_seconds"], payload["schema_version"])


APPROVED_TURNOVER_WINDOW = TurnoverWindow(
    WindowKind.ROLLING,
    "rolling-24h",
    86_400,
)

# Decimal reconciliation accepts only representation-scale variance. The
# larger of this absolute floor and relative fraction is used, so materially
# different normalized values can never enter canonical aggregation.
TURNOVER_RECONCILIATION_ABSOLUTE_TOLERANCE = Decimal("1E-12")
TURNOVER_RECONCILIATION_RELATIVE_TOLERANCE = Decimal("1E-12")


@dataclass(frozen=True, slots=True)
class TurnoverObservation:
    instrument: InstrumentIdentity
    logical_market_key: LogicalMarketKey
    source_reference: str
    native_value: Decimal
    native_semantic_type: NativeTurnoverSemantic
    native_unit: CanonicalUnit | UnknownValue
    normalized_quote_notional: Decimal | UnknownValue
    normalization_method: TurnoverNormalizationMethod
    price_reference: CanonicalQuantity | UnknownValue
    contract_metadata_reference: LineageReference | str | UnknownValue
    window_semantics: TurnoverWindow
    event_time: datetime
    available_at: datetime
    received_at: datetime
    quality_status: EvidenceStatus
    raw_lineage_reference: LineageReference | str | UnknownValue
    normalized_lineage_reference: LineageReference | str | UnknownValue
    parser_version: str
    normalization_version: str
    normalized_quote_asset: str | UnknownValue = UnknownValue.UNKNOWN
    price_event_time: datetime | UnknownValue = UnknownValue.UNKNOWN
    price_evidence_reference: LineageReference | str | UnknownValue = UnknownValue.UNKNOWN
    contract_specification: ContractSpecification | UnknownValue = UnknownValue.UNKNOWN
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "TurnoverObservation")
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        if not isinstance(self.logical_market_key, LogicalMarketKey):
            raise TypeError("logical_market_key must be a LogicalMarketKey")
        if self.instrument.market_type is not self.logical_market_key.market_type:
            raise ValueError("instrument and logical market key market types must match")
        if self.instrument.base_asset != self.logical_market_key.base_asset:
            raise ValueError("instrument and logical market key base assets must match")
        if self.instrument.quote_asset != self.logical_market_key.quote_asset:
            raise ValueError("instrument and logical market key quote assets must match")
        object.__setattr__(self, "source_reference", _machine_id(self.source_reference, "source_reference"))
        source_venue = self.source_reference.split(":", 1)[0]
        if source_venue != self.instrument.venue:
            raise ValueError("source reference venue must match instrument venue")
        object.__setattr__(self, "native_value", _decimal(self.native_value, "native_value"))
        object.__setattr__(self, "native_semantic_type", _enum(self.native_semantic_type, NativeTurnoverSemantic, "native_semantic_type"))
        native_unit = self.native_unit
        if native_unit is None or native_unit is UnknownValue.UNKNOWN or native_unit == UnknownValue.UNKNOWN.value:
            native_unit = UnknownValue.UNKNOWN
        elif not isinstance(native_unit, CanonicalUnit):
            raise TypeError("native_unit must be a CanonicalUnit or unknown")
        object.__setattr__(self, "native_unit", native_unit)
        object.__setattr__(self, "normalized_quote_notional", _decimal_or_unknown(self.normalized_quote_notional, "normalized_quote_notional"))
        object.__setattr__(self, "normalization_method", _enum(self.normalization_method, TurnoverNormalizationMethod, "normalization_method"))
        price = self.price_reference
        if price is None or price is UnknownValue.UNKNOWN or price == UnknownValue.UNKNOWN.value:
            price = UnknownValue.UNKNOWN
        elif not isinstance(price, CanonicalQuantity):
            raise TypeError("price_reference must be a CanonicalQuantity or unknown")
        object.__setattr__(self, "price_reference", price)
        contract_metadata = self.contract_metadata_reference
        if isinstance(contract_metadata, ContractSpecification):
            object.__setattr__(self, "contract_specification", contract_metadata)
            contract_metadata = UnknownValue.UNKNOWN
        else:
            contract_metadata = _unknown_reference(contract_metadata, "contract_metadata_reference")
        object.__setattr__(self, "contract_metadata_reference", contract_metadata)
        specification = self.contract_specification
        if specification is None or specification is UnknownValue.UNKNOWN or specification == UnknownValue.UNKNOWN.value:
            specification = UnknownValue.UNKNOWN
        elif not isinstance(specification, ContractSpecification):
            raise TypeError("contract_specification must be a ContractSpecification or unknown")
        elif specification.instrument != self.instrument:
            raise ValueError("contract_specification instrument must match observation instrument")
        object.__setattr__(self, "contract_specification", specification)
        if not isinstance(self.window_semantics, TurnoverWindow):
            raise TypeError("window_semantics must be a TurnoverWindow")
        object.__setattr__(self, "event_time", _timestamp(self.event_time, "event_time"))
        object.__setattr__(self, "available_at", _timestamp(self.available_at, "available_at"))
        object.__setattr__(self, "received_at", _timestamp(self.received_at, "received_at"))
        object.__setattr__(self, "price_event_time", _unknown_datetime(self.price_event_time, "price_event_time"))
        object.__setattr__(self, "price_evidence_reference", _unknown_reference(self.price_evidence_reference, "price_evidence_reference"))
        if not isinstance(self.quality_status, EvidenceStatus):
            raise TypeError("quality_status must be an EvidenceStatus")
        if not self.event_time <= self.available_at <= self.received_at and self.quality_status is not EvidenceStatus.QUARANTINED:
            raise ValueError("timestamps must satisfy event_time <= available_at <= received_at unless evidence is quarantined")
        if self.native_value < Decimal("0"):
            raise ValueError("native_value must be non-negative")
        if self.normalized_quote_notional is not UnknownValue.UNKNOWN and self.normalized_quote_notional < Decimal("0"):
            raise ValueError("normalized_quote_notional must be non-negative")
        object.__setattr__(self, "raw_lineage_reference", _unknown_reference(self.raw_lineage_reference, "raw_lineage_reference"))
        object.__setattr__(self, "normalized_lineage_reference", _unknown_reference(self.normalized_lineage_reference, "normalized_lineage_reference"))
        object.__setattr__(self, "parser_version", _machine_id(self.parser_version, "parser_version"))
        object.__setattr__(self, "normalization_version", _machine_id(self.normalization_version, "normalization_version"))
        object.__setattr__(self, "normalized_quote_asset", _unknown_asset(self.normalized_quote_asset, "normalized_quote_asset"))

    @property
    def canonical_id(self) -> str:
        return ":".join(("turnover", self.logical_market_key.canonical_id, self.source_reference))

    @property
    def has_temporal_integrity(self) -> bool:
        return self.event_time <= self.available_at <= self.received_at

    @property
    def has_complete_lineage(self) -> bool:
        """Whether raw and normalized evidence were explicitly supplied."""

        return (
            self.raw_lineage_reference is not UnknownValue.UNKNOWN
            and self.normalized_lineage_reference is not UnknownValue.UNKNOWN
        )

    def is_usable_for_selection(self) -> bool:
        """Conservative production-quality gate used by canonical selection."""

        return (
            self.quality_status in {EvidenceStatus.FRESH, EvidenceStatus.LATE}
            and self.has_temporal_integrity
            and self.has_complete_lineage
            and _observation_semantics_are_supported(self)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument": self.instrument.to_dict(),
            "logical_market_key": self.logical_market_key.to_dict(),
            "source_reference": self.source_reference,
            "native_value": _decimal_wire(self.native_value),
            "native_semantic_type": self.native_semantic_type.value,
            "native_unit": self.native_unit.value if self.native_unit is UnknownValue.UNKNOWN else self.native_unit.to_dict(),
            "normalized_quote_notional": _decimal_wire(self.normalized_quote_notional),
            "normalization_method": self.normalization_method.value,
            "price_reference": self.price_reference.value if self.price_reference is UnknownValue.UNKNOWN else self.price_reference.to_dict(),
            "contract_metadata_reference": _reference_to_dict(self.contract_metadata_reference),
            "contract_specification": (self.contract_specification.value if self.contract_specification is UnknownValue.UNKNOWN else self.contract_specification.to_dict()),
            "window_semantics": self.window_semantics.to_dict(),
            "event_time": serialize_timestamp(self.event_time, "event_time"),
            "available_at": serialize_timestamp(self.available_at, "available_at"),
            "received_at": serialize_timestamp(self.received_at, "received_at"),
            "price_event_time": self.price_event_time.value if self.price_event_time is UnknownValue.UNKNOWN else serialize_timestamp(self.price_event_time, "price_event_time"),
            "price_evidence_reference": _reference_to_dict(self.price_evidence_reference),
            "quality_status": self.quality_status.value,
            "raw_lineage_reference": _reference_to_dict(self.raw_lineage_reference),
            "normalized_lineage_reference": _reference_to_dict(self.normalized_lineage_reference),
            "parser_version": self.parser_version,
            "normalization_version": self.normalization_version,
            "normalized_quote_asset": self.normalized_quote_asset.value if self.normalized_quote_asset is UnknownValue.UNKNOWN else self.normalized_quote_asset,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> TurnoverObservation:
        required_fields = frozenset({
            "instrument", "logical_market_key", "source_reference", "native_value", "native_semantic_type", "native_unit", "normalized_quote_notional", "normalization_method", "price_reference", "contract_metadata_reference", "window_semantics", "event_time", "available_at", "received_at", "quality_status", "raw_lineage_reference", "normalized_lineage_reference", "parser_version", "normalization_version", "normalized_quote_asset", "schema_version",
        })
        optional_fields = frozenset({"contract_specification", "price_event_time", "price_evidence_reference"})
        _validate_fields(payload, required_fields | (set(payload) & optional_fields), "turnover observation")
        native_unit = payload["native_unit"]
        if native_unit != UnknownValue.UNKNOWN.value:
            native_unit = CanonicalUnit.from_dict(native_unit)
        price_reference = payload["price_reference"]
        if price_reference != UnknownValue.UNKNOWN.value:
            price_reference = CanonicalQuantity.from_dict(price_reference)
        return cls(
            instrument=InstrumentIdentity.from_dict(payload["instrument"]),
            logical_market_key=LogicalMarketKey.from_dict(payload["logical_market_key"]),
            source_reference=payload["source_reference"],
            native_value=Decimal(payload["native_value"]),
            native_semantic_type=payload["native_semantic_type"],
            native_unit=native_unit,
            normalized_quote_notional=_parse_decimal_wire(payload["normalized_quote_notional"], "normalized_quote_notional"),
            normalization_method=payload["normalization_method"],
            price_reference=price_reference,
            contract_metadata_reference=_reference_from_dict(payload["contract_metadata_reference"], "contract_metadata_reference"),
            contract_specification=(UnknownValue.UNKNOWN if payload.get("contract_specification", UnknownValue.UNKNOWN.value) == UnknownValue.UNKNOWN.value else ContractSpecification.from_dict(payload["contract_specification"])),
            window_semantics=TurnoverWindow.from_dict(payload["window_semantics"]),
            event_time=parse_timestamp(payload["event_time"], "event_time"),
            available_at=parse_timestamp(payload["available_at"], "available_at"),
            received_at=parse_timestamp(payload["received_at"], "received_at"),
            price_event_time=(UnknownValue.UNKNOWN if payload.get("price_event_time", UnknownValue.UNKNOWN.value) == UnknownValue.UNKNOWN.value else parse_timestamp(payload["price_event_time"], "price_event_time")),
            price_evidence_reference=_reference_from_dict(payload.get("price_evidence_reference", UnknownValue.UNKNOWN.value), "price_evidence_reference"),
            quality_status=_enum(payload["quality_status"], EvidenceStatus, "quality_status"),
            raw_lineage_reference=_reference_from_dict(payload["raw_lineage_reference"], "raw_lineage_reference"),
            normalized_lineage_reference=_reference_from_dict(payload["normalized_lineage_reference"], "normalized_lineage_reference"),
            parser_version=payload["parser_version"],
            normalization_version=payload["normalization_version"],
            normalized_quote_asset=payload["normalized_quote_asset"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> TurnoverObservation:
        return cls.from_dict(_decode_object(payload, "turnover observation"))


# ----- Additive operation-profile and capability snapshot contracts ------------------


@dataclass(frozen=True, slots=True)
class RateLimitConstraint:
    """One authoritative rate-limit bucket charged by one physical attempt."""

    constraint_id: str
    request_cost: Decimal
    bucket_id: str
    capacity: Decimal
    window_seconds: int
    scope: RateLimitScope
    operation_identity: str
    venue_identity: str
    maximum_concurrency: int | UnknownValue = UnknownValue.UNKNOWN
    retry_after_behavior: RetryAfterBehavior | UnknownValue = UnknownValue.UNKNOWN
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "RateLimitConstraint")
        object.__setattr__(self, "constraint_id", _machine_id(self.constraint_id, "constraint_id"))
        object.__setattr__(self, "bucket_id", _machine_id(self.bucket_id, "bucket_id"))
        object.__setattr__(self, "operation_identity", _machine_id(self.operation_identity, "operation_identity"))
        object.__setattr__(self, "venue_identity", _machine_id(self.venue_identity, "venue_identity"))
        request_cost = _decimal(self.request_cost, "request_cost")
        if request_cost < Decimal("0"):
            raise ValueError("request_cost must be non-negative")
        object.__setattr__(self, "request_cost", request_cost)
        capacity = _decimal(self.capacity, "capacity")
        if capacity <= Decimal("0"):
            raise ValueError("capacity must be positive")
        object.__setattr__(self, "capacity", capacity)
        if isinstance(self.window_seconds, bool) or not isinstance(self.window_seconds, int) or self.window_seconds <= 0:
            raise ValueError("window_seconds must be a positive integer")
        if not isinstance(self.scope, RateLimitScope) or self.scope is RateLimitScope.UNKNOWN:
            raise TypeError("scope must be a concrete RateLimitScope")
        concurrency = self.maximum_concurrency
        if concurrency is None or concurrency is UnknownValue.UNKNOWN or concurrency == UnknownValue.UNKNOWN.value:
            concurrency = UnknownValue.UNKNOWN
        elif isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency <= 0:
            raise ValueError("maximum_concurrency must be positive or unknown")
        object.__setattr__(self, "maximum_concurrency", concurrency)
        if not isinstance(self.retry_after_behavior, (RetryAfterBehavior, UnknownValue)):
            raise TypeError("retry_after_behavior must be RetryAfterBehavior or unknown")

    @property
    def identity(self) -> str:
        return self.constraint_id

    @property
    def request_weight(self) -> Decimal:
        return self.request_cost

    @property
    def window_identity(self) -> str:
        return self.bucket_id

    def to_dict(self) -> dict[str, Any]:
        return {
            "constraint_id": self.constraint_id,
            "request_cost": _decimal_wire(self.request_cost),
            "bucket_id": self.bucket_id,
            "capacity": _decimal_wire(self.capacity),
            "window_seconds": self.window_seconds,
            "scope": self.scope.value,
            "operation_identity": self.operation_identity,
            "venue_identity": self.venue_identity,
            "maximum_concurrency": self.maximum_concurrency.value if self.maximum_concurrency is UnknownValue.UNKNOWN else self.maximum_concurrency,
            "retry_after_behavior": self.retry_after_behavior.value if isinstance(self.retry_after_behavior, (RetryAfterBehavior, UnknownValue)) else self.retry_after_behavior,
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> RateLimitConstraint:
        _validate_fields(
            payload,
            frozenset({
                "constraint_id", "request_cost", "bucket_id", "capacity",
                "window_seconds", "scope", "operation_identity",
                "venue_identity", "maximum_concurrency",
                "retry_after_behavior", "schema_version",
            }),
            "rate limit constraint",
        )
        return cls(
            constraint_id=payload["constraint_id"],
            request_cost=_parse_decimal_wire(payload["request_cost"], "request_cost"),
            bucket_id=payload["bucket_id"],
            capacity=_parse_decimal_wire(payload["capacity"], "capacity"),
            window_seconds=payload["window_seconds"],
            scope=RateLimitScope(payload["scope"]),
            operation_identity=payload["operation_identity"],
            venue_identity=payload["venue_identity"],
            maximum_concurrency=payload["maximum_concurrency"],
            retry_after_behavior=(
                UnknownValue.UNKNOWN
                if payload["retry_after_behavior"] == UnknownValue.UNKNOWN.value
                else RetryAfterBehavior(payload["retry_after_behavior"])
            ),
            schema_version=payload["schema_version"],
        )

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_json(cls, payload: str) -> RateLimitConstraint:
        return cls.from_dict(_decode_object(payload, "rate limit constraint"))


# Compatibility import name only; there is one concrete constraint model.
RateLimitMetadata = RateLimitConstraint


@dataclass(frozen=True, slots=True)
class OperationIdentity:
    """Static identity of one venue operation, independent of live health."""

    venue: str | UnknownValue
    market_type: MarketType | UnknownValue
    logical_operation: str
    acquisition_method: AcquisitionMethod | UnknownValue
    operation_version: str
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "OperationIdentity")
        object.__setattr__(self, "venue", _unknown_text(self.venue, "venue"))
        if self.market_type is None or self.market_type is UnknownValue.UNKNOWN or self.market_type == UnknownValue.UNKNOWN.value:
            market_type: MarketType | UnknownValue = UnknownValue.UNKNOWN
        else:
            market_type = _enum(self.market_type, MarketType, "market_type")
        object.__setattr__(self, "market_type", market_type)
        object.__setattr__(self, "logical_operation", _machine_id(self.logical_operation, "logical_operation"))
        if self.acquisition_method is None or self.acquisition_method is UnknownValue.UNKNOWN or self.acquisition_method == UnknownValue.UNKNOWN.value:
            method: AcquisitionMethod | UnknownValue = UnknownValue.UNKNOWN
        else:
            method = _enum(self.acquisition_method, AcquisitionMethod, "acquisition_method")
        object.__setattr__(self, "acquisition_method", method)
        object.__setattr__(self, "operation_version", _machine_id(self.operation_version, "operation_version"))

    @property
    def canonical_id(self) -> str:
        market = self.market_type.value if isinstance(self.market_type, MarketType) else self.market_type.value
        method = self.acquisition_method.value if isinstance(self.acquisition_method, AcquisitionMethod) else self.acquisition_method.value
        return ":".join(("operation", self.schema_version, str(self.venue), market, self.logical_operation, method, self.operation_version))

    def to_dict(self) -> dict[str, Any]:
        return {
            "venue": self.venue.value if self.venue is UnknownValue.UNKNOWN else self.venue,
            "market_type": self.market_type.value if isinstance(self.market_type, (MarketType, UnknownValue)) else self.market_type,
            "logical_operation": self.logical_operation,
            "acquisition_method": self.acquisition_method.value if isinstance(self.acquisition_method, (AcquisitionMethod, UnknownValue)) else self.acquisition_method,
            "operation_version": self.operation_version,
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OperationIdentity:
        _validate_fields(payload, frozenset({"venue", "market_type", "logical_operation", "acquisition_method", "operation_version", "schema_version"}), "operation identity")
        return cls(payload["venue"], payload["market_type"], payload["logical_operation"], payload["acquisition_method"], payload["operation_version"], payload["schema_version"])

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_json(cls, payload: str) -> OperationIdentity:
        return cls.from_dict(_decode_object(payload, "operation identity"))


@dataclass(frozen=True, slots=True)
class OperationProfile:
    operation_identity: OperationIdentity | str
    support_state: SupportState
    rate_limit_constraints: tuple[RateLimitConstraint, ...]
    timeout_policy_reference: str | UnknownValue
    retry_policy_reference: str | UnknownValue
    authentication_requirement: AuthenticationRequirement
    parser_version: str
    schema_version: str
    limitations: tuple[str, ...] = ()
    profile_schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION
    capability_identity: CapabilityIdentity | UnknownValue = UnknownValue.UNKNOWN
    capability_reference: CapabilityIdentity | UnknownValue = UnknownValue.UNKNOWN
    access_cost: AccessCostClass = AccessCostClass.UNKNOWN

    def __post_init__(self) -> None:
        _schema(self.profile_schema_version, "OperationProfile")
        identity = self.operation_identity
        if isinstance(identity, str):
            identity = OperationIdentity(UnknownValue.UNKNOWN, UnknownValue.UNKNOWN, identity, UnknownValue.UNKNOWN, "legacy")
        if not isinstance(identity, OperationIdentity):
            raise TypeError("operation_identity must be an OperationIdentity")
        object.__setattr__(self, "operation_identity", identity)
        if not isinstance(self.support_state, SupportState):
            raise TypeError("support_state must be a SupportState")
        constraints = self.rate_limit_constraints
        if not isinstance(constraints, tuple):
            raise TypeError("rate_limit_constraints must be a tuple")
        if not all(isinstance(item, RateLimitConstraint) for item in constraints):
            raise TypeError("rate_limit_constraints must contain RateLimitConstraint values")
        if self.support_state is SupportState.SUPPORTED and not constraints:
            raise ValueError("supported operation profiles require rate_limit_constraints")
        identities = tuple(item.identity for item in constraints)
        if len(identities) != len(set(identities)):
            raise ValueError("rate_limit_constraints must have unique constraint identities")
        governance_keys = tuple(
            (item.venue_identity, item.scope.value, item.bucket_id)
            for item in constraints
        )
        if len(governance_keys) != len(set(governance_keys)):
            raise ValueError("rate_limit_constraints contain incompatible duplicate bucket authorities")
        for constraint in constraints:
            if identity.venue is not UnknownValue.UNKNOWN and constraint.venue_identity != str(identity.venue).casefold():
                raise ValueError("rate-limit venue identity conflicts with operation identity")
            if constraint.operation_identity != identity.logical_operation:
                raise ValueError("rate-limit operation identity conflicts with operation profile")
        costs = {constraint.request_cost for constraint in constraints}
        if len(costs) > 1:
            raise ValueError("rate-limit constraints must use one request cost per attempt")
        object.__setattr__(self, "rate_limit_constraints", tuple(sorted(constraints, key=lambda item: item.identity)))
        object.__setattr__(self, "timeout_policy_reference", _unknown_text(self.timeout_policy_reference, "timeout_policy_reference"))
        object.__setattr__(self, "retry_policy_reference", _unknown_text(self.retry_policy_reference, "retry_policy_reference"))
        if not isinstance(self.authentication_requirement, AuthenticationRequirement):
            raise TypeError("authentication_requirement must be an AuthenticationRequirement")
        object.__setattr__(self, "parser_version", _machine_id(self.parser_version, "parser_version"))
        object.__setattr__(self, "schema_version", _machine_id(self.schema_version, "schema_version"))
        if not isinstance(self.capability_identity, (CapabilityIdentity, UnknownValue)):
            raise TypeError("capability_identity must be a CapabilityIdentity or unknown")
        if not isinstance(self.capability_reference, (CapabilityIdentity, UnknownValue)):
            raise TypeError("capability_reference must be a CapabilityIdentity or unknown")
        capability = self.capability_identity if self.capability_identity is not UnknownValue.UNKNOWN else self.capability_reference
        if capability is not UnknownValue.UNKNOWN:
            if identity.venue is not UnknownValue.UNKNOWN and capability.venue != identity.venue:
                raise ValueError("capability venue conflicts with operation identity")
            if identity.market_type is not UnknownValue.UNKNOWN and capability.market_type is not identity.market_type:
                raise ValueError("capability market type conflicts with operation identity")
            if capability.metric != identity.logical_operation:
                raise ValueError("capability metric conflicts with operation identity")
        if self.capability_identity is UnknownValue.UNKNOWN and self.capability_reference is not UnknownValue.UNKNOWN:
            object.__setattr__(self, "capability_identity", self.capability_reference)
        elif self.capability_reference is UnknownValue.UNKNOWN and self.capability_identity is not UnknownValue.UNKNOWN:
            object.__setattr__(self, "capability_reference", self.capability_identity)
        elif self.capability_identity != self.capability_reference:
            raise ValueError("capability_identity and capability_reference must match")
        if not isinstance(self.access_cost, AccessCostClass):
            raise TypeError("access_cost must be an AccessCostClass")
        if not isinstance(self.limitations, tuple) or any(not isinstance(item, str) or not item.strip() for item in self.limitations):
            raise TypeError("limitations must be a tuple of non-empty strings")
        object.__setattr__(self, "limitations", tuple(sorted(set(item.strip() for item in self.limitations))))

    @property
    def request_weight(self) -> Decimal | UnknownValue:
        return self.request_cost

    @property
    def request_cost(self) -> Decimal | UnknownValue:
        return self.rate_limit_constraints[0].request_cost if self.rate_limit_constraints else UnknownValue.UNKNOWN

    @property
    def maximum_concurrency(self) -> int | UnknownValue:
        values = tuple(
            constraint.maximum_concurrency
            for constraint in self.rate_limit_constraints
            if constraint.maximum_concurrency is not UnknownValue.UNKNOWN
        )
        return min(values) if values else UnknownValue.UNKNOWN

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation_identity": self.operation_identity.to_dict(),
            "capability_identity": self.capability_identity.value if self.capability_identity is UnknownValue.UNKNOWN else self.capability_identity.to_dict(),
            "capability_reference": self.capability_reference.value if self.capability_reference is UnknownValue.UNKNOWN else self.capability_reference.to_dict(),
            "support_state": self.support_state.value,
            "rate_limit_constraints": [item.to_dict() for item in self.rate_limit_constraints],
            "timeout_policy_reference": self.timeout_policy_reference.value if self.timeout_policy_reference is UnknownValue.UNKNOWN else self.timeout_policy_reference,
            "retry_policy_reference": self.retry_policy_reference.value if self.retry_policy_reference is UnknownValue.UNKNOWN else self.retry_policy_reference,
            "authentication_requirement": self.authentication_requirement.value,
            "access_cost": self.access_cost.value,
            "parser_version": self.parser_version,
            "schema_version": self.schema_version,
            "limitations": list(self.limitations),
            "profile_schema_version": self.profile_schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OperationProfile:
        required = frozenset({"operation_identity", "support_state", "rate_limit_constraints", "timeout_policy_reference", "retry_policy_reference", "authentication_requirement", "parser_version", "schema_version", "limitations", "profile_schema_version"})
        fields = set(payload)
        missing = required - fields
        unknown = fields - required - {"capability_identity", "capability_reference", "access_cost"}
        if missing:
            raise ValueError("operation profile payload is missing fields: " + ", ".join(sorted(missing)))
        if unknown:
            raise ValueError("operation profile payload has unknown fields: " + ", ".join(sorted(unknown)))
        if not isinstance(payload["limitations"], list):
            raise TypeError("serialized limitations must be a list")
        if not isinstance(payload["rate_limit_constraints"], list):
            raise TypeError("serialized rate_limit_constraints must be a list")
        capability = payload.get("capability_identity", payload.get("capability_reference", UnknownValue.UNKNOWN.value))
        capability_reference = payload.get("capability_reference", capability)
        operation_payload = payload["operation_identity"]
        operation_identity = (
            OperationIdentity.from_dict(operation_payload)
            if isinstance(operation_payload, Mapping)
            else operation_payload
        )
        return cls(
            operation_identity=operation_identity,
            capability_identity=UnknownValue.UNKNOWN if capability == UnknownValue.UNKNOWN.value else CapabilityIdentity.from_dict(capability),
            capability_reference=UnknownValue.UNKNOWN if capability_reference == UnknownValue.UNKNOWN.value else CapabilityIdentity.from_dict(capability_reference),
            support_state=_enum(payload["support_state"], SupportState, "support_state"),
            rate_limit_constraints=tuple(RateLimitConstraint.from_dict(item) for item in payload["rate_limit_constraints"]),
            timeout_policy_reference=payload["timeout_policy_reference"],
            retry_policy_reference=payload["retry_policy_reference"],
            authentication_requirement=_enum(payload["authentication_requirement"], AuthenticationRequirement, "authentication_requirement"),
            access_cost=_enum(payload.get("access_cost", AccessCostClass.UNKNOWN), AccessCostClass, "access_cost"),
            parser_version=payload["parser_version"],
            schema_version=payload["schema_version"],
            limitations=tuple(payload["limitations"]),
            profile_schema_version=payload["profile_schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> OperationProfile:
        return cls.from_dict(_decode_object(payload, "operation profile"))


@dataclass(frozen=True, slots=True)
class CapabilitySourceState:
    source_reference: str
    operation_identity: str
    support_state: SupportState
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "CapabilitySourceState")
        object.__setattr__(self, "source_reference", _machine_id(self.source_reference, "source_reference"))
        object.__setattr__(self, "operation_identity", _machine_id(self.operation_identity, "operation_identity"))
        if not isinstance(self.support_state, SupportState):
            raise TypeError("support_state must be a SupportState")

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_reference": self.source_reference,
            "operation_identity": self.operation_identity,
            "support_state": self.support_state.value,
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CapabilitySourceState:
        _validate_fields(payload, frozenset({"source_reference", "operation_identity", "support_state", "schema_version"}), "capability source state")
        return cls(
            source_reference=payload["source_reference"],
            operation_identity=payload["operation_identity"],
            support_state=_enum(payload["support_state"], SupportState, "support_state"),
            schema_version=payload["schema_version"],
        )


@dataclass(frozen=True, slots=True)
class CapabilitySnapshot:
    states: tuple[CapabilitySourceState, ...]
    snapshot_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.snapshot_version, "CapabilitySnapshot")
        if not isinstance(self.states, tuple) or any(not isinstance(item, CapabilitySourceState) for item in self.states):
            raise TypeError("states must be a tuple of CapabilitySourceState")
        ordered = tuple(sorted(self.states, key=lambda item: (item.source_reference, item.operation_identity)))
        keys = [(item.source_reference, item.operation_identity) for item in ordered]
        if len(keys) != len(set(keys)):
            raise ValueError("capability snapshot states must be unique")
        object.__setattr__(self, "states", ordered)

    def state_for(self, source_reference: str, operation_identity: str = "turnover") -> SupportState:
        source = _machine_id(source_reference, "source_reference")
        operation = _machine_id(operation_identity, "operation_identity")
        for item in self.states:
            if item.source_reference == source and item.operation_identity == operation:
                return item.support_state
        return SupportState.UNKNOWN

    def to_dict(self) -> dict[str, Any]:
        return {
            "states": [item.to_dict() for item in self.states],
            "snapshot_version": self.snapshot_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CapabilitySnapshot:
        _validate_fields(payload, frozenset({"states", "snapshot_version"}), "capability snapshot")
        if not isinstance(payload["states"], list):
            raise TypeError("serialized capability states must be a list")
        return cls(
            states=tuple(CapabilitySourceState.from_dict(item) for item in payload["states"]),
            snapshot_version=payload["snapshot_version"],
        )


@dataclass(frozen=True, slots=True)
class UniverseSourceHealth:
    source_reference: str
    health: SourceHealthState
    coverage: Decimal
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "UniverseSourceHealth")
        object.__setattr__(self, "source_reference", _machine_id(self.source_reference, "source_reference"))
        if not isinstance(self.health, SourceHealthState):
            raise TypeError("health must be a SourceHealthState")
        coverage = _decimal(self.coverage, "coverage")
        if coverage < Decimal("0") or coverage > Decimal("1"):
            raise ValueError("coverage must be between 0 and 1")
        object.__setattr__(self, "coverage", coverage)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_reference": self.source_reference,
            "health": self.health.value,
            "coverage": _decimal_wire(self.coverage),
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseSourceHealth:
        _validate_fields(payload, frozenset({"source_reference", "health", "coverage", "schema_version"}), "universe source health")
        return cls(
            source_reference=payload["source_reference"],
            health=_enum(payload["health"], SourceHealthState, "source health"),
            coverage=_parse_decimal_wire(payload["coverage"], "coverage"),
            schema_version=payload["schema_version"],
        )


@dataclass(frozen=True, slots=True)
class UniverseContributionEvidence:
    """Typed, replayable contribution from one venue/source to a snapshot."""

    source_reference: str
    included: bool
    normalized_turnover: Decimal | UnknownValue
    observation_reference: LineageReference | str | UnknownValue
    turnover_window: TurnoverWindow
    normalization_method: TurnoverNormalizationMethod
    coverage_contribution: Decimal | UnknownValue
    quality_status: EvidenceStatus | UnknownValue
    source_health: SourceHealthState | UnknownValue
    exclusion_reasons: tuple[SelectionReason, ...] = ()
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "UniverseContributionEvidence")
        object.__setattr__(self, "source_reference", _machine_id(self.source_reference, "source_reference"))
        if not isinstance(self.included, bool):
            raise TypeError("included must be boolean")
        object.__setattr__(self, "normalized_turnover", _decimal_or_unknown(self.normalized_turnover, "normalized_turnover"))
        object.__setattr__(self, "observation_reference", _unknown_reference(self.observation_reference, "observation_reference"))
        if not isinstance(self.turnover_window, TurnoverWindow):
            raise TypeError("turnover_window must be a TurnoverWindow")
        object.__setattr__(self, "normalization_method", _enum(self.normalization_method, TurnoverNormalizationMethod, "normalization_method"))
        object.__setattr__(self, "coverage_contribution", _decimal_or_unknown(self.coverage_contribution, "coverage_contribution"))
        for field_name, enum_type in (("quality_status", EvidenceStatus), ("source_health", SourceHealthState)):
            value = getattr(self, field_name)
            if value is None or value is UnknownValue.UNKNOWN or value == UnknownValue.UNKNOWN.value:
                value = UnknownValue.UNKNOWN
            else:
                value = _enum(value, enum_type, field_name)
            object.__setattr__(self, field_name, value)
        if not isinstance(self.exclusion_reasons, tuple) or any(not isinstance(item, SelectionReason) for item in self.exclusion_reasons):
            raise TypeError("exclusion_reasons must be a tuple of SelectionReason")
        object.__setattr__(self, "exclusion_reasons", tuple(sorted(set(self.exclusion_reasons), key=lambda item: item.value)))
        if self.included and self.exclusion_reasons:
            raise ValueError("included contribution cannot have exclusion reasons")
        if not self.included and not self.exclusion_reasons:
            raise ValueError("excluded contribution requires an exclusion reason")

    @property
    def exclusion_reason(self) -> SelectionReason | UnknownValue:
        return self.exclusion_reasons[0] if self.exclusion_reasons else UnknownValue.UNKNOWN

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_reference": self.source_reference,
            "included": self.included,
            "normalized_turnover": _decimal_wire(self.normalized_turnover),
            "observation_reference": _reference_to_dict(self.observation_reference),
            "turnover_window": self.turnover_window.to_dict(),
            "normalization_method": self.normalization_method.value,
            "coverage_contribution": _decimal_wire(self.coverage_contribution),
            "quality_status": self.quality_status.value if isinstance(self.quality_status, (EvidenceStatus, UnknownValue)) else self.quality_status,
            "source_health": self.source_health.value if isinstance(self.source_health, (SourceHealthState, UnknownValue)) else self.source_health,
            "exclusion_reasons": [item.value for item in self.exclusion_reasons],
            "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseContributionEvidence:
        _validate_fields(payload, frozenset({"source_reference", "included", "normalized_turnover", "observation_reference", "turnover_window", "normalization_method", "coverage_contribution", "quality_status", "source_health", "exclusion_reasons", "schema_version"}), "universe contribution evidence")
        return cls(
            source_reference=payload["source_reference"],
            included=payload["included"],
            normalized_turnover=_parse_decimal_wire(payload["normalized_turnover"], "normalized_turnover"),
            observation_reference=_reference_from_dict(payload["observation_reference"], "observation_reference"),
            turnover_window=TurnoverWindow.from_dict(payload["turnover_window"]),
            normalization_method=payload["normalization_method"],
            coverage_contribution=_parse_decimal_wire(payload["coverage_contribution"], "coverage_contribution"),
            quality_status=UnknownValue.UNKNOWN if payload["quality_status"] == UnknownValue.UNKNOWN.value else _enum(payload["quality_status"], EvidenceStatus, "quality_status"),
            source_health=UnknownValue.UNKNOWN if payload["source_health"] == UnknownValue.UNKNOWN.value else _enum(payload["source_health"], SourceHealthState, "source_health"),
            exclusion_reasons=tuple(_enum(item, SelectionReason, "exclusion_reason") for item in payload["exclusion_reasons"]),
            schema_version=payload["schema_version"],
        )


# ----- Selection policy and point-in-time canonical snapshot -------------------------


@dataclass(frozen=True, slots=True)
class UniverseSelectionConfig:
    active_size: int
    buffer_first_rank: int
    buffer_last_rank: int
    capacity: int
    entry_rank: int
    exit_rank: int
    entry_dwell: timedelta
    exit_dwell: timedelta
    minimum_coverage: Decimal
    recovery_dwell: timedelta
    hard_ineligibility_rules: tuple[HardIneligibilityRule, ...]
    required_turnover_window: TurnoverWindow = APPROVED_TURNOVER_WINDOW
    required_market_type: MarketType = MarketType.PERPETUAL
    required_contract_form: ContractForm = ContractForm.LINEAR
    version: str = "universe-policy-1"
    required_quote_asset: str | UnknownValue = "USDT"
    required_settle_asset: str | UnknownValue = "USDT"
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "UniverseSelectionConfig")
        for name in ("active_size", "buffer_first_rank", "buffer_last_rank", "capacity", "entry_rank", "exit_rank"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.buffer_first_rank != self.active_size + 1:
            raise ValueError("buffer_first_rank must equal active_size + 1")
        if self.buffer_last_rank < self.buffer_first_rank:
            raise ValueError("buffer_last_rank cannot precede buffer_first_rank")
        if self.capacity < self.buffer_last_rank:
            raise ValueError("capacity must include the configured buffer")
        if self.entry_rank > self.active_size:
            raise ValueError("entry_rank cannot exceed active_size")
        if self.exit_rank < self.active_size:
            raise ValueError("exit_rank cannot be below active_size")
        for name in ("entry_dwell", "exit_dwell", "recovery_dwell"):
            _duration_wire(getattr(self, name))
        coverage = _decimal(self.minimum_coverage, "minimum_coverage")
        if coverage < Decimal("0") or coverage > Decimal("1"):
            raise ValueError("minimum_coverage must be between 0 and 1")
        object.__setattr__(self, "minimum_coverage", coverage)
        if not isinstance(self.hard_ineligibility_rules, tuple) or any(not isinstance(item, HardIneligibilityRule) for item in self.hard_ineligibility_rules):
            raise TypeError("hard_ineligibility_rules must be a tuple of HardIneligibilityRule")
        object.__setattr__(self, "hard_ineligibility_rules", tuple(sorted(set(self.hard_ineligibility_rules), key=lambda item: item.value)))
        if not isinstance(self.required_turnover_window, TurnoverWindow):
            raise TypeError("required_turnover_window must be a TurnoverWindow")
        object.__setattr__(self, "required_market_type", _enum(self.required_market_type, MarketType, "required_market_type"))
        object.__setattr__(self, "required_contract_form", _enum(self.required_contract_form, ContractForm, "required_contract_form"))
        object.__setattr__(self, "version", _machine_id(self.version, "version"))
        object.__setattr__(self, "required_quote_asset", _unknown_asset(self.required_quote_asset, "required_quote_asset"))
        object.__setattr__(self, "required_settle_asset", _unknown_asset(self.required_settle_asset, "required_settle_asset"))

    @property
    def buffer_range(self) -> tuple[int, int]:
        return self.buffer_first_rank, self.buffer_last_rank

    @property
    def turnover_window(self) -> TurnoverWindow:
        """Compatibility name for the explicit required-window policy."""

        return self.required_turnover_window

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_size": self.active_size,
            "buffer_first_rank": self.buffer_first_rank,
            "buffer_last_rank": self.buffer_last_rank,
            "capacity": self.capacity,
            "entry_rank": self.entry_rank,
            "exit_rank": self.exit_rank,
            "entry_dwell": _duration_wire(self.entry_dwell),
            "exit_dwell": _duration_wire(self.exit_dwell),
            "minimum_coverage": _decimal_wire(self.minimum_coverage),
            "recovery_dwell": _duration_wire(self.recovery_dwell),
            "hard_ineligibility_rules": [item.value for item in self.hard_ineligibility_rules],
            "required_turnover_window": self.required_turnover_window.to_dict(),
            "required_market_type": self.required_market_type.value,
            "required_contract_form": self.required_contract_form.value,
            "version": self.version,
            "required_quote_asset": self.required_quote_asset.value if self.required_quote_asset is UnknownValue.UNKNOWN else self.required_quote_asset,
            "required_settle_asset": self.required_settle_asset.value if self.required_settle_asset is UnknownValue.UNKNOWN else self.required_settle_asset,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseSelectionConfig:
        expected = frozenset({"active_size", "buffer_first_rank", "buffer_last_rank", "capacity", "entry_rank", "exit_dwell", "entry_dwell", "minimum_coverage", "recovery_dwell", "hard_ineligibility_rules", "version", "required_quote_asset", "required_settle_asset", "schema_version"})
        fields = set(payload)
        missing = expected - fields
        unknown = fields - expected - {"required_turnover_window", "required_market_type", "required_contract_form"}
        if missing:
            raise ValueError("selection config payload is missing fields: " + ", ".join(sorted(missing)))
        if unknown:
            raise ValueError("selection config payload has unknown fields: " + ", ".join(sorted(unknown)))
        required_window = APPROVED_TURNOVER_WINDOW if "required_turnover_window" not in payload else TurnoverWindow.from_dict(payload["required_turnover_window"])
        required_market_type = payload.get("required_market_type", MarketType.PERPETUAL.value)
        required_contract_form = payload.get("required_contract_form", ContractForm.LINEAR.value)
        if not isinstance(payload["hard_ineligibility_rules"], list):
            raise TypeError("serialized hard_ineligibility_rules must be a list")
        return cls(
            active_size=payload["active_size"],
            buffer_first_rank=payload["buffer_first_rank"],
            buffer_last_rank=payload["buffer_last_rank"],
            capacity=payload["capacity"],
            entry_rank=payload["entry_rank"],
            exit_rank=payload["exit_rank"],
            entry_dwell=_duration_from_wire(payload["entry_dwell"], "entry_dwell"),
            exit_dwell=_duration_from_wire(payload["exit_dwell"], "exit_dwell"),
            minimum_coverage=_parse_decimal_wire(payload["minimum_coverage"], "minimum_coverage"),
            recovery_dwell=_duration_from_wire(payload["recovery_dwell"], "recovery_dwell"),
            hard_ineligibility_rules=tuple(_enum(item, HardIneligibilityRule, "hard_ineligibility_rule") for item in payload["hard_ineligibility_rules"]),
            required_turnover_window=required_window,
            required_market_type=required_market_type,
            required_contract_form=required_contract_form,
            version=payload["version"],
            required_quote_asset=payload["required_quote_asset"],
            required_settle_asset=payload["required_settle_asset"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> UniverseSelectionConfig:
        return cls.from_dict(_decode_object(payload, "selection config"))


def default_universe_selection_config() -> UniverseSelectionConfig:
    """Return the blueprint-shaped development policy, not production thresholds."""

    return UniverseSelectionConfig(
        active_size=50,
        buffer_first_rank=51,
        buffer_last_rank=75,
        capacity=100,
        entry_rank=45,
        exit_rank=60,
        entry_dwell=timedelta(0),
        exit_dwell=timedelta(0),
        minimum_coverage=Decimal("0"),
        recovery_dwell=timedelta(0),
        hard_ineligibility_rules=tuple(HardIneligibilityRule),
        required_quote_asset="USDT",
        required_settle_asset="USDT",
    )


@dataclass(frozen=True, slots=True)
class UniverseMember:
    logical_market_key: LogicalMarketKey
    instruments: tuple[InstrumentIdentity, ...]
    state: SelectionMembershipState
    rank: int
    aggregate_turnover: Decimal | UnknownValue
    coverage: Decimal
    reasons: tuple[SelectionReason, ...] = ()
    state_since: datetime | UnknownValue = UnknownValue.UNKNOWN
    qualification_since: datetime | UnknownValue = UnknownValue.UNKNOWN
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION
    exit_breach_since: datetime | UnknownValue = UnknownValue.UNKNOWN

    def __post_init__(self) -> None:
        _schema(self.schema_version, "UniverseMember")
        if not isinstance(self.logical_market_key, LogicalMarketKey):
            raise TypeError("logical_market_key must be a LogicalMarketKey")
        if not isinstance(self.instruments, tuple) or not self.instruments or any(not isinstance(item, InstrumentIdentity) for item in self.instruments):
            raise TypeError("instruments must be a non-empty InstrumentIdentity tuple")
        ordered = tuple(sorted(self.instruments, key=lambda item: item.canonical_id))
        if len(ordered) != len(set(ordered)):
            raise ValueError("instruments must not contain duplicates")
        object.__setattr__(self, "instruments", ordered)
        object.__setattr__(self, "state", _enum(self.state, SelectionMembershipState, "state"))
        if isinstance(self.rank, bool) or not isinstance(self.rank, int) or self.rank <= 0:
            raise ValueError("rank must be a positive integer")
        object.__setattr__(self, "aggregate_turnover", _decimal_or_unknown(self.aggregate_turnover, "aggregate_turnover"))
        coverage = _decimal(self.coverage, "coverage")
        if coverage < Decimal("0") or coverage > Decimal("1"):
            raise ValueError("coverage must be between 0 and 1")
        object.__setattr__(self, "coverage", coverage)
        if not isinstance(self.reasons, tuple) or any(not isinstance(item, SelectionReason) for item in self.reasons):
            raise TypeError("reasons must be a SelectionReason tuple")
        object.__setattr__(self, "reasons", tuple(sorted(set(self.reasons), key=lambda item: item.value)))
        object.__setattr__(self, "state_since", _unknown_datetime(self.state_since, "state_since"))
        object.__setattr__(self, "qualification_since", _unknown_datetime(self.qualification_since, "qualification_since"))
        object.__setattr__(self, "exit_breach_since", _unknown_datetime(self.exit_breach_since, "exit_breach_since"))

    @property
    def instrument(self) -> InstrumentIdentity:
        """Stable representative for compatibility with single-instrument callers."""

        return self.instruments[0]

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseMember:
        expected = frozenset({
            "logical_market_key", "instruments", "state", "rank",
            "aggregate_turnover", "coverage", "reasons", "state_since",
            "qualification_since", "schema_version",
        })
        fields = set(payload)
        missing = expected - fields
        unknown = fields - expected - {"exit_breach_since"}
        if missing:
            raise ValueError("universe member payload is missing fields: " + ", ".join(sorted(missing)))
        if unknown:
            raise ValueError("universe member payload has unknown fields: " + ", ".join(sorted(unknown)))
        if not isinstance(payload["instruments"], list) or not isinstance(payload["reasons"], list):
            raise TypeError("serialized instruments and reasons must be lists")
        return cls(
            logical_market_key=LogicalMarketKey.from_dict(payload["logical_market_key"]),
            instruments=tuple(InstrumentIdentity.from_dict(item) for item in payload["instruments"]),
            state=payload["state"],
            rank=payload["rank"],
            aggregate_turnover=_parse_decimal_wire(payload["aggregate_turnover"], "aggregate_turnover"),
            coverage=_parse_decimal_wire(payload["coverage"], "coverage"),
            reasons=tuple(_enum(item, SelectionReason, "selection reason") for item in payload["reasons"]),
            state_since=(
                UnknownValue.UNKNOWN
                if payload["state_since"] == UnknownValue.UNKNOWN.value
                else parse_timestamp(payload["state_since"], "state_since")
            ),
            qualification_since=(
                UnknownValue.UNKNOWN
                if payload["qualification_since"] == UnknownValue.UNKNOWN.value
                else parse_timestamp(payload["qualification_since"], "qualification_since")
            ),
            schema_version=payload["schema_version"],
            exit_breach_since=(
                UnknownValue.UNKNOWN
                if payload.get("exit_breach_since", UnknownValue.UNKNOWN.value) == UnknownValue.UNKNOWN.value
                else parse_timestamp(payload["exit_breach_since"], "exit_breach_since")
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "logical_market_key": self.logical_market_key.to_dict(),
            "instruments": [item.to_dict() for item in self.instruments],
            "state": self.state.value,
            "rank": self.rank,
            "aggregate_turnover": _decimal_wire(self.aggregate_turnover),
            "coverage": _decimal_wire(self.coverage),
            "reasons": [item.value for item in self.reasons],
            "state_since": self.state_since.value if self.state_since is UnknownValue.UNKNOWN else serialize_timestamp(self.state_since, "state_since"),
            "qualification_since": self.qualification_since.value if self.qualification_since is UnknownValue.UNKNOWN else serialize_timestamp(self.qualification_since, "qualification_since"),
            "schema_version": self.schema_version,
            "exit_breach_since": self.exit_breach_since.value if self.exit_breach_since is UnknownValue.UNKNOWN else serialize_timestamp(self.exit_breach_since, "exit_breach_since"),
        }


@dataclass(frozen=True, slots=True)
class CanonicalUniverseSnapshot:
    snapshot_id: str
    effective_at: datetime
    available_at: datetime
    members: tuple[UniverseMember, ...]
    created_at: datetime | None = None
    selection_timestamp_semantics: str = "explicit-as-of"
    lineage_reference: LineageReference | UnknownValue = UnknownValue.UNKNOWN
    universe_version: str = UNIVERSE_SELECTION_ENGINE_VERSION
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "CanonicalUniverseSnapshot")
        object.__setattr__(self, "snapshot_id", _machine_id(self.snapshot_id, "snapshot_id"))
        object.__setattr__(self, "universe_version", _machine_id(self.universe_version, "universe_version"))
        object.__setattr__(self, "effective_at", _timestamp(self.effective_at, "effective_at"))
        object.__setattr__(self, "available_at", _timestamp(self.available_at, "available_at"))
        object.__setattr__(
            self,
            "created_at",
            self.effective_at if self.created_at is None else _timestamp(self.created_at, "created_at"),
        )
        object.__setattr__(self, "selection_timestamp_semantics", _machine_id(self.selection_timestamp_semantics, "selection_timestamp_semantics"))
        lineage_reference = self.lineage_reference
        if lineage_reference is None or lineage_reference is UnknownValue.UNKNOWN or lineage_reference == UnknownValue.UNKNOWN.value:
            lineage_reference = LineageReference(
                RecordKind.UNIVERSE_SNAPSHOT,
                self.snapshot_id,
                self.schema_version,
            )
        else:
            lineage_reference = _unknown_reference(lineage_reference, "lineage_reference")
            if not isinstance(lineage_reference, LineageReference):
                raise TypeError("lineage_reference must be a LineageReference")
        object.__setattr__(self, "lineage_reference", lineage_reference)
        if not isinstance(self.members, tuple) or any(not isinstance(item, UniverseMember) for item in self.members):
            raise TypeError("members must be a tuple of UniverseMember")
        ordered = tuple(sorted(self.members, key=lambda item: (item.state.value, item.rank, item.logical_market_key.canonical_id)))
        keys = [item.logical_market_key for item in ordered]
        if len(keys) != len(set(keys)):
            raise ValueError("snapshot members must not duplicate logical markets")
        object.__setattr__(self, "members", ordered)

    @property
    def active(self) -> tuple[UniverseMember, ...]:
        return tuple(item for item in self.members if item.state is SelectionMembershipState.ACTIVE)

    @property
    def buffer(self) -> tuple[UniverseMember, ...]:
        return tuple(item for item in self.members if item.state is SelectionMembershipState.BUFFER)

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "effective_at": serialize_timestamp(self.effective_at, "effective_at"),
            "available_at": serialize_timestamp(self.available_at, "available_at"),
            "created_at": serialize_timestamp(self.created_at, "created_at"),
            "selection_timestamp_semantics": self.selection_timestamp_semantics,
            "lineage_reference": _reference_to_dict(self.lineage_reference),
            "members": [item.to_dict() for item in self.members],
            "universe_version": self.universe_version,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CanonicalUniverseSnapshot:
        _validate_fields(
            payload,
            frozenset({"snapshot_id", "effective_at", "available_at", "created_at", "selection_timestamp_semantics", "lineage_reference", "members", "universe_version", "schema_version"}),
            "canonical universe snapshot",
        )
        if not isinstance(payload["members"], list):
            raise TypeError("serialized members must be a list")
        return cls(
            snapshot_id=payload["snapshot_id"],
            effective_at=parse_timestamp(payload["effective_at"], "effective_at"),
            available_at=parse_timestamp(payload["available_at"], "available_at"),
            members=tuple(UniverseMember.from_dict(item) for item in payload["members"]),
            created_at=parse_timestamp(payload["created_at"], "created_at"),
            selection_timestamp_semantics=payload["selection_timestamp_semantics"],
            lineage_reference=LineageReference.from_dict(payload["lineage_reference"]),
            universe_version=payload["universe_version"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CanonicalUniverseSnapshot:
        return cls.from_dict(_decode_object(payload, "canonical universe snapshot"))


@dataclass(frozen=True, slots=True)
class UniverseDecision:
    logical_market_key: LogicalMarketKey
    rank: int | UnknownValue
    state: SelectionMembershipState
    aggregate_turnover: Decimal | UnknownValue
    coverage: Decimal
    reasons: tuple[SelectionReason, ...]

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseDecision:
        _validate_fields(
            payload,
            frozenset({"logical_market_key", "rank", "state", "aggregate_turnover", "coverage", "reasons"}),
            "universe decision",
        )
        if not isinstance(payload["reasons"], list):
            raise TypeError("serialized decision reasons must be a list")
        return cls(
            logical_market_key=LogicalMarketKey.from_dict(payload["logical_market_key"]),
            rank=(UnknownValue.UNKNOWN if payload["rank"] == UnknownValue.UNKNOWN.value else payload["rank"]),
            state=_enum(payload["state"], SelectionMembershipState, "decision state"),
            aggregate_turnover=_parse_decimal_wire(payload["aggregate_turnover"], "aggregate_turnover"),
            coverage=_parse_decimal_wire(payload["coverage"], "coverage"),
            reasons=tuple(_enum(item, SelectionReason, "selection reason") for item in payload["reasons"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "logical_market_key": self.logical_market_key.to_dict(),
            "rank": self.rank.value if self.rank is UnknownValue.UNKNOWN else self.rank,
            "state": self.state.value,
            "aggregate_turnover": _decimal_wire(self.aggregate_turnover),
            "coverage": _decimal_wire(self.coverage),
            "reasons": [item.value for item in self.reasons],
        }


@dataclass(frozen=True, slots=True)
class UniverseSelectionResult:
    snapshot: CanonicalUniverseSnapshot
    active: tuple[UniverseMember, ...]
    buffer: tuple[UniverseMember, ...]
    capacity_candidates: tuple[UniverseMember, ...]
    decisions: tuple[UniverseDecision, ...]
    contribution_evidence: tuple[UniverseContributionEvidence, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.contribution_evidence, tuple) or any(not isinstance(item, UniverseContributionEvidence) for item in self.contribution_evidence):
            raise TypeError("contribution_evidence must contain UniverseContributionEvidence")
        object.__setattr__(self, "contribution_evidence", tuple(sorted(self.contribution_evidence, key=lambda item: (item.source_reference, item.observation_reference.canonical_id if isinstance(item.observation_reference, LineageReference) else str(item.observation_reference)))))

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot": self.snapshot.to_dict(),
            "active": [item.to_dict() for item in self.active],
            "buffer": [item.to_dict() for item in self.buffer],
            "capacity_candidates": [item.to_dict() for item in self.capacity_candidates],
            "decisions": [item.to_dict() for item in self.decisions],
            "contribution_evidence": [item.to_dict() for item in self.contribution_evidence],
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())


@dataclass(frozen=True, slots=True)
class CanonicalUniverseSnapshotRecord:
    """Durable canonical snapshot envelope, including selection provenance."""

    snapshot: CanonicalUniverseSnapshot
    decisions: tuple[UniverseDecision, ...]
    input_lineage_references: tuple[LineageReference, ...] = ()
    capability_snapshot: CapabilitySnapshot | UnknownValue = UnknownValue.UNKNOWN
    source_health_coverage: tuple[UniverseSourceHealth, ...] = ()
    contribution_evidence: tuple[UniverseContributionEvidence, ...] = ()
    quality_state: str = "available"
    coverage_state: str = "available"
    universe_name: str = "canonical-universe"
    schema_version: str = UNIVERSE_CONTRACT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _schema(self.schema_version, "CanonicalUniverseSnapshotRecord")
        if not isinstance(self.snapshot, CanonicalUniverseSnapshot):
            raise TypeError("snapshot must be a CanonicalUniverseSnapshot")
        if not isinstance(self.decisions, tuple) or any(not isinstance(item, UniverseDecision) for item in self.decisions):
            raise TypeError("decisions must be a tuple of UniverseDecision")
        if not isinstance(self.input_lineage_references, tuple) or any(not isinstance(item, LineageReference) for item in self.input_lineage_references):
            raise TypeError("input_lineage_references must contain LineageReference values")
        ordered_refs = tuple(sorted(set(self.input_lineage_references), key=lambda item: item.canonical_id))
        object.__setattr__(self, "input_lineage_references", ordered_refs)
        capability_snapshot = self.capability_snapshot
        if capability_snapshot is None or capability_snapshot is UnknownValue.UNKNOWN or capability_snapshot == UnknownValue.UNKNOWN.value:
            capability_snapshot = UnknownValue.UNKNOWN
        elif not isinstance(capability_snapshot, CapabilitySnapshot):
            raise TypeError("capability_snapshot must be a CapabilitySnapshot or unknown")
        object.__setattr__(self, "capability_snapshot", capability_snapshot)
        if not isinstance(self.source_health_coverage, tuple) or any(not isinstance(item, UniverseSourceHealth) for item in self.source_health_coverage):
            raise TypeError("source_health_coverage must contain UniverseSourceHealth values")
        ordered_health = tuple(sorted(self.source_health_coverage, key=lambda item: item.source_reference))
        if len({item.source_reference for item in ordered_health}) != len(ordered_health):
            raise ValueError("source_health_coverage sources must be unique")
        object.__setattr__(self, "source_health_coverage", ordered_health)
        if not isinstance(self.contribution_evidence, tuple) or any(not isinstance(item, UniverseContributionEvidence) for item in self.contribution_evidence):
            raise TypeError("contribution_evidence must contain UniverseContributionEvidence values")
        ordered_evidence = tuple(sorted(self.contribution_evidence, key=lambda item: (item.source_reference, item.observation_reference.canonical_id if isinstance(item.observation_reference, LineageReference) else str(item.observation_reference))))
        object.__setattr__(self, "contribution_evidence", ordered_evidence)
        object.__setattr__(self, "quality_state", _machine_id(self.quality_state, "quality_state"))
        object.__setattr__(self, "coverage_state", _machine_id(self.coverage_state, "coverage_state"))
        object.__setattr__(self, "universe_name", _machine_id(self.universe_name, "universe_name"))

    @property
    def snapshot_reference(self) -> LineageReference:
        return self.snapshot.lineage_reference

    @property
    def lineage_record(self) -> LineageRecord:
        """The canonical snapshot node in the existing lineage graph."""

        return LineageRecord(
            reference=self.snapshot_reference,
            transformation=TransformationProvenance("canonical-universe.selection", self.snapshot.universe_version),
            parents=self.input_lineage_references,
            source=self.universe_name,
        )

    @classmethod
    def from_selection_result(
        cls,
        result: UniverseSelectionResult,
        *,
        input_lineage_references: tuple[LineageReference, ...] = (),
        capability_snapshot: CapabilitySnapshot | UnknownValue = UnknownValue.UNKNOWN,
        source_health_coverage: tuple[UniverseSourceHealth, ...] = (),
        quality_state: str = "available",
        coverage_state: str = "available",
        universe_name: str = "canonical-universe",
    ) -> CanonicalUniverseSnapshotRecord:
        if not isinstance(result, UniverseSelectionResult):
            raise TypeError("result must be a UniverseSelectionResult")
        evidence_references = tuple(
            item.observation_reference
            for item in result.contribution_evidence
            if isinstance(item.observation_reference, LineageReference)
        )
        merged_lineage_references = tuple(sorted(set((*input_lineage_references, *evidence_references)), key=lambda item: item.canonical_id))
        return cls(
            snapshot=result.snapshot,
            decisions=result.decisions,
            input_lineage_references=merged_lineage_references,
            capability_snapshot=capability_snapshot,
            source_health_coverage=source_health_coverage,
            contribution_evidence=result.contribution_evidence,
            quality_state=quality_state,
            coverage_state=coverage_state,
            universe_name=universe_name,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot": self.snapshot.to_dict(),
            "decisions": [item.to_dict() for item in self.decisions],
            "input_lineage_references": [item.to_dict() for item in self.input_lineage_references],
            "capability_snapshot": self.capability_snapshot.value if self.capability_snapshot is UnknownValue.UNKNOWN else self.capability_snapshot.to_dict(),
            "source_health_coverage": [item.to_dict() for item in self.source_health_coverage],
            "contribution_evidence": [item.to_dict() for item in self.contribution_evidence],
            "quality_state": self.quality_state,
            "coverage_state": self.coverage_state,
            "universe_name": self.universe_name,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CanonicalUniverseSnapshotRecord:
        expected = frozenset({"snapshot", "decisions", "input_lineage_references", "capability_snapshot", "source_health_coverage", "quality_state", "coverage_state", "universe_name", "schema_version"})
        fields = set(payload)
        missing = expected - fields
        unknown = fields - expected - {"contribution_evidence"}
        if missing:
            raise ValueError("canonical universe snapshot record payload is missing fields: " + ", ".join(sorted(missing)))
        if unknown:
            raise ValueError("canonical universe snapshot record payload has unknown fields: " + ", ".join(sorted(unknown)))
        if not isinstance(payload["decisions"], list) or not isinstance(payload["input_lineage_references"], list) or not isinstance(payload["source_health_coverage"], list) or not isinstance(payload.get("contribution_evidence", []), list):
            raise TypeError("serialized decisions, input references, health coverage, and contribution evidence must be lists")
        capability_payload = payload["capability_snapshot"]
        return cls(
            snapshot=CanonicalUniverseSnapshot.from_dict(payload["snapshot"]),
            decisions=tuple(UniverseDecision.from_dict(item) for item in payload["decisions"]),
            input_lineage_references=tuple(LineageReference.from_dict(item) for item in payload["input_lineage_references"]),
            capability_snapshot=(
                UnknownValue.UNKNOWN
                if capability_payload == UnknownValue.UNKNOWN.value
                else CapabilitySnapshot.from_dict(capability_payload)
            ),
            source_health_coverage=tuple(UniverseSourceHealth.from_dict(item) for item in payload["source_health_coverage"]),
            contribution_evidence=tuple(UniverseContributionEvidence.from_dict(item) for item in payload.get("contribution_evidence", [])),
            quality_state=payload["quality_state"],
            coverage_state=payload["coverage_state"],
            universe_name=payload["universe_name"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CanonicalUniverseSnapshotRecord:
        return cls.from_dict(_decode_object(payload, "canonical universe snapshot record"))


# ----- Pure deterministic engine -----------------------------------------------------


class UniverseEngine:
    """Pure universe selection; all inputs are explicit and immutable."""

    def select(
        self,
        *,
        previous_snapshot: CanonicalUniverseSnapshot | None,
        market_metadata: Sequence[CanonicalMarketMetadata],
        turnover_observations: Sequence[TurnoverObservation],
        capability_snapshot: CapabilitySnapshot | CapabilityRegistry | Mapping[str, Any],
        health_coverage_inputs: Sequence[UniverseSourceHealth] | Mapping[str, Any],
        configuration: UniverseSelectionConfig,
        as_of: datetime | None = None,
    ) -> UniverseSelectionResult:
        if previous_snapshot is not None and not isinstance(previous_snapshot, CanonicalUniverseSnapshot):
            raise TypeError("previous_snapshot must be a CanonicalUniverseSnapshot or None")
        if not isinstance(configuration, UniverseSelectionConfig):
            raise TypeError("configuration must be a UniverseSelectionConfig")
        metadata = tuple(market_metadata)
        observations = tuple(turnover_observations)
        if any(not isinstance(item, CanonicalMarketMetadata) for item in metadata):
            raise TypeError("market_metadata must contain CanonicalMarketMetadata")
        if any(not isinstance(item, TurnoverObservation) for item in observations):
            raise TypeError("turnover_observations must contain TurnoverObservation")
        _reject_duplicate_observations(observations)
        observation_time = _selection_time(as_of, metadata, observations, previous_snapshot)
        metadata_by_key = _eligible_metadata(metadata, configuration, observation_time)
        health = _health_map(health_coverage_inputs)
        candidate_data: dict[LogicalMarketKey, _Candidate] = {}
        excluded: dict[LogicalMarketKey, tuple[SelectionReason, ...]] = {}
        all_metadata_by_key: dict[LogicalMarketKey, list[CanonicalMarketMetadata]] = {}
        for item in metadata:
            all_metadata_by_key.setdefault(item.logical_market_key, []).append(item)
        for key, items in all_metadata_by_key.items():
            if key not in metadata_by_key:
                reasons = tuple(
                    sorted(
                        {
                            reason
                            for item in items
                            for reason in _metadata_reasons(item, configuration, observation_time)
                        },
                        key=lambda item: item.value,
                    )
                )
                excluded[key] = reasons or (SelectionReason.UNKNOWN_METADATA,)

        for key, key_metadata in metadata_by_key.items():
            candidate, reasons = _aggregate_candidate(
                key,
                key_metadata,
                observations,
                capability_snapshot,
                health,
                configuration,
                observation_time,
            )
            if candidate is None:
                excluded[key] = reasons or (SelectionReason.NO_VALID_TURNOVER,)
            else:
                candidate_data[key] = candidate

        for observation in observations:
            if observation.logical_market_key not in all_metadata_by_key:
                excluded.setdefault(
                    observation.logical_market_key,
                    (SelectionReason.MISSING_METADATA,),
                )
        decisions: list[UniverseDecision] = []
        for key, reasons in excluded.items():
            decisions_reason = tuple(sorted(set(reasons), key=lambda item: item.value))
            decisions.append(
                UniverseDecision(
                    key,
                    UnknownValue.UNKNOWN,
                    SelectionMembershipState.INELIGIBLE,
                    UnknownValue.UNKNOWN,
                    Decimal("0"),
                    decisions_reason,
                )
            )

        ranked = sorted(
            candidate_data.values(),
            key=lambda item: (-item.turnover, item.key.canonical_id),
        )
        previous_by_key = {} if previous_snapshot is None else {
            item.logical_market_key: item for item in previous_snapshot.members
        }
        capacity_candidates: list[UniverseMember] = []
        for rank, candidate in enumerate(ranked, start=1):
            previous = previous_by_key.get(candidate.key)
            reasons = list(candidate.reasons)
            if rank > 1 and ranked[rank - 2].turnover == candidate.turnover:
                reasons.append(SelectionReason.DETERMINISTIC_TIE_BREAK)
            if rank > configuration.capacity:
                state = SelectionMembershipState.OUTSIDE_CAPACITY
                reasons.append(SelectionReason.CAPACITY_LIMIT)
            else:
                state = _desired_state(candidate, rank, previous, configuration, observation_time, reasons)
            incumbent = previous is not None and previous.state is SelectionMembershipState.ACTIVE
            qualifying = not incumbent and rank <= configuration.entry_rank
            qualification_since = (
                previous.qualification_since
                if qualifying and previous is not None and previous.qualification_since is not UnknownValue.UNKNOWN
                else observation_time if qualifying else UnknownValue.UNKNOWN
            )
            exit_breach_since = (
                previous.exit_breach_since
                if incumbent and rank > configuration.exit_rank and previous.exit_breach_since is not UnknownValue.UNKNOWN
                else observation_time if incumbent and rank > configuration.exit_rank and state is SelectionMembershipState.ACTIVE else UnknownValue.UNKNOWN
            )
            member = UniverseMember(
                logical_market_key=candidate.key,
                instruments=tuple(item.instrument for item in candidate.metadata),
                state=state,
                rank=rank,
                aggregate_turnover=candidate.turnover,
                coverage=candidate.coverage,
                reasons=tuple(reasons),
                state_since=(previous.state_since if previous is not None and state is previous.state else observation_time),
                qualification_since=qualification_since,
                exit_breach_since=exit_breach_since,
            )
            if rank <= configuration.capacity:
                capacity_candidates.append(member)
            decisions.append(UniverseDecision(candidate.key, rank, state, candidate.turnover, candidate.coverage, tuple(sorted(set(reasons), key=lambda item: item.value))))

        _apply_capacity_and_active_limit(
            capacity_candidates,
            configuration,
            decisions,
            previous_active_keys={
                key
                for key, item in previous_by_key.items()
                if item.state is SelectionMembershipState.ACTIVE
            },
        )
        active = tuple(item for item in capacity_candidates if item.state is SelectionMembershipState.ACTIVE)
        buffer = tuple(item for item in capacity_candidates if item.state is SelectionMembershipState.BUFFER and item.rank <= configuration.buffer_last_rank)
        member_by_key = {item.logical_market_key: item for item in capacity_candidates}
        updated_decisions: list[UniverseDecision] = []
        for decision in decisions:
            item = member_by_key.get(decision.logical_market_key)
            if item is None:
                updated_decisions.append(decision)
            else:
                updated_decisions.append(
                    UniverseDecision(
                        item.logical_market_key,
                        item.rank,
                        item.state,
                        item.aggregate_turnover,
                        item.coverage,
                        item.reasons,
                    )
                )
        decisions = updated_decisions

        # A temporary source outage may preserve an incumbent membership without
        # reusing its old turnover as a current ranking input.  The snapshot keeps
        # the membership state explicit and marks the decision reason.
        if configuration.recovery_dwell > timedelta(0):
            for previous in previous_by_key.values():
                if previous.state is not SelectionMembershipState.ACTIVE or previous.logical_market_key in candidate_data:
                    continue
                reasons = excluded.get(previous.logical_market_key, ())
                if not reasons or not set(reasons).issubset({SelectionReason.UNHEALTHY_SOURCE, SelectionReason.STALE_TURNOVER, SelectionReason.MISSING_HEALTH}):
                    continue
                elapsed = observation_time - _member_anchor(previous, previous_snapshot)
                if elapsed < configuration.recovery_dwell:
                    held = UniverseMember(
                        previous.logical_market_key,
                        previous.instruments,
                        SelectionMembershipState.ACTIVE,
                        previous.rank,
                        UnknownValue.UNKNOWN,
                        Decimal("0"),
                        tuple(sorted(set(reasons + (SelectionReason.RECOVERY_DWELL_HOLD,)), key=lambda item: item.value)),
                        previous.state_since,
                        previous.qualification_since,
                        previous.schema_version,
                        previous.exit_breach_since,
                    )
                    capacity_candidates.append(held)
                    active = tuple(sorted((*active, held), key=lambda item: (item.rank, item.logical_market_key.canonical_id)))

        effective_at = observation_time
        snapshot_id = f"universe-{configuration.version}-{effective_at.strftime('%Y%m%dT%H%M%S%fZ')}"
        members = tuple(sorted((*active, *buffer), key=lambda item: (item.state.value, item.rank, item.logical_market_key.canonical_id)))
        snapshot = CanonicalUniverseSnapshot(
            snapshot_id=snapshot_id,
            effective_at=effective_at,
            available_at=effective_at,
            members=members,
            universe_version=configuration.version,
        )
        contribution_evidence = tuple(
            evidence
            for key in sorted({item.logical_market_key for item in observations}, key=lambda item: item.canonical_id)
            for evidence in _build_contribution_evidence(
                key, observations, capabilities=capability_snapshot, health=health,
                configuration=configuration, as_of=observation_time,
            )
        )
        return UniverseSelectionResult(snapshot, snapshot.active, snapshot.buffer, tuple(sorted(capacity_candidates, key=lambda item: (item.rank, item.logical_market_key.canonical_id))), tuple(sorted(decisions, key=lambda item: (item.rank if item.rank is not UnknownValue.UNKNOWN else 10**9, item.logical_market_key.canonical_id))), contribution_evidence)


@dataclass(frozen=True, slots=True)
class _Candidate:
    key: LogicalMarketKey
    metadata: tuple[CanonicalMarketMetadata, ...]
    turnover: Decimal
    coverage: Decimal
    reasons: tuple[SelectionReason, ...]


def _eligible_metadata(
    metadata: tuple[CanonicalMarketMetadata, ...],
    configuration: UniverseSelectionConfig,
    as_of: datetime,
) -> dict[LogicalMarketKey, tuple[CanonicalMarketMetadata, ...]]:
    seen: set[str] = set()
    grouped: dict[LogicalMarketKey, list[CanonicalMarketMetadata]] = {}
    for item in metadata:
        if item.instrument.canonical_id in seen:
            raise ValueError(f"duplicate market metadata: {item.instrument.canonical_id}")
        seen.add(item.instrument.canonical_id)
        reasons = _metadata_reasons(item, configuration, as_of)
        if reasons:
            continue
        grouped.setdefault(item.logical_market_key, []).append(item)
    return {
        key: tuple(sorted(items, key=lambda item: item.instrument.canonical_id))
        for key, items in grouped.items()
    }


def _metadata_reasons(item: CanonicalMarketMetadata, configuration: UniverseSelectionConfig, as_of: datetime | None = None) -> tuple[SelectionReason, ...]:
    rules = set(configuration.hard_ineligibility_rules)
    if as_of is not None and item.available_at > as_of:
        return (SelectionReason.FUTURE_EVIDENCE,)
    reasons: list[SelectionReason] = []
    if item.instrument.market_type is not configuration.required_market_type:
        reasons.append(SelectionReason.NOT_PERPETUAL)
    if item.contract_form is not configuration.required_contract_form:
        reasons.append(SelectionReason.NON_LINEAR_MARKET)
    if HardIneligibilityRule.INACTIVE in rules and item.lifecycle_status is not MarketLifecycleStatus.ACTIVE:
        reasons.append(SelectionReason.INACTIVE_MARKET)
    if HardIneligibilityRule.NOT_PERPETUAL in rules and item.perpetual is not True:
        reasons.append(SelectionReason.NOT_PERPETUAL)
    if HardIneligibilityRule.NON_LINEAR in rules and item.contract_form is not ContractForm.LINEAR:
        reasons.append(SelectionReason.NON_LINEAR_MARKET)
    if HardIneligibilityRule.WRONG_QUOTE_ASSET in rules and configuration.required_quote_asset is not UnknownValue.UNKNOWN and item.instrument.quote_asset != configuration.required_quote_asset:
        reasons.append(SelectionReason.WRONG_QUOTE_ASSET)
    if HardIneligibilityRule.WRONG_SETTLE_ASSET in rules and configuration.required_settle_asset is not UnknownValue.UNKNOWN and item.settle_asset != configuration.required_settle_asset:
        reasons.append(SelectionReason.WRONG_SETTLE_ASSET)
    if HardIneligibilityRule.UNKNOWN_METADATA in rules and (
        item.lifecycle_status is MarketLifecycleStatus.UNKNOWN
        or item.contract_form is ContractForm.UNKNOWN
        or item.perpetual is UnknownValue.UNKNOWN
        or item.settle_asset is UnknownValue.UNKNOWN
    ):
        reasons.append(SelectionReason.UNKNOWN_METADATA)
    if HardIneligibilityRule.UNKNOWN_CONTRACT_CLASS in rules and item.contract_eligibility_class is ContractEligibilityClass.UNKNOWN:
        reasons.append(SelectionReason.UNKNOWN_CONTRACT_CLASS)
    return tuple(sorted(set(reasons), key=lambda item: item.value))


def _health_map(inputs: Sequence[UniverseSourceHealth] | Mapping[str, Any]) -> dict[str, UniverseSourceHealth]:
    if isinstance(inputs, Mapping):
        result: dict[str, UniverseSourceHealth] = {}
        for source, value in inputs.items():
            if isinstance(value, UniverseSourceHealth):
                item = value
            elif isinstance(value, tuple) and len(value) == 2:
                item = UniverseSourceHealth(source, value[0], value[1])
            else:
                raise TypeError("health mapping values must be UniverseSourceHealth or (health, Decimal)")
            result[item.source_reference] = item
    else:
        result = {}
        for item in inputs:
            if not isinstance(item, UniverseSourceHealth):
                raise TypeError("health_coverage_inputs must contain UniverseSourceHealth")
            if item.source_reference in result:
                raise ValueError(f"duplicate source health input: {item.source_reference}")
            result[item.source_reference] = item
    return result


def _capability_state(capabilities: CapabilitySnapshot | CapabilityRegistry | Mapping[str, Any], source: str, key: LogicalMarketKey) -> SupportState:
    if isinstance(capabilities, CapabilitySnapshot):
        return capabilities.state_for(source, "turnover")
    if isinstance(capabilities, Mapping):
        value = capabilities.get(source, SupportState.UNKNOWN)
        if isinstance(value, CapabilityRecord):
            return value.support_state
        if isinstance(value, SupportState):
            return value
        if isinstance(value, tuple) and value and isinstance(value[0], SupportState):
            return value[0]
        return _enum(value, SupportState, "capability support state")
    if isinstance(capabilities, CapabilityRegistry):
        for metric in ("turnover", "quote_turnover", "ticker_24hr"):
            try:
                identity = next(item.identity for item in capabilities if item.identity.venue == source and item.identity.market_type is key.market_type and item.identity.metric == metric)
            except StopIteration:
                continue
            return capabilities.resolve(identity).support_state
        return SupportState.UNKNOWN
    raise TypeError("capability_snapshot must be CapabilitySnapshot, CapabilityRegistry, or mapping")


def _aggregate_candidate(
    key: LogicalMarketKey,
    metadata: tuple[CanonicalMarketMetadata, ...],
    observations: tuple[TurnoverObservation, ...],
    capabilities: CapabilitySnapshot | CapabilityRegistry | Mapping[str, Any],
    health: Mapping[str, UniverseSourceHealth],
    configuration: UniverseSelectionConfig,
    as_of: datetime,
) -> tuple[_Candidate | None, tuple[SelectionReason, ...]]:
    relevant = [item for item in observations if item.logical_market_key == key]
    if not relevant:
        return None, (SelectionReason.NO_VALID_TURNOVER,)
    valid: list[TurnoverObservation] = []
    reasons: set[SelectionReason] = set()
    for item in relevant:
        if item.available_at > as_of:
            reasons.add(SelectionReason.FUTURE_EVIDENCE)
            continue
        if not item.has_temporal_integrity:
            reasons.add(SelectionReason.INVALID_NORMALIZATION_EVIDENCE)
            continue
        state = _capability_state(capabilities, item.source_reference, key)
        if state is SupportState.UNSUPPORTED:
            reasons.add(SelectionReason.UNSUPPORTED_SOURCE)
            continue
        if state is SupportState.UNKNOWN:
            reasons.add(SelectionReason.UNKNOWN_CAPABILITY)
            continue
        source_health = health.get(item.source_reference)
        if source_health is None:
            reasons.add(SelectionReason.MISSING_HEALTH)
            continue
        if source_health.health in {SourceHealthState.UNAVAILABLE, SourceHealthState.QUARANTINED}:
            reasons.add(SelectionReason.UNHEALTHY_SOURCE)
            continue
        if item.quality_status in {EvidenceStatus.STALE, EvidenceStatus.MISSING, EvidenceStatus.UNSUPPORTED, EvidenceStatus.QUARANTINED}:
            reasons.add(SelectionReason.STALE_TURNOVER)
            continue
        if item.window_semantics != configuration.required_turnover_window:
            reasons.add(SelectionReason.INCOMPATIBLE_WINDOW)
            continue
        if not item.has_complete_lineage:
            reasons.add(SelectionReason.MISSING_LINEAGE)
            continue
        if not _observation_semantics_are_supported(item):
            reasons.add(SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS)
            continue
        if item.normalized_quote_asset is not UnknownValue.UNKNOWN and item.normalized_quote_asset != key.quote_asset:
            reasons.add(SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS)
            continue
        valid.append(item)
    if not valid:
        return None, tuple(sorted(reasons or {SelectionReason.NO_VALID_TURNOVER}, key=lambda item: item.value))
    turnover = sum((item.normalized_quote_notional for item in valid if item.normalized_quote_notional is not UnknownValue.UNKNOWN), Decimal("0"))
    if any(item.normalized_quote_notional is UnknownValue.UNKNOWN for item in valid):
        reasons.add(SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS)
        valid = [item for item in valid if item.normalized_quote_notional is not UnknownValue.UNKNOWN]
        turnover = sum((item.normalized_quote_notional for item in valid), Decimal("0"))
    if not valid:
        return None, tuple(sorted(reasons or {SelectionReason.NO_VALID_TURNOVER}, key=lambda item: item.value))
    coverage = min(Decimal("1"), sum((health[item.source_reference].coverage for item in valid), Decimal("0")))
    if coverage < configuration.minimum_coverage:
        reasons.add(SelectionReason.INSUFFICIENT_COVERAGE)
        if HardIneligibilityRule.INSUFFICIENT_COVERAGE in configuration.hard_ineligibility_rules:
            return None, tuple(sorted(reasons, key=lambda item: item.value))
    return _Candidate(key, metadata, turnover, coverage, tuple(sorted(reasons, key=lambda item: item.value))), tuple(sorted(reasons, key=lambda item: item.value))


def _build_contribution_evidence(
    key: LogicalMarketKey,
    observations: tuple[TurnoverObservation, ...],
    *,
    capabilities: CapabilitySnapshot | CapabilityRegistry | Mapping[str, Any],
    health: Mapping[str, UniverseSourceHealth],
    configuration: UniverseSelectionConfig,
    as_of: datetime,
) -> tuple[UniverseContributionEvidence, ...]:
    evidence: list[UniverseContributionEvidence] = []
    for item in observations:
        if item.logical_market_key != key:
            continue
        reasons: set[SelectionReason] = set()
        source_health = health.get(item.source_reference)
        if item.available_at > as_of:
            reasons.add(SelectionReason.FUTURE_EVIDENCE)
        if not item.has_temporal_integrity:
            reasons.add(SelectionReason.INVALID_NORMALIZATION_EVIDENCE)
        state = _capability_state(capabilities, item.source_reference, key)
        if state is SupportState.UNSUPPORTED:
            reasons.add(SelectionReason.UNSUPPORTED_SOURCE)
        elif state is SupportState.UNKNOWN:
            reasons.add(SelectionReason.UNKNOWN_CAPABILITY)
        if source_health is None:
            reasons.add(SelectionReason.MISSING_HEALTH)
        elif source_health.health in {SourceHealthState.UNAVAILABLE, SourceHealthState.QUARANTINED}:
            reasons.add(SelectionReason.UNHEALTHY_SOURCE)
        if item.quality_status in {EvidenceStatus.STALE, EvidenceStatus.MISSING, EvidenceStatus.UNSUPPORTED, EvidenceStatus.QUARANTINED}:
            reasons.add(SelectionReason.STALE_TURNOVER)
        if item.window_semantics != configuration.required_turnover_window:
            reasons.add(SelectionReason.INCOMPATIBLE_WINDOW)
        if not item.has_complete_lineage:
            reasons.add(SelectionReason.MISSING_LINEAGE)
        elif not _observation_semantics_are_supported(item):
            reasons.add(SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS)
        if item.normalized_quote_asset is not UnknownValue.UNKNOWN and item.normalized_quote_asset != key.quote_asset:
            reasons.add(SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS)
        valid = not reasons
        observation_reference = item.normalized_lineage_reference
        if observation_reference is UnknownValue.UNKNOWN:
            observation_reference = item.raw_lineage_reference
        evidence.append(
            UniverseContributionEvidence(
                source_reference=item.source_reference,
                included=valid,
                normalized_turnover=item.normalized_quote_notional if valid else UnknownValue.UNKNOWN,
                observation_reference=observation_reference,
                turnover_window=item.window_semantics,
                normalization_method=item.normalization_method,
                coverage_contribution=(source_health.coverage if source_health is not None else UnknownValue.UNKNOWN),
                quality_status=item.quality_status,
                source_health=(source_health.health if source_health is not None else UnknownValue.UNKNOWN),
                exclusion_reasons=tuple(sorted(reasons, key=lambda reason: reason.value)),
            )
        )
    return tuple(evidence)


def _observation_semantics_are_supported(item: TurnoverObservation) -> bool:
    if item.native_semantic_type is NativeTurnoverSemantic.UNKNOWN:
        return False
    if item.native_unit is UnknownValue.UNKNOWN or item.normalization_method is TurnoverNormalizationMethod.UNKNOWN:
        return False
    if item.normalized_quote_notional is UnknownValue.UNKNOWN or item.normalized_quote_asset is UnknownValue.UNKNOWN:
        return False
    if item.normalized_quote_asset != item.logical_market_key.quote_asset:
        return False
    expected = {
        NativeTurnoverSemantic.QUOTE_NOTIONAL: UnitKind.QUOTE_NOTIONAL,
        NativeTurnoverSemantic.BASE_QUANTITY: UnitKind.BASE_ASSET_QUANTITY,
        NativeTurnoverSemantic.CONTRACTS: UnitKind.CONTRACTS,
    }[item.native_semantic_type]
    if item.native_unit.kind is not expected:
        return False
    if item.native_semantic_type is NativeTurnoverSemantic.QUOTE_NOTIONAL:
        return (
            item.native_unit.quote_asset == item.logical_market_key.quote_asset
            and item.normalization_method is TurnoverNormalizationMethod.NATIVE_QUOTE_NOTIONAL
            and _turnover_values_reconcile(item.native_value, item.normalized_quote_notional)
        )
    price_valid = (
        isinstance(item.price_reference, CanonicalQuantity)
        and item.price_reference.unit.kind is UnitKind.PRICE
        and item.price_reference.unit.base_asset == item.logical_market_key.base_asset
        and item.price_reference.unit.quote_asset == item.logical_market_key.quote_asset
        and item.price_reference.value > Decimal("0")
        and item.price_event_time is not UnknownValue.UNKNOWN
        and item.price_evidence_reference is not UnknownValue.UNKNOWN
        and item.event_time <= item.price_event_time <= item.available_at
    )
    if item.native_semantic_type is NativeTurnoverSemantic.BASE_QUANTITY:
        return (
            item.native_unit.base_asset == item.logical_market_key.base_asset
            and item.normalization_method is TurnoverNormalizationMethod.BASE_QUANTITY_TIMES_PRICE
            and price_valid
            and _turnover_values_reconcile(
                item.native_value * item.price_reference.value,
                item.normalized_quote_notional,
            )
        )
    if item.native_unit.instrument != item.instrument or item.contract_specification is UnknownValue.UNKNOWN:
        return False
    if item.contract_specification.instrument != item.instrument:
        return False
    if item.normalization_method is TurnoverNormalizationMethod.CONTRACTS_TIMES_QUOTE_SPECIFICATION:
        return (
            item.contract_specification.value_per_contract.unit.kind is UnitKind.QUOTE_NOTIONAL
            and item.price_reference is UnknownValue.UNKNOWN
            and _turnover_values_reconcile(
                item.native_value * item.contract_specification.value_per_contract.value,
                item.normalized_quote_notional,
            )
        )
    return (
        item.normalization_method is TurnoverNormalizationMethod.CONTRACTS_TIMES_SPECIFICATION_AND_PRICE
        and item.contract_specification.value_per_contract.unit.kind is UnitKind.BASE_ASSET_QUANTITY
        and price_valid
        and _turnover_values_reconcile(
            item.native_value
            * item.contract_specification.value_per_contract.value
            * item.price_reference.value,
            item.normalized_quote_notional,
        )
    )


def _turnover_values_reconcile(expected: Decimal, actual: Decimal) -> bool:
    tolerance = max(
        TURNOVER_RECONCILIATION_ABSOLUTE_TOLERANCE,
        abs(expected) * TURNOVER_RECONCILIATION_RELATIVE_TOLERANCE,
    )
    return abs(expected - actual) <= tolerance


def _selection_time(
    as_of: datetime | None,
    metadata: tuple[CanonicalMarketMetadata, ...],
    observations: tuple[TurnoverObservation, ...],
    previous: CanonicalUniverseSnapshot | None,
) -> datetime:
    if as_of is not None:
        return _timestamp(as_of, "as_of")
    timestamps = [item.available_at for item in metadata]
    timestamps.extend(item.available_at for item in observations)
    if timestamps:
        return max(timestamps)
    if previous is not None:
        return previous.effective_at
    raise ValueError("as_of is required when no timestamped inputs exist")


def _member_anchor(member: UniverseMember, previous: CanonicalUniverseSnapshot | None) -> datetime:
    if member.state_since is not UnknownValue.UNKNOWN:
        return member.state_since
    if previous is not None:
        return previous.effective_at
    return datetime.min.replace(tzinfo=timezone.utc)


def _desired_state(
    candidate: _Candidate,
    rank: int,
    previous: UniverseMember | None,
    configuration: UniverseSelectionConfig,
    as_of: datetime,
    reasons: list[SelectionReason],
) -> SelectionMembershipState:
    new_entry = rank <= configuration.entry_rank
    incumbent = previous is not None and previous.state is SelectionMembershipState.ACTIVE
    if incumbent and rank > configuration.exit_rank:
        breach_since = (
            previous.exit_breach_since
            if previous.exit_breach_since is not UnknownValue.UNKNOWN
            else as_of
        )
        if as_of - breach_since < configuration.exit_dwell:
            reasons.append(SelectionReason.EXIT_DWELL_PENDING)
            return SelectionMembershipState.ACTIVE
        return SelectionMembershipState.BUFFER
    if incumbent and rank <= configuration.exit_rank:
        return SelectionMembershipState.ACTIVE
    if new_entry:
        qualification_since = (
            previous.qualification_since
            if previous is not None and previous.qualification_since is not UnknownValue.UNKNOWN
            else as_of
        )
        if as_of - qualification_since < configuration.entry_dwell:
            reasons.append(SelectionReason.ENTRY_DWELL_PENDING)
            return SelectionMembershipState.BUFFER
        return SelectionMembershipState.ACTIVE
    return SelectionMembershipState.BUFFER


def _reject_duplicate_observations(observations: tuple[TurnoverObservation, ...]) -> None:
    seen: set[tuple[LogicalMarketKey, str]] = set()
    for item in observations:
        identity = (item.logical_market_key, item.source_reference)
        if identity in seen:
            raise DuplicateTurnoverObservationError(
                "duplicate turnover observation for "
                f"{item.logical_market_key.canonical_id} from {item.source_reference}"
            )
        seen.add(identity)


def _apply_capacity_and_active_limit(
    members: list[UniverseMember],
    configuration: UniverseSelectionConfig,
    decisions: list[UniverseDecision],
    *,
    previous_active_keys: set[LogicalMarketKey],
) -> None:
    active = sorted(
        (item for item in members if item.state is SelectionMembershipState.ACTIVE),
        key=lambda item: (
            item.logical_market_key not in previous_active_keys,
            item.rank,
            item.logical_market_key.canonical_id,
        ),
    )
    keep = set(active[: configuration.active_size])
    for index, item in enumerate(members):
        if item.state is SelectionMembershipState.ACTIVE and item not in keep:
            members[index] = UniverseMember(
                item.logical_market_key,
                item.instruments,
                SelectionMembershipState.BUFFER,
                item.rank,
                item.aggregate_turnover,
                item.coverage,
                tuple(sorted(set(item.reasons + (SelectionReason.EXIT_DWELL_PENDING,)), key=lambda reason: reason.value)),
                item.state_since,
                item.qualification_since,
                item.schema_version,
                item.exit_breach_since,
            )
        elif item.state is SelectionMembershipState.BUFFER and item.rank > configuration.buffer_last_rank:
            members[index] = UniverseMember(
                item.logical_market_key,
                item.instruments,
                SelectionMembershipState.OUTSIDE_CAPACITY,
                item.rank,
                item.aggregate_turnover,
                item.coverage,
                tuple(sorted(set(item.reasons + (SelectionReason.CAPACITY_LIMIT,)), key=lambda reason: reason.value)),
                item.state_since,
                item.qualification_since,
                item.schema_version,
                item.exit_breach_since,
            )


# Compatibility aliases for the contract names used in architecture discussions.
MarketMetadata = CanonicalMarketMetadata
SelectionConfiguration = UniverseSelectionConfig
HealthCoverageInput = UniverseSourceHealth
OperationCapabilitySnapshot = CapabilitySnapshot
