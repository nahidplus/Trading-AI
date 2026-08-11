"""Canonical source-capability records and immutable registry primitives."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Any, Iterator, Mapping

from backend.domain.instrument import MarketType


CAPABILITY_SCHEMA_VERSION = "1.0"


class SupportState(str, Enum):
    """Machine-readable support result; unknown never implies support."""

    SUPPORTED = "supported"
    UNSUPPORTED = "unsupported"
    UNKNOWN = "unknown"


class AcquisitionMethod(str, Enum):
    """Exchange-neutral ways a capability can be acquired."""

    REST = "rest"
    WEBSOCKET = "websocket"
    DERIVED = "derived"
    FILE_OR_DATASET = "file_or_dataset"
    MANUAL_OR_EXTERNAL = "manual_or_external"


class HistoryAvailability(str, Enum):
    """Machine-readable historical/replay availability."""

    REALTIME_ONLY = "realtime_only"
    BOUNDED = "bounded"
    HISTORICAL_REPLAY = "historical_replay"
    UNKNOWN = "unknown"


class AuthenticationRequirement(str, Enum):
    """Authentication required to use a declared capability."""

    PUBLIC = "public_no_auth"
    AUTHENTICATED = "authenticated"
    UNKNOWN = "unknown"


class AccessCostClass(str, Enum):
    """Stable planning class without provider-specific monetary prices."""

    FREE = "free"
    PAID = "paid"
    LICENSED = "licensed"
    UNKNOWN = "unknown"


class DuplicateCapabilityError(ValueError):
    """Raised when a registry receives the same capability identity twice."""


class CapabilityUnavailableError(LookupError):
    """Raised when a caller requires a capability that is not supported."""


_TOKEN_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
_SOURCE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._:/-]*$")
_IDENTITY_FIELDS = frozenset(
    {"venue", "market_type", "metric", "schema_version"}
)
_RETENTION_FIELDS = frozenset({"availability", "lookback_seconds"})
_RECORD_FIELDS = frozenset(
    {
        "identity",
        "support_state",
        "methods",
        "retention",
        "authentication",
        "access_cost",
        "limitations",
        "notes",
        "declaration_source",
        "declaration_version",
        "schema_version",
    }
)
_REGISTRY_FIELDS = frozenset(
    {"name", "version", "records", "schema_version"}
)


@dataclass(frozen=True, slots=True)
class CapabilityIdentity:
    """Exact venue, market, and metric identity for one capability answer."""

    venue: str
    market_type: MarketType
    metric: str
    schema_version: str = CAPABILITY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.market_type, MarketType):
            raise TypeError("market_type must be a MarketType")
        _require_schema_version(self.schema_version, "CapabilityIdentity")
        object.__setattr__(self, "venue", _normalize_token(self.venue, "venue"))
        object.__setattr__(self, "metric", _normalize_token(self.metric, "metric"))

    @property
    def canonical_id(self) -> str:
        return ":".join(
            (
                "capability",
                self.schema_version,
                self.venue,
                self.market_type.value,
                self.metric,
            )
        )

    def to_dict(self) -> dict[str, str]:
        return {
            "venue": self.venue,
            "market_type": self.market_type.value,
            "metric": self.metric,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CapabilityIdentity:
        _validate_mapping_fields(payload, _IDENTITY_FIELDS, "capability identity")
        try:
            market_type = MarketType(payload["market_type"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid market type") from error
        return cls(
            venue=payload["venue"],
            market_type=market_type,
            metric=payload["metric"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CapabilityIdentity:
        return cls.from_dict(_decode_json_object(payload, "capability identity"))


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """Historical availability with bounded lookback measured in seconds."""

    availability: HistoryAvailability
    lookback_seconds: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.availability, HistoryAvailability):
            raise TypeError("availability must be a HistoryAvailability")
        if self.availability is HistoryAvailability.BOUNDED:
            if (
                isinstance(self.lookback_seconds, bool)
                or not isinstance(self.lookback_seconds, int)
                or self.lookback_seconds <= 0
            ):
                raise ValueError(
                    "bounded retention requires a positive lookback_seconds"
                )
        elif self.lookback_seconds is not None:
            raise ValueError(
                "lookback_seconds is only valid for bounded retention"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "availability": self.availability.value,
            "lookback_seconds": self.lookback_seconds,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> RetentionPolicy:
        _validate_mapping_fields(payload, _RETENTION_FIELDS, "retention")
        try:
            availability = HistoryAvailability(payload["availability"])
        except (TypeError, ValueError) as error:
            raise ValueError(
                "payload contains invalid history availability"
            ) from error
        return cls(
            availability=availability,
            lookback_seconds=payload["lookback_seconds"],
        )

    @classmethod
    def from_json(cls, payload: str) -> RetentionPolicy:
        return cls.from_dict(_decode_json_object(payload, "retention"))


@dataclass(frozen=True, slots=True)
class CapabilityRecord:
    """One deterministic support declaration and its access limitations."""

    identity: CapabilityIdentity
    support_state: SupportState
    methods: tuple[AcquisitionMethod, ...]
    retention: RetentionPolicy
    authentication: AuthenticationRequirement
    access_cost: AccessCostClass
    declaration_source: str
    declaration_version: str
    limitations: tuple[str, ...] = ()
    notes: str | None = None
    schema_version: str = CAPABILITY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.identity, CapabilityIdentity):
            raise TypeError("identity must be a CapabilityIdentity")
        if not isinstance(self.support_state, SupportState):
            raise TypeError("support_state must be a SupportState")
        if not isinstance(self.methods, tuple):
            raise TypeError("methods must be a tuple")
        if not all(isinstance(method, AcquisitionMethod) for method in self.methods):
            raise TypeError("methods must contain only AcquisitionMethod values")
        if len(set(self.methods)) != len(self.methods):
            raise ValueError("methods must not contain duplicates")
        if not isinstance(self.retention, RetentionPolicy):
            raise TypeError("retention must be a RetentionPolicy")
        if not isinstance(self.authentication, AuthenticationRequirement):
            raise TypeError(
                "authentication must be an AuthenticationRequirement"
            )
        if not isinstance(self.access_cost, AccessCostClass):
            raise TypeError("access_cost must be an AccessCostClass")
        _require_schema_version(self.schema_version, "CapabilityRecord")

        methods = tuple(sorted(self.methods, key=lambda method: method.value))
        if self.support_state is SupportState.SUPPORTED and not methods:
            raise ValueError("supported capability requires an acquisition method")
        if self.support_state is not SupportState.SUPPORTED and methods:
            raise ValueError(
                "unsupported or unknown capability cannot declare acquisition methods"
            )

        if not isinstance(self.limitations, tuple):
            raise TypeError("limitations must be a tuple")
        limitations = tuple(
            sorted(_normalize_note(item, "limitation") for item in self.limitations)
        )
        if len(set(limitations)) != len(limitations):
            raise ValueError("limitations must not contain duplicates")

        notes = (
            _normalize_note(self.notes, "notes")
            if self.notes is not None
            else None
        )
        object.__setattr__(self, "methods", methods)
        object.__setattr__(self, "limitations", limitations)
        object.__setattr__(self, "notes", notes)
        object.__setattr__(
            self,
            "declaration_source",
            _normalize_source(self.declaration_source, "declaration_source"),
        )
        object.__setattr__(
            self,
            "declaration_version",
            _normalize_source(self.declaration_version, "declaration_version"),
        )

    @property
    def is_supported(self) -> bool:
        return self.support_state is SupportState.SUPPORTED

    def require_supported(self) -> CapabilityRecord:
        """Return this record or fail explicitly for unsupported/unknown data."""

        if not self.is_supported:
            raise CapabilityUnavailableError(
                f"{self.identity.canonical_id} is {self.support_state.value}"
            )
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "identity": self.identity.to_dict(),
            "support_state": self.support_state.value,
            "methods": [method.value for method in self.methods],
            "retention": self.retention.to_dict(),
            "authentication": self.authentication.value,
            "access_cost": self.access_cost.value,
            "limitations": list(self.limitations),
            "notes": self.notes,
            "declaration_source": self.declaration_source,
            "declaration_version": self.declaration_version,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CapabilityRecord:
        _validate_mapping_fields(payload, _RECORD_FIELDS, "capability record")
        methods_payload = payload["methods"]
        if not isinstance(methods_payload, list):
            raise TypeError("serialized methods must be a list")
        limitations_payload = payload["limitations"]
        if not isinstance(limitations_payload, list):
            raise TypeError("serialized limitations must be a list")
        try:
            support_state = SupportState(payload["support_state"])
            methods = tuple(AcquisitionMethod(item) for item in methods_payload)
            authentication = AuthenticationRequirement(payload["authentication"])
            access_cost = AccessCostClass(payload["access_cost"])
        except (TypeError, ValueError) as error:
            raise ValueError(
                "capability payload contains an invalid enum value"
            ) from error
        return cls(
            identity=CapabilityIdentity.from_dict(payload["identity"]),
            support_state=support_state,
            methods=methods,
            retention=RetentionPolicy.from_dict(payload["retention"]),
            authentication=authentication,
            access_cost=access_cost,
            limitations=tuple(limitations_payload),
            notes=payload["notes"],
            declaration_source=payload["declaration_source"],
            declaration_version=payload["declaration_version"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CapabilityRecord:
        return cls.from_dict(_decode_json_object(payload, "capability record"))

    def to_report_dict(self) -> dict[str, Any]:
        """Return a flat structured startup-report row without UI formatting."""

        return {
            "venue": self.identity.venue,
            "market_type": self.identity.market_type.value,
            "metric": self.identity.metric,
            "support_state": self.support_state.value,
            "methods": [method.value for method in self.methods],
            "history_availability": self.retention.availability.value,
            "lookback_seconds": self.retention.lookback_seconds,
            "authentication": self.authentication.value,
            "access_cost": self.access_cost.value,
            "limitations": list(self.limitations),
            "notes": self.notes,
            "declaration_source": self.declaration_source,
            "declaration_version": self.declaration_version,
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True, slots=True)
class CapabilityRegistry:
    """Explicitly constructed immutable registry with deterministic ordering."""

    name: str
    version: str
    records: tuple[CapabilityRecord, ...]
    schema_version: str = CAPABILITY_SCHEMA_VERSION
    _by_identity: Mapping[CapabilityIdentity, CapabilityRecord] = field(
        init=False,
        repr=False,
        compare=False,
        hash=False,
    )

    def __post_init__(self) -> None:
        _require_schema_version(self.schema_version, "CapabilityRegistry")
        object.__setattr__(self, "name", _normalize_source(self.name, "name"))
        object.__setattr__(
            self,
            "version",
            _normalize_source(self.version, "version"),
        )
        if not isinstance(self.records, tuple):
            raise TypeError("records must be a tuple")
        if not all(isinstance(record, CapabilityRecord) for record in self.records):
            raise TypeError("records must contain only CapabilityRecord values")

        ordered = tuple(
            sorted(self.records, key=lambda record: record.identity.canonical_id)
        )
        by_identity: dict[CapabilityIdentity, CapabilityRecord] = {}
        for record in ordered:
            if record.identity in by_identity:
                raise DuplicateCapabilityError(
                    "duplicate capability identity: "
                    f"{record.identity.canonical_id}"
                )
            by_identity[record.identity] = record
        object.__setattr__(self, "records", ordered)
        object.__setattr__(self, "_by_identity", MappingProxyType(by_identity))

    def __iter__(self) -> Iterator[CapabilityRecord]:
        return iter(self.records)

    def __len__(self) -> int:
        return len(self.records)

    def lookup(self, identity: CapabilityIdentity) -> CapabilityRecord | None:
        if not isinstance(identity, CapabilityIdentity):
            raise TypeError("identity must be a CapabilityIdentity")
        return self._by_identity.get(identity)

    def resolve(self, identity: CapabilityIdentity) -> CapabilityRecord:
        """Return a declared record or an explicit deterministic UNKNOWN."""

        found = self.lookup(identity)
        if found is not None:
            return found
        return CapabilityRecord(
            identity=identity,
            support_state=SupportState.UNKNOWN,
            methods=(),
            retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
            authentication=AuthenticationRequirement.UNKNOWN,
            access_cost=AccessCostClass.UNKNOWN,
            limitations=("Capability is not declared in this registry.",),
            notes=None,
            declaration_source=self.name,
            declaration_version=self.version,
        )

    def startup_report(self) -> tuple[dict[str, Any], ...]:
        return tuple(record.to_report_dict() for record in self.records)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "records": [record.to_dict() for record in self.records],
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> CapabilityRegistry:
        _validate_mapping_fields(payload, _REGISTRY_FIELDS, "capability registry")
        records_payload = payload["records"]
        if not isinstance(records_payload, list):
            raise TypeError("serialized records must be a list")
        return cls(
            name=payload["name"],
            version=payload["version"],
            records=tuple(
                CapabilityRecord.from_dict(record) for record in records_payload
            ),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> CapabilityRegistry:
        return cls.from_dict(_decode_json_object(payload, "capability registry"))


def _normalize_token(value: Any, field_name: str) -> str:
    normalized = _normalize_text(value, field_name).casefold()
    if not _TOKEN_PATTERN.fullmatch(normalized):
        raise ValueError(
            f"{field_name} must contain only ASCII letters, digits, '.', '_', or '-'"
        )
    return normalized


def _normalize_source(value: Any, field_name: str) -> str:
    normalized = _normalize_text(value, field_name).casefold()
    if not _SOURCE_PATTERN.fullmatch(normalized):
        raise ValueError(f"{field_name} contains invalid identifier characters")
    return normalized


def _normalize_note(value: Any, field_name: str) -> str:
    return _normalize_text(value, field_name)


def _normalize_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = unicodedata.normalize("NFC", value.strip())
    if not normalized:
        raise ValueError(f"{field_name} must be non-empty")
    return normalized


def _require_schema_version(value: Any, label: str) -> None:
    if value != CAPABILITY_SCHEMA_VERSION:
        raise ValueError(
            f"schema_version must be {CAPABILITY_SCHEMA_VERSION!r} for {label}"
        )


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
