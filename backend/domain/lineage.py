"""Canonical lineage references, provenance, and universe snapshots."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Mapping
from urllib.parse import quote

from backend.domain.instrument import InstrumentIdentity
from backend.domain.temporal import (
    canonical_utc,
    parse_timestamp,
    serialize_timestamp,
)


LINEAGE_SCHEMA_VERSION = "1.0"
LINEAGE_ID_STRATEGY = "caller_supplied_v1"


class RecordKind(str, Enum):
    """Stable layers in the durable provenance chain."""

    RAW = "raw"
    NORMALIZED = "normalized"
    FEATURE = "feature"
    SIGNAL = "signal"
    OUTCOME = "outcome"
    UNIVERSE_SNAPSHOT = "universe_snapshot"


class UniverseMembershipState(str, Enum):
    """Point-in-time universe membership class."""

    ACTIVE = "active"
    BUFFER = "buffer"


_MACHINE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._:/-]*$")
_VENUE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
_REFERENCE_FIELDS = frozenset(
    {
        "record_kind",
        "record_id",
        "record_schema_version",
        "id_strategy",
        "lineage_schema_version",
    }
)
_TRANSFORMATION_FIELDS = frozenset({"name", "version"})
_LINEAGE_RECORD_FIELDS = frozenset(
    {
        "reference",
        "transformation",
        "parents",
        "instrument",
        "source",
        "venue",
        "schema_version",
    }
)
_MEMBERSHIP_FIELDS = frozenset({"instrument", "state", "rank"})
_SNAPSHOT_FIELDS = frozenset(
    {
        "reference",
        "universe_name",
        "universe_version",
        "effective_at",
        "available_at",
        "memberships",
        "schema_version",
    }
)


@dataclass(frozen=True, slots=True)
class LineageReference:
    """Persistence-safe caller-supplied identity for one immutable record."""

    record_kind: RecordKind
    record_id: str
    record_schema_version: str
    id_strategy: str = LINEAGE_ID_STRATEGY
    lineage_schema_version: str = LINEAGE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.record_kind, RecordKind):
            raise TypeError("record_kind must be a RecordKind")
        if self.id_strategy != LINEAGE_ID_STRATEGY:
            raise ValueError(f"id_strategy must be {LINEAGE_ID_STRATEGY!r}")
        _require_schema_version(
            self.lineage_schema_version,
            "LineageReference",
        )
        object.__setattr__(
            self,
            "record_id",
            _normalize_machine_id(self.record_id, "record_id"),
        )
        object.__setattr__(
            self,
            "record_schema_version",
            _normalize_machine_id(
                self.record_schema_version,
                "record_schema_version",
            ),
        )

    @property
    def canonical_id(self) -> str:
        encoded_version = quote(self.record_schema_version, safe="")
        encoded_record_id = quote(self.record_id, safe="")
        return ":".join(
            (
                "record",
                self.record_kind.value,
                encoded_version,
                encoded_record_id,
            )
        )

    def to_dict(self) -> dict[str, str]:
        return {
            "record_kind": self.record_kind.value,
            "record_id": self.record_id,
            "record_schema_version": self.record_schema_version,
            "id_strategy": self.id_strategy,
            "lineage_schema_version": self.lineage_schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> LineageReference:
        _validate_mapping_fields(payload, _REFERENCE_FIELDS, "lineage reference")
        try:
            record_kind = RecordKind(payload["record_kind"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid record kind") from error
        return cls(
            record_kind=record_kind,
            record_id=payload["record_id"],
            record_schema_version=payload["record_schema_version"],
            id_strategy=payload["id_strategy"],
            lineage_schema_version=payload["lineage_schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> LineageReference:
        return cls.from_dict(_decode_json_object(payload, "lineage reference"))


@dataclass(frozen=True, slots=True)
class TransformationProvenance:
    """Versioned transformation that produced a lineage record."""

    name: str
    version: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "name",
            _normalize_machine_id(self.name, "transformation name"),
        )
        object.__setattr__(
            self,
            "version",
            _normalize_machine_id(self.version, "transformation version"),
        )

    def to_dict(self) -> dict[str, str]:
        return {"name": self.name, "version": self.version}

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> TransformationProvenance:
        _validate_mapping_fields(payload, _TRANSFORMATION_FIELDS, "transformation")
        return cls(name=payload["name"], version=payload["version"])


@dataclass(frozen=True, slots=True)
class LineageRecord:
    """One immutable record's transformation and upstream references."""

    reference: LineageReference
    transformation: TransformationProvenance
    parents: tuple[LineageReference, ...]
    instrument: InstrumentIdentity | None = None
    source: str | None = None
    venue: str | None = None
    schema_version: str = LINEAGE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        if not isinstance(self.transformation, TransformationProvenance):
            raise TypeError("transformation must be a TransformationProvenance")
        if not isinstance(self.parents, tuple):
            raise TypeError("parents must be a tuple")
        if not all(isinstance(parent, LineageReference) for parent in self.parents):
            raise TypeError("parents must contain only LineageReference values")
        _require_schema_version(self.schema_version, "LineageRecord")

        ordered_parents = tuple(
            sorted(self.parents, key=lambda parent: parent.canonical_id)
        )
        if len(set(ordered_parents)) != len(ordered_parents):
            raise ValueError("parents must not contain duplicates")
        if self.reference in ordered_parents:
            raise ValueError("a lineage record cannot reference itself as a parent")
        if self.reference.record_kind is RecordKind.RAW:
            if ordered_parents:
                raise ValueError("raw lineage records must not have parents")
        elif not ordered_parents and not (
            self.reference.record_kind is RecordKind.UNIVERSE_SNAPSHOT
            and self.transformation.name == "canonical-universe.selection"
        ):
            raise ValueError("derived lineage records require at least one parent")

        if self.instrument is not None and not isinstance(
            self.instrument,
            InstrumentIdentity,
        ):
            raise TypeError("instrument must be null or an InstrumentIdentity")
        source = (
            _normalize_machine_id(self.source, "source")
            if self.source is not None
            else None
        )
        venue = (
            _normalize_venue(self.venue)
            if self.venue is not None
            else None
        )
        if self.instrument is not None and venue is not None:
            if self.instrument.venue != venue:
                raise ValueError("venue must match the instrument venue")

        object.__setattr__(self, "parents", ordered_parents)
        object.__setattr__(self, "source", source)
        object.__setattr__(self, "venue", venue)

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference": self.reference.to_dict(),
            "transformation": self.transformation.to_dict(),
            "parents": [parent.to_dict() for parent in self.parents],
            "instrument": (
                self.instrument.to_dict() if self.instrument is not None else None
            ),
            "source": self.source,
            "venue": self.venue,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> LineageRecord:
        _validate_mapping_fields(payload, _LINEAGE_RECORD_FIELDS, "lineage record")
        parents_payload = payload["parents"]
        if not isinstance(parents_payload, list):
            raise TypeError("serialized parents must be a list")
        instrument_payload = payload["instrument"]
        instrument = (
            None
            if instrument_payload is None
            else InstrumentIdentity.from_dict(instrument_payload)
        )
        return cls(
            reference=LineageReference.from_dict(payload["reference"]),
            transformation=TransformationProvenance.from_dict(
                payload["transformation"]
            ),
            parents=tuple(
                LineageReference.from_dict(parent) for parent in parents_payload
            ),
            instrument=instrument,
            source=payload["source"],
            venue=payload["venue"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> LineageRecord:
        return cls.from_dict(_decode_json_object(payload, "lineage record"))


@dataclass(frozen=True, slots=True)
class UniverseMembership:
    """One ranked instrument membership in a point-in-time snapshot."""

    instrument: InstrumentIdentity
    state: UniverseMembershipState
    rank: int

    def __post_init__(self) -> None:
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        if not isinstance(self.state, UniverseMembershipState):
            raise TypeError("state must be a UniverseMembershipState")
        if isinstance(self.rank, bool) or not isinstance(self.rank, int):
            raise TypeError("rank must be an integer")
        if self.rank <= 0:
            raise ValueError("rank must be positive")

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument": self.instrument.to_dict(),
            "state": self.state.value,
            "rank": self.rank,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseMembership:
        _validate_mapping_fields(payload, _MEMBERSHIP_FIELDS, "universe membership")
        try:
            state = UniverseMembershipState(payload["state"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid membership state") from error
        return cls(
            instrument=InstrumentIdentity.from_dict(payload["instrument"]),
            state=state,
            rank=payload["rank"],
        )


@dataclass(frozen=True, slots=True)
class UniverseSnapshot:
    """Versioned active/buffer membership known at one historical boundary."""

    reference: LineageReference
    universe_name: str
    universe_version: str
    effective_at: datetime
    available_at: datetime
    memberships: tuple[UniverseMembership, ...]
    schema_version: str = LINEAGE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        if self.reference.record_kind is not RecordKind.UNIVERSE_SNAPSHOT:
            raise ValueError("reference must have universe_snapshot record kind")
        _require_schema_version(self.schema_version, "UniverseSnapshot")
        object.__setattr__(
            self,
            "universe_name",
            _normalize_machine_id(self.universe_name, "universe_name"),
        )
        object.__setattr__(
            self,
            "universe_version",
            _normalize_machine_id(self.universe_version, "universe_version"),
        )
        object.__setattr__(
            self,
            "effective_at",
            _required_utc(self.effective_at, "effective_at"),
        )
        object.__setattr__(
            self,
            "available_at",
            _required_utc(self.available_at, "available_at"),
        )
        if not isinstance(self.memberships, tuple):
            raise TypeError("memberships must be a tuple")
        if not all(
            isinstance(membership, UniverseMembership)
            for membership in self.memberships
        ):
            raise TypeError(
                "memberships must contain only UniverseMembership values"
            )
        ordered = tuple(
            sorted(
                self.memberships,
                key=lambda membership: (
                    membership.rank,
                    membership.instrument.canonical_id,
                ),
            )
        )
        instruments = tuple(membership.instrument for membership in ordered)
        if len(set(instruments)) != len(instruments):
            raise ValueError("memberships must not contain duplicate instruments")
        object.__setattr__(self, "memberships", ordered)

    @property
    def active_instruments(self) -> tuple[InstrumentIdentity, ...]:
        return tuple(
            membership.instrument
            for membership in self.memberships
            if membership.state is UniverseMembershipState.ACTIVE
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference": self.reference.to_dict(),
            "universe_name": self.universe_name,
            "universe_version": self.universe_version,
            "effective_at": serialize_timestamp(self.effective_at, "effective_at"),
            "available_at": serialize_timestamp(self.available_at, "available_at"),
            "memberships": [
                membership.to_dict() for membership in self.memberships
            ],
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> UniverseSnapshot:
        _validate_mapping_fields(payload, _SNAPSHOT_FIELDS, "universe snapshot")
        memberships_payload = payload["memberships"]
        if not isinstance(memberships_payload, list):
            raise TypeError("serialized memberships must be a list")
        return cls(
            reference=LineageReference.from_dict(payload["reference"]),
            universe_name=payload["universe_name"],
            universe_version=payload["universe_version"],
            effective_at=parse_timestamp(payload["effective_at"], "effective_at"),
            available_at=parse_timestamp(payload["available_at"], "available_at"),
            memberships=tuple(
                UniverseMembership.from_dict(membership)
                for membership in memberships_payload
            ),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> UniverseSnapshot:
        return cls.from_dict(_decode_json_object(payload, "universe snapshot"))


def _required_utc(value: Any, field_name: str) -> datetime:
    normalized = canonical_utc(value, field_name)
    if normalized is None:
        raise ValueError(f"{field_name} is required")
    return normalized


def _normalize_machine_id(value: Any, field_name: str) -> str:
    normalized = _normalize_text(value, field_name).casefold()
    if not _MACHINE_ID_PATTERN.fullmatch(normalized):
        raise ValueError(f"{field_name} contains invalid identifier characters")
    return normalized


def _normalize_venue(value: Any) -> str:
    normalized = _normalize_text(value, "venue").casefold()
    if not _VENUE_PATTERN.fullmatch(normalized):
        raise ValueError("venue contains invalid identifier characters")
    return normalized


def _normalize_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = unicodedata.normalize("NFC", value.strip())
    if not normalized:
        raise ValueError(f"{field_name} must be non-empty")
    return normalized


def _require_schema_version(value: Any, label: str) -> None:
    if value != LINEAGE_SCHEMA_VERSION:
        raise ValueError(
            f"schema_version must be {LINEAGE_SCHEMA_VERSION!r} for {label}"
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
