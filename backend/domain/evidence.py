"""Canonical Phase-0 evidence contract.

This module is deliberately transport-neutral and side-effect free. It owns
only the typed evidence status, envelope validation, and wire serialization.
"""

from __future__ import annotations

import copy
import json
import math
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Mapping

from backend.domain.temporal import (
    canonical_utc as _canonical_utc,
    parse_timestamp as _parse_timestamp,
    serialize_timestamp as _serialize_timestamp,
)


EVIDENCE_SCHEMA_VERSION = "1.0"


class EvidenceStatus(str, Enum):
    """Canonical data-validity states used on storage and transport wires."""

    FRESH = "fresh"
    LATE = "late"
    STALE = "stale"
    MISSING = "missing"
    UNSUPPORTED = "unsupported"
    QUARANTINED = "quarantined"


_OBSERVED_STATUSES = frozenset(
    {
        EvidenceStatus.FRESH,
        EvidenceStatus.LATE,
        EvidenceStatus.STALE,
    }
)
_NO_VALUE_STATUSES = frozenset(
    {
        EvidenceStatus.MISSING,
        EvidenceStatus.UNSUPPORTED,
    }
)
_TIMESTAMP_FIELDS = (
    "event_time",
    "available_at",
    "received_at",
)
_SERIALIZED_FIELDS = frozenset(
    {
        "value",
        "event_time",
        "available_at",
        "received_at",
        "source",
        "venue",
        "source_count",
        "freshness_ms",
        "quality_score",
        "coverage_score",
        "status",
        "schema_version",
    }
)


@dataclass(frozen=True, slots=True)
class EvidenceEnvelope:
    """One normalized piece of source evidence with explicit provenance.

    Temporal ordering and as-of eligibility are intentionally outside this
    S3 contract. Present timestamps are canonicalized to timezone-aware UTC so
    a later temporal engine can enforce ``available_at <= as_of`` safely.
    """

    value: Any | None
    event_time: datetime | None
    available_at: datetime | None
    received_at: datetime | None
    source: str
    venue: str | None
    source_count: int
    freshness_ms: int | None
    quality_score: float | None
    coverage_score: float | None
    status: EvidenceStatus
    schema_version: str = EVIDENCE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.status, EvidenceStatus):
            raise TypeError("status must be an EvidenceStatus")

        if self.schema_version != EVIDENCE_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{EVIDENCE_SCHEMA_VERSION!r} for this EvidenceEnvelope"
            )

        self._validate_identity()
        self._validate_counts_and_scores()
        self._validate_value_semantics()

        for field_name in _TIMESTAMP_FIELDS:
            timestamp = getattr(self, field_name)
            object.__setattr__(
                self,
                field_name,
                _canonical_utc(timestamp, field_name),
            )

        _validate_json_value(self.value, "value")

    @property
    def knowledge_time(self) -> datetime | None:
        """Blueprint terminology alias for ``available_at``."""

        return self.available_at

    def to_dict(self) -> dict[str, Any]:
        """Return the canonical storage/API/Redis projection."""

        return {
            "value": copy.deepcopy(self.value),
            "event_time": _serialize_timestamp(self.event_time),
            "available_at": _serialize_timestamp(self.available_at),
            "received_at": _serialize_timestamp(self.received_at),
            "source": self.source,
            "venue": self.venue,
            "source_count": self.source_count,
            "freshness_ms": self.freshness_ms,
            "quality_score": self.quality_score,
            "coverage_score": self.coverage_score,
            "status": self.status.value,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        """Return deterministic compact JSON with stable key ordering."""

        return json.dumps(
            self.to_dict(),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> EvidenceEnvelope:
        """Reconstruct and validate an envelope from its canonical mapping."""

        if not isinstance(payload, Mapping):
            raise TypeError("payload must be a mapping")

        payload_fields = set(payload)
        missing_fields = _SERIALIZED_FIELDS - payload_fields
        unknown_fields = payload_fields - _SERIALIZED_FIELDS

        if missing_fields:
            raise ValueError(
                "payload is missing fields: "
                + ", ".join(sorted(missing_fields))
            )
        if unknown_fields:
            raise ValueError(
                "payload has unknown fields: "
                + ", ".join(sorted(str(field) for field in unknown_fields))
            )

        try:
            status = EvidenceStatus(payload["status"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid evidence status") from error

        return cls(
            value=copy.deepcopy(payload["value"]),
            event_time=_parse_timestamp(payload["event_time"], "event_time"),
            available_at=_parse_timestamp(
                payload["available_at"],
                "available_at",
            ),
            received_at=_parse_timestamp(
                payload["received_at"],
                "received_at",
            ),
            source=payload["source"],
            venue=payload["venue"],
            source_count=payload["source_count"],
            freshness_ms=payload["freshness_ms"],
            quality_score=payload["quality_score"],
            coverage_score=payload["coverage_score"],
            status=status,
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> EvidenceEnvelope:
        """Reconstruct and validate an envelope from canonical JSON."""

        if not isinstance(payload, str):
            raise TypeError("payload must be a JSON string")

        decoded = json.loads(payload)
        if not isinstance(decoded, dict):
            raise ValueError("evidence JSON must contain an object")
        return cls.from_dict(decoded)

    def _validate_identity(self) -> None:
        if not isinstance(self.source, str) or not self.source.strip():
            raise ValueError("source must be a non-empty string")
        if self.venue is not None and (
            not isinstance(self.venue, str) or not self.venue.strip()
        ):
            raise ValueError("venue must be null or a non-empty string")

    def _validate_counts_and_scores(self) -> None:
        if isinstance(self.source_count, bool) or not isinstance(
            self.source_count,
            int,
        ):
            raise TypeError("source_count must be an integer")
        if self.source_count < 0:
            raise ValueError("source_count must be non-negative")

        if self.freshness_ms is not None:
            if isinstance(self.freshness_ms, bool) or not isinstance(
                self.freshness_ms,
                int,
            ):
                raise TypeError("freshness_ms must be null or an integer")
            if self.freshness_ms < 0:
                raise ValueError("freshness_ms must be non-negative")

        for field_name in ("quality_score", "coverage_score"):
            value = getattr(self, field_name)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f"{field_name} must be null or numeric")
            normalized = float(value)
            if not math.isfinite(normalized) or not 0.0 <= normalized <= 1.0:
                raise ValueError(f"{field_name} must be between 0.0 and 1.0")
            object.__setattr__(self, field_name, normalized)

    def _validate_value_semantics(self) -> None:
        if self.status in _NO_VALUE_STATUSES and self.value is not None:
            raise ValueError(
                f"{self.status.value} evidence must not contain an observed value"
            )
        if self.status in _OBSERVED_STATUSES and self.value is None:
            raise ValueError(
                f"{self.status.value} evidence must contain an observed value"
            )
def _validate_json_value(value: Any, path: str) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path} must not contain NaN or infinity")
        return
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json_value(item, f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"{path} object keys must be strings")
            _validate_json_value(item, f"{path}.{key}")
        return
    raise TypeError(f"{path} must be JSON-serializable")
