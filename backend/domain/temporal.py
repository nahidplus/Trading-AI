"""Canonical temporal-integrity and historical as-of primitives.

The four temporal concepts remain deliberately distinct:

* ``event_time`` describes when a source event occurred.
* ``available_at`` describes when its information became knowable.
* ``received_at`` describes collector arrival and ingestion latency.
* ``as_of`` is the decision or replay boundary being evaluated.

This module supplies temporal facts only. Source-specific ordering, lateness,
freshness, and quality policies belong to adapters and later policy layers.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any


def canonical_utc(
    value: datetime | None,
    field_name: str = "timestamp",
) -> datetime | None:
    """Return an aware datetime in UTC, preserving microsecond precision.

    ``None`` represents an absent optional timestamp. Naive datetimes are never
    interpreted using UTC or the machine-local timezone.
    """

    if value is None:
        return None
    if not isinstance(value, datetime):
        raise TypeError(f"{field_name} must be null or a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def serialize_timestamp(
    value: datetime | None,
    field_name: str = "timestamp",
) -> str | None:
    """Serialize a timestamp as deterministic microsecond ISO-8601 UTC."""

    normalized = canonical_utc(value, field_name)
    if normalized is None:
        return None
    return normalized.isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_timestamp(
    value: Any,
    field_name: str = "timestamp",
) -> datetime | None:
    """Parse and validate the canonical timestamp wire representation."""

    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be null or an ISO-8601 string")

    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as error:
        raise ValueError(
            f"{field_name} must be a valid ISO-8601 timestamp"
        ) from error
    return canonical_utc(parsed, field_name)


def is_knowledge_eligible(
    available_at: datetime | None,
    as_of: datetime,
) -> bool:
    """Return whether evidence was legitimately knowable by ``as_of``.

    Historical eligibility is governed only by ``available_at <= as_of``.
    ``event_time`` and ``received_at`` intentionally are not inputs. An absent
    ``available_at`` is not knowledge-eligible.
    """

    normalized_as_of = _required_utc(as_of, "as_of")
    if available_at is None:
        return False
    normalized_available_at = _required_utc(available_at, "available_at")
    return normalized_available_at <= normalized_as_of


def apply_release_lag(
    release_time: datetime,
    release_lag: timedelta,
) -> datetime:
    """Derive ``available_at`` using an explicit non-negative release lag."""

    normalized_release_time = _required_utc(release_time, "release_time")
    if not isinstance(release_lag, timedelta):
        raise TypeError("release_lag must be a timedelta")
    if release_lag < timedelta(0):
        raise ValueError("release_lag must be non-negative")
    return normalized_release_time + release_lag


def knowledge_age(
    available_at: datetime,
    as_of: datetime,
) -> timedelta:
    """Return signed ``as_of - available_at`` without clamping."""

    normalized_available_at = _required_utc(available_at, "available_at")
    normalized_as_of = _required_utc(as_of, "as_of")
    return normalized_as_of - normalized_available_at


def ingestion_latency(
    available_at: datetime,
    received_at: datetime,
) -> timedelta:
    """Return signed ``received_at - available_at`` without clamping."""

    normalized_available_at = _required_utc(available_at, "available_at")
    normalized_received_at = _required_utc(received_at, "received_at")
    return normalized_received_at - normalized_available_at


def _required_utc(value: datetime | None, field_name: str) -> datetime:
    normalized = canonical_utc(value, field_name)
    if normalized is None:
        raise ValueError(f"{field_name} is required")
    return normalized
