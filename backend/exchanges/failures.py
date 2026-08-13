"""Venue-neutral, closed failure contracts for STEP-1C adapters."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Mapping

from backend.domain.coverage import SourceHealthState
from backend.domain.temporal import canonical_utc, parse_timestamp, serialize_timestamp
from backend.exchanges.safety import sanitize_text


FAILURE_SCHEMA_VERSION = "1.0"


class FailureCategory(str, Enum):
    CAPABILITY_UNAVAILABLE = "capability_unavailable"
    AUTHENTICATION_FAILED = "authentication_failed"
    RATE_LIMITED = "rate_limited"
    TIMEOUT = "timeout"
    TRANSPORT_FAILURE = "transport_failure"
    VENUE_UNAVAILABLE = "venue_unavailable"
    INVALID_RESPONSE = "invalid_response"
    SCHEMA_MISMATCH = "schema_mismatch"
    SEMANTICALLY_UNSUPPORTED = "semantically_unsupported"
    STALE_RESPONSE = "stale_response"
    CANCELLED = "cancelled"
    INTERNAL_ADAPTER_ERROR = "internal_adapter_error"


_NON_RETRYABLE = frozenset(
    {
        FailureCategory.CAPABILITY_UNAVAILABLE,
        FailureCategory.AUTHENTICATION_FAILED,
        FailureCategory.INVALID_RESPONSE,
        FailureCategory.SCHEMA_MISMATCH,
        FailureCategory.SEMANTICALLY_UNSUPPORTED,
        FailureCategory.STALE_RESPONSE,
        FailureCategory.CANCELLED,
        FailureCategory.INTERNAL_ADAPTER_ERROR,
    }
)
_DEFAULT_RETRYABLE = frozenset(
    {
        FailureCategory.RATE_LIMITED,
        FailureCategory.TIMEOUT,
        FailureCategory.TRANSPORT_FAILURE,
        FailureCategory.VENUE_UNAVAILABLE,
    }
)


def _timestamp(value: datetime | None, field_name: str) -> datetime | None:
    return canonical_utc(value, field_name)


def _duration(value: timedelta | None, field_name: str) -> timedelta | None:
    if value is None:
        return None
    if not isinstance(value, timedelta) or value < timedelta(0):
        raise ValueError(f"{field_name} must be a non-negative timedelta or null")
    return value


@dataclass(frozen=True, slots=True)
class AdapterFailure:
    """A public adapter failure; free-form exceptions stay behind this boundary."""

    category: FailureCategory
    venue: str
    logical_operation: str
    retryable: bool
    attempt_count: int = 1
    first_attempt_at: datetime | None = None
    final_attempt_at: datetime | None = None
    status_code: int | None = None
    code: str | None = None
    retry_after: timedelta | None = None
    parser_version: str | None = None
    schema_version: str | None = None
    correlation_id: str = ""
    sanitized_message: str = ""
    source_health_impact: SourceHealthState = SourceHealthState.UNAVAILABLE
    failure_schema_version: str = FAILURE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.category, FailureCategory):
            raise TypeError("category must be a FailureCategory")
        for name in ("venue", "logical_operation", "correlation_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text")
            object.__setattr__(self, name, value.strip().casefold() if name != "correlation_id" else value.strip())
        if not isinstance(self.retryable, bool):
            raise TypeError("retryable must be boolean")
        if isinstance(self.attempt_count, bool) or not isinstance(self.attempt_count, int) or self.attempt_count < 1:
            raise ValueError("attempt_count must be a positive integer")
        if self.category in _NON_RETRYABLE and self.retryable:
            raise ValueError(f"{self.category.value} cannot be retryable")
        object.__setattr__(self, "first_attempt_at", _timestamp(self.first_attempt_at, "first_attempt_at"))
        object.__setattr__(self, "final_attempt_at", _timestamp(self.final_attempt_at, "final_attempt_at"))
        if self.first_attempt_at and self.final_attempt_at and self.final_attempt_at < self.first_attempt_at:
            raise ValueError("final_attempt_at cannot precede first_attempt_at")
        if self.status_code is not None and (isinstance(self.status_code, bool) or not isinstance(self.status_code, int) or self.status_code < 0):
            raise ValueError("status_code must be null or a non-negative integer")
        if self.code is not None and (not isinstance(self.code, str) or not self.code.strip()):
            raise ValueError("code must be null or non-empty text")
        object.__setattr__(self, "retry_after", _duration(self.retry_after, "retry_after"))
        for name in ("parser_version", "schema_version"):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"{name} must be null or non-empty text")
                object.__setattr__(self, name, value.strip())
        if not isinstance(self.sanitized_message, str):
            raise TypeError("sanitized_message must be text")
        object.__setattr__(self, "sanitized_message", sanitize_text(self.sanitized_message).strip())
        if not isinstance(self.source_health_impact, SourceHealthState):
            raise TypeError("source_health_impact must be a SourceHealthState")
        if self.failure_schema_version != FAILURE_SCHEMA_VERSION:
            raise ValueError(f"failure_schema_version must be {FAILURE_SCHEMA_VERSION!r}")

    @classmethod
    def create(
        cls,
        category: FailureCategory,
        *,
        venue: str,
        logical_operation: str,
        attempt_count: int = 1,
        first_attempt_at: datetime | None = None,
        final_attempt_at: datetime | None = None,
        retryable: bool | None = None,
        **kwargs: Any,
    ) -> AdapterFailure:
        if retryable is None:
            retryable = category in _DEFAULT_RETRYABLE
        return cls(
            category=category,
            venue=venue,
            logical_operation=logical_operation,
            retryable=retryable,
            attempt_count=attempt_count,
            first_attempt_at=first_attempt_at,
            final_attempt_at=final_attempt_at,
            **kwargs,
        )

    def with_attempt(
        self,
        attempt_count: int,
        final_attempt_at: datetime | None,
        *,
        first_attempt_at: datetime | None = None,
    ) -> AdapterFailure:
        return AdapterFailure(
            category=self.category,
            venue=self.venue,
            logical_operation=self.logical_operation,
            retryable=self.retryable,
            attempt_count=attempt_count,
            first_attempt_at=self.first_attempt_at if first_attempt_at is None else first_attempt_at,
            final_attempt_at=final_attempt_at,
            status_code=self.status_code,
            code=self.code,
            retry_after=self.retry_after,
            parser_version=self.parser_version,
            schema_version=self.schema_version,
            correlation_id=self.correlation_id,
            sanitized_message=self.sanitized_message,
            source_health_impact=self.source_health_impact,
            failure_schema_version=self.failure_schema_version,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "category": self.category.value,
            "venue": self.venue,
            "logical_operation": self.logical_operation,
            "retryable": self.retryable,
            "attempt_count": self.attempt_count,
            "first_attempt_at": serialize_timestamp(self.first_attempt_at),
            "final_attempt_at": serialize_timestamp(self.final_attempt_at),
            "status_code": self.status_code,
            "code": self.code,
            "retry_after_seconds": None if self.retry_after is None else self.retry_after.total_seconds(),
            "parser_version": self.parser_version,
            "schema_version": self.schema_version,
            "correlation_id": self.correlation_id,
            "sanitized_message": self.sanitized_message,
            "source_health_impact": self.source_health_impact.value,
            "failure_schema_version": self.failure_schema_version,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> AdapterFailure:
        expected = {
            "category", "venue", "logical_operation", "retryable", "attempt_count",
            "first_attempt_at", "final_attempt_at", "status_code", "code",
            "retry_after_seconds", "parser_version", "schema_version", "correlation_id",
            "sanitized_message", "source_health_impact", "failure_schema_version",
        }
        if set(payload) != expected:
            raise ValueError("adapter failure payload fields do not match schema")
        retry_after = payload["retry_after_seconds"]
        if retry_after is not None:
            if isinstance(retry_after, bool) or not isinstance(retry_after, (int, float)):
                raise TypeError("retry_after_seconds must be numeric or null")
            retry_after = timedelta(seconds=retry_after)
        return cls(
            category=FailureCategory(payload["category"]),
            venue=payload["venue"],
            logical_operation=payload["logical_operation"],
            retryable=payload["retryable"],
            attempt_count=payload["attempt_count"],
            first_attempt_at=parse_timestamp(payload["first_attempt_at"], "first_attempt_at"),
            final_attempt_at=parse_timestamp(payload["final_attempt_at"], "final_attempt_at"),
            status_code=payload["status_code"],
            code=payload["code"],
            retry_after=retry_after,
            parser_version=payload["parser_version"],
            schema_version=payload["schema_version"],
            correlation_id=payload["correlation_id"],
            sanitized_message=payload["sanitized_message"],
            source_health_impact=SourceHealthState(payload["source_health_impact"]),
            failure_schema_version=payload["failure_schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> AdapterFailure:
        decoded = json.loads(payload)
        if not isinstance(decoded, dict):
            raise ValueError("adapter failure JSON must contain an object")
        return cls.from_dict(decoded)


RETRYABLE_FAILURE_CATEGORIES = _DEFAULT_RETRYABLE
NON_RETRYABLE_FAILURE_CATEGORIES = _NON_RETRYABLE
