"""Phase-0 source/metric observability contracts."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Protocol, runtime_checkable

from backend.domain.coverage import SourceHealthState
from backend.domain.temporal import canonical_utc


class TelemetryIssueCode(str, Enum):
    OUTAGE = "outage"
    FRESHNESS_MISSING = "freshness-missing"
    FRESHNESS_EXCEEDED = "freshness-exceeded"
    INGESTION_LAG_MISSING = "ingestion-lag-missing"
    INGESTION_LAG_EXCEEDED = "ingestion-lag-exceeded"
    ERRORS_EXCEEDED = "errors-exceeded"
    SEQUENCE_GAPS_EXCEEDED = "sequence-gaps-exceeded"
    QUARANTINE_EXCEEDED = "quarantine-exceeded"
    COVERAGE_MISSING = "coverage-missing"
    COVERAGE_BELOW_MINIMUM = "coverage-below-minimum"


@dataclass(frozen=True, slots=True)
class TelemetryHealthPolicy:
    max_freshness_ms: int
    max_ingestion_lag_ms: int
    max_error_count: int
    max_sequence_gap_count: int
    max_quarantine_count: int
    min_coverage_score: float

    def __post_init__(self) -> None:
        for field_name in (
            "max_freshness_ms",
            "max_ingestion_lag_ms",
            "max_error_count",
            "max_sequence_gap_count",
            "max_quarantine_count",
        ):
            _validate_non_negative_int(getattr(self, field_name), field_name)
        _validate_score(self.min_coverage_score, "min_coverage_score")


@dataclass(frozen=True, slots=True)
class SourceMetricTelemetry:
    source: str
    metric: str
    as_of: datetime
    freshness_ms: int | None
    ingestion_lag_ms: int | None
    error_count: int
    sequence_gap_count: int
    quarantine_count: int
    coverage_score: float | None
    outage: bool = False
    venue: str | None = None

    def __post_init__(self) -> None:
        for field_name in ("source", "metric"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip().casefold())
        if self.venue is not None:
            if not isinstance(self.venue, str) or not self.venue.strip():
                raise ValueError("venue must be null or a non-empty string")
            object.__setattr__(self, "venue", self.venue.strip().casefold())
        object.__setattr__(self, "as_of", canonical_utc(self.as_of, "as_of"))
        for field_name in ("freshness_ms", "ingestion_lag_ms"):
            value = getattr(self, field_name)
            if value is not None:
                _validate_non_negative_int(value, field_name)
        for field_name in (
            "error_count",
            "sequence_gap_count",
            "quarantine_count",
        ):
            _validate_non_negative_int(getattr(self, field_name), field_name)
        if self.coverage_score is not None:
            _validate_score(self.coverage_score, "coverage_score")
        if not isinstance(self.outage, bool):
            raise TypeError("outage must be a boolean")

    @property
    def canonical_key(self) -> str:
        venue = self.venue or "no-venue"
        return f"{self.source}:{venue}:{self.metric}"


@dataclass(frozen=True, slots=True)
class TelemetryIssue:
    code: TelemetryIssueCode
    source_health: SourceHealthState


@dataclass(frozen=True, slots=True)
class TelemetryAssessment:
    source_health: SourceHealthState
    issues: tuple[TelemetryIssue, ...]

    @property
    def issue_codes(self) -> tuple[TelemetryIssueCode, ...]:
        return tuple(issue.code for issue in self.issues)


def assess_telemetry(
    telemetry: SourceMetricTelemetry,
    policy: TelemetryHealthPolicy,
) -> TelemetryAssessment:
    if not isinstance(telemetry, SourceMetricTelemetry):
        raise TypeError("telemetry must be SourceMetricTelemetry")
    if not isinstance(policy, TelemetryHealthPolicy):
        raise TypeError("policy must be TelemetryHealthPolicy")

    issues: list[TelemetryIssue] = []
    if telemetry.outage:
        _append_issue(
            issues,
            TelemetryIssueCode.OUTAGE,
            SourceHealthState.UNAVAILABLE,
        )
    _check_optional_threshold(
        issues,
        telemetry.freshness_ms,
        policy.max_freshness_ms,
        TelemetryIssueCode.FRESHNESS_MISSING,
        TelemetryIssueCode.FRESHNESS_EXCEEDED,
    )
    _check_optional_threshold(
        issues,
        telemetry.ingestion_lag_ms,
        policy.max_ingestion_lag_ms,
        TelemetryIssueCode.INGESTION_LAG_MISSING,
        TelemetryIssueCode.INGESTION_LAG_EXCEEDED,
    )
    if telemetry.error_count > policy.max_error_count:
        _append_issue(
            issues,
            TelemetryIssueCode.ERRORS_EXCEEDED,
            SourceHealthState.UNAVAILABLE,
        )
    if telemetry.sequence_gap_count > policy.max_sequence_gap_count:
        _append_issue(
            issues,
            TelemetryIssueCode.SEQUENCE_GAPS_EXCEEDED,
            SourceHealthState.UNAVAILABLE,
        )
    if telemetry.quarantine_count > policy.max_quarantine_count:
        _append_issue(
            issues,
            TelemetryIssueCode.QUARANTINE_EXCEEDED,
            SourceHealthState.QUARANTINED,
        )
    if telemetry.coverage_score is None:
        _append_issue(
            issues,
            TelemetryIssueCode.COVERAGE_MISSING,
            SourceHealthState.DEGRADED,
        )
    elif telemetry.coverage_score < policy.min_coverage_score:
        _append_issue(
            issues,
            TelemetryIssueCode.COVERAGE_BELOW_MINIMUM,
            SourceHealthState.DEGRADED,
        )

    source_health = max(
        (issue.source_health for issue in issues),
        key=_health_rank,
        default=SourceHealthState.HEALTHY,
    )
    return TelemetryAssessment(source_health, tuple(issues))


@runtime_checkable
class TelemetrySink(Protocol):
    """Side-effect boundary for a future metrics backend."""

    def record(self, telemetry: SourceMetricTelemetry) -> None:
        ...


def _check_optional_threshold(
    issues: list[TelemetryIssue],
    value: int | None,
    maximum: int,
    missing_code: TelemetryIssueCode,
    exceeded_code: TelemetryIssueCode,
) -> None:
    if value is None:
        _append_issue(issues, missing_code, SourceHealthState.DEGRADED)
    elif value > maximum:
        _append_issue(issues, exceeded_code, SourceHealthState.DEGRADED)


def _append_issue(
    issues: list[TelemetryIssue],
    code: TelemetryIssueCode,
    source_health: SourceHealthState,
) -> None:
    issues.append(TelemetryIssue(code, source_health))


def _health_rank(source_health: SourceHealthState) -> int:
    return {
        SourceHealthState.HEALTHY: 0,
        SourceHealthState.DEGRADED: 1,
        SourceHealthState.UNAVAILABLE: 2,
        SourceHealthState.QUARANTINED: 3,
    }[source_health]


def _validate_non_negative_int(value: int, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be non-negative")


def _validate_score(value: float, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{field_name} must be numeric")
    if not math.isfinite(float(value)) or not 0.0 <= float(value) <= 1.0:
        raise ValueError(f"{field_name} must be between 0.0 and 1.0")
