"""Policy layer for clock skew, late arrival, and out-of-order evidence."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, IntEnum

from backend.domain.temporal import (
    canonical_utc,
    ingestion_latency,
    is_knowledge_eligible,
)


class TemporalDisposition(IntEnum):
    ELIGIBLE = 0
    DEGRADED = 1
    REJECT = 2


class TemporalIssueCode(str, Enum):
    FUTURE_KNOWLEDGE = "future-knowledge"
    EVENT_TIME_SKEW_TOLERATED = "event-time-skew-tolerated"
    EVENT_TIME_SKEW_EXCEEDED = "event-time-skew-exceeded"
    INGESTION_LAG_EXCEEDED = "ingestion-lag-exceeded"
    OUT_OF_ORDER_TOLERATED = "out-of-order-tolerated"
    OUT_OF_ORDER_CUTOFF_EXCEEDED = "out-of-order-cutoff-exceeded"


@dataclass(frozen=True, slots=True)
class TemporalIntegrityPolicy:
    max_future_event_skew: timedelta
    max_ingestion_lag: timedelta
    out_of_order_tolerance: timedelta

    def __post_init__(self) -> None:
        for field_name in (
            "max_future_event_skew",
            "max_ingestion_lag",
            "out_of_order_tolerance",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, timedelta):
                raise TypeError(f"{field_name} must be a timedelta")
            if value < timedelta(0):
                raise ValueError(f"{field_name} must be non-negative")


@dataclass(frozen=True, slots=True)
class TemporalObservation:
    event_time: datetime
    available_at: datetime
    received_at: datetime

    def __post_init__(self) -> None:
        for field_name in ("event_time", "available_at", "received_at"):
            canonical = canonical_utc(getattr(self, field_name), field_name)
            if canonical is None:
                raise ValueError(f"{field_name} is required")
            object.__setattr__(self, field_name, canonical)


@dataclass(frozen=True, slots=True)
class TemporalIntegrityIssue:
    code: TemporalIssueCode
    disposition: TemporalDisposition


@dataclass(frozen=True, slots=True)
class TemporalIntegrityResult:
    disposition: TemporalDisposition
    issues: tuple[TemporalIntegrityIssue, ...]

    @property
    def can_use(self) -> bool:
        return self.disposition is not TemporalDisposition.REJECT

    @property
    def issue_codes(self) -> tuple[TemporalIssueCode, ...]:
        return tuple(issue.code for issue in self.issues)


def evaluate_temporal_integrity(
    observation: TemporalObservation,
    *,
    as_of: datetime,
    policy: TemporalIntegrityPolicy,
    event_time_watermark: datetime | None = None,
) -> TemporalIntegrityResult:
    if not isinstance(observation, TemporalObservation):
        raise TypeError("observation must be TemporalObservation")
    if not isinstance(policy, TemporalIntegrityPolicy):
        raise TypeError("policy must be TemporalIntegrityPolicy")
    canonical_as_of = canonical_utc(as_of, "as_of")
    if canonical_as_of is None:
        raise ValueError("as_of is required")
    watermark = canonical_utc(event_time_watermark, "event_time_watermark")

    issues: list[TemporalIntegrityIssue] = []
    if not is_knowledge_eligible(observation.available_at, canonical_as_of):
        _append_issue(
            issues,
            TemporalIssueCode.FUTURE_KNOWLEDGE,
            TemporalDisposition.REJECT,
        )

    future_event_skew = observation.event_time - canonical_as_of
    if future_event_skew > policy.max_future_event_skew:
        _append_issue(
            issues,
            TemporalIssueCode.EVENT_TIME_SKEW_EXCEEDED,
            TemporalDisposition.REJECT,
        )
    elif future_event_skew > timedelta(0):
        _append_issue(
            issues,
            TemporalIssueCode.EVENT_TIME_SKEW_TOLERATED,
            TemporalDisposition.DEGRADED,
        )

    if (
        ingestion_latency(observation.available_at, observation.received_at)
        > policy.max_ingestion_lag
    ):
        _append_issue(
            issues,
            TemporalIssueCode.INGESTION_LAG_EXCEEDED,
            TemporalDisposition.DEGRADED,
        )

    if watermark is not None and observation.event_time < watermark:
        out_of_order_by = watermark - observation.event_time
        if out_of_order_by > policy.out_of_order_tolerance:
            _append_issue(
                issues,
                TemporalIssueCode.OUT_OF_ORDER_CUTOFF_EXCEEDED,
                TemporalDisposition.REJECT,
            )
        else:
            _append_issue(
                issues,
                TemporalIssueCode.OUT_OF_ORDER_TOLERATED,
                TemporalDisposition.DEGRADED,
            )

    disposition = max(
        (issue.disposition for issue in issues),
        default=TemporalDisposition.ELIGIBLE,
    )
    return TemporalIntegrityResult(disposition, tuple(issues))


def _append_issue(
    issues: list[TemporalIntegrityIssue],
    code: TemporalIssueCode,
    disposition: TemporalDisposition,
) -> None:
    issues.append(TemporalIntegrityIssue(code, disposition))
