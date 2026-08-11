"""Phase-0B resource and venue degraded-mode contracts."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum, IntEnum


class ResourceMeasurement(str, Enum):
    WEBSOCKET_MESSAGE_RATE = "websocket-message-rate"
    ORDER_BOOK_DEPTH = "order-book-depth"
    CPU = "cpu"
    MEMORY = "memory"
    NETWORK = "network"
    HOT_STORAGE_GROWTH = "hot-storage-growth"
    WARM_STORAGE_GROWTH = "warm-storage-growth"
    ARCHIVE_STORAGE_GROWTH = "archive-storage-growth"
    RETENTION_REPLAY_COST = "retention-replay-cost"


@dataclass(frozen=True, slots=True)
class ResourceEnvelope:
    active_universe_size: int
    buffer_first_rank: int
    buffer_last_rank: int
    analyzed_capacity: int
    required_measurements: tuple[ResourceMeasurement, ...]

    def __post_init__(self) -> None:
        for field_name in (
            "active_universe_size",
            "buffer_first_rank",
            "buffer_last_rank",
            "analyzed_capacity",
        ):
            _validate_positive_int(getattr(self, field_name), field_name)
        if self.buffer_first_rank != self.active_universe_size + 1:
            raise ValueError("buffer must start immediately after active universe")
        if self.buffer_last_rank < self.buffer_first_rank:
            raise ValueError("buffer_last_rank cannot precede buffer_first_rank")
        if self.analyzed_capacity < self.buffer_last_rank:
            raise ValueError("analyzed_capacity must include the full buffer")
        if not self.required_measurements:
            raise ValueError("required_measurements cannot be empty")
        if any(
            not isinstance(item, ResourceMeasurement)
            for item in self.required_measurements
        ):
            raise TypeError("required_measurements must contain ResourceMeasurement")
        canonical = tuple(
            sorted(set(self.required_measurements), key=lambda item: item.value)
        )
        object.__setattr__(self, "required_measurements", canonical)


class VenueDegradedMode(IntEnum):
    NORMAL = 0
    DEGRADED = 1
    SUPPRESS_CROSS_VENUE = 2
    NO_TRADE = 3


class VenueModeReason(str, Enum):
    COVERAGE_REDUCED = "coverage-reduced"
    CROSS_VENUE_COVERAGE_FLOOR_BREACHED = (
        "cross-venue-coverage-floor-breached"
    )
    CRITICAL_COVERAGE_FLOOR_BREACHED = "critical-coverage-floor-breached"
    REFERENCE_VENUE_UNAVAILABLE = "reference-venue-unavailable"
    NO_HEALTHY_REFERENCE = "no-healthy-reference"
    UNRESOLVED_DISAGREEMENT = "unresolved-disagreement"
    CRITICAL_INTEGRITY_FAILURE = "critical-integrity-failure"
    MULTIPLE_CRITICAL_FEEDS_UNAVAILABLE = (
        "multiple-critical-feeds-unavailable"
    )


@dataclass(frozen=True, slots=True)
class VenueModePolicy:
    normal_coverage_threshold: float
    cross_venue_coverage_floor: float
    no_trade_coverage_floor: float

    def __post_init__(self) -> None:
        for field_name in (
            "normal_coverage_threshold",
            "cross_venue_coverage_floor",
            "no_trade_coverage_floor",
        ):
            _validate_score(getattr(self, field_name), field_name)
        if not (
            self.no_trade_coverage_floor
            < self.cross_venue_coverage_floor
            < self.normal_coverage_threshold
        ):
            raise ValueError(
                "coverage thresholds must satisfy no_trade < cross_venue < normal"
            )


@dataclass(frozen=True, slots=True)
class VenueModeInput:
    eligible_notional_coverage: float
    healthy_reference_venues: int
    expected_reference_venues: int
    unresolved_cross_venue_disagreement: bool = False
    critical_integrity_failure: bool = False
    multiple_critical_feeds_unavailable: bool = False

    def __post_init__(self) -> None:
        _validate_score(
            self.eligible_notional_coverage,
            "eligible_notional_coverage",
        )
        _validate_non_negative_int(
            self.healthy_reference_venues,
            "healthy_reference_venues",
        )
        _validate_positive_int(
            self.expected_reference_venues,
            "expected_reference_venues",
        )
        if self.healthy_reference_venues > self.expected_reference_venues:
            raise ValueError(
                "healthy_reference_venues cannot exceed expected_reference_venues"
            )
        for field_name in (
            "unresolved_cross_venue_disagreement",
            "critical_integrity_failure",
            "multiple_critical_feeds_unavailable",
        ):
            if not isinstance(getattr(self, field_name), bool):
                raise TypeError(f"{field_name} must be a boolean")


@dataclass(frozen=True, slots=True)
class VenueModeAssessment:
    mode: VenueDegradedMode
    reasons: tuple[VenueModeReason, ...]


def assess_venue_mode(
    inputs: VenueModeInput,
    policy: VenueModePolicy,
) -> VenueModeAssessment:
    if not isinstance(inputs, VenueModeInput):
        raise TypeError("inputs must be VenueModeInput")
    if not isinstance(policy, VenueModePolicy):
        raise TypeError("policy must be VenueModePolicy")

    reasons: list[VenueModeReason] = []
    if inputs.critical_integrity_failure:
        reasons.append(VenueModeReason.CRITICAL_INTEGRITY_FAILURE)
    if inputs.multiple_critical_feeds_unavailable:
        reasons.append(VenueModeReason.MULTIPLE_CRITICAL_FEEDS_UNAVAILABLE)
    if inputs.healthy_reference_venues == 0:
        reasons.append(VenueModeReason.NO_HEALTHY_REFERENCE)
    if inputs.eligible_notional_coverage < policy.no_trade_coverage_floor:
        reasons.append(VenueModeReason.CRITICAL_COVERAGE_FLOOR_BREACHED)
    if reasons:
        return VenueModeAssessment(VenueDegradedMode.NO_TRADE, tuple(reasons))

    if inputs.unresolved_cross_venue_disagreement:
        reasons.append(VenueModeReason.UNRESOLVED_DISAGREEMENT)
    if inputs.eligible_notional_coverage < policy.cross_venue_coverage_floor:
        reasons.append(VenueModeReason.CROSS_VENUE_COVERAGE_FLOOR_BREACHED)
    if reasons:
        return VenueModeAssessment(
            VenueDegradedMode.SUPPRESS_CROSS_VENUE,
            tuple(reasons),
        )

    if inputs.eligible_notional_coverage < policy.normal_coverage_threshold:
        reasons.append(VenueModeReason.COVERAGE_REDUCED)
    if inputs.healthy_reference_venues < inputs.expected_reference_venues:
        reasons.append(VenueModeReason.REFERENCE_VENUE_UNAVAILABLE)
    if reasons:
        return VenueModeAssessment(VenueDegradedMode.DEGRADED, tuple(reasons))

    return VenueModeAssessment(VenueDegradedMode.NORMAL, ())


class VenueModeTracker:
    """Apply worsening immediately and require persistent recovery."""

    def __init__(self, policy: VenueModePolicy, recovery_observations: int):
        if not isinstance(policy, VenueModePolicy):
            raise TypeError("policy must be VenueModePolicy")
        _validate_positive_int(recovery_observations, "recovery_observations")
        self.policy = policy
        self.recovery_observations = recovery_observations
        self._mode: VenueDegradedMode | None = None
        self._recovery_target: VenueDegradedMode | None = None
        self._recovery_count = 0

    @property
    def mode(self) -> VenueDegradedMode | None:
        return self._mode

    def update(self, inputs: VenueModeInput) -> VenueModeAssessment:
        target = assess_venue_mode(inputs, self.policy)
        if self._mode is None or target.mode >= self._mode:
            self._mode = target.mode
            self._clear_recovery()
            return target

        if target.mode is not self._recovery_target:
            self._recovery_target = target.mode
            self._recovery_count = 1
        else:
            self._recovery_count += 1

        if self._recovery_count >= self.recovery_observations:
            self._mode = target.mode
            self._clear_recovery()
            return target
        return VenueModeAssessment(self._mode, target.reasons)

    def _clear_recovery(self) -> None:
        self._recovery_target = None
        self._recovery_count = 0


def _validate_positive_int(value: int, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer")
    if value <= 0:
        raise ValueError(f"{field_name} must be positive")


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


DEFAULT_RESOURCE_ENVELOPE = ResourceEnvelope(
    active_universe_size=50,
    buffer_first_rank=51,
    buffer_last_rank=75,
    analyzed_capacity=100,
    required_measurements=tuple(ResourceMeasurement),
)
