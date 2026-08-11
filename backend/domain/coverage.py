"""Capability-aware source-health and coverage primitives."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum

from backend.domain.capability import SupportState


class SourceHealthState(str, Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNAVAILABLE = "unavailable"
    QUARANTINED = "quarantined"


class CoverageMethod(str, Enum):
    ELIGIBLE_NOTIONAL = "eligible-notional"
    SOURCE_COUNT = "source-count"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class CoverageInput:
    source: str
    support_state: SupportState
    health: SourceHealthState
    observed: bool
    eligible_notional: float | None = None
    observed_notional: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source, str) or not self.source.strip():
            raise ValueError("source must be a non-empty string")
        object.__setattr__(self, "source", self.source.strip().casefold())
        if not isinstance(self.support_state, SupportState):
            raise TypeError("support_state must be a SupportState")
        if not isinstance(self.health, SourceHealthState):
            raise TypeError("health must be a SourceHealthState")
        if not isinstance(self.observed, bool):
            raise TypeError("observed must be a boolean")
        _validate_optional_notional(
            self.eligible_notional,
            "eligible_notional",
        )
        _validate_optional_notional(
            self.observed_notional,
            "observed_notional",
        )

        if self.support_state is not SupportState.SUPPORTED:
            if self.observed or self.observed_notional is not None:
                raise ValueError(
                    "unsupported or unknown source cannot be observed"
                )
            return

        if self.health in {
            SourceHealthState.UNAVAILABLE,
            SourceHealthState.QUARANTINED,
        } and self.observed:
            raise ValueError("unavailable or quarantined source cannot be observed")
        if not self.observed and self.observed_notional is not None:
            raise ValueError("unobserved source cannot have observed_notional")
        if self.observed_notional is not None and self.eligible_notional is None:
            raise ValueError("observed_notional requires eligible_notional")
        if (
            self.observed_notional is not None
            and self.eligible_notional is not None
            and self.observed_notional > self.eligible_notional
        ):
            raise ValueError("observed_notional cannot exceed eligible_notional")


@dataclass(frozen=True, slots=True)
class CoverageSummary:
    method: CoverageMethod
    expected_source_count: int
    observed_source_count: int
    expected_notional: float | None
    observed_notional: float | None
    score: float | None


def calculate_coverage(inputs: tuple[CoverageInput, ...]) -> CoverageSummary:
    if not isinstance(inputs, tuple):
        raise TypeError("inputs must be a tuple")
    if any(not isinstance(item, CoverageInput) for item in inputs):
        raise TypeError("every coverage input must be a CoverageInput")
    sources = [item.source for item in inputs]
    if len(set(sources)) != len(sources):
        raise ValueError("coverage sources must be unique")

    eligible = tuple(
        sorted(
            (
                item
                for item in inputs
                if item.support_state is SupportState.SUPPORTED
            ),
            key=lambda item: item.source,
        )
    )
    observed = tuple(
        item
        for item in eligible
        if item.observed
        and item.health
        in {SourceHealthState.HEALTHY, SourceHealthState.DEGRADED}
    )

    if not eligible:
        return CoverageSummary(
            CoverageMethod.UNAVAILABLE,
            0,
            0,
            None,
            None,
            None,
        )

    if all(item.eligible_notional is not None for item in eligible):
        expected_notional = sum(
            item.eligible_notional or 0.0 for item in eligible
        )
        if expected_notional > 0.0:
            observed_notional = sum(
                item.observed_notional or 0.0 for item in observed
            )
            return CoverageSummary(
                CoverageMethod.ELIGIBLE_NOTIONAL,
                len(eligible),
                len(observed),
                expected_notional,
                observed_notional,
                observed_notional / expected_notional,
            )

    return CoverageSummary(
        CoverageMethod.SOURCE_COUNT,
        len(eligible),
        len(observed),
        None,
        None,
        len(observed) / len(eligible),
    )


def _validate_optional_notional(value: float | None, field_name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{field_name} must be null or numeric")
    if not math.isfinite(float(value)) or value < 0:
        raise ValueError(f"{field_name} must be finite and non-negative")
