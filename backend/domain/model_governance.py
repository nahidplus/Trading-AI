"""Phase-0B model-promotion and minimum-regime coverage contracts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class MarketRegime(str, Enum):
    SUSTAINED_BULL = "sustained-bull"
    SUSTAINED_BEAR = "sustained-bear"
    RANGE = "range"
    HIGH_VOLATILITY = "high-volatility"
    LOW_VOLATILITY = "low-volatility"
    LIQUIDATION_CASCADE = "liquidation-cascade"
    MACRO_SHOCK = "macro-shock"
    BTC_LED_BROAD_MOVE = "btc-led-broad-move"
    ALTCOIN_ROTATION = "altcoin-rotation"


REQUIRED_MARKET_REGIMES = tuple(MarketRegime)


@dataclass(frozen=True, slots=True)
class RegimeEvidence:
    regime: MarketRegime
    sample_count: int
    out_of_sample_window_count: int
    evidence_reference: str

    def __post_init__(self) -> None:
        if not isinstance(self.regime, MarketRegime):
            raise TypeError("regime must be a MarketRegime")
        _validate_non_negative_int(self.sample_count, "sample_count")
        _validate_non_negative_int(
            self.out_of_sample_window_count,
            "out_of_sample_window_count",
        )
        if not isinstance(self.evidence_reference, str) or not (
            self.evidence_reference.strip()
        ):
            raise ValueError("evidence_reference is required")


@dataclass(frozen=True, slots=True)
class RegimeCoveragePolicy:
    minimum_samples_per_regime: int
    minimum_oos_windows_per_regime: int
    required_regimes: tuple[MarketRegime, ...] = REQUIRED_MARKET_REGIMES

    def __post_init__(self) -> None:
        _validate_positive_int(
            self.minimum_samples_per_regime,
            "minimum_samples_per_regime",
        )
        _validate_positive_int(
            self.minimum_oos_windows_per_regime,
            "minimum_oos_windows_per_regime",
        )
        if not self.required_regimes:
            raise ValueError("required_regimes cannot be empty")
        if any(
            not isinstance(regime, MarketRegime)
            for regime in self.required_regimes
        ):
            raise TypeError("required_regimes must contain MarketRegime")
        canonical = tuple(sorted(set(self.required_regimes), key=lambda item: item.value))
        object.__setattr__(self, "required_regimes", canonical)


@dataclass(frozen=True, slots=True)
class RegimeCoverageResult:
    complete: bool
    missing_regimes: tuple[MarketRegime, ...]
    insufficient_regimes: tuple[MarketRegime, ...]


def assess_regime_coverage(
    evidence: tuple[RegimeEvidence, ...],
    policy: RegimeCoveragePolicy,
) -> RegimeCoverageResult:
    if not isinstance(evidence, tuple):
        raise TypeError("evidence must be a tuple")
    if any(not isinstance(item, RegimeEvidence) for item in evidence):
        raise TypeError("evidence must contain RegimeEvidence")
    if not isinstance(policy, RegimeCoveragePolicy):
        raise TypeError("policy must be RegimeCoveragePolicy")
    by_regime = {item.regime: item for item in evidence}
    if len(by_regime) != len(evidence):
        raise ValueError("regime evidence must be unique per regime")

    missing = tuple(
        regime for regime in policy.required_regimes if regime not in by_regime
    )
    insufficient = tuple(
        regime
        for regime in policy.required_regimes
        if regime in by_regime
        and (
            by_regime[regime].sample_count
            < policy.minimum_samples_per_regime
            or by_regime[regime].out_of_sample_window_count
            < policy.minimum_oos_windows_per_regime
        )
    )
    return RegimeCoverageResult(not missing and not insufficient, missing, insufficient)


class PromotionCriterion(str, Enum):
    CALIBRATION = "calibration"
    OOS_NET_EV = "oos-net-ev"
    LATENCY = "latency"
    REGIME_STABILITY = "regime-stability"
    INTERPRETABILITY = "interpretability"
    RETRAINING_COST = "retraining-cost"
    ROLLBACK_READINESS = "rollback-readiness"


REQUIRED_PROMOTION_CRITERIA = tuple(PromotionCriterion)


@dataclass(frozen=True, slots=True)
class PromotionCheck:
    criterion: PromotionCriterion
    passed: bool
    evidence_reference: str

    def __post_init__(self) -> None:
        if not isinstance(self.criterion, PromotionCriterion):
            raise TypeError("criterion must be a PromotionCriterion")
        if not isinstance(self.passed, bool):
            raise TypeError("passed must be a boolean")
        if not isinstance(self.evidence_reference, str) or not (
            self.evidence_reference.strip()
        ):
            raise ValueError("evidence_reference is required")


class PromotionDecision(str, Enum):
    SHADOW = "shadow"
    REJECTED = "rejected"
    PROMOTE = "promote"


@dataclass(frozen=True, slots=True)
class PromotionGateResult:
    decision: PromotionDecision
    missing_criteria: tuple[PromotionCriterion, ...]
    failed_criteria: tuple[PromotionCriterion, ...]
    regime_coverage_complete: bool
    approval_granted: bool


def evaluate_model_promotion(
    checks: tuple[PromotionCheck, ...],
    regime_coverage: RegimeCoverageResult,
    *,
    approval_granted: bool,
) -> PromotionGateResult:
    if not isinstance(checks, tuple):
        raise TypeError("checks must be a tuple")
    if any(not isinstance(check, PromotionCheck) for check in checks):
        raise TypeError("checks must contain PromotionCheck")
    if not isinstance(regime_coverage, RegimeCoverageResult):
        raise TypeError("regime_coverage must be RegimeCoverageResult")
    if not isinstance(approval_granted, bool):
        raise TypeError("approval_granted must be a boolean")
    by_criterion = {check.criterion: check for check in checks}
    if len(by_criterion) != len(checks):
        raise ValueError("promotion checks must be unique per criterion")

    missing = tuple(
        criterion
        for criterion in REQUIRED_PROMOTION_CRITERIA
        if criterion not in by_criterion
    )
    failed = tuple(
        criterion
        for criterion in REQUIRED_PROMOTION_CRITERIA
        if criterion in by_criterion and not by_criterion[criterion].passed
    )
    if failed:
        decision = PromotionDecision.REJECTED
    elif missing or not regime_coverage.complete or not approval_granted:
        decision = PromotionDecision.SHADOW
    else:
        decision = PromotionDecision.PROMOTE
    return PromotionGateResult(
        decision,
        missing,
        failed,
        regime_coverage.complete,
        approval_granted,
    )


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
