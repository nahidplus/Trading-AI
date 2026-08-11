"""Deterministic Phase-0 data-quality gate primitives.

The gate classifies canonical evidence without mutating it or performing I/O.
Source-specific anomaly and sequence checks can feed the same result contract
in later tickets.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum, IntEnum

from backend.domain.evidence import (
    EVIDENCE_SCHEMA_VERSION,
    EvidenceEnvelope,
    EvidenceStatus,
)
from backend.domain.coverage import CoverageSummary, SourceHealthState


class QualityDisposition(IntEnum):
    ALLOW = 0
    DEGRADE = 1
    SUPPRESS = 2


class QualityIssueCode(str, Enum):
    SCHEMA_MISMATCH = "schema-mismatch"
    LATE = "late"
    STALE = "stale"
    MISSING = "missing"
    UNSUPPORTED = "unsupported"
    QUARANTINED = "quarantined"
    FRESHNESS_MISSING = "freshness-missing"
    FRESHNESS_EXCEEDED = "freshness-exceeded"
    QUALITY_MISSING = "quality-missing"
    QUALITY_BELOW_MINIMUM = "quality-below-minimum"
    COVERAGE_MISSING = "coverage-missing"
    COVERAGE_BELOW_MINIMUM = "coverage-below-minimum"
    SOURCE_DEGRADED = "source-degraded"
    SOURCE_UNAVAILABLE = "source-unavailable"
    SOURCE_QUARANTINED = "source-quarantined"
    ANOMALY_DETECTED = "anomaly-detected"


@dataclass(frozen=True, slots=True)
class DataQualityPolicy:
    max_freshness_ms: int
    min_quality_score: float
    min_coverage_score: float
    expected_schema_version: str = EVIDENCE_SCHEMA_VERSION
    require_freshness: bool = True
    require_quality: bool = True
    require_coverage: bool = True

    def __post_init__(self) -> None:
        if isinstance(self.max_freshness_ms, bool) or not isinstance(
            self.max_freshness_ms,
            int,
        ):
            raise TypeError("max_freshness_ms must be an integer")
        if self.max_freshness_ms < 0:
            raise ValueError("max_freshness_ms must be non-negative")
        _validate_score(self.min_quality_score, "min_quality_score")
        _validate_score(self.min_coverage_score, "min_coverage_score")
        if not isinstance(self.expected_schema_version, str) or not (
            self.expected_schema_version.strip()
        ):
            raise ValueError("expected_schema_version is required")


@dataclass(frozen=True, slots=True)
class DataQualityIssue:
    code: QualityIssueCode
    disposition: QualityDisposition


@dataclass(frozen=True, slots=True)
class DataQualityContext:
    source_health: SourceHealthState = SourceHealthState.HEALTHY
    anomaly_detected: bool = False
    coverage: CoverageSummary | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source_health, SourceHealthState):
            raise TypeError("source_health must be a SourceHealthState")
        if not isinstance(self.anomaly_detected, bool):
            raise TypeError("anomaly_detected must be a boolean")
        if self.coverage is not None and not isinstance(
            self.coverage,
            CoverageSummary,
        ):
            raise TypeError("coverage must be a CoverageSummary or None")


@dataclass(frozen=True, slots=True)
class DataQualityResult:
    disposition: QualityDisposition
    issues: tuple[DataQualityIssue, ...]

    @property
    def can_use(self) -> bool:
        return self.disposition is not QualityDisposition.SUPPRESS

    @property
    def issue_codes(self) -> tuple[QualityIssueCode, ...]:
        return tuple(issue.code for issue in self.issues)


class DataQualityGate:
    """Apply schema, status, freshness, quality, and coverage hooks."""

    def __init__(self, policy: DataQualityPolicy):
        if not isinstance(policy, DataQualityPolicy):
            raise TypeError("policy must be a DataQualityPolicy")
        self.policy = policy

    def evaluate(
        self,
        evidence: EvidenceEnvelope,
        context: DataQualityContext | None = None,
    ) -> DataQualityResult:
        if not isinstance(evidence, EvidenceEnvelope):
            raise TypeError("evidence must be an EvidenceEnvelope")
        if context is None:
            context = DataQualityContext()
        elif not isinstance(context, DataQualityContext):
            raise TypeError("context must be a DataQualityContext or None")

        issues: list[DataQualityIssue] = []
        self._check_schema(evidence, issues)
        self._check_status(evidence, issues)
        self._check_source_context(context, issues)

        if evidence.status not in {
            EvidenceStatus.MISSING,
            EvidenceStatus.UNSUPPORTED,
        }:
            self._check_freshness(evidence, issues)
            self._check_quality(evidence, issues)
            self._check_coverage(evidence, context, issues)

        disposition = max(
            (issue.disposition for issue in issues),
            default=QualityDisposition.ALLOW,
        )
        return DataQualityResult(disposition, tuple(issues))

    def _check_schema(
        self,
        evidence: EvidenceEnvelope,
        issues: list[DataQualityIssue],
    ) -> None:
        if evidence.schema_version != self.policy.expected_schema_version:
            _append_suppression(issues, QualityIssueCode.SCHEMA_MISMATCH)

    @staticmethod
    def _check_status(
        evidence: EvidenceEnvelope,
        issues: list[DataQualityIssue],
    ) -> None:
        if evidence.status is EvidenceStatus.LATE:
            issues.append(
                DataQualityIssue(
                    QualityIssueCode.LATE,
                    QualityDisposition.DEGRADE,
                )
            )
        elif evidence.status is EvidenceStatus.STALE:
            _append_suppression(issues, QualityIssueCode.STALE)
        elif evidence.status is EvidenceStatus.MISSING:
            _append_suppression(issues, QualityIssueCode.MISSING)
        elif evidence.status is EvidenceStatus.UNSUPPORTED:
            _append_suppression(issues, QualityIssueCode.UNSUPPORTED)
        elif evidence.status is EvidenceStatus.QUARANTINED:
            _append_suppression(issues, QualityIssueCode.QUARANTINED)

    def _check_freshness(
        self,
        evidence: EvidenceEnvelope,
        issues: list[DataQualityIssue],
    ) -> None:
        if evidence.freshness_ms is None:
            if self.policy.require_freshness:
                _append_suppression(issues, QualityIssueCode.FRESHNESS_MISSING)
        elif evidence.freshness_ms > self.policy.max_freshness_ms:
            _append_suppression(issues, QualityIssueCode.FRESHNESS_EXCEEDED)

    def _check_quality(
        self,
        evidence: EvidenceEnvelope,
        issues: list[DataQualityIssue],
    ) -> None:
        if evidence.quality_score is None:
            if self.policy.require_quality:
                _append_suppression(issues, QualityIssueCode.QUALITY_MISSING)
        elif evidence.quality_score < self.policy.min_quality_score:
            _append_suppression(issues, QualityIssueCode.QUALITY_BELOW_MINIMUM)

    def _check_coverage(
        self,
        evidence: EvidenceEnvelope,
        context: DataQualityContext,
        issues: list[DataQualityIssue],
    ) -> None:
        coverage_score = (
            context.coverage.score
            if context.coverage is not None
            else evidence.coverage_score
        )
        if coverage_score is None:
            if self.policy.require_coverage:
                _append_suppression(issues, QualityIssueCode.COVERAGE_MISSING)
        elif coverage_score < self.policy.min_coverage_score:
            _append_suppression(issues, QualityIssueCode.COVERAGE_BELOW_MINIMUM)

    @staticmethod
    def _check_source_context(
        context: DataQualityContext,
        issues: list[DataQualityIssue],
    ) -> None:
        if context.source_health is SourceHealthState.DEGRADED:
            issues.append(
                DataQualityIssue(
                    QualityIssueCode.SOURCE_DEGRADED,
                    QualityDisposition.DEGRADE,
                )
            )
        elif context.source_health is SourceHealthState.UNAVAILABLE:
            _append_suppression(issues, QualityIssueCode.SOURCE_UNAVAILABLE)
        elif context.source_health is SourceHealthState.QUARANTINED:
            _append_suppression(issues, QualityIssueCode.SOURCE_QUARANTINED)
        if context.anomaly_detected:
            _append_suppression(issues, QualityIssueCode.ANOMALY_DETECTED)


def _append_suppression(
    issues: list[DataQualityIssue],
    code: QualityIssueCode,
) -> None:
    issues.append(DataQualityIssue(code, QualityDisposition.SUPPRESS))


def _validate_score(value: float, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{field_name} must be numeric")
    if not math.isfinite(float(value)) or not 0.0 <= float(value) <= 1.0:
        raise ValueError(f"{field_name} must be between 0.0 and 1.0")
