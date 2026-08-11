from dataclasses import replace
from datetime import datetime, timezone

import pytest

from backend.domain import (
    CoverageInput,
    DataQualityContext,
    DataQualityGate,
    DataQualityPolicy,
    EvidenceEnvelope,
    EvidenceStatus,
    QualityDisposition,
    QualityIssueCode,
    SourceHealthState,
    SupportState,
    calculate_coverage,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
POLICY = DataQualityPolicy(
    max_freshness_ms=1_000,
    min_quality_score=0.8,
    min_coverage_score=0.75,
)


def evidence(**overrides):
    values = {
        "value": {"price": "60000"},
        "event_time": NOW,
        "available_at": NOW,
        "received_at": NOW,
        "source": "fixture:quality",
        "venue": "binance",
        "source_count": 1,
        "freshness_ms": 100,
        "quality_score": 0.95,
        "coverage_score": 0.9,
        "status": EvidenceStatus.FRESH,
    }
    values.update(overrides)
    return EvidenceEnvelope(**values)


def test_valid_evidence_is_allowed_without_issues():
    original = evidence()

    result = DataQualityGate(POLICY).evaluate(original)

    assert result.disposition is QualityDisposition.ALLOW
    assert result.can_use
    assert result.issues == ()
    assert original == evidence()


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        (EvidenceStatus.STALE, QualityIssueCode.STALE),
        (EvidenceStatus.QUARANTINED, QualityIssueCode.QUARANTINED),
    ],
)
def test_declared_unsafe_observation_is_suppressed(status, expected_code):
    result = DataQualityGate(POLICY).evaluate(evidence(status=status))

    assert result.disposition is QualityDisposition.SUPPRESS
    assert not result.can_use
    assert expected_code in result.issue_codes


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        (EvidenceStatus.MISSING, QualityIssueCode.MISSING),
        (EvidenceStatus.UNSUPPORTED, QualityIssueCode.UNSUPPORTED),
    ],
)
def test_absent_evidence_is_suppressed_without_fabricated_threshold_failures(
    status,
    expected_code,
):
    absent = evidence(
        value=None,
        event_time=None,
        available_at=None,
        received_at=None,
        source_count=0,
        freshness_ms=None,
        quality_score=None,
        coverage_score=None,
        status=status,
    )

    result = DataQualityGate(POLICY).evaluate(absent)

    assert result.disposition is QualityDisposition.SUPPRESS
    assert result.issue_codes == (expected_code,)


def test_late_evidence_is_degraded_but_not_silently_fresh():
    result = DataQualityGate(POLICY).evaluate(
        evidence(status=EvidenceStatus.LATE)
    )

    assert result.disposition is QualityDisposition.DEGRADE
    assert result.can_use
    assert result.issue_codes == (QualityIssueCode.LATE,)


@pytest.mark.parametrize(
    ("overrides", "expected_code"),
    [
        ({"freshness_ms": 1_001}, QualityIssueCode.FRESHNESS_EXCEEDED),
        ({"quality_score": 0.79}, QualityIssueCode.QUALITY_BELOW_MINIMUM),
        ({"coverage_score": 0.74}, QualityIssueCode.COVERAGE_BELOW_MINIMUM),
    ],
)
def test_threshold_failures_suppress_evidence(overrides, expected_code):
    result = DataQualityGate(POLICY).evaluate(evidence(**overrides))

    assert result.disposition is QualityDisposition.SUPPRESS
    assert expected_code in result.issue_codes


@pytest.mark.parametrize(
    ("field_name", "expected_code"),
    [
        ("freshness_ms", QualityIssueCode.FRESHNESS_MISSING),
        ("quality_score", QualityIssueCode.QUALITY_MISSING),
        ("coverage_score", QualityIssueCode.COVERAGE_MISSING),
    ],
)
def test_required_quality_inputs_cannot_disappear_silently(
    field_name,
    expected_code,
):
    result = DataQualityGate(POLICY).evaluate(
        evidence(**{field_name: None})
    )

    assert result.disposition is QualityDisposition.SUPPRESS
    assert expected_code in result.issue_codes


def test_optional_hook_can_be_disabled_explicitly():
    policy = replace(POLICY, require_coverage=False)

    result = DataQualityGate(policy).evaluate(evidence(coverage_score=None))

    assert result.disposition is QualityDisposition.ALLOW


def test_schema_policy_mismatch_is_suppressed():
    policy = replace(POLICY, expected_schema_version="2.0")

    result = DataQualityGate(policy).evaluate(evidence())

    assert result.disposition is QualityDisposition.SUPPRESS
    assert result.issue_codes == (QualityIssueCode.SCHEMA_MISMATCH,)


def test_multiple_failures_are_all_reported_deterministically():
    result = DataQualityGate(POLICY).evaluate(
        evidence(
            status=EvidenceStatus.LATE,
            freshness_ms=1_001,
            quality_score=0.5,
            coverage_score=0.25,
        )
    )

    assert result.disposition is QualityDisposition.SUPPRESS
    assert result.issue_codes == (
        QualityIssueCode.LATE,
        QualityIssueCode.FRESHNESS_EXCEEDED,
        QualityIssueCode.QUALITY_BELOW_MINIMUM,
        QualityIssueCode.COVERAGE_BELOW_MINIMUM,
    )


def test_degraded_source_health_is_explicitly_propagated():
    context = DataQualityContext(source_health=SourceHealthState.DEGRADED)

    result = DataQualityGate(POLICY).evaluate(evidence(), context)

    assert result.disposition is QualityDisposition.DEGRADE
    assert result.issue_codes == (QualityIssueCode.SOURCE_DEGRADED,)


@pytest.mark.parametrize(
    ("health", "expected_code"),
    [
        (SourceHealthState.UNAVAILABLE, QualityIssueCode.SOURCE_UNAVAILABLE),
        (SourceHealthState.QUARANTINED, QualityIssueCode.SOURCE_QUARANTINED),
    ],
)
def test_unsafe_source_health_suppresses_evidence(health, expected_code):
    result = DataQualityGate(POLICY).evaluate(
        evidence(),
        DataQualityContext(source_health=health),
    )

    assert result.disposition is QualityDisposition.SUPPRESS
    assert expected_code in result.issue_codes


def test_anomaly_hook_suppresses_otherwise_valid_evidence():
    result = DataQualityGate(POLICY).evaluate(
        evidence(),
        DataQualityContext(anomaly_detected=True),
    )

    assert result.disposition is QualityDisposition.SUPPRESS
    assert result.issue_codes == (QualityIssueCode.ANOMALY_DETECTED,)


def test_capability_aware_coverage_context_overrides_embedded_projection():
    coverage = calculate_coverage(
        (
            CoverageInput(
                source="binance",
                support_state=SupportState.SUPPORTED,
                health=SourceHealthState.HEALTHY,
                observed=True,
            ),
            CoverageInput(
                source="bybit",
                support_state=SupportState.SUPPORTED,
                health=SourceHealthState.UNAVAILABLE,
                observed=False,
            ),
        )
    )

    result = DataQualityGate(POLICY).evaluate(
        evidence(coverage_score=1.0),
        DataQualityContext(coverage=coverage),
    )

    assert coverage.score == 0.5
    assert result.disposition is QualityDisposition.SUPPRESS
    assert result.issue_codes == (QualityIssueCode.COVERAGE_BELOW_MINIMUM,)


@pytest.mark.parametrize(
    "overrides",
    [
        {"max_freshness_ms": -1},
        {"min_quality_score": -0.1},
        {"min_coverage_score": 1.1},
    ],
)
def test_invalid_policy_thresholds_are_rejected(overrides):
    values = {
        "max_freshness_ms": 1_000,
        "min_quality_score": 0.8,
        "min_coverage_score": 0.75,
    }
    values.update(overrides)

    with pytest.raises((TypeError, ValueError)):
        DataQualityPolicy(**values)
