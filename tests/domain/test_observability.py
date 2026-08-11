from datetime import datetime, timezone

import pytest

from backend.domain import (
    DataQualityContext,
    DataQualityGate,
    DataQualityPolicy,
    EvidenceEnvelope,
    EvidenceStatus,
    QualityDisposition,
    SourceHealthState,
    SourceMetricTelemetry,
    TelemetryHealthPolicy,
    TelemetryIssueCode,
    TelemetrySink,
    assess_telemetry,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
POLICY = TelemetryHealthPolicy(
    max_freshness_ms=1_000,
    max_ingestion_lag_ms=500,
    max_error_count=0,
    max_sequence_gap_count=0,
    max_quarantine_count=0,
    min_coverage_score=0.75,
)


class InMemoryTelemetrySink:
    def __init__(self):
        self.items = []

    def record(self, telemetry):
        self.items.append(telemetry)


def telemetry(**overrides):
    values = {
        "source": "binance:fapi:depth",
        "metric": "order_book",
        "venue": "binance",
        "as_of": NOW,
        "freshness_ms": 100,
        "ingestion_lag_ms": 20,
        "error_count": 0,
        "sequence_gap_count": 0,
        "quarantine_count": 0,
        "coverage_score": 1.0,
        "outage": False,
    }
    values.update(overrides)
    return SourceMetricTelemetry(**values)


def quality_evidence():
    return EvidenceEnvelope(
        value={"bid": "60000"},
        event_time=NOW,
        available_at=NOW,
        received_at=NOW,
        source="binance:fapi:depth",
        venue="binance",
        source_count=1,
        freshness_ms=100,
        quality_score=1.0,
        coverage_score=1.0,
        status=EvidenceStatus.FRESH,
    )


def test_healthy_source_metric_telemetry_has_no_issues():
    observation = telemetry()
    assessment = assess_telemetry(observation, POLICY)

    assert observation.canonical_key == (
        "binance:fapi:depth:binance:order_book"
    )
    assert assessment.source_health is SourceHealthState.HEALTHY
    assert assessment.issues == ()


def test_stale_and_low_coverage_are_visible_as_degraded_telemetry():
    assessment = assess_telemetry(
        telemetry(freshness_ms=1_001, coverage_score=0.5),
        POLICY,
    )

    assert assessment.source_health is SourceHealthState.DEGRADED
    assert assessment.issue_codes == (
        TelemetryIssueCode.FRESHNESS_EXCEEDED,
        TelemetryIssueCode.COVERAGE_BELOW_MINIMUM,
    )


def test_error_or_sequence_gap_makes_source_unavailable():
    assessment = assess_telemetry(
        telemetry(error_count=1, sequence_gap_count=1),
        POLICY,
    )

    assert assessment.source_health is SourceHealthState.UNAVAILABLE
    assert TelemetryIssueCode.ERRORS_EXCEEDED in assessment.issue_codes
    assert TelemetryIssueCode.SEQUENCE_GAPS_EXCEEDED in assessment.issue_codes


def test_quarantine_has_stricter_precedence_than_outage():
    assessment = assess_telemetry(
        telemetry(outage=True, quarantine_count=1),
        POLICY,
    )

    assert assessment.source_health is SourceHealthState.QUARANTINED
    assert assessment.issue_codes[0] is TelemetryIssueCode.OUTAGE
    assert TelemetryIssueCode.QUARANTINE_EXCEEDED in assessment.issue_codes


def test_synthetic_outage_is_recorded_and_suppresses_downstream_evidence():
    outage = telemetry(outage=True)
    sink = InMemoryTelemetrySink()
    assert isinstance(sink, TelemetrySink)
    sink.record(outage)

    assessment = assess_telemetry(sink.items[0], POLICY)
    quality_result = DataQualityGate(
        DataQualityPolicy(
            max_freshness_ms=1_000,
            min_quality_score=0.8,
            min_coverage_score=0.75,
        )
    ).evaluate(
        quality_evidence(),
        DataQualityContext(source_health=assessment.source_health),
    )

    assert sink.items == [outage]
    assert TelemetryIssueCode.OUTAGE in assessment.issue_codes
    assert assessment.source_health is SourceHealthState.UNAVAILABLE
    assert quality_result.disposition is QualityDisposition.SUPPRESS


def test_missing_operational_measurements_are_not_silently_healthy():
    assessment = assess_telemetry(
        telemetry(
            freshness_ms=None,
            ingestion_lag_ms=None,
            coverage_score=None,
        ),
        POLICY,
    )

    assert assessment.source_health is SourceHealthState.DEGRADED
    assert assessment.issue_codes == (
        TelemetryIssueCode.FRESHNESS_MISSING,
        TelemetryIssueCode.INGESTION_LAG_MISSING,
        TelemetryIssueCode.COVERAGE_MISSING,
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"freshness_ms": -1},
        {"ingestion_lag_ms": -1},
        {"error_count": -1},
        {"sequence_gap_count": -1},
        {"quarantine_count": -1},
        {"coverage_score": 1.1},
    ],
)
def test_invalid_telemetry_values_are_rejected(overrides):
    with pytest.raises((TypeError, ValueError)):
        telemetry(**overrides)


def test_naive_as_of_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        telemetry(as_of=datetime(2026, 8, 11, 12, 0))
