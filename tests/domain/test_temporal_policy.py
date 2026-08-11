from datetime import datetime, timedelta, timezone

import pytest

from backend.domain.temporal_policy import (
    TemporalDisposition,
    TemporalIntegrityPolicy,
    TemporalIssueCode,
    TemporalObservation,
    evaluate_temporal_integrity,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
POLICY = TemporalIntegrityPolicy(
    max_future_event_skew=timedelta(seconds=2),
    max_ingestion_lag=timedelta(seconds=1),
    out_of_order_tolerance=timedelta(seconds=5),
)


def observation(**overrides):
    values = {
        "event_time": NOW,
        "available_at": NOW,
        "received_at": NOW + timedelta(milliseconds=100),
    }
    values.update(overrides)
    return TemporalObservation(**values)


def test_on_time_known_observation_is_eligible():
    result = evaluate_temporal_integrity(
        observation(),
        as_of=NOW,
        policy=POLICY,
        event_time_watermark=NOW,
    )

    assert result.disposition is TemporalDisposition.ELIGIBLE
    assert result.can_use
    assert result.issues == ()


def test_future_knowledge_is_rejected_even_when_event_is_historical():
    result = evaluate_temporal_integrity(
        observation(available_at=NOW + timedelta(microseconds=1)),
        as_of=NOW,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.REJECT
    assert result.issue_codes == (TemporalIssueCode.FUTURE_KNOWLEDGE,)


def test_future_event_time_within_skew_is_degraded_not_silently_current():
    result = evaluate_temporal_integrity(
        observation(event_time=NOW + timedelta(seconds=2)),
        as_of=NOW,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.DEGRADED
    assert result.issue_codes == (
        TemporalIssueCode.EVENT_TIME_SKEW_TOLERATED,
    )


def test_future_event_time_beyond_skew_is_rejected():
    result = evaluate_temporal_integrity(
        observation(event_time=NOW + timedelta(seconds=2, microseconds=1)),
        as_of=NOW,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.REJECT
    assert result.issue_codes == (TemporalIssueCode.EVENT_TIME_SKEW_EXCEEDED,)


def test_ingestion_lag_above_policy_is_degraded():
    result = evaluate_temporal_integrity(
        observation(received_at=NOW + timedelta(seconds=1, microseconds=1)),
        as_of=NOW,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.DEGRADED
    assert result.issue_codes == (TemporalIssueCode.INGESTION_LAG_EXCEEDED,)


def test_out_of_order_event_within_tolerance_is_degraded():
    result = evaluate_temporal_integrity(
        observation(event_time=NOW - timedelta(seconds=5)),
        as_of=NOW,
        policy=POLICY,
        event_time_watermark=NOW,
    )

    assert result.disposition is TemporalDisposition.DEGRADED
    assert result.issue_codes == (TemporalIssueCode.OUT_OF_ORDER_TOLERATED,)


def test_out_of_order_event_beyond_cutoff_is_rejected():
    result = evaluate_temporal_integrity(
        observation(event_time=NOW - timedelta(seconds=5, microseconds=1)),
        as_of=NOW,
        policy=POLICY,
        event_time_watermark=NOW,
    )

    assert result.disposition is TemporalDisposition.REJECT
    assert result.issue_codes == (
        TemporalIssueCode.OUT_OF_ORDER_CUTOFF_EXCEEDED,
    )


def test_negative_ingestion_latency_is_preserved_not_universally_rejected():
    result = evaluate_temporal_integrity(
        observation(received_at=NOW - timedelta(seconds=1)),
        as_of=NOW,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.ELIGIBLE


def test_aware_non_utc_boundaries_are_normalized():
    plus_six = timezone(timedelta(hours=6))
    local_now = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)

    result = evaluate_temporal_integrity(
        observation(
            event_time=local_now,
            available_at=local_now,
            received_at=local_now,
        ),
        as_of=local_now,
        policy=POLICY,
    )

    assert result.disposition is TemporalDisposition.ELIGIBLE


@pytest.mark.parametrize(
    "field_name",
    ["event_time", "available_at", "received_at"],
)
def test_naive_observation_timestamp_is_rejected(field_name):
    with pytest.raises(ValueError, match="timezone-aware"):
        observation(**{field_name: datetime(2026, 8, 11, 12, 0)})


def test_negative_policy_duration_is_rejected():
    with pytest.raises(ValueError, match="non-negative"):
        TemporalIntegrityPolicy(
            timedelta(seconds=-1),
            timedelta(seconds=1),
            timedelta(seconds=1),
        )
