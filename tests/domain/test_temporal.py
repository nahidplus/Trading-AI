from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    EVIDENCE_SCHEMA_VERSION,
    EvidenceEnvelope,
    EvidenceStatus,
    apply_release_lag,
    canonical_utc,
    ingestion_latency,
    is_knowledge_eligible,
    knowledge_age,
    parse_timestamp,
    serialize_timestamp,
)


UTC_TIME = datetime(2026, 8, 11, 12, 0, 0, 123456, tzinfo=timezone.utc)


def test_utc_datetime_is_accepted():
    assert canonical_utc(UTC_TIME) == UTC_TIME
    assert canonical_utc(UTC_TIME).tzinfo is timezone.utc


def test_aware_non_utc_datetime_is_normalized_to_utc():
    plus_six = timezone(timedelta(hours=6))
    local_time = datetime(2026, 8, 11, 18, 0, 0, 123456, tzinfo=plus_six)

    assert canonical_utc(local_time) == UTC_TIME


def test_naive_datetime_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        canonical_utc(datetime(2026, 8, 11, 12, 0), "event_time")


def test_naive_iso_timestamp_is_rejected_instead_of_assuming_utc():
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_timestamp("2026-08-11T12:00:00.123456", "available_at")


def test_timestamp_serialization_and_parsing_are_deterministic():
    encoded = serialize_timestamp(UTC_TIME)

    assert encoded == "2026-08-11T12:00:00.123456Z"
    assert parse_timestamp(encoded) == UTC_TIME
    assert serialize_timestamp(parse_timestamp(encoded)) == encoded


def test_offset_timestamp_parsing_preserves_the_instant_and_microseconds():
    parsed = parse_timestamp("2026-08-11T18:00:00.123456+06:00")

    assert parsed == UTC_TIME
    assert parsed.microsecond == 123456
    assert parsed.tzinfo is timezone.utc


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        (timedelta(microseconds=-1), True),
        (timedelta(0), True),
        (timedelta(microseconds=1), False),
    ],
)
def test_knowledge_eligibility_uses_available_at_boundary(offset, expected):
    available_at = UTC_TIME
    as_of = available_at - offset

    assert is_knowledge_eligible(available_at, as_of) is expected


@pytest.mark.parametrize(
    ("available_at", "as_of"),
    [
        (datetime(2026, 8, 11, 12, 0), UTC_TIME),
        (UTC_TIME, datetime(2026, 8, 11, 12, 0)),
    ],
)
def test_knowledge_eligibility_rejects_naive_boundaries(available_at, as_of):
    with pytest.raises(ValueError, match="timezone-aware"):
        is_knowledge_eligible(available_at, as_of)


def test_event_time_before_as_of_cannot_override_future_available_at():
    event_time = UTC_TIME
    as_of = event_time + timedelta(minutes=1)
    available_at = as_of + timedelta(microseconds=1)

    assert event_time <= as_of
    assert not is_knowledge_eligible(available_at, as_of)


def test_received_at_does_not_replace_historical_knowledge_boundary():
    as_of = UTC_TIME
    available_before = as_of - timedelta(seconds=1)
    received_after = as_of + timedelta(hours=1)
    available_after = as_of + timedelta(seconds=1)
    received_before = as_of - timedelta(hours=1)

    assert received_after > as_of
    assert is_knowledge_eligible(available_before, as_of)
    assert received_before < as_of
    assert not is_knowledge_eligible(available_after, as_of)


def test_missing_available_at_is_not_knowledge_eligible():
    assert not is_knowledge_eligible(None, UTC_TIME)


def test_explicit_non_negative_release_lag_is_applied():
    release_lag = timedelta(seconds=30, microseconds=5)

    assert apply_release_lag(UTC_TIME, release_lag) == (
        UTC_TIME + release_lag
    )


def test_negative_release_lag_is_rejected():
    with pytest.raises(ValueError, match="non-negative"):
        apply_release_lag(UTC_TIME, timedelta(microseconds=-1))


def test_knowledge_age_is_as_of_minus_available_at():
    available_at = UTC_TIME
    as_of = available_at + timedelta(seconds=3, microseconds=7)

    assert knowledge_age(available_at, as_of) == timedelta(
        seconds=3,
        microseconds=7,
    )


def test_negative_knowledge_age_is_surfaced_without_clamping():
    assert knowledge_age(UTC_TIME, UTC_TIME - timedelta(seconds=1)) == timedelta(
        seconds=-1
    )


def test_ingestion_latency_is_received_at_minus_available_at():
    received_at = UTC_TIME + timedelta(milliseconds=125)

    assert ingestion_latency(UTC_TIME, received_at) == timedelta(
        milliseconds=125
    )


def test_negative_ingestion_latency_is_surfaced_without_clamping():
    received_at = UTC_TIME - timedelta(microseconds=1)

    assert ingestion_latency(UTC_TIME, received_at) == timedelta(
        microseconds=-1
    )


def test_operations_do_not_depend_on_machine_local_timezone():
    minus_five = timezone(timedelta(hours=-5))
    local_time = datetime(2026, 8, 11, 7, 0, 0, 123456, tzinfo=minus_five)

    assert serialize_timestamp(local_time) == "2026-08-11T12:00:00.123456Z"
    assert is_knowledge_eligible(local_time, UTC_TIME)


def test_no_universal_event_available_received_order_is_enforced():
    available_at = UTC_TIME
    received_at = available_at - timedelta(seconds=2)

    assert ingestion_latency(available_at, received_at) == timedelta(seconds=-2)


def test_evidence_v1_wire_serialization_is_exactly_compatible():
    envelope = EvidenceEnvelope(
        value={"price": "123.45"},
        event_time=UTC_TIME,
        available_at=UTC_TIME + timedelta(microseconds=7),
        received_at=UTC_TIME + timedelta(microseconds=19),
        source="fixture:temporal",
        venue="binance",
        source_count=1,
        freshness_ms=0,
        quality_score=0.9,
        coverage_score=1.0,
        status=EvidenceStatus.FRESH,
    )
    expected = (
        '{"available_at":"2026-08-11T12:00:00.123463Z",'
        '"coverage_score":1.0,'
        '"event_time":"2026-08-11T12:00:00.123456Z",'
        '"freshness_ms":0,"quality_score":0.9,'
        '"received_at":"2026-08-11T12:00:00.123475Z",'
        '"schema_version":"1.0","source":"fixture:temporal",'
        '"source_count":1,"status":"fresh",'
        '"value":{"price":"123.45"},"venue":"binance"}'
    )

    assert envelope.schema_version == EVIDENCE_SCHEMA_VERSION == "1.0"
    assert envelope.to_json() == expected
    assert EvidenceEnvelope.from_json(expected).to_json() == expected
