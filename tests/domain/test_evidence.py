import json
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    EVIDENCE_SCHEMA_VERSION,
    EvidenceEnvelope,
    EvidenceStatus,
)


EVENT_TIME = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
AVAILABLE_AT = EVENT_TIME + timedelta(milliseconds=100)
RECEIVED_AT = AVAILABLE_AT + timedelta(milliseconds=25)


def make_envelope(**overrides):
    values = {
        "value": 123.45,
        "event_time": EVENT_TIME,
        "available_at": AVAILABLE_AT,
        "received_at": RECEIVED_AT,
        "source": "binance:fapi:v1:klines",
        "venue": "binance",
        "source_count": 1,
        "freshness_ms": 125,
        "quality_score": 0.98,
        "coverage_score": 1.0,
        "status": EvidenceStatus.FRESH,
    }
    values.update(overrides)
    return EvidenceEnvelope(**values)


def test_valid_fresh_evidence_construction():
    evidence = make_envelope()

    assert evidence.value == 123.45
    assert evidence.status is EvidenceStatus.FRESH
    assert evidence.schema_version == EVIDENCE_SCHEMA_VERSION
    assert evidence.knowledge_time == evidence.available_at


def test_serialization_of_valid_envelope_is_deterministic():
    evidence = make_envelope(value={"close": 123.45, "confirmed": True})

    payload = evidence.to_dict()
    encoded = evidence.to_json()

    assert json.loads(encoded) == payload
    assert encoded == evidence.to_json()
    assert EvidenceEnvelope.from_dict(payload) == evidence
    assert EvidenceEnvelope.from_json(encoded) == evidence


def test_timestamps_are_canonicalized_to_utc():
    plus_six = timezone(timedelta(hours=6))
    local_event_time = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)

    evidence = make_envelope(event_time=local_event_time)

    assert evidence.event_time == EVENT_TIME
    assert evidence.event_time.tzinfo is timezone.utc
    assert evidence.to_dict()["event_time"] == "2026-08-11T12:00:00.000000Z"


@pytest.mark.parametrize(
    "field_name",
    ["event_time", "available_at", "received_at"],
)
def test_naive_timestamps_are_rejected(field_name):
    with pytest.raises(ValueError, match="timezone-aware"):
        make_envelope(**{field_name: datetime(2026, 8, 11, 12, 0)})


@pytest.mark.parametrize("quality_score", [-0.01, 1.01, float("nan")])
def test_invalid_quality_score_is_rejected(quality_score):
    with pytest.raises(ValueError, match="quality_score"):
        make_envelope(quality_score=quality_score)


@pytest.mark.parametrize("coverage_score", [-0.01, 1.01, float("inf")])
def test_invalid_coverage_score_is_rejected(coverage_score):
    with pytest.raises(ValueError, match="coverage_score"):
        make_envelope(coverage_score=coverage_score)


def test_invalid_source_count_is_rejected():
    with pytest.raises(ValueError, match="source_count"):
        make_envelope(source_count=-1)


def test_negative_freshness_is_rejected():
    with pytest.raises(ValueError, match="freshness_ms"):
        make_envelope(freshness_ms=-1)


def test_missing_evidence_has_no_fabricated_value():
    evidence = make_envelope(
        value=None,
        event_time=None,
        freshness_ms=None,
        quality_score=None,
        coverage_score=None,
        source_count=0,
        status=EvidenceStatus.MISSING,
    )

    assert evidence.value is None
    assert evidence.to_dict()["value"] is None
    assert EvidenceEnvelope.from_json(evidence.to_json()) == evidence

    with pytest.raises(ValueError, match="must not contain"):
        make_envelope(status=EvidenceStatus.MISSING)


def test_unsupported_evidence_has_no_fabricated_value():
    evidence = make_envelope(
        value=None,
        event_time=None,
        available_at=None,
        received_at=None,
        freshness_ms=None,
        quality_score=None,
        coverage_score=None,
        source_count=0,
        status=EvidenceStatus.UNSUPPORTED,
    )

    assert evidence.value is None
    assert EvidenceEnvelope.from_dict(evidence.to_dict()) == evidence

    with pytest.raises(ValueError, match="must not contain"):
        make_envelope(status=EvidenceStatus.UNSUPPORTED)


@pytest.mark.parametrize("status", list(EvidenceStatus))
def test_status_serialization(status):
    value = None if status in {
        EvidenceStatus.MISSING,
        EvidenceStatus.UNSUPPORTED,
    } else 123.45
    evidence = make_envelope(value=value, status=status)

    assert evidence.to_dict()["status"] == status.value
    assert EvidenceEnvelope.from_json(evidence.to_json()) == evidence


def test_schema_version_is_explicitly_serialized():
    evidence = make_envelope()

    assert evidence.to_dict()["schema_version"] == "1.0"

    with pytest.raises(ValueError, match="schema_version"):
        make_envelope(schema_version="2.0")


def test_invalid_status_is_rejected():
    with pytest.raises(TypeError, match="EvidenceStatus"):
        make_envelope(status="fresh")


def test_envelope_is_frozen():
    evidence = make_envelope()

    with pytest.raises(FrozenInstanceError):
        evidence.source_count = 2
