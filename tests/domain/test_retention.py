from datetime import datetime, timedelta, timezone

import pytest

from backend.domain.retention import (
    REQUIRED_RETENTION_DATA_CLASSES,
    CompactionManifest,
    RetentionAction,
    RetentionDataClass,
    RetentionPolicySet,
    RetentionRule,
    evaluate_retention,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)


def rule(data_class=RetentionDataClass.RAW, allow_deletion=True):
    return RetentionRule(
        data_class,
        hot_for=timedelta(days=1),
        warm_for=timedelta(days=6),
        archive_for=timedelta(days=23),
        allow_compacted_source_deletion=allow_deletion,
    )


def manifest(verified=True, data_class=RetentionDataClass.RAW):
    return CompactionManifest(
        manifest_id="manifest-1",
        data_class=data_class,
        source_record_ids=("raw-2", "raw-1"),
        compacted_record_id="raw-compact-1",
        transformation_version="compact-v1",
        created_at=NOW + timedelta(days=30),
        replay_verified=verified,
    )


@pytest.mark.parametrize(
    ("age", "expected"),
    [
        (timedelta(hours=23), RetentionAction.HOT),
        (timedelta(days=1), RetentionAction.WARM),
        (timedelta(days=7), RetentionAction.ARCHIVE),
        (timedelta(days=30), RetentionAction.ARCHIVE_HOLD),
    ],
)
def test_retention_tier_boundaries_are_deterministic(age, expected):
    decision = evaluate_retention(
        record_id="raw-1",
        recorded_at=NOW,
        as_of=NOW + age,
        rule=rule(),
    )

    assert decision.action is expected
    assert not decision.deletion_allowed


def test_verified_replay_compaction_makes_expired_source_delete_candidate():
    decision = evaluate_retention(
        record_id="raw-1",
        recorded_at=NOW,
        as_of=NOW + timedelta(days=31),
        rule=rule(),
        compaction_manifest=manifest(),
    )

    assert decision.action is RetentionAction.DELETE_CANDIDATE
    assert decision.deletion_allowed


@pytest.mark.parametrize(
    "compaction_manifest",
    [
        manifest(verified=False),
        manifest(data_class=RetentionDataClass.NORMALIZED),
        None,
    ],
)
def test_deletion_is_blocked_without_matching_verified_replay(
    compaction_manifest,
):
    decision = evaluate_retention(
        record_id="raw-1",
        recorded_at=NOW,
        as_of=NOW + timedelta(days=31),
        rule=rule(),
        compaction_manifest=compaction_manifest,
    )

    assert decision.action is RetentionAction.ARCHIVE_HOLD
    assert not decision.deletion_allowed


def test_policy_set_requires_every_replay_data_class_once():
    rules = tuple(rule(data_class, False) for data_class in RetentionDataClass)
    policy = RetentionPolicySet("1.0", rules)

    assert tuple(item.data_class for item in policy.rules) == tuple(
        sorted(REQUIRED_RETENTION_DATA_CLASSES, key=lambda item: item.value)
    )
    assert policy.rule_for(RetentionDataClass.SIGNAL).data_class is (
        RetentionDataClass.SIGNAL
    )

    with pytest.raises(ValueError, match="missing data classes"):
        RetentionPolicySet("1.0", rules[:-1])


def test_compaction_manifest_is_deterministic_and_cannot_self_reference():
    compacted = manifest()

    assert compacted.source_record_ids == ("raw-1", "raw-2")

    with pytest.raises(ValueError, match="source records"):
        CompactionManifest(
            "manifest-2",
            RetentionDataClass.RAW,
            ("same",),
            "same",
            "compact-v1",
            NOW,
            True,
        )


def test_future_record_age_is_rejected():
    with pytest.raises(ValueError, match="cannot precede"):
        evaluate_retention(
            record_id="raw-1",
            recorded_at=NOW + timedelta(microseconds=1),
            as_of=NOW,
            rule=rule(),
        )
