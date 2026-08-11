import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    CompactionManifest,
    InstrumentIdentity,
    LineageRecord,
    LineageReference,
    MarketType,
    RecordKind,
    RetentionAction,
    RetentionDataClass,
    RetentionRule,
    TransformationProvenance,
    evaluate_retention,
)
from backend.storage import (
    AppendResult,
    CompactionManifestRepository,
    RawStoredRecord,
    SQLitePhase0Store,
    StorageConflictError,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


def raw_record(record_id: str) -> RawStoredRecord:
    reference = LineageReference(RecordKind.RAW, record_id, "1.0")
    lineage = LineageRecord(
        reference=reference,
        transformation=TransformationProvenance("fixture.raw", "1.0"),
        parents=(),
        instrument=BTC,
        source="fixture:raw",
        venue="binance",
    )
    return RawStoredRecord(lineage, b"raw-bytes", "application/octet-stream")


def manifest(
    manifest_id: str,
    *,
    data_class: RetentionDataClass = RetentionDataClass.RAW,
    sources: tuple[str, ...] = ("raw:source",),
    compacted_id: str = "raw:compacted",
    created_at: datetime = NOW,
    replay_verified: bool = True,
) -> CompactionManifest:
    return CompactionManifest(
        manifest_id=manifest_id,
        data_class=data_class,
        source_record_ids=sources,
        compacted_record_id=compacted_id,
        transformation_version="compact-v1",
        created_at=created_at,
        replay_verified=replay_verified,
    )


def test_manifest_round_trip_idempotency_conflict_and_stable_order(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    first_store = SQLitePhase0Store(database_path)
    second = manifest("manifest:2", sources=("external:2",))
    first = manifest("manifest:1", sources=("external:1",))

    assert isinstance(
        first_store.compaction_manifests,
        CompactionManifestRepository,
    )
    assert (
        first_store.compaction_manifests.append(second)
        is AppendResult.INSERTED
    )
    assert first_store.compaction_manifests.append(first) is AppendResult.INSERTED
    assert first_store.compaction_manifests.get(first.manifest_id) == first
    assert first_store.compaction_manifests.get("missing") is None
    assert first_store.compaction_manifests.list_manifests() == (first, second)

    reopened = SQLitePhase0Store(database_path)
    assert reopened.compaction_manifests.get(first.manifest_id) == first
    assert (
        reopened.compaction_manifests.append(first)
        is AppendResult.ALREADY_PRESENT
    )
    conflicting = manifest(
        first.manifest_id,
        sources=first.source_record_ids,
        replay_verified=False,
    )
    with pytest.raises(StorageConflictError):
        reopened.compaction_manifests.append(conflicting)
    assert first_store.compaction_manifests.get(first.manifest_id) == first
    assert not hasattr(first_store.compaction_manifests, "delete")


def test_manifest_domain_duplicate_and_self_reference_guards_remain_active():
    with pytest.raises(ValueError, match="duplicates"):
        manifest("manifest:duplicate", sources=("raw:1", "raw:1"))
    with pytest.raises(ValueError, match="compacted record"):
        manifest(
            "manifest:self",
            sources=("raw:compacted",),
            compacted_id="raw:compacted",
        )
    with pytest.raises(ValueError, match="non-empty"):
        manifest("manifest:malformed", sources=(" ",))


def test_manifest_validates_local_data_class_but_allows_external_sources(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    local_raw = raw_record("raw:local")
    store.raw.append(local_raw)
    matching = manifest("manifest:matching", sources=("raw:local",))
    external = manifest("manifest:external", sources=("archive:external",))

    assert store.compaction_manifests.append(matching) is AppendResult.INSERTED
    assert store.compaction_manifests.append(external) is AppendResult.INSERTED

    mismatched = manifest(
        "manifest:mismatch",
        data_class=RetentionDataClass.NORMALIZED,
        sources=("raw:local",),
    )
    with pytest.raises(StorageConflictError, match="data class mismatch"):
        store.compaction_manifests.append(mismatched)
    assert store.compaction_manifests.get(mismatched.manifest_id) is None


def test_manifest_source_failure_rolls_back_header_and_children(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    item = manifest(
        "manifest:rollback",
        sources=("external:1", "external:2"),
    )
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            CREATE TRIGGER fail_manifest_source
            BEFORE INSERT ON phase0_compaction_source
            BEGIN
                SELECT RAISE(ABORT, 'forced manifest source failure');
            END
            """
        )

    with pytest.raises(
        sqlite3.IntegrityError,
        match="forced manifest source failure",
    ):
        store.compaction_manifests.append(item)

    reopened = SQLitePhase0Store(database_path)
    assert reopened.compaction_manifests.get(item.manifest_id) is None
    with sqlite3.connect(database_path) as connection:
        header_count = connection.execute(
            "SELECT count(*) FROM phase0_compaction_manifest"
        ).fetchone()[0]
        source_count = connection.execute(
            "SELECT count(*) FROM phase0_compaction_source"
        ).fetchone()[0]
    assert header_count == 0
    assert source_count == 0


def test_persisted_manifest_retention_evidence_never_deletes_data(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    rule = RetentionRule(
        data_class=RetentionDataClass.RAW,
        hot_for=timedelta(days=1),
        warm_for=timedelta(days=1),
        archive_for=timedelta(days=1),
        allow_compacted_source_deletion=True,
    )
    recorded_at = NOW - timedelta(days=10)
    verified = manifest(
        "manifest:verified",
        sources=("raw:expired",),
        created_at=NOW - timedelta(days=1),
    )
    unverified = manifest(
        "manifest:unverified",
        sources=("raw:expired",),
        created_at=NOW - timedelta(days=1),
        replay_verified=False,
    )
    wrong_source = manifest(
        "manifest:wrong-source",
        sources=("raw:other",),
        created_at=NOW - timedelta(days=1),
    )
    wrong_class = manifest(
        "manifest:wrong-class",
        data_class=RetentionDataClass.NORMALIZED,
        sources=("raw:expired",),
        created_at=NOW - timedelta(days=1),
    )
    future = manifest(
        "manifest:future",
        sources=("raw:expired",),
        created_at=NOW + timedelta(microseconds=1),
    )
    for item in (verified, unverified, wrong_source, wrong_class, future):
        store.compaction_manifests.append(item)

    def decision(item):
        persisted = (
            None
            if item is None
            else store.compaction_manifests.get(item.manifest_id)
        )
        return evaluate_retention(
            record_id="raw:expired",
            recorded_at=recorded_at,
            as_of=NOW,
            rule=rule,
            compaction_manifest=persisted,
        )

    assert decision(None).action is RetentionAction.ARCHIVE_HOLD
    assert decision(verified).action is RetentionAction.DELETE_CANDIDATE
    assert decision(verified).deletion_allowed is True
    for item in (unverified, wrong_source, wrong_class, future):
        result = decision(item)
        assert result.action is RetentionAction.ARCHIVE_HOLD
        assert result.deletion_allowed is False

    assert store.raw.list_records() == ()
    assert not hasattr(store.compaction_manifests, "delete")
