import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    EvidenceEnvelope,
    EvidenceStatus,
    InstrumentIdentity,
    LineageRecord,
    LineageReference,
    MarketType,
    RecordKind,
    TransformationProvenance,
)
from backend.storage import (
    AppendResult,
    LineageCycleError,
    LineageRepository,
    MissingParentError,
    NormalizedEvidenceRecord,
    NormalizedEvidenceRepository,
    RawRecordRepository,
    RawStoredRecord,
    SQLITE_PHASE0_SCHEMA_VERSION,
    SQLiteLineageRepository,
    SQLiteNormalizedEvidenceRepository,
    SQLitePhase0Database,
    SQLitePhase0Store,
    SQLiteRawRecordRepository,
    SQLiteSchemaError,
    StorageConflictError,
)


UTC_TIME = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
BTC = InstrumentIdentity(
    venue="binance",
    market_type=MarketType.PERPETUAL,
    base_asset="BTC",
    quote_asset="USDT",
    venue_symbol="BTCUSDT",
)


def reference(kind: RecordKind, record_id: str) -> LineageReference:
    return LineageReference(kind, record_id, "1.0")


def lineage(
    kind: RecordKind,
    record_id: str,
    parents: tuple[LineageReference, ...] = (),
) -> LineageRecord:
    return LineageRecord(
        reference=reference(kind, record_id),
        transformation=TransformationProvenance("fixture.transform", "1.0"),
        parents=parents,
        instrument=BTC,
        source="fixture:source",
        venue="binance",
    )


def evidence(
    available_at: datetime,
    price: str = "60000",
) -> EvidenceEnvelope:
    return EvidenceEnvelope(
        value={"price": price},
        event_time=UTC_TIME,
        available_at=available_at,
        received_at=available_at + timedelta(milliseconds=1),
        source="fixture:evidence",
        venue="binance",
        source_count=1,
        freshness_ms=0,
        quality_score=1.0,
        coverage_score=1.0,
        status=EvidenceStatus.FRESH,
    )


def repositories(tmp_path):
    database = SQLitePhase0Database(tmp_path / "phase0.sqlite3")
    return (
        database,
        SQLiteLineageRepository(database),
        SQLiteRawRecordRepository(database),
        SQLiteNormalizedEvidenceRepository(database),
    )


def test_store_requires_explicit_isolated_path_and_implements_protocols(tmp_path):
    database_path = tmp_path / "isolated.sqlite3"
    store = SQLitePhase0Store(database_path)

    assert database_path.is_file()
    assert store.database.path == database_path
    assert isinstance(store.lineage, LineageRepository)
    assert isinstance(store.raw, RawRecordRepository)
    assert isinstance(store.normalized, NormalizedEvidenceRepository)

    with pytest.raises(ValueError, match="trades.db"):
        SQLitePhase0Store(tmp_path / "trades.db")
    assert not (tmp_path / "trades.db").exists()

    with sqlite3.connect(database_path) as connection:
        version = connection.execute(
            "SELECT schema_version FROM phase0_schema_meta"
        ).fetchone()[0]
    assert version == SQLITE_PHASE0_SCHEMA_VERSION


def test_raw_append_read_replay_conflict_and_stable_order(tmp_path):
    _, _, repository, _ = repositories(tmp_path)
    second = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:2"),
        b'{"price":"61000"}',
        "application/json",
    )
    first = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:1"),
        b'{"price":"60000"}',
        "application/json",
    )

    assert repository.append(second) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.ALREADY_PRESENT
    assert repository.get(first.reference) == first
    assert repository.get(reference(RecordKind.RAW, "missing")) is None
    assert repository.list_records() == (first, second)

    conflicting = RawStoredRecord(
        first.lineage,
        b'{"price":"99999"}',
        "application/json",
    )
    with pytest.raises(StorageConflictError, match="raw%3A1"):
        repository.append(conflicting)


def test_concurrent_exact_raw_replays_remain_idempotent(tmp_path):
    _, _, repository, _ = repositories(tmp_path)
    record = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:concurrent"),
        b"payload",
        "application/octet-stream",
    )

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = tuple(executor.map(repository.append, (record,) * 8))

    assert results.count(AppendResult.INSERTED) == 1
    assert results.count(AppendResult.ALREADY_PRESENT) == 7
    assert repository.get(record.reference) == record


def test_record_schema_version_remains_part_of_canonical_identity(tmp_path):
    _, _, repository, _ = repositories(tmp_path)
    first = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:same-id"),
        b"v1",
        "application/octet-stream",
    )
    second_lineage = LineageRecord(
        reference=LineageReference(RecordKind.RAW, "raw:same-id", "2.0"),
        transformation=TransformationProvenance("fixture.transform", "2.0"),
        parents=(),
        instrument=BTC,
        source="fixture:source",
        venue="binance",
    )
    second = RawStoredRecord(
        second_lineage,
        b"v2",
        "application/octet-stream",
    )

    assert repository.append(first) is AppendResult.INSERTED
    assert repository.append(second) is AppendResult.INSERTED
    assert repository.get(first.reference) == first
    assert repository.get(second.reference) == second


def test_reopen_and_second_instance_preserve_raw_conflict_semantics(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    first_store = SQLitePhase0Store(database_path)
    record = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:durable"),
        b"\x00\xffdurable\x00",
        "application/octet-stream",
    )
    assert first_store.raw.append(record) is AppendResult.INSERTED

    second_store = SQLitePhase0Store(database_path)
    assert second_store.raw.get(record.reference) == record
    assert second_store.raw.append(record) is AppendResult.ALREADY_PRESENT

    conflicting = RawStoredRecord(
        record.lineage,
        b"different",
        "application/octet-stream",
    )
    with pytest.raises(StorageConflictError):
        second_store.raw.append(conflicting)
    assert first_store.raw.get(record.reference) == record


def test_normalized_append_read_replay_conflict_and_stable_order(tmp_path):
    _, _, _, repository = repositories(tmp_path)
    raw_reference = reference(RecordKind.RAW, "raw:1")
    second = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:2", (raw_reference,)),
        evidence(UTC_TIME, "61000"),
    )
    first = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:1", (raw_reference,)),
        evidence(UTC_TIME, "60000"),
    )

    assert repository.append(second) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.INSERTED
    assert repository.append(first) is AppendResult.ALREADY_PRESENT
    assert repository.get(first.reference) == first
    assert repository.list_records() == (first, second)

    conflicting = NormalizedEvidenceRecord(
        first.lineage,
        evidence(UTC_TIME, "99999"),
    )
    with pytest.raises(StorageConflictError, match="normalized%3A1"):
        repository.append(conflicting)


def test_as_of_boundary_is_enforced_in_sql_before_deserialization(tmp_path):
    database, _, _, repository = repositories(tmp_path)
    raw_reference = reference(RecordKind.RAW, "raw:1")
    known = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:known", (raw_reference,)),
        evidence(UTC_TIME - timedelta(seconds=1)),
    )
    future = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:future", (raw_reference,)),
        evidence(UTC_TIME + timedelta(seconds=1)),
    )
    repository.append(future)
    repository.append(known)

    # If Python fetched every row and filtered afterward, this future row would
    # fail JSON decoding.  SQL must exclude it before domain reconstruction.
    with sqlite3.connect(database.path) as connection:
        connection.execute(
            "UPDATE phase0_normalized SET evidence_json = ? WHERE reference_id = ?",
            ("not-json", future.reference.canonical_id),
        )

    assert repository.list_as_of(UTC_TIME) == (known,)


def test_as_of_exact_boundary_timezone_and_eligibility_fields(tmp_path):
    _, _, _, repository = repositories(tmp_path)
    raw_reference = reference(RecordKind.RAW, "raw:1")
    before = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:before", (raw_reference,)),
        evidence(UTC_TIME - timedelta(microseconds=1), "before"),
    )
    equal = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:equal", (raw_reference,)),
        evidence(UTC_TIME, "equal"),
    )
    future_available = EvidenceEnvelope(
        value={"price": "future"},
        event_time=UTC_TIME - timedelta(days=1),
        available_at=UTC_TIME + timedelta(microseconds=1),
        received_at=UTC_TIME - timedelta(days=2),
        source="fixture:evidence",
        venue="binance",
        source_count=1,
        freshness_ms=0,
        quality_score=1.0,
        coverage_score=1.0,
        status=EvidenceStatus.FRESH,
    )
    future = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:future", (raw_reference,)),
        future_available,
    )
    unavailable = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:unknown", (raw_reference,)),
        EvidenceEnvelope(
            value=None,
            event_time=UTC_TIME - timedelta(days=3),
            available_at=None,
            received_at=UTC_TIME - timedelta(days=3),
            source="fixture:evidence",
            venue="binance",
            source_count=0,
            freshness_ms=None,
            quality_score=None,
            coverage_score=None,
            status=EvidenceStatus.MISSING,
        ),
    )
    for record in (future, unavailable, equal, before):
        repository.append(record)

    plus_six = timezone(timedelta(hours=6))
    equivalent_local_time = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)
    assert repository.list_as_of(equivalent_local_time) == (before, equal)
    with pytest.raises(ValueError, match="timezone-aware"):
        repository.list_as_of(UTC_TIME.replace(tzinfo=None))


def test_lineage_traversal_missing_parent_cycle_and_order(tmp_path):
    _, repository, _, _ = repositories(tmp_path)
    raw = lineage(RecordKind.RAW, "raw:1")
    normalized = lineage(
        RecordKind.NORMALIZED,
        "normalized:1",
        (raw.reference,),
    )
    feature = lineage(RecordKind.FEATURE, "feature:1", (normalized.reference,))
    signal = lineage(RecordKind.SIGNAL, "signal:1", (feature.reference,))
    for item in (signal, feature, normalized, raw):
        repository.append(item)

    assert repository.traverse_backwards(signal.reference) == (
        signal,
        feature,
        normalized,
        raw,
    )

    missing = lineage(
        RecordKind.FEATURE,
        "feature:missing",
        (reference(RecordKind.RAW, "missing"),),
    )
    repository.append(missing)
    with pytest.raises(MissingParentError, match="missing"):
        repository.traverse_backwards(missing.reference)

    first_reference = reference(RecordKind.FEATURE, "feature:cycle-1")
    second_reference = reference(RecordKind.FEATURE, "feature:cycle-2")
    first = lineage(RecordKind.FEATURE, "feature:cycle-1", (second_reference,))
    second = lineage(RecordKind.FEATURE, "feature:cycle-2", (first_reference,))
    repository.append(first)
    repository.append(second)
    with pytest.raises(LineageCycleError, match="feature"):
        repository.traverse_backwards(first_reference)


def test_multiple_parent_lineage_is_persisted_and_traversed_deterministically(
    tmp_path,
):
    _, repository, _, _ = repositories(tmp_path)
    first = lineage(RecordKind.RAW, "raw:1")
    second = lineage(RecordKind.RAW, "raw:2")
    feature = lineage(
        RecordKind.FEATURE,
        "feature:multi",
        (second.reference, first.reference),
    )
    for record in (second, feature, first):
        repository.append(record)

    assert repository.get(feature.reference) == feature
    assert repository.traverse_backwards(feature.reference) == (
        feature,
        first,
        second,
    )


def test_raw_payload_and_lineage_roll_back_as_one_transaction(tmp_path):
    database, lineage_repository, raw_repository, _ = repositories(tmp_path)
    record = RawStoredRecord(
        lineage(RecordKind.RAW, "raw:rollback"),
        b"payload",
        "application/octet-stream",
    )
    with sqlite3.connect(database.path) as connection:
        connection.execute(
            """
            CREATE TRIGGER force_raw_failure
            BEFORE INSERT ON phase0_raw
            BEGIN
                SELECT RAISE(ABORT, 'forced raw failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced raw failure"):
        raw_repository.append(record)

    assert lineage_repository.get(record.reference) is None
    reopened = SQLitePhase0Store(database.path)
    assert reopened.lineage.get(record.reference) is None
    assert reopened.raw.get(record.reference) is None


def test_normalized_payload_and_lineage_roll_back_as_one_transaction(tmp_path):
    database, lineage_repository, _, normalized_repository = repositories(tmp_path)
    raw_reference = reference(RecordKind.RAW, "raw:parent")
    record = NormalizedEvidenceRecord(
        lineage(
            RecordKind.NORMALIZED,
            "normalized:rollback",
            (raw_reference,),
        ),
        evidence(UTC_TIME),
    )
    with sqlite3.connect(database.path) as connection:
        connection.execute(
            """
            CREATE TRIGGER force_normalized_failure
            BEFORE INSERT ON phase0_normalized
            BEGIN
                SELECT RAISE(ABORT, 'forced normalized failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced normalized failure"):
        normalized_repository.append(record)

    assert lineage_repository.get(record.reference) is None
    reopened = SQLitePhase0Store(database.path)
    assert reopened.lineage.get(record.reference) is None
    assert reopened.normalized.get(record.reference) is None


def test_schema_version_mismatch_fails_closed(tmp_path):
    database = SQLitePhase0Database(tmp_path / "phase0.sqlite3")
    with sqlite3.connect(database.path) as connection:
        connection.execute(
            "UPDATE phase0_schema_meta SET schema_version = '999.0'"
        )

    with pytest.raises(SQLiteSchemaError, match="incompatible"):
        SQLitePhase0Database(database.path)


def test_unmanaged_existing_database_is_not_modified(tmp_path):
    database_path = tmp_path / "legacy.sqlite3"
    with sqlite3.connect(database_path) as connection:
        connection.execute("CREATE TABLE legacy_journal(id INTEGER PRIMARY KEY)")

    with pytest.raises(SQLiteSchemaError, match="not empty"):
        SQLitePhase0Database(database_path)

    with sqlite3.connect(database_path) as connection:
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    assert tables == {"legacy_journal"}
