import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    EvidenceEnvelope,
    EvidenceStatus,
    InstrumentHistoryEvent,
    InstrumentHistoryRecord,
    InstrumentIdentity,
    LineageRecord,
    LineageReference,
    MarketType,
    RecordKind,
    TransformationProvenance,
    UniverseMembership,
    UniverseMembershipState,
    UniverseSnapshot,
)
from backend.storage import (
    AppendResult,
    InstrumentHistoryRepository,
    NormalizedEvidenceRecord,
    RawStoredRecord,
    SQLITE_PHASE0_SCHEMA_VERSION,
    SQLitePhase0Store,
    SQLiteSchemaError,
    StorageConflictError,
    UniverseHistoryRepository,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
BTC_OLD = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT_OLD",
)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
BTC_FUTURE = InstrumentIdentity(
    "binance",
    MarketType.FUTURE,
    "BTC",
    "USDT",
    "BTCUSDT_260925",
)
ETH_SPOT = InstrumentIdentity(
    "binance",
    MarketType.SPOT,
    "ETH",
    "USDT",
    "ETHUSDT",
)


def reference(kind: RecordKind, record_id: str) -> LineageReference:
    return LineageReference(kind, record_id, "1.0")


def raw_lineage(record_id: str) -> LineageRecord:
    return LineageRecord(
        reference=reference(RecordKind.RAW, record_id),
        transformation=TransformationProvenance("fixture.raw", "1.0"),
        parents=(),
        instrument=BTC,
        source="fixture:raw",
        venue="binance",
    )


def normalized_lineage(record_id: str, parent: LineageReference) -> LineageRecord:
    return LineageRecord(
        reference=reference(RecordKind.NORMALIZED, record_id),
        transformation=TransformationProvenance("fixture.normalize", "1.0"),
        parents=(parent,),
        instrument=BTC,
        source="fixture:normalized",
        venue="binance",
    )


def snapshot(
    record_id: str,
    effective_at: datetime = NOW,
    available_at: datetime = NOW,
    memberships: tuple[UniverseMembership, ...] | None = None,
    version: str = "1.0",
) -> UniverseSnapshot:
    if memberships is None:
        memberships = (
            UniverseMembership(BTC, UniverseMembershipState.ACTIVE, 1),
            UniverseMembership(ETH_SPOT, UniverseMembershipState.BUFFER, 2),
        )
    return UniverseSnapshot(
        reference=reference(RecordKind.UNIVERSE_SNAPSHOT, record_id),
        universe_name="top-50",
        universe_version=version,
        effective_at=effective_at,
        available_at=available_at,
        memberships=memberships,
    )


def history(
    record_id: str,
    event: InstrumentHistoryEvent,
    instrument: InstrumentIdentity = BTC,
    *,
    effective_at: datetime = NOW,
    available_at: datetime = NOW,
    eligible: bool = True,
    previous: InstrumentIdentity | None = None,
    reason: str | None = None,
    source: str = "fixture:exchange-info",
) -> InstrumentHistoryRecord:
    return InstrumentHistoryRecord(
        record_id=record_id,
        instrument_series_id="binance-btc-usdt-series",
        instrument=instrument,
        event=event,
        effective_at=effective_at,
        available_at=available_at,
        eligible=eligible,
        source=source,
        previous_instrument=previous,
        reason=reason,
    )


def downgrade_current_store_to_v1(database_path) -> None:
    drop_order = (
        "phase0_compaction_source",
        "phase0_compaction_manifest",
        "phase0_universe_membership",
        "phase0_universe",
        "phase0_instrument_history",
        "phase0_record_catalog",
    )
    with sqlite3.connect(database_path) as connection:
        for table_name in drop_order:
            connection.execute(f"DROP TABLE {table_name}")
        connection.execute(
            "UPDATE phase0_schema_meta SET schema_version = '1.0'"
        )


def test_schema_v1_migrates_atomically_and_preserves_v1_records(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    original = SQLitePhase0Store(database_path)
    raw = RawStoredRecord(
        raw_lineage("raw:migration"),
        b"migration-bytes",
        "application/octet-stream",
    )
    normalized = NormalizedEvidenceRecord(
        normalized_lineage("normalized:migration", raw.reference),
        EvidenceEnvelope(
            value={"price": "60000"},
            event_time=NOW,
            available_at=NOW,
            received_at=NOW,
            source="fixture:evidence",
            venue="binance",
            source_count=1,
            freshness_ms=0,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        ),
    )
    original.raw.append(raw)
    original.normalized.append(normalized)
    downgrade_current_store_to_v1(database_path)

    migrated = SQLitePhase0Store(database_path)

    assert migrated.raw.get(raw.reference) == raw
    assert migrated.normalized.get(normalized.reference) == normalized
    assert migrated.lineage.get(normalized.reference) == normalized.lineage
    with sqlite3.connect(database_path) as connection:
        version = connection.execute(
            "SELECT schema_version FROM phase0_schema_meta"
        ).fetchone()[0]
        catalog_count = connection.execute(
            "SELECT count(*) FROM phase0_record_catalog"
        ).fetchone()[0]
    assert version == SQLITE_PHASE0_SCHEMA_VERSION
    assert catalog_count == 2


def test_schema_migration_failure_rolls_back_all_new_tables(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    SQLitePhase0Store(database_path)
    downgrade_current_store_to_v1(database_path)
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            CREATE TRIGGER fail_schema_upgrade
            BEFORE UPDATE ON phase0_schema_meta
            BEGIN
                SELECT RAISE(ABORT, 'forced migration failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced migration failure"):
        SQLitePhase0Store(database_path)

    with sqlite3.connect(database_path) as connection:
        tables = {
            row[0]
            for row in connection.execute(
                """
                SELECT name FROM sqlite_master
                WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                """
            )
        }
        version = connection.execute(
            "SELECT schema_version FROM phase0_schema_meta"
        ).fetchone()[0]
    assert tables == {
        "phase0_schema_meta",
        "phase0_lineage",
        "phase0_raw",
        "phase0_normalized",
    }
    assert version == "1.0"


def test_universe_round_trip_idempotency_conflict_and_multi_instance(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    first_store = SQLitePhase0Store(database_path)
    original = snapshot("universe:1")

    assert isinstance(first_store.universe, UniverseHistoryRepository)
    assert first_store.universe.append(original) is AppendResult.INSERTED
    assert first_store.universe.get(original.reference) == original
    assert first_store.universe.get(
        reference(RecordKind.UNIVERSE_SNAPSHOT, "missing")
    ) is None
    assert original.memberships[0].state is UniverseMembershipState.ACTIVE
    assert original.memberships[1].state is UniverseMembershipState.BUFFER
    assert original.memberships[0].instrument.market_type is MarketType.PERPETUAL
    assert original.memberships[1].instrument.market_type is MarketType.SPOT

    second_store = SQLitePhase0Store(database_path)
    assert second_store.universe.get(original.reference) == original
    assert second_store.universe.append(original) is AppendResult.ALREADY_PRESENT

    conflicting = snapshot(
        "universe:1",
        memberships=(
            UniverseMembership(BTC, UniverseMembershipState.BUFFER, 1),
        ),
    )
    with pytest.raises(StorageConflictError):
        second_store.universe.append(conflicting)
    assert first_store.universe.get(original.reference) == original


def test_universe_as_of_boundaries_ordering_and_sql_leakage_prevention(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    older = snapshot("universe:older", NOW - timedelta(hours=2), NOW)
    tie_low = snapshot("universe:tie-a", NOW - timedelta(hours=1), NOW)
    tie_high = snapshot("universe:tie-z", NOW - timedelta(hours=1), NOW)
    future_effective = snapshot(
        "universe:future-effective",
        NOW + timedelta(microseconds=1),
        NOW - timedelta(days=1),
    )
    future_known = snapshot(
        "universe:future-known",
        NOW - timedelta(days=1),
        NOW + timedelta(microseconds=1),
    )
    for item in (future_known, tie_low, older, future_effective, tie_high):
        store.universe.append(item)

    with sqlite3.connect(database_path) as connection:
        connection.execute(
            "UPDATE phase0_universe SET payload_json = ? WHERE reference_id = ?",
            ("not-json", future_known.reference.canonical_id),
        )

    plus_six = timezone(timedelta(hours=6))
    local_now = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)
    assert store.universe.get_as_of("TOP-50", local_now) == tie_high
    assert store.universe.get_as_of(
        "top-50",
        NOW - timedelta(microseconds=1),
    ) is None
    with pytest.raises(ValueError, match="timezone-aware"):
        store.universe.get_as_of("top-50", NOW.replace(tzinfo=None))


def test_universe_exact_effective_and_available_boundaries_are_inclusive(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    boundary = snapshot("universe:boundary", NOW, NOW)
    store.universe.append(boundary)

    assert store.universe.get_as_of("top-50", NOW) == boundary
    assert store.universe.get_as_of(
        "top-50",
        NOW - timedelta(microseconds=1),
    ) is None


def test_universe_header_membership_failure_rolls_back_everything(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    item = snapshot("universe:rollback")
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            CREATE TRIGGER fail_universe_membership
            BEFORE INSERT ON phase0_universe_membership
            BEGIN
                SELECT RAISE(ABORT, 'forced membership failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced membership failure"):
        store.universe.append(item)

    reopened = SQLitePhase0Store(database_path)
    assert reopened.universe.get(item.reference) is None
    with sqlite3.connect(database_path) as connection:
        catalog_count = connection.execute(
            "SELECT count(*) FROM phase0_record_catalog WHERE record_id = ?",
            (item.reference.record_id,),
        ).fetchone()[0]
    assert catalog_count == 0


def test_all_instrument_history_events_round_trip_in_stable_order(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    records = (
        history("history-listed", InstrumentHistoryEvent.LISTED, BTC_OLD),
        history(
            "history-renamed",
            InstrumentHistoryEvent.RENAMED,
            BTC,
            effective_at=NOW + timedelta(minutes=1),
            available_at=NOW + timedelta(minutes=1),
            previous=BTC_OLD,
        ),
        history(
            "history-migrated",
            InstrumentHistoryEvent.CONTRACT_MIGRATED,
            BTC_FUTURE,
            effective_at=NOW + timedelta(minutes=2),
            available_at=NOW + timedelta(minutes=2),
            previous=BTC,
        ),
        history(
            "history-delisted",
            InstrumentHistoryEvent.DELISTED,
            BTC_FUTURE,
            effective_at=NOW + timedelta(minutes=3),
            available_at=NOW + timedelta(minutes=3),
            eligible=False,
            reason="venue delisting",
        ),
        history(
            "history-eligibility",
            InstrumentHistoryEvent.ELIGIBILITY_CHANGED,
            BTC_FUTURE,
            effective_at=NOW + timedelta(minutes=4),
            available_at=NOW + timedelta(minutes=4),
            eligible=False,
            reason="liquidity gate",
        ),
    )
    assert isinstance(store.instrument_history, InstrumentHistoryRepository)
    for record in reversed(records):
        assert store.instrument_history.append(record) is AppendResult.INSERTED
        assert store.instrument_history.get(record.record_id) == record
    assert store.instrument_history.list_records() == records


def test_instrument_as_of_sql_safety_reopen_and_multi_instance(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    first_store = SQLitePhase0Store(database_path)
    listed = history(
        "history-listed",
        InstrumentHistoryEvent.LISTED,
        BTC_OLD,
        effective_at=NOW - timedelta(hours=1),
        available_at=NOW - timedelta(hours=1),
    )
    renamed = history(
        "history-renamed",
        InstrumentHistoryEvent.RENAMED,
        BTC,
        effective_at=NOW - timedelta(minutes=1),
        available_at=NOW + timedelta(microseconds=1),
        previous=BTC_OLD,
    )
    first_store.instrument_history.append(renamed)
    first_store.instrument_history.append(listed)
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            UPDATE phase0_instrument_history
            SET payload_json = ?
            WHERE record_id = ?
            """,
            ("not-json", renamed.record_id),
        )

    plus_six = timezone(timedelta(hours=6))
    local_now = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)
    assert first_store.instrument_history.get_as_of(
        listed.instrument_series_id,
        local_now,
    ) == listed
    with pytest.raises(ValueError, match="timezone-aware"):
        first_store.instrument_history.get_as_of(
            listed.instrument_series_id,
            NOW.replace(tzinfo=None),
        )

    # Restore canonical content so reopen/idempotency can be tested separately.
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            "DELETE FROM phase0_instrument_history WHERE record_id = ?",
            (renamed.record_id,),
        )
        connection.execute(
            "DELETE FROM phase0_record_catalog WHERE record_id = ?",
            (renamed.record_id,),
        )
    second_store = SQLitePhase0Store(database_path)
    assert second_store.instrument_history.get(listed.record_id) == listed
    assert (
        second_store.instrument_history.append(listed)
        is AppendResult.ALREADY_PRESENT
    )
    conflicting = history(
        listed.record_id,
        InstrumentHistoryEvent.LISTED,
        BTC_OLD,
        effective_at=listed.effective_at,
        available_at=listed.available_at,
        source="different:source",
    )
    with pytest.raises(StorageConflictError):
        second_store.instrument_history.append(conflicting)
    assert first_store.instrument_history.get(listed.record_id) == listed


def test_instrument_exact_boundaries_and_future_delisting_do_not_leak(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    listed = history(
        "history-boundary",
        InstrumentHistoryEvent.LISTED,
        BTC,
        effective_at=NOW,
        available_at=NOW,
    )
    future_delisted = history(
        "history-future-delisted",
        InstrumentHistoryEvent.DELISTED,
        BTC,
        effective_at=NOW - timedelta(minutes=1),
        available_at=NOW + timedelta(microseconds=1),
        eligible=False,
        reason="future-known delisting",
    )
    store.instrument_history.append(future_delisted)
    store.instrument_history.append(listed)
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            UPDATE phase0_instrument_history
            SET payload_json = ?
            WHERE record_id = ?
            """,
            ("not-json", future_delisted.record_id),
        )

    assert store.instrument_history.get_as_of(
        listed.instrument_series_id,
        NOW,
    ) == listed
    assert store.instrument_history.get_as_of(
        listed.instrument_series_id,
        NOW - timedelta(microseconds=1),
    ) is None


def test_instrument_append_failure_rolls_back_catalog_and_record(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    record = history("history:rollback", InstrumentHistoryEvent.LISTED, BTC)
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            CREATE TRIGGER fail_instrument_history
            BEFORE INSERT ON phase0_instrument_history
            BEGIN
                SELECT RAISE(ABORT, 'forced instrument failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced instrument failure"):
        store.instrument_history.append(record)

    reopened = SQLitePhase0Store(database_path)
    assert reopened.instrument_history.get(record.record_id) is None
    with sqlite3.connect(database_path) as connection:
        catalog_count = connection.execute(
            "SELECT count(*) FROM phase0_record_catalog WHERE record_id = ?",
            (record.record_id,),
        ).fetchone()[0]
    assert catalog_count == 0


def test_partial_current_schema_fails_closed(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    SQLitePhase0Store(database_path)
    with sqlite3.connect(database_path) as connection:
        connection.execute("DROP TABLE phase0_universe_membership")

    with pytest.raises(SQLiteSchemaError, match="partial"):
        SQLitePhase0Store(database_path)
