import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.domain import (
    CanonicalUniverseSnapshot,
    CanonicalUniverseSnapshotRecord,
    CapabilitySnapshot,
    CapabilitySourceState,
    InstrumentIdentity,
    LineageReference,
    LogicalMarketKey,
    MarketType,
    RecordKind,
    SelectionMembershipState,
    SelectionReason,
    SourceHealthState,
    SupportState,
    UniverseDecision,
    UniverseSourceHealth,
    UniverseMember,
)
from backend.storage import (
    AppendResult,
    CanonicalUniverseHistoryRepository,
    SQLitePhase0Store,
    StorageConflictError,
)


T0 = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


def record(snapshot_id="snapshot-1", *, effective_at=T0, available_at=T0, quality_state="available"):
    instrument = InstrumentIdentity(
        "venue-a",
        MarketType.PERPETUAL,
        "BTC",
        "USDT",
        "BTCUSDT-A",
    )
    key = LogicalMarketKey(
        "BTC",
        "USDT",
        MarketType.PERPETUAL,
        "USDT",
        "linear_perpetual",
    )
    member = UniverseMember(
        logical_market_key=key,
        instruments=(instrument,),
        state=SelectionMembershipState.ACTIVE,
        rank=1,
        aggregate_turnover=Decimal("123.45"),
        coverage=Decimal("0.75"),
        reasons=(SelectionReason.SELECTED_ACTIVE,),
        state_since=T0,
        qualification_since=T0,
    )
    snapshot = CanonicalUniverseSnapshot(
        snapshot_id=snapshot_id,
        effective_at=effective_at,
        available_at=available_at,
        created_at=effective_at + timedelta(seconds=1),
        selection_timestamp_semantics="explicit-as-of",
        members=(member,),
        universe_version="policy-v1",
    )
    decision = UniverseDecision(
        logical_market_key=key,
        rank=1,
        state=SelectionMembershipState.ACTIVE,
        aggregate_turnover=Decimal("123.45"),
        coverage=Decimal("0.75"),
        reasons=(SelectionReason.SELECTED_ACTIVE,),
    )
    return CanonicalUniverseSnapshotRecord(
        snapshot=snapshot,
        decisions=(decision,),
        input_lineage_references=(
            LineageReference(RecordKind.RAW, "raw:turnover-1", "1.0"),
            LineageReference(RecordKind.NORMALIZED, "normalized:metadata-1", "1.0"),
        ),
        capability_snapshot=CapabilitySnapshot(
            (CapabilitySourceState("venue-a", "turnover", SupportState.SUPPORTED),)
        ),
        source_health_coverage=(
            UniverseSourceHealth("venue-a", SourceHealthState.HEALTHY, Decimal("0.75")),
        ),
        quality_state=quality_state,
        coverage_state="eligible-notional",
    )


def test_canonical_record_serialization_preserves_selection_and_lineage_context():
    original = record()

    restored = CanonicalUniverseSnapshotRecord.from_json(original.to_json())

    assert restored == original
    assert restored.snapshot.created_at == T0 + timedelta(seconds=1)
    assert restored.snapshot_reference.record_kind is RecordKind.UNIVERSE_SNAPSHOT
    assert len(restored.input_lineage_references) == 2
    assert restored.capability_snapshot.states[0].support_state is SupportState.SUPPORTED
    assert restored.source_health_coverage[0].coverage == Decimal("0.75")
    assert restored.decisions[0].reasons == (SelectionReason.SELECTED_ACTIVE,)


def test_canonical_sqlite_append_replay_conflict_and_reopen(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    first_store = SQLitePhase0Store(database_path)
    original = record()

    assert isinstance(first_store.canonical_universe, CanonicalUniverseHistoryRepository)
    assert first_store.canonical_universe.append_canonical(original) is AppendResult.INSERTED
    assert first_store.canonical_universe.get_canonical(original.snapshot_reference) == original
    assert first_store.lineage.get(original.snapshot_reference) == original.lineage_record
    assert first_store.canonical_universe.append_canonical(original) is AppendResult.ALREADY_PRESENT

    reopened = SQLitePhase0Store(database_path)
    assert reopened.canonical_universe.get_canonical(original.snapshot_reference) == original
    assert reopened.canonical_universe.list_canonical_snapshots() == (original,)

    conflict = record(quality_state="degraded")
    with pytest.raises(StorageConflictError):
        reopened.canonical_universe.append_canonical(conflict)
    assert reopened.canonical_universe.get_canonical(original.snapshot_reference) == original


def test_canonical_sqlite_as_of_requires_effective_and_available_eligibility(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    older = record("snapshot-older", effective_at=T0 - timedelta(hours=1), available_at=T0 - timedelta(hours=1))
    future_known = record("snapshot-future-known", effective_at=T0 - timedelta(hours=2), available_at=T0 + timedelta(seconds=1))
    newer = record("snapshot-newer", effective_at=T0 + timedelta(hours=1), available_at=T0 + timedelta(hours=1))
    for item in (newer, future_known, older):
        assert store.canonical_universe.append_canonical(item) is AppendResult.INSERTED

    assert store.canonical_universe.get_canonical_as_of("canonical-universe", T0) == older
    assert store.canonical_universe.get_canonical_as_of("canonical-universe", T0 - timedelta(hours=1, microseconds=1)) is None
    assert store.canonical_universe.get_canonical_as_of("canonical-universe", T0 + timedelta(hours=2)) == newer


def test_canonical_append_is_atomic_and_does_not_touch_legacy_universe_rows(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    canonical = record()
    assert store.canonical_universe.append_canonical(canonical) is AppendResult.INSERTED
    failed = record("snapshot-failed", effective_at=T0 + timedelta(minutes=1), available_at=T0 + timedelta(minutes=1))
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """
            CREATE TRIGGER fail_canonical_insert
            BEFORE INSERT ON phase0_canonical_universe
            BEGIN
                SELECT RAISE(ABORT, 'forced canonical failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced canonical failure"):
        store.canonical_universe.append_canonical(failed)

    reopened = SQLitePhase0Store(database_path)
    assert reopened.canonical_universe.get_canonical(canonical.snapshot_reference) == canonical
    assert reopened.canonical_universe.get_canonical(failed.snapshot_reference) is None
    with sqlite3.connect(database_path) as connection:
        canonical_count = connection.execute(
            "SELECT count(*) FROM phase0_canonical_universe"
        ).fetchone()[0]
        legacy_count = connection.execute(
            "SELECT count(*) FROM phase0_universe"
        ).fetchone()[0]
    assert canonical_count == 1
    assert legacy_count == 0
