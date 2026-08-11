import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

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
    UniverseMembership,
    UniverseMembershipState,
    UniverseSnapshot,
    canonical_utc,
    is_knowledge_eligible,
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
    StorageConflictError,
    UniverseHistoryRepository,
)


UTC_TIME = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
BTC = InstrumentIdentity(
    venue="binance",
    market_type=MarketType.PERPETUAL,
    base_asset="BTC",
    quote_asset="USDT",
    venue_symbol="BTCUSDT",
)
ETH = InstrumentIdentity(
    venue="binance",
    market_type=MarketType.PERPETUAL,
    base_asset="ETH",
    quote_asset="USDT",
    venue_symbol="ETHUSDT",
)


def reference(kind, record_id):
    return LineageReference(kind, record_id, "1.0")


def lineage(kind, record_id, parents=()):
    return LineageRecord(
        reference=reference(kind, record_id),
        transformation=TransformationProvenance("fixture.transform", "1.0"),
        parents=tuple(parents),
        instrument=BTC,
        source="fixture:source",
        venue="binance",
    )


def evidence(available_at):
    return EvidenceEnvelope(
        value={"price": "60000"},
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


class InMemoryLineageRepository:
    def __init__(self):
        self._records = {}

    def append(self, record):
        existing = self._records.get(record.reference)
        if existing is None:
            self._records[record.reference] = record
            return AppendResult.INSERTED
        if existing == record:
            return AppendResult.ALREADY_PRESENT
        raise StorageConflictError(record.reference.canonical_id)

    def get(self, item_reference):
        return self._records.get(item_reference)

    def list_records(self):
        return tuple(
            sorted(
                self._records.values(),
                key=lambda item: item.reference.canonical_id,
            )
        )

    def traverse_backwards(self, item_reference):
        result = []
        visiting = set()
        visited = set()

        def visit(current_reference):
            if current_reference in visiting:
                raise LineageCycleError(current_reference.canonical_id)
            if current_reference in visited:
                return
            current = self.get(current_reference)
            if current is None:
                raise MissingParentError(current_reference.canonical_id)
            visiting.add(current_reference)
            result.append(current)
            for parent in current.parents:
                visit(parent)
            visiting.remove(current_reference)
            visited.add(current_reference)

        visit(item_reference)
        return tuple(result)


class InMemoryRawRepository:
    def __init__(self):
        self._records = {}

    def append(self, record):
        existing = self._records.get(record.reference)
        if existing is None:
            self._records[record.reference] = record
            return AppendResult.INSERTED
        if existing == record:
            return AppendResult.ALREADY_PRESENT
        raise StorageConflictError(record.reference.canonical_id)

    def get(self, item_reference):
        return self._records.get(item_reference)

    def list_records(self):
        return tuple(
            sorted(
                self._records.values(),
                key=lambda item: item.reference.canonical_id,
            )
        )


class InMemoryNormalizedRepository(InMemoryRawRepository):
    def list_as_of(self, as_of):
        canonical_as_of = canonical_utc(as_of, "as_of")
        if canonical_as_of is None:
            raise ValueError("as_of is required")
        return tuple(
            item
            for item in self.list_records()
            if is_knowledge_eligible(item.evidence.available_at, canonical_as_of)
        )


class InMemoryUniverseRepository:
    def __init__(self):
        self._snapshots = {}

    def append(self, snapshot):
        existing = self._snapshots.get(snapshot.reference)
        if existing is None:
            self._snapshots[snapshot.reference] = snapshot
            return AppendResult.INSERTED
        if existing == snapshot:
            return AppendResult.ALREADY_PRESENT
        raise StorageConflictError(snapshot.reference.canonical_id)

    def get(self, item_reference):
        return self._snapshots.get(item_reference)

    def list_snapshots(self):
        return tuple(
            sorted(
                self._snapshots.values(),
                key=lambda item: (
                    item.effective_at,
                    item.available_at,
                    item.reference.canonical_id,
                ),
            )
        )

    def get_as_of(self, universe_name, as_of):
        canonical_as_of = canonical_utc(as_of, "as_of")
        if canonical_as_of is None:
            raise ValueError("as_of is required")
        normalized_name = universe_name.strip().casefold()
        eligible = tuple(
            snapshot
            for snapshot in self.list_snapshots()
            if snapshot.universe_name == normalized_name
            and snapshot.effective_at <= canonical_as_of
            and snapshot.available_at <= canonical_as_of
        )
        return eligible[-1] if eligible else None


def universe_snapshot(record_id, effective_at, available_at, instrument):
    return UniverseSnapshot(
        reference=reference(RecordKind.UNIVERSE_SNAPSHOT, record_id),
        universe_name="top-50",
        universe_version="1.0",
        effective_at=effective_at,
        available_at=available_at,
        memberships=(
            UniverseMembership(
                instrument,
                UniverseMembershipState.ACTIVE,
                1,
            ),
        ),
    )


def test_append_read_back_idempotency_conflict_and_missing_read():
    repository = InMemoryLineageRepository()
    original = lineage(RecordKind.RAW, "raw:1")

    assert repository.append(original) is AppendResult.INSERTED
    assert repository.append(original) is AppendResult.ALREADY_PRESENT
    assert repository.get(original.reference) == original
    assert repository.get(reference(RecordKind.RAW, "missing")) is None

    conflicting = LineageRecord(
        reference=original.reference,
        transformation=TransformationProvenance("different", "1.0"),
        parents=(),
    )
    with pytest.raises(StorageConflictError):
        repository.append(conflicting)


def test_raw_and_normalized_repository_protocols_and_read_back():
    raw_repository = InMemoryRawRepository()
    normalized_repository = InMemoryNormalizedRepository()
    raw = lineage(RecordKind.RAW, "raw:1")
    normalized = lineage(
        RecordKind.NORMALIZED,
        "normalized:1",
        (raw.reference,),
    )
    raw_stored = RawStoredRecord(raw, b'{"price":"60000"}', "application/json")
    normalized_stored = NormalizedEvidenceRecord(
        normalized,
        evidence(UTC_TIME),
    )

    assert isinstance(raw_repository, RawRecordRepository)
    assert isinstance(normalized_repository, NormalizedEvidenceRepository)
    assert raw_repository.append(raw_stored) is AppendResult.INSERTED
    assert normalized_repository.append(normalized_stored) is AppendResult.INSERTED
    assert raw_repository.get(raw.reference) == raw_stored
    assert normalized_repository.get(normalized.reference) == normalized_stored


def test_deterministic_query_ordering():
    repository = InMemoryLineageRepository()
    second = lineage(RecordKind.RAW, "raw:2")
    first = lineage(RecordKind.RAW, "raw:1")
    repository.append(second)
    repository.append(first)

    assert [item.reference.record_id for item in repository.list_records()] == [
        "raw:1",
        "raw:2",
    ]


def test_backward_traversal_from_signal_to_raw():
    repository = InMemoryLineageRepository()
    raw = lineage(RecordKind.RAW, "raw:1")
    normalized = lineage(
        RecordKind.NORMALIZED,
        "normalized:1",
        (raw.reference,),
    )
    feature = lineage(
        RecordKind.FEATURE,
        "feature:1",
        (normalized.reference,),
    )
    signal = lineage(
        RecordKind.SIGNAL,
        "signal:1",
        (feature.reference,),
    )
    for item in (raw, normalized, feature, signal):
        repository.append(item)

    traversal = repository.traverse_backwards(signal.reference)
    assert [item.reference.record_kind for item in traversal] == [
        RecordKind.SIGNAL,
        RecordKind.FEATURE,
        RecordKind.NORMALIZED,
        RecordKind.RAW,
    ]


def test_multiple_parent_traversal_is_deterministic():
    repository = InMemoryLineageRepository()
    first = lineage(RecordKind.RAW, "raw:1")
    second = lineage(RecordKind.RAW, "raw:2")
    feature = lineage(
        RecordKind.FEATURE,
        "feature:1",
        (second.reference, first.reference),
    )
    for item in (second, feature, first):
        repository.append(item)

    traversal = repository.traverse_backwards(feature.reference)
    assert [item.reference.record_id for item in traversal] == [
        "feature:1",
        "raw:1",
        "raw:2",
    ]


def test_missing_parent_is_surfaced():
    repository = InMemoryLineageRepository()
    feature = lineage(
        RecordKind.FEATURE,
        "feature:1",
        (reference(RecordKind.RAW, "missing"),),
    )
    repository.append(feature)

    with pytest.raises(MissingParentError, match="missing"):
        repository.traverse_backwards(feature.reference)


def test_cycle_is_detected_and_surfaced():
    repository = InMemoryLineageRepository()
    first_reference = reference(RecordKind.FEATURE, "feature:1")
    second_reference = reference(RecordKind.FEATURE, "feature:2")
    first = lineage(RecordKind.FEATURE, "feature:1", (second_reference,))
    second = lineage(RecordKind.FEATURE, "feature:2", (first_reference,))
    repository.append(first)
    repository.append(second)

    with pytest.raises(LineageCycleError, match="feature"):
        repository.traverse_backwards(first_reference)


def test_normalized_as_of_read_uses_available_at_not_future_record_presence():
    repository = InMemoryNormalizedRepository()
    raw = lineage(RecordKind.RAW, "raw:1")
    known = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:known", (raw.reference,)),
        evidence(UTC_TIME - timedelta(seconds=1)),
    )
    future = NormalizedEvidenceRecord(
        lineage(RecordKind.NORMALIZED, "normalized:future", (raw.reference,)),
        evidence(UTC_TIME + timedelta(seconds=1)),
    )
    repository.append(future)
    repository.append(known)

    assert repository.list_as_of(UTC_TIME) == (known,)


def test_point_in_time_lookup_does_not_use_latest_snapshot():
    repository = InMemoryUniverseRepository()
    historical = universe_snapshot(
        "universe:historical",
        UTC_TIME,
        UTC_TIME,
        BTC,
    )
    latest = universe_snapshot(
        "universe:latest",
        UTC_TIME + timedelta(hours=1),
        UTC_TIME + timedelta(hours=1),
        ETH,
    )
    repository.append(latest)
    repository.append(historical)

    assert isinstance(repository, UniverseHistoryRepository)
    selected = repository.get_as_of("top-50", UTC_TIME + timedelta(minutes=1))
    assert selected == historical
    assert selected.active_instruments == (BTC,)


def test_universe_as_of_requires_effective_and_available_boundaries():
    repository = InMemoryUniverseRepository()
    future_knowledge = universe_snapshot(
        "universe:future-knowledge",
        UTC_TIME - timedelta(minutes=1),
        UTC_TIME + timedelta(minutes=1),
        BTC,
    )
    repository.append(future_knowledge)

    assert repository.get_as_of("top-50", UTC_TIME) is None


def test_naive_as_of_is_rejected():
    repository = InMemoryUniverseRepository()

    with pytest.raises(ValueError, match="timezone-aware"):
        repository.get_as_of("top-50", datetime(2026, 8, 11, 12, 0))


def test_aware_non_utc_as_of_is_normalized():
    repository = InMemoryUniverseRepository()
    snapshot = universe_snapshot("universe:1", UTC_TIME, UTC_TIME, BTC)
    repository.append(snapshot)
    plus_six = timezone(timedelta(hours=6))
    local_as_of = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)

    assert repository.get_as_of("top-50", local_as_of) == snapshot


def test_lineage_protocol_and_imports_are_storage_only_and_side_effect_free(
    tmp_path,
):
    assert isinstance(InMemoryLineageRepository(), LineageRepository)
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; "
        "import backend.domain.lineage; "
        "import backend.storage.interfaces; "
        "print(any(name.startswith('backend.exchanges') for name in sys.modules))"
    )

    result = subprocess.run(
        [sys.executable, "-c", command],
        cwd=tmp_path,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"
    assert list(tmp_path.iterdir()) == []
