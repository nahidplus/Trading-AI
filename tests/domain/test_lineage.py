from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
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


def raw_record(record_id="raw:1"):
    return LineageRecord(
        reference=reference(RecordKind.RAW, record_id),
        transformation=TransformationProvenance("binance.capture", "1.0"),
        parents=(),
        instrument=BTC,
        source="binance:fapi:klines",
        venue="binance",
    )


def derived_record(kind, record_id, parents):
    return LineageRecord(
        reference=reference(kind, record_id),
        transformation=TransformationProvenance("fixture.transform", "1.0"),
        parents=tuple(parents),
        instrument=BTC,
        source="fixture:derived",
        venue="binance",
    )


def test_valid_raw_lineage_record_has_zero_parents():
    record = raw_record()

    assert record.reference.record_kind is RecordKind.RAW
    assert record.parents == ()
    assert record.source == "binance:fapi:klines"


def test_valid_derived_record_with_one_parent():
    raw = raw_record()
    normalized = derived_record(
        RecordKind.NORMALIZED,
        "normalized:1",
        (raw.reference,),
    )

    assert normalized.parents == (raw.reference,)


def test_valid_derived_record_with_multiple_sorted_parents():
    first = raw_record("raw:2")
    second = raw_record("raw:1")
    feature = derived_record(
        RecordKind.FEATURE,
        "feature:1",
        (first.reference, second.reference),
    )

    assert [parent.record_id for parent in feature.parents] == ["raw:1", "raw:2"]


def test_lineage_serialization_round_trip_is_stable():
    raw = raw_record()
    normalized = derived_record(
        RecordKind.NORMALIZED,
        "normalized:1",
        (raw.reference,),
    )

    assert normalized.to_json() == normalized.to_json()
    assert LineageRecord.from_dict(normalized.to_dict()) == normalized
    assert LineageRecord.from_json(normalized.to_json()) == normalized


def test_caller_supplied_record_identity_is_stable():
    item = reference(RecordKind.SIGNAL, "strategy/run-001:signal-01")

    assert item.canonical_id == (
        "record:signal:1.0:strategy%2Frun-001%3Asignal-01"
    )
    assert LineageReference.from_json(item.to_json()) == item


def test_duplicate_parents_are_rejected():
    raw = raw_record()

    with pytest.raises(ValueError, match="duplicates"):
        derived_record(
            RecordKind.FEATURE,
            "feature:1",
            (raw.reference, raw.reference),
        )


def test_raw_record_with_parent_is_rejected():
    parent = raw_record("raw:parent")

    with pytest.raises(ValueError, match="must not have parents"):
        LineageRecord(
            reference=reference(RecordKind.RAW, "raw:child"),
            transformation=TransformationProvenance("capture", "1.0"),
            parents=(parent.reference,),
        )


@pytest.mark.parametrize(
    "kind",
    [
        RecordKind.NORMALIZED,
        RecordKind.FEATURE,
        RecordKind.SIGNAL,
        RecordKind.OUTCOME,
        RecordKind.UNIVERSE_SNAPSHOT,
    ],
)
def test_derived_record_without_parent_is_rejected(kind):
    with pytest.raises(ValueError, match="require at least one parent"):
        LineageRecord(
            reference=reference(kind, f"{kind.value}:1"),
            transformation=TransformationProvenance("fixture", "1.0"),
            parents=(),
        )


def test_universe_snapshot_serialization_and_membership_are_stable():
    snapshot = UniverseSnapshot(
        reference=reference(RecordKind.UNIVERSE_SNAPSHOT, "universe:12:00"),
        universe_name="top-50",
        universe_version="1.0",
        effective_at=UTC_TIME,
        available_at=UTC_TIME + timedelta(seconds=1),
        memberships=(
            UniverseMembership(ETH, UniverseMembershipState.BUFFER, 51),
            UniverseMembership(BTC, UniverseMembershipState.ACTIVE, 1),
        ),
    )

    assert snapshot.active_instruments == (BTC,)
    assert [item.instrument for item in snapshot.memberships] == [BTC, ETH]
    assert UniverseSnapshot.from_json(snapshot.to_json()) == snapshot


def test_universe_memberships_are_ordered_by_rank_then_identity():
    snapshot = UniverseSnapshot(
        reference=reference(RecordKind.UNIVERSE_SNAPSHOT, "universe:ranked"),
        universe_name="top-50",
        universe_version="1.0",
        effective_at=UTC_TIME,
        available_at=UTC_TIME,
        memberships=(
            UniverseMembership(BTC, UniverseMembershipState.ACTIVE, 2),
            UniverseMembership(ETH, UniverseMembershipState.ACTIVE, 1),
        ),
    )

    assert snapshot.active_instruments == (ETH, BTC)


def test_universe_snapshot_rejects_duplicate_instruments():
    membership = UniverseMembership(BTC, UniverseMembershipState.ACTIVE, 1)

    with pytest.raises(ValueError, match="duplicate instruments"):
        UniverseSnapshot(
            reference=reference(RecordKind.UNIVERSE_SNAPSHOT, "universe:1"),
            universe_name="top-50",
            universe_version="1.0",
            effective_at=UTC_TIME,
            available_at=UTC_TIME,
            memberships=(membership, membership),
        )


def test_lineage_values_are_immutable_and_hashable():
    item = raw_record()

    assert {item.reference: item}[item.reference] == item
    with pytest.raises(FrozenInstanceError):
        item.parents = ()
