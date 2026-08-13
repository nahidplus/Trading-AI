from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from backend.cache import (
    DurableCanonicalUniverseRuntimeSource,
    RedisRuntimeStateStore,
    RuntimeStateFamily,
    RuntimeStateStatus,
    project_canonical_universe_snapshot,
    rebuild_canonical_universe_runtime_state,
    universe_runtime_key,
)
from backend.domain import (
    CanonicalUniverseSnapshot,
    CanonicalUniverseSnapshotRecord,
    InstrumentIdentity,
    LogicalMarketKey,
    MarketType,
    SelectionMembershipState,
    SelectionReason,
    UniverseMember,
)
from backend.storage import SQLitePhase0Store


T0 = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    def set(self, name, value, *, ex):
        self.values[name] = value
        self.ttls[name] = ex

    def get(self, name):
        return self.values.get(name)

    def delete(self, *names):
        deleted = 0
        for name in names:
            if name in self.values:
                deleted += 1
                del self.values[name]
                self.ttls.pop(name, None)
        return deleted

    def scan_iter(self, *, match, count):
        return iter(sorted(self.values))


def record():
    instrument = InstrumentIdentity("venue-a", MarketType.PERPETUAL, "BTC", "USDT", "BTCUSDT-A")
    key = LogicalMarketKey("BTC", "USDT", MarketType.PERPETUAL, "USDT", "linear_perpetual")
    member = UniverseMember(
        key,
        (instrument,),
        SelectionMembershipState.ACTIVE,
        1,
        Decimal("100"),
        Decimal("1"),
        (SelectionReason.SELECTED_ACTIVE,),
        state_since=T0,
        qualification_since=T0,
    )
    snapshot = CanonicalUniverseSnapshot(
        snapshot_id="snapshot-runtime-1",
        effective_at=T0,
        available_at=T0,
        created_at=T0,
        members=(member,),
        universe_version="policy-v1",
    )
    return CanonicalUniverseSnapshotRecord(
        snapshot=snapshot,
        decisions=(),
        quality_state="available",
        coverage_state="eligible-notional",
    )


def test_projection_contains_only_latest_runtime_fields_and_respects_ttl():
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    original = record()

    entry = project_canonical_universe_snapshot(store, original, T0)
    result = store.read(universe_runtime_key(), T0 + timedelta(seconds=1))

    assert entry.key.family is RuntimeStateFamily.UNIVERSE
    assert result.status is RuntimeStateStatus.FRESH
    assert result.value["snapshot_id"] == "snapshot-runtime-1"
    assert result.value["configuration_version"] == "policy-v1"
    assert result.value["active"][0]["aggregate_turnover"] == "100"
    assert result.value["quality_state"] == "available"
    assert "input_lineage_references" not in result.value
    assert "raw" not in result.value
    assert client.ttls[entry.key.canonical] == 180


def test_projection_stale_and_expired_states_remain_explicit():
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    entry = project_canonical_universe_snapshot(store, record(), T0)

    stale = store.read(entry.key, T0 + timedelta(seconds=60))
    expired = store.read(entry.key, T0 + timedelta(seconds=180))

    assert stale.status is RuntimeStateStatus.STALE
    assert stale.value is None
    assert expired.status is RuntimeStateStatus.UNAVAILABLE
    assert expired.entry is None


def test_rebuild_after_runtime_loss_is_identical_and_history_survives(tmp_path):
    database = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    original = record()
    database.canonical_universe.append_canonical(original)
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    first_entry = project_canonical_universe_snapshot(store, original, T0)

    client.values.clear()
    client.ttls.clear()
    assert store.read(universe_runtime_key(), T0).status is RuntimeStateStatus.UNAVAILABLE
    assert database.canonical_universe.get_canonical(original.snapshot_reference) == original

    source = DurableCanonicalUniverseRuntimeSource(database.canonical_universe)
    rebuilt = rebuild_canonical_universe_runtime_state(store, source, T0)
    rebuilt_read = store.read(universe_runtime_key(), T0)

    assert rebuilt == 1
    assert rebuilt_read.status is RuntimeStateStatus.FRESH
    assert rebuilt_read.entry == first_entry


def test_rebuild_with_no_durable_snapshot_does_not_fabricate_runtime_state(tmp_path):
    database = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    source = DurableCanonicalUniverseRuntimeSource(database.canonical_universe)

    assert rebuild_canonical_universe_runtime_state(store, source, T0) == 0
    assert store.read(universe_runtime_key(), T0).status is RuntimeStateStatus.UNAVAILABLE


def test_rebuild_preserves_authoritative_age_for_stale_durable_snapshot(tmp_path):
    database = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    original = record()
    stale = replace(
        original,
        snapshot=replace(
            original.snapshot,
            effective_at=T0 - timedelta(seconds=120),
            available_at=T0 - timedelta(seconds=120),
            created_at=T0 - timedelta(seconds=120),
        ),
    )
    database.canonical_universe.append_canonical(stale)
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    source = DurableCanonicalUniverseRuntimeSource(database.canonical_universe)

    assert rebuild_canonical_universe_runtime_state(store, source, T0) == 1
    result = store.read(universe_runtime_key(), T0)

    assert result.status is RuntimeStateStatus.STALE
    assert result.entry is not None
    assert result.entry.value["freshness_state"] == "stale"
    assert client.ttls[result.entry.key.canonical] == 60


def test_expired_durable_snapshot_rebuilds_as_unavailable_and_cannot_be_resurrected(tmp_path):
    database = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    original = record()
    expired = replace(
        original,
        snapshot=replace(
            original.snapshot,
            effective_at=T0 - timedelta(seconds=181),
            available_at=T0 - timedelta(seconds=181),
            created_at=T0 - timedelta(seconds=181),
        ),
    )
    database.canonical_universe.append_canonical(expired)
    client = FakeRedis()
    store = RedisRuntimeStateStore(client, clock=lambda: T0)
    source = DurableCanonicalUniverseRuntimeSource(database.canonical_universe)

    assert rebuild_canonical_universe_runtime_state(store, source, T0) == 0
    assert store.read(universe_runtime_key(), T0).status is RuntimeStateStatus.UNAVAILABLE
    assert client.values == {}
