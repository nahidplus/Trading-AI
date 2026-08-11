import fnmatch
from datetime import datetime, timedelta, timezone

import pytest

from backend.cache.redis_runtime_state import (
    RedisRuntimeStateStore,
    RuntimeStateCorruptionError,
    rebuild_runtime_state,
)
from backend.cache.runtime_state import (
    DEFAULT_RUNTIME_STATE_POLICIES,
    RuntimeStateEntry,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStateStatus,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)


class FakeRedisClient:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    def set(self, name, value, *, ex):
        self.values[name] = value
        self.ttls[name] = ex
        return True

    def get(self, name):
        return self.values.get(name)

    def delete(self, *names):
        deleted = 0
        for name in names:
            if name in self.values:
                deleted += 1
                self.values.pop(name)
                self.ttls.pop(name, None)
        return deleted

    def scan_iter(self, *, match, count):
        assert count == 500
        return iter(
            sorted(name for name in self.values if fnmatch.fnmatch(name, match))
        )

    def flushdb(self):
        self.values.clear()
        self.ttls.clear()


class DurableProjectionFixture:
    def __init__(self, entries):
        self.entries = entries
        self.calls = []

    def load_runtime_state(self, as_of):
        self.calls.append(as_of)
        return self.entries


def entry(family=RuntimeStateFamily.UNIVERSE, namespace="trading-ai:v1"):
    policy = DEFAULT_RUNTIME_STATE_POLICIES[family]
    key = RuntimeStateKey(family, ("fixture",), namespace=namespace)
    return RuntimeStateEntry.create(key, {"symbols": ["BTCUSDT"]}, NOW, policy)


def test_put_sets_remaining_redis_ttl_and_round_trips_fresh_entry():
    client = FakeRedisClient()
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)
    original = entry()

    store.put(original)
    result = store.read(original.key, NOW + timedelta(seconds=1))

    assert client.ttls[original.key.canonical] == 180
    assert result.status is RuntimeStateStatus.FRESH
    assert result.entry == original


def test_stale_payload_is_visible_but_not_usable_as_current_value():
    client = FakeRedisClient()
    original = entry()
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)
    store.put(original)

    result = store.read(original.key, original.stale_at)

    assert result.status is RuntimeStateStatus.STALE
    assert result.entry == original
    assert result.value is None


def test_expired_entry_is_deleted_and_unavailable():
    client = FakeRedisClient()
    original = entry()
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)
    store.put(original)

    result = store.read(original.key, original.expires_at)

    assert result.status is RuntimeStateStatus.UNAVAILABLE
    assert original.key.canonical not in client.values


def test_corrupt_payload_is_deleted_and_surfaced():
    client = FakeRedisClient()
    original = entry()
    client.values[original.key.canonical] = "not-json"
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)

    with pytest.raises(RuntimeStateCorruptionError, match="invalid"):
        store.read(original.key, NOW)
    assert original.key.canonical not in client.values


def test_namespace_clear_does_not_delete_unrelated_keys():
    client = FakeRedisClient()
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)
    production = entry()
    test_entry = entry(namespace="trading-ai:test")
    store.put(production)
    store.put(test_entry)
    client.values["other-app:key"] = "keep"

    deleted = store.clear_namespace("trading-ai:test")

    assert deleted == 1
    assert production.key.canonical in client.values
    assert client.values["other-app:key"] == "keep"


def test_flush_and_new_store_rebuild_from_durable_projection():
    client = FakeRedisClient()
    original = entry()
    first_process = RedisRuntimeStateStore(client, clock=lambda: NOW)
    first_process.put(original)
    durable = DurableProjectionFixture((original,))

    client.flushdb()
    restarted_process = RedisRuntimeStateStore(client, clock=lambda: NOW)
    assert restarted_process.read(original.key, NOW).status is (
        RuntimeStateStatus.UNAVAILABLE
    )

    rebuilt = rebuild_runtime_state(restarted_process, durable, NOW)
    result = restarted_process.read(original.key, NOW)

    assert rebuilt == 1
    assert durable.calls == [NOW]
    assert result.status is RuntimeStateStatus.FRESH
    assert result.entry == original


def test_rebuild_order_is_deterministic_and_source_must_return_typed_tuple():
    client = FakeRedisClient()
    store = RedisRuntimeStateStore(client, clock=lambda: NOW)
    signal = entry(RuntimeStateFamily.SIGNAL_STATE)
    universe = entry(RuntimeStateFamily.UNIVERSE)
    source = DurableProjectionFixture((signal, universe))

    assert rebuild_runtime_state(store, source, NOW) == 2
    assert sorted(client.values) == sorted(
        (signal.key.canonical, universe.key.canonical)
    )

    invalid_source = DurableProjectionFixture([universe])
    with pytest.raises(TypeError, match="tuple"):
        rebuild_runtime_state(store, invalid_source, NOW)
