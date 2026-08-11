from datetime import datetime, timedelta, timezone

import pytest

from backend.cache.runtime_state import (
    DEFAULT_RUNTIME_STATE_POLICIES,
    RUNTIME_STATE_NAMESPACE,
    RuntimeStateEntry,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStatePolicy,
    RuntimeStateStatus,
    RuntimeStateStore,
    assess_runtime_state,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)


class InMemoryRuntimeStateStore:
    def __init__(self):
        self._entries = {}

    def put(self, entry):
        self._entries[entry.key] = entry

    def read(self, key, as_of):
        result = assess_runtime_state(self._entries.get(key), as_of)
        if result.status is RuntimeStateStatus.UNAVAILABLE:
            self._entries.pop(key, None)
        return result

    def invalidate(self, key):
        self._entries.pop(key, None)


def universe_key():
    return RuntimeStateKey(RuntimeStateFamily.UNIVERSE, ("top-50",))


def test_namespace_and_key_family_are_canonical_and_versioned():
    key = RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        ("binance", "perpetual", "BTCUSDT"),
    )

    assert RUNTIME_STATE_NAMESPACE == "trading-ai:v1"
    assert key.canonical == (
        "trading-ai:v1:normalized-snapshot:binance:perpetual:BTCUSDT"
    )


def test_every_key_family_has_explicit_ttl_staleness_and_ownership():
    assert set(DEFAULT_RUNTIME_STATE_POLICIES) == set(RuntimeStateFamily)
    for family, policy in DEFAULT_RUNTIME_STATE_POLICIES.items():
        assert policy.family is family
        assert timedelta(0) < policy.stale_after < policy.ttl
        assert policy.writer
        assert policy.readers
        assert policy.recovery_source

    assert DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE].ttl == (
        timedelta(seconds=180)
    )


def test_fresh_stale_and_expired_states_are_distinct():
    policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE]
    entry = RuntimeStateEntry.create(universe_key(), {"symbols": ["BTCUSDT"]}, NOW, policy)

    fresh = assess_runtime_state(entry, NOW + timedelta(seconds=59))
    stale = assess_runtime_state(entry, NOW + timedelta(seconds=60))
    expired = assess_runtime_state(entry, NOW + timedelta(seconds=180))

    assert fresh.status is RuntimeStateStatus.FRESH
    assert fresh.value == {"symbols": ["BTCUSDT"]}
    assert stale.status is RuntimeStateStatus.STALE
    assert stale.value is None
    assert stale.entry is entry
    assert expired.status is RuntimeStateStatus.UNAVAILABLE
    assert expired.value is None
    assert expired.entry is None


def test_store_evicts_expired_state_instead_of_serving_it_as_current():
    store = InMemoryRuntimeStateStore()
    assert isinstance(store, RuntimeStateStore)
    policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE]
    entry = RuntimeStateEntry.create(universe_key(), ("BTCUSDT",), NOW, policy)
    store.put(entry)

    expired = store.read(universe_key(), NOW + policy.ttl)
    missing = store.read(universe_key(), NOW + policy.ttl + timedelta(seconds=1))

    assert expired == missing
    assert expired.status is RuntimeStateStatus.UNAVAILABLE


def test_invalidation_makes_state_unavailable_without_touching_history():
    store = InMemoryRuntimeStateStore()
    policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.SIGNAL_STATE]
    key = RuntimeStateKey(RuntimeStateFamily.SIGNAL_STATE, ("BTCUSDT", "1h"))
    store.put(RuntimeStateEntry.create(key, {"decision": "NO_TRADE"}, NOW, policy))

    store.invalidate(key)

    assert store.read(key, NOW).status is RuntimeStateStatus.UNAVAILABLE


def test_policy_rejects_ambiguous_or_non_positive_lifetimes():
    with pytest.raises(ValueError, match="less than ttl"):
        RuntimeStatePolicy(
            RuntimeStateFamily.UNIVERSE,
            timedelta(seconds=60),
            timedelta(seconds=60),
            "writer",
            ("reader",),
            DEFAULT_RUNTIME_STATE_POLICIES[
                RuntimeStateFamily.UNIVERSE
            ].invalidation,
            "durable history",
        )


def test_key_rejects_segments_that_can_collide_with_namespace_delimiters():
    with pytest.raises(ValueError, match="colon-free"):
        RuntimeStateKey(RuntimeStateFamily.UNIVERSE, ("top:50",))


def test_naive_timestamps_are_rejected():
    policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE]
    with pytest.raises(ValueError, match="timezone-aware"):
        RuntimeStateEntry.create(
            universe_key(),
            (),
            datetime(2026, 8, 11, 12, 0),
            policy,
        )
