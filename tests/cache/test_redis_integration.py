"""Opt-in real Redis validation.

Set ``TRADING_AI_REDIS_TEST_URL`` to a disposable Redis database. The test
uses a unique namespace and never calls FLUSHDB.
"""

import os
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from backend.cache.redis_runtime_state import (
    RedisRuntimeStateStore,
    rebuild_runtime_state,
)
from backend.cache.runtime_state import (
    DEFAULT_RUNTIME_STATE_POLICIES,
    RuntimeStateEntry,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStateStatus,
)


REDIS_TEST_URL = os.environ.get("TRADING_AI_REDIS_TEST_URL")


class DurableProjectionFixture:
    def __init__(self, entries):
        self.entries = entries

    def load_runtime_state(self, as_of):
        return self.entries


@pytest.mark.skipif(
    not REDIS_TEST_URL,
    reason="TRADING_AI_REDIS_TEST_URL is not configured",
)
def test_real_redis_reconnect_namespace_clear_and_durable_rebuild():
    now = datetime.now(timezone.utc)
    namespace = f"trading-ai:test:{uuid4().hex}"
    key = RuntimeStateKey(
        RuntimeStateFamily.UNIVERSE,
        ("top-50",),
        namespace=namespace,
    )
    original = RuntimeStateEntry.create(
        key,
        {"symbols": ["BTCUSDT"]},
        now,
        DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE],
    )
    first_process = RedisRuntimeStateStore.from_url(
        REDIS_TEST_URL,
        clock=lambda: now,
    )
    second_process = RedisRuntimeStateStore.from_url(
        REDIS_TEST_URL,
        clock=lambda: now,
    )

    try:
        first_process.put(original)
        assert second_process.read(key, now).status is RuntimeStateStatus.FRESH

        assert second_process.clear_namespace(namespace) == 1
        assert first_process.read(key, now).status is (
            RuntimeStateStatus.UNAVAILABLE
        )

        durable = DurableProjectionFixture((original,))
        assert rebuild_runtime_state(second_process, durable, now) == 1
        assert first_process.read(key, now).entry == original
    finally:
        first_process.clear_namespace(namespace)
