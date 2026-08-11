"""Concrete redis-py implementation of the transient runtime-state contract."""

from __future__ import annotations

import json
import math
from datetime import datetime
from typing import Any, Callable, Iterable, Protocol

from backend.cache.runtime_state import (
    RUNTIME_STATE_NAMESPACE,
    RuntimeStateEntry,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStateRead,
    RuntimeStateStatus,
    RuntimeStateStore,
    assess_runtime_state,
)
from backend.domain.temporal import (
    canonical_utc,
    parse_timestamp,
    serialize_timestamp,
)


REDIS_RUNTIME_STATE_SCHEMA_VERSION = "1.0"


class RuntimeStateCorruptionError(ValueError):
    pass


class RedisClient(Protocol):
    def set(self, name: str, value: str, *, ex: int) -> Any:
        ...

    def get(self, name: str) -> str | bytes | None:
        ...

    def delete(self, *names: str) -> int:
        ...

    def scan_iter(self, *, match: str, count: int) -> Iterable[str | bytes]:
        ...


class DurableRuntimeProjectionSource(Protocol):
    """Durable authority used to rebuild transient latest-state projections."""

    def load_runtime_state(
        self,
        as_of: datetime,
    ) -> tuple[RuntimeStateEntry, ...]:
        ...


class RedisRuntimeStateStore(RuntimeStateStore):
    def __init__(
        self,
        client: RedisClient,
        *,
        clock: Callable[[], datetime],
    ) -> None:
        self.client = client
        self.clock = clock

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        clock: Callable[[], datetime],
    ) -> "RedisRuntimeStateStore":
        if not isinstance(url, str) or not url.strip():
            raise ValueError("url is required")
        import redis

        client = redis.Redis.from_url(url, decode_responses=True)
        return cls(client, clock=clock)

    def put(self, entry: RuntimeStateEntry) -> None:
        if not isinstance(entry, RuntimeStateEntry):
            raise TypeError("entry must be a RuntimeStateEntry")
        now = _required_utc(self.clock(), "clock")
        remaining_seconds = (entry.expires_at - now).total_seconds()
        if remaining_seconds <= 0:
            self.invalidate(entry.key)
            return
        encoded = json.dumps(
            _entry_to_dict(entry),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        self.client.set(
            entry.key.canonical,
            encoded,
            ex=math.ceil(remaining_seconds),
        )

    def read(self, key: RuntimeStateKey, as_of: datetime) -> RuntimeStateRead:
        if not isinstance(key, RuntimeStateKey):
            raise TypeError("key must be a RuntimeStateKey")
        canonical_as_of = _required_utc(as_of, "as_of")
        raw = self.client.get(key.canonical)
        if raw is None:
            return RuntimeStateRead(RuntimeStateStatus.UNAVAILABLE, None)
        try:
            entry = _entry_from_json(raw)
            if entry.key != key:
                raise RuntimeStateCorruptionError(
                    "stored runtime-state key does not match requested key"
                )
        except (TypeError, ValueError, json.JSONDecodeError) as error:
            self.invalidate(key)
            if isinstance(error, RuntimeStateCorruptionError):
                raise
            raise RuntimeStateCorruptionError(
                f"invalid runtime-state payload for {key.canonical}"
            ) from error
        result = assess_runtime_state(entry, canonical_as_of)
        if result.status is RuntimeStateStatus.UNAVAILABLE:
            self.invalidate(key)
        return result

    def invalidate(self, key: RuntimeStateKey) -> None:
        if not isinstance(key, RuntimeStateKey):
            raise TypeError("key must be a RuntimeStateKey")
        self.client.delete(key.canonical)

    def clear_namespace(self, namespace: str = RUNTIME_STATE_NAMESPACE) -> int:
        if not isinstance(namespace, str) or not namespace.strip():
            raise ValueError("namespace is required")
        keys = tuple(self.client.scan_iter(match=f"{namespace}:*", count=500))
        if not keys:
            return 0
        canonical_keys = tuple(
            key.decode("utf-8") if isinstance(key, bytes) else key for key in keys
        )
        return int(self.client.delete(*canonical_keys))


def rebuild_runtime_state(
    store: RuntimeStateStore,
    source: DurableRuntimeProjectionSource,
    as_of: datetime,
) -> int:
    if not isinstance(store, RuntimeStateStore):
        raise TypeError("store must implement RuntimeStateStore")
    canonical_as_of = _required_utc(as_of, "as_of")
    entries = source.load_runtime_state(canonical_as_of)
    if not isinstance(entries, tuple) or any(
        not isinstance(entry, RuntimeStateEntry) for entry in entries
    ):
        raise TypeError("durable source must return RuntimeStateEntry tuple")
    for entry in sorted(entries, key=lambda item: item.key.canonical):
        store.put(entry)
    return len(entries)


def _entry_to_dict(entry: RuntimeStateEntry) -> dict[str, Any]:
    return {
        "schema_version": REDIS_RUNTIME_STATE_SCHEMA_VERSION,
        "namespace": entry.key.namespace,
        "family": entry.key.family.value,
        "identity": list(entry.key.identity),
        "value": entry.value,
        "written_at": serialize_timestamp(entry.written_at),
        "stale_at": serialize_timestamp(entry.stale_at),
        "expires_at": serialize_timestamp(entry.expires_at),
    }


def _entry_from_json(raw: str | bytes) -> RuntimeStateEntry:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if not isinstance(raw, str):
        raise TypeError("Redis payload must be text or bytes")
    payload = json.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError("Redis payload must contain an object")
    expected_fields = {
        "schema_version",
        "namespace",
        "family",
        "identity",
        "value",
        "written_at",
        "stale_at",
        "expires_at",
    }
    if set(payload) != expected_fields:
        raise ValueError("Redis payload fields do not match schema")
    if payload["schema_version"] != REDIS_RUNTIME_STATE_SCHEMA_VERSION:
        raise ValueError("unsupported Redis runtime-state schema")
    identity = payload["identity"]
    if not isinstance(identity, list) or any(
        not isinstance(item, str) for item in identity
    ):
        raise TypeError("identity must be a string list")
    return RuntimeStateEntry(
        key=RuntimeStateKey(
            RuntimeStateFamily(payload["family"]),
            tuple(identity),
            namespace=payload["namespace"],
        ),
        value=payload["value"],
        written_at=parse_timestamp(payload["written_at"], "written_at"),
        stale_at=parse_timestamp(payload["stale_at"], "stale_at"),
        expires_at=parse_timestamp(payload["expires_at"], "expires_at"),
    )


def _required_utc(value: datetime | None, field_name: str) -> datetime:
    canonical = canonical_utc(value, field_name)
    if canonical is None:
        raise ValueError(f"{field_name} is required")
    return canonical
