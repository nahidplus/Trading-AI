"""Transient runtime projection for canonical universe snapshots.

Only the latest active/buffer state is projected here.  Durable history and
lineage remain owned by ``backend.storage``; this module consumes a narrow
repository-shaped protocol and never writes historical records.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from backend.cache.redis_runtime_state import rebuild_runtime_state
from backend.cache.runtime_state import (
    DEFAULT_RUNTIME_STATE_POLICIES,
    RuntimeStateEntry,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStateStore,
)
from backend.domain.temporal import serialize_timestamp
from backend.domain.universe import CanonicalUniverseSnapshotRecord


UNIVERSE_RUNTIME_PROJECTION_SCHEMA_VERSION = "1.0"
CANONICAL_UNIVERSE_RUNTIME_ID = "canonical-universe"


@runtime_checkable
class CanonicalUniverseHistorySource(Protocol):
    """Read-only durable source used to rebuild the latest runtime projection."""

    def get_canonical_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> CanonicalUniverseSnapshotRecord | None:
        ...


def universe_runtime_key(
    universe_name: str = CANONICAL_UNIVERSE_RUNTIME_ID,
) -> RuntimeStateKey:
    if not isinstance(universe_name, str) or not universe_name.strip():
        raise ValueError("universe_name must be a non-empty string")
    return RuntimeStateKey(
        RuntimeStateFamily.UNIVERSE,
        (universe_name.strip().casefold(),),
    )


def build_universe_runtime_entry(
    record: CanonicalUniverseSnapshotRecord,
    written_at: datetime,
    *,
    universe_name: str | None = None,
    as_of: datetime | None = None,
) -> RuntimeStateEntry:
    """Build a latest-state entry without retaining raw or lineage payloads."""

    if not isinstance(record, CanonicalUniverseSnapshotRecord):
        raise TypeError("record must be a CanonicalUniverseSnapshotRecord")
    projection_name = record.universe_name if universe_name is None else universe_name
    # ``available_at`` is the authoritative publication/knowledge boundary.
    # The caller's write time must never make an older snapshot young again.
    authoritative_written_at = record.snapshot.available_at
    freshness_state = "fresh"
    if as_of is not None:
        age = as_of - authoritative_written_at
        policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE]
        if age >= policy.ttl:
            freshness_state = "unavailable"
        elif age >= policy.stale_after:
            freshness_state = "stale"
    value = {
        "projection_schema_version": UNIVERSE_RUNTIME_PROJECTION_SCHEMA_VERSION,
        "universe_name": record.universe_name,
        "snapshot_id": record.snapshot.snapshot_id,
        "configuration_version": record.snapshot.universe_version,
        "selection_timestamp_semantics": record.snapshot.selection_timestamp_semantics,
        "effective_at": serialize_timestamp(record.snapshot.effective_at, "effective_at"),
        "available_at": serialize_timestamp(record.snapshot.available_at, "available_at"),
        "created_at": serialize_timestamp(record.snapshot.created_at, "created_at"),
        "active": [item.to_dict() for item in record.snapshot.active],
        "buffer": [item.to_dict() for item in record.snapshot.buffer],
        "freshness_state": freshness_state,
        "quality_state": record.quality_state,
        "coverage_state": record.coverage_state,
    }
    return RuntimeStateEntry.create(
        universe_runtime_key(projection_name),
        value,
        authoritative_written_at,
        DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE],
    )


def project_canonical_universe_snapshot(
    store: RuntimeStateStore,
    record: CanonicalUniverseSnapshotRecord,
    written_at: datetime,
) -> RuntimeStateEntry:
    """Write one latest-state projection to the existing runtime store."""

    if not isinstance(store, RuntimeStateStore):
        raise TypeError("store must implement RuntimeStateStore")
    entry = build_universe_runtime_entry(record, written_at)
    store.put(entry)
    return entry


class DurableCanonicalUniverseRuntimeSource:
    """Adapt durable canonical history to the generic runtime rebuild protocol."""

    def __init__(
        self,
        source: CanonicalUniverseHistorySource,
        *,
        universe_name: str = CANONICAL_UNIVERSE_RUNTIME_ID,
    ) -> None:
        if not isinstance(source, CanonicalUniverseHistorySource):
            raise TypeError("source must implement CanonicalUniverseHistorySource")
        self.source = source
        self.universe_name = universe_name.strip().casefold()
        if not self.universe_name:
            raise ValueError("universe_name must be non-empty")

    def load_runtime_state(self, as_of: datetime) -> tuple[RuntimeStateEntry, ...]:
        record = self.source.get_canonical_as_of(self.universe_name, as_of)
        if record is None:
            return ()
        policy = DEFAULT_RUNTIME_STATE_POLICIES[RuntimeStateFamily.UNIVERSE]
        if as_of >= record.snapshot.available_at + policy.ttl:
            return ()
        return (build_universe_runtime_entry(record, as_of, as_of=as_of),)


def rebuild_canonical_universe_runtime_state(
    store: RuntimeStateStore,
    source: DurableCanonicalUniverseRuntimeSource,
    as_of: datetime,
) -> int:
    """Rebuild Redis latest state from durable canonical history."""

    if not isinstance(source, DurableCanonicalUniverseRuntimeSource):
        raise TypeError("source must be a DurableCanonicalUniverseRuntimeSource")
    return rebuild_runtime_state(store, source, as_of)


# Short aliases keep the runtime boundary discoverable without introducing a
# second projection implementation.
project_universe_snapshot = project_canonical_universe_snapshot
rebuild_universe_runtime_state = rebuild_canonical_universe_runtime_state
