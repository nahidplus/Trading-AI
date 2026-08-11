"""Contracts for transient shared runtime state.

This module defines cache semantics only.  Redis (or any other transport) is an
implementation detail and must not become the durable source of history.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Mapping, Protocol, runtime_checkable

from backend.domain.temporal import canonical_utc


RUNTIME_STATE_NAMESPACE = "trading-ai:v1"


class RuntimeStateFamily(str, Enum):
    UNIVERSE = "universe"
    CANDIDATE_BUFFER = "candidate-buffer"
    SOURCE_HEALTH = "source-health"
    NORMALIZED_SNAPSHOT = "normalized-snapshot"
    FEATURE_SNAPSHOT = "feature-snapshot"
    REGIME_STATUS = "regime-status"
    SIGNAL_STATE = "signal-state"


class RuntimeStateStatus(str, Enum):
    FRESH = "fresh"
    STALE = "stale"
    UNAVAILABLE = "unavailable"


class InvalidationMode(str, Enum):
    DELETE = "delete"
    REPLACE = "replace"
    REBUILD = "rebuild"


@dataclass(frozen=True)
class RuntimeStatePolicy:
    family: RuntimeStateFamily
    ttl: timedelta
    stale_after: timedelta
    writer: str
    readers: tuple[str, ...]
    invalidation: InvalidationMode
    recovery_source: str

    def __post_init__(self) -> None:
        if self.ttl <= timedelta(0):
            raise ValueError("ttl must be positive")
        if self.stale_after < timedelta(0):
            raise ValueError("stale_after cannot be negative")
        if self.stale_after >= self.ttl:
            raise ValueError("stale_after must be less than ttl")
        if not self.writer.strip():
            raise ValueError("writer is required")
        if not self.readers:
            raise ValueError("at least one reader is required")
        if not self.recovery_source.strip():
            raise ValueError("recovery_source is required")


DEFAULT_RUNTIME_STATE_POLICIES: Mapping[RuntimeStateFamily, RuntimeStatePolicy] = {
    RuntimeStateFamily.UNIVERSE: RuntimeStatePolicy(
        RuntimeStateFamily.UNIVERSE,
        timedelta(seconds=180),
        timedelta(seconds=60),
        "universe-service",
        ("collectors", "scanner", "signal-service", "frontend"),
        InvalidationMode.REBUILD,
        "durable universe history or a fresh venue refresh",
    ),
    RuntimeStateFamily.CANDIDATE_BUFFER: RuntimeStatePolicy(
        RuntimeStateFamily.CANDIDATE_BUFFER,
        timedelta(seconds=180),
        timedelta(seconds=60),
        "universe-service",
        ("collectors", "scanner"),
        InvalidationMode.REBUILD,
        "durable universe history or a fresh venue refresh",
    ),
    RuntimeStateFamily.SOURCE_HEALTH: RuntimeStatePolicy(
        RuntimeStateFamily.SOURCE_HEALTH,
        timedelta(seconds=90),
        timedelta(seconds=30),
        "source-collector",
        ("universe-service", "scanner", "signal-service", "frontend"),
        InvalidationMode.REPLACE,
        "fresh source-health observation",
    ),
    RuntimeStateFamily.NORMALIZED_SNAPSHOT: RuntimeStatePolicy(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        timedelta(seconds=30),
        timedelta(seconds=10),
        "normalization-service",
        ("feature-service", "scanner"),
        InvalidationMode.REBUILD,
        "durable normalized records or fresh source data",
    ),
    RuntimeStateFamily.FEATURE_SNAPSHOT: RuntimeStatePolicy(
        RuntimeStateFamily.FEATURE_SNAPSHOT,
        timedelta(seconds=60),
        timedelta(seconds=20),
        "feature-service",
        ("signal-service", "scanner", "frontend"),
        InvalidationMode.REBUILD,
        "durable inputs plus the versioned feature transform",
    ),
    RuntimeStateFamily.REGIME_STATUS: RuntimeStatePolicy(
        RuntimeStateFamily.REGIME_STATUS,
        timedelta(seconds=300),
        timedelta(seconds=120),
        "regime-service",
        ("signal-service", "risk-service", "frontend"),
        InvalidationMode.REBUILD,
        "durable feature history and the versioned regime model",
    ),
    RuntimeStateFamily.SIGNAL_STATE: RuntimeStatePolicy(
        RuntimeStateFamily.SIGNAL_STATE,
        timedelta(seconds=120),
        timedelta(seconds=60),
        "signal-service",
        ("risk-service", "alert-service", "frontend"),
        InvalidationMode.REBUILD,
        "durable signal journal or a fresh inference",
    ),
}


@dataclass(frozen=True)
class RuntimeStateKey:
    family: RuntimeStateFamily
    identity: tuple[str, ...]
    namespace: str = RUNTIME_STATE_NAMESPACE

    def __post_init__(self) -> None:
        if not self.namespace.strip():
            raise ValueError("namespace is required")
        if not self.identity:
            raise ValueError("at least one identity segment is required")
        for segment in self.identity:
            if not segment or segment.strip() != segment or ":" in segment:
                raise ValueError("identity segments must be non-empty and colon-free")

    @property
    def canonical(self) -> str:
        return ":".join((self.namespace, self.family.value, *self.identity))


@dataclass(frozen=True)
class RuntimeStateEntry:
    key: RuntimeStateKey
    value: Any
    written_at: datetime
    stale_at: datetime
    expires_at: datetime

    def __post_init__(self) -> None:
        written_at = canonical_utc(self.written_at, "written_at")
        stale_at = canonical_utc(self.stale_at, "stale_at")
        expires_at = canonical_utc(self.expires_at, "expires_at")
        if not (written_at < stale_at < expires_at):
            raise ValueError("timestamps must satisfy written_at < stale_at < expires_at")
        object.__setattr__(self, "written_at", written_at)
        object.__setattr__(self, "stale_at", stale_at)
        object.__setattr__(self, "expires_at", expires_at)

    @classmethod
    def create(
        cls,
        key: RuntimeStateKey,
        value: Any,
        written_at: datetime,
        policy: RuntimeStatePolicy,
    ) -> "RuntimeStateEntry":
        if key.family is not policy.family:
            raise ValueError("key family and policy family must match")
        canonical_written_at = canonical_utc(written_at, "written_at")
        return cls(
            key=key,
            value=value,
            written_at=canonical_written_at,
            stale_at=canonical_written_at + policy.stale_after,
            expires_at=canonical_written_at + policy.ttl,
        )


@dataclass(frozen=True)
class RuntimeStateRead:
    status: RuntimeStateStatus
    entry: RuntimeStateEntry | None

    @property
    def value(self) -> Any | None:
        if self.status is not RuntimeStateStatus.FRESH or self.entry is None:
            return None
        return self.entry.value


def assess_runtime_state(
    entry: RuntimeStateEntry | None,
    as_of: datetime,
) -> RuntimeStateRead:
    canonical_as_of = canonical_utc(as_of, "as_of")
    if entry is None or canonical_as_of >= entry.expires_at:
        return RuntimeStateRead(RuntimeStateStatus.UNAVAILABLE, None)
    if canonical_as_of >= entry.stale_at:
        return RuntimeStateRead(RuntimeStateStatus.STALE, entry)
    return RuntimeStateRead(RuntimeStateStatus.FRESH, entry)


@runtime_checkable
class RuntimeStateStore(Protocol):
    """Transport-neutral latest-state store; never a historical repository."""

    def put(self, entry: RuntimeStateEntry) -> None:
        ...

    def read(self, key: RuntimeStateKey, as_of: datetime) -> RuntimeStateRead:
        ...

    def invalidate(self, key: RuntimeStateKey) -> None:
        ...
