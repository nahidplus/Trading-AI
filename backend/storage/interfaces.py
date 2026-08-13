"""Durable append-oriented storage protocols; no concrete backend."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Protocol, runtime_checkable

from backend.domain.evidence import EvidenceEnvelope
from backend.domain.lineage import (
    LineageRecord,
    LineageReference,
    RecordKind,
    UniverseSnapshot,
)
from backend.domain.instrument_history import InstrumentHistoryRecord
from backend.domain.retention import CompactionManifest
from backend.domain.universe import CanonicalUniverseSnapshotRecord


class AppendResult(str, Enum):
    """Deterministic immutable-history append outcome."""

    INSERTED = "inserted"
    ALREADY_PRESENT = "already_present"


class StorageConflictError(ValueError):
    """Same stable identity was presented with different immutable content."""


class MissingParentError(LookupError):
    """A lineage traversal encountered an absent parent reference."""


class LineageCycleError(ValueError):
    """A lineage traversal encountered a cycle."""


@dataclass(frozen=True, slots=True)
class RawStoredRecord:
    """Immutable raw bytes composed with their RAW lineage record."""

    lineage: LineageRecord
    payload: bytes
    media_type: str

    def __post_init__(self) -> None:
        if not isinstance(self.lineage, LineageRecord):
            raise TypeError("lineage must be a LineageRecord")
        if self.lineage.reference.record_kind is not RecordKind.RAW:
            raise ValueError("raw stored record requires RAW lineage")
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")
        if not isinstance(self.media_type, str) or not self.media_type.strip():
            raise ValueError("media_type must be a non-empty string")
        object.__setattr__(self, "media_type", self.media_type.strip())

    @property
    def reference(self) -> LineageReference:
        return self.lineage.reference


@dataclass(frozen=True, slots=True)
class NormalizedEvidenceRecord:
    """Approved EvidenceEnvelope composed with its NORMALIZED lineage."""

    lineage: LineageRecord
    evidence: EvidenceEnvelope

    def __post_init__(self) -> None:
        if not isinstance(self.lineage, LineageRecord):
            raise TypeError("lineage must be a LineageRecord")
        if self.lineage.reference.record_kind is not RecordKind.NORMALIZED:
            raise ValueError("normalized evidence requires NORMALIZED lineage")
        if not isinstance(self.evidence, EvidenceEnvelope):
            raise TypeError("evidence must be an EvidenceEnvelope")

    @property
    def reference(self) -> LineageReference:
        return self.lineage.reference


@runtime_checkable
class RawRecordRepository(Protocol):
    """Append/read contract for immutable raw source payloads."""

    def append(self, record: RawStoredRecord) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(self, reference: LineageReference) -> RawStoredRecord | None:
        """Return the exact record, or ``None`` without inventing one."""
        ...

    def list_records(self) -> tuple[RawStoredRecord, ...]:
        """Return all records in stable canonical-reference order."""
        ...


@runtime_checkable
class NormalizedEvidenceRepository(Protocol):
    """Append/read contract for normalized evidence and knowledge-safe reads."""

    def append(self, record: NormalizedEvidenceRecord) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(
        self,
        reference: LineageReference,
    ) -> NormalizedEvidenceRecord | None:
        """Return the exact record, or ``None`` without inventing one."""
        ...

    def list_records(self) -> tuple[NormalizedEvidenceRecord, ...]:
        """Return all records in stable canonical-reference order."""
        ...

    def list_as_of(
        self,
        as_of: datetime,
    ) -> tuple[NormalizedEvidenceRecord, ...]:
        """Return stable records with ``available_at <= canonical UTC as_of``."""
        ...


@runtime_checkable
class LineageRepository(Protocol):
    """Append/read/traverse contract for versioned provenance records."""

    def append(self, record: LineageRecord) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(self, reference: LineageReference) -> LineageRecord | None:
        """Return the exact record, or ``None`` without inventing one."""
        ...

    def list_records(self) -> tuple[LineageRecord, ...]:
        """Return all records in stable canonical-reference order."""
        ...

    def traverse_backwards(
        self,
        reference: LineageReference,
    ) -> tuple[LineageRecord, ...]:
        """Traverse parents deterministically; surface missing nodes and cycles."""
        ...


@runtime_checkable
class UniverseHistoryRepository(Protocol):
    """Append/read contract for durable point-in-time universe snapshots."""

    def append(self, snapshot: UniverseSnapshot) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(self, reference: LineageReference) -> UniverseSnapshot | None:
        """Return the exact snapshot, or ``None`` without substituting latest."""
        ...

    def list_snapshots(self) -> tuple[UniverseSnapshot, ...]:
        """Return snapshots in deterministic historical order."""
        ...

    def get_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> UniverseSnapshot | None:
        """Return latest snapshot whose effective and knowledge times are eligible."""
        ...


@runtime_checkable
class CanonicalUniverseHistoryRepository(Protocol):
    """Durable append/read contract for rich Step-1 canonical snapshots."""

    def append_canonical(
        self,
        record: CanonicalUniverseSnapshotRecord,
    ) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get_canonical(
        self,
        reference: LineageReference,
    ) -> CanonicalUniverseSnapshotRecord | None:
        """Return one canonical snapshot without substituting a latest value."""
        ...

    def list_canonical_snapshots(
        self,
    ) -> tuple[CanonicalUniverseSnapshotRecord, ...]:
        """Return canonical snapshots in deterministic historical order."""
        ...

    def get_canonical_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> CanonicalUniverseSnapshotRecord | None:
        """Return the latest effective and knowledge-eligible snapshot."""
        ...


@runtime_checkable
class InstrumentHistoryRepository(Protocol):
    """Append/read contract for point-in-time identity and eligibility history."""

    def append(self, record: InstrumentHistoryRecord) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(self, record_id: str) -> InstrumentHistoryRecord | None:
        """Return the exact history record, or None without current remapping."""
        ...

    def list_records(self) -> tuple[InstrumentHistoryRecord, ...]:
        """Return records in deterministic historical order."""
        ...

    def get_as_of(
        self,
        instrument_series_id: str,
        as_of: datetime,
    ) -> InstrumentHistoryRecord | None:
        """Return latest effective and knowledge-eligible identity state."""
        ...


@runtime_checkable
class CompactionManifestRepository(Protocol):
    """Append-only audit contract for replay-verified compaction manifests."""

    def append(self, manifest: CompactionManifest) -> AppendResult:
        """Insert once, accept exact replay, and reject conflicting content."""
        ...

    def get(self, manifest_id: str) -> CompactionManifest | None:
        """Return exact manifest, or None without fabricating verification."""
        ...

    def list_manifests(self) -> tuple[CompactionManifest, ...]:
        """Return manifests in deterministic creation/identity order."""
        ...
