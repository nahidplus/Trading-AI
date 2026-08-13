"""Isolated SQLite persistence for Phase-0 raw, normalized, and lineage data.

The database path is always caller supplied.  This module has no import-time
filesystem effects and deliberately refuses the legacy ``trades.db`` name.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.domain.evidence import EvidenceEnvelope
from backend.domain.instrument import InstrumentIdentity
from backend.domain.instrument_history import (
    InstrumentHistoryEvent,
    InstrumentHistoryRecord,
)
from backend.domain.lineage import (
    LineageRecord,
    LineageReference,
    RecordKind,
    UniverseSnapshot,
)
from backend.domain.retention import CompactionManifest, RetentionDataClass
from backend.domain.universe import (
    CanonicalUniverseSnapshot,
    CanonicalUniverseSnapshotRecord,
)
from backend.domain.temporal import (
    canonical_utc,
    parse_timestamp,
    serialize_timestamp,
)
from backend.storage.interfaces import (
    AppendResult,
    LineageCycleError,
    MissingParentError,
    NormalizedEvidenceRecord,
    RawStoredRecord,
    StorageConflictError,
)


SQLITE_PHASE0_SCHEMA_VERSION = "1.1"
_SCHEMA_KEY = "phase0_raw_normalized_lineage"
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_SCHEMA_V1_TABLES = {
    "phase0_schema_meta",
    "phase0_lineage",
    "phase0_raw",
    "phase0_normalized",
}
_SCHEMA_V1_1_TABLES = _SCHEMA_V1_TABLES | {
    "phase0_record_catalog",
    "phase0_universe",
    "phase0_universe_membership",
    "phase0_instrument_history",
    "phase0_compaction_manifest",
    "phase0_compaction_source",
}
_CANONICAL_UNIVERSE_TABLES = {
    "phase0_canonical_universe",
}

_CREATE_V1_STATEMENTS = (
    """
    CREATE TABLE phase0_schema_meta (
        schema_key TEXT PRIMARY KEY,
        schema_version TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE phase0_lineage (
        reference_id TEXT PRIMARY KEY,
        payload_json TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE phase0_raw (
        reference_id TEXT PRIMARY KEY
            REFERENCES phase0_lineage(reference_id),
        payload BLOB NOT NULL,
        media_type TEXT NOT NULL CHECK (length(trim(media_type)) > 0)
    ) STRICT
    """,
    """
    CREATE TABLE phase0_normalized (
        reference_id TEXT PRIMARY KEY
            REFERENCES phase0_lineage(reference_id),
        available_at_us INTEGER,
        evidence_json TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE INDEX phase0_normalized_available_at_idx
    ON phase0_normalized(available_at_us, reference_id)
    """,
)

_CREATE_V1_1_STATEMENTS = (
    """
    CREATE TABLE phase0_record_catalog (
        data_class TEXT NOT NULL,
        record_id TEXT NOT NULL,
        storage_identity TEXT NOT NULL,
        PRIMARY KEY (data_class, record_id, storage_identity)
    ) STRICT
    """,
    """
    CREATE TABLE phase0_universe (
        reference_id TEXT PRIMARY KEY,
        universe_name TEXT NOT NULL,
        universe_version TEXT NOT NULL,
        effective_at_us INTEGER NOT NULL,
        available_at_us INTEGER NOT NULL,
        payload_json TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE phase0_universe_membership (
        reference_id TEXT NOT NULL
            REFERENCES phase0_universe(reference_id),
        instrument_id TEXT NOT NULL,
        membership_state TEXT NOT NULL,
        rank INTEGER NOT NULL CHECK (rank > 0),
        PRIMARY KEY (reference_id, instrument_id)
    ) STRICT
    """,
    """
    CREATE INDEX phase0_universe_as_of_idx
    ON phase0_universe(
        universe_name,
        effective_at_us,
        available_at_us,
        reference_id
    )
    """,
    """
    CREATE INDEX phase0_universe_membership_rank_idx
    ON phase0_universe_membership(reference_id, rank, instrument_id)
    """,
    """
    CREATE TABLE phase0_instrument_history (
        record_id TEXT PRIMARY KEY,
        instrument_series_id TEXT NOT NULL,
        effective_at_us INTEGER NOT NULL,
        available_at_us INTEGER NOT NULL,
        payload_json TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE INDEX phase0_instrument_history_as_of_idx
    ON phase0_instrument_history(
        instrument_series_id,
        effective_at_us,
        available_at_us,
        record_id
    )
    """,
    """
    CREATE TABLE phase0_compaction_manifest (
        manifest_id TEXT PRIMARY KEY,
        data_class TEXT NOT NULL,
        created_at_us INTEGER NOT NULL,
        payload_json TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE phase0_compaction_source (
        manifest_id TEXT NOT NULL
            REFERENCES phase0_compaction_manifest(manifest_id),
        source_record_id TEXT NOT NULL,
        PRIMARY KEY (manifest_id, source_record_id)
    ) STRICT
    """,
    """
    CREATE INDEX phase0_compaction_source_lookup_idx
    ON phase0_compaction_source(source_record_id, manifest_id)
    """,
)


class SQLiteSchemaError(RuntimeError):
    """The target database has an absent, partial, or incompatible schema."""


class SQLitePhase0Database:
    """Explicit owner of one isolated, versioned Phase-0 SQLite database."""

    def __init__(self, path: str | Path) -> None:
        if not isinstance(path, (str, Path)):
            raise TypeError("path must be a string or Path")
        self._path = Path(path)
        if str(path).strip() in {"", ":memory:"}:
            raise ValueError("a persistent caller-supplied database path is required")
        if self._path.name.casefold() == "trades.db":
            raise ValueError("the legacy trades.db database is outside Phase-0 scope")
        if not self._path.parent.exists():
            raise FileNotFoundError(self._path.parent)
        if self._path.exists() and not self._path.is_file():
            raise ValueError("database path must identify a file")
        self._initialize_schema()

    @property
    def path(self) -> Path:
        return self._path

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self._path, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def _initialize_schema(self) -> None:
        with self._connect() as connection:
            user_tables = connection.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                ORDER BY name
                """
            ).fetchall()
            table_names = {row["name"] for row in user_tables}

            if "phase0_schema_meta" in table_names:
                row = connection.execute(
                    """
                    SELECT schema_version
                    FROM phase0_schema_meta
                    WHERE schema_key = ?
                    """,
                    (_SCHEMA_KEY,),
                ).fetchone()
                if row is None:
                    raise SQLiteSchemaError("missing Phase-0 SQLite schema version")
                schema_version = row["schema_version"]
                if schema_version == "1.0":
                    if table_names != _SCHEMA_V1_TABLES:
                        raise SQLiteSchemaError(
                            "partial, mixed, or unknown Phase-0 SQLite schema"
                        )
                    self._migrate_v1_to_v1_1(connection)
                    return
                if schema_version != SQLITE_PHASE0_SCHEMA_VERSION:
                    raise SQLiteSchemaError(
                        "incompatible Phase-0 SQLite schema version"
                    )
                if table_names not in (
                    _SCHEMA_V1_1_TABLES,
                    _SCHEMA_V1_1_TABLES | _CANONICAL_UNIVERSE_TABLES,
                ):
                    raise SQLiteSchemaError(
                        "partial, mixed, or unknown Phase-0 SQLite schema"
                    )
                return

            if table_names:
                raise SQLiteSchemaError(
                    "target database is not empty or Phase-0 managed"
                )

            connection.execute("BEGIN IMMEDIATE")
            for statement in _CREATE_V1_STATEMENTS + _CREATE_V1_1_STATEMENTS:
                connection.execute(statement)
            connection.execute(
                """
                INSERT INTO phase0_schema_meta(schema_key, schema_version)
                VALUES (?, ?)
                """,
                (_SCHEMA_KEY, SQLITE_PHASE0_SCHEMA_VERSION),
            )

    @staticmethod
    def _migrate_v1_to_v1_1(connection: sqlite3.Connection) -> None:
        connection.execute("BEGIN IMMEDIATE")
        for statement in _CREATE_V1_1_STATEMENTS:
            connection.execute(statement)
        rows = connection.execute(
            "SELECT payload_json FROM phase0_lineage ORDER BY reference_id"
        ).fetchall()
        for row in rows:
            record = LineageRecord.from_json(row["payload_json"])
            _catalog_lineage(connection, record)
        cursor = connection.execute(
            """
            UPDATE phase0_schema_meta
            SET schema_version = ?
            WHERE schema_key = ? AND schema_version = '1.0'
            """,
            (SQLITE_PHASE0_SCHEMA_VERSION, _SCHEMA_KEY),
        )
        if cursor.rowcount != 1:
            raise SQLiteSchemaError("Phase-0 SQLite schema migration lost ownership")


def _timestamp_to_microseconds(value: datetime, field_name: str) -> int:
    canonical = canonical_utc(value, field_name)
    delta = canonical - _UNIX_EPOCH
    return (
        (delta.days * 86_400 + delta.seconds) * 1_000_000
        + delta.microseconds
    )


_LINEAGE_DATA_CLASSES = {
    RecordKind.RAW: RetentionDataClass.RAW,
    RecordKind.NORMALIZED: RetentionDataClass.NORMALIZED,
    RecordKind.FEATURE: RetentionDataClass.FEATURE,
    RecordKind.SIGNAL: RetentionDataClass.SIGNAL,
    RecordKind.OUTCOME: RetentionDataClass.OUTCOME,
    RecordKind.UNIVERSE_SNAPSHOT: RetentionDataClass.UNIVERSE_HISTORY,
}


def _canonical_universe_table_exists(connection: sqlite3.Connection) -> bool:
    row = connection.execute(
        """
        SELECT 1
        FROM sqlite_master
        WHERE type = 'table' AND name = 'phase0_canonical_universe'
        """
    ).fetchone()
    return row is not None


def _ensure_canonical_universe_table(connection: sqlite3.Connection) -> None:
    """Create the additive canonical table lazily without changing Phase-0 tables."""

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS phase0_canonical_universe (
            reference_id TEXT PRIMARY KEY,
            universe_name TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            universe_version TEXT NOT NULL,
            effective_at_us INTEGER NOT NULL,
            available_at_us INTEGER NOT NULL,
            created_at_us INTEGER NOT NULL,
            payload_json TEXT NOT NULL
        ) STRICT
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS phase0_canonical_universe_as_of_idx
        ON phase0_canonical_universe(
            universe_name,
            effective_at_us,
            available_at_us,
            created_at_us,
            reference_id
        )
        """
    )


def _append_catalog_entry(
    connection: sqlite3.Connection,
    data_class: RetentionDataClass,
    record_id: str,
    storage_identity: str,
) -> AppendResult:
    existing = connection.execute(
        """
        SELECT storage_identity
        FROM phase0_record_catalog
        WHERE data_class = ?
          AND record_id = ?
          AND storage_identity = ?
        """,
        (data_class.value, record_id, storage_identity),
    ).fetchone()
    if existing is None:
        connection.execute(
            """
            INSERT INTO phase0_record_catalog(
                data_class,
                record_id,
                storage_identity
            ) VALUES (?, ?, ?)
            """,
            (data_class.value, record_id, storage_identity),
        )
        return AppendResult.INSERTED
    return AppendResult.ALREADY_PRESENT


def _catalog_lineage(
    connection: sqlite3.Connection,
    record: LineageRecord,
) -> AppendResult:
    return _append_catalog_entry(
        connection,
        _LINEAGE_DATA_CLASSES[record.reference.record_kind],
        record.reference.record_id,
        record.reference.canonical_id,
    )


def _append_lineage(
    connection: sqlite3.Connection,
    record: LineageRecord,
) -> AppendResult:
    reference_id = record.reference.canonical_id
    payload_json = record.to_json()
    existing = connection.execute(
        "SELECT payload_json FROM phase0_lineage WHERE reference_id = ?",
        (reference_id,),
    ).fetchone()
    if existing is None:
        connection.execute(
            "INSERT INTO phase0_lineage(reference_id, payload_json) VALUES (?, ?)",
            (reference_id, payload_json),
        )
        result = AppendResult.INSERTED
    elif existing["payload_json"] == payload_json:
        result = AppendResult.ALREADY_PRESENT
    else:
        raise StorageConflictError(reference_id)
    _catalog_lineage(connection, record)
    return result


class SQLiteLineageRepository:
    """Append-only lineage storage with deterministic backward traversal."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(self, record: LineageRecord) -> AppendResult:
        if not isinstance(record, LineageRecord):
            raise TypeError("record must be a LineageRecord")
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            return _append_lineage(connection, record)

    def get(self, reference: LineageReference) -> LineageRecord | None:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        with self._database._connect() as connection:
            row = connection.execute(
                "SELECT payload_json FROM phase0_lineage WHERE reference_id = ?",
                (reference.canonical_id,),
            ).fetchone()
        return None if row is None else LineageRecord.from_json(row["payload_json"])

    def list_records(self) -> tuple[LineageRecord, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                "SELECT payload_json FROM phase0_lineage ORDER BY reference_id"
            ).fetchall()
        return tuple(LineageRecord.from_json(row["payload_json"]) for row in rows)

    def traverse_backwards(
        self,
        reference: LineageReference,
    ) -> tuple[LineageRecord, ...]:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        result: list[LineageRecord] = []
        visiting: set[LineageReference] = set()
        visited: set[LineageReference] = set()

        def visit(current_reference: LineageReference) -> None:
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

        visit(reference)
        return tuple(result)


class SQLiteRawRecordRepository:
    """Atomic raw-payload plus RAW-lineage persistence."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(self, record: RawStoredRecord) -> AppendResult:
        if not isinstance(record, RawStoredRecord):
            raise TypeError("record must be a RawStoredRecord")
        reference_id = record.reference.canonical_id
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _append_lineage(connection, record.lineage)
            existing = connection.execute(
                "SELECT payload, media_type FROM phase0_raw WHERE reference_id = ?",
                (reference_id,),
            ).fetchone()
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_raw(reference_id, payload, media_type)
                    VALUES (?, ?, ?)
                    """,
                    (reference_id, record.payload, record.media_type),
                )
                return AppendResult.INSERTED
            if (
                bytes(existing["payload"]) == record.payload
                and existing["media_type"] == record.media_type
            ):
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(reference_id)

    def get(self, reference: LineageReference) -> RawStoredRecord | None:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT l.payload_json, r.payload, r.media_type
                FROM phase0_raw AS r
                JOIN phase0_lineage AS l USING (reference_id)
                WHERE r.reference_id = ?
                """,
                (reference.canonical_id,),
            ).fetchone()
        if row is None:
            return None
        return RawStoredRecord(
            lineage=LineageRecord.from_json(row["payload_json"]),
            payload=bytes(row["payload"]),
            media_type=row["media_type"],
        )

    def list_records(self) -> tuple[RawStoredRecord, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT l.payload_json, r.payload, r.media_type
                FROM phase0_raw AS r
                JOIN phase0_lineage AS l USING (reference_id)
                ORDER BY r.reference_id
                """
            ).fetchall()
        return tuple(
            RawStoredRecord(
                lineage=LineageRecord.from_json(row["payload_json"]),
                payload=bytes(row["payload"]),
                media_type=row["media_type"],
            )
            for row in rows
        )


class SQLiteNormalizedEvidenceRepository:
    """Atomic normalized-evidence plus lineage persistence and SQL as-of reads."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(self, record: NormalizedEvidenceRecord) -> AppendResult:
        if not isinstance(record, NormalizedEvidenceRecord):
            raise TypeError("record must be a NormalizedEvidenceRecord")
        reference_id = record.reference.canonical_id
        available_at_us = (
            None
            if record.evidence.available_at is None
            else _timestamp_to_microseconds(
                record.evidence.available_at,
                "available_at",
            )
        )
        evidence_json = record.evidence.to_json()
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _append_lineage(connection, record.lineage)
            existing = connection.execute(
                """
                SELECT available_at_us, evidence_json
                FROM phase0_normalized
                WHERE reference_id = ?
                """,
                (reference_id,),
            ).fetchone()
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_normalized(
                        reference_id,
                        available_at_us,
                        evidence_json
                    ) VALUES (?, ?, ?)
                    """,
                    (reference_id, available_at_us, evidence_json),
                )
                return AppendResult.INSERTED
            if (
                existing["available_at_us"] == available_at_us
                and existing["evidence_json"] == evidence_json
            ):
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(reference_id)

    def get(
        self,
        reference: LineageReference,
    ) -> NormalizedEvidenceRecord | None:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT l.payload_json, n.evidence_json
                FROM phase0_normalized AS n
                JOIN phase0_lineage AS l USING (reference_id)
                WHERE n.reference_id = ?
                """,
                (reference.canonical_id,),
            ).fetchone()
        return None if row is None else self._from_row(row)

    def list_records(self) -> tuple[NormalizedEvidenceRecord, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT l.payload_json, n.evidence_json
                FROM phase0_normalized AS n
                JOIN phase0_lineage AS l USING (reference_id)
                ORDER BY n.reference_id
                """
            ).fetchall()
        return tuple(self._from_row(row) for row in rows)

    def list_as_of(
        self,
        as_of: datetime,
    ) -> tuple[NormalizedEvidenceRecord, ...]:
        as_of_us = _timestamp_to_microseconds(as_of, "as_of")
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT l.payload_json, n.evidence_json
                FROM phase0_normalized AS n
                JOIN phase0_lineage AS l USING (reference_id)
                WHERE n.available_at_us IS NOT NULL
                  AND n.available_at_us <= ?
                ORDER BY n.reference_id
                """,
                (as_of_us,),
            ).fetchall()
        return tuple(self._from_row(row) for row in rows)

    @staticmethod
    def _from_row(row: sqlite3.Row) -> NormalizedEvidenceRecord:
        return NormalizedEvidenceRecord(
            lineage=LineageRecord.from_json(row["payload_json"]),
            evidence=EvidenceEnvelope.from_json(row["evidence_json"]),
        )


def _canonical_json(payload: dict[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _decode_object(payload: str, label: str) -> dict[str, Any]:
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise ValueError(f"{label} JSON must contain an object")
    return decoded


_INSTRUMENT_HISTORY_FIELDS = {
    "storage_encoding_version",
    "record_id",
    "instrument_series_id",
    "instrument",
    "event",
    "effective_at",
    "available_at",
    "eligible",
    "source",
    "previous_instrument",
    "reason",
}


def _encode_instrument_history(record: InstrumentHistoryRecord) -> str:
    return _canonical_json(
        {
            "storage_encoding_version": "1.0",
            "record_id": record.record_id,
            "instrument_series_id": record.instrument_series_id,
            "instrument": record.instrument.to_dict(),
            "event": record.event.value,
            "effective_at": serialize_timestamp(
                record.effective_at,
                "effective_at",
            ),
            "available_at": serialize_timestamp(
                record.available_at,
                "available_at",
            ),
            "eligible": record.eligible,
            "source": record.source,
            "previous_instrument": (
                None
                if record.previous_instrument is None
                else record.previous_instrument.to_dict()
            ),
            "reason": record.reason,
        }
    )


def _decode_instrument_history(payload: str) -> InstrumentHistoryRecord:
    decoded = _decode_object(payload, "instrument history")
    if set(decoded) != _INSTRUMENT_HISTORY_FIELDS:
        raise ValueError("instrument-history storage fields are incompatible")
    if decoded["storage_encoding_version"] != "1.0":
        raise ValueError("instrument-history storage encoding is incompatible")
    previous_payload = decoded["previous_instrument"]
    return InstrumentHistoryRecord(
        record_id=decoded["record_id"],
        instrument_series_id=decoded["instrument_series_id"],
        instrument=InstrumentIdentity.from_dict(decoded["instrument"]),
        event=InstrumentHistoryEvent(decoded["event"]),
        effective_at=parse_timestamp(decoded["effective_at"], "effective_at"),
        available_at=parse_timestamp(decoded["available_at"], "available_at"),
        eligible=decoded["eligible"],
        source=decoded["source"],
        previous_instrument=(
            None
            if previous_payload is None
            else InstrumentIdentity.from_dict(previous_payload)
        ),
        reason=decoded["reason"],
    )


_COMPACTION_MANIFEST_FIELDS = {
    "storage_encoding_version",
    "manifest_id",
    "data_class",
    "source_record_ids",
    "compacted_record_id",
    "transformation_version",
    "created_at",
    "replay_verified",
}


def _encode_compaction_manifest(manifest: CompactionManifest) -> str:
    return _canonical_json(
        {
            "storage_encoding_version": "1.0",
            "manifest_id": manifest.manifest_id,
            "data_class": manifest.data_class.value,
            "source_record_ids": list(manifest.source_record_ids),
            "compacted_record_id": manifest.compacted_record_id,
            "transformation_version": manifest.transformation_version,
            "created_at": serialize_timestamp(manifest.created_at, "created_at"),
            "replay_verified": manifest.replay_verified,
        }
    )


def _decode_compaction_manifest(payload: str) -> CompactionManifest:
    decoded = _decode_object(payload, "compaction manifest")
    if set(decoded) != _COMPACTION_MANIFEST_FIELDS:
        raise ValueError("compaction-manifest storage fields are incompatible")
    if decoded["storage_encoding_version"] != "1.0":
        raise ValueError("compaction-manifest storage encoding is incompatible")
    source_ids = decoded["source_record_ids"]
    if not isinstance(source_ids, list):
        raise TypeError("serialized source_record_ids must be a list")
    return CompactionManifest(
        manifest_id=decoded["manifest_id"],
        data_class=RetentionDataClass(decoded["data_class"]),
        source_record_ids=tuple(source_ids),
        compacted_record_id=decoded["compacted_record_id"],
        transformation_version=decoded["transformation_version"],
        created_at=parse_timestamp(decoded["created_at"], "created_at"),
        replay_verified=decoded["replay_verified"],
    )


class SQLiteUniverseHistoryRepository:
    """Append-only point-in-time universe snapshots with SQL as-of lookup."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(
        self,
        snapshot: UniverseSnapshot | CanonicalUniverseSnapshotRecord | CanonicalUniverseSnapshot,
    ) -> AppendResult:
        if isinstance(snapshot, CanonicalUniverseSnapshotRecord):
            return self.append_canonical(snapshot)
        if isinstance(snapshot, CanonicalUniverseSnapshot):
            return self.append_canonical(
                CanonicalUniverseSnapshotRecord(snapshot=snapshot, decisions=()),
            )
        if not isinstance(snapshot, UniverseSnapshot):
            raise TypeError(
                "snapshot must be a UniverseSnapshot, CanonicalUniverseSnapshot, "
                "or CanonicalUniverseSnapshotRecord"
            )
        reference_id = snapshot.reference.canonical_id
        payload_json = snapshot.to_json()
        effective_at_us = _timestamp_to_microseconds(
            snapshot.effective_at,
            "effective_at",
        )
        available_at_us = _timestamp_to_microseconds(
            snapshot.available_at,
            "available_at",
        )
        expected_memberships = tuple(
            (
                membership.instrument.canonical_id,
                membership.state.value,
                membership.rank,
            )
            for membership in snapshot.memberships
        )
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _append_catalog_entry(
                connection,
                RetentionDataClass.UNIVERSE_HISTORY,
                snapshot.reference.record_id,
                reference_id,
            )
            existing = connection.execute(
                """
                SELECT universe_name, universe_version, effective_at_us,
                       available_at_us, payload_json
                FROM phase0_universe
                WHERE reference_id = ?
                """,
                (reference_id,),
            ).fetchone()
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_universe(
                        reference_id,
                        universe_name,
                        universe_version,
                        effective_at_us,
                        available_at_us,
                        payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        reference_id,
                        snapshot.universe_name,
                        snapshot.universe_version,
                        effective_at_us,
                        available_at_us,
                        payload_json,
                    ),
                )
                for instrument_id, state, rank in expected_memberships:
                    connection.execute(
                        """
                        INSERT INTO phase0_universe_membership(
                            reference_id,
                            instrument_id,
                            membership_state,
                            rank
                        ) VALUES (?, ?, ?, ?)
                        """,
                        (reference_id, instrument_id, state, rank),
                    )
                return AppendResult.INSERTED

            actual_header = (
                existing["universe_name"],
                existing["universe_version"],
                existing["effective_at_us"],
                existing["available_at_us"],
                existing["payload_json"],
            )
            expected_header = (
                snapshot.universe_name,
                snapshot.universe_version,
                effective_at_us,
                available_at_us,
                payload_json,
            )
            child_rows = connection.execute(
                """
                SELECT instrument_id, membership_state, rank
                FROM phase0_universe_membership
                WHERE reference_id = ?
                ORDER BY rank, instrument_id
                """,
                (reference_id,),
            ).fetchall()
            actual_memberships = tuple(
                (row["instrument_id"], row["membership_state"], row["rank"])
                for row in child_rows
            )
            if (
                actual_header == expected_header
                and actual_memberships == expected_memberships
            ):
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(reference_id)

    def get(self, reference: LineageReference) -> UniverseSnapshot | None:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        with self._database._connect() as connection:
            row = connection.execute(
                "SELECT payload_json FROM phase0_universe WHERE reference_id = ?",
                (reference.canonical_id,),
            ).fetchone()
        if row is not None:
            return UniverseSnapshot.from_json(row["payload_json"])
        return self.get_canonical(reference)

    def append_snapshot(
        self,
        snapshot: UniverseSnapshot | CanonicalUniverseSnapshotRecord | CanonicalUniverseSnapshot,
    ) -> AppendResult:
        return self.append(snapshot)

    def list_snapshots(self) -> tuple[UniverseSnapshot, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT payload_json
                FROM phase0_universe
                ORDER BY effective_at_us, available_at_us, reference_id
                """
            ).fetchall()
        return tuple(UniverseSnapshot.from_json(row["payload_json"]) for row in rows)

    def get_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> UniverseSnapshot | None:
        if not isinstance(universe_name, str) or not universe_name.strip():
            raise ValueError("universe_name must be a non-empty string")
        normalized_name = universe_name.strip().casefold()
        as_of_us = _timestamp_to_microseconds(as_of, "as_of")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT payload_json
                FROM phase0_universe
                WHERE universe_name = ?
                  AND effective_at_us <= ?
                  AND available_at_us <= ?
                ORDER BY effective_at_us DESC,
                         available_at_us DESC,
                         reference_id DESC
                LIMIT 1
                """,
                (normalized_name, as_of_us, as_of_us),
            ).fetchone()
        return None if row is None else UniverseSnapshot.from_json(row["payload_json"])

    def append_canonical(self, record: CanonicalUniverseSnapshotRecord) -> AppendResult:
        if not isinstance(record, CanonicalUniverseSnapshotRecord):
            raise TypeError("record must be a CanonicalUniverseSnapshotRecord")
        reference_id = record.snapshot_reference.canonical_id
        payload_json = record.to_json()
        effective_at_us = _timestamp_to_microseconds(record.snapshot.effective_at, "effective_at")
        available_at_us = _timestamp_to_microseconds(record.snapshot.available_at, "available_at")
        created_at_us = _timestamp_to_microseconds(record.snapshot.created_at, "created_at")
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _ensure_canonical_universe_table(connection)
            lineage_record = record.lineage_record
            if lineage_record is not None:
                _append_lineage(connection, lineage_record)
            _append_catalog_entry(
                connection,
                RetentionDataClass.UNIVERSE_HISTORY,
                record.snapshot.snapshot_id,
                reference_id,
            )
            existing = connection.execute(
                """
                SELECT universe_name, snapshot_id, universe_version,
                       effective_at_us, available_at_us, created_at_us,
                       payload_json
                FROM phase0_canonical_universe
                WHERE reference_id = ?
                """,
                (reference_id,),
            ).fetchone()
            expected = (
                record.universe_name,
                record.snapshot.snapshot_id,
                record.snapshot.universe_version,
                effective_at_us,
                available_at_us,
                created_at_us,
                payload_json,
            )
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_canonical_universe(
                        reference_id,
                        universe_name,
                        snapshot_id,
                        universe_version,
                        effective_at_us,
                        available_at_us,
                        created_at_us,
                        payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (reference_id, *expected),
                )
                return AppendResult.INSERTED
            actual = (
                existing["universe_name"],
                existing["snapshot_id"],
                existing["universe_version"],
                existing["effective_at_us"],
                existing["available_at_us"],
                existing["created_at_us"],
                existing["payload_json"],
            )
            if actual == expected:
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(reference_id)

    def append_canonical_snapshot(
        self,
        record: CanonicalUniverseSnapshotRecord,
    ) -> AppendResult:
        return self.append_canonical(record)

    def get_canonical(
        self,
        reference: LineageReference,
    ) -> CanonicalUniverseSnapshotRecord | None:
        if not isinstance(reference, LineageReference):
            raise TypeError("reference must be a LineageReference")
        with self._database._connect() as connection:
            if not _canonical_universe_table_exists(connection):
                return None
            row = connection.execute(
                "SELECT payload_json FROM phase0_canonical_universe WHERE reference_id = ?",
                (reference.canonical_id,),
            ).fetchone()
        return None if row is None else CanonicalUniverseSnapshotRecord.from_json(row["payload_json"])

    def get_canonical_snapshot(
        self,
        reference: LineageReference,
    ) -> CanonicalUniverseSnapshotRecord | None:
        return self.get_canonical(reference)

    def list_canonical_snapshots(self) -> tuple[CanonicalUniverseSnapshotRecord, ...]:
        with self._database._connect() as connection:
            if not _canonical_universe_table_exists(connection):
                return ()
            rows = connection.execute(
                """
                SELECT payload_json
                FROM phase0_canonical_universe
                ORDER BY effective_at_us, available_at_us, created_at_us, reference_id
                """
            ).fetchall()
        return tuple(CanonicalUniverseSnapshotRecord.from_json(row["payload_json"]) for row in rows)

    def list_canonical(self) -> tuple[CanonicalUniverseSnapshotRecord, ...]:
        return self.list_canonical_snapshots()

    def get_canonical_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> CanonicalUniverseSnapshotRecord | None:
        if not isinstance(universe_name, str) or not universe_name.strip():
            raise ValueError("universe_name must be a non-empty string")
        normalized_name = universe_name.strip().casefold()
        as_of_us = _timestamp_to_microseconds(as_of, "as_of")
        with self._database._connect() as connection:
            if not _canonical_universe_table_exists(connection):
                return None
            row = connection.execute(
                """
                SELECT payload_json
                FROM phase0_canonical_universe
                WHERE universe_name = ?
                  AND effective_at_us <= ?
                  AND available_at_us <= ?
                ORDER BY effective_at_us DESC,
                         available_at_us DESC,
                         created_at_us DESC,
                         reference_id DESC
                LIMIT 1
                """,
                (normalized_name, as_of_us, as_of_us),
            ).fetchone()
        return None if row is None else CanonicalUniverseSnapshotRecord.from_json(row["payload_json"])

    def get_canonical_snapshot_as_of(
        self,
        universe_name: str,
        as_of: datetime,
    ) -> CanonicalUniverseSnapshotRecord | None:
        return self.get_canonical_as_of(universe_name, as_of)


class SQLiteInstrumentHistoryRepository:
    """Append-only identity history with database-level temporal eligibility."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(self, record: InstrumentHistoryRecord) -> AppendResult:
        if not isinstance(record, InstrumentHistoryRecord):
            raise TypeError("record must be an InstrumentHistoryRecord")
        payload_json = _encode_instrument_history(record)
        effective_at_us = _timestamp_to_microseconds(
            record.effective_at,
            "effective_at",
        )
        available_at_us = _timestamp_to_microseconds(
            record.available_at,
            "available_at",
        )
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _append_catalog_entry(
                connection,
                RetentionDataClass.INSTRUMENT_HISTORY,
                record.record_id,
                f"instrument-history:{record.record_id}",
            )
            existing = connection.execute(
                """
                SELECT instrument_series_id, effective_at_us,
                       available_at_us, payload_json
                FROM phase0_instrument_history
                WHERE record_id = ?
                """,
                (record.record_id,),
            ).fetchone()
            expected = (
                record.instrument_series_id,
                effective_at_us,
                available_at_us,
                payload_json,
            )
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_instrument_history(
                        record_id,
                        instrument_series_id,
                        effective_at_us,
                        available_at_us,
                        payload_json
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (record.record_id, *expected),
                )
                return AppendResult.INSERTED
            actual = (
                existing["instrument_series_id"],
                existing["effective_at_us"],
                existing["available_at_us"],
                existing["payload_json"],
            )
            if actual == expected:
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(record.record_id)

    def get(self, record_id: str) -> InstrumentHistoryRecord | None:
        if not isinstance(record_id, str) or not record_id.strip():
            raise ValueError("record_id must be a non-empty string")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT payload_json
                FROM phase0_instrument_history
                WHERE record_id = ?
                """,
                (record_id.strip(),),
            ).fetchone()
        return None if row is None else _decode_instrument_history(row["payload_json"])

    def list_records(self) -> tuple[InstrumentHistoryRecord, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT payload_json
                FROM phase0_instrument_history
                ORDER BY effective_at_us, available_at_us, record_id
                """
            ).fetchall()
        return tuple(_decode_instrument_history(row["payload_json"]) for row in rows)

    def get_as_of(
        self,
        instrument_series_id: str,
        as_of: datetime,
    ) -> InstrumentHistoryRecord | None:
        if (
            not isinstance(instrument_series_id, str)
            or not instrument_series_id.strip()
        ):
            raise ValueError("instrument_series_id must be a non-empty string")
        as_of_us = _timestamp_to_microseconds(as_of, "as_of")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT payload_json
                FROM phase0_instrument_history
                WHERE instrument_series_id = ?
                  AND effective_at_us <= ?
                  AND available_at_us <= ?
                ORDER BY effective_at_us DESC,
                         available_at_us DESC,
                         record_id DESC
                LIMIT 1
                """,
                (instrument_series_id.strip(), as_of_us, as_of_us),
            ).fetchone()
        return None if row is None else _decode_instrument_history(row["payload_json"])


class SQLiteCompactionManifestRepository:
    """Append-only persisted compaction evidence; never executes deletion."""

    def __init__(self, database: SQLitePhase0Database) -> None:
        if not isinstance(database, SQLitePhase0Database):
            raise TypeError("database must be a SQLitePhase0Database")
        self._database = database

    def append(self, manifest: CompactionManifest) -> AppendResult:
        if not isinstance(manifest, CompactionManifest):
            raise TypeError("manifest must be a CompactionManifest")
        payload_json = _encode_compaction_manifest(manifest)
        created_at_us = _timestamp_to_microseconds(
            manifest.created_at,
            "created_at",
        )
        expected_sources = manifest.source_record_ids
        with self._database._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._validate_local_source_classes(connection, manifest)
            existing = connection.execute(
                """
                SELECT data_class, created_at_us, payload_json
                FROM phase0_compaction_manifest
                WHERE manifest_id = ?
                """,
                (manifest.manifest_id,),
            ).fetchone()
            if existing is None:
                connection.execute(
                    """
                    INSERT INTO phase0_compaction_manifest(
                        manifest_id,
                        data_class,
                        created_at_us,
                        payload_json
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (
                        manifest.manifest_id,
                        manifest.data_class.value,
                        created_at_us,
                        payload_json,
                    ),
                )
                for source_record_id in expected_sources:
                    connection.execute(
                        """
                        INSERT INTO phase0_compaction_source(
                            manifest_id,
                            source_record_id
                        ) VALUES (?, ?)
                        """,
                        (manifest.manifest_id, source_record_id),
                    )
                return AppendResult.INSERTED

            source_rows = connection.execute(
                """
                SELECT source_record_id
                FROM phase0_compaction_source
                WHERE manifest_id = ?
                ORDER BY source_record_id
                """,
                (manifest.manifest_id,),
            ).fetchall()
            actual = (
                existing["data_class"],
                existing["created_at_us"],
                existing["payload_json"],
                tuple(row["source_record_id"] for row in source_rows),
            )
            expected = (
                manifest.data_class.value,
                created_at_us,
                payload_json,
                expected_sources,
            )
            if actual == expected:
                return AppendResult.ALREADY_PRESENT
            raise StorageConflictError(manifest.manifest_id)

    @staticmethod
    def _validate_local_source_classes(
        connection: sqlite3.Connection,
        manifest: CompactionManifest,
    ) -> None:
        for source_record_id in manifest.source_record_ids:
            rows = connection.execute(
                """
                SELECT data_class
                FROM phase0_record_catalog
                WHERE record_id = ?
                ORDER BY data_class
                """,
                (source_record_id,),
            ).fetchall()
            local_classes = {row["data_class"] for row in rows}
            if local_classes and manifest.data_class.value not in local_classes:
                raise StorageConflictError(
                    "compaction source data class mismatch: "
                    f"{source_record_id}"
                )

    def get(self, manifest_id: str) -> CompactionManifest | None:
        if not isinstance(manifest_id, str) or not manifest_id.strip():
            raise ValueError("manifest_id must be a non-empty string")
        with self._database._connect() as connection:
            row = connection.execute(
                """
                SELECT payload_json
                FROM phase0_compaction_manifest
                WHERE manifest_id = ?
                """,
                (manifest_id.strip(),),
            ).fetchone()
        return None if row is None else _decode_compaction_manifest(row["payload_json"])

    def list_manifests(self) -> tuple[CompactionManifest, ...]:
        with self._database._connect() as connection:
            rows = connection.execute(
                """
                SELECT payload_json
                FROM phase0_compaction_manifest
                ORDER BY created_at_us, manifest_id
                """
            ).fetchall()
        return tuple(_decode_compaction_manifest(row["payload_json"]) for row in rows)


class SQLitePhase0Store:
    """Convenience composition over the three focused repositories."""

    def __init__(self, path: str | Path) -> None:
        self.database = SQLitePhase0Database(path)
        self.lineage = SQLiteLineageRepository(self.database)
        self.raw = SQLiteRawRecordRepository(self.database)
        self.normalized = SQLiteNormalizedEvidenceRepository(self.database)
        self.universe = SQLiteUniverseHistoryRepository(self.database)
        self.canonical_universe = self.universe
        self.instrument_history = SQLiteInstrumentHistoryRepository(self.database)
        self.compaction_manifests = SQLiteCompactionManifestRepository(
            self.database
        )
