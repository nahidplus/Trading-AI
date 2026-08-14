"""Deterministic Binance evidence-reference builders for future observations."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime

from backend.domain.lineage import LineageReference, RecordKind
from backend.domain.temporal import canonical_utc


BINANCE_RAW_LINEAGE_SCHEMA_VERSION = "binance.raw.source.v1"
BINANCE_NORMALIZED_LINEAGE_SCHEMA_VERSION = "binance.normalized.evidence.v1"


def build_binance_raw_lineage_reference(
    *,
    source_reference: str,
    request_reference: str,
    response_bytes: bytes,
) -> LineageReference:
    """Identify exact raw bytes from explicit source and request inputs."""

    source = _required_text(source_reference, "source_reference")
    request = _required_text(request_reference, "request_reference")
    if not isinstance(response_bytes, bytes):
        raise TypeError("response_bytes must be exact bytes")
    payload = _canonical_bytes(
        {
            "source_reference": source,
            "request_reference": request,
            "response_sha256": hashlib.sha256(response_bytes).hexdigest(),
        }
    )
    return LineageReference(
        RecordKind.RAW,
        f"binance:raw:{hashlib.sha256(payload).hexdigest()}",
        BINANCE_RAW_LINEAGE_SCHEMA_VERSION,
    )


def build_binance_normalized_lineage_reference(
    *,
    raw_reference: LineageReference,
    observation_identity: str,
    event_time: datetime,
    parser_version: str,
    normalization_version: str,
) -> LineageReference:
    """Identify one normalized observation derived from one raw reference."""

    if not isinstance(raw_reference, LineageReference):
        raise TypeError("raw_reference must be a LineageReference")
    identity = _required_text(observation_identity, "observation_identity")
    timestamp = canonical_utc(event_time, "event_time")
    if timestamp is None:
        raise ValueError("event_time is required")
    parser = _required_text(parser_version, "parser_version")
    normalizer = _required_text(normalization_version, "normalization_version")
    payload = _canonical_bytes(
        {
            "raw_reference": raw_reference.canonical_id,
            "observation_identity": identity,
            "event_time": timestamp.isoformat(),
            "parser_version": parser,
            "normalization_version": normalizer,
        }
    )
    return LineageReference(
        RecordKind.NORMALIZED,
        f"binance:normalized:{hashlib.sha256(payload).hexdigest()}",
        BINANCE_NORMALIZED_LINEAGE_SCHEMA_VERSION,
    )


def _required_text(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    return value.strip()


def _canonical_bytes(payload: dict[str, str]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


__all__ = (
    "BINANCE_NORMALIZED_LINEAGE_SCHEMA_VERSION",
    "BINANCE_RAW_LINEAGE_SCHEMA_VERSION",
    "build_binance_normalized_lineage_reference",
    "build_binance_raw_lineage_reference",
)
