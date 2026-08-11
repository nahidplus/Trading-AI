"""Translate Binance order-book sequence fields into domain updates.

This module performs no network I/O and is not wired into the active scanner.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from backend.domain.book import BookSequenceUpdate, BookUpdateKind


def binance_snapshot_update(payload: Mapping[str, Any]) -> BookSequenceUpdate:
    """Translate a Binance depth snapshot's ``lastUpdateId``."""

    canonical_payload = _require_mapping(payload)
    last_update_id = _require_update_id(canonical_payload, "lastUpdateId")
    return BookSequenceUpdate(
        kind=BookUpdateKind.SNAPSHOT,
        first_update_id=last_update_id,
        final_update_id=last_update_id,
    )


def binance_delta_update(payload: Mapping[str, Any]) -> BookSequenceUpdate:
    """Translate Binance ``U``/``u``/optional ``pu`` sequence fields."""

    canonical_payload = _require_mapping(payload)
    previous_update_id = (
        _require_update_id(canonical_payload, "pu")
        if "pu" in canonical_payload
        else None
    )
    return BookSequenceUpdate(
        kind=BookUpdateKind.DELTA,
        first_update_id=_require_update_id(canonical_payload, "U"),
        final_update_id=_require_update_id(canonical_payload, "u"),
        previous_final_update_id=previous_update_id,
    )


def _require_mapping(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    return payload


def _require_update_id(payload: Mapping[str, Any], field_name: str) -> int:
    if field_name not in payload:
        raise ValueError(f"payload is missing {field_name}")
    value = payload[field_name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be non-negative")
    return value
