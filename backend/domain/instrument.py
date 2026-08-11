"""Canonical, venue-neutral instrument identity primitives.

The domain identity deliberately keeps exchange parsing outside this module.
Adapters must provide every identity component explicitly; a venue symbol alone
is never treated as a complete identity.
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping
from urllib.parse import quote


INSTRUMENT_IDENTITY_SCHEMA_VERSION = "1.0"


class MarketType(str, Enum):
    """Stable canonical market types used on storage and transport wires."""

    SPOT = "spot"
    PERPETUAL = "perpetual"
    FUTURE = "future"
    OPTION = "option"


_SERIALIZED_FIELDS = frozenset(
    {
        "venue",
        "market_type",
        "base_asset",
        "quote_asset",
        "venue_symbol",
        "schema_version",
    }
)
_VENUE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
_ASSET_PATTERN = re.compile(r"^[A-Z0-9][A-Z0-9._-]*$")


@dataclass(frozen=True, slots=True)
class InstrumentIdentity:
    """Deterministic identity for one instrument on one venue and market."""

    venue: str
    market_type: MarketType
    base_asset: str
    quote_asset: str
    venue_symbol: str
    schema_version: str = INSTRUMENT_IDENTITY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.market_type, MarketType):
            raise TypeError("market_type must be a MarketType")
        if self.schema_version != INSTRUMENT_IDENTITY_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{INSTRUMENT_IDENTITY_SCHEMA_VERSION!r} for InstrumentIdentity"
            )

        venue = _normalize_venue(self.venue)
        base_asset = normalize_asset_code(self.base_asset, "base_asset")
        quote_asset = normalize_asset_code(self.quote_asset, "quote_asset")
        venue_symbol = _normalize_venue_symbol(self.venue_symbol)

        if base_asset == quote_asset:
            raise ValueError("base_asset and quote_asset must be different")

        object.__setattr__(self, "venue", venue)
        object.__setattr__(self, "base_asset", base_asset)
        object.__setattr__(self, "quote_asset", quote_asset)
        object.__setattr__(self, "venue_symbol", venue_symbol)

    @property
    def canonical_id(self) -> str:
        """Return an unambiguous identifier suitable for keys and lineage."""

        encoded_symbol = quote(self.venue_symbol, safe="")
        return ":".join(
            (
                "instrument",
                self.schema_version,
                self.venue,
                self.market_type.value,
                self.base_asset,
                self.quote_asset,
                encoded_symbol,
            )
        )

    def to_dict(self) -> dict[str, str]:
        """Return the canonical storage/API projection."""

        return {
            "venue": self.venue,
            "market_type": self.market_type.value,
            "base_asset": self.base_asset,
            "quote_asset": self.quote_asset,
            "venue_symbol": self.venue_symbol,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        """Return deterministic compact JSON with stable key ordering."""

        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> InstrumentIdentity:
        """Reconstruct an identity without guessing absent fields."""

        _validate_mapping_fields(payload, _SERIALIZED_FIELDS, "instrument")
        try:
            market_type = MarketType(payload["market_type"])
        except (TypeError, ValueError) as error:
            raise ValueError("payload contains an invalid market type") from error

        return cls(
            venue=payload["venue"],
            market_type=market_type,
            base_asset=payload["base_asset"],
            quote_asset=payload["quote_asset"],
            venue_symbol=payload["venue_symbol"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> InstrumentIdentity:
        """Reconstruct an identity from canonical JSON."""

        if not isinstance(payload, str):
            raise TypeError("payload must be a JSON string")
        decoded = json.loads(payload)
        if not isinstance(decoded, dict):
            raise ValueError("instrument JSON must contain an object")
        return cls.from_dict(decoded)


def normalize_asset_code(value: Any, field_name: str = "asset") -> str:
    """Normalize a canonical asset code using an exchange-neutral rule."""

    normalized = _normalize_text(value, field_name).upper()
    if not _ASSET_PATTERN.fullmatch(normalized):
        raise ValueError(
            f"{field_name} must contain only ASCII letters, digits, '.', '_', or '-'"
        )
    return normalized


def _normalize_venue(value: Any) -> str:
    normalized = _normalize_text(value, "venue").casefold()
    if not _VENUE_PATTERN.fullmatch(normalized):
        raise ValueError(
            "venue must contain only ASCII letters, digits, '.', '_', or '-'"
        )
    return normalized


def _normalize_venue_symbol(value: Any) -> str:
    normalized = _normalize_text(value, "venue_symbol")
    if any(
        character.isspace()
        or unicodedata.category(character).startswith("C")
        for character in normalized
    ):
        raise ValueError(
            "venue_symbol must not contain whitespace or control characters"
        )
    return normalized


def _normalize_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = unicodedata.normalize("NFC", value.strip())
    if not normalized:
        raise ValueError(f"{field_name} must be non-empty")
    return normalized


def _validate_mapping_fields(
    payload: Mapping[str, Any],
    expected_fields: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    payload_fields = set(payload)
    missing_fields = expected_fields - payload_fields
    unknown_fields = payload_fields - expected_fields
    if missing_fields:
        raise ValueError(
            f"{label} payload is missing fields: "
            + ", ".join(sorted(missing_fields))
        )
    if unknown_fields:
        raise ValueError(
            f"{label} payload has unknown fields: "
            + ", ".join(sorted(str(field) for field in unknown_fields))
        )
