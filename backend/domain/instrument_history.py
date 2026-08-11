"""Point-in-time instrument identity and eligibility history contract."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum

from backend.domain.instrument import InstrumentIdentity
from backend.domain.temporal import canonical_utc


class InstrumentHistoryEvent(str, Enum):
    LISTED = "listed"
    RENAMED = "renamed"
    CONTRACT_MIGRATED = "contract-migrated"
    DELISTED = "delisted"
    ELIGIBILITY_CHANGED = "eligibility-changed"


@dataclass(frozen=True, slots=True)
class InstrumentHistoryRecord:
    record_id: str
    instrument_series_id: str
    instrument: InstrumentIdentity
    event: InstrumentHistoryEvent
    effective_at: datetime
    available_at: datetime
    eligible: bool
    source: str
    previous_instrument: InstrumentIdentity | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        for field_name in ("record_id", "instrument_series_id", "source"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip())
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        if not isinstance(self.event, InstrumentHistoryEvent):
            raise TypeError("event must be an InstrumentHistoryEvent")
        if not isinstance(self.eligible, bool):
            raise TypeError("eligible must be a boolean")
        if self.previous_instrument is not None and not isinstance(
            self.previous_instrument,
            InstrumentIdentity,
        ):
            raise TypeError(
                "previous_instrument must be an InstrumentIdentity or None"
            )
        for field_name in ("effective_at", "available_at"):
            canonical = canonical_utc(getattr(self, field_name), field_name)
            if canonical is None:
                raise ValueError(f"{field_name} is required")
            object.__setattr__(self, field_name, canonical)
        if self.reason is not None:
            if not isinstance(self.reason, str) or not self.reason.strip():
                raise ValueError("reason must be null or a non-empty string")
            object.__setattr__(self, "reason", self.reason.strip())
        self._validate_event_semantics()

    def _validate_event_semantics(self) -> None:
        if self.event is InstrumentHistoryEvent.LISTED:
            if self.previous_instrument is not None or not self.eligible:
                raise ValueError("listed event requires no previous identity and eligible")
        elif self.event is InstrumentHistoryEvent.RENAMED:
            previous = self._require_distinct_previous()
            if (
                previous.venue != self.instrument.venue
                or previous.market_type is not self.instrument.market_type
                or previous.base_asset != self.instrument.base_asset
                or previous.quote_asset != self.instrument.quote_asset
                or previous.venue_symbol == self.instrument.venue_symbol
            ):
                raise ValueError(
                    "renamed event may change only the venue symbol"
                )
        elif self.event is InstrumentHistoryEvent.CONTRACT_MIGRATED:
            previous = self._require_distinct_previous()
            if (
                previous.venue != self.instrument.venue
                or previous.base_asset != self.instrument.base_asset
                or previous.quote_asset != self.instrument.quote_asset
            ):
                raise ValueError(
                    "contract migration must preserve venue and asset pair"
                )
        elif self.event is InstrumentHistoryEvent.DELISTED:
            if self.eligible:
                raise ValueError("delisted event must be ineligible")
        elif self.event is InstrumentHistoryEvent.ELIGIBILITY_CHANGED:
            if self.previous_instrument is not None:
                raise ValueError(
                    "eligibility change cannot silently replace identity"
                )
            if not self.reason:
                raise ValueError("eligibility change requires reason")

    def _require_distinct_previous(self) -> InstrumentIdentity:
        if self.previous_instrument is None:
            raise ValueError(f"{self.event.value} requires previous_instrument")
        if self.previous_instrument == self.instrument:
            raise ValueError("previous and current identities must differ")
        return self.previous_instrument
