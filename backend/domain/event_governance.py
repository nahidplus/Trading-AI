"""Phase-0B event-risk source taxonomy and append-only audit contract."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime
from enum import Enum, IntEnum

from backend.domain.temporal import canonical_utc


class EventSourceTier(IntEnum):
    TIER_0_DIRECT_OFFICIAL = 0
    TIER_1_STRUCTURED_AUTHORITY = 1
    TIER_2_VERIFIED_NEWSWIRE = 2
    TIER_3_VERIFIED_SECONDARY_MEDIA = 3


class EventSeverity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class EventRiskAction(str, Enum):
    NONE = "none"
    PENALTY = "penalty"
    CRITICAL_FREEZE = "critical-freeze"


class EventAuditStatus(str, Enum):
    DISCOVERED = "discovered"
    CONFIRMED = "confirmed"
    CORRECTED = "corrected"
    RETRACTED = "retracted"


class CriticalConfirmationBasis(str, Enum):
    DIRECT_TIER_0_OR_1 = "direct-tier-0-or-1"
    CORROBORATED_POLICY = "corroborated-policy"


@dataclass(frozen=True, slots=True)
class EventAuditRecord:
    event_id: str
    source: str
    source_reference: str
    source_tier: EventSourceTier
    first_seen_at: datetime
    status: EventAuditStatus
    affected_assets: tuple[str, ...]
    scope: str
    severity: EventSeverity
    confidence: float
    action: EventRiskAction
    confirmed_at: datetime | None = None
    critical_confirmation_basis: CriticalConfirmationBasis | None = None
    corroborating_event_ids: tuple[str, ...] = ()
    corrects_event_id: str | None = None
    retracts_event_id: str | None = None
    revision_reason: str | None = None

    def __post_init__(self) -> None:
        for field_name in (
            "event_id",
            "source",
            "source_reference",
            "scope",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip())
        for field_name, enum_type in (
            ("source_tier", EventSourceTier),
            ("status", EventAuditStatus),
            ("severity", EventSeverity),
            ("action", EventRiskAction),
        ):
            if not isinstance(getattr(self, field_name), enum_type):
                raise TypeError(f"{field_name} must be {enum_type.__name__}")
        _validate_score(self.confidence, "confidence")
        object.__setattr__(
            self,
            "first_seen_at",
            canonical_utc(self.first_seen_at, "first_seen_at"),
        )
        confirmed_at = canonical_utc(self.confirmed_at, "confirmed_at")
        object.__setattr__(self, "confirmed_at", confirmed_at)
        if confirmed_at is not None and confirmed_at < self.first_seen_at:
            raise ValueError("confirmed_at cannot precede first_seen_at")

        assets = _canonical_identifiers(
            self.affected_assets,
            "affected_assets",
            uppercase=True,
        )
        object.__setattr__(self, "affected_assets", assets)
        corroborating = _canonical_identifiers(
            self.corroborating_event_ids,
            "corroborating_event_ids",
            uppercase=False,
        )
        if self.event_id in corroborating:
            raise ValueError("event cannot corroborate itself")
        object.__setattr__(self, "corroborating_event_ids", corroborating)

        self._validate_status()
        self._validate_critical_action()

    def _validate_status(self) -> None:
        if self.status is EventAuditStatus.DISCOVERED:
            if self.confirmed_at is not None:
                raise ValueError("discovered event cannot have confirmed_at")
        elif self.status is EventAuditStatus.CONFIRMED:
            if self.confirmed_at is None:
                raise ValueError("confirmed event requires confirmed_at")
        elif self.status is EventAuditStatus.CORRECTED:
            if not self.corrects_event_id or not self.revision_reason:
                raise ValueError(
                    "corrected event requires corrects_event_id and revision_reason"
                )
        elif self.status is EventAuditStatus.RETRACTED:
            if not self.retracts_event_id or not self.revision_reason:
                raise ValueError(
                    "retracted event requires retracts_event_id and revision_reason"
                )
        if self.corrects_event_id and self.retracts_event_id:
            raise ValueError("record cannot correct and retract simultaneously")
        if self.status is not EventAuditStatus.CORRECTED and self.corrects_event_id:
            raise ValueError("corrects_event_id requires corrected status")
        if self.status is not EventAuditStatus.RETRACTED and self.retracts_event_id:
            raise ValueError("retracts_event_id requires retracted status")

    def _validate_critical_action(self) -> None:
        if self.action is not EventRiskAction.CRITICAL_FREEZE:
            if self.critical_confirmation_basis is not None:
                raise ValueError(
                    "critical_confirmation_basis requires critical-freeze action"
                )
            return
        if self.status is not EventAuditStatus.CONFIRMED:
            raise ValueError("critical freeze requires confirmed event status")
        if self.severity is not EventSeverity.CRITICAL:
            raise ValueError("critical freeze requires critical severity")
        if self.critical_confirmation_basis is None:
            raise ValueError("critical freeze requires confirmation basis")
        if self.source_tier <= EventSourceTier.TIER_1_STRUCTURED_AUTHORITY:
            if (
                self.critical_confirmation_basis
                is not CriticalConfirmationBasis.DIRECT_TIER_0_OR_1
            ):
                raise ValueError("Tier 0/1 critical freeze must use direct basis")
        else:
            if (
                self.critical_confirmation_basis
                is not CriticalConfirmationBasis.CORROBORATED_POLICY
                or not self.corroborating_event_ids
            ):
                raise ValueError(
                    "Tier 2/3 critical freeze requires policy corroboration"
                )


def _canonical_identifiers(
    values: tuple[str, ...],
    field_name: str,
    *,
    uppercase: bool,
) -> tuple[str, ...]:
    if not isinstance(values, tuple):
        raise TypeError(f"{field_name} must be a tuple")
    canonical: list[str] = []
    for value in values:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must contain non-empty strings")
        normalized = value.strip()
        canonical.append(normalized.upper() if uppercase else normalized)
    if len(canonical) != len(set(canonical)):
        raise ValueError(f"{field_name} must not contain duplicates")
    return tuple(sorted(canonical))


def _validate_score(value: float, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{field_name} must be numeric")
    if not math.isfinite(float(value)) or not 0.0 <= float(value) <= 1.0:
        raise ValueError(f"{field_name} must be between 0.0 and 1.0")
