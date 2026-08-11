"""Explicit retention tiers and replay-safe compaction contracts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum

from backend.domain.temporal import canonical_utc


class RetentionDataClass(str, Enum):
    RAW = "raw"
    NORMALIZED = "normalized"
    FEATURE = "feature"
    SIGNAL = "signal"
    OUTCOME = "outcome"
    UNIVERSE_HISTORY = "universe-history"
    INSTRUMENT_HISTORY = "instrument-history"


REQUIRED_RETENTION_DATA_CLASSES = tuple(RetentionDataClass)


class RetentionAction(str, Enum):
    HOT = "hot"
    WARM = "warm"
    ARCHIVE = "archive"
    ARCHIVE_HOLD = "archive-hold"
    DELETE_CANDIDATE = "delete-candidate"


@dataclass(frozen=True, slots=True)
class RetentionRule:
    data_class: RetentionDataClass
    hot_for: timedelta
    warm_for: timedelta
    archive_for: timedelta
    allow_compacted_source_deletion: bool

    def __post_init__(self) -> None:
        if not isinstance(self.data_class, RetentionDataClass):
            raise TypeError("data_class must be a RetentionDataClass")
        for field_name in ("hot_for", "warm_for", "archive_for"):
            value = getattr(self, field_name)
            if not isinstance(value, timedelta):
                raise TypeError(f"{field_name} must be a timedelta")
            if value < timedelta(0):
                raise ValueError(f"{field_name} must be non-negative")
        if self.hot_for <= timedelta(0):
            raise ValueError("hot_for must be positive")
        if not isinstance(self.allow_compacted_source_deletion, bool):
            raise TypeError("allow_compacted_source_deletion must be boolean")


@dataclass(frozen=True, slots=True)
class RetentionPolicySet:
    version: str
    rules: tuple[RetentionRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.version, str) or not self.version.strip():
            raise ValueError("version is required")
        if not isinstance(self.rules, tuple) or any(
            not isinstance(rule, RetentionRule) for rule in self.rules
        ):
            raise TypeError("rules must be a RetentionRule tuple")
        by_class = {rule.data_class: rule for rule in self.rules}
        if len(by_class) != len(self.rules):
            raise ValueError("retention rules must be unique per data class")
        missing = set(REQUIRED_RETENTION_DATA_CLASSES) - set(by_class)
        if missing:
            raise ValueError(
                "retention policy is missing data classes: "
                + ", ".join(sorted(item.value for item in missing))
            )
        object.__setattr__(
            self,
            "rules",
            tuple(sorted(self.rules, key=lambda rule: rule.data_class.value)),
        )

    def rule_for(self, data_class: RetentionDataClass) -> RetentionRule:
        for rule in self.rules:
            if rule.data_class is data_class:
                return rule
        raise KeyError(data_class.value)


@dataclass(frozen=True, slots=True)
class CompactionManifest:
    manifest_id: str
    data_class: RetentionDataClass
    source_record_ids: tuple[str, ...]
    compacted_record_id: str
    transformation_version: str
    created_at: datetime
    replay_verified: bool

    def __post_init__(self) -> None:
        for field_name in (
            "manifest_id",
            "compacted_record_id",
            "transformation_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} is required")
            object.__setattr__(self, field_name, value.strip())
        if not isinstance(self.data_class, RetentionDataClass):
            raise TypeError("data_class must be a RetentionDataClass")
        if not isinstance(self.source_record_ids, tuple):
            raise TypeError("source_record_ids must be a tuple")
        source_ids = []
        for record_id in self.source_record_ids:
            if not isinstance(record_id, str) or not record_id.strip():
                raise ValueError("source_record_ids must contain non-empty strings")
            source_ids.append(record_id.strip())
        if not source_ids:
            raise ValueError("source_record_ids cannot be empty")
        if len(source_ids) != len(set(source_ids)):
            raise ValueError("source_record_ids cannot contain duplicates")
        if self.compacted_record_id in source_ids:
            raise ValueError("compacted record cannot be one of its source records")
        object.__setattr__(self, "source_record_ids", tuple(sorted(source_ids)))
        created_at = canonical_utc(self.created_at, "created_at")
        if created_at is None:
            raise ValueError("created_at is required")
        object.__setattr__(self, "created_at", created_at)
        if not isinstance(self.replay_verified, bool):
            raise TypeError("replay_verified must be a boolean")


@dataclass(frozen=True, slots=True)
class RetentionDecision:
    action: RetentionAction
    deletion_allowed: bool


def evaluate_retention(
    *,
    record_id: str,
    recorded_at: datetime,
    as_of: datetime,
    rule: RetentionRule,
    compaction_manifest: CompactionManifest | None = None,
) -> RetentionDecision:
    if not isinstance(record_id, str) or not record_id.strip():
        raise ValueError("record_id is required")
    if not isinstance(rule, RetentionRule):
        raise TypeError("rule must be a RetentionRule")
    canonical_recorded_at = canonical_utc(recorded_at, "recorded_at")
    canonical_as_of = canonical_utc(as_of, "as_of")
    if canonical_recorded_at is None or canonical_as_of is None:
        raise ValueError("recorded_at and as_of are required")
    age = canonical_as_of - canonical_recorded_at
    if age < timedelta(0):
        raise ValueError("as_of cannot precede recorded_at")

    hot_end = rule.hot_for
    warm_end = hot_end + rule.warm_for
    archive_end = warm_end + rule.archive_for
    if age < hot_end:
        return RetentionDecision(RetentionAction.HOT, False)
    if age < warm_end:
        return RetentionDecision(RetentionAction.WARM, False)
    if age < archive_end:
        return RetentionDecision(RetentionAction.ARCHIVE, False)

    deletion_allowed = (
        rule.allow_compacted_source_deletion
        and compaction_manifest is not None
        and compaction_manifest.data_class is rule.data_class
        and record_id.strip() in compaction_manifest.source_record_ids
        and compaction_manifest.replay_verified
        and compaction_manifest.created_at <= canonical_as_of
    )
    if deletion_allowed:
        return RetentionDecision(RetentionAction.DELETE_CANDIDATE, True)
    return RetentionDecision(RetentionAction.ARCHIVE_HOLD, False)
