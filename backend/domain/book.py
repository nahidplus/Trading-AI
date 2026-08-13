"""Transport-neutral order-book sequence integrity primitives."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class BookUpdateKind(str, Enum):
    SNAPSHOT = "snapshot"
    DELTA = "delta"


class BookSyncState(str, Enum):
    AWAITING_SNAPSHOT = "awaiting-snapshot"
    SYNCHRONIZED = "synchronized"
    RESET_REQUIRED = "reset-required"


class BookUpdateAction(str, Enum):
    APPLIED = "applied"
    IGNORED_OLD = "ignored-old"
    RESET_REQUIRED = "reset-required"


class BookIntegrityReason(str, Enum):
    NONE = "none"
    INITIAL_SNAPSHOT_REQUIRED = "initial-snapshot-required"
    SEQUENCE_GAP = "sequence-gap"
    PREVIOUS_SEQUENCE_MISMATCH = "previous-sequence-mismatch"
    RESTART = "restart"


@dataclass(frozen=True, slots=True)
class BookSequenceUpdate:
    kind: BookUpdateKind
    first_update_id: int
    final_update_id: int
    previous_final_update_id: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.kind, BookUpdateKind):
            raise TypeError("kind must be a BookUpdateKind")
        _validate_update_id(self.first_update_id, "first_update_id")
        _validate_update_id(self.final_update_id, "final_update_id")
        if self.first_update_id > self.final_update_id:
            raise ValueError("first_update_id cannot exceed final_update_id")
        if self.previous_final_update_id is not None:
            _validate_update_id(
                self.previous_final_update_id,
                "previous_final_update_id",
            )
        if (
            self.kind is BookUpdateKind.SNAPSHOT
            and self.previous_final_update_id is not None
        ):
            raise ValueError("snapshot cannot declare previous_final_update_id")


@dataclass(frozen=True, slots=True)
class BookIntegrityResult:
    action: BookUpdateAction
    state: BookSyncState
    last_update_id: int | None
    reason: BookIntegrityReason = BookIntegrityReason.NONE

    @property
    def can_apply_levels(self) -> bool:
        return self.action is BookUpdateAction.APPLIED


class BookIntegrityTracker:
    """Track sequence continuity without storing order-book price levels."""

    def __init__(self) -> None:
        self._state = BookSyncState.AWAITING_SNAPSHOT
        self._last_update_id: int | None = None
        self._previous_final_update_id: int | None = None

    @property
    def state(self) -> BookSyncState:
        return self._state

    @property
    def last_update_id(self) -> int | None:
        return self._last_update_id

    def apply(self, update: BookSequenceUpdate) -> BookIntegrityResult:
        if not isinstance(update, BookSequenceUpdate):
            raise TypeError("update must be a BookSequenceUpdate")
        if update.kind is BookUpdateKind.SNAPSHOT:
            self._state = BookSyncState.SYNCHRONIZED
            self._last_update_id = update.final_update_id
            self._previous_final_update_id = None
            return self._result(BookUpdateAction.APPLIED)

        if self._state is not BookSyncState.SYNCHRONIZED:
            return self._require_reset(
                BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
            )

        if self._last_update_id is None:
            return self._require_reset(
                BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
            )

        if update.final_update_id <= self._last_update_id:
            return self._result(BookUpdateAction.IGNORED_OLD)

        if self._previous_final_update_id is None:
            expected_update_id = self._last_update_id + 1
            if not (
                update.first_update_id
                <= expected_update_id
                <= update.final_update_id
            ):
                return self._require_reset(BookIntegrityReason.SEQUENCE_GAP)
        elif update.previous_final_update_id != self._previous_final_update_id:
            return self._require_reset(
                BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH
            )

        self._last_update_id = update.final_update_id
        self._previous_final_update_id = update.final_update_id
        return self._result(BookUpdateAction.APPLIED)

    def restart(self) -> BookIntegrityResult:
        self._state = BookSyncState.AWAITING_SNAPSHOT
        self._last_update_id = None
        self._previous_final_update_id = None
        return self._result(
            BookUpdateAction.RESET_REQUIRED,
            BookIntegrityReason.RESTART,
        )

    def _require_reset(
        self,
        reason: BookIntegrityReason,
    ) -> BookIntegrityResult:
        self._state = BookSyncState.RESET_REQUIRED
        self._last_update_id = None
        self._previous_final_update_id = None
        return self._result(BookUpdateAction.RESET_REQUIRED, reason)

    def _result(
        self,
        action: BookUpdateAction,
        reason: BookIntegrityReason = BookIntegrityReason.NONE,
    ) -> BookIntegrityResult:
        return BookIntegrityResult(
            action=action,
            state=self._state,
            last_update_id=self._last_update_id,
            reason=reason,
        )


def _validate_update_id(value: int, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be non-negative")
