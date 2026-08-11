import pytest

from backend.domain import (
    BookIntegrityReason,
    BookIntegrityTracker,
    BookSequenceUpdate,
    BookSyncState,
    BookUpdateAction,
    BookUpdateKind,
)


def snapshot(update_id=100):
    return BookSequenceUpdate(BookUpdateKind.SNAPSHOT, update_id, update_id)


def delta(first, final=None, previous=None):
    return BookSequenceUpdate(
        BookUpdateKind.DELTA,
        first,
        first if final is None else final,
        previous,
    )


def test_delta_before_snapshot_requires_reset_and_cannot_apply_levels():
    tracker = BookIntegrityTracker()

    result = tracker.apply(delta(101))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.state is BookSyncState.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
    assert not result.can_apply_levels
    assert tracker.last_update_id is None


def test_snapshot_then_contiguous_delta_synchronizes_sequence():
    tracker = BookIntegrityTracker()

    applied_snapshot = tracker.apply(snapshot())
    applied_delta = tracker.apply(delta(101, 103, previous=100))

    assert applied_snapshot.can_apply_levels
    assert applied_delta.can_apply_levels
    assert applied_delta.state is BookSyncState.SYNCHRONIZED
    assert applied_delta.last_update_id == 103


def test_overlapping_delta_is_valid_when_it_bridges_expected_sequence():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())

    result = tracker.apply(delta(99, 101))

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 101


def test_old_or_duplicate_delta_is_ignored_without_rewinding_state():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())

    result = tracker.apply(delta(90, 100))

    assert result.action is BookUpdateAction.IGNORED_OLD
    assert result.state is BookSyncState.SYNCHRONIZED
    assert result.last_update_id == 100


def test_forced_sequence_gap_requires_reset_and_discards_sequence_anchor():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())

    result = tracker.apply(delta(102, 103))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.SEQUENCE_GAP
    assert result.last_update_id is None
    assert tracker.state is BookSyncState.RESET_REQUIRED


def test_previous_sequence_mismatch_requires_reset_even_if_range_overlaps():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())

    result = tracker.apply(delta(100, 101, previous=99))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH


def test_new_snapshot_recovers_after_gap():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())
    tracker.apply(delta(105))

    recovery = tracker.apply(snapshot(200))
    continued = tracker.apply(delta(201, previous=200))

    assert recovery.state is BookSyncState.SYNCHRONIZED
    assert continued.action is BookUpdateAction.APPLIED
    assert continued.last_update_id == 201


def test_restart_forgets_sequence_and_requires_a_fresh_snapshot():
    tracker = BookIntegrityTracker()
    tracker.apply(snapshot())

    restart = tracker.restart()
    delta_after_restart = tracker.apply(delta(101))

    assert restart.state is BookSyncState.AWAITING_SNAPSHOT
    assert restart.reason is BookIntegrityReason.RESTART
    assert restart.last_update_id is None
    assert delta_after_restart.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED


@pytest.mark.parametrize(
    "update",
    [
        (BookUpdateKind.DELTA, 2, 1, None),
        (BookUpdateKind.DELTA, -1, 1, None),
        (BookUpdateKind.DELTA, 1, 1, -1),
        (BookUpdateKind.SNAPSHOT, 1, 1, 0),
    ],
)
def test_invalid_sequence_contract_is_rejected(update):
    with pytest.raises((TypeError, ValueError)):
        BookSequenceUpdate(*update)
