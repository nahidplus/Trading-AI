import pytest

from backend.domain import (
    BookIntegrityReason,
    BookIntegrityTracker,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.exchanges.binance.book_integrity import (
    binance_delta_update,
    binance_snapshot_update,
)


def test_binance_snapshot_fields_translate_without_level_storage():
    update = binance_snapshot_update(
        {"lastUpdateId": 100, "bids": [["1", "2"]], "asks": []}
    )

    assert update.kind is BookUpdateKind.SNAPSHOT
    assert update.first_update_id == update.final_update_id == 100


def test_binance_delta_fields_translate_with_previous_update_anchor():
    update = binance_delta_update(
        {"e": "depthUpdate", "U": 101, "u": 103, "pu": 100}
    )

    assert update.kind is BookUpdateKind.DELTA
    assert update.first_update_id == 101
    assert update.final_update_id == 103
    assert update.previous_final_update_id == 100


def test_binance_fixture_replay_detects_gap_and_recovers_from_snapshot():
    tracker = BookIntegrityTracker()
    tracker.apply(binance_snapshot_update({"lastUpdateId": 100}))
    tracker.apply(binance_delta_update({"U": 101, "u": 103, "pu": 100}))

    gap = tracker.apply(
        binance_delta_update({"U": 105, "u": 106, "pu": 103})
    )
    recovery = tracker.apply(binance_snapshot_update({"lastUpdateId": 200}))

    assert gap.action is BookUpdateAction.RESET_REQUIRED
    assert gap.reason is BookIntegrityReason.SEQUENCE_GAP
    assert recovery.action is BookUpdateAction.APPLIED
    assert recovery.last_update_id == 200


@pytest.mark.parametrize(
    ("translator", "payload", "message"),
    [
        (binance_snapshot_update, {}, "lastUpdateId"),
        (binance_snapshot_update, {"lastUpdateId": "100"}, "integer"),
        (binance_delta_update, {"U": 1}, "u"),
        (binance_delta_update, {"U": True, "u": 2}, "integer"),
        (binance_delta_update, {"U": 1, "u": 2, "pu": -1}, "non-negative"),
    ],
)
def test_invalid_binance_sequence_payload_is_rejected(
    translator,
    payload,
    message,
):
    with pytest.raises((TypeError, ValueError), match=message):
        translator(payload)
