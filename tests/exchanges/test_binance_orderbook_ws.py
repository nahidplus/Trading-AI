"""Offline tests for the Binance diff-depth WebSocket order-book foundation.

Covers the required P0-ORDERBOOK-WS-01 behaviours: WS payload parsing, field
mapping (U/u/pu/b/a/E), snapshot initialization, delta acceptance, gap
rejection, same-millisecond updates, RAW byte/precision preservation, invalid
payload rejection, and the assertion that no derived metrics are produced.
"""

import json
from datetime import datetime, timezone

import pytest

from backend.domain.book import (
    BookIntegrityReason,
    BookSyncState,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.orderbook_ws import (
    BINANCE_DEPTH_WS_EVENT_TYPE,
    BINANCE_DEPTH_WS_SOURCE,
    BinanceDepthDiff,
    BinanceDepthDiffParser,
    BinanceDepthLevel,
    BinanceOrderBookSynchronizer,
    build_depth_ws_stream_path,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)

NOW = datetime(2026, 8, 12, 12, 0, tzinfo=timezone.utc)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)

# Snapshot: lastUpdateId 1000 with two levels each side.
_SNAPSHOT = {
    "lastUpdateId": 1000,
    "bids": [["63500.10", "2.5"], ["63500.00", "1.20"]],
    "asks": [["63510.20", "0.8"], ["63511.00", "3.10"]],
}
SNAPSHOT_BYTES = json.dumps(_SNAPSHOT, separators=(",", ":")).encode("utf-8")

# Diff 1: U=1001, u=1002, pu=1000, adds one bid + one ask, updates an ask.
_DIFF_1 = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 1001,
    "u": 1002,
    "pu": 1000,
    "b": [["63500.10", "3.00000000"]],
    "a": [["63510.20", "0.50000000"]],
}
DIFF_1_BYTES = json.dumps(_DIFF_1, separators=(",", ":")).encode("utf-8")

# Diff 2: U=1003, u=1003, pu=1002 — removes a bid via zero quantity.
_DIFF_2 = {
    "e": "depthUpdate",
    "E": 1786521600002,
    "s": "BTCUSDT",
    "U": 1003,
    "u": 1003,
    "pu": 1002,
    "b": [["63500.00", "0.00000000"]],
    "a": [],
}
DIFF_2_BYTES = json.dumps(_DIFF_2, separators=(",", ":")).encode("utf-8")


class FakeClock:
    def __init__(self):
        self.calls = 0

    def __call__(self):
        self.calls += 1
        return NOW


def adapter():
    return BinancePublicRestShadowAdapter(StaticBinanceInstrumentResolver((BTC,)))


def synchronizer(clock=None):
    return BinanceOrderBookSynchronizer(
        adapter(),
        symbol="BTCUSDT",
        clock=clock or FakeClock(),
    )


def parser():
    return BinanceDepthDiffParser()


# --- WS payload parsing / field mapping ---


def test_parser_maps_all_venue_fields():
    diff = parser().parse(DIFF_1_BYTES)

    assert isinstance(diff, BinanceDepthDiff)
    assert diff.symbol == "BTCUSDT"
    assert diff.event_type == BINANCE_DEPTH_WS_EVENT_TYPE
    assert diff.event_time_ms == 1786521600001
    assert diff.first_update_id == 1001
    assert diff.final_update_id == 1002
    assert diff.previous_final_update_id == 1000
    assert diff.bids == (
        BinanceDepthLevel(price="63500.10", quantity="3.00000000"),
    )
    assert diff.asks == (
        BinanceDepthLevel(price="63510.20", quantity="0.50000000"),
    )


def test_parser_builds_delta_sequence_update():
    update = parser().parse(DIFF_1_BYTES).sequence_update()

    assert update.kind is BookUpdateKind.DELTA
    assert update.first_update_id == 1001
    assert update.final_update_id == 1002
    assert update.previous_final_update_id == 1000


def test_parser_rejects_wrong_event_type():
    broken = {**_DIFF_1, "e": "aggTrade"}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


@pytest.mark.parametrize("missing", ("e", "U", "u", "pu", "b", "a", "E", "s"))
def test_parser_rejects_missing_fields(missing):
    broken = {key: value for key, value in _DIFF_1.items() if key != missing}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE
    assert missing in captured.value.detail


def test_parser_rejects_malformed_json():
    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(b"{\"e\":")

    assert captured.value.code is BinanceShadowErrorCode.MALFORMED_JSON


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("U", True),
        ("U", "1001"),
        ("u", -1),
        ("u", 1.5),
        ("E", "now"),
        ("pu", True),
    ),
)
def test_parser_rejects_invalid_update_ids(field, value):
    broken = {**_DIFF_1, field: value}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_NUMERIC


def test_parser_rejects_first_update_id_exceeding_final():
    broken = {**_DIFF_1, "U": 1003, "u": 1002}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_parser_accepts_empty_side_arrays():
    empty_bids = {**_DIFF_1, "b": [], "a": [["63510.20", "0.50000000"]]}
    empty_asks = {**_DIFF_1, "a": [], "b": [["63500.10", "3.00000000"]]}

    bids_only = parser().parse(
        json.dumps(empty_asks, separators=(",", ":")).encode("utf-8")
    )
    asks_only = parser().parse(
        json.dumps(empty_bids, separators=(",", ":")).encode("utf-8")
    )

    assert bids_only.bids == (
        BinanceDepthLevel(price="63500.10", quantity="3.00000000"),
    )
    assert bids_only.asks == ()
    assert asks_only.asks == (
        BinanceDepthLevel(price="63510.20", quantity="0.50000000"),
    )
    assert asks_only.bids == ()


@pytest.mark.parametrize(
    ("side", "level"),
    (
        ("b", [["63500.10"]]),
        ("b", [["63500.10", "1", "extra"]]),
        ("b", ["not-a-level"]),
    ),
)
def test_parser_rejects_invalid_level_structure(side, level):
    broken = {**_DIFF_1, side: level}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


@pytest.mark.parametrize(
    ("side", "level"),
    (
        ("b", [[63500.1, "1"]]),
        ("b", [["NaN", "1"]]),
        ("b", [["-1", "1"]]),
        ("b", [["0", "1"]]),
        ("b", [["1", "-1"]]),
    ),
)
def test_parser_rejects_invalid_level_numerics(side, level):
    broken = {**_DIFF_1, side: level}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        parser().parse(json.dumps(broken, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_NUMERIC


# --- snapshot / delta synchronization flow ---


def test_snapshot_initialization_accepts_and_loads_levels():
    sync = synchronizer()

    result = sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)

    assert result.action is BookUpdateAction.APPLIED
    assert sync.state is BookSyncState.SYNCHRONIZED
    assert sync.last_update_id == 1000
    assert sync.level_count == 4
    assert BinanceDepthLevel("63500.10", "2.5") in sync.bid_levels
    assert BinanceDepthLevel("63511.00", "3.10") in sync.ask_levels


def test_delta_acceptance_after_snapshot_merges_levels():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)

    result = sync.apply_diff(DIFF_1_BYTES)

    assert result.action is BookUpdateAction.APPLIED
    assert result.can_apply_levels
    assert result.state is BookSyncState.SYNCHRONIZED
    assert result.last_update_id == 1002
    assert result.diff.first_update_id == 1001
    assert BinanceDepthLevel("63500.10", "3.00000000") in sync.bid_levels
    assert BinanceDepthLevel("63510.20", "0.50000000") in sync.ask_levels
    assert BinanceDepthLevel("63500.00", "1.20") in sync.bid_levels  # untouched
    assert sync.level_count == 4


def test_zero_quantity_delta_removes_price_level():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)

    result = sync.apply_diff(DIFF_2_BYTES)

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1003
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels
    assert BinanceDepthLevel("63500.10", "3.00000000") in sync.bid_levels
    assert sync.level_count == 3


def test_delta_before_snapshot_requires_initial_snapshot():
    sync = synchronizer()

    result = sync.apply_diff(DIFF_1_BYTES)

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
    assert not result.can_apply_levels
    assert sync.level_count == 0


def test_sequence_gap_rejected_and_requires_reset():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    gapped = {**_DIFF_1, "U": 1005, "u": 1006, "pu": 1000}

    result = sync.apply_diff(
        json.dumps(gapped, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.SEQUENCE_GAP
    assert sync.state is BookSyncState.RESET_REQUIRED


def test_first_delta_after_snapshot_uses_bracket_rule_only():
    # Binance's documented sync: the first delta after a REST snapshot must
    # satisfy only U <= lastUpdateId+1 <= u; its pu references a dropped
    # pre-snapshot event and is NOT chain-checked against the snapshot id.
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    first = {**_DIFF_1, "pu": 987654}  # pu unrelated to snapshot lastUpdateId

    result = sync.apply_diff(
        json.dumps(first, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1002
    assert BinanceDepthLevel("63500.10", "3.00000000") in sync.bid_levels


def test_second_delta_pu_must_match_previous_u():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)  # first delta applied (pu not chain-checked)
    mismatched = {**_DIFF_2, "pu": 999}  # second delta: pu must equal 1002

    result = sync.apply_diff(
        json.dumps(mismatched, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH


def test_subsequent_delta_with_u_ahead_of_last_plus_one_is_applied():
    # Live-verified Binance semantics: after the first delta, U routinely
    # exceeds last+1 (only pu == previous u is required). The synchronizer
    # must APPLY such events rather than treating them as gaps.
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)  # last_update_id -> 1002
    ahead = {**_DIFF_2, "U": 1050, "u": 1100, "pu": 1002}  # U > 1003

    result = sync.apply_diff(
        json.dumps(ahead, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1100
    assert result.diff.first_update_id == 1050  # true venue U preserved
    assert result.diff.previous_final_update_id == 1002
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels


def test_subsequent_delta_still_rejects_missing_event_gap():
    # A genuine gap surfaces as pu != previous u (an event was missed), which
    # the tracker catches even when U itself would bracket.
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)  # last_update_id -> 1002
    gapped = {**_DIFF_2, "pu": 950}  # missing events 951..1002

    result = sync.apply_diff(
        json.dumps(gapped, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH


def test_previous_final_update_id_mismatch_rejected():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)
    mismatched = {**_DIFF_2, "pu": 999}

    result = sync.apply_diff(
        json.dumps(mismatched, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH


def test_same_millisecond_stale_update_ignored():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)
    # Same final update id as the applied diff -> stale/ignored, not a reset.
    stale = {**_DIFF_1, "u": 1002}

    result = sync.apply_diff(
        json.dumps(stale, separators=(",", ":")).encode("utf-8")
    )

    assert result.action is BookUpdateAction.IGNORED_OLD
    assert result.reason is BookIntegrityReason.NONE
    assert sync.last_update_id == 1002


def test_same_millisecond_events_apply_in_sequence():
    # Two diffs sharing the same event time E still apply in update-id order.
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    first = {**_DIFF_1, "E": 1786521600100}
    second = {**_DIFF_2, "E": 1786521600100}

    first_result = sync.apply_diff(
        json.dumps(first, separators=(",", ":")).encode("utf-8")
    )
    second_result = sync.apply_diff(
        json.dumps(second, separators=(",", ":")).encode("utf-8")
    )

    assert first_result.action is BookUpdateAction.APPLIED
    assert first_result.last_update_id == 1002
    assert second_result.action is BookUpdateAction.APPLIED
    assert second_result.last_update_id == 1003
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels


def test_reset_recovery_reapplies_after_fresh_snapshot():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)
    # A genuine gap forces RESET_REQUIRED.
    gapped = {**_DIFF_2, "pu": 950}
    reset = sync.apply_diff(
        json.dumps(gapped, separators=(",", ":")).encode("utf-8")
    )
    assert reset.action is BookUpdateAction.RESET_REQUIRED
    assert sync.state is BookSyncState.RESET_REQUIRED

    # A fresh snapshot re-seeds the chain; deltas apply again.
    snapshot = {**_SNAPSHOT, "lastUpdateId": 2000}
    recovered = sync.apply_snapshot(
        json.dumps(snapshot, separators=(",", ":")).encode("utf-8"),
        limit=5,
    )
    assert recovered.action is BookUpdateAction.APPLIED
    assert sync.last_update_id == 2000

    post_recovery = {**_DIFF_1, "U": 2001, "u": 2002, "pu": 987654}
    delta = sync.apply_diff(
        json.dumps(post_recovery, separators=(",", ":")).encode("utf-8")
    )
    assert delta.action is BookUpdateAction.APPLIED
    assert delta.last_update_id == 2002


def test_synchronizer_rejects_wrong_symbol():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    wrong = {**_DIFF_1, "s": "ETHUSDT"}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        sync.apply_diff(json.dumps(wrong, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY


def test_synchronizer_is_deterministic_and_raw_precision_preserved():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    first = sync.apply_diff(DIFF_1_BYTES)

    replay = synchronizer()
    replay.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    second = replay.apply_diff(DIFF_1_BYTES)

    assert first.action is second.action
    assert first.last_update_id == second.last_update_id
    assert replay.bid_levels == sync.bid_levels
    assert replay.ask_levels == sync.ask_levels
    # Exact source lexemes survive (trailing zeros preserved).
    assert BinanceDepthLevel("63510.20", "0.50000000") in replay.ask_levels


def test_no_derived_metrics_produced():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_BYTES, limit=5)
    sync.apply_diff(DIFF_1_BYTES)
    sync.apply_diff(DIFF_2_BYTES)

    # The synchronizer exposes only levels and sequence state — no derived
    # metrics surface anywhere in its public projection.
    for derived in (
        "imbalance",
        "liquidity",
        "notional_depth",
        "market_impact",
        "spread",
        "mid_price",
    ):
        assert not hasattr(sync, derived)


def test_build_depth_ws_stream_path():
    assert build_depth_ws_stream_path("BTCUSDT") == "btcusdt@depth@100ms"
    with pytest.raises(ValueError, match="non-empty"):
        build_depth_ws_stream_path("")
    with pytest.raises(ValueError, match="unsupported"):
        build_depth_ws_stream_path("btc usdt")


def test_depth_ws_source_constant():
    assert BINANCE_DEPTH_WS_SOURCE == "binance:fstream:depth_100ms"


def test_snapshot_rejects_invalid_limit():
    sync = synchronizer()

    with pytest.raises(BinanceShadowAdapterError) as captured:
        sync.apply_snapshot(SNAPSHOT_BYTES, limit=7)

    assert captured.value.code is BinanceShadowErrorCode.INVALID_INTERVAL
