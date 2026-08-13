"""P0-ORDERBOOK-04 offline support fixtures (tests only; no production changes).

Deterministic, offline fixture payloads and expected outcomes for the
architecture-sensitive P0-ORDERBOOK-04 review. Only the existing offline
parser / synchronizer / normalizer / domain-tracker surface is exercised.
No network, no Redis, no capability-registry changes, no domain-contract
changes, and no production-module modifications.

The suite is split into three layers so it stays useful while Codex's WIP
lands:

  Section A  ``tracker_*``   domain ``BookIntegrityTracker`` contract with
                             the NEW P0-ORDERBOOK-04 sequence semantics
                             (first-delta bracket, then pu == previous u;
                             legitimate U jumps allowed). Passes today.
  Section B  ``normalizer_*`` REST + WS observation normalizer contracts:
                             typed PRICE / BASE_ASSET_QUANTITY levels,
                             unit_semantics strings, snapshot receipt-time
                             event proxy, delta E timestamp, RAW lexeme
                             preservation. Passes today.
  Section C  ``sync_*``      synchronizer end-to-end acceptance fixtures for
                             the exact P0-ORDERBOOK-04 scenarios. These
                             encode the TARGET behaviour and currently
                             fail on the WIP bugs flagged in the report
                             (typed-level unwrap in _apply_snapshot_at and
                             method-scope drift) -- they are the acceptance
                             tests for those fixes.

Scenario index (payload constants at the bottom of the module):

  Sequence
    S01 connect-before-snapshot buffering   D_PRE before any snapshot
    S02 stale buffered event discard        D_STALE_RECOVERY after reseed
    S03 first Binance bracket               D_OVERLAP / D_BOUNDARY / D_GAP
    S04 subsequent pu == previous u         D_DELETE_BID / D_UJUMP chains
    S05 legitimate U jump on chained deltas D_UJUMP (U=1050 >> last+1)
    S06 pu gap / reset                      D_PU_GAP / D_PU_MISMATCH
    S07 fresh snapshot recovery             SNAPSHOT_2000 reseed -> chain
    S08 delta between reset and reseed      INITIAL_SNAPSHOT_REQUIRED
  Temporal
    T01 same-millisecond events             D_SAME_MS_1 / D_SAME_MS_2 (+stale)
    T02 snapshot receipt-time event proxy   REST + WS agree: received_at proxy
  Typed units
    U01 typed PRICE quantities              CanonicalQuantity kind=price
    U02 typed BASE_ASSET_QUANTITY           CanonicalQuantity kind=base_asset_quantity
  Levels
    L01 zero-quantity level deletion        D_DELETE_BID / ASK / MISSING / ZERO
"""

import json
from datetime import datetime, timezone

import pytest

from backend.domain.book import (
    BookIntegrityReason,
    BookIntegrityTracker,
    BookSequenceUpdate,
    BookSyncState,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.domain.capability import CapabilityIdentity
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.orderbook_ws import (
    BINANCE_DEPTH_WS_SOURCE,
    BINANCE_ORDER_BOOK_SOURCE,
    BinanceDepthLevel,
    BinanceOrderBookSynchronizer,
    BinanceOrderBookWSObservationNormalizer,
    OrderBookObservation,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    StaticBinanceInstrumentResolver,
    binance_millis_to_utc,
)
from backend.ingestion import SourceObservation

NOW = datetime(2026, 8, 12, 12, 0, tzinfo=timezone.utc)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)

# ---------------------------------------------------------------------------
# Exact fixture payloads.
# ---------------------------------------------------------------------------

# S01/S03/S04/S06/S08 baseline snapshot: lastUpdateId 1000, two levels/side.
_SNAPSHOT_1000 = {
    "lastUpdateId": 1000,
    "bids": [["63500.10", "2.5"], ["63500.00", "1.20"]],
    "asks": [["63510.20", "0.8"], ["63511.00", "3.10"]],
}
SNAPSHOT_1000_BYTES = json.dumps(_SNAPSHOT_1000, separators=(",", ":")).encode(
    "utf-8"
)

# S07/S02 recovery snapshot: lastUpdateId 2000.
_SNAPSHOT_2000 = {
    "lastUpdateId": 2000,
    "bids": [["63500.10", "2.5"], ["63500.00", "1.20"]],
    "asks": [["63510.20", "0.8"], ["63511.00", "3.10"]],
}
SNAPSHOT_2000_BYTES = json.dumps(_SNAPSHOT_2000, separators=(",", ":")).encode(
    "utf-8"
)

# S01 pre-snapshot diff: connects before the REST snapshot arrives.
# U=990,u=992 lies entirely below the later snapshot (lastUpdateId 1000).
_D_PRE = {
    "e": "depthUpdate",
    "E": 1786521600000,
    "s": "BTCUSDT",
    "U": 990,
    "u": 992,
    "pu": 989,
    "b": [["63500.10", "1.00000000"]],
    "a": [],
}
D_PRE_BYTES = json.dumps(_D_PRE, separators=(",", ":")).encode("utf-8")

# S03/S04/S05/S06/L01 first post-snapshot delta: bracket U=1001..1002.
_D_FIRST = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 1001,
    "u": 1002,
    "pu": 1000,
    "b": [["63500.10", "3.00000000"]],
    "a": [["63510.20", "0.50000000"]],
}
D_FIRST_BYTES = json.dumps(_D_FIRST, separators=(",", ":")).encode("utf-8")

# S04/L01 subsequent delta with pu == previous u (contiguous).
_D_DELETE_BID = {
    "e": "depthUpdate",
    "E": 1786521600002,
    "s": "BTCUSDT",
    "U": 1003,
    "u": 1003,
    "pu": 1002,
    "b": [["63500.00", "0.00000000"]],
    "a": [],
}
D_DELETE_BID_BYTES = json.dumps(_D_DELETE_BID, separators=(",", ":")).encode(
    "utf-8"
)

# L01 ask-side deletion (pu == previous u, contiguous).
_D_DELETE_ASK = {
    "e": "depthUpdate",
    "E": 1786521600003,
    "s": "BTCUSDT",
    "U": 1004,
    "u": 1004,
    "pu": 1003,
    "b": [],
    "a": [["63511.00", "0.00000000"]],
}
D_DELETE_ASK_BYTES = json.dumps(_D_DELETE_ASK, separators=(",", ":")).encode(
    "utf-8"
)

# L01 zero-quantity on a price NOT in the book -> no-op merge.
_D_DELETE_MISSING = {
    "e": "depthUpdate",
    "E": 1786521600004,
    "s": "BTCUSDT",
    "U": 1005,
    "u": 1005,
    "pu": 1004,
    "b": [["99999.00", "0.00000000"]],
    "a": [],
}
D_DELETE_MISSING_BYTES = json.dumps(
    _D_DELETE_MISSING, separators=(",", ":")
).encode("utf-8")

# L01 literal "0" (not "0.00000000") also removes the level.
_D_DELETE_ZERO_LITERAL = {
    "e": "depthUpdate",
    "E": 1786521600005,
    "s": "BTCUSDT",
    "U": 1006,
    "u": 1006,
    "pu": 1005,
    "b": [["63500.10", "0"]],
    "a": [],
}
D_DELETE_ZERO_LITERAL_BYTES = json.dumps(
    _D_DELETE_ZERO_LITERAL, separators=(",", ":")
).encode("utf-8")

# S03 first-delta bracket lower-overlap edge: U < last+1 but u >= last+1.
_D_OVERLAP = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 999,
    "u": 1001,
    "pu": 987654,
    "b": [["63500.10", "1.00000000"]],
    "a": [],
}
D_OVERLAP_BYTES = json.dumps(_D_OVERLAP, separators=(",", ":")).encode("utf-8")

# S03 first-delta single-id boundary edge: U == u == last+1.
_D_BOUNDARY = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 1001,
    "u": 1001,
    "pu": 987654,
    "b": [],
    "a": [],
}
D_BOUNDARY_BYTES = json.dumps(_D_BOUNDARY, separators=(",", ":")).encode("utf-8")

# S03 first-delta bracket failure: U=1005 > last+1 with no overlap.
_D_GAP = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 1005,
    "u": 1006,
    "pu": 1000,
    "b": [],
    "a": [],
}
D_GAP_BYTES = json.dumps(_D_GAP, separators=(",", ":")).encode("utf-8")

# S04/S05 legitimate U jump on a chained delta: pu == previous u (1002),
# but U=1050 >> last+1 (live-verified Binance behaviour).
_D_UJUMP = {
    "e": "depthUpdate",
    "E": 1786521600003,
    "s": "BTCUSDT",
    "U": 1050,
    "u": 1100,
    "pu": 1002,
    "b": [["63500.00", "0.00000000"]],
    "a": [],
}
D_UJUMP_BYTES = json.dumps(_D_UJUMP, separators=(",", ":")).encode("utf-8")

# S06 pu gap: previous_final 950 != 1002 (events 951..1002 missed).
_D_PU_GAP = {
    "e": "depthUpdate",
    "E": 1786521600002,
    "s": "BTCUSDT",
    "U": 1003,
    "u": 1003,
    "pu": 950,
    "b": [],
    "a": [],
}
D_PU_GAP_BYTES = json.dumps(_D_PU_GAP, separators=(",", ":")).encode("utf-8")

# S06 pu mismatch: previous_final 999 != 1002.
_D_PU_MISMATCH = {
    "e": "depthUpdate",
    "E": 1786521600002,
    "s": "BTCUSDT",
    "U": 1003,
    "u": 1003,
    "pu": 999,
    "b": [],
    "a": [],
}
D_PU_MISMATCH_BYTES = json.dumps(_D_PU_MISMATCH, separators=(",", ":")).encode(
    "utf-8"
)

# T01 same-millisecond events: identical E, sequential update ids.
_D_SAME_MS_1 = {**_D_FIRST, "E": 1786521600100}
_D_SAME_MS_2 = {**_D_DELETE_BID, "E": 1786521600100}
D_SAME_MS_1_BYTES = json.dumps(_D_SAME_MS_1, separators=(",", ":")).encode(
    "utf-8"
)
D_SAME_MS_2_BYTES = json.dumps(_D_SAME_MS_2, separators=(",", ":")).encode(
    "utf-8"
)

# S02 stale buffered/leftover event: u=1500 entirely below the fresh
# snapshot lastUpdateId 2000; must be discarded, never a reset.
_D_STALE_RECOVERY = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 1499,
    "u": 1500,
    "pu": 1498,
    "b": [["1.00", "1.00000000"]],
    "a": [],
}
D_STALE_RECOVERY_BYTES = json.dumps(
    _D_STALE_RECOVERY, separators=(",", ":")
).encode("utf-8")

# S07/S02 first post-recovery delta (bracket rule; pu deliberately unrelated).
_D_RECOVERY_FIRST = {
    "e": "depthUpdate",
    "E": 1786521600001,
    "s": "BTCUSDT",
    "U": 2001,
    "u": 2002,
    "pu": 987654,
    "b": [["63500.10", "9.00000000"]],
    "a": [],
}
D_RECOVERY_FIRST_BYTES = json.dumps(
    _D_RECOVERY_FIRST, separators=(",", ":")
).encode("utf-8")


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


def _snapshot(first, final=None, previous=None):
    return BookSequenceUpdate(
        BookUpdateKind.SNAPSHOT,
        first,
        first if final is None else final,
    )


def _delta(first, final=None, previous=None):
    return BookSequenceUpdate(
        BookUpdateKind.DELTA,
        first,
        first if final is None else final,
        previous,
    )


def _rest_evidence():
    prepared = adapter().prepare_order_book(
        SNAPSHOT_1000_BYTES,
        symbol="BTCUSDT",
        limit=5,
        received_at=NOW,
        coverage_inputs=(),
    )
    return prepared.normalizer.normalize(prepared.observation).evidence


def _source_observation(raw_payload, source, *, event_time):
    return SourceObservation(
        raw_record_id=f"raw:binance:perpetual:order_book:btcusdt:1000",
        raw_payload=raw_payload,
        media_type="application/json",
        source=source,
        venue="binance",
        capability=CapabilityIdentity("binance", MarketType.PERPETUAL, "order_book"),
        received_at=NOW,
        source_schema_version="binance-fstream-depth-v1",
        coverage_inputs=(),
        instrument=BTC,
        source_event_time=event_time,
        source_available_at=NOW,
    )


def _ws_snapshot_evidence():
    book = OrderBookObservation(
        symbol="BTCUSDT",
        venue="binance",
        source=BINANCE_ORDER_BOOK_SOURCE,
        kind=BookUpdateKind.SNAPSHOT,
        last_update_id=1000,
        requested_limit=5,
        snapshot_semantics="rest-snapshot",
        action=BookUpdateAction.APPLIED,
        tracker_state=BookSyncState.SYNCHRONIZED,
        last_accepted_update_id=1000,
        reason=BookIntegrityReason.NONE,
    )
    return (
        BinanceOrderBookWSObservationNormalizer(book)
        .normalize(_source_observation(SNAPSHOT_1000_BYTES, BINANCE_ORDER_BOOK_SOURCE, event_time=None))
        .evidence
    )


def _ws_delta_evidence():
    book = OrderBookObservation(
        symbol="BTCUSDT",
        venue="binance",
        source=BINANCE_DEPTH_WS_SOURCE,
        kind=BookUpdateKind.DELTA,
        event_type="depthUpdate",
        event_time_ms=1786521600001,
        first_update_id=1001,
        final_update_id=1002,
        previous_final_update_id=1000,
        action=BookUpdateAction.APPLIED,
        tracker_state=BookSyncState.SYNCHRONIZED,
        last_accepted_update_id=1002,
        reason=BookIntegrityReason.NONE,
    )
    return (
        BinanceOrderBookWSObservationNormalizer(book)
        .normalize(
            _source_observation(
                D_FIRST_BYTES,
                BINANCE_DEPTH_WS_SOURCE,
                event_time=binance_millis_to_utc(1786521600001, "E"),
            )
        )
        .evidence
    )


# ---------------------------------------------------------------------------
# Section A -- domain BookIntegrityTracker contract (NEW P0-ORDERBOOK-04
# sequence semantics: first delta bracket, then pu == previous u only).
# ---------------------------------------------------------------------------


def test_tracker_delta_before_snapshot_requires_initial_snapshot():
    result = BookIntegrityTracker().apply(_delta(101))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
    assert result.state is BookSyncState.RESET_REQUIRED


def test_tracker_first_delta_lower_overlap_edge_applies():
    # U < last+1 but the bracket still holds (99 <= 101 <= 101).
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))

    result = tracker.apply(_delta(99, 101))

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 101


def test_tracker_first_delta_single_id_boundary_applies():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))

    result = tracker.apply(_delta(101, 101))

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 101


def test_tracker_first_delta_bracket_failure_is_sequence_gap():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))

    result = tracker.apply(_delta(105, 106))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.SEQUENCE_GAP
    assert result.last_update_id is None


def test_tracker_first_delta_pu_is_not_chain_checked():
    # P0-ORDERBOOK-04 contract: the FIRST delta after a snapshot is validated
    # by the bracket only; pu references a dropped pre-snapshot event and is
    # not compared with the snapshot id.
    # NOTE: this contradicts the pre-change domain test
    # test_previous_sequence_mismatch_requires_reset_even_if_range_overlaps,
    # which must be updated to the new contract.
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))

    result = tracker.apply(_delta(100, 101, previous=99))

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 101


def test_tracker_subsequent_pu_equals_previous_u_applies_even_with_u_jump():
    # Legitimate U jump: after the first delta (last=103), U=1050 with
    # pu == previous u (103) applies; no bracket check on subsequent deltas.
    # NOTE: this also contradicts the pre-change fixture in
    # test_binance_fixture_replay_detects_gap_and_recovers_from_snapshot
    # (delta(105,106,pu=103) was a gap before; it is APPLIED now).
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))
    tracker.apply(_delta(101, 103, previous=100))

    result = tracker.apply(_delta(1050, 1100, previous=103))

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1100


def test_tracker_subsequent_pu_mismatch_requires_reset():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))
    tracker.apply(_delta(101, 103, previous=100))

    result = tracker.apply(_delta(2000, 2000, previous=99))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH


def test_tracker_stale_event_is_ignored_without_reset():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))
    tracker.apply(_delta(101, 103, previous=100))

    result = tracker.apply(_delta(99, 101))  # u=101 <= last=103

    assert result.action is BookUpdateAction.IGNORED_OLD
    assert result.reason is BookIntegrityReason.NONE
    assert tracker.last_update_id == 103


def test_tracker_fresh_snapshot_recovers_after_gap():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))
    tracker.apply(_delta(101, 103, previous=100))
    tracker.apply(_delta(1050, 1100, previous=99))  # pu mismatch -> reset
    assert tracker.state is BookSyncState.RESET_REQUIRED

    recovered = tracker.apply(_snapshot(200))
    # First post-recovery delta: bracket rule against the NEW snapshot id.
    continued = tracker.apply(_delta(201, 202, previous=987654))

    assert recovered.action is BookUpdateAction.APPLIED
    assert recovered.last_update_id == 200
    assert continued.action is BookUpdateAction.APPLIED
    assert continued.last_update_id == 202


def test_tracker_delta_between_reset_and_reseed_requires_snapshot():
    tracker = BookIntegrityTracker()
    tracker.apply(_snapshot(100))
    tracker.apply(_delta(1050, 1100, previous=99))  # reset, last -> None

    result = tracker.apply(_delta(101, 103))

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED


# ---------------------------------------------------------------------------
# Section B -- normalizer contracts (typed units + receipt-time proxy).
# ---------------------------------------------------------------------------


def test_normalizer_rest_levels_are_typed_price_and_base_asset_quantity():
    value = _rest_evidence().value

    bid = value["bids"][0]
    # Canonical serialization strips trailing zeros ("63500.10" -> "63500.1");
    # the exact source lexeme remains authoritative on the RAW payload.
    assert bid["price"]["value"] == "63500.1"
    assert bid["price"]["unit"]["kind"] == "price"
    assert bid["price"]["unit"]["base_asset"] == "BTC"
    assert bid["price"]["unit"]["quote_asset"] == "USDT"
    assert bid["quantity"]["value"] == "2.5"
    assert bid["quantity"]["unit"]["kind"] == "base_asset_quantity"
    assert bid["quantity"]["unit"]["base_asset"] == "BTC"
    assert value["depth_level_count"] == 4


def test_normalizer_ws_snapshot_levels_are_typed():
    value = _ws_snapshot_evidence().value

    ask = value["asks"][0]
    assert ask["price"]["unit"]["kind"] == "price"
    assert ask["quantity"]["unit"]["kind"] == "base_asset_quantity"
    assert ask["quantity"]["unit"]["base_asset"] == "BTC"


def test_normalizer_ws_delta_levels_are_typed_and_lexeme_canonicalized():
    value = _ws_delta_evidence().value

    bid = value["bids"][0]
    # Canonical serialization strips trailing zeros ("63500.10" -> "63500.1",
    # "3.00000000" -> "3"); the exact source lexeme remains authoritative on
    # the RAW payload.
    assert bid["price"]["value"] == "63500.1"
    assert bid["quantity"]["value"] == "3"
    assert bid["quantity"]["unit"]["kind"] == "base_asset_quantity"


def test_normalizer_unit_semantics_strings_agree_on_both_paths():
    expected_price = "quote (USDT) per base (BTC)"
    expected_quantity = "base asset (BTC)"

    for value in (
        _rest_evidence().value,
        _ws_snapshot_evidence().value,
        _ws_delta_evidence().value,
    ):
        assert value["unit_semantics"]["price"] == expected_price
        assert value["unit_semantics"]["quantity"] == expected_quantity


def test_normalizer_snapshot_uses_receipt_time_event_proxy_on_both_paths():
    # T02 target: both order-book snapshot paths adopt the explicit
    # receipt-time proxy (P0-ORDERBOOK-04) -- REST and WS now agree.
    rest = _rest_evidence()
    ws = _ws_snapshot_evidence()

    assert rest.event_time == NOW
    assert ws.event_time == NOW
    assert ws.available_at == NOW
    assert ws.freshness_ms == 0
    assert "receipt-time proxy" in ws.value["event_time_semantics"]
    assert "receipt time used as conservative proxy" in rest.value[
        "event_time_semantics"
    ]


def test_normalizer_delta_uses_venue_e_timestamp():
    evidence = _ws_delta_evidence()

    assert evidence.event_time == binance_millis_to_utc(1786521600001, "E")
    assert "ws event time" in evidence.value["event_time_semantics"]
    assert evidence.value["delta"]["final_update_id"] == 1002
    assert evidence.value["sequence"]["action"] == "applied"


def test_normalizer_raw_bytes_preserved_on_both_paths():
    rest = adapter().prepare_order_book(
        SNAPSHOT_1000_BYTES,
        symbol="BTCUSDT",
        limit=5,
        received_at=NOW,
        coverage_inputs=(),
    )
    assert rest.observation.raw_payload == SNAPSHOT_1000_BYTES
    assert rest.observation.source_event_time is None
    ws = _ws_snapshot_evidence()
    assert ws.value["metric"] == "order_book"
    assert ws.value["identity"]["source"] == BINANCE_ORDER_BOOK_SOURCE


# ---------------------------------------------------------------------------
# Section C -- synchronizer end-to-end acceptance fixtures (TARGET behaviour).
# These fail on the current WIP (typed-level unwrap + method-scope drift) and
# become the acceptance tests once Codex's P0-ORDERBOOK-04 changes settle.
# ---------------------------------------------------------------------------


def test_sync_s01_pre_snapshot_diff_is_not_applied_and_never_merged():
    sync = synchronizer()

    result = sync.apply_diff(D_PRE_BYTES)

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
    assert sync.last_update_id is None
    assert sync.level_count == 0
    assert BinanceDepthLevel("63500.10", "1.00000000") not in sync.bid_levels


def test_sync_s01_snapshot_after_pre_diff_recovers_and_chain_applies():
    sync = synchronizer()
    sync.apply_diff(D_PRE_BYTES)  # rejected, not buffered today

    seeded = sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    assert seeded.action is BookUpdateAction.APPLIED
    assert seeded.last_update_id == 1000
    assert sync.level_count == 4

    first = sync.apply_diff(D_FIRST_BYTES)
    assert first.action is BookUpdateAction.APPLIED
    assert first.last_update_id == 1002
    assert BinanceDepthLevel("63500.10", "3.00000000") in sync.bid_levels


def test_sync_s02_stale_event_after_fresh_snapshot_is_ignored_not_reset():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_2000_BYTES, limit=5)

    stale = sync.apply_diff(D_STALE_RECOVERY_BYTES)

    assert stale.action is BookUpdateAction.IGNORED_OLD
    assert stale.reason is BookIntegrityReason.NONE
    assert sync.last_update_id == 2000
    assert sync.level_count == 4
    assert BinanceDepthLevel("1.00", "1.00000000") not in sync.bid_levels

    continued = sync.apply_diff(D_RECOVERY_FIRST_BYTES)
    assert continued.action is BookUpdateAction.APPLIED
    assert continued.last_update_id == 2002


def test_sync_s03_first_delta_lower_overlap_edge_applies():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)

    result = sync.apply_diff(D_OVERLAP_BYTES)

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1001
    assert result.diff.first_update_id == 999  # raw venue U preserved
    assert BinanceDepthLevel("63500.10", "1.00000000") in sync.bid_levels


def test_sync_s03_first_delta_single_id_boundary_applies():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)

    result = sync.apply_diff(D_BOUNDARY_BYTES)

    assert result.action is BookUpdateAction.APPLIED
    assert result.last_update_id == 1001
    assert sync.level_count == 4


def test_sync_s03_first_delta_bracket_failure_is_sequence_gap():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)

    result = sync.apply_diff(D_GAP_BYTES)

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.SEQUENCE_GAP
    assert sync.state is BookSyncState.RESET_REQUIRED
    assert sync.last_update_id is None


def test_sync_s04_subsequent_pu_equals_previous_u_applies():
    # Contiguous chain: D_FIRST (u=1002) then D_DELETE_BID (pu=1002, u=1003).
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_FIRST_BYTES)  # last -> 1002

    contiguous = sync.apply_diff(D_DELETE_BID_BYTES)

    assert contiguous.action is BookUpdateAction.APPLIED
    assert contiguous.last_update_id == 1003
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels


def test_sync_s05_legitimate_u_jump_on_chained_delta_applies():
    # D_UJUMP (U=1050 >> last+1) with pu == previous u (1002) applies.
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_FIRST_BYTES)  # last -> 1002

    jumped = sync.apply_diff(D_UJUMP_BYTES)

    assert jumped.action is BookUpdateAction.APPLIED
    assert jumped.last_update_id == 1100
    assert jumped.diff.first_update_id == 1050  # true venue U preserved
    assert jumped.diff.previous_final_update_id == 1002
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels


def test_sync_s06_pu_gap_and_mismatch_require_reset():
    for payload in (D_PU_GAP_BYTES, D_PU_MISMATCH_BYTES):
        sync = synchronizer()
        sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
        sync.apply_diff(D_FIRST_BYTES)

        result = sync.apply_diff(payload)

        assert result.action is BookUpdateAction.RESET_REQUIRED
        assert result.reason is BookIntegrityReason.PREVIOUS_SEQUENCE_MISMATCH
        assert sync.state is BookSyncState.RESET_REQUIRED


def test_sync_s07_fresh_snapshot_recovers_after_gap():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_FIRST_BYTES)
    sync.apply_diff(D_PU_GAP_BYTES)  # RESET_REQUIRED

    recovered = sync.apply_snapshot(SNAPSHOT_2000_BYTES, limit=5)
    assert recovered.action is BookUpdateAction.APPLIED
    assert sync.last_update_id == 2000
    assert sync.level_count == 4

    delta = sync.apply_diff(D_RECOVERY_FIRST_BYTES)
    assert delta.action is BookUpdateAction.APPLIED
    assert delta.last_update_id == 2002
    assert BinanceDepthLevel("63500.10", "9.00000000") in sync.bid_levels


def test_sync_s08_delta_between_reset_and_reseed_requires_snapshot():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_FIRST_BYTES)
    sync.apply_diff(D_PU_GAP_BYTES)  # reset, last -> None

    result = sync.apply_diff(D_FIRST_BYTES)  # still no fresh snapshot

    assert result.action is BookUpdateAction.RESET_REQUIRED
    assert result.reason is BookIntegrityReason.INITIAL_SNAPSHOT_REQUIRED
    # The diff is never merged; previously seeded levels stay until an
    # APPLIED snapshot replaces them. Consumers must gate on SYNCHRONIZED.
    assert sync.level_count == 4


def test_sync_t01_same_millisecond_events_apply_in_id_order():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)

    first = sync.apply_diff(D_SAME_MS_1_BYTES)
    second = sync.apply_diff(D_SAME_MS_2_BYTES)

    assert first.action is BookUpdateAction.APPLIED
    assert first.last_update_id == 1002
    assert second.action is BookUpdateAction.APPLIED
    assert second.last_update_id == 1003
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels


def test_sync_t01_same_millisecond_duplicate_is_ignored_old():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_SAME_MS_1_BYTES)

    duplicate = sync.apply_diff(D_SAME_MS_2_BYTES)
    replayed = sync.apply_diff(D_SAME_MS_2_BYTES)  # u=1003 == last

    assert duplicate.action is BookUpdateAction.APPLIED
    assert replayed.action is BookUpdateAction.IGNORED_OLD
    assert replayed.reason is BookIntegrityReason.NONE
    assert sync.last_update_id == 1003


def test_sync_l01_zero_quantity_deletes_levels_and_missing_is_noop():
    sync = synchronizer()
    sync.apply_snapshot(SNAPSHOT_1000_BYTES, limit=5)
    sync.apply_diff(D_FIRST_BYTES)  # 4 levels

    delete_bid = sync.apply_diff(D_DELETE_BID_BYTES)
    assert delete_bid.action is BookUpdateAction.APPLIED
    assert BinanceDepthLevel("63500.00", "1.20") not in sync.bid_levels
    assert sync.level_count == 3

    delete_ask = sync.apply_diff(D_DELETE_ASK_BYTES)
    assert delete_ask.action is BookUpdateAction.APPLIED
    assert BinanceDepthLevel("63511.00", "3.10") not in sync.ask_levels
    assert sync.level_count == 2

    missing = sync.apply_diff(D_DELETE_MISSING_BYTES)  # no-op
    assert missing.action is BookUpdateAction.APPLIED
    assert sync.level_count == 2

    zero_literal = sync.apply_diff(D_DELETE_ZERO_LITERAL_BYTES)  # literal "0"
    assert zero_literal.action is BookUpdateAction.APPLIED
    assert BinanceDepthLevel("63500.10", "3.00000000") not in sync.bid_levels
    assert sync.level_count == 1
