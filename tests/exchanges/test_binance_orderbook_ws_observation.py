"""Offline tests for the P0-ORDERBOOK-WS-02 order-book observation model.

Covers: observation contract (identity, snapshot/delta metadata, sequence
results), RAW preservation, EvidenceEnvelope temporal rules (snapshot
event_time NOT_AVAILABLE_FROM_SOURCE, delta E timestamp, available_at ==
received_at), deterministic replay, and the forbidden-feature guard (no
derived metrics anywhere in the value projection).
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
from backend.domain.evidence import EvidenceStatus
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.orderbook_ws import (
    BINANCE_DEPTH_WS_SOURCE,
    BINANCE_ORDER_BOOK_SOURCE,
    BinanceOrderBookSynchronizer,
    OrderBookObservation,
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

_SNAPSHOT = {
    "lastUpdateId": 1000,
    "bids": [["63500.10", "2.5"], ["63500.00", "1.20"]],
    "asks": [["63510.20", "0.8"], ["63511.00", "3.10"]],
}
SNAPSHOT_BYTES = json.dumps(_SNAPSHOT, separators=(",", ":")).encode("utf-8")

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


def test_snapshot_observation_contract_carries_identity_metadata_and_sequence():
    sync = synchronizer()

    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    book = prepared.normalizer.bound_observation

    assert isinstance(book, OrderBookObservation)
    assert book.symbol == "BTCUSDT"
    assert book.venue == "binance"
    assert book.source == BINANCE_ORDER_BOOK_SOURCE
    assert book.kind is BookUpdateKind.SNAPSHOT
    assert book.last_update_id == 1000
    assert book.requested_limit == 5
    assert book.snapshot_semantics == "rest-snapshot"
    assert book.action is BookUpdateAction.APPLIED
    assert book.tracker_state is BookSyncState.SYNCHRONIZED
    assert book.last_accepted_update_id == 1000
    assert book.reason is BookIntegrityReason.NONE


def test_snapshot_observation_raw_bytes_preserved_unchanged():
    sync = synchronizer()

    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)

    assert prepared.observation.raw_payload == SNAPSHOT_BYTES
    assert prepared.observation.raw_payload is SNAPSHOT_BYTES


def test_snapshot_observation_has_no_exchange_event_time():
    sync = synchronizer()

    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)

    assert prepared.observation.source_event_time is None
    assert prepared.observation.source_available_at == NOW
    assert prepared.observation.received_at == NOW


def test_delta_observation_contract_carries_venue_sequence_fields():
    sync = synchronizer()
    sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)

    prepared = sync.prepare_diff_observation(DIFF_1_BYTES)
    book = prepared.normalizer.bound_observation

    assert book.kind is BookUpdateKind.DELTA
    assert book.source == BINANCE_DEPTH_WS_SOURCE
    assert book.event_type == "depthUpdate"
    assert book.event_time_ms == 1786521600001
    assert book.first_update_id == 1001
    assert book.final_update_id == 1002
    assert book.previous_final_update_id == 1000
    assert book.action is BookUpdateAction.APPLIED
    assert book.last_accepted_update_id == 1002


def test_delta_observation_uses_ws_event_time():
    sync = synchronizer()
    sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)

    prepared = sync.prepare_diff_observation(DIFF_1_BYTES)

    from backend.exchanges.binance.shadow_ingestion_adapter import (
        binance_millis_to_utc,
    )

    assert prepared.observation.source_event_time == binance_millis_to_utc(
        1786521600001,
        "E",
    )
    assert prepared.observation.source_available_at == NOW


def test_observation_requires_kind_specific_metadata():
    with pytest.raises(ValueError, match="last_update_id"):
        OrderBookObservation(
            symbol="BTCUSDT",
            venue="binance",
            source=BINANCE_ORDER_BOOK_SOURCE,
            kind=BookUpdateKind.SNAPSHOT,
            action=BookUpdateAction.APPLIED,
            tracker_state=BookSyncState.SYNCHRONIZED,
            reason=BookIntegrityReason.NONE,
        )
    with pytest.raises(ValueError, match="event_time_ms"):
        OrderBookObservation(
            symbol="BTCUSDT",
            venue="binance",
            source=BINANCE_DEPTH_WS_SOURCE,
            kind=BookUpdateKind.DELTA,
            event_type="depthUpdate",
            first_update_id=1,
            final_update_id=2,
            previous_final_update_id=0,
            action=BookUpdateAction.APPLIED,
            tracker_state=BookSyncState.SYNCHRONIZED,
            reason=BookIntegrityReason.NONE,
        )


def test_observation_to_dict_projection_is_minimal_and_complete():
    sync = synchronizer()
    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    projection = prepared.normalizer.bound_observation.to_dict()

    assert projection["identity"] == {
        "symbol": "BTCUSDT",
        "venue": "binance",
        "source": BINANCE_ORDER_BOOK_SOURCE,
    }
    assert projection["kind"] == "snapshot"
    assert projection["sequence"]["action"] == "applied"
    assert projection["snapshot"]["last_update_id"] == 1000
    assert projection["snapshot"]["requested_limit"] == 5
    assert "delta" not in projection


def test_normalizer_produces_evidence_with_correct_temporal_semantics():
    sync = synchronizer()
    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    result = prepared.normalizer.normalize(prepared.observation)

    evidence = result.evidence
    assert evidence.source == BINANCE_ORDER_BOOK_SOURCE
    assert evidence.venue == "binance"
    assert evidence.event_time == NOW  # explicit receipt-time proxy
    assert evidence.available_at == NOW
    assert evidence.received_at == NOW
    assert evidence.status is EvidenceStatus.FRESH
    assert "not-available-from-source" in evidence.value["event_time_semantics"]


def test_normalizer_delta_uses_ws_event_time_in_evidence():
    sync = synchronizer()
    sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    prepared = sync.prepare_diff_observation(DIFF_1_BYTES)
    result = prepared.normalizer.normalize(prepared.observation)

    from backend.exchanges.binance.shadow_ingestion_adapter import (
        binance_millis_to_utc,
    )

    expected = binance_millis_to_utc(1786521600001, "E")
    assert result.evidence.event_time == expected
    assert result.evidence.value["delta"]["final_update_id"] == 1002
    assert result.evidence.value["sequence"]["action"] == "applied"
    assert "binance ws event time" in result.evidence.value["event_time_semantics"]


def test_normalizer_preserves_level_precision_lexemes():
    sync = synchronizer()
    sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    prepared = sync.prepare_diff_observation(DIFF_1_BYTES)
    result = prepared.normalizer.normalize(prepared.observation)

    bid = result.evidence.value["bids"][0]
    ask = result.evidence.value["asks"][0]
    assert bid["price"]["value"] == "63500.1"
    assert bid["quantity"]["value"] == "3"
    assert ask["price"]["value"] == "63510.2"
    assert ask["quantity"]["value"] == "0.5"


def test_normalizer_is_deterministic_replay():
    sync = synchronizer()
    first = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    first_result = first.normalizer.normalize(first.observation)

    replay = synchronizer()
    second = replay.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    second_result = second.normalizer.normalize(second.observation)

    assert first_result == second_result
    assert first_result.evidence.to_dict() == second_result.evidence.to_dict()


def test_normalizer_rejects_wrong_source():
    from backend.exchanges.binance.orderbook_ws import (
        BinanceOrderBookWSObservationNormalizer,
    )

    sync = synchronizer()
    prepared = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    # Rebind to a normalizer whose observation source differs.
    other = OrderBookObservation(
        symbol="BTCUSDT",
        venue="binance",
        source=BINANCE_DEPTH_WS_SOURCE,
        kind=BookUpdateKind.SNAPSHOT,
        last_update_id=1000,
        requested_limit=5,
        snapshot_semantics="rest-snapshot",
        action=BookUpdateAction.APPLIED,
        tracker_state=BookSyncState.SYNCHRONIZED,
        reason=BookIntegrityReason.NONE,
    )
    normalizer = BinanceOrderBookWSObservationNormalizer(other)

    with pytest.raises(BinanceShadowAdapterError) as captured:
        normalizer.normalize(prepared.observation)

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY


def test_forbidden_feature_guard_no_derived_metrics():
    sync = synchronizer()
    snapshot = sync.prepare_snapshot_observation(SNAPSHOT_BYTES, limit=5)
    snapshot_value = snapshot.normalizer.normalize(snapshot.observation).evidence.value
    delta = sync.prepare_diff_observation(DIFF_1_BYTES)
    delta_value = delta.normalizer.normalize(delta.observation).evidence.value

    for value in (snapshot_value, delta_value):
        for derived in (
            "imbalance",
            "liquidity",
            "notional_depth",
            "market_impact",
            "pressure",
            "spread",
            "mid_price",
        ):
            assert derived not in value
        assert "no imbalance" in value["semantic_scope"]
