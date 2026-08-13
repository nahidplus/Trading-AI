"""Offline tests for the bounded Binance depth (order book) shadow foundation."""

import json
from datetime import datetime, timezone

import pytest

from backend.domain import SupportState
from backend.domain.book import (
    BookIntegrityTracker,
    BookSequenceUpdate,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveOrderBookShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_ORDER_BOOK_SOURCE,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
LAST_UPDATE_ID = 1_027_024
_DEPTH_PAYLOAD = {
    "lastUpdateId": LAST_UPDATE_ID,
    "bids": [["63500.10", "2.5"], ["63500.00", "1.20"]],
    "asks": [["63510.20", "0.8"], ["63511.00", "3.10"]],
}
DEPTH_BYTES = json.dumps(_DEPTH_PAYLOAD, separators=(",", ":")).encode("utf-8")
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


class FakeRawDepthClient:
    def __init__(self, payload=DEPTH_BYTES):
        self.payload = payload
        self.events = []

    def get_depth_raw(self, symbol, limit):
        self.events.append(("client", symbol, limit))
        return self.payload


class FakeClock:
    def __init__(self):
        self.events = []

    def __call__(self):
        self.events.append("clock")
        return NOW


class FakeResponse:
    def __init__(self, content):
        self.content = content

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, response):
        self.calls = []
        self.response = response

    def get(self, url, *, params, timeout):
        self.calls.append((url, params, timeout))
        return self.response


def adapter():
    return BinancePublicRestShadowAdapter(StaticBinanceInstrumentResolver((BTC,)))


def source(client=None, clock=None):
    return BinanceLiveOrderBookShadowSource(
        client or FakeRawDepthClient(),
        adapter(),
        clock=clock or FakeClock(),
    )


def test_raw_depth_rest_method_returns_exact_bytes():
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession(FakeResponse(DEPTH_BYTES))

    result = rest.get_depth_raw("BTCUSDT", limit=5)

    assert result == DEPTH_BYTES
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/fapi/v1/depth",
            {"symbol": "BTCUSDT", "limit": 5},
            10,
        )
    ]


def test_order_book_transport_preserves_bytes_and_injects_receipt_after_response():
    client = FakeRawDepthClient()
    clock = FakeClock()
    src = source(client, clock)

    prepared = src.prepare_order_book(symbol="BTCUSDT", limit=5)

    assert client.events == [("client", "BTCUSDT", 5)]
    assert clock.events == ["clock"]
    assert prepared.observation.raw_payload == DEPTH_BYTES
    assert prepared.observation.source == BINANCE_ORDER_BOOK_SOURCE
    assert prepared.observation.received_at == NOW
    assert prepared.observation.instrument == BTC
    assert prepared.observation.raw_record_id.endswith(
        f"btcusdt:{LAST_UPDATE_ID}"
    )
    # No exchange event timestamp exists in a REST depth snapshot.
    assert prepared.observation.source_event_time is None
    assert prepared.observation.source_available_at == NOW
    assert (
        prepared.observation.coverage_inputs[0].support_state
        is SupportState.UNSUPPORTED
    )
    assert prepared.observation.coverage_inputs[0].observed is False


def test_order_book_observation_normalizes_deterministically():
    src = source()

    prepared = src.prepare_order_book(symbol="BTCUSDT", limit=5)
    first = prepared.normalizer.normalize(prepared.observation)
    replay = prepared.normalizer.normalize(prepared.observation)

    assert first == replay
    value = first.evidence.value
    assert value["metric"] == "order_book"
    assert value["last_update_id"] == LAST_UPDATE_ID
    assert value["requested_limit"] == 5
    assert value["snapshot_semantics"] == "rest-snapshot"
    assert value["bids"][0]["price"]["value"] == "63500.1"
    assert value["bids"][0]["price"]["unit"]["kind"] == "price"
    assert value["bids"][0]["quantity"]["value"] == "2.5"
    assert value["bids"][0]["quantity"]["unit"]["kind"] == "base_asset_quantity"
    assert value["asks"][1]["price"]["value"] == "63511"
    assert value["asks"][1]["quantity"]["value"] == "3.1"
    assert value["depth_level_count"] == 4
    assert value["unit_semantics"]["price"] == "quote (USDT) per base (BTC)"
    assert "not-available-from-source" in value["event_time_semantics"]
    assert "no imbalance" in value["semantic_scope"]
    # No derived metrics are produced.
    for derived in ("imbalance", "notional_depth", "liquidity", "market_impact"):
        assert derived not in value
    # Receipt time is the explicit conservative event-time proxy.
    assert first.evidence.event_time == NOW
    assert first.evidence.available_at == NOW
    assert first.evidence.freshness_ms == 0


def test_order_book_snapshot_accepted_by_sequence_tracker():
    snapshot = BookSequenceUpdate(
        BookUpdateKind.SNAPSHOT,
        LAST_UPDATE_ID,
        LAST_UPDATE_ID,
    )
    result = BookIntegrityTracker().apply(snapshot)

    assert result.action is BookUpdateAction.APPLIED
    assert result.can_apply_levels
    assert result.last_update_id == LAST_UPDATE_ID
    assert result.state.value == "synchronized"

    prepared = source().prepare_order_book(symbol="BTCUSDT", limit=5)
    value = prepared.normalizer.normalize(prepared.observation).evidence.value
    assert value["sequence_integrity"]["action"] == "applied"
    assert value["sequence_integrity"]["state"] == "synchronized"
    assert value["sequence_integrity"]["last_update_id"] == LAST_UPDATE_ID


@pytest.mark.parametrize("limit", (7, 0, -1, 2000))
def test_order_book_adapter_rejects_invalid_limit(limit):
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            DEPTH_BYTES,
            symbol="BTCUSDT",
            limit=limit,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_INTERVAL


@pytest.mark.parametrize("limit", (True, "5", 5.0))
def test_order_book_adapter_rejects_non_integer_limit(limit):
    with pytest.raises(TypeError, match="integer"):
        adapter().prepare_order_book(
            DEPTH_BYTES,
            symbol="BTCUSDT",
            limit=limit,
            received_at=NOW,
            coverage_inputs=(),
        )


def test_order_book_adapter_rejects_malformed_json():
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            b"{",
            symbol="BTCUSDT",
            limit=5,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.MALFORMED_JSON


def test_order_book_adapter_rejects_missing_fields():
    for missing in ("lastUpdateId", "bids", "asks"):
        broken = _DEPTH_PAYLOAD.copy()
        broken.pop(missing)
        with pytest.raises(BinanceShadowAdapterError) as captured:
            adapter().prepare_order_book(
                json.dumps(broken, separators=(",", ":")).encode("utf-8"),
                symbol="BTCUSDT",
                limit=5,
                received_at=NOW,
                coverage_inputs=(),
            )
        assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE
        assert missing in captured.value.detail


def test_order_book_adapter_rejects_empty_or_malformed_levels():
    for payload in (
        {**_DEPTH_PAYLOAD, "bids": []},
        {**_DEPTH_PAYLOAD, "asks": []},
        {**_DEPTH_PAYLOAD, "bids": [["63500.10"]]},
        {**_DEPTH_PAYLOAD, "bids": [["63500.10", "2.5", "extra"]]},
        {**_DEPTH_PAYLOAD, "bids": [["63500.10", "2.5"], "not-a-level"]},
    ):
        with pytest.raises(BinanceShadowAdapterError) as captured:
            adapter().prepare_order_book(
                json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                symbol="BTCUSDT",
                limit=5,
                received_at=NOW,
                coverage_inputs=(),
            )
        assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


@pytest.mark.parametrize(
    ("side", "index", "value"),
    (
        ("bids", 0, 63500.1),
        ("bids", 0, True),
        ("bids", 0, "NaN"),
        ("bids", 0, "not-a-price"),
        ("bids", 0, "-1.0"),
        ("bids", 0, "0.0"),
        ("asks", 0, "NaN"),
        ("asks", 0, float("inf")),
    ),
)
def test_order_book_adapter_rejects_invalid_price(side, index, value):
    payload = json.loads(json.dumps(_DEPTH_PAYLOAD))
    payload[side][index][0] = value

    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            symbol="BTCUSDT",
            limit=5,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_NUMERIC


@pytest.mark.parametrize(
    ("side", "index", "value"),
    (
        ("bids", 0, 2.5),
        ("bids", 0, True),
        ("bids", 0, "NaN"),
        ("bids", 0, "-1"),
        ("asks", 0, float("inf")),
    ),
)
def test_order_book_adapter_rejects_invalid_quantity(side, index, value):
    payload = json.loads(json.dumps(_DEPTH_PAYLOAD))
    payload[side][index][1] = value

    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            symbol="BTCUSDT",
            limit=5,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_NUMERIC


@pytest.mark.parametrize(
    "last_update_id",
    (True, "1027024", -1, 1.5),
)
def test_order_book_adapter_rejects_invalid_last_update_id(last_update_id):
    payload = {**_DEPTH_PAYLOAD, "lastUpdateId": last_update_id}

    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            symbol="BTCUSDT",
            limit=5,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_order_book_adapter_rejects_unknown_symbol():
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_order_book(
            DEPTH_BYTES,
            symbol="ETHUSDT",
            limit=5,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.UNKNOWN_SYMBOL


@pytest.mark.parametrize(
    ("kwargs", "message"),
    (
        ({"limit": 7}, "documented depth limit"),
        ({"limit": True}, "integer"),
        ({"limit": "5"}, "integer"),
        ({"symbol": ""}, "symbol"),
        ({"symbol": 5}, "symbol"),
    ),
)
def test_order_book_transport_rejects_invalid_params_before_transport(kwargs, message):
    client = FakeRawDepthClient()
    src = source(client)

    params = {"symbol": "BTCUSDT", "limit": 5}
    params.update(kwargs)
    with pytest.raises((ValueError, TypeError), match=message):
        src.prepare_order_book(**params)

    assert client.events == []


def test_order_book_transport_requires_raw_bytes():
    src = source(FakeRawDepthClient(DEPTH_BYTES.decode()))

    with pytest.raises(TypeError, match="return bytes"):
        src.prepare_order_book(symbol="BTCUSDT", limit=5)
