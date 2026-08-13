"""Offline tests for the SUPPORTED Binance premium-index shadow path."""

import json
from datetime import datetime, timezone

import pytest

from backend.domain import SupportState
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveMarkPriceShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_MARK_PRICE_SOURCE,
    BTCUSDT_FUNDING_INTERVAL,
    BinanceFundingIntervalDeclaration,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)
NEXT_FUNDING_MS = NOW_MS + 28_800_000  # BTCUSDT 8h funding interval
_MARK_PRICE_PAYLOAD = {
    "symbol": "BTCUSDT",
    "markPrice": "61234.50000000",
    "indexPrice": "61230.25000000",
    "estimatedSettlePrice": "61235.00000000",
    "lastFundingRate": "0.00010000",
    "nextFundingTime": NEXT_FUNDING_MS,
    "time": NOW_MS,
}
MARK_PRICE_BYTES = json.dumps(
    _MARK_PRICE_PAYLOAD,
    separators=(",", ":"),
).encode("utf-8")
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


class FakeRawMarkPriceClient:
    def __init__(self, payload=MARK_PRICE_BYTES):
        self.payload = payload
        self.events = []

    def get_premium_index_raw(self, symbol):
        self.events.append(("client", symbol))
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
    return BinanceLiveMarkPriceShadowSource(
        client or FakeRawMarkPriceClient(),
        adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=clock or FakeClock(),
    )


def test_raw_premium_index_rest_method_returns_exact_bytes():
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession(FakeResponse(MARK_PRICE_BYTES))

    result = rest.get_premium_index_raw("BTCUSDT")

    assert result == MARK_PRICE_BYTES
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/fapi/v1/premiumIndex",
            {"symbol": "BTCUSDT"},
            10,
        )
    ]


def test_premium_index_transport_preserves_bytes_and_injects_receipt_after_response():
    client = FakeRawMarkPriceClient()
    clock = FakeClock()
    src = source(client, clock)

    prepared = src.prepare_premium_index(symbol="BTCUSDT")

    assert client.events == [("client", "BTCUSDT")]
    assert clock.events == ["clock"]
    assert prepared.observation.raw_payload == MARK_PRICE_BYTES
    assert prepared.observation.source == BINANCE_MARK_PRICE_SOURCE
    assert prepared.observation.received_at == NOW
    assert prepared.observation.instrument == BTC
    assert prepared.observation.raw_record_id.endswith(f"btcusdt:{NOW_MS}")
    assert prepared.observation.source_event_time == NOW
    assert prepared.observation.source_available_at == NOW
    assert (
        prepared.observation.coverage_inputs[0].support_state
        is SupportState.SUPPORTED
    )
    assert prepared.observation.coverage_inputs[0].observed is True


def test_premium_index_observation_normalizes_deterministically():
    src = source()

    prepared = src.prepare_premium_index(symbol="BTCUSDT")
    first = prepared.normalizer.normalize(prepared.observation)
    replay = prepared.normalizer.normalize(prepared.observation)

    assert first == replay
    value = first.evidence.value
    assert value["metric"] == "mark_price"
    # Typed PRICE units; Decimal value preserved exactly in canonical
    # serialization (the exact source lexeme with trailing zeros survives in
    # RAW, asserted via raw_payload preservation).
    mark = value["mark_price"]
    assert mark["value"] == "61234.5"
    assert mark["unit"]["kind"] == "price"
    assert mark["unit"]["base_asset"] == "BTC"
    assert mark["unit"]["quote_asset"] == "USDT"
    assert value["index_price"]["value"] == "61230.25"
    assert value["index_price"]["unit"]["kind"] == "price"
    assert value["estimated_settle_price"]["value"] == "61235"
    assert value["estimated_settle_price"]["unit"]["kind"] == "price"
    # Typed RATE unit pinned to the funding interval declaration.
    rate = value["last_funding_rate"]
    assert rate["value"] == "0.0001"
    assert rate["unit"]["kind"] == "rate"
    assert rate["unit"]["rate_period_seconds"] == 28_800
    # RAW keeps the exact source lexemes.
    assert prepared.observation.raw_payload == MARK_PRICE_BYTES
    assert value["interval_declaration"]["symbol"] == "BTCUSDT"
    assert value["transaction_time"] == "2026-08-11T12:00:00.000000Z"
    assert value["next_funding_time"] == "2026-08-11T20:00:00.000000Z"
    assert value["source_field"] == "premiumIndex"
    assert "no basis spread or derived calculations" in value["semantic_scope"]
    # No derived calculations are produced.
    assert "basis" not in value
    assert first.evidence.event_time == NOW
    assert first.evidence.available_at == NOW
    assert first.evidence.received_at == NOW
    assert first.evidence.freshness_ms == 0


def test_premium_index_typed_units_carry_correct_instrument_identity():
    prepared = source().prepare_premium_index(symbol="BTCUSDT")
    result = prepared.normalizer.normalize(prepared.observation)
    instrument = result.evidence.value["instrument"]

    assert instrument["venue"] == "binance"
    assert instrument["market_type"] == "perpetual"
    assert instrument["base_asset"] == "BTC"
    assert instrument["quote_asset"] == "USDT"
    assert instrument["venue_symbol"] == "BTCUSDT"


def test_premium_index_normalizer_allows_negative_funding_rate():
    payload = _MARK_PRICE_PAYLOAD.copy()
    payload["lastFundingRate"] = "-0.00010000"
    src = source(
        FakeRawMarkPriceClient(
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
        )
    )

    prepared = src.prepare_premium_index(symbol="BTCUSDT")
    result = prepared.normalizer.normalize(prepared.observation)

    rate = result.evidence.value["last_funding_rate"]
    assert rate["value"] == "-0.0001"
    assert rate["unit"]["kind"] == "rate"
    assert rate["unit"]["rate_period_seconds"] == 28_800
    # RAW keeps the exact source lexeme with trailing zeros.
    assert prepared.observation.raw_payload == json.dumps(
        payload, separators=(",", ":")
    ).encode("utf-8")


def test_premium_index_rejects_interval_symbol_mismatch():
    other = BinanceFundingIntervalDeclaration(
        symbol="ETHUSDT",
        interval_seconds=28_800,
        metadata_source="binance:fapi:v1:fundingInfo",
        metadata_field="fundingIntervalHours",
        declaration_version="2026-08-12",
    )
    src = BinanceLiveMarkPriceShadowSource(
        FakeRawMarkPriceClient(),
        adapter(),
        other,
        clock=FakeClock(),
    )

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_premium_index(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY


def test_premium_index_adapter_rejects_malformed_json():
    src = source(FakeRawMarkPriceClient(b"{"))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_premium_index(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.MALFORMED_JSON


def test_premium_index_adapter_rejects_missing_fields():
    broken = json.dumps(
        {
            "symbol": "BTCUSDT",
            "markPrice": "61234.50000000",
            "indexPrice": "61230.25000000",
            "estimatedSettlePrice": "61235.00000000",
            "lastFundingRate": "0.00010000",
            "time": NOW_MS,
        },
        separators=(",", ":"),
    ).encode("utf-8")

    with pytest.raises(BinanceShadowAdapterError) as captured:
        source(FakeRawMarkPriceClient(broken)).prepare_premium_index(
            symbol="BTCUSDT"
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE
    assert "nextFundingTime" in captured.value.detail


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("markPrice", "not-a-number"),
        ("markPrice", 61234.5),
        ("markPrice", True),
        ("markPrice", "NaN"),
        ("markPrice", "-1.0"),
        ("markPrice", "0.0"),
        ("indexPrice", "NaN"),
        ("lastFundingRate", float("inf")),
        ("lastFundingRate", "NaN"),
    ),
)
def test_premium_index_adapter_rejects_invalid_numeric(field, value):
    payload = _MARK_PRICE_PAYLOAD.copy()
    payload[field] = value
    broken = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    with pytest.raises(BinanceShadowAdapterError) as captured:
        source(FakeRawMarkPriceClient(broken)).prepare_premium_index(
            symbol="BTCUSDT"
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_NUMERIC


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("time", "2026-08-11T12:00:00Z"),
        ("time", 1786449600000.0),
        ("time", -1),
        ("nextFundingTime", "later"),
    ),
)
def test_premium_index_adapter_rejects_invalid_timestamp(field, value):
    payload = _MARK_PRICE_PAYLOAD.copy()
    payload[field] = value
    broken = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    with pytest.raises(BinanceShadowAdapterError) as captured:
        source(FakeRawMarkPriceClient(broken)).prepare_premium_index(
            symbol="BTCUSDT"
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_TIMESTAMP


def test_premium_index_adapter_rejects_symbol_mismatch():
    payload = MARK_PRICE_BYTES.replace(b"BTCUSDT", b"ETHUSDT")
    assert payload != MARK_PRICE_BYTES

    with pytest.raises(BinanceShadowAdapterError) as captured:
        source(FakeRawMarkPriceClient(payload)).prepare_premium_index(
            symbol="BTCUSDT"
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY


def test_premium_index_adapter_rejects_unknown_symbol():
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_premium_index(
            MARK_PRICE_BYTES,
            symbol="ETHUSDT",
            interval=BTCUSDT_FUNDING_INTERVAL,
            received_at=NOW,
            coverage_inputs=(),
        )

    assert captured.value.code is BinanceShadowErrorCode.UNKNOWN_SYMBOL


def test_premium_index_transport_requires_raw_bytes():
    src = source(FakeRawMarkPriceClient(MARK_PRICE_BYTES.decode()))

    with pytest.raises(TypeError, match="return bytes"):
        src.prepare_premium_index(symbol="BTCUSDT")
