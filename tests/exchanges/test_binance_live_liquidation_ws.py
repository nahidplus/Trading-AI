"""Offline tests for the bounded Binance liquidation WebSocket shadow source."""

import json
from datetime import datetime, timezone

import pytest

from backend.domain import (
    CoverageInput,
    SourceHealthState,
    SupportState,
)
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveLiquidationWSShadowSource,
    BinanceRawLiquidationWSClient,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_LIQUIDATION_WS_NORMALIZER_NAME,
    BINANCE_LIQUIDATION_WS_SOURCE,
    BINANCE_SHADOW_NORMALIZER_VERSION,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


def force_order_event(
    *,
    symbol="BTCUSDT",
    price="61234.50",
    orig_qty="1.250",
    executed_qty="1.250",
    average_price="61230.00",
    status="FILLED",
    trade_time=NOW_MS,
    event_time=NOW_MS,
    with_trade_time=True,
):
    order = {
        "s": symbol,
        "S": "SELL",
        "o": "LIMIT",
        "f": "IOC",
        "q": orig_qty,
        "p": price,
        "ap": average_price,
        "X": status,
        "l": executed_qty,
        "z": executed_qty,
    }
    if with_trade_time:
        order["T"] = trade_time
    event = {"e": "forceOrder", "E": event_time, "o": order}
    return event


SINGLE_EVENT_BYTES = json.dumps(
    force_order_event(),
    separators=(",", ":"),
).encode("utf-8")
SINGLE_EVENT_NO_T_BYTES = json.dumps(
    force_order_event(with_trade_time=False),
    separators=(",", ":"),
).encode("utf-8")
ARR_EVENTS_BYTES = json.dumps(
    [
        force_order_event(trade_time=NOW_MS - 3_600_000),
        force_order_event(),
    ],
    separators=(",", ":"),
).encode("utf-8")


class FakeRawLiquidationWSClient:
    def __init__(self, payload=SINGLE_EVENT_BYTES):
        self.payload = payload
        self.events = []

    def next_liquidation_message(self):
        self.events.append("client-message")
        return self.payload


class FakeClock:
    def __init__(self):
        self.events = []

    def __call__(self):
        self.events.append("clock")
        return NOW


def adapter():
    return BinancePublicRestShadowAdapter(StaticBinanceInstrumentResolver((BTC,)))


def source(client=None, clock=None):
    return BinanceLiveLiquidationWSShadowSource(
        client or FakeRawLiquidationWSClient(),
        adapter(),
        clock=clock or FakeClock(),
    )


def test_ws_client_protocol_is_runtime_checkable():
    assert isinstance(FakeRawLiquidationWSClient(), BinanceRawLiquidationWSClient)


def test_single_event_transport_preserves_bytes_and_injects_receipt_after_message():
    client = FakeRawLiquidationWSClient()
    clock = FakeClock()
    src = source(client, clock)

    prepared = src.prepare_liquidation_event(symbol="BTCUSDT")

    assert client.events == ["client-message"]
    assert clock.events == ["clock"]
    assert prepared.observation.raw_payload == SINGLE_EVENT_BYTES
    assert prepared.observation.source == BINANCE_LIQUIDATION_WS_SOURCE
    assert prepared.observation.received_at == NOW
    assert prepared.observation.instrument == BTC
    assert prepared.observation.raw_record_id.endswith(f"btcusdt:{NOW_MS}")
    assert (
        prepared.observation.coverage_inputs[0].support_state
        is SupportState.UNSUPPORTED
    )
    assert prepared.observation.coverage_inputs[0].observed is False


def test_ws_field_mapping_is_exact():
    src = source()
    prepared = src.prepare_liquidation_event(symbol="BTCUSDT")
    value = prepared.normalizer.normalize(prepared.observation).evidence.value

    row = value["rows"][0]
    assert row["symbol"] == "BTCUSDT"
    assert row["price"] == "61234.50"
    assert row["orig_qty"] == "1.250"
    assert row["executed_qty"] == "1.250"
    assert row["average_price"] == "61230.00"
    assert row["status"] == "FILLED"
    assert row["event_time"] == "2026-08-11T12:00:00.000000Z"


def test_ws_temporal_uses_trade_time_preferred_and_event_time_fallback():
    # T and E differ here so the preference is actually proven: with both
    # present the row must use o.T, and with T absent it must fall back to E.
    distinct = json.dumps(
        force_order_event(
            trade_time=NOW_MS,
            event_time=NOW_MS - 60_000,
        ),
        separators=(",", ":"),
    ).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(distinct))

    with_t = src.prepare_liquidation_event(symbol="BTCUSDT")
    t_value = with_t.normalizer.normalize(with_t.observation).evidence
    assert t_value.event_time == NOW
    assert (
        t_value.value["rows"][0]["event_time"]
        == "2026-08-11T12:00:00.000000Z"
    )

    no_t = source(FakeRawLiquidationWSClient(SINGLE_EVENT_NO_T_BYTES))
    no_t_prepared = no_t.prepare_liquidation_event(symbol="BTCUSDT")
    no_t_value = no_t_prepared.normalizer.normalize(
        no_t_prepared.observation
    ).evidence
    assert no_t_value.event_time == NOW


def test_ws_array_envelope_handles_all_symbol_stream_shape():
    src = source(FakeRawLiquidationWSClient(ARR_EVENTS_BYTES))

    prepared = src.prepare_liquidation_event(symbol="BTCUSDT")
    first = prepared.normalizer.normalize(prepared.observation)
    replay = prepared.normalizer.normalize(prepared.observation)

    assert first == replay
    rows = first.evidence.value["rows"]
    assert len(rows) == 2
    assert rows[0]["event_time"] == "2026-08-11T11:00:00.000000Z"
    assert rows[1]["event_time"] == "2026-08-11T12:00:00.000000Z"
    assert first.evidence.event_time == NOW
    assert first.evidence.source_count == 2
    assert first.transformation_name == BINANCE_LIQUIDATION_WS_NORMALIZER_NAME
    assert first.transformation_version == BINANCE_SHADOW_NORMALIZER_VERSION


def test_ws_normalization_has_no_invented_calculations_or_severity():
    src = source()
    prepared = src.prepare_liquidation_event(symbol="BTCUSDT")
    value = prepared.normalizer.normalize(prepared.observation).evidence.value

    assert value["metric"] == "liquidations"
    assert "severity" not in value
    assert "pressure" not in value
    assert "notional" not in value
    for row in value["rows"]:
        assert set(row) == {
            "symbol",
            "price",
            "orig_qty",
            "executed_qty",
            "average_price",
            "status",
            "event_time",
        }
        assert isinstance(row["price"], str)
        assert isinstance(row["orig_qty"], str)
        assert isinstance(row["executed_qty"], str)
        assert isinstance(row["average_price"], str)


def test_ws_retention_metadata_is_provider_advertised_not_guaranteed():
    src = source()
    prepared = src.prepare_liquidation_event(symbol="BTCUSDT")
    retention = prepared.normalizer.normalize(
        prepared.observation
    ).evidence.value["retention"]

    assert "provider_advertised" in retention
    assert "not a guaranteed" in retention["availability"]
    assert "forceOrder WS stream" in retention["provider_advertised"]


@pytest.mark.parametrize(
    ("event", "code"),
    (
        (b"{", BinanceShadowErrorCode.MALFORMED_JSON),
        (
            json.dumps(
                force_order_event(status="FROZEN"),
                separators=(",", ":"),
            ).encode("utf-8"),
            BinanceShadowErrorCode.INVALID_STRUCTURE,
        ),
        (
            json.dumps(
                force_order_event(price="NaN"),
                separators=(",", ":"),
            ).encode("utf-8"),
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
        (
            json.dumps(
                force_order_event(price="-1"),
                separators=(",", ":"),
            ).encode("utf-8"),
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
        (
            json.dumps(
                force_order_event(executed_qty="bad"),
                separators=(",", ":"),
            ).encode("utf-8"),
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
    ),
)
def test_ws_invalid_payloads_rejected(event, code):
    src = source(FakeRawLiquidationWSClient(event))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is code


def test_ws_rejects_missing_order_object():
    broken = json.dumps(
        {"e": "forceOrder", "E": NOW_MS},
        separators=(",", ":"),
    ).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_ws_rejects_missing_required_order_fields():
    event = force_order_event()
    del event["o"]["p"]
    broken = json.dumps(event, separators=(",", ":")).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_ws_rejects_wrong_event_type():
    event = force_order_event()
    event["e"] = "kline"
    broken = json.dumps(event, separators=(",", ":")).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_ws_rejects_invalid_timestamp():
    event = force_order_event(trade_time="bad")
    broken = json.dumps(event, separators=(",", ":")).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_TIMESTAMP


def test_ws_rejects_mismatched_symbol():
    event = force_order_event(symbol="ETHUSDT")
    broken = json.dumps(event, separators=(",", ":")).encode("utf-8")
    src = source(FakeRawLiquidationWSClient(broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_liquidation_event(symbol="BTCUSDT")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY


def test_ws_transport_requires_raw_bytes():
    src = source(FakeRawLiquidationWSClient(force_order_event()))

    with pytest.raises(TypeError, match="return bytes"):
        src.prepare_liquidation_event(symbol="BTCUSDT")


def test_ws_transport_rejects_empty_symbol():
    src = source()

    with pytest.raises(ValueError, match="symbol"):
        src.prepare_liquidation_event(symbol="")

    assert src._client.events == []


def test_ws_adapter_rejects_descending_rows():
    descending = json.dumps(
        [
            force_order_event(trade_time=NOW_MS),
            force_order_event(trade_time=NOW_MS - 3_600_000),
        ],
        separators=(",", ":"),
    ).encode("utf-8")

    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_liquidation_ws(
            descending,
            symbol="BTCUSDT",
            received_at=NOW,
            coverage_inputs=(
                CoverageInput(
                    source=BINANCE_LIQUIDATION_WS_SOURCE,
                    support_state=SupportState.UNSUPPORTED,
                    health=SourceHealthState.UNAVAILABLE,
                    observed=False,
                ),
            ),
        )

    assert captured.value.code is BinanceShadowErrorCode.INVALID_TIMESTAMP


def test_ws_adapter_accepts_same_millisecond_burst_rows():
    burst = [
        force_order_event(trade_time=NOW_MS),
        force_order_event(
            trade_time=NOW_MS,
            price="60987.00",
            orig_qty="0.500",
            status="EXPIRED",
        ),
    ]
    payload = json.dumps(burst, separators=(",", ":")).encode("utf-8")
    prepared = adapter().prepare_liquidation_ws(
        payload,
        symbol="BTCUSDT",
        received_at=NOW,
        coverage_inputs=(
            CoverageInput(
                source=BINANCE_LIQUIDATION_WS_SOURCE,
                support_state=SupportState.UNSUPPORTED,
                health=SourceHealthState.UNAVAILABLE,
                observed=False,
            ),
        ),
    )
    result = prepared.normalizer.normalize(prepared.observation)
    assert len(result.evidence.value["rows"]) == 2
    assert result.evidence.event_time == NOW


def test_ws_unknown_symbol_fails_at_resolution():
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter().prepare_liquidation_ws(
            SINGLE_EVENT_BYTES,
            symbol="ETHUSDT",
            received_at=NOW,
            coverage_inputs=(
                CoverageInput(
                    source=BINANCE_LIQUIDATION_WS_SOURCE,
                    support_state=SupportState.UNSUPPORTED,
                    health=SourceHealthState.UNAVAILABLE,
                    observed=False,
                ),
            ),
        )
    assert captured.value.code is BinanceShadowErrorCode.UNKNOWN_SYMBOL
