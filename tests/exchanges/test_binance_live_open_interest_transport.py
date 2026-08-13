"""Offline tests for the bounded Binance open-interest shadow transport."""

import json
from datetime import datetime, timezone

import pytest

from backend.domain import SupportState
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveOpenInterestShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_OPEN_INTEREST_HIST_SOURCE,
    BINANCE_OPEN_INTEREST_SOURCE,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)
OI_BYTES = (
    b'{"symbol":"BTCUSDT","openInterest":"243978.500","time":1786449600000}'
)
HIST_NEWEST_FIRST = [
    {
        "symbol": "BTCUSDT",
        "sumOpenInterest": "120.5",
        "sumOpenInterestValue": "7240000.25",
        "timestamp": NOW_MS,
    },
    {
        "symbol": "BTCUSDT",
        "sumOpenInterest": "100.0",
        "sumOpenInterestValue": "6000000.0",
        "timestamp": NOW_MS - 3_600_000,
    },
]
HIST_RAW = json.dumps(HIST_NEWEST_FIRST, separators=(",", ":")).encode("utf-8")
HIST_ASCENDING = json.dumps(
    list(reversed(HIST_NEWEST_FIRST)),
    separators=(",", ":"),
    sort_keys=True,
).encode("utf-8")
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


class FakeRawOIClient:
    def __init__(self, oi_payload=OI_BYTES, hist_payload=HIST_RAW):
        self.oi_payload = oi_payload
        self.hist_payload = hist_payload
        self.events = []

    def get_open_interest_raw(self, symbol):
        self.events.append(("client-oi", symbol))
        return self.oi_payload

    def get_open_interest_hist_raw(
        self,
        symbol,
        period,
        limit,
        start_time,
        end_time,
    ):
        self.events.append(("client-hist", symbol, period, limit, start_time, end_time))
        return self.hist_payload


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
    return BinanceLiveOpenInterestShadowSource(
        client or FakeRawOIClient(),
        adapter(),
        clock=clock or FakeClock(),
    )


def test_raw_open_interest_rest_method_returns_exact_bytes():
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession(FakeResponse(OI_BYTES))

    result = rest.get_open_interest_raw("BTCUSDT")

    assert result == OI_BYTES
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/fapi/v1/openInterest",
            {"symbol": "BTCUSDT"},
            10,
        )
    ]


def test_raw_open_interest_hist_rest_method_returns_exact_bytes():
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession(FakeResponse(HIST_RAW))

    result = rest.get_open_interest_hist_raw(
        "BTCUSDT",
        period="1h",
        limit=2,
        start_time=NOW_MS - 7_200_000,
        end_time=NOW_MS,
    )

    assert result == HIST_RAW
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/futures/data/openInterestHist",
            {
                "symbol": "BTCUSDT",
                "period": "1h",
                "limit": 2,
                "startTime": NOW_MS - 7_200_000,
                "endTime": NOW_MS,
            },
            10,
        )
    ]


def test_current_oi_transport_preserves_bytes_and_injects_receipt_after_response():
    client = FakeRawOIClient()
    clock = FakeClock()
    src = source(client, clock)

    prepared = src.prepare_open_interest(symbol="BTCUSDT")

    assert client.events == [("client-oi", "BTCUSDT")]
    assert clock.events == ["clock"]
    assert prepared.observation.raw_payload == OI_BYTES
    assert prepared.observation.source == BINANCE_OPEN_INTEREST_SOURCE
    assert prepared.observation.received_at == NOW
    assert prepared.observation.instrument == BTC
    assert prepared.observation.raw_record_id.endswith("btcusdt:1786449600000")
    assert (
        prepared.observation.coverage_inputs[0].support_state
        is SupportState.UNSUPPORTED
    )
    assert prepared.observation.coverage_inputs[0].observed is False


def test_historical_oi_transport_reorders_newest_first_to_ascending():
    client = FakeRawOIClient()
    src = source(client)

    prepared = src.prepare_open_interest_hist(
        symbol="BTCUSDT",
        period="1h",
        limit=2,
    )

    assert client.events == [("client-hist", "BTCUSDT", "1h", 2, None, None)]
    assert prepared.observation.raw_payload == HIST_ASCENDING
    assert prepared.observation.source == BINANCE_OPEN_INTEREST_HIST_SOURCE
    assert prepared.observation.raw_record_id.endswith(f"btcusdt:1h:{NOW_MS}")
    assert prepared.observation.received_at == NOW
    assert (
        prepared.observation.coverage_inputs[0].support_state
        is SupportState.UNSUPPORTED
    )


def test_reordered_historical_observation_normalizes_deterministically():
    src = source()

    prepared = src.prepare_open_interest_hist(
        symbol="BTCUSDT",
        period="1h",
        limit=2,
    )
    first = prepared.normalizer.normalize(prepared.observation)
    replay = prepared.normalizer.normalize(prepared.observation)

    assert first == replay
    rows = first.evidence.value["rows"]
    assert [row["sum_open_interest"] for row in rows] == ["100.0", "120.5"]
    assert rows[-1]["period_end_timestamp"] == "2026-08-11T12:00:00.000000Z"
    assert first.evidence.event_time == NOW


@pytest.mark.parametrize(
    ("kwargs", "message"),
    (
        ({"period": "3h"}, "period"),
        ({"limit": 0}, "limit"),
        ({"limit": True}, "limit"),
        ({"start_time": -1}, "start_time"),
        ({"end_time": 1.5}, "end_time"),
        ({"end_time": "1"}, "end_time"),
    ),
)
def test_historical_oi_transport_rejects_invalid_params_before_transport(kwargs, message):
    client = FakeRawOIClient()
    src = source(client)

    params = {"symbol": "BTCUSDT", "period": "1h"}
    params.update(kwargs)
    with pytest.raises(ValueError, match=message):
        src.prepare_open_interest_hist(**params)

    assert client.events == []


def test_historical_oi_transport_rejects_malformed_response():
    src = source(FakeRawOIClient(hist_payload=b"{"))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_open_interest_hist(symbol="BTCUSDT", period="1h")

    assert captured.value.code is BinanceShadowErrorCode.MALFORMED_JSON


def test_historical_oi_transport_rejects_rows_without_integer_timestamp():
    broken = json.dumps(
        [
            {
                "symbol": "BTCUSDT",
                "sumOpenInterest": "100.0",
                "sumOpenInterestValue": "6000000.0",
            }
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    src = source(FakeRawOIClient(hist_payload=broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_open_interest_hist(symbol="BTCUSDT", period="1h")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_historical_oi_transport_rejects_missing_row_fields_via_adapter():
    broken = json.dumps(
        [
            {
                "symbol": "BTCUSDT",
                "sumOpenInterest": "100.0",
                "timestamp": NOW_MS - 3_600_000,
            }
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    src = source(FakeRawOIClient(hist_payload=broken))

    with pytest.raises(BinanceShadowAdapterError) as captured:
        src.prepare_open_interest_hist(symbol="BTCUSDT", period="1h")

    assert captured.value.code is BinanceShadowErrorCode.INVALID_STRUCTURE


def test_oi_transport_requires_raw_bytes():
    src = source(FakeRawOIClient(oi_payload=OI_BYTES.decode()))

    with pytest.raises(TypeError, match="return bytes"):
        src.prepare_open_interest(symbol="BTCUSDT")

    src = source(FakeRawOIClient(hist_payload=HIST_NEWEST_FIRST))

    with pytest.raises(TypeError, match="return bytes"):
        src.prepare_open_interest_hist(symbol="BTCUSDT", period="1h")
