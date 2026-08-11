"""Offline tests for the bounded live-shadow transport bridge."""

import json
from datetime import datetime, timezone

import pytest

from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveFundingShadowSource,
    BinanceLiveKlineShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_FUNDING_SOURCE,
    BINANCE_KLINE_SOURCE,
    BTCUSDT_FUNDING_INTERVAL,
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
ROW = [
    1_754_910_000_000,
    "60000.10",
    "60100.20",
    "59900.30",
    "60050.40",
    "12.5",
    1_754_910_059_999,
    "750000.00",
    42,
    "6.25",
    "375000.00",
    "0",
]
RAW = json.dumps([ROW], separators=(",", ":")).encode("utf-8")
FUNDING_ROWS = [
    {
        "symbol": "BTCUSDT",
        "fundingTime": 1_754_881_200_006,
        "fundingRate": "0.00005",
        "markPrice": "60000.10",
    },
    {
        "symbol": "BTCUSDT",
        "fundingTime": 1_754_910_000_000,
        "fundingRate": "0.00010",
        "markPrice": "60100.20",
    },
]
FUNDING_RAW = json.dumps(FUNDING_ROWS, separators=(",", ":")).encode("utf-8")
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


class FakeRawClient:
    def __init__(self, payload=RAW):
        self.payload = payload
        self.calls = []

    def get_klines_raw(self, symbol, interval, limit, end_time):
        self.calls.append((symbol, interval, limit, end_time))
        return self.payload


class FakeRawFundingClient:
    def __init__(self, payload=FUNDING_RAW):
        self.payload = payload
        self.calls = []

    def get_funding_rate_raw(self, symbol, limit):
        self.calls.append((symbol, limit))
        return self.payload


class FakeResponse:
    content = RAW

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, response=None):
        self.calls = []
        self.response = response or FakeResponse()

    def get(self, url, *, params, timeout):
        self.calls.append((url, params, timeout))
        return self.response


def adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def test_raw_rest_method_returns_exact_bytes_with_bounded_parameters():
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession()

    result = rest.get_klines_raw(
        "BTCUSDT",
        "1m",
        limit=1,
        end_time=1_754_909_999_999,
    )

    assert result == RAW
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/fapi/v1/klines",
            {
                "symbol": "BTCUSDT",
                "interval": "1m",
                "limit": 1,
                "endTime": 1_754_909_999_999,
            },
            10,
        )
    ]


def test_raw_funding_rest_method_returns_exact_two_row_response():
    response = FakeResponse()
    response.content = FUNDING_RAW
    rest = object.__new__(BinanceREST)
    rest.session = FakeSession(response)

    result = rest.get_funding_rate_raw("BTCUSDT", limit=2)

    assert result == FUNDING_RAW
    assert rest.session.calls == [
        (
            "https://fapi.binance.com/fapi/v1/fundingRate",
            {"symbol": "BTCUSDT", "limit": 2},
            10,
        )
    ]


def test_live_source_preserves_bytes_and_delegates_canonical_identity():
    client = FakeRawClient()
    source = BinanceLiveKlineShadowSource(client, adapter(), clock=lambda: NOW)

    prepared = source.prepare_kline(symbol="BTCUSDT", interval="1m")

    assert client.calls == [("BTCUSDT", "1m", 1, None)]
    assert prepared.observation.raw_payload == RAW
    assert prepared.observation.received_at == NOW
    assert prepared.observation.source == BINANCE_KLINE_SOURCE
    assert prepared.observation.instrument == BTC
    assert prepared.observation.raw_record_id.endswith(
        f"btcusdt:1m:{ROW[0]}"
    )
    assert prepared.observation.coverage_inputs[0].observed is True


@pytest.mark.parametrize("end_time", (True, -1, 1.5, "1"))
def test_live_source_rejects_invalid_end_time_before_transport(end_time):
    client = FakeRawClient()
    source = BinanceLiveKlineShadowSource(client, adapter(), clock=lambda: NOW)

    with pytest.raises(ValueError, match="end_time"):
        source.prepare_kline(
            symbol="BTCUSDT",
            interval="1m",
            end_time=end_time,
        )

    assert client.calls == []


def test_live_source_requires_raw_bytes():
    source = BinanceLiveKlineShadowSource(
        FakeRawClient(payload=[ROW]),
        adapter(),
        clock=lambda: NOW,
    )

    with pytest.raises(TypeError, match="return bytes"):
        source.prepare_kline(symbol="BTCUSDT", interval="1m")


def test_live_funding_source_is_bounded_and_preserves_metadata_declaration():
    client = FakeRawFundingClient()
    source = BinanceLiveFundingShadowSource(
        client,
        adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: NOW,
    )

    prepared = source.prepare_funding_rate(symbol="BTCUSDT")

    assert client.calls == [("BTCUSDT", 2)]
    assert prepared.observation.raw_payload == FUNDING_RAW
    assert prepared.observation.source == BINANCE_FUNDING_SOURCE
    assert prepared.observation.received_at == NOW
    assert prepared.observation.instrument == BTC
