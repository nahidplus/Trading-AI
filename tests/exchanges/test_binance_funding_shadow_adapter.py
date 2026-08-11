import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from backend.domain.capability import SupportState
from backend.domain.coverage import CoverageInput, SourceHealthState
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_FUNDING_SOURCE,
    BTCUSDT_FUNDING_INTERVAL,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
)


PREVIOUS_MS = 1_754_908_800_006
LATEST_MS = 1_754_937_600_000
RECEIVED_AT = datetime.fromtimestamp(
    (LATEST_MS + 1_000) / 1000,
    tz=timezone.utc,
)
ROWS = [
    {
        "symbol": "BTCUSDT",
        "fundingTime": PREVIOUS_MS,
        "fundingRate": "0.00005000",
        "markPrice": "60000.10000000",
    },
    {
        "symbol": "BTCUSDT",
        "fundingTime": LATEST_MS,
        "fundingRate": "-0.00010000",
        "markPrice": "60100.20000000",
        "rateType": "FUNDING_RATE",
    },
]
RAW = json.dumps(ROWS, separators=(",", ":")).encode("utf-8")
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


def adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def coverage():
    return (
        CoverageInput(
            BINANCE_FUNDING_SOURCE,
            SupportState.SUPPORTED,
            SourceHealthState.HEALTHY,
            True,
        ),
    )


def prepare(payload=RAW):
    return adapter().prepare_funding_rate(
        payload,
        symbol="BTCUSDT",
        interval=BTCUSDT_FUNDING_INTERVAL,
        received_at=RECEIVED_AT,
        coverage_inputs=coverage(),
    )


def test_funding_observation_preserves_exact_bytes_and_source_identity():
    prepared = prepare()
    observation = prepared.observation

    assert observation.raw_payload == RAW
    assert observation.raw_record_id.endswith(f"btcusdt:{LATEST_MS}")
    assert observation.source == BINANCE_FUNDING_SOURCE
    assert observation.instrument == BTC
    assert observation.source_event_time == datetime.fromtimestamp(
        LATEST_MS / 1000,
        tz=timezone.utc,
    )
    assert observation.source_available_at == RECEIVED_AT
    assert observation.received_at == RECEIVED_AT


def test_funding_normalization_uses_declared_native_interval_and_exact_math():
    prepared = prepare()
    evidence = prepared.normalizer.normalize(prepared.observation).evidence
    value = evidence.value
    funding = value["funding"]

    assert value["metric"] == "funding_rate"
    assert value["instrument"] == BTC.to_dict()
    assert value["observed_interval_milliseconds"] == 28_799_994
    assert value["interval_declaration"] == BTCUSDT_FUNDING_INTERVAL.to_dict()
    assert funding["native_interval_seconds"] == 28_800
    assert Decimal(funding["native_rate"]["value"]) == Decimal("-0.0001")
    assert Decimal(funding["hourly"]["value"]) == Decimal("-0.0000125")
    assert Decimal(funding["eight_hour"]["value"]) == Decimal("-0.0001")
    assert Decimal(funding["annualized"]["value"]) == Decimal("-0.1095")
    assert evidence.event_time == datetime.fromtimestamp(
        LATEST_MS / 1000,
        tz=timezone.utc,
    )
    assert evidence.available_at == RECEIVED_AT
    assert evidence.received_at == RECEIVED_AT
    assert value["mark_price"]["unit"]["kind"] == "price"


def test_history_spacing_must_match_authoritative_interval_within_tolerance():
    rows = json.loads(RAW)
    rows[0]["fundingTime"] = LATEST_MS - 14_400_000

    with pytest.raises(BinanceShadowAdapterError) as captured:
        prepare(json.dumps(rows, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_INTERVAL


def test_funding_history_requires_two_ascending_rows_for_interval_check():
    for payload in (
        json.dumps([ROWS[-1]], separators=(",", ":")).encode("utf-8"),
        json.dumps(list(reversed(ROWS)), separators=(",", ":")).encode("utf-8"),
    ):
        with pytest.raises(BinanceShadowAdapterError):
            prepare(payload)


def test_funding_symbol_must_match_explicit_instrument():
    rows = json.loads(RAW)
    rows[-1]["symbol"] = "ETHUSDT"

    with pytest.raises(BinanceShadowAdapterError) as captured:
        prepare(json.dumps(rows, separators=(",", ":")).encode("utf-8"))

    assert captured.value.code is BinanceShadowErrorCode.INVALID_IDENTITY
