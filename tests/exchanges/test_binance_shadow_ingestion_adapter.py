import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backend.domain import (
    CoverageInput,
    EvidenceStatus,
    InstrumentIdentity,
    MarketType,
    SourceHealthState,
    SupportState,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_KLINE_NORMALIZER_NAME,
    BINANCE_SHADOW_NORMALIZER_VERSION,
    BINANCE_TICKER_NORMALIZER_NAME,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    StaticBinanceInstrumentResolver,
    binance_millis_to_utc,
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
TICKER_BYTES = (
    b'{ "symbol":"BTCUSDT", "priceChange":"-125.50", '
    b'"priceChangePercent":"-0.2083", "weightedAvgPrice":"60100.125", '
    b'"lastPrice":"60000.25", "lastQty":"0.010", '
    b'"openPrice":"60125.75", "highPrice":"61000.00", '
    b'"lowPrice":"59000.50", "volume":"1234.500", '
    b'"quoteVolume":"74100000.25", "openTime":1786363200000, '
    b'"closeTime":1786449600000, "firstId":100, "lastId":200, '
    b'"count":101 }'
)
FINAL_KLINE_ROW = [
    NOW_MS - 3_600_000,
    "60000.10",
    "60500.20",
    "59900.30",
    "60300.40",
    "12.500",
    NOW_MS - 1,
    "753000.50",
    321,
    "6.250",
    "376500.25",
    "0",
]


def raw_kline(row=FINAL_KLINE_ROW):
    return json.dumps([row], separators=(",", ":")).encode("utf-8")


def coverage(source):
    return (
        CoverageInput(
            source=source,
            support_state=SupportState.SUPPORTED,
            health=SourceHealthState.HEALTHY,
            observed=True,
        ),
    )


@pytest.fixture
def adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def test_import_is_transport_and_filesystem_side_effect_free(tmp_path):
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; "
        "import backend.exchanges.binance.shadow_ingestion_adapter; "
        "blocked=('requests','backend.exchanges.binance.client',"
        "'backend.exchanges.binance.rest'); "
        "print(any(name in sys.modules for name in blocked))"
    )
    result = subprocess.run(
        [sys.executable, "-c", command],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"
    assert list(tmp_path.iterdir()) == []


def test_supported_metric_scope_matches_current_registry(adapter):
    assert adapter.require_supported_metric("ticker_24hr").metric == "ticker_24hr"
    assert adapter.require_supported_metric("klines").metric == "klines"
    assert adapter.require_supported_metric("funding_rate").metric == "funding_rate"
    for metric in (
        "open_interest",
        "liquidations",
        "order_book",
        "websocket_market_data",
    ):
        with pytest.raises(BinanceShadowAdapterError) as captured:
            adapter.require_supported_metric(metric)
        assert captured.value.code is BinanceShadowErrorCode.UNSUPPORTED_METRIC


def test_ticker_observation_preserves_bytes_identity_and_explicit_instrument(adapter):
    prepared = adapter.prepare_ticker_24hr(
        TICKER_BYTES,
        received_at=NOW,
        source_observation_id="capture-001",
        coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
    )
    replay = adapter.prepare_ticker_24hr(
        TICKER_BYTES,
        received_at=NOW,
        source_observation_id="capture-001",
        coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
    )

    assert prepared.observation == replay.observation
    assert prepared.normalizer.normalize(prepared.observation) == (
        replay.normalizer.normalize(replay.observation)
    )
    assert prepared.observation.raw_payload == TICKER_BYTES
    assert prepared.observation.instrument == BTC
    assert prepared.observation.instrument.base_asset == "BTC"
    assert prepared.observation.instrument.quote_asset == "USDT"
    assert prepared.observation.instrument.market_type is MarketType.PERPETUAL
    assert prepared.observation.raw_record_id.endswith("btcusdt:capture-001")
    assert prepared.observation.received_at == NOW


def test_ticker_normalization_has_exact_units_percentage_and_temporal_rule(adapter):
    prepared = adapter.prepare_ticker_24hr(
        TICKER_BYTES,
        received_at=NOW,
        source_observation_id="capture-001",
        coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
    )
    result = prepared.normalizer.normalize(prepared.observation)
    value = result.evidence.value

    assert value["window_semantics"] == "rolling-24-hour"
    assert value["last_price"]["value"] == "60000.25"
    assert value["last_price"]["unit"]["kind"] == "price"
    assert value["price_change"]["value"] == "-125.5"
    assert value["price_change_percent"]["value"] == "-0.2083"
    assert value["price_change_percent"]["unit"]["kind"] == "percentage"
    assert value["base_volume"]["value"] == "1234.5"
    assert value["base_volume"]["unit"]["kind"] == "base_asset_quantity"
    assert value["quote_volume"]["value"] == "74100000.25"
    assert value["quote_volume"]["unit"]["kind"] == "quote_notional"
    assert result.evidence.event_time == NOW
    assert result.evidence.available_at == NOW
    assert result.evidence.received_at == NOW
    assert result.transformation_name == BINANCE_TICKER_NORMALIZER_NAME
    assert result.transformation_version == BINANCE_SHADOW_NORMALIZER_VERSION
    assert result.normalized_record_id.startswith("normalized:raw:binance")
    assert result.evidence.to_json() == prepared.normalizer.normalize(
        prepared.observation
    ).evidence.to_json()


@pytest.mark.parametrize(
    ("payload", "code"),
    (
        (b"{", BinanceShadowErrorCode.MALFORMED_JSON),
        (b"[]", BinanceShadowErrorCode.INVALID_STRUCTURE),
        (b'{"symbol":"BTCUSDT"}', BinanceShadowErrorCode.INVALID_STRUCTURE),
        (
            TICKER_BYTES.replace(b'"60000.25"', b'"NaN"'),
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
        (
            TICKER_BYTES.replace(b'"60000.25"', b"NaN"),
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
    ),
)
def test_ticker_validation_errors_precede_observation(adapter, payload, code):
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter.prepare_ticker_24hr(
            payload,
            received_at=NOW,
            source_observation_id="capture-001",
            coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
        )
    assert captured.value.code is code


def test_explicit_timestamp_and_symbol_resolution_guards(adapter):
    with pytest.raises(ValueError, match="timezone-aware"):
        adapter.prepare_ticker_24hr(
            TICKER_BYTES,
            received_at=NOW.replace(tzinfo=None),
            source_observation_id="capture-001",
            coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
        )
    unknown = TICKER_BYTES.replace(b"BTCUSDT", b"NOTUSDT")
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter.prepare_ticker_24hr(
            unknown,
            received_at=NOW,
            source_observation_id="capture-001",
            coverage_inputs=coverage("binance:fapi:v1:ticker_24hr"),
        )
    assert captured.value.code is BinanceShadowErrorCode.UNKNOWN_SYMBOL
    assert StaticBinanceInstrumentResolver((BTC,)).resolve(
        "ETHUSDT",
        MarketType.PERPETUAL,
    ) is None


def test_final_kline_normalization_is_exact_complete_and_knowledge_safe(adapter):
    payload = raw_kline()
    prepared = adapter.prepare_kline(
        payload,
        symbol="BTCUSDT",
        interval="1h",
        received_at=NOW,
        as_of=NOW,
        coverage_inputs=coverage("binance:fapi:v1:klines"),
    )
    result = prepared.normalizer.normalize(prepared.observation)
    value = result.evidence.value

    assert prepared.observation.raw_payload == payload
    assert prepared.observation.raw_record_id.endswith(
        f"btcusdt:1h:{FINAL_KLINE_ROW[0]}"
    )
    assert value["is_final"] is True
    assert value["open"]["value"] == "60000.1"
    assert value["high"]["value"] == "60500.2"
    assert value["low"]["value"] == "59900.3"
    assert value["close"]["value"] == "60300.4"
    assert value["base_volume"]["value"] == "12.5"
    assert value["quote_volume"]["value"] == "753000.5"
    assert value["taker_buy_base_volume"]["value"] == "6.25"
    assert value["taker_buy_quote_volume"]["value"] == "376500.25"
    assert value["trade_count"]["value"] == "321"
    assert result.evidence.event_time == datetime.fromtimestamp(
        FINAL_KLINE_ROW[0] / 1000,
        tz=timezone.utc,
    )
    assert result.evidence.available_at == NOW
    assert result.transformation_name == BINANCE_KLINE_NORMALIZER_NAME
    assert result.transformation_version == BINANCE_SHADOW_NORMALIZER_VERSION


def test_final_kline_available_at_is_never_backdated_before_close_or_receipt(adapter):
    received_before_close = NOW - timedelta(seconds=1)
    prepared = adapter.prepare_kline(
        raw_kline(),
        symbol="BTCUSDT",
        interval="1h",
        received_at=received_before_close,
        as_of=NOW,
        coverage_inputs=coverage("binance:fapi:v1:klines"),
    )
    result = prepared.normalizer.normalize(prepared.observation)
    close_time = binance_millis_to_utc(FINAL_KLINE_ROW[6], "close_time")
    assert result.evidence.available_at == close_time
    assert result.evidence.available_at > received_before_close


def test_open_kline_is_explicit_acquisition_safe_and_not_runtime_healthy(adapter):
    open_row = list(FINAL_KLINE_ROW)
    open_row[0] = NOW_MS
    open_row[6] = NOW_MS + 3_600_000 - 1
    prepared = adapter.prepare_kline(
        raw_kline(open_row),
        symbol="BTCUSDT",
        interval="1h",
        received_at=NOW,
        as_of=NOW,
        coverage_inputs=coverage("binance:fapi:v1:klines"),
    )
    first = prepared.normalizer.normalize(prepared.observation)
    replay = prepared.normalizer.normalize(prepared.observation)

    assert first == replay
    assert first.evidence.value["is_final"] is False
    assert first.evidence.available_at == NOW
    assert first.evidence.quality_score == 0.0
    assert first.evidence.status is EvidenceStatus.FRESH


@pytest.mark.parametrize(
    ("row", "code"),
    (
        ([1, 2], BinanceShadowErrorCode.INVALID_STRUCTURE),
        (
            [True, *FINAL_KLINE_ROW[1:]],
            BinanceShadowErrorCode.INVALID_TIMESTAMP,
        ),
        (
            [FINAL_KLINE_ROW[0], "bad", *FINAL_KLINE_ROW[2:]],
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
        (
            [*FINAL_KLINE_ROW[:8], True, *FINAL_KLINE_ROW[9:]],
            BinanceShadowErrorCode.INVALID_NUMERIC,
        ),
    ),
)
def test_kline_validation_rejects_shape_timestamp_decimal_and_count(
    adapter,
    row,
    code,
):
    with pytest.raises(BinanceShadowAdapterError) as captured:
        adapter.prepare_kline(
            raw_kline(row),
            symbol="BTCUSDT",
            interval="1h",
            received_at=NOW,
            as_of=NOW,
            coverage_inputs=coverage("binance:fapi:v1:klines"),
        )
    assert captured.value.code is code


def test_binance_milliseconds_are_strict_utc_integers():
    assert binance_millis_to_utc(NOW_MS, "timestamp") == NOW
    for invalid in (True, -1, "1786449600000", 1.5):
        with pytest.raises(BinanceShadowAdapterError) as captured:
            binance_millis_to_utc(invalid, "timestamp")
        assert captured.value.code is BinanceShadowErrorCode.INVALID_TIMESTAMP
