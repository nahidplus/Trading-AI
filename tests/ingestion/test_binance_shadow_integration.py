import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.cache import (
    InvalidationMode,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStatePolicy,
    RuntimeStateStatus,
    assess_runtime_state,
    rebuild_runtime_state,
)
from backend.data.processor import klines_to_dataframe
from backend.domain import (
    CoverageInput,
    DataQualityGate,
    DataQualityPolicy,
    InstrumentIdentity,
    MarketType,
    SourceHealthState,
    SupportState,
    TelemetryHealthPolicy,
    TemporalIntegrityPolicy,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_KLINE_SOURCE,
    BINANCE_TICKER_SOURCE,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion import (
    NormalizedRuntimeProjectionSource,
    ShadowIngestionPipeline,
    ShadowPipelineStatus,
    canonical_runtime_value,
)
from backend.storage import AppendResult, SQLitePhase0Store, StorageConflictError


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
TICKER_BYTES = json.dumps(
    {
        "symbol": "BTCUSDT",
        "priceChange": "100.00",
        "priceChangePercent": "0.1667",
        "weightedAvgPrice": "60050.00",
        "lastPrice": "60100.00",
        "lastQty": "0.010",
        "openPrice": "60000.00",
        "highPrice": "60500.00",
        "lowPrice": "59500.00",
        "volume": "1000.00",
        "quoteVolume": "60000000.00",
        "openTime": NOW_MS - 86_400_000,
        "closeTime": NOW_MS,
        "firstId": 1,
        "lastId": 10,
        "count": 10,
    },
    separators=(",", ":"),
).encode("utf-8")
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
FINAL_KLINE_BYTES = json.dumps(
    [FINAL_KLINE_ROW],
    separators=(",", ":"),
).encode("utf-8")
RUNTIME_POLICY = RuntimeStatePolicy(
    RuntimeStateFamily.NORMALIZED_SNAPSHOT,
    timedelta(seconds=30),
    timedelta(seconds=10),
    "shadow-binance-adapter",
    ("shadow-tests",),
    InvalidationMode.REBUILD,
    "durable normalized Binance evidence",
)


class RuntimeStore:
    def __init__(self):
        self.entries = {}

    def put(self, entry):
        self.entries[entry.key] = entry

    def read(self, key, as_of):
        return assess_runtime_state(self.entries.get(key), as_of)

    def invalidate(self, key):
        self.entries.pop(key, None)


class TelemetrySink:
    def __init__(self):
        self.records = []

    def record(self, telemetry):
        self.records.append(telemetry)


def runtime_key(record):
    value = record.evidence.value
    symbol = value["instrument"]["venue_symbol"].casefold()
    identity = ["binance", symbol, value["metric"]]
    if "interval" in value:
        identity.append(value["interval"])
    return RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        tuple(identity),
    )


def coverage(source):
    return (
        CoverageInput(
            source,
            SupportState.SUPPORTED,
            SourceHealthState.HEALTHY,
            True,
        ),
    )


def build_pipeline(tmp_path, prepared, runtime=None):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    runtime = runtime or RuntimeStore()
    sink = TelemetrySink()
    adapter = BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )
    pipeline = ShadowIngestionPipeline(
        raw_repository=store.raw,
        normalized_repository=store.normalized,
        normalizer=prepared.normalizer,
        capability_registry=adapter.registry,
        temporal_policy=TemporalIntegrityPolicy(
            timedelta(seconds=1),
            timedelta(seconds=5),
            timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(
            DataQualityPolicy(1_000, 0.8, 0.8)
        ),
        telemetry_policy=TelemetryHealthPolicy(
            1_000,
            5_000,
            0,
            0,
            0,
            0.8,
        ),
        telemetry_sink=sink,
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=runtime_key,
    )
    return pipeline, store, runtime, sink


def adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def prepare_ticker():
    return adapter().prepare_ticker_24hr(
        TICKER_BYTES,
        received_at=NOW,
        source_observation_id="capture-001",
        coverage_inputs=coverage(BINANCE_TICKER_SOURCE),
    )


def prepare_final_kline(received_at=NOW, as_of=NOW):
    return adapter().prepare_kline(
        FINAL_KLINE_BYTES,
        symbol="BTCUSDT",
        interval="1h",
        received_at=received_at,
        as_of=as_of,
        coverage_inputs=coverage(BINANCE_KLINE_SOURCE),
    )


def test_ticker_end_to_end_publish_lineage_and_durable_rebuild(tmp_path):
    prepared = prepare_ticker()
    pipeline, store, runtime, _ = build_pipeline(tmp_path, prepared)
    result = pipeline.ingest(prepared.observation, as_of=NOW)

    assert result.status is ShadowPipelineStatus.PUBLISHED
    assert result.capability_state is SupportState.SUPPORTED
    raw = store.raw.get(result.raw_reference)
    normalized = store.normalized.get(result.normalized_reference)
    assert raw.payload == TICKER_BYTES
    assert store.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
    assert runtime.read(result.runtime_key, NOW).value == canonical_runtime_value(
        normalized
    )

    runtime.invalidate(result.runtime_key)
    replacement = RuntimeStore()
    assert (
        replacement.read(result.runtime_key, NOW).status
        is RuntimeStateStatus.UNAVAILABLE
    )
    reopened = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    source = NormalizedRuntimeProjectionSource(
        reopened.normalized,
        runtime_policy=RUNTIME_POLICY,
        key_factory=runtime_key,
        is_publishable=lambda record, as_of: (
            record.evidence.available_at <= as_of
            and record.evidence.quality_score >= 0.8
            and record.evidence.value.get("is_final", True)
        ),
    )
    assert rebuild_runtime_state(replacement, source, NOW) == 1
    assert replacement.read(result.runtime_key, NOW).value == canonical_runtime_value(
        normalized
    )


def test_final_kline_pre_availability_rejects_then_exact_boundary_publishes(
    tmp_path,
):
    prepared = prepare_final_kline()
    pipeline, store, runtime, _ = build_pipeline(tmp_path, prepared)

    before = pipeline.ingest(
        prepared.observation,
        as_of=NOW - timedelta(microseconds=1),
    )
    assert before.status is ShadowPipelineStatus.TEMPORAL_REJECTED
    assert store.raw.get(before.raw_reference).payload == FINAL_KLINE_BYTES
    assert store.normalized.get(before.normalized_reference) is None
    assert runtime.entries == {}

    boundary = pipeline.ingest(prepared.observation, as_of=NOW)
    assert boundary.status is ShadowPipelineStatus.PUBLISHED
    normalized = store.normalized.get(boundary.normalized_reference)
    assert normalized.evidence.available_at == NOW
    assert normalized.evidence.value["is_final"] is True
    assert store.lineage.traverse_backwards(normalized.reference)[-1].reference == (
        boundary.raw_reference
    )
    assert runtime.read(boundary.runtime_key, NOW).status is RuntimeStateStatus.FRESH


def test_open_kline_is_durable_audit_but_quality_suppressed_from_runtime(tmp_path):
    row = list(FINAL_KLINE_ROW)
    row[0] = NOW_MS
    row[6] = NOW_MS + 3_600_000 - 1
    payload = json.dumps([row], separators=(",", ":")).encode("utf-8")
    prepared = adapter().prepare_kline(
        payload,
        symbol="BTCUSDT",
        interval="1h",
        received_at=NOW,
        as_of=NOW,
        coverage_inputs=coverage(BINANCE_KLINE_SOURCE),
    )
    pipeline, store, runtime, _ = build_pipeline(tmp_path, prepared)
    result = pipeline.ingest(prepared.observation, as_of=NOW)

    assert result.status is ShadowPipelineStatus.QUALITY_SUPPRESSED
    assert store.raw.get(result.raw_reference).payload == payload
    normalized = store.normalized.get(result.normalized_reference)
    assert normalized.evidence.value["is_final"] is False
    assert normalized.evidence.quality_score == 0.0
    assert runtime.entries == {}


def test_ticker_and_kline_exact_replay_are_idempotent(tmp_path):
    for suffix, prepared in (
        ("ticker", prepare_ticker()),
        ("kline", prepare_final_kline()),
    ):
        scoped = tmp_path / suffix
        scoped.mkdir()
        pipeline, _, runtime, _ = build_pipeline(scoped, prepared)
        first = pipeline.ingest(prepared.observation, as_of=NOW)
        replay = pipeline.ingest(prepared.observation, as_of=NOW)
        assert first.raw_append_result is AppendResult.INSERTED
        assert first.normalized_append_result is AppendResult.INSERTED
        assert replay.raw_append_result is AppendResult.ALREADY_PRESENT
        assert replay.normalized_append_result is AppendResult.ALREADY_PRESENT
        assert runtime.entries[first.runtime_key].value == runtime.entries[
            replay.runtime_key
        ].value


def test_same_ticker_identity_changed_raw_fact_conflicts_without_overwrite(tmp_path):
    original = prepare_ticker()
    pipeline, store, runtime, _ = build_pipeline(tmp_path, original)
    first = pipeline.ingest(original.observation, as_of=NOW)
    original_runtime = runtime.entries[first.runtime_key]
    changed_bytes = TICKER_BYTES.replace(b'"60100.00"', b'"60200.00"')
    changed = adapter().prepare_ticker_24hr(
        changed_bytes,
        received_at=NOW,
        source_observation_id="capture-001",
        coverage_inputs=coverage(BINANCE_TICKER_SOURCE),
    )
    changed_pipeline, _, _, _ = build_pipeline(tmp_path, changed, runtime)

    with pytest.raises(StorageConflictError):
        changed_pipeline.ingest(changed.observation, as_of=NOW)
    assert store.raw.get(first.raw_reference).payload == TICKER_BYTES
    assert runtime.entries[first.runtime_key] == original_runtime


def test_unsupported_adapter_metric_is_rejected_before_pipeline_or_raw(tmp_path):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    with pytest.raises(BinanceShadowAdapterError):
        adapter().require_supported_metric("open_interest")
    assert store.raw.list_records() == ()
    assert store.normalized.list_records() == ()


def test_kline_numeric_meaning_matches_legacy_processor_without_float_authority():
    frame = klines_to_dataframe([FINAL_KLINE_ROW])
    prepared = prepare_final_kline()
    canonical = prepared.normalizer.normalize(prepared.observation).evidence.value
    row = frame.iloc[0]

    for field_name in ("open", "high", "low", "close"):
        assert Decimal(str(row[field_name])) == Decimal(
            canonical[field_name]["value"]
        )
    assert Decimal(str(row["volume"])) == Decimal(
        canonical["base_volume"]["value"]
    )
    assert int(row["open_time"]) == FINAL_KLINE_ROW[0]
