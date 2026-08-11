"""Explicit opt-in acceptance test for one bounded Binance public REST path."""

import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from backend.cache import (
    InvalidationMode,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStatePolicy,
    RuntimeStateStatus,
    assess_runtime_state,
)
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.lineage import LineageReference, RecordKind
from backend.domain.observability import TelemetryHealthPolicy
from backend.domain.quality import (
    DataQualityGate,
    DataQualityPolicy,
    QualityDisposition,
    QualityIssueCode,
)
from backend.domain.temporal_policy import (
    TemporalDisposition,
    TemporalIntegrityPolicy,
)
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveKlineShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion import ShadowIngestionPipeline, ShadowPipelineStatus
from backend.storage import SQLitePhase0Store


RUN_LIVE = os.environ.get("TRADING_AI_RUN_BINANCE_LIVE_SHADOW") == "1"
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
RUNTIME_POLICY = RuntimeStatePolicy(
    family=RuntimeStateFamily.NORMALIZED_SNAPSHOT,
    ttl=timedelta(seconds=180),
    stale_after=timedelta(seconds=60),
    writer="live-shadow-acceptance",
    readers=("live-shadow-acceptance",),
    invalidation=InvalidationMode.REBUILD,
    recovery_source="temporary Phase-0 SQLite store",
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


class RawFirstNormalizer:
    """Assert the exact live response is durable before normalization runs."""

    def __init__(self, delegate, raw_repository, observation):
        self._delegate = delegate
        self._raw_repository = raw_repository
        self._observation = observation

    def normalize(self, observation):
        reference = LineageReference(
            RecordKind.RAW,
            self._observation.raw_record_id,
            self._observation.source_schema_version,
        )
        stored = self._raw_repository.get(reference)
        assert stored is not None
        assert stored.payload == self._observation.raw_payload
        return self._delegate.normalize(observation)


def runtime_key(record):
    value = record.evidence.value
    return RuntimeStateKey(
        RUNTIME_POLICY.family,
        (
            "binance",
            value["instrument"]["venue_symbol"].casefold(),
            value["metric"],
            value["interval"],
        ),
        namespace="trading-ai:live-shadow-test",
    )


def build_pipeline(store, prepared, runtime):
    return ShadowIngestionPipeline(
        raw_repository=store.raw,
        normalized_repository=store.normalized,
        normalizer=RawFirstNormalizer(
            prepared.normalizer,
            store.raw,
            prepared.observation,
        ),
        capability_registry=BinancePublicRestShadowAdapter(
            StaticBinanceInstrumentResolver((BTC,))
        ).registry,
        temporal_policy=TemporalIntegrityPolicy(
            max_future_event_skew=timedelta(seconds=1),
            max_ingestion_lag=timedelta(seconds=5),
            out_of_order_tolerance=timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(
            DataQualityPolicy(
                max_freshness_ms=120_000,
                min_quality_score=0.8,
                min_coverage_score=1.0,
            )
        ),
        telemetry_policy=TelemetryHealthPolicy(
            max_freshness_ms=120_000,
            max_ingestion_lag_ms=5_000,
            max_error_count=0,
            max_sequence_gap_count=0,
            max_quarantine_count=0,
            min_coverage_score=1.0,
        ),
        telemetry_sink=TelemetrySink(),
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=runtime_key,
    )


def parse_row(prepared):
    payload = json.loads(prepared.observation.raw_payload)
    assert isinstance(payload, list) and len(payload) == 1
    assert isinstance(payload[0], list) and len(payload[0]) == 12
    return payload[0]


@pytest.mark.skipif(
    not RUN_LIVE,
    reason="TRADING_AI_RUN_BINANCE_LIVE_SHADOW is not enabled",
)
def test_bounded_live_kline_raw_first_normalized_lineage_and_reopen(tmp_path):
    database_path = tmp_path / "live-shadow-phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    runtime = RuntimeStore()
    adapter = BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )
    source = BinanceLiveKlineShadowSource(
        BinanceREST(),
        adapter,
        clock=lambda: datetime.now(timezone.utc),
    )

    open_prepared = source.prepare_kline(symbol="BTCUSDT", interval="1m")
    open_row = parse_row(open_prepared)
    assert open_row[6] > int(
        open_prepared.observation.received_at.timestamp() * 1000
    )

    final_prepared = source.prepare_kline(
        symbol="BTCUSDT",
        interval="1m",
        end_time=open_row[0] - 1,
    )
    final_row = parse_row(final_prepared)
    assert final_row[6] < open_row[0]

    final_result = build_pipeline(store, final_prepared, runtime).ingest(
        final_prepared.observation,
        as_of=final_prepared.observation.received_at,
    )
    open_result = build_pipeline(store, open_prepared, runtime).ingest(
        open_prepared.observation,
        as_of=open_prepared.observation.received_at,
    )

    assert final_result.status is ShadowPipelineStatus.PUBLISHED
    assert final_result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert final_result.quality.disposition is QualityDisposition.ALLOW
    assert open_result.status is ShadowPipelineStatus.QUALITY_SUPPRESSED
    assert open_result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert open_result.quality.disposition is QualityDisposition.SUPPRESS
    assert QualityIssueCode.QUALITY_BELOW_MINIMUM in open_result.quality.issue_codes
    assert open_result.runtime_projection_attempted is False

    final_raw = store.raw.get(final_result.raw_reference)
    final_normalized = store.normalized.get(final_result.normalized_reference)
    open_raw = store.raw.get(open_result.raw_reference)
    open_normalized = store.normalized.get(open_result.normalized_reference)
    assert final_raw.payload == final_prepared.observation.raw_payload
    assert open_raw.payload == open_prepared.observation.raw_payload
    assert final_normalized.evidence.value["is_final"] is True
    assert open_normalized.evidence.value["is_final"] is False
    assert final_normalized.evidence.event_time == datetime.fromtimestamp(
        final_row[0] / 1000,
        tz=timezone.utc,
    )
    assert final_normalized.evidence.available_at >= datetime.fromtimestamp(
        final_row[6] / 1000,
        tz=timezone.utc,
    )
    assert final_normalized.evidence.received_at == (
        final_prepared.observation.received_at
    )
    assert final_normalized.evidence.value["instrument"] == BTC.to_dict()

    value = final_normalized.evidence.value
    assert value["open"]["unit"]["kind"] == "price"
    assert value["open"]["unit"]["base_asset"] == "BTC"
    assert value["open"]["unit"]["quote_asset"] == "USDT"
    assert value["base_volume"]["unit"]["kind"] == "base_asset_quantity"
    assert value["base_volume"]["unit"]["base_asset"] == "BTC"
    assert value["quote_volume"]["unit"]["kind"] == "quote_notional"
    assert value["quote_volume"]["unit"]["quote_asset"] == "USDT"

    assert store.lineage.traverse_backwards(final_normalized.reference) == (
        final_normalized.lineage,
        final_raw.lineage,
    )
    assert store.lineage.traverse_backwards(open_normalized.reference) == (
        open_normalized.lineage,
        open_raw.lineage,
    )
    assert runtime.read(
        final_result.runtime_key,
        final_prepared.observation.received_at,
    ).status is RuntimeStateStatus.FRESH
    assert len(runtime.entries) == 1

    reopened = SQLitePhase0Store(database_path)
    assert reopened.raw.get(final_result.raw_reference) == final_raw
    assert reopened.raw.get(open_result.raw_reference) == open_raw
    assert reopened.normalized.get(final_result.normalized_reference) == (
        final_normalized
    )
    assert reopened.normalized.get(open_result.normalized_reference) == (
        open_normalized
    )
    assert len(reopened.raw.list_records()) == 2
    assert len(reopened.normalized.list_records()) == 2
