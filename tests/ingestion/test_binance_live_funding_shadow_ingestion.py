"""Explicit opt-in acceptance test for Binance funding-rate shadow ingestion."""

import json
import os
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
)
from backend.domain.funding import FundingRateSet
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.lineage import LineageReference, RecordKind
from backend.domain.observability import TelemetryHealthPolicy
from backend.domain.quality import DataQualityGate, DataQualityPolicy, QualityDisposition
from backend.domain.temporal_policy import (
    TemporalDisposition,
    TemporalIntegrityPolicy,
)
from backend.domain.units import CanonicalQuantity, CanonicalUnit
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveFundingShadowSource,
)
from backend.exchanges.binance.rest import BinanceREST
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BTCUSDT_FUNDING_INTERVAL,
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion import ShadowIngestionPipeline, ShadowPipelineStatus
from backend.storage import SQLitePhase0Store


RUN_LIVE = os.environ.get("TRADING_AI_RUN_BINANCE_LIVE_FUNDING") == "1"
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
RUNTIME_POLICY = RuntimeStatePolicy(
    RuntimeStateFamily.NORMALIZED_SNAPSHOT,
    timedelta(seconds=180),
    timedelta(seconds=60),
    "live-funding-shadow-acceptance",
    ("live-funding-shadow-acceptance",),
    InvalidationMode.REBUILD,
    "temporary Phase-0 SQLite store",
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
    def record(self, telemetry):
        return None


class RawFirstNormalizer:
    def __init__(self, delegate, repository, observation):
        self._delegate = delegate
        self._repository = repository
        self._observation = observation

    def normalize(self, observation):
        reference = LineageReference(
            RecordKind.RAW,
            self._observation.raw_record_id,
            self._observation.source_schema_version,
        )
        stored = self._repository.get(reference)
        assert stored is not None
        assert stored.payload == self._observation.raw_payload
        return self._delegate.normalize(observation)


def runtime_key(record):
    value = record.evidence.value
    return RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        (
            "binance",
            "btcusdt",
            "funding-rate",
            str(value["funding"]["native_interval_seconds"]),
        ),
        namespace="trading-ai:live-funding-shadow-test",
    )


def build_pipeline(store, prepared, runtime):
    adapter = BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )
    return ShadowIngestionPipeline(
        raw_repository=store.raw,
        normalized_repository=store.normalized,
        normalizer=RawFirstNormalizer(
            prepared.normalizer,
            store.raw,
            prepared.observation,
        ),
        capability_registry=adapter.registry,
        temporal_policy=TemporalIntegrityPolicy(
            timedelta(seconds=1),
            timedelta(seconds=5),
            timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(
            DataQualityPolicy(32_400_000, 0.8, 1.0)
        ),
        telemetry_policy=TelemetryHealthPolicy(
            32_400_000,
            5_000,
            0,
            0,
            0,
            1.0,
        ),
        telemetry_sink=TelemetrySink(),
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=runtime_key,
    )


@pytest.mark.skipif(
    not RUN_LIVE,
    reason="TRADING_AI_RUN_BINANCE_LIVE_FUNDING is not enabled",
)
def test_live_funding_raw_first_normalized_lineage_and_reopen(tmp_path):
    database_path = tmp_path / "live-funding-phase0.sqlite3"
    store = SQLitePhase0Store(database_path)
    runtime = RuntimeStore()
    adapter = BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )
    source = BinanceLiveFundingShadowSource(
        BinanceREST(),
        adapter,
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: datetime.now(timezone.utc),
    )
    prepared = source.prepare_funding_rate(symbol="BTCUSDT")
    rows = json.loads(prepared.observation.raw_payload)
    assert len(rows) == 2
    assert rows[0]["fundingTime"] < rows[1]["fundingTime"]

    result = build_pipeline(store, prepared, runtime).ingest(
        prepared.observation,
        as_of=prepared.observation.received_at,
    )

    assert result.status is ShadowPipelineStatus.PUBLISHED
    assert result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert result.quality.disposition is QualityDisposition.ALLOW
    raw = store.raw.get(result.raw_reference)
    normalized = store.normalized.get(result.normalized_reference)
    assert raw.payload == prepared.observation.raw_payload
    assert normalized.evidence.event_time == datetime.fromtimestamp(
        rows[-1]["fundingTime"] / 1000,
        tz=timezone.utc,
    )
    assert normalized.evidence.available_at == prepared.observation.received_at
    assert normalized.evidence.received_at == prepared.observation.received_at
    assert normalized.evidence.value["instrument"] == BTC.to_dict()

    expected = FundingRateSet.from_native(
        CanonicalQuantity(
            Decimal(rows[-1]["fundingRate"]),
            CanonicalUnit.rate(28_800),
        ),
        native_interval_seconds=28_800,
    )
    assert normalized.evidence.value["funding"] == expected.to_dict()
    assert normalized.evidence.value["interval_declaration"] == (
        BTCUSDT_FUNDING_INTERVAL.to_dict()
    )
    assert store.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
    assert runtime.read(
        result.runtime_key,
        prepared.observation.received_at,
    ).status is RuntimeStateStatus.FRESH

    reopened = SQLitePhase0Store(database_path)
    assert reopened.raw.get(result.raw_reference) == raw
    assert reopened.normalized.get(result.normalized_reference) == normalized
    assert reopened.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
