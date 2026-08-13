"""Offline canonical end-to-end acceptance for Binance Mark Price."""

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
from backend.domain import (
    DataQualityGate,
    DataQualityPolicy,
    EvidenceEnvelope,
    EvidenceStatus,
    InstrumentIdentity,
    MarketType,
    QualityDisposition,
    SourceHealthState,
    SupportState,
    TelemetryHealthPolicy,
    TemporalDisposition,
    TemporalIntegrityPolicy,
)
from backend.domain.lineage import LineageReference, RecordKind
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveMarkPriceShadowSource,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_MARK_PRICE_SOURCE,
    BTCUSDT_FUNDING_INTERVAL,
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion import (
    NormalizationError,
    ShadowIngestionPipeline,
    ShadowPipelineStatus,
)
from backend.storage import AppendResult, SQLitePhase0Store


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
MARK_PRICE_BYTES = (
    b'{"symbol":"BTCUSDT","markPrice":"61234.50000000",'
    b'"indexPrice":"61230.25000000",'
    b'"estimatedSettlePrice":"61235.00000000",'
    b'"lastFundingRate":"0.00010000",'
    b'"nextFundingTime":1786478400000,'
    b'"time":1786449600000}'
)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
RUNTIME_POLICY = RuntimeStatePolicy(
    family=RuntimeStateFamily.NORMALIZED_SNAPSHOT,
    ttl=timedelta(seconds=30),
    stale_after=timedelta(seconds=10),
    writer="mark-price-shadow-acceptance",
    readers=("mark-price-shadow-acceptance",),
    invalidation=InvalidationMode.REBUILD,
    recovery_source="durable normalized Mark Price evidence",
)


class FakeRawMarkPriceClient:
    def __init__(self, payload=MARK_PRICE_BYTES):
        self.payload = payload
        self.calls = []

    def get_premium_index_raw(self, symbol):
        self.calls.append(symbol)
        return self.payload


class RecordingRuntimeStore:
    def __init__(self, events):
        self.entries = {}
        self.events = events

    def put(self, entry):
        self.events.append("runtime")
        self.entries[entry.key] = entry

    def read(self, key, as_of):
        return assess_runtime_state(self.entries.get(key), as_of)

    def invalidate(self, key):
        self.entries.pop(key, None)


class RecordingTelemetrySink:
    def __init__(self):
        self.records = []

    def record(self, telemetry):
        self.records.append(telemetry)


class RecordingRawRepository:
    def __init__(self, repository, events):
        self.repository = repository
        self.events = events

    def append(self, record):
        result = self.repository.append(record)
        self.events.append("raw")
        return result

    def get(self, reference):
        return self.repository.get(reference)

    def list_records(self):
        return self.repository.list_records()


class RecordingNormalizedRepository:
    def __init__(self, repository, events):
        self.repository = repository
        self.events = events

    def append(self, record):
        result = self.repository.append(record)
        self.events.append("normalized")
        return result

    def get(self, reference):
        return self.repository.get(reference)

    def list_records(self):
        return self.repository.list_records()

    def list_as_of(self, as_of):
        return self.repository.list_as_of(as_of)


class RawFirstNormalizer:
    """Prove the pipeline persisted exact RAW bytes before normalization."""

    def __init__(self, delegate, raw_repository, observation, events):
        self.delegate = delegate
        self.raw_repository = raw_repository
        self.observation = observation
        self.events = events

    def normalize(self, observation):
        reference = LineageReference(
            RecordKind.RAW,
            self.observation.raw_record_id,
            self.observation.source_schema_version,
        )
        stored = self.raw_repository.get(reference)
        assert stored is not None
        assert stored.payload == self.observation.raw_payload
        self.events.append("normalize")
        return self.delegate.normalize(observation)


class FailingAfterRawNormalizer:
    def __init__(self, raw_repository, observation):
        self.raw_repository = raw_repository
        self.observation = observation

    def normalize(self, observation):
        reference = LineageReference(
            RecordKind.RAW,
            self.observation.raw_record_id,
            self.observation.source_schema_version,
        )
        assert self.raw_repository.get(reference).payload == (
            self.observation.raw_payload
        )
        raise NormalizationError("mark-price-normalization-failed")


def _adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def _prepared(payload=MARK_PRICE_BYTES):
    source = BinanceLiveMarkPriceShadowSource(
        FakeRawMarkPriceClient(payload),
        _adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: NOW,
    )
    return source.prepare_premium_index(symbol="BTCUSDT")


def _runtime_key(record):
    value = record.evidence.value
    return RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        (
            "binance",
            value["instrument"]["venue_symbol"].casefold(),
            value["metric"],
        ),
        namespace="trading-ai:mark-price-shadow-test",
    )


def _build_pipeline(tmp_path, prepared, *, events=None, normalizer=None):
    events = events if events is not None else []
    store = SQLitePhase0Store(tmp_path / "mark-price-phase0.sqlite3")
    runtime = RecordingRuntimeStore(events)
    telemetry = RecordingTelemetrySink()
    adapter = _adapter()
    raw_repository = RecordingRawRepository(store.raw, events)
    normalized_repository = RecordingNormalizedRepository(store.normalized, events)
    pipeline = ShadowIngestionPipeline(
        raw_repository=raw_repository,
        normalized_repository=normalized_repository,
        normalizer=normalizer or RawFirstNormalizer(
            prepared.normalizer,
            store.raw,
            prepared.observation,
            events,
        ),
        capability_registry=adapter.registry,
        temporal_policy=TemporalIntegrityPolicy(
            max_future_event_skew=timedelta(seconds=1),
            max_ingestion_lag=timedelta(seconds=5),
            out_of_order_tolerance=timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(
            DataQualityPolicy(
                max_freshness_ms=1_000,
                min_quality_score=0.8,
                min_coverage_score=1.0,
            )
        ),
        telemetry_policy=TelemetryHealthPolicy(
            max_freshness_ms=1_000,
            max_ingestion_lag_ms=5_000,
            max_error_count=0,
            max_sequence_gap_count=0,
            max_quarantine_count=0,
            min_coverage_score=1.0,
        ),
        telemetry_sink=telemetry,
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=_runtime_key,
    )
    return pipeline, store, runtime, telemetry


def test_mark_price_source_reaches_sqlite_raw_normalized_lineage_and_reopens(
    tmp_path,
):
    prepared = _prepared()
    events = []
    pipeline, store, runtime, telemetry = _build_pipeline(
        tmp_path,
        prepared,
        events=events,
    )

    result = pipeline.ingest(prepared.observation, as_of=NOW)

    assert result.status is ShadowPipelineStatus.PUBLISHED
    assert result.capability_state is SupportState.SUPPORTED
    assert result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert result.quality.disposition is QualityDisposition.ALLOW
    assert result.raw_append_result is AppendResult.INSERTED
    assert result.normalized_append_result is AppendResult.INSERTED
    assert events == ["raw", "normalize", "normalized", "runtime"]
    assert telemetry.records[-1].source == BINANCE_MARK_PRICE_SOURCE.casefold()

    raw = store.raw.get(result.raw_reference)
    normalized = store.normalized.get(result.normalized_reference)
    assert raw is not None
    assert normalized is not None
    assert raw.payload == MARK_PRICE_BYTES
    assert isinstance(normalized.evidence, EvidenceEnvelope)
    assert normalized.evidence.status is EvidenceStatus.FRESH
    assert normalized.evidence.event_time == NOW
    assert normalized.evidence.available_at == NOW
    assert normalized.evidence.received_at == NOW
    assert normalized.lineage.parents == (raw.reference,)
    assert store.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
    assert runtime.read(result.runtime_key, NOW).status is RuntimeStateStatus.FRESH

    value = normalized.evidence.value
    assert value["metric"] == "mark_price"
    assert value["instrument"] == BTC.to_dict()
    assert value["mark_price"]["value"] == "61234.5"
    assert value["index_price"]["value"] == "61230.25"
    assert value["estimated_settle_price"]["value"] == "61235"
    assert value["last_funding_rate"]["value"] == "0.0001"
    assert Decimal(value["mark_price"]["value"]) == Decimal("61234.50000000")
    assert Decimal(value["index_price"]["value"]) == Decimal("61230.25000000")
    assert value["mark_price"]["unit"]["kind"] == "price"
    assert value["index_price"]["unit"]["kind"] == "price"
    assert value["estimated_settle_price"]["unit"]["kind"] == "price"
    assert value["last_funding_rate"]["unit"]["kind"] == "rate"
    assert value["last_funding_rate"]["unit"]["rate_period_seconds"] == 28_800
    assert value["transaction_time"] == "2026-08-11T12:00:00.000000Z"
    assert value["next_funding_time"] == "2026-08-11T20:00:00.000000Z"
    assert "last_price" not in value
    assert "trade_price" not in value
    assert "spot_price" not in value
    assert "close" not in value

    reopened = SQLitePhase0Store(tmp_path / "mark-price-phase0.sqlite3")
    assert reopened.raw.get(result.raw_reference) == raw
    assert reopened.normalized.get(result.normalized_reference) == normalized
    assert reopened.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )


def test_mark_price_exact_replay_is_idempotent(tmp_path):
    prepared = _prepared()
    pipeline, store, runtime, _ = _build_pipeline(tmp_path, prepared)

    first = pipeline.ingest(prepared.observation, as_of=NOW)
    replay = pipeline.ingest(prepared.observation, as_of=NOW)

    assert first.status is ShadowPipelineStatus.PUBLISHED
    assert replay.status is ShadowPipelineStatus.PUBLISHED
    assert replay.raw_reference == first.raw_reference
    assert replay.normalized_reference == first.normalized_reference
    assert replay.raw_append_result is AppendResult.ALREADY_PRESENT
    assert replay.normalized_append_result is AppendResult.ALREADY_PRESENT
    assert len(store.raw.list_records()) == 1
    assert len(store.normalized.list_records()) == 1
    assert len(store.lineage.list_records()) == 2
    assert runtime.read(first.runtime_key, NOW).status is RuntimeStateStatus.FRESH


def test_mark_price_future_knowledge_is_rejected_after_raw_persistence(tmp_path):
    prepared = _prepared()
    pipeline, store, runtime, _ = _build_pipeline(tmp_path, prepared)

    result = pipeline.ingest(
        prepared.observation,
        as_of=NOW - timedelta(microseconds=1),
    )

    assert result.status is ShadowPipelineStatus.TEMPORAL_REJECTED
    assert result.temporal.disposition is TemporalDisposition.REJECT
    assert store.raw.get(result.raw_reference).payload == MARK_PRICE_BYTES
    assert store.normalized.get(result.normalized_reference) is None
    assert runtime.entries == {}


def test_mark_price_normalization_failure_preserves_raw_first_invariant(tmp_path):
    prepared = _prepared()
    store = SQLitePhase0Store(tmp_path / "mark-price-phase0.sqlite3")
    runtime = RecordingRuntimeStore([])
    adapter = _adapter()
    normalizer = FailingAfterRawNormalizer(store.raw, prepared.observation)
    pipeline = ShadowIngestionPipeline(
        raw_repository=store.raw,
        normalized_repository=store.normalized,
        normalizer=normalizer,
        capability_registry=adapter.registry,
        temporal_policy=TemporalIntegrityPolicy(
            timedelta(seconds=1),
            timedelta(seconds=5),
            timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(DataQualityPolicy(1_000, 0.8, 1.0)),
        telemetry_policy=TelemetryHealthPolicy(1_000, 5_000, 0, 0, 0, 1.0),
        telemetry_sink=RecordingTelemetrySink(),
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=_runtime_key,
    )

    result = pipeline.ingest(prepared.observation, as_of=NOW)

    assert result.status is ShadowPipelineStatus.NORMALIZATION_FAILED
    assert result.error_code == "mark-price-normalization-failed"
    assert store.raw.get(result.raw_reference).payload == MARK_PRICE_BYTES
    assert store.normalized.list_records() == ()
    assert runtime.entries == {}


def test_mark_price_source_rejects_unknown_instrument_before_pipeline(tmp_path):
    source = BinanceLiveMarkPriceShadowSource(
        FakeRawMarkPriceClient(),
        _adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: NOW,
    )

    with pytest.raises(ValueError, match="unknown-symbol"):
        source.prepare_premium_index(symbol="ETHUSDT")

    assert not (tmp_path / "mark-price-phase0.sqlite3").exists()
