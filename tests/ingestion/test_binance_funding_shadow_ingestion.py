"""Offline canonical end-to-end acceptance for Binance Funding."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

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
from backend.domain.funding import FundingRateSet
from backend.domain.lineage import LineageReference, RecordKind
from backend.domain.units import CanonicalQuantity, CanonicalUnit
from backend.exchanges.binance.live_shadow_ingestion import (
    BinanceLiveFundingShadowSource,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_FUNDING_SOURCE,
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


PREVIOUS_MS = 1_754_908_800_006
LATEST_MS = 1_754_937_600_000
RECEIVED_AT = datetime.fromtimestamp(
    (LATEST_MS + 1_000) / 1000,
    tz=timezone.utc,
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
    ttl=timedelta(seconds=180),
    stale_after=timedelta(seconds=60),
    writer="funding-shadow-acceptance",
    readers=("funding-shadow-acceptance",),
    invalidation=InvalidationMode.REBUILD,
    recovery_source="durable normalized Funding evidence",
)


def funding_payload(rate: str) -> bytes:
    rows = [
        {
            "symbol": "BTCUSDT",
            "fundingTime": PREVIOUS_MS,
            "fundingRate": "0.00005000",
            "markPrice": "60000.10000000",
        },
        {
            "symbol": "BTCUSDT",
            "fundingTime": LATEST_MS,
            "fundingRate": rate,
            "markPrice": "60100.20000000",
        },
    ]
    return json.dumps(rows, separators=(",", ":")).encode("utf-8")


RAW = funding_payload("-0.00010000")


class FakeRawFundingClient:
    def __init__(self, payload=RAW):
        self.payload = payload
        self.calls = []

    def get_funding_rate_raw(self, symbol, limit):
        self.calls.append((symbol, limit))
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
        stored = self.raw_repository.get(reference)
        assert stored is not None
        assert stored.payload == self.observation.raw_payload
        raise NormalizationError("funding-normalization-failed")


def _adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def _prepared(payload=RAW):
    client = FakeRawFundingClient(payload)
    source = BinanceLiveFundingShadowSource(
        client,
        _adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: RECEIVED_AT,
    )
    prepared = source.prepare_funding_rate(symbol="BTCUSDT")
    assert client.calls == [("BTCUSDT", 2)]
    return prepared


def _runtime_key(record):
    value = record.evidence.value
    return RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        (
            "binance",
            value["instrument"]["venue_symbol"].casefold(),
            value["metric"],
            str(value["funding"]["native_interval_seconds"]),
        ),
        namespace="trading-ai:funding-shadow-test",
    )


def _build_pipeline(tmp_path, prepared, *, events=None, normalizer=None):
    events = events if events is not None else []
    store = SQLitePhase0Store(tmp_path / "funding-phase0.sqlite3")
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
                max_freshness_ms=3_600_000,
                min_quality_score=0.8,
                min_coverage_score=1.0,
            )
        ),
        telemetry_policy=TelemetryHealthPolicy(
            max_freshness_ms=3_600_000,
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


def test_funding_reaches_sqlite_raw_normalized_lineage_and_reopens(tmp_path):
    prepared = _prepared()
    events = []
    pipeline, store, runtime, telemetry = _build_pipeline(
        tmp_path,
        prepared,
        events=events,
    )

    result = pipeline.ingest(prepared.observation, as_of=RECEIVED_AT)

    assert result.status is ShadowPipelineStatus.PUBLISHED
    assert result.capability_state is SupportState.SUPPORTED
    assert result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert result.quality.disposition is QualityDisposition.ALLOW
    assert result.raw_append_result is AppendResult.INSERTED
    assert result.normalized_append_result is AppendResult.INSERTED
    assert events == ["raw", "normalize", "normalized", "runtime"]
    assert telemetry.records[-1].source == BINANCE_FUNDING_SOURCE.casefold()

    raw = store.raw.get(result.raw_reference)
    normalized = store.normalized.get(result.normalized_reference)
    assert raw is not None
    assert normalized is not None
    assert raw.payload == RAW
    assert isinstance(normalized.evidence, EvidenceEnvelope)
    assert normalized.evidence.status is EvidenceStatus.FRESH
    assert normalized.evidence.event_time == datetime.fromtimestamp(
        LATEST_MS / 1000,
        tz=timezone.utc,
    )
    assert normalized.evidence.available_at == RECEIVED_AT
    assert normalized.evidence.received_at == RECEIVED_AT
    assert normalized.lineage.parents == (raw.reference,)
    assert store.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
    assert runtime.read(result.runtime_key, RECEIVED_AT).status is RuntimeStateStatus.FRESH

    value = normalized.evidence.value
    assert value["metric"] == "funding_rate"
    assert value["instrument"] == BTC.to_dict()
    assert value["interval_declaration"] == BTCUSDT_FUNDING_INTERVAL.to_dict()
    assert value["observed_interval_milliseconds"] == 28_799_994
    assert value["funding"]["native_interval_seconds"] == 28_800
    assert Decimal(value["funding"]["native_rate"]["value"]) == Decimal("-0.0001")
    assert Decimal(value["funding"]["hourly"]["value"]) == Decimal("-0.0000125")
    assert Decimal(value["funding"]["eight_hour"]["value"]) == Decimal("-0.0001")
    assert Decimal(value["funding"]["annualized"]["value"]) == Decimal("-0.1095")
    assert value["mark_price"]["unit"]["kind"] == "price"

    expected = FundingRateSet.from_native(
        CanonicalQuantity(
            Decimal("-0.0001"),
            CanonicalUnit.rate(28_800),
        ),
        native_interval_seconds=28_800,
    )
    assert value["funding"] == expected.to_dict()

    reopened = SQLitePhase0Store(tmp_path / "funding-phase0.sqlite3")
    assert reopened.raw.get(result.raw_reference) == raw
    assert reopened.normalized.get(result.normalized_reference) == normalized
    assert reopened.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )


@pytest.mark.parametrize(
    ("rate", "hourly", "eight_hour", "annualized"),
    (
        ("0.00010000", "0.0000125", "0.0001", "0.1095"),
        ("0", "0", "0", "0"),
        ("0.00000001", "1.25E-9", "1E-8", "0.00001095"),
    ),
)
def test_funding_representative_rates_preserve_decimal_normalization(
    tmp_path,
    rate,
    hourly,
    eight_hour,
    annualized,
):
    prepared = _prepared(funding_payload(rate))
    pipeline, store, _, _ = _build_pipeline(tmp_path, prepared)

    result = pipeline.ingest(prepared.observation, as_of=RECEIVED_AT)

    assert result.status is ShadowPipelineStatus.PUBLISHED
    funding = store.normalized.get(result.normalized_reference).evidence.value["funding"]
    assert Decimal(funding["native_rate"]["value"]) == Decimal(rate)
    assert Decimal(funding["hourly"]["value"]) == Decimal(hourly)
    assert Decimal(funding["eight_hour"]["value"]) == Decimal(eight_hour)
    assert Decimal(funding["annualized"]["value"]) == Decimal(annualized)


def test_funding_exact_replay_is_idempotent(tmp_path):
    prepared = _prepared()
    pipeline, store, runtime, _ = _build_pipeline(tmp_path, prepared)

    first = pipeline.ingest(prepared.observation, as_of=RECEIVED_AT)
    replay = pipeline.ingest(prepared.observation, as_of=RECEIVED_AT)

    assert first.status is ShadowPipelineStatus.PUBLISHED
    assert replay.status is ShadowPipelineStatus.PUBLISHED
    assert replay.raw_reference == first.raw_reference
    assert replay.normalized_reference == first.normalized_reference
    assert replay.raw_append_result is AppendResult.ALREADY_PRESENT
    assert replay.normalized_append_result is AppendResult.ALREADY_PRESENT
    assert len(store.raw.list_records()) == 1
    assert len(store.normalized.list_records()) == 1
    assert len(store.lineage.list_records()) == 2
    assert runtime.read(first.runtime_key, RECEIVED_AT).status is RuntimeStateStatus.FRESH


def test_funding_future_knowledge_is_rejected_after_raw_persistence(tmp_path):
    prepared = _prepared()
    pipeline, store, runtime, _ = _build_pipeline(tmp_path, prepared)

    result = pipeline.ingest(
        prepared.observation,
        as_of=RECEIVED_AT - timedelta(microseconds=1),
    )

    assert result.status is ShadowPipelineStatus.TEMPORAL_REJECTED
    assert result.temporal.disposition is TemporalDisposition.REJECT
    assert store.raw.get(result.raw_reference).payload == RAW
    assert store.normalized.get(result.normalized_reference) is None
    assert runtime.entries == {}


def test_funding_normalization_failure_preserves_raw_first_invariant(tmp_path):
    prepared = _prepared()
    store = SQLitePhase0Store(tmp_path / "funding-phase0.sqlite3")
    runtime = RecordingRuntimeStore([])
    adapter = _adapter()
    pipeline = ShadowIngestionPipeline(
        raw_repository=store.raw,
        normalized_repository=store.normalized,
        normalizer=FailingAfterRawNormalizer(store.raw, prepared.observation),
        capability_registry=adapter.registry,
        temporal_policy=TemporalIntegrityPolicy(
            timedelta(seconds=1),
            timedelta(seconds=5),
            timedelta(seconds=1),
        ),
        quality_gate=DataQualityGate(DataQualityPolicy(3_600_000, 0.8, 1.0)),
        telemetry_policy=TelemetryHealthPolicy(3_600_000, 5_000, 0, 0, 0, 1.0),
        telemetry_sink=RecordingTelemetrySink(),
        runtime_store=runtime,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=_runtime_key,
    )

    result = pipeline.ingest(prepared.observation, as_of=RECEIVED_AT)

    assert result.status is ShadowPipelineStatus.NORMALIZATION_FAILED
    assert result.error_code == "funding-normalization-failed"
    assert store.raw.get(result.raw_reference).payload == RAW
    assert store.normalized.list_records() == ()
    assert runtime.entries == {}


def test_funding_invalid_numeric_and_timestamp_fail_before_pipeline():
    with pytest.raises(ValueError, match="invalid-numeric"):
        _prepared(funding_payload("NaN"))

    rows = json.loads(RAW)
    rows[-1]["fundingTime"] = -1
    invalid_timestamp = json.dumps(rows, separators=(",", ":")).encode("utf-8")
    with pytest.raises(ValueError, match="invalid-timestamp"):
        _prepared(invalid_timestamp)


def test_funding_malformed_payload_and_unknown_instrument_fail_before_pipeline(
    tmp_path,
):
    source = BinanceLiveFundingShadowSource(
        FakeRawFundingClient(b"not-json"),
        _adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: RECEIVED_AT,
    )
    with pytest.raises(ValueError, match="malformed-json"):
        source.prepare_funding_rate(symbol="BTCUSDT")

    unknown_source = BinanceLiveFundingShadowSource(
        FakeRawFundingClient(),
        _adapter(),
        BTCUSDT_FUNDING_INTERVAL,
        clock=lambda: RECEIVED_AT,
    )
    with pytest.raises(ValueError, match="unknown-symbol"):
        unknown_source.prepare_funding_rate(symbol="ETHUSDT")

    assert not (tmp_path / "funding-phase0.sqlite3").exists()
