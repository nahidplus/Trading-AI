import os
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backend.cache import (
    InvalidationMode,
    RuntimeStateFamily,
    RuntimeStateKey,
    RuntimeStatePolicy,
    RuntimeStateRead,
    RuntimeStateStatus,
    assess_runtime_state,
    rebuild_runtime_state,
)
from backend.domain import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CapabilityRecord,
    CapabilityRegistry,
    CoverageInput,
    DataQualityGate,
    DataQualityPolicy,
    EvidenceEnvelope,
    EvidenceStatus,
    HistoryAvailability,
    InstrumentIdentity,
    MarketType,
    QualityDisposition,
    RetentionPolicy,
    SourceHealthState,
    SupportState,
    TelemetryHealthPolicy,
    TemporalDisposition,
    TemporalIntegrityPolicy,
    TemporalIssueCode,
)
from backend.ingestion import (
    NormalizationError,
    NormalizationResult,
    NormalizedRuntimeProjectionSource,
    ShadowExecutionMode,
    ShadowIngestionPipeline,
    ShadowPipelineStatus,
    SourceObservation,
    canonical_runtime_value,
)
from backend.storage import (
    AppendResult,
    RawRecordRepository,
    SQLitePhase0Store,
    StorageConflictError,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
CAPABILITY = CapabilityIdentity("binance", MarketType.PERPETUAL, "mark-price")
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
    writer="shadow-ingestion",
    readers=("shadow-test",),
    invalidation=InvalidationMode.REBUILD,
    recovery_source="durable normalized records",
)


class FakeNormalizer:
    def __init__(self, evidence=None, error_code=None, events=None):
        self.evidence = evidence
        self.error_code = error_code
        self.events = events
        self.calls = 0

    def normalize(self, observation):
        self.calls += 1
        if self.events is not None:
            self.events.append("normalize")
        if self.error_code is not None:
            raise NormalizationError(self.error_code)
        suffix = observation.raw_record_id.split(":", 1)[-1]
        return NormalizationResult(
            evidence=self.evidence,
            normalized_record_id=f"normalized:{suffix}",
            normalized_schema_version="1.0",
            transformation_name="fixture.normalize",
            transformation_version="1.0",
        )


class RecordingTelemetrySink:
    def __init__(self):
        self.records = []

    def record(self, telemetry):
        self.records.append(telemetry)


class InMemoryRuntimeStore:
    def __init__(self, events=None, fail=False):
        self.entries = {}
        self.events = events if events is not None else []
        self.fail = fail

    def put(self, entry):
        self.events.append("runtime-put")
        if self.fail:
            raise RuntimeError("runtime unavailable")
        self.entries[entry.key] = entry

    def read(self, key, as_of):
        return assess_runtime_state(self.entries.get(key), as_of)

    def invalidate(self, key):
        self.entries.pop(key, None)


class FailingRawRepository:
    def append(self, record):
        raise RuntimeError("durable raw unavailable")

    def get(self, reference):
        return None

    def list_records(self):
        return ()


class FailingNormalizedRepository:
    def append(self, record):
        raise RuntimeError("durable normalized unavailable")

    def get(self, reference):
        return None

    def list_records(self):
        return ()

    def list_as_of(self, as_of):
        return ()


class TrackingRepository:
    def __init__(self, repository, label, events):
        self.repository = repository
        self.label = label
        self.events = events

    def append(self, record):
        result = self.repository.append(record)
        self.events.append(self.label)
        return result

    def get(self, reference):
        return self.repository.get(reference)

    def list_records(self):
        return self.repository.list_records()

    def list_as_of(self, as_of):
        return self.repository.list_as_of(as_of)


def capability_registry(state=SupportState.SUPPORTED):
    record = CapabilityRecord(
        identity=CAPABILITY,
        support_state=state,
        methods=(AcquisitionMethod.REST,)
        if state is SupportState.SUPPORTED
        else (),
        retention=RetentionPolicy(
            HistoryAvailability.REALTIME_ONLY
            if state is SupportState.SUPPORTED
            else HistoryAvailability.UNKNOWN
        ),
        authentication=AuthenticationRequirement.PUBLIC
        if state is SupportState.SUPPORTED
        else AuthenticationRequirement.UNKNOWN,
        access_cost=AccessCostClass.FREE
        if state is SupportState.SUPPORTED
        else AccessCostClass.UNKNOWN,
        declaration_source="fixture:registry",
        declaration_version="1.0",
    )
    return CapabilityRegistry("fixture:registry", "1.0", (record,))


def evidence(
    *,
    event_time=NOW,
    available_at=NOW,
    received_at=NOW,
    status=EvidenceStatus.FRESH,
    freshness_ms=0,
    quality_score=1.0,
    coverage_score=1.0,
):
    return EvidenceEnvelope(
        value={"price": "60000"},
        event_time=event_time,
        available_at=available_at,
        received_at=received_at,
        source="fixture:source",
        venue="binance",
        source_count=1,
        freshness_ms=freshness_ms,
        quality_score=quality_score,
        coverage_score=coverage_score,
        status=status,
    )


def coverage_input(
    state=SupportState.SUPPORTED,
    health=SourceHealthState.HEALTHY,
    observed=True,
):
    return CoverageInput(
        source="fixture:source",
        support_state=state,
        health=health,
        observed=observed,
    )


def observation(
    record_id="raw:1",
    *,
    payload=b'{"price":"60000"}',
    coverage=None,
    watermark=None,
    anomaly=False,
    quarantine_count=0,
    outage=False,
):
    if coverage is None:
        coverage = (coverage_input(),)
    return SourceObservation(
        raw_record_id=record_id,
        raw_payload=payload,
        media_type="application/json",
        source="fixture:source",
        venue="binance",
        capability=CAPABILITY,
        received_at=NOW,
        source_schema_version="1.0",
        coverage_inputs=coverage,
        instrument=BTC,
        source_event_time=NOW,
        source_available_at=NOW,
        event_time_watermark=watermark,
        anomaly_detected=anomaly,
        quarantine_count=quarantine_count,
        outage=outage,
    )


def runtime_key(_record):
    return RuntimeStateKey(
        RuntimeStateFamily.NORMALIZED_SNAPSHOT,
        ("binance", "btcusdt", "mark-price"),
    )


def build_pipeline(
    tmp_path,
    *,
    normalized_evidence=None,
    normalizer=None,
    registry=None,
    runtime_store=None,
    telemetry_sink=None,
    raw_repository=None,
    normalized_repository=None,
    events=None,
):
    store = SQLitePhase0Store(tmp_path / "phase0.sqlite3")
    if normalizer is None:
        normalizer = FakeNormalizer(
            normalized_evidence or evidence(),
            events=events,
        )
    if registry is None:
        registry = capability_registry()
    if runtime_store is None:
        runtime_store = InMemoryRuntimeStore(events)
    if telemetry_sink is None:
        telemetry_sink = RecordingTelemetrySink()
    raw = raw_repository or store.raw
    normalized = normalized_repository or store.normalized
    if events is not None and raw_repository is None:
        raw = TrackingRepository(raw, "raw-commit", events)
        if normalized_repository is None:
            normalized = TrackingRepository(
                normalized,
                "normalized-commit",
                events,
            )
    pipeline = ShadowIngestionPipeline(
        raw_repository=raw,
        normalized_repository=normalized,
        normalizer=normalizer,
        capability_registry=registry,
        temporal_policy=TemporalIntegrityPolicy(
            max_future_event_skew=timedelta(seconds=2),
            max_ingestion_lag=timedelta(seconds=5),
            out_of_order_tolerance=timedelta(seconds=3),
        ),
        quality_gate=DataQualityGate(
            DataQualityPolicy(
                max_freshness_ms=1_000,
                min_quality_score=0.8,
                min_coverage_score=0.8,
            )
        ),
        telemetry_policy=TelemetryHealthPolicy(
            max_freshness_ms=1_000,
            max_ingestion_lag_ms=5_000,
            max_error_count=0,
            max_sequence_gap_count=0,
            max_quarantine_count=0,
            min_coverage_score=0.8,
        ),
        telemetry_sink=telemetry_sink,
        runtime_store=runtime_store,
        runtime_policy=RUNTIME_POLICY,
        runtime_key_factory=runtime_key,
    )
    return pipeline, store, runtime_store, telemetry_sink, normalizer


def test_ingestion_import_is_side_effect_free_and_has_no_runtime_dependencies(
    tmp_path,
):
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; import backend.ingestion; "
        "blocked=('backend.scanner','backend.database','backend.exchanges.binance'); "
        "print(any(any(name.startswith(item) for item in blocked) "
        "for name in sys.modules))"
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


def test_supported_allow_path_is_raw_first_durable_then_runtime(tmp_path):
    events = []
    runtime = InMemoryRuntimeStore(events)
    pipeline, store, _, sink, _ = build_pipeline(
        tmp_path,
        runtime_store=runtime,
        events=events,
    )

    result = pipeline.ingest(observation(), as_of=NOW)

    assert pipeline.mode is ShadowExecutionMode.SHADOW
    assert result.shadow_only is True
    assert result.status is ShadowPipelineStatus.PUBLISHED
    assert result.raw_append_result is AppendResult.INSERTED
    assert result.normalized_append_result is AppendResult.INSERTED
    assert events == [
        "raw-commit",
        "normalize",
        "normalized-commit",
        "runtime-put",
    ]
    raw = store.raw.get(result.raw_reference)
    normalized = store.normalized.get(result.normalized_reference)
    assert raw.payload == b'{"price":"60000"}'
    assert normalized.evidence == evidence()
    assert normalized.lineage.parents == (raw.reference,)
    assert store.lineage.traverse_backwards(normalized.reference) == (
        normalized.lineage,
        raw.lineage,
    )
    assert runtime.read(result.runtime_key, NOW).status is RuntimeStateStatus.FRESH
    assert sink.records[-1].coverage_score == 1.0


@pytest.mark.parametrize(
    ("event_time", "available_at", "received_at", "watermark", "expected", "issue"),
    (
        (
            NOW,
            NOW + timedelta(microseconds=1),
            NOW,
            None,
            ShadowPipelineStatus.TEMPORAL_REJECTED,
            TemporalIssueCode.FUTURE_KNOWLEDGE,
        ),
        (
            NOW + timedelta(seconds=1),
            NOW,
            NOW,
            None,
            ShadowPipelineStatus.DEGRADED,
            TemporalIssueCode.EVENT_TIME_SKEW_TOLERATED,
        ),
        (
            NOW + timedelta(seconds=3),
            NOW,
            NOW,
            None,
            ShadowPipelineStatus.TEMPORAL_REJECTED,
            TemporalIssueCode.EVENT_TIME_SKEW_EXCEEDED,
        ),
        (
            NOW,
            NOW - timedelta(seconds=10),
            NOW,
            None,
            ShadowPipelineStatus.DEGRADED,
            TemporalIssueCode.INGESTION_LAG_EXCEEDED,
        ),
        (
            NOW - timedelta(seconds=2),
            NOW,
            NOW,
            NOW,
            ShadowPipelineStatus.DEGRADED,
            TemporalIssueCode.OUT_OF_ORDER_TOLERATED,
        ),
        (
            NOW - timedelta(seconds=4),
            NOW,
            NOW,
            NOW,
            ShadowPipelineStatus.TEMPORAL_REJECTED,
            TemporalIssueCode.OUT_OF_ORDER_CUTOFF_EXCEEDED,
        ),
    ),
)
def test_temporal_matrix_preserves_raw_and_blocks_unsafe_runtime(
    tmp_path,
    event_time,
    available_at,
    received_at,
    watermark,
    expected,
    issue,
):
    pipeline, store, runtime, _, _ = build_pipeline(
        tmp_path,
        normalized_evidence=evidence(
            event_time=event_time,
            available_at=available_at,
            received_at=received_at,
        ),
    )
    result = pipeline.ingest(observation(watermark=watermark), as_of=NOW)

    assert result.status is expected
    assert issue in result.temporal.issue_codes
    assert store.raw.get(result.raw_reference) is not None
    assert runtime.entries == {}
    if result.temporal.disposition is TemporalDisposition.REJECT:
        assert store.normalized.get(result.normalized_reference) is None
    else:
        assert store.normalized.get(result.normalized_reference) is not None


@pytest.mark.parametrize(
    ("state", "registry", "expected"),
    (
        (
            SupportState.UNSUPPORTED,
            capability_registry(SupportState.UNSUPPORTED),
            ShadowPipelineStatus.CAPABILITY_UNSUPPORTED,
        ),
        (
            SupportState.UNKNOWN,
            CapabilityRegistry("empty:registry", "1.0", ()),
            ShadowPipelineStatus.CAPABILITY_UNKNOWN,
        ),
    ),
)
def test_unsupported_and_unknown_capabilities_remain_explicit(
    tmp_path,
    state,
    registry,
    expected,
):
    normalizer = FakeNormalizer(evidence())
    pipeline, store, runtime, _, _ = build_pipeline(
        tmp_path,
        normalizer=normalizer,
        registry=registry,
    )
    item = observation(
        coverage=(
            coverage_input(
                state=state,
                health=SourceHealthState.UNAVAILABLE,
                observed=False,
            ),
        )
    )
    result = pipeline.ingest(item, as_of=NOW)

    assert result.status is expected
    assert result.capability_state is state
    assert result.coverage.score is None
    assert normalizer.calls == 0
    assert store.raw.get(result.raw_reference) is not None
    assert store.normalized.list_records() == ()
    assert runtime.entries == {}


@pytest.mark.parametrize(
    ("item", "normalized", "expected_issue"),
    (
        (
            observation(
                coverage=(
                    coverage_input(
                        health=SourceHealthState.UNAVAILABLE,
                        observed=False,
                    ),
                ),
                outage=True,
            ),
            evidence(),
            "source-unavailable",
        ),
        (
            observation(
                coverage=(
                    coverage_input(
                        health=SourceHealthState.QUARANTINED,
                        observed=False,
                    ),
                ),
                quarantine_count=1,
            ),
            evidence(status=EvidenceStatus.QUARANTINED),
            "quarantined",
        ),
        (observation(anomaly=True), evidence(), "anomaly-detected"),
        (
            observation(),
            evidence(status=EvidenceStatus.STALE),
            "stale",
        ),
    ),
)
def test_quality_suppression_keeps_normalized_audit_but_no_runtime(
    tmp_path,
    item,
    normalized,
    expected_issue,
):
    pipeline, store, runtime, _, _ = build_pipeline(
        tmp_path,
        normalized_evidence=normalized,
    )
    result = pipeline.ingest(item, as_of=NOW)

    assert result.status is ShadowPipelineStatus.QUALITY_SUPPRESSED
    assert result.quality.disposition is QualityDisposition.SUPPRESS
    assert expected_issue in tuple(code.value for code in result.quality.issue_codes)
    assert store.raw.get(result.raw_reference) is not None
    assert store.normalized.get(result.normalized_reference) is not None
    assert runtime.entries == {}


def test_declared_degraded_source_is_not_silently_published_as_healthy(tmp_path):
    item = observation(
        coverage=(
            coverage_input(
                health=SourceHealthState.DEGRADED,
                observed=True,
            ),
        )
    )
    pipeline, store, runtime, _, _ = build_pipeline(tmp_path)
    result = pipeline.ingest(item, as_of=NOW)

    assert result.status is ShadowPipelineStatus.DEGRADED
    assert result.quality.disposition is QualityDisposition.DEGRADE
    assert "source-degraded" in tuple(
        code.value for code in result.quality.issue_codes
    )
    assert store.normalized.get(result.normalized_reference) is not None
    assert runtime.entries == {}


def test_negative_received_minus_available_is_not_globally_rejected(tmp_path):
    normalized = evidence(
        available_at=NOW,
        received_at=NOW - timedelta(milliseconds=1),
    )
    pipeline, store, runtime, _, _ = build_pipeline(
        tmp_path,
        normalized_evidence=normalized,
    )
    result = pipeline.ingest(observation(), as_of=NOW)

    assert result.temporal.disposition is TemporalDisposition.ELIGIBLE
    assert result.status is ShadowPipelineStatus.DEGRADED
    assert store.normalized.get(result.normalized_reference) is not None
    assert runtime.entries == {}


def test_normalizer_failure_preserves_raw_and_emits_error_telemetry(tmp_path):
    normalizer = FakeNormalizer(error_code="invalid-source-payload")
    pipeline, store, runtime, sink, _ = build_pipeline(
        tmp_path,
        normalizer=normalizer,
    )
    result = pipeline.ingest(observation(), as_of=NOW)

    assert result.status is ShadowPipelineStatus.NORMALIZATION_FAILED
    assert result.error_code == "invalid-source-payload"
    assert store.raw.get(result.raw_reference) is not None
    assert store.normalized.list_records() == ()
    assert runtime.entries == {}
    assert sink.records[-1].error_count == 1


def test_raw_write_failure_stops_normalization_and_runtime(tmp_path):
    normalizer = FakeNormalizer(evidence())
    pipeline, _, runtime, sink, _ = build_pipeline(
        tmp_path,
        normalizer=normalizer,
        raw_repository=FailingRawRepository(),
    )
    assert isinstance(FailingRawRepository(), RawRecordRepository)
    result = pipeline.ingest(observation(), as_of=NOW)

    assert result.status is ShadowPipelineStatus.RAW_WRITE_FAILED
    assert normalizer.calls == 0
    assert result.normalized_reference is None
    assert runtime.entries == {}
    assert sink.records[-1].error_count == 1


def test_runtime_failure_leaves_durable_evidence_for_rebuild(tmp_path):
    runtime = InMemoryRuntimeStore(fail=True)
    pipeline, store, _, _, _ = build_pipeline(
        tmp_path,
        runtime_store=runtime,
    )
    result = pipeline.ingest(observation(), as_of=NOW)

    assert result.status is ShadowPipelineStatus.RUNTIME_PUBLICATION_FAILED
    assert result.runtime_projection_attempted is True
    assert result.runtime_projection_succeeded is False
    assert store.raw.get(result.raw_reference) is not None
    assert store.normalized.get(result.normalized_reference) is not None

    replacement = InMemoryRuntimeStore()
    source = NormalizedRuntimeProjectionSource(
        SQLitePhase0Store(tmp_path / "phase0.sqlite3").normalized,
        runtime_policy=RUNTIME_POLICY,
        key_factory=runtime_key,
        is_publishable=lambda record, as_of: record.evidence.available_at <= as_of,
    )
    assert rebuild_runtime_state(replacement, source, NOW) == 1
    assert replacement.read(result.runtime_key, NOW).status is RuntimeStateStatus.FRESH


def test_normalized_write_failure_keeps_raw_and_blocks_runtime(tmp_path):
    pipeline, store, runtime, _, _ = build_pipeline(
        tmp_path,
        normalized_repository=FailingNormalizedRepository(),
    )
    result = pipeline.ingest(observation(), as_of=NOW)

    assert result.status is ShadowPipelineStatus.NORMALIZED_WRITE_FAILED
    assert store.raw.get(result.raw_reference) is not None
    assert store.normalized.list_records() == ()
    assert runtime.entries == {}


def test_exact_replay_is_idempotent_and_conflict_cannot_overwrite(tmp_path):
    pipeline, store, runtime, _, _ = build_pipeline(tmp_path)
    first = pipeline.ingest(observation(), as_of=NOW)
    replay = pipeline.ingest(observation(), as_of=NOW)

    assert first.status is ShadowPipelineStatus.PUBLISHED
    assert replay.status is ShadowPipelineStatus.PUBLISHED
    assert replay.raw_append_result is AppendResult.ALREADY_PRESENT
    assert replay.normalized_append_result is AppendResult.ALREADY_PRESENT
    original_runtime = runtime.entries[first.runtime_key]

    with pytest.raises(StorageConflictError):
        pipeline.ingest(observation(payload=b"conflict"), as_of=NOW)
    assert store.raw.get(first.raw_reference).payload == b'{"price":"60000"}'
    assert runtime.entries[first.runtime_key] == original_runtime


def test_normalized_conflict_is_not_disguised_or_published(tmp_path):
    pipeline, store, runtime, _, _ = build_pipeline(tmp_path)
    original = pipeline.ingest(observation(), as_of=NOW)
    original_runtime = runtime.entries[original.runtime_key]
    conflicting_pipeline, _, _, _, _ = build_pipeline(
        tmp_path,
        normalized_evidence=evidence(quality_score=0.9),
        runtime_store=runtime,
    )

    with pytest.raises(StorageConflictError):
        conflicting_pipeline.ingest(observation(), as_of=NOW)
    assert store.normalized.get(original.normalized_reference).evidence == evidence()
    assert runtime.entries[original.runtime_key] == original_runtime


def test_result_is_deterministic_and_as_of_is_explicit(tmp_path):
    pipeline, _, _, _, _ = build_pipeline(tmp_path)
    first = pipeline.ingest(observation(), as_of=NOW)
    second = pipeline.ingest(observation(), as_of=NOW)
    expected = replace(
        first,
        raw_append_result=AppendResult.ALREADY_PRESENT,
        normalized_append_result=AppendResult.ALREADY_PRESENT,
    )
    assert expected == second

    plus_six = timezone(timedelta(hours=6))
    local_now = datetime(2026, 8, 11, 18, 0, tzinfo=plus_six)
    local = pipeline.ingest(observation("raw:local"), as_of=local_now)
    assert local.status is ShadowPipelineStatus.PUBLISHED
    with pytest.raises(ValueError, match="timezone-aware"):
        pipeline.ingest(observation("raw:naive"), as_of=NOW.replace(tzinfo=None))


def test_runtime_clear_and_rebuild_uses_reopened_durable_authority(tmp_path):
    database_path = tmp_path / "phase0.sqlite3"
    pipeline, store, runtime, _, _ = build_pipeline(tmp_path)
    result = pipeline.ingest(observation(), as_of=NOW)
    committed = store.normalized.get(result.normalized_reference)
    assert runtime.read(result.runtime_key, NOW).value == canonical_runtime_value(
        committed
    )

    runtime.invalidate(result.runtime_key)
    replacement = InMemoryRuntimeStore()
    assert (
        replacement.read(result.runtime_key, NOW).status
        is RuntimeStateStatus.UNAVAILABLE
    )

    reopened = SQLitePhase0Store(database_path)
    source = NormalizedRuntimeProjectionSource(
        reopened.normalized,
        runtime_policy=RUNTIME_POLICY,
        key_factory=runtime_key,
        is_publishable=lambda record, as_of: record.evidence.available_at <= as_of,
    )
    assert rebuild_runtime_state(replacement, source, NOW) == 1
    rebuilt = replacement.read(result.runtime_key, NOW)
    assert rebuilt.status is RuntimeStateStatus.FRESH
    assert rebuilt.value == canonical_runtime_value(committed)
