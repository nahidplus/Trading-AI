"""Dependency-injected, opt-in shadow orchestration for Phase-0 ingestion."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Callable, Protocol, runtime_checkable

from backend.cache import (
    DurableRuntimeProjectionSource,
    RuntimeStateEntry,
    RuntimeStateKey,
    RuntimeStatePolicy,
    RuntimeStateStore,
)
from backend.domain.capability import (
    CapabilityIdentity,
    CapabilityRegistry,
    SupportState,
)
from backend.domain.coverage import (
    CoverageInput,
    CoverageSummary,
    SourceHealthState,
    calculate_coverage,
)
from backend.domain.evidence import EvidenceEnvelope
from backend.domain.instrument import InstrumentIdentity
from backend.domain.lineage import (
    LineageRecord,
    LineageReference,
    RecordKind,
    TransformationProvenance,
)
from backend.domain.observability import (
    SourceMetricTelemetry,
    TelemetryAssessment,
    TelemetryHealthPolicy,
    TelemetrySink,
    assess_telemetry,
)
from backend.domain.quality import (
    DataQualityContext,
    DataQualityGate,
    DataQualityResult,
    QualityDisposition,
)
from backend.domain.temporal import canonical_utc
from backend.domain.temporal_policy import (
    TemporalDisposition,
    TemporalIntegrityPolicy,
    TemporalIntegrityResult,
    TemporalObservation,
    evaluate_temporal_integrity,
)
from backend.storage import (
    AppendResult,
    NormalizedEvidenceRecord,
    NormalizedEvidenceRepository,
    RawRecordRepository,
    RawStoredRecord,
    StorageConflictError,
)


class ShadowExecutionMode(str, Enum):
    SHADOW = "shadow"


class ShadowPipelineStatus(str, Enum):
    RAW_WRITE_FAILED = "raw-write-failed"
    CAPABILITY_UNSUPPORTED = "capability-unsupported"
    CAPABILITY_UNKNOWN = "capability-unknown"
    NORMALIZATION_FAILED = "normalization-failed"
    TEMPORAL_REJECTED = "temporal-rejected"
    NORMALIZED_WRITE_FAILED = "normalized-write-failed"
    QUALITY_SUPPRESSED = "quality-suppressed"
    DEGRADED = "degraded"
    PUBLISHED = "published"
    RUNTIME_PUBLICATION_FAILED = "runtime-publication-failed"


class NormalizationError(RuntimeError):
    """Expected source-normalization failure after RAW audit persistence."""

    def __init__(self, code: str) -> None:
        if not isinstance(code, str) or not code.strip():
            raise ValueError("normalization error code is required")
        self.code = code.strip()
        super().__init__(self.code)


@dataclass(frozen=True, slots=True)
class SourceObservation:
    """Generic immutable source input before canonical normalization."""

    raw_record_id: str
    raw_payload: bytes
    media_type: str
    source: str
    venue: str
    capability: CapabilityIdentity
    received_at: datetime
    source_schema_version: str
    coverage_inputs: tuple[CoverageInput, ...]
    instrument: InstrumentIdentity | None = None
    source_event_time: datetime | None = None
    source_available_at: datetime | None = None
    event_time_watermark: datetime | None = None
    anomaly_detected: bool = False
    error_count: int = 0
    sequence_gap_count: int = 0
    quarantine_count: int = 0
    outage: bool = False

    def __post_init__(self) -> None:
        for field_name in (
            "raw_record_id",
            "media_type",
            "source",
            "venue",
            "source_schema_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip())
        if not isinstance(self.raw_payload, bytes):
            raise TypeError("raw_payload must be bytes")
        if not isinstance(self.capability, CapabilityIdentity):
            raise TypeError("capability must be a CapabilityIdentity")
        normalized_venue = self.venue.casefold()
        if self.capability.venue != normalized_venue:
            raise ValueError("capability venue must match observation venue")
        if self.instrument is not None and not isinstance(
            self.instrument,
            InstrumentIdentity,
        ):
            raise TypeError("instrument must be an InstrumentIdentity or None")
        if self.instrument is not None and self.instrument.venue != normalized_venue:
            raise ValueError("instrument venue must match observation venue")
        if not isinstance(self.coverage_inputs, tuple) or any(
            not isinstance(item, CoverageInput) for item in self.coverage_inputs
        ):
            raise TypeError("coverage_inputs must be a CoverageInput tuple")
        for field_name in (
            "received_at",
            "source_event_time",
            "source_available_at",
            "event_time_watermark",
        ):
            canonical = canonical_utc(getattr(self, field_name), field_name)
            if field_name == "received_at" and canonical is None:
                raise ValueError("received_at is required")
            object.__setattr__(self, field_name, canonical)
        for field_name in (
            "error_count",
            "sequence_gap_count",
            "quarantine_count",
        ):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{field_name} must be an integer")
            if value < 0:
                raise ValueError(f"{field_name} must be non-negative")
        for field_name in ("anomaly_detected", "outage"):
            if not isinstance(getattr(self, field_name), bool):
                raise TypeError(f"{field_name} must be a boolean")


@dataclass(frozen=True, slots=True)
class NormalizationResult:
    evidence: EvidenceEnvelope
    normalized_record_id: str
    normalized_schema_version: str
    transformation_name: str
    transformation_version: str

    def __post_init__(self) -> None:
        if not isinstance(self.evidence, EvidenceEnvelope):
            raise TypeError("evidence must be an EvidenceEnvelope")
        for field_name in (
            "normalized_record_id",
            "normalized_schema_version",
            "transformation_name",
            "transformation_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip())


@runtime_checkable
class ObservationNormalizer(Protocol):
    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        ...


@dataclass(frozen=True, slots=True)
class ShadowIngestionResult:
    mode: ShadowExecutionMode
    status: ShadowPipelineStatus
    raw_reference: LineageReference
    raw_append_result: AppendResult | None
    normalized_reference: LineageReference | None
    normalized_append_result: AppendResult | None
    capability_state: SupportState
    coverage: CoverageSummary
    temporal: TemporalIntegrityResult | None
    quality: DataQualityResult | None
    telemetry: TelemetryAssessment
    runtime_key: RuntimeStateKey | None
    runtime_projection_attempted: bool
    runtime_projection_succeeded: bool
    error_code: str | None = None

    @property
    def shadow_only(self) -> bool:
        return self.mode is ShadowExecutionMode.SHADOW


RuntimeKeyFactory = Callable[[NormalizedEvidenceRecord], RuntimeStateKey]
RuntimePublishPredicate = Callable[[NormalizedEvidenceRecord, datetime], bool]


def canonical_runtime_value(record: NormalizedEvidenceRecord) -> dict[str, object]:
    """Return a runtime value reproducible from one durable record."""

    return {
        "reference": record.reference.to_dict(),
        "evidence": record.evidence.to_dict(),
    }


class NormalizedRuntimeProjectionSource(DurableRuntimeProjectionSource):
    """Rebuild transient entries strictly from durable normalized records."""

    def __init__(
        self,
        repository: NormalizedEvidenceRepository,
        *,
        runtime_policy: RuntimeStatePolicy,
        key_factory: RuntimeKeyFactory,
        is_publishable: RuntimePublishPredicate,
    ) -> None:
        if not isinstance(repository, NormalizedEvidenceRepository):
            raise TypeError("repository must implement NormalizedEvidenceRepository")
        if not isinstance(runtime_policy, RuntimeStatePolicy):
            raise TypeError("runtime_policy must be a RuntimeStatePolicy")
        if not callable(key_factory) or not callable(is_publishable):
            raise TypeError("projection factories must be callable")
        self._repository = repository
        self._runtime_policy = runtime_policy
        self._key_factory = key_factory
        self._is_publishable = is_publishable

    def load_runtime_state(
        self,
        as_of: datetime,
    ) -> tuple[RuntimeStateEntry, ...]:
        canonical_as_of = canonical_utc(as_of, "as_of")
        if canonical_as_of is None:
            raise ValueError("as_of is required")
        entries = []
        for record in self._repository.list_as_of(canonical_as_of):
            publishable = self._is_publishable(record, canonical_as_of)
            if not isinstance(publishable, bool):
                raise TypeError("is_publishable must return a boolean")
            if publishable:
                entries.append(
                    RuntimeStateEntry.create(
                        key=self._key_factory(record),
                        value=canonical_runtime_value(record),
                        written_at=canonical_as_of,
                        policy=self._runtime_policy,
                    )
                )
        return tuple(sorted(entries, key=lambda entry: entry.key.canonical))


class ShadowIngestionPipeline:
    """Deterministic, dependency-injected, shadow-only orchestrator."""

    mode = ShadowExecutionMode.SHADOW

    def __init__(
        self,
        *,
        raw_repository: RawRecordRepository,
        normalized_repository: NormalizedEvidenceRepository,
        normalizer: ObservationNormalizer,
        capability_registry: CapabilityRegistry,
        temporal_policy: TemporalIntegrityPolicy,
        quality_gate: DataQualityGate,
        telemetry_policy: TelemetryHealthPolicy,
        telemetry_sink: TelemetrySink,
        runtime_store: RuntimeStateStore,
        runtime_policy: RuntimeStatePolicy,
        runtime_key_factory: RuntimeKeyFactory,
    ) -> None:
        if not isinstance(raw_repository, RawRecordRepository):
            raise TypeError("raw_repository must implement RawRecordRepository")
        if not isinstance(normalized_repository, NormalizedEvidenceRepository):
            raise TypeError(
                "normalized_repository must implement NormalizedEvidenceRepository"
            )
        if not isinstance(normalizer, ObservationNormalizer):
            raise TypeError("normalizer must implement ObservationNormalizer")
        if not isinstance(capability_registry, CapabilityRegistry):
            raise TypeError("capability_registry must be a CapabilityRegistry")
        if not isinstance(temporal_policy, TemporalIntegrityPolicy):
            raise TypeError("temporal_policy must be a TemporalIntegrityPolicy")
        if not isinstance(quality_gate, DataQualityGate):
            raise TypeError("quality_gate must be a DataQualityGate")
        if not isinstance(telemetry_policy, TelemetryHealthPolicy):
            raise TypeError("telemetry_policy must be a TelemetryHealthPolicy")
        if not isinstance(telemetry_sink, TelemetrySink):
            raise TypeError("telemetry_sink must implement TelemetrySink")
        if not isinstance(runtime_store, RuntimeStateStore):
            raise TypeError("runtime_store must implement RuntimeStateStore")
        if not isinstance(runtime_policy, RuntimeStatePolicy):
            raise TypeError("runtime_policy must be a RuntimeStatePolicy")
        if not callable(runtime_key_factory):
            raise TypeError("runtime_key_factory must be callable")
        self._raw_repository = raw_repository
        self._normalized_repository = normalized_repository
        self._normalizer = normalizer
        self._capability_registry = capability_registry
        self._temporal_policy = temporal_policy
        self._quality_gate = quality_gate
        self._telemetry_policy = telemetry_policy
        self._telemetry_sink = telemetry_sink
        self._runtime_store = runtime_store
        self._runtime_policy = runtime_policy
        self._runtime_key_factory = runtime_key_factory

    def ingest(
        self,
        observation: SourceObservation,
        *,
        as_of: datetime,
    ) -> ShadowIngestionResult:
        if not isinstance(observation, SourceObservation):
            raise TypeError("observation must be a SourceObservation")
        canonical_as_of = canonical_utc(as_of, "as_of")
        if canonical_as_of is None:
            raise ValueError("as_of is required")
        capability = self._capability_registry.resolve(observation.capability)
        self._validate_coverage_capability(observation, capability.support_state)
        coverage = calculate_coverage(observation.coverage_inputs)
        raw_record = self._raw_record(observation)

        try:
            raw_append = self._raw_repository.append(raw_record)
        except StorageConflictError:
            raise
        except (OSError, RuntimeError):
            telemetry = self._emit_telemetry(
                observation,
                canonical_as_of,
                coverage,
                None,
                additional_errors=1,
            )
            return self._result(
                ShadowPipelineStatus.RAW_WRITE_FAILED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                error_code="raw-write-failed",
            )

        capability_status = {
            SupportState.UNSUPPORTED: ShadowPipelineStatus.CAPABILITY_UNSUPPORTED,
            SupportState.UNKNOWN: ShadowPipelineStatus.CAPABILITY_UNKNOWN,
        }.get(capability.support_state)
        if capability_status is not None:
            telemetry = self._emit_telemetry(
                observation,
                canonical_as_of,
                coverage,
                None,
            )
            return self._result(
                capability_status,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                error_code=capability_status.value,
            )

        try:
            normalized = self._normalizer.normalize(observation)
        except NormalizationError as error:
            telemetry = self._emit_telemetry(
                observation,
                canonical_as_of,
                coverage,
                None,
                additional_errors=1,
            )
            return self._result(
                ShadowPipelineStatus.NORMALIZATION_FAILED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                error_code=error.code,
            )
        if not isinstance(normalized, NormalizationResult):
            raise TypeError("normalizer must return a NormalizationResult")
        self._validate_normalized_context(observation, normalized.evidence)
        normalized_record = self._normalized_record(
            observation,
            raw_record.reference,
            normalized,
        )
        temporal = self._evaluate_temporal(
            normalized.evidence,
            observation.event_time_watermark,
            canonical_as_of,
        )
        telemetry = self._emit_telemetry(
            observation,
            canonical_as_of,
            coverage,
            normalized.evidence,
        )
        quality = self._quality_gate.evaluate(
            normalized.evidence,
            DataQualityContext(
                source_health=self._effective_source_health(
                    observation,
                    telemetry.source_health,
                ),
                anomaly_detected=observation.anomaly_detected,
                coverage=coverage,
            ),
        )

        if temporal.disposition is TemporalDisposition.REJECT:
            return self._result(
                ShadowPipelineStatus.TEMPORAL_REJECTED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                normalized_reference=normalized_record.reference,
                temporal=temporal,
                quality=quality,
                error_code="temporal-rejected",
            )

        try:
            normalized_append = self._normalized_repository.append(normalized_record)
        except StorageConflictError:
            raise
        except (OSError, RuntimeError):
            return self._result(
                ShadowPipelineStatus.NORMALIZED_WRITE_FAILED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                normalized_reference=normalized_record.reference,
                temporal=temporal,
                quality=quality,
                error_code="normalized-write-failed",
            )

        if quality.disposition is QualityDisposition.SUPPRESS:
            return self._result(
                ShadowPipelineStatus.QUALITY_SUPPRESSED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                normalized_reference=normalized_record.reference,
                normalized_append_result=normalized_append,
                temporal=temporal,
                quality=quality,
                error_code="quality-suppressed",
            )

        if (
            temporal.disposition is TemporalDisposition.DEGRADED
            or quality.disposition is QualityDisposition.DEGRADE
        ):
            return self._result(
                ShadowPipelineStatus.DEGRADED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                normalized_reference=normalized_record.reference,
                normalized_append_result=normalized_append,
                temporal=temporal,
                quality=quality,
                error_code="degraded-not-published",
            )

        runtime_key = self._runtime_key_factory(normalized_record)
        if not isinstance(runtime_key, RuntimeStateKey):
            raise TypeError("runtime_key_factory must return a RuntimeStateKey")
        entry = RuntimeStateEntry.create(
            key=runtime_key,
            value=canonical_runtime_value(normalized_record),
            written_at=canonical_as_of,
            policy=self._runtime_policy,
        )
        try:
            self._runtime_store.put(entry)
        except (OSError, RuntimeError):
            return self._result(
                ShadowPipelineStatus.RUNTIME_PUBLICATION_FAILED,
                raw_record.reference,
                capability.support_state,
                coverage,
                telemetry,
                raw_append_result=raw_append,
                normalized_reference=normalized_record.reference,
                normalized_append_result=normalized_append,
                temporal=temporal,
                quality=quality,
                runtime_key=runtime_key,
                runtime_projection_attempted=True,
                error_code="runtime-publication-failed",
            )
        return self._result(
            ShadowPipelineStatus.PUBLISHED,
            raw_record.reference,
            capability.support_state,
            coverage,
            telemetry,
            raw_append_result=raw_append,
            normalized_reference=normalized_record.reference,
            normalized_append_result=normalized_append,
            temporal=temporal,
            quality=quality,
            runtime_key=runtime_key,
            runtime_projection_attempted=True,
            runtime_projection_succeeded=True,
        )

    @staticmethod
    def _raw_record(observation: SourceObservation) -> RawStoredRecord:
        reference = LineageReference(
            RecordKind.RAW,
            observation.raw_record_id,
            observation.source_schema_version,
        )
        lineage = LineageRecord(
            reference=reference,
            transformation=TransformationProvenance(
                "shadow-observation",
                observation.source_schema_version,
            ),
            parents=(),
            instrument=observation.instrument,
            source=observation.source,
            venue=observation.venue,
        )
        return RawStoredRecord(lineage, observation.raw_payload, observation.media_type)

    @staticmethod
    def _normalized_record(
        observation: SourceObservation,
        raw_reference: LineageReference,
        normalized: NormalizationResult,
    ) -> NormalizedEvidenceRecord:
        reference = LineageReference(
            RecordKind.NORMALIZED,
            normalized.normalized_record_id,
            normalized.normalized_schema_version,
        )
        lineage = LineageRecord(
            reference=reference,
            transformation=TransformationProvenance(
                normalized.transformation_name,
                normalized.transformation_version,
            ),
            parents=(raw_reference,),
            instrument=observation.instrument,
            source=observation.source,
            venue=observation.venue,
        )
        return NormalizedEvidenceRecord(lineage, normalized.evidence)

    @staticmethod
    def _validate_normalized_context(
        observation: SourceObservation,
        evidence: EvidenceEnvelope,
    ) -> None:
        if evidence.source != observation.source:
            raise ValueError("normalized evidence source does not match observation")
        if evidence.venue != observation.venue.casefold():
            raise ValueError("normalized evidence venue does not match observation")
        if any(
            value is None
            for value in (
                evidence.event_time,
                evidence.available_at,
                evidence.received_at,
            )
        ):
            raise ValueError(
                "shadow canonical ingestion requires explicit temporal fields"
            )

    def _evaluate_temporal(
        self,
        evidence: EvidenceEnvelope,
        watermark: datetime | None,
        as_of: datetime,
    ) -> TemporalIntegrityResult:
        return evaluate_temporal_integrity(
            TemporalObservation(
                event_time=evidence.event_time,
                available_at=evidence.available_at,
                received_at=evidence.received_at,
            ),
            as_of=as_of,
            policy=self._temporal_policy,
            event_time_watermark=watermark,
        )

    def _emit_telemetry(
        self,
        observation: SourceObservation,
        as_of: datetime,
        coverage: CoverageSummary,
        evidence: EvidenceEnvelope | None,
        *,
        additional_errors: int = 0,
    ) -> TelemetryAssessment:
        ingestion_lag_ms = None
        if (
            evidence is not None
            and evidence.available_at is not None
            and evidence.received_at is not None
        ):
            latency = evidence.received_at - evidence.available_at
            if latency >= timedelta(0):
                ingestion_lag_ms = int(latency.total_seconds() * 1000)
        telemetry = SourceMetricTelemetry(
            source=observation.source,
            metric=observation.capability.metric,
            as_of=as_of,
            freshness_ms=None if evidence is None else evidence.freshness_ms,
            ingestion_lag_ms=ingestion_lag_ms,
            error_count=observation.error_count + additional_errors,
            sequence_gap_count=observation.sequence_gap_count,
            quarantine_count=observation.quarantine_count,
            coverage_score=coverage.score,
            outage=observation.outage,
            venue=observation.venue,
        )
        self._telemetry_sink.record(telemetry)
        return assess_telemetry(telemetry, self._telemetry_policy)

    @staticmethod
    def _validate_coverage_capability(
        observation: SourceObservation,
        support_state: SupportState,
    ) -> None:
        matching = tuple(
            item
            for item in observation.coverage_inputs
            if item.source == observation.source.casefold()
        )
        if len(matching) != 1:
            raise ValueError(
                "coverage_inputs must contain exactly one observation source"
            )
        if matching[0].support_state is not support_state:
            raise ValueError(
                "coverage support state contradicts capability registry"
            )

    @staticmethod
    def _effective_source_health(
        observation: SourceObservation,
        telemetry_health: SourceHealthState,
    ) -> SourceHealthState:
        declared_health = next(
            item.health
            for item in observation.coverage_inputs
            if item.source == observation.source.casefold()
        )
        rank = {
            SourceHealthState.HEALTHY: 0,
            SourceHealthState.DEGRADED: 1,
            SourceHealthState.UNAVAILABLE: 2,
            SourceHealthState.QUARANTINED: 3,
        }
        return max((declared_health, telemetry_health), key=rank.__getitem__)

    @staticmethod
    def _result(
        status: ShadowPipelineStatus,
        raw_reference: LineageReference,
        capability_state: SupportState,
        coverage: CoverageSummary,
        telemetry: TelemetryAssessment,
        *,
        raw_append_result: AppendResult | None = None,
        normalized_reference: LineageReference | None = None,
        normalized_append_result: AppendResult | None = None,
        temporal: TemporalIntegrityResult | None = None,
        quality: DataQualityResult | None = None,
        runtime_key: RuntimeStateKey | None = None,
        runtime_projection_attempted: bool = False,
        runtime_projection_succeeded: bool = False,
        error_code: str | None = None,
    ) -> ShadowIngestionResult:
        return ShadowIngestionResult(
            mode=ShadowExecutionMode.SHADOW,
            status=status,
            raw_reference=raw_reference,
            raw_append_result=raw_append_result,
            normalized_reference=normalized_reference,
            normalized_append_result=normalized_append_result,
            capability_state=capability_state,
            coverage=coverage,
            temporal=temporal,
            quality=quality,
            telemetry=telemetry,
            runtime_key=runtime_key,
            runtime_projection_attempted=runtime_projection_attempted,
            runtime_projection_succeeded=runtime_projection_succeeded,
            error_code=error_code,
        )
