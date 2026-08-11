"""Explicitly opt-in shadow canonical-ingestion orchestration."""

from backend.ingestion.shadow_pipeline import (
    NormalizationError,
    NormalizationResult,
    NormalizedRuntimeProjectionSource,
    ObservationNormalizer,
    ShadowExecutionMode,
    ShadowIngestionPipeline,
    ShadowIngestionResult,
    ShadowPipelineStatus,
    SourceObservation,
    canonical_runtime_value,
)

__all__ = (
    "NormalizationError",
    "NormalizationResult",
    "NormalizedRuntimeProjectionSource",
    "ObservationNormalizer",
    "ShadowExecutionMode",
    "ShadowIngestionPipeline",
    "ShadowIngestionResult",
    "ShadowPipelineStatus",
    "SourceObservation",
    "canonical_runtime_value",
)
