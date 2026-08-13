"""OI source-native feature policy contract.

Offline, read-only guard that prevents future Trading-AI feature development
from consuming Binance Open Interest unsafely while ``open_interest`` remains
UNSUPPORTED. This module performs no I/O, creates no state, and changes no
capability, evidence, or unit contracts.

The two Binance OI streams (instant snapshot vs period aggregate) are
represented separately and must never silently merge. Only unit-invariant
transformations are allowed; everything else is explicitly rejected.
``approved`` on feature metadata is declared intent; ``OIFeaturePolicy.evaluate``
is authoritative.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping

OI_FEATURE_POLICY_SCHEMA_VERSION = "1.0"
OI_SOURCE_METRIC = "open_interest"
OI_UNKNOWN_UNIT_STATUS = "unknown"


class OIMeasurementSemantics(str, Enum):
    """Distinct measurement semantics of the two Binance OI streams."""

    CURRENT_SNAPSHOT = "current_snapshot"
    HISTORICAL_PERIOD = "historical_period"


class OITransformation(str, Enum):
    """Unit-invariant OI transformations that may be consumed as features."""

    RELATIVE_CHANGE = "relative_change"
    PERCENT_CHANGE = "percent_change"
    RELATIVE_VELOCITY = "relative_velocity"
    RELATIVE_ACCELERATION = "relative_acceleration"
    Z_SCORE = "z_score"
    PERCENTILE_RANK = "percentile_rank"
    WITHIN_SYMBOL_ANOMALY = "within_symbol_anomaly"
    NORMALIZED_CROSS_SYMBOL_COMPARISON = "normalized_cross_symbol_comparison"


class OIForbiddenTransformation(str, Enum):
    """Unit-dependent OI operations that must never reach the signal engine."""

    ABSOLUTE_LEVEL_THRESHOLD = "absolute_level_threshold"
    CONTRACT_COUNT_INTERPRETATION = "contract_count_interpretation"
    BASE_ASSET_CONVERSION = "base_asset_conversion"
    QUOTE_NOTIONAL_CONVERSION = "quote_notional_conversion"
    OI_TIMES_PRICE = "oi_times_price"
    LEVERAGE_ESTIMATION = "leverage_estimation"
    LIQUIDATION_INFERENCE = "liquidation_inference"
    ABSOLUTE_CROSS_SYMBOL_OI_COMPARISON = "absolute_cross_symbol_oi_comparison"
    ABSOLUTE_CROSS_VENUE_OI_COMPARISON = "absolute_cross_venue_oi_comparison"
    CURRENT_HISTORICAL_STREAM_MERGE = "current_historical_stream_merge"


_ALLOWED = tuple(OITransformation)
_FORBIDDEN = tuple(OIForbiddenTransformation)

_METADATA_FIELDS = frozenset(
    {
        "feature_name",
        "source_metric",
        "source_unit_status",
        "measurement_semantics",
        "transformation",
        "policy_version",
        "unit_invariant",
        "approved",
        "schema_version",
    }
)
_ASSESSMENT_FIELDS = frozenset({"feature_name", "approved", "reasons"})
_POLICY_FIELDS = frozenset(
    {
        "schema_version",
        "source_metric",
        "source_unit_status",
        "allowed_transformations",
        "forbidden_transformations",
        "declaration_source",
        "declaration_version",
    }
)


def _transformation_token(value: OITransformation | OIForbiddenTransformation | str) -> str:
    if isinstance(value, (OITransformation, OIForbiddenTransformation)):
        return value.value
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized:
            raise ValueError("transformation must be a non-empty token")
        return normalized
    raise TypeError("transformation must be an OI transformation or a string")


@dataclass(frozen=True, slots=True)
class OIFeatureMetadata:
    """Declared metadata for one future derived OI feature."""

    feature_name: str
    source_metric: str
    source_unit_status: str
    measurement_semantics: OIMeasurementSemantics
    transformation: str
    policy_version: str
    unit_invariant: bool
    approved: bool = False
    schema_version: str = OI_FEATURE_POLICY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != OI_FEATURE_POLICY_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{OI_FEATURE_POLICY_SCHEMA_VERSION!r} for OIFeatureMetadata"
            )
        if not isinstance(self.measurement_semantics, OIMeasurementSemantics):
            raise TypeError(
                "measurement_semantics must be an OIMeasurementSemantics"
            )
        for field_name in (
            "feature_name",
            "source_metric",
            "source_unit_status",
            "policy_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
        for field_name in ("unit_invariant", "approved"):
            if not isinstance(getattr(self, field_name), bool):
                raise TypeError(f"{field_name} must be a boolean")
        object.__setattr__(
            self,
            "transformation",
            _transformation_token(self.transformation),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "source_metric": self.source_metric,
            "source_unit_status": self.source_unit_status,
            "measurement_semantics": self.measurement_semantics.value,
            "transformation": self.transformation,
            "policy_version": self.policy_version,
            "unit_invariant": self.unit_invariant,
            "approved": self.approved,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OIFeatureMetadata:
        _validate_mapping_fields(payload, _METADATA_FIELDS, "oi feature metadata")
        try:
            semantics = OIMeasurementSemantics(payload["measurement_semantics"])
        except (TypeError, ValueError) as error:
            raise ValueError(
                "payload contains an invalid measurement semantics"
            ) from error
        return cls(
            feature_name=payload["feature_name"],
            source_metric=payload["source_metric"],
            source_unit_status=payload["source_unit_status"],
            measurement_semantics=semantics,
            transformation=payload["transformation"],
            policy_version=payload["policy_version"],
            unit_invariant=payload["unit_invariant"],
            approved=payload["approved"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> OIFeatureMetadata:
        return cls.from_dict(_decode_json_object(payload, "oi feature metadata"))


@dataclass(frozen=True, slots=True)
class OIFeatureAssessment:
    """Authoritative policy verdict for one OI feature metadata declaration."""

    feature_name: str
    approved: bool
    reasons: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.feature_name, str) or not self.feature_name.strip():
            raise ValueError("feature_name must be a non-empty string")
        if not isinstance(self.approved, bool):
            raise TypeError("approved must be a boolean")
        if not isinstance(self.reasons, tuple) or any(
            not isinstance(reason, str) for reason in self.reasons
        ):
            raise TypeError("reasons must be a tuple of strings")

    @property
    def is_approved(self) -> bool:
        return self.approved

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "approved": self.approved,
            "reasons": list(self.reasons),
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OIFeatureAssessment:
        _validate_mapping_fields(payload, _ASSESSMENT_FIELDS, "oi feature assessment")
        reasons_payload = payload["reasons"]
        if not isinstance(reasons_payload, list):
            raise TypeError("serialized reasons must be a list")
        if not all(isinstance(reason, str) for reason in reasons_payload):
            raise TypeError("serialized reasons must contain only strings")
        return cls(
            feature_name=payload["feature_name"],
            approved=payload["approved"],
            reasons=tuple(reasons_payload),
        )

    @classmethod
    def from_json(cls, payload: str) -> OIFeatureAssessment:
        return cls.from_dict(_decode_json_object(payload, "oi feature assessment"))


@dataclass(frozen=True, slots=True)
class OIFeaturePolicy:
    """Immutable versioned policy that guards all future OI feature use."""

    declaration_source: str
    declaration_version: str
    schema_version: str = OI_FEATURE_POLICY_SCHEMA_VERSION
    source_metric: str = OI_SOURCE_METRIC
    source_unit_status: str = OI_UNKNOWN_UNIT_STATUS
    allowed_transformations: tuple[OITransformation, ...] = _ALLOWED
    forbidden_transformations: tuple[OIForbiddenTransformation, ...] = _FORBIDDEN

    def __post_init__(self) -> None:
        if self.schema_version != OI_FEATURE_POLICY_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{OI_FEATURE_POLICY_SCHEMA_VERSION!r} for OIFeaturePolicy"
            )
        for field_name in (
            "declaration_source",
            "declaration_version",
            "source_metric",
            "source_unit_status",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
        if not isinstance(self.allowed_transformations, tuple) or any(
            not isinstance(item, OITransformation) for item in self.allowed_transformations
        ):
            raise TypeError(
                "allowed_transformations must be an OITransformation tuple"
            )
        if not self.allowed_transformations:
            raise ValueError("allowed_transformations must not be empty")
        if len(set(self.allowed_transformations)) != len(self.allowed_transformations):
            raise ValueError("allowed_transformations must not contain duplicates")
        if not isinstance(self.forbidden_transformations, tuple) or any(
            not isinstance(item, OIForbiddenTransformation)
            for item in self.forbidden_transformations
        ):
            raise TypeError(
                "forbidden_transformations must be an OIForbiddenTransformation tuple"
            )
        if not self.forbidden_transformations:
            raise ValueError("forbidden_transformations must not be empty")
        if len(set(self.forbidden_transformations)) != len(
            self.forbidden_transformations
        ):
            raise ValueError(
                "forbidden_transformations must not contain duplicates"
            )
        allowed_tokens = {item.value for item in self.allowed_transformations}
        forbidden_tokens = {item.value for item in self.forbidden_transformations}
        overlap = allowed_tokens & forbidden_tokens
        if overlap:
            raise ValueError(
                "allowed and forbidden transformations overlap: "
                + ", ".join(sorted(overlap))
            )

    def is_allowed(self, transformation: OITransformation | str) -> bool:
        token = _transformation_token(transformation)
        return any(item.value == token for item in self.allowed_transformations)

    def is_forbidden(
        self,
        transformation: OIForbiddenTransformation | str,
    ) -> bool:
        token = _transformation_token(transformation)
        return any(item.value == token for item in self.forbidden_transformations)

    def evaluate(self, metadata: OIFeatureMetadata) -> OIFeatureAssessment:
        """Return the authoritative approval verdict for a feature declaration."""

        if not isinstance(metadata, OIFeatureMetadata):
            raise TypeError("metadata must be an OIFeatureMetadata")
        reasons: list[str] = []
        if metadata.source_metric != self.source_metric:
            reasons.append(
                f"source_metric must be {self.source_metric!r}"
            )
        if metadata.source_unit_status != self.source_unit_status:
            reasons.append(
                f"source_unit_status must be {self.source_unit_status!r}"
            )
        if metadata.policy_version != self.schema_version:
            reasons.append(
                f"policy_version must be {self.schema_version!r}"
            )
        if metadata.unit_invariant is not True:
            reasons.append("unit_invariant must be true")
        token = metadata.transformation
        if self.is_forbidden(token):
            reasons.append(f"forbidden transformation: {token}")
        elif not self.is_allowed(token):
            reasons.append(f"unknown transformation: {token}")
        return OIFeatureAssessment(
            feature_name=metadata.feature_name,
            approved=not reasons,
            reasons=tuple(reasons),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "source_metric": self.source_metric,
            "source_unit_status": self.source_unit_status,
            "allowed_transformations": [
                item.value for item in self.allowed_transformations
            ],
            "forbidden_transformations": [
                item.value for item in self.forbidden_transformations
            ],
            "declaration_source": self.declaration_source,
            "declaration_version": self.declaration_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OIFeaturePolicy:
        _validate_mapping_fields(payload, _POLICY_FIELDS, "oi feature policy")
        allowed_payload = payload["allowed_transformations"]
        forbidden_payload = payload["forbidden_transformations"]
        if not isinstance(allowed_payload, list):
            raise TypeError("serialized allowed_transformations must be a list")
        if not isinstance(forbidden_payload, list):
            raise TypeError("serialized forbidden_transformations must be a list")
        try:
            allowed = tuple(OITransformation(item) for item in allowed_payload)
            forbidden = tuple(
                OIForbiddenTransformation(item) for item in forbidden_payload
            )
        except (TypeError, ValueError) as error:
            raise ValueError(
                "payload contains an invalid transformation"
            ) from error
        return cls(
            declaration_source=payload["declaration_source"],
            declaration_version=payload["declaration_version"],
            schema_version=payload["schema_version"],
            source_metric=payload["source_metric"],
            source_unit_status=payload["source_unit_status"],
            allowed_transformations=allowed,
            forbidden_transformations=forbidden,
        )

    @classmethod
    def from_json(cls, payload: str) -> OIFeaturePolicy:
        return cls.from_dict(_decode_json_object(payload, "oi feature policy"))


def default_oi_feature_policy() -> OIFeaturePolicy:
    """Return the canonical policy: full allowlist and full denylist."""

    return OIFeaturePolicy(
        declaration_source="backend:domain:oi_policy:default",
        declaration_version=OI_FEATURE_POLICY_SCHEMA_VERSION,
    )


def streams_can_be_merged(
    first: OIMeasurementSemantics,
    second: OIMeasurementSemantics,
) -> bool:
    """Return True only when both measurements come from the same stream."""

    if not isinstance(first, OIMeasurementSemantics):
        raise TypeError("first must be an OIMeasurementSemantics")
    if not isinstance(second, OIMeasurementSemantics):
        raise TypeError("second must be an OIMeasurementSemantics")
    return first is second


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _decode_json_object(payload: str, label: str) -> dict[str, Any]:
    if not isinstance(payload, str):
        raise TypeError("payload must be a JSON string")
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise ValueError(f"{label} JSON must contain an object")
    return decoded


def _validate_mapping_fields(
    payload: Mapping[str, Any],
    expected_fields: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    payload_fields = set(payload)
    missing_fields = expected_fields - payload_fields
    unknown_fields = payload_fields - expected_fields
    if missing_fields:
        raise ValueError(
            f"{label} payload is missing fields: "
            + ", ".join(sorted(missing_fields))
        )
    if unknown_fields:
        raise ValueError(
            f"{label} payload has unknown fields: "
            + ", ".join(sorted(str(field) for field in unknown_fields))
        )
