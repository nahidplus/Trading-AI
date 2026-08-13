"""Offline tests for the OI source-native feature policy contract."""

import dataclasses
import json

import pytest

from backend.domain.oi_policy import (
    OI_FEATURE_POLICY_SCHEMA_VERSION,
    OI_SOURCE_METRIC,
    OI_UNKNOWN_UNIT_STATUS,
    OIForbiddenTransformation,
    OIFeatureAssessment,
    OIFeatureMetadata,
    OIFeaturePolicy,
    OIMeasurementSemantics,
    OITransformation,
    default_oi_feature_policy,
    streams_can_be_merged,
)


def feature(
    transformation,
    *,
    feature_name="oi_momentum",
    source_metric=OI_SOURCE_METRIC,
    source_unit_status=OI_UNKNOWN_UNIT_STATUS,
    semantics=OIMeasurementSemantics.CURRENT_SNAPSHOT,
    policy_version=OI_FEATURE_POLICY_SCHEMA_VERSION,
    unit_invariant=True,
    approved=True,
):
    return OIFeatureMetadata(
        feature_name=feature_name,
        source_metric=source_metric,
        source_unit_status=source_unit_status,
        measurement_semantics=semantics,
        transformation=transformation,
        policy_version=policy_version,
        unit_invariant=unit_invariant,
        approved=approved,
    )


def test_policy_object_creation_has_full_allowlist_and_denylist():
    policy = default_oi_feature_policy()

    assert policy.schema_version == OI_FEATURE_POLICY_SCHEMA_VERSION
    assert policy.source_metric == "open_interest"
    assert policy.source_unit_status == "unknown"
    assert len(policy.allowed_transformations) == 8
    assert len(policy.forbidden_transformations) == 10
    for transformation in OITransformation:
        assert policy.is_allowed(transformation)
        assert not policy.is_forbidden(transformation)
    for forbidden in OIForbiddenTransformation:
        assert policy.is_forbidden(forbidden)
        assert not policy.is_allowed(forbidden)


def test_serialization_round_trip_for_policy_metadata_and_assessment():
    policy = default_oi_feature_policy()
    metadata = feature(OITransformation.Z_SCORE)
    assessment = policy.evaluate(metadata)

    assert OIFeaturePolicy.from_dict(policy.to_dict()) == policy
    assert OIFeaturePolicy.from_json(policy.to_json()) == policy
    assert OIFeatureMetadata.from_dict(metadata.to_dict()) == metadata
    assert OIFeatureMetadata.from_json(metadata.to_json()) == metadata
    assert OIFeatureAssessment.from_dict(assessment.to_dict()) == assessment
    assert OIFeatureAssessment.from_json(assessment.to_json()) == assessment

    policy_blob = json.loads(policy.to_json())
    assert policy_blob["schema_version"] == "1.0"
    assert list(policy_blob) == sorted(policy_blob)


def test_metadata_serialization_rejects_missing_and_unknown_fields():
    payload = feature(OITransformation.RELATIVE_CHANGE).to_dict()
    del payload["feature_name"]
    with pytest.raises(ValueError, match="missing fields"):
        OIFeatureMetadata.from_dict(payload)

    payload = feature(OITransformation.RELATIVE_CHANGE).to_dict()
    payload["extra"] = True
    with pytest.raises(ValueError, match="unknown fields"):
        OIFeatureMetadata.from_dict(payload)

    payload = feature(OITransformation.RELATIVE_CHANGE).to_dict()
    payload["measurement_semantics"] = "invalid"
    with pytest.raises(ValueError, match="invalid measurement semantics"):
        OIFeatureMetadata.from_dict(payload)


@pytest.mark.parametrize(
    "transformation",
    (
        OITransformation.RELATIVE_CHANGE,
        OITransformation.PERCENT_CHANGE,
        OITransformation.RELATIVE_VELOCITY,
        OITransformation.RELATIVE_ACCELERATION,
        OITransformation.Z_SCORE,
        OITransformation.PERCENTILE_RANK,
        OITransformation.WITHIN_SYMBOL_ANOMALY,
        OITransformation.NORMALIZED_CROSS_SYMBOL_COMPARISON,
    ),
)
def test_allowed_transformation_is_accepted(transformation):
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(feature(transformation))

    assert assessment.approved is True
    assert assessment.reasons == ()
    assert assessment.is_approved


@pytest.mark.parametrize("forbidden", OIForbiddenTransformation)
def test_forbidden_transformation_is_rejected(forbidden):
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(feature(forbidden))

    assert assessment.approved is False
    assert any("forbidden transformation" in reason for reason in assessment.reasons)


def test_unknown_transformation_is_rejected_explicitly():
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(feature("oi_linear_regression"))

    assert assessment.approved is False
    assert any("unknown transformation" in reason for reason in assessment.reasons)


def test_non_oi_metric_is_rejected():
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(
        feature(OITransformation.Z_SCORE, source_metric="funding_rate")
    )

    assert assessment.approved is False
    assert any("source_metric" in reason for reason in assessment.reasons)


def test_missing_unknown_unit_marker_is_rejected():
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(
        feature(OITransformation.Z_SCORE, source_unit_status="dimensionless")
    )

    assert assessment.approved is False
    assert any("source_unit_status" in reason for reason in assessment.reasons)


def test_unit_invariant_false_is_rejected():
    policy = default_oi_feature_policy()

    assessment = policy.evaluate(
        feature(OITransformation.RELATIVE_CHANGE, unit_invariant=False)
    )

    assert assessment.approved is False
    assert any("unit_invariant" in reason for reason in assessment.reasons)


def test_current_snapshot_and_historical_period_are_treated_separately():
    policy = default_oi_feature_policy()

    snapshot = feature(
        OITransformation.PERCENT_CHANGE,
        semantics=OIMeasurementSemantics.CURRENT_SNAPSHOT,
        feature_name="oi_snapshot_change",
    )
    historical = feature(
        OITransformation.PERCENT_CHANGE,
        semantics=OIMeasurementSemantics.HISTORICAL_PERIOD,
        feature_name="oi_hist_change",
    )

    assert snapshot.measurement_semantics is OIMeasurementSemantics.CURRENT_SNAPSHOT
    assert historical.measurement_semantics is OIMeasurementSemantics.HISTORICAL_PERIOD
    assert snapshot != historical
    assert policy.evaluate(snapshot).approved is True
    assert policy.evaluate(historical).approved is True
    assert (
        streams_can_be_merged(
            OIMeasurementSemantics.CURRENT_SNAPSHOT,
            OIMeasurementSemantics.HISTORICAL_PERIOD,
        )
        is False
    )
    assert (
        streams_can_be_merged(
            OIMeasurementSemantics.CURRENT_SNAPSHOT,
            OIMeasurementSemantics.CURRENT_SNAPSHOT,
        )
        is True
    )

    merge = policy.evaluate(
        feature(
            OIForbiddenTransformation.CURRENT_HISTORICAL_STREAM_MERGE,
            feature_name="oi_merged",
        )
    )
    assert merge.approved is False
    assert any("forbidden transformation" in reason for reason in merge.reasons)


def test_policy_version_is_explicit_and_must_match():
    policy = default_oi_feature_policy()

    assert policy.schema_version == "1.0"
    mismatch = policy.evaluate(
        feature(
            OITransformation.Z_SCORE,
            policy_version="2.0",
        )
    )
    assert mismatch.approved is False
    assert any("policy_version" in reason for reason in mismatch.reasons)

    from backend.domain import OI_FEATURE_POLICY_SCHEMA_VERSION as exported_version

    assert exported_version == "1.0"


def test_policy_and_metadata_are_frozen_and_immutable():
    policy = default_oi_feature_policy()
    metadata = feature(OITransformation.Z_SCORE)

    assert dataclasses.is_dataclass(policy)
    assert dataclasses.is_dataclass(metadata)
    assert "__slots__" in type(policy).__dict__
    assert "__slots__" in type(metadata).__dict__

    with pytest.raises(dataclasses.FrozenInstanceError):
        policy.source_metric = "funding_rate"
    with pytest.raises(dataclasses.FrozenInstanceError):
        metadata.approved = True


def test_assessment_overrides_declared_approved_flag():
    policy = default_oi_feature_policy()

    # Declared approved=True but policy rejects: assessment is authoritative.
    rejected = policy.evaluate(
        feature(
            OIForbiddenTransformation.LIQUIDATION_INFERENCE,
            feature_name="oi_liquidation_hint",
            approved=True,
        )
    )
    assert rejected.approved is False
    assert rejected.feature_name == "oi_liquidation_hint"

    # Declared approved=False but policy accepts: assessment approves.
    accepted = policy.evaluate(
        feature(OITransformation.Z_SCORE, feature_name="oi_z", approved=False)
    )
    assert accepted.approved is True
    assert accepted.reasons == ()


def test_policy_symbols_are_reexported_from_backend_domain():
    from backend.domain import (  # noqa: F401
        OIForbiddenTransformation,
        OIFeatureAssessment,
        OIFeatureMetadata,
        OIFeaturePolicy,
        OIMeasurementSemantics,
        OITransformation,
        default_oi_feature_policy,
        streams_can_be_merged,
    )
    import backend.domain as domain

    exported = set(domain.__all__)
    for name in (
        "OIForbiddenTransformation",
        "OIFeatureAssessment",
        "OIFeatureMetadata",
        "OIFeaturePolicy",
        "OIMeasurementSemantics",
        "OITransformation",
        "default_oi_feature_policy",
        "streams_can_be_merged",
    ):
        assert name in exported
    assert domain.default_oi_feature_policy() == default_oi_feature_policy()


def test_evaluate_requires_metadata_and_constructor_rejects_bad_types():
    policy = default_oi_feature_policy()

    with pytest.raises(TypeError, match="OIFeatureMetadata"):
        policy.evaluate({"feature_name": "x"})
    with pytest.raises(TypeError, match="measurement_semantics"):
        feature(OITransformation.Z_SCORE, semantics="current_snapshot")
    with pytest.raises(ValueError, match="non-empty"):
        feature("")
    with pytest.raises(ValueError, match="non-empty"):
        OIFeatureMetadata(
            feature_name="",
            source_metric=OI_SOURCE_METRIC,
            source_unit_status=OI_UNKNOWN_UNIT_STATUS,
            measurement_semantics=OIMeasurementSemantics.CURRENT_SNAPSHOT,
            transformation="z_score",
            policy_version="1.0",
            unit_invariant=True,
        )
