from dataclasses import FrozenInstanceError

import pytest

from backend.domain import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CapabilityRecord,
    CapabilityRegistry,
    CapabilityUnavailableError,
    DuplicateCapabilityError,
    HistoryAvailability,
    MarketType,
    RetentionPolicy,
    SupportState,
)


def identity(metric="klines", **overrides):
    values = {
        "venue": "binance",
        "market_type": MarketType.PERPETUAL,
        "metric": metric,
    }
    values.update(overrides)
    return CapabilityIdentity(**values)


def record(metric="klines", support_state=SupportState.SUPPORTED, **overrides):
    values = {
        "identity": identity(metric),
        "support_state": support_state,
        "methods": (
            (AcquisitionMethod.REST,)
            if support_state is SupportState.SUPPORTED
            else ()
        ),
        "retention": RetentionPolicy(HistoryAvailability.HISTORICAL_REPLAY),
        "authentication": AuthenticationRequirement.PUBLIC,
        "access_cost": AccessCostClass.FREE,
        "declaration_source": "fixture.domain",
        "declaration_version": "1.0",
    }
    values.update(overrides)
    return CapabilityRecord(**values)


def test_valid_supported_capability():
    capability = record()

    assert capability.support_state is SupportState.SUPPORTED
    assert capability.is_supported
    assert capability.require_supported() is capability


@pytest.mark.parametrize(
    "support_state",
    [SupportState.UNSUPPORTED, SupportState.UNKNOWN],
)
def test_valid_non_supported_capability_is_explicit(support_state):
    capability = record(
        support_state=support_state,
        retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
        authentication=AuthenticationRequirement.UNKNOWN,
        access_cost=AccessCostClass.UNKNOWN,
    )

    assert not capability.is_supported
    with pytest.raises(CapabilityUnavailableError, match=support_state.value):
        capability.require_supported()


def test_capability_identity_is_stable_and_normalized():
    capability_identity = identity(
        metric=" TICKER_24HR ",
        venue=" Binance ",
    )

    assert capability_identity.metric == "ticker_24hr"
    assert capability_identity.canonical_id == (
        "capability:1.0:binance:perpetual:ticker_24hr"
    )
    assert CapabilityIdentity.from_json(
        capability_identity.to_json()
    ) == capability_identity


def test_record_serialization_and_deserialization_are_stable():
    capability = record(
        methods=(AcquisitionMethod.WEBSOCKET, AcquisitionMethod.REST),
        limitations=("Second limitation.", "First limitation."),
        notes="Human context only.",
    )

    assert capability.to_dict()["methods"] == ["rest", "websocket"]
    assert capability.to_json() == capability.to_json()
    assert CapabilityRecord.from_dict(capability.to_dict()) == capability
    assert CapabilityRecord.from_json(capability.to_json()) == capability


def test_registry_enumeration_is_deterministic():
    registry = CapabilityRegistry(
        name="fixture.registry",
        version="1.0",
        records=(record("ticker_24hr"), record("klines")),
    )

    assert [item.identity.metric for item in registry] == [
        "klines",
        "ticker_24hr",
    ]
    assert CapabilityRegistry.from_json(registry.to_json()) == registry


def test_registry_exact_lookup_returns_declared_record():
    capability = record()
    registry = CapabilityRegistry("fixture.registry", "1.0", (capability,))

    assert registry.lookup(capability.identity) is capability


def test_missing_lookup_resolves_to_unknown_not_supported():
    registry = CapabilityRegistry("fixture.registry", "1.0", ())
    missing_identity = identity("open_interest")

    assert registry.lookup(missing_identity) is None
    resolved = registry.resolve(missing_identity)
    assert resolved.support_state is SupportState.UNKNOWN
    assert not resolved.is_supported


def test_duplicate_identity_raises_instead_of_overwriting():
    first = record(notes="First declaration.")
    conflicting = record(notes="Conflicting declaration.")

    with pytest.raises(DuplicateCapabilityError, match="duplicate capability"):
        CapabilityRegistry(
            "fixture.registry",
            "1.0",
            (first, conflicting),
        )


def test_unsupported_capability_cannot_declare_observation_method():
    with pytest.raises(ValueError, match="cannot declare acquisition methods"):
        record(
            support_state=SupportState.UNSUPPORTED,
            methods=(AcquisitionMethod.REST,),
            retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
        )


def test_acquisition_methods_are_exchange_neutral_and_serializable():
    capability = record(
        methods=(AcquisitionMethod.DERIVED, AcquisitionMethod.FILE_OR_DATASET),
    )

    assert capability.to_dict()["methods"] == ["derived", "file_or_dataset"]


def test_bounded_retention_has_exact_seconds_semantics():
    retention = RetentionPolicy(
        HistoryAvailability.BOUNDED,
        lookback_seconds=86_400,
    )

    assert retention.to_dict() == {
        "availability": "bounded",
        "lookback_seconds": 86_400,
    }
    assert RetentionPolicy.from_dict(retention.to_dict()) == retention
    assert RetentionPolicy.from_json(retention.to_json()) == retention
    with pytest.raises(ValueError, match="positive lookback_seconds"):
        RetentionPolicy(HistoryAvailability.BOUNDED)
    with pytest.raises(ValueError, match="only valid for bounded"):
        RetentionPolicy(HistoryAvailability.UNKNOWN, lookback_seconds=1)


def test_authentication_and_access_cost_are_separate_semantics():
    capability = record(
        authentication=AuthenticationRequirement.AUTHENTICATED,
        access_cost=AccessCostClass.LICENSED,
    )

    payload = capability.to_dict()
    assert payload["authentication"] == "authenticated"
    assert payload["access_cost"] == "licensed"


def test_notes_and_limitations_do_not_determine_machine_support_state():
    capability = record(
        support_state=SupportState.UNSUPPORTED,
        retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
        notes="This sentence says supported but is not machine state.",
        limitations=("Human-readable context.",),
    )

    assert "supported" in capability.notes
    assert capability.support_state is SupportState.UNSUPPORTED
    assert not capability.is_supported


def test_registry_startup_report_is_structured_and_deterministic():
    registry = CapabilityRegistry(
        "fixture.registry",
        "1.0",
        (record(),),
    )

    report = registry.startup_report()
    assert report == registry.startup_report()
    assert report[0]["venue"] == "binance"
    assert report[0]["history_availability"] == "historical_replay"
    assert report[0]["support_state"] == "supported"


def test_capability_records_and_registry_are_immutable():
    capability = record()
    registry = CapabilityRegistry("fixture.registry", "1.0", (capability,))

    with pytest.raises(FrozenInstanceError):
        capability.notes = "changed"
    with pytest.raises(FrozenInstanceError):
        registry.version = "2.0"
