import pytest

from backend.domain.production_readiness import (
    DEFAULT_RESOURCE_ENVELOPE,
    ResourceEnvelope,
    ResourceMeasurement,
    VenueDegradedMode,
    VenueModeInput,
    VenueModePolicy,
    VenueModeReason,
    VenueModeTracker,
    assess_venue_mode,
)


POLICY = VenueModePolicy(
    normal_coverage_threshold=0.8,
    cross_venue_coverage_floor=0.6,
    no_trade_coverage_floor=0.4,
)


def venue_input(**overrides):
    values = {
        "eligible_notional_coverage": 0.9,
        "healthy_reference_venues": 2,
        "expected_reference_venues": 2,
    }
    values.update(overrides)
    return VenueModeInput(**values)


def test_default_resource_envelope_matches_blueprint_capacity():
    envelope = DEFAULT_RESOURCE_ENVELOPE

    assert envelope.active_universe_size == 50
    assert envelope.buffer_first_rank == 51
    assert envelope.buffer_last_rank == 75
    assert envelope.analyzed_capacity >= 100
    assert set(envelope.required_measurements) == set(ResourceMeasurement)


def test_resource_measurement_plan_is_deduplicated_and_deterministic():
    envelope = ResourceEnvelope(
        50,
        51,
        75,
        100,
        (
            ResourceMeasurement.CPU,
            ResourceMeasurement.NETWORK,
            ResourceMeasurement.CPU,
        ),
    )

    assert envelope.required_measurements == (
        ResourceMeasurement.CPU,
        ResourceMeasurement.NETWORK,
    )


def test_healthy_reference_and_notional_coverage_is_normal():
    result = assess_venue_mode(venue_input(), POLICY)

    assert result.mode is VenueDegradedMode.NORMAL
    assert result.reasons == ()


def test_reference_loss_with_sufficient_coverage_is_degraded():
    result = assess_venue_mode(
        venue_input(healthy_reference_venues=1),
        POLICY,
    )

    assert result.mode is VenueDegradedMode.DEGRADED
    assert result.reasons == (VenueModeReason.REFERENCE_VENUE_UNAVAILABLE,)


def test_raw_venue_count_cannot_override_low_notional_coverage():
    result = assess_venue_mode(
        venue_input(
            eligible_notional_coverage=0.5,
            healthy_reference_venues=5,
            expected_reference_venues=5,
        ),
        POLICY,
    )

    assert result.mode is VenueDegradedMode.SUPPRESS_CROSS_VENUE
    assert result.reasons == (
        VenueModeReason.CROSS_VENUE_COVERAGE_FLOOR_BREACHED,
    )


def test_unresolved_disagreement_suppresses_cross_venue_evidence():
    result = assess_venue_mode(
        venue_input(unresolved_cross_venue_disagreement=True),
        POLICY,
    )

    assert result.mode is VenueDegradedMode.SUPPRESS_CROSS_VENUE
    assert result.reasons == (VenueModeReason.UNRESOLVED_DISAGREEMENT,)


@pytest.mark.parametrize(
    "overrides",
    [
        {"eligible_notional_coverage": 0.39},
        {"healthy_reference_venues": 0},
        {"critical_integrity_failure": True},
        {"multiple_critical_feeds_unavailable": True},
    ],
)
def test_critical_failure_conditions_produce_no_trade(overrides):
    result = assess_venue_mode(venue_input(**overrides), POLICY)

    assert result.mode is VenueDegradedMode.NO_TRADE


def test_worsening_is_immediate_but_recovery_requires_persistence():
    tracker = VenueModeTracker(POLICY, recovery_observations=2)
    assert tracker.update(venue_input()).mode is VenueDegradedMode.NORMAL

    outage = tracker.update(
        venue_input(multiple_critical_feeds_unavailable=True)
    )
    first_recovery = tracker.update(venue_input())
    second_recovery = tracker.update(venue_input())

    assert outage.mode is VenueDegradedMode.NO_TRADE
    assert first_recovery.mode is VenueDegradedMode.NO_TRADE
    assert second_recovery.mode is VenueDegradedMode.NORMAL


def test_recovery_target_change_resets_hysteresis_counter():
    tracker = VenueModeTracker(POLICY, recovery_observations=2)
    tracker.update(venue_input(multiple_critical_feeds_unavailable=True))
    tracker.update(venue_input())

    changed_target = tracker.update(
        venue_input(eligible_notional_coverage=0.7)
    )
    still_waiting = tracker.update(
        venue_input(eligible_notional_coverage=0.7)
    )

    assert changed_target.mode is VenueDegradedMode.NO_TRADE
    assert still_waiting.mode is VenueDegradedMode.DEGRADED


def test_invalid_threshold_order_is_rejected():
    with pytest.raises(ValueError, match="no_trade < cross_venue < normal"):
        VenueModePolicy(0.8, 0.4, 0.6)
