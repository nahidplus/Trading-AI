from datetime import datetime, timedelta, timezone

import pytest

from backend.domain.event_governance import (
    CriticalConfirmationBasis,
    EventAuditRecord,
    EventAuditStatus,
    EventRiskAction,
    EventSeverity,
    EventSourceTier,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)


def event(**overrides):
    values = {
        "event_id": "event-1",
        "source": "official-exchange-status",
        "source_reference": "provider:incident:1",
        "source_tier": EventSourceTier.TIER_0_DIRECT_OFFICIAL,
        "first_seen_at": NOW,
        "confirmed_at": NOW + timedelta(seconds=5),
        "status": EventAuditStatus.CONFIRMED,
        "affected_assets": ("BTC", "ETH"),
        "scope": "exchange-wide",
        "severity": EventSeverity.HIGH,
        "confidence": 0.95,
        "action": EventRiskAction.PENALTY,
    }
    values.update(overrides)
    return EventAuditRecord(**values)


def test_source_tier_taxonomy_is_stable_and_ordered():
    assert [tier.value for tier in EventSourceTier] == [0, 1, 2, 3]
    assert EventSourceTier.TIER_0_DIRECT_OFFICIAL < (
        EventSourceTier.TIER_3_VERIFIED_SECONDARY_MEDIA
    )


def test_confirmed_event_normalizes_assets_and_timestamps():
    record = event(affected_assets=("eth", "BTC"))

    assert record.affected_assets == ("BTC", "ETH")
    assert record.first_seen_at.tzinfo is timezone.utc
    assert record.confirmed_at >= record.first_seen_at


def test_tier_zero_or_one_can_directly_confirm_critical_freeze():
    record = event(
        severity=EventSeverity.CRITICAL,
        action=EventRiskAction.CRITICAL_FREEZE,
        critical_confirmation_basis=(
            CriticalConfirmationBasis.DIRECT_TIER_0_OR_1
        ),
    )

    assert record.action is EventRiskAction.CRITICAL_FREEZE


@pytest.mark.parametrize(
    "tier",
    [
        EventSourceTier.TIER_2_VERIFIED_NEWSWIRE,
        EventSourceTier.TIER_3_VERIFIED_SECONDARY_MEDIA,
    ],
)
def test_tier_two_or_three_cannot_trigger_critical_freeze_alone(tier):
    with pytest.raises(ValueError, match="corroboration"):
        event(
            source_tier=tier,
            severity=EventSeverity.CRITICAL,
            action=EventRiskAction.CRITICAL_FREEZE,
            critical_confirmation_basis=(
                CriticalConfirmationBasis.CORROBORATED_POLICY
            ),
        )


def test_tier_two_can_trigger_critical_freeze_with_policy_corroboration():
    record = event(
        source_tier=EventSourceTier.TIER_2_VERIFIED_NEWSWIRE,
        severity=EventSeverity.CRITICAL,
        action=EventRiskAction.CRITICAL_FREEZE,
        critical_confirmation_basis=(
            CriticalConfirmationBasis.CORROBORATED_POLICY
        ),
        corroborating_event_ids=("official-event-2",),
    )

    assert record.corroborating_event_ids == ("official-event-2",)


def test_discovery_record_cannot_claim_confirmation_or_critical_action():
    with pytest.raises(ValueError, match="discovered"):
        event(status=EventAuditStatus.DISCOVERED)

    discovered = event(
        status=EventAuditStatus.DISCOVERED,
        confirmed_at=None,
        action=EventRiskAction.NONE,
    )
    assert discovered.confirmed_at is None


def test_correction_is_a_new_append_only_record_referencing_original():
    correction = event(
        event_id="event-1-correction",
        status=EventAuditStatus.CORRECTED,
        corrects_event_id="event-1",
        revision_reason="asset scope corrected",
        action=EventRiskAction.NONE,
    )

    assert correction.event_id != correction.corrects_event_id
    assert correction.corrects_event_id == "event-1"


def test_retraction_requires_reference_and_reason():
    with pytest.raises(ValueError, match="retracted event requires"):
        event(status=EventAuditStatus.RETRACTED, action=EventRiskAction.NONE)

    retraction = event(
        event_id="event-1-retraction",
        status=EventAuditStatus.RETRACTED,
        retracts_event_id="event-1",
        revision_reason="official source retracted notice",
        action=EventRiskAction.NONE,
    )
    assert retraction.retracts_event_id == "event-1"


def test_confirmation_cannot_precede_first_seen():
    with pytest.raises(ValueError, match="cannot precede"):
        event(confirmed_at=NOW - timedelta(microseconds=1))


def test_critical_basis_cannot_leak_into_noncritical_action():
    with pytest.raises(ValueError, match="requires critical-freeze"):
        event(
            critical_confirmation_basis=(
                CriticalConfirmationBasis.DIRECT_TIER_0_OR_1
            )
        )
