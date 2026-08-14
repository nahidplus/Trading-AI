from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.domain import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CapabilitySnapshot,
    CapabilitySourceState,
    CanonicalMarketMetadata,
    CanonicalQuantity,
    CanonicalUnit,
    ContractEligibilityClass,
    ContractForm,
    DuplicateTurnoverObservationError,
    EvidenceStatus,
    HardIneligibilityRule,
    ListingExpiryInfo,
    LogicalMarketKey,
    MarketLifecycleStatus,
    MarketType,
    NativeTurnoverSemantic,
    OperationIdentity,
    OperationProfile,
    RateLimitConstraint,
    RateLimitScope,
    SelectionMembershipState,
    SelectionReason,
    SourceHealthState,
    SupportState,
    TurnoverNormalizationMethod,
    TurnoverObservation,
    TurnoverWindow,
    UnknownValue,
    UniverseEngine,
    UniverseSelectionConfig,
    UniverseSourceHealth,
    WindowKind,
)
from backend.domain.instrument import InstrumentIdentity


T0 = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


def instrument(venue, base="BTC", quote="USDT"):
    return InstrumentIdentity(
        venue=venue,
        market_type=MarketType.PERPETUAL,
        base_asset=base,
        quote_asset=quote,
        venue_symbol=f"{base}{quote}-{venue}",
    )


def metadata(venue, base="BTC", quote="USDT", *, active=True, perpetual=True, settle="USDT"):
    return CanonicalMarketMetadata(
        instrument=instrument(venue, base, quote),
        venue_market_id=f"{base}-{quote}-{venue}",
        settle_asset=settle,
        lifecycle_status=MarketLifecycleStatus.ACTIVE if active else MarketLifecycleStatus.DELISTED,
        contract_form=ContractForm.LINEAR,
        perpetual=perpetual,
        listing_expiry=ListingExpiryInfo(UnknownValue.UNKNOWN, UnknownValue.UNKNOWN),
        contract_specification_reference=UnknownValue.UNKNOWN,
        source_metadata_reference=UnknownValue.UNKNOWN,
        event_time=T0,
        available_at=T0,
        received_at=T0,
        raw_lineage_reference=UnknownValue.UNKNOWN,
        parser_version="metadata-v1",
    )


def observation(item, value, *, source=None, semantic=NativeTurnoverSemantic.QUOTE_NOTIONAL, unit=None, normalized=None, window="rolling-24h"):
    source = item.instrument.venue if source is None else source
    return TurnoverObservation(
        instrument=item.instrument,
        logical_market_key=item.logical_market_key,
        source_reference=source,
        native_value=Decimal(str(value)),
        native_semantic_type=semantic,
        native_unit=CanonicalUnit.quote_notional("USDT") if unit is None else unit,
        normalized_quote_notional=Decimal(str(value)) if normalized is None else normalized,
        normalization_method=(
            TurnoverNormalizationMethod.NATIVE_QUOTE_NOTIONAL
            if semantic is not NativeTurnoverSemantic.UNKNOWN
            else TurnoverNormalizationMethod.UNKNOWN
        ),
        price_reference=UnknownValue.UNKNOWN,
        contract_metadata_reference=UnknownValue.UNKNOWN,
        window_semantics=TurnoverWindow(WindowKind.ROLLING, window, 3_600 if window.endswith("1h") else 86_400),
        event_time=T0,
        available_at=T0,
        received_at=T0,
        quality_status=EvidenceStatus.FRESH,
        raw_lineage_reference="raw:turnover-test",
        normalized_lineage_reference="normalized:turnover-test",
        parser_version="turnover-parser-v1",
        normalization_version="turnover-normalizer-v1",
        normalized_quote_asset="USDT",
    )


def capabilities(*sources, unsupported=()):
    all_sources = tuple(sorted(set(sources).union(unsupported)))
    return CapabilitySnapshot(
        tuple(
            CapabilitySourceState(
                source,
                "turnover",
                SupportState.UNSUPPORTED if source in unsupported else SupportState.SUPPORTED,
            )
            for source in all_sources
        )
    )


def health(*sources, coverage=Decimal("1")):
    return tuple(UniverseSourceHealth(source, SourceHealthState.HEALTHY, coverage) for source in sources)


def config(**overrides):
    values = {
        "active_size": 2,
        "buffer_first_rank": 3,
        "buffer_last_rank": 4,
        "capacity": 4,
        "entry_rank": 2,
        "exit_rank": 3,
        "entry_dwell": timedelta(0),
        "exit_dwell": timedelta(0),
        "minimum_coverage": Decimal("0.5"),
        "recovery_dwell": timedelta(0),
        "hard_ineligibility_rules": (
            HardIneligibilityRule.INACTIVE,
            HardIneligibilityRule.NOT_PERPETUAL,
            HardIneligibilityRule.NON_LINEAR,
            HardIneligibilityRule.WRONG_QUOTE_ASSET,
            HardIneligibilityRule.WRONG_SETTLE_ASSET,
            HardIneligibilityRule.UNKNOWN_METADATA,
            HardIneligibilityRule.UNKNOWN_CONTRACT_CLASS,
            HardIneligibilityRule.INSUFFICIENT_COVERAGE,
        ),
        "required_quote_asset": "USDT",
        "required_settle_asset": "USDT",
    }
    values.update(overrides)
    return UniverseSelectionConfig(**values)


def select(items, observations, *, previous=None, capabilities_=None, health_=None, selection_config=None, as_of=T0):
    sources = tuple(sorted({item.source_reference for item in observations}))
    return UniverseEngine().select(
        previous_snapshot=previous,
        market_metadata=items,
        turnover_observations=observations,
        capability_snapshot=capabilities_ or capabilities(*sources),
        health_coverage_inputs=health_ or health(*sources),
        configuration=selection_config or config(),
        as_of=as_of,
    )


def test_metadata_round_trips_with_explicit_unknown_values():
    item = metadata("Venue-A")

    restored = CanonicalMarketMetadata.from_json(item.to_json())

    assert restored == item
    assert restored.settle_asset == "USDT"
    assert restored.contract_specification_reference is UnknownValue.UNKNOWN
    assert restored.listing_expiry.expiry_time is UnknownValue.UNKNOWN


def test_metadata_rejects_unknown_wire_fields():
    payload = metadata("a").to_dict()
    payload["unexpected"] = True

    with pytest.raises(ValueError, match="unknown fields: unexpected"):
        CanonicalMarketMetadata.from_dict(payload)


def test_logical_key_is_deterministic_and_contains_no_venue_symbol():
    first = metadata("venue-a", "ETH").logical_market_key
    second = metadata("venue-b", "ETH").logical_market_key

    assert first == second
    assert first.canonical_id == LogicalMarketKey.from_json(first.to_json()).canonical_id
    assert "ETHUSDT-venue-a" not in first.canonical_id
    assert first.contract_eligibility_class is ContractEligibilityClass.LINEAR_PERPETUAL


def test_turnover_is_decimal_only_and_serializes_decimal_as_text():
    item = metadata("a")
    record = observation(item, "12.3400")

    restored = TurnoverObservation.from_json(record.to_json())

    assert restored.native_value == Decimal("12.3400")
    assert restored.normalized_quote_notional == Decimal("12.3400")
    assert restored.to_dict()["native_value"] == "12.34"
    with pytest.raises(TypeError, match="must be a Decimal"):
        observation(item, 1, normalized=1.0)


def test_operation_profile_round_trip_preserves_unknown_policy_references():
    profile = OperationProfile(
        operation_identity="turnover",
        support_state=SupportState.UNKNOWN,
        rate_limit_constraints=(),
        timeout_policy_reference=UnknownValue.UNKNOWN,
        retry_policy_reference=UnknownValue.UNKNOWN,
        authentication_requirement=AuthenticationRequirement.UNKNOWN,
        parser_version="parser-v1",
        schema_version="source-schema-v1",
        limitations=("Provider semantics not audited.",),
    )

    assert OperationProfile.from_json(profile.to_json()) == profile
    assert "unknown" in profile.to_json()


def test_ambiguous_turnover_is_excluded_with_a_decision_reason():
    item = metadata("a")
    ambiguous = observation(
        item,
        100,
        semantic=NativeTurnoverSemantic.UNKNOWN,
        unit=UnknownValue.UNKNOWN,
    )

    result = select([item], [ambiguous], selection_config=config(minimum_coverage=Decimal("0")))

    assert not result.active
    decision = result.decisions[0]
    assert decision.state is SelectionMembershipState.INELIGIBLE
    assert SelectionReason.AMBIGUOUS_TURNOVER_SEMANTICS in decision.reasons


def test_unsupported_contribution_is_excluded_but_supported_contribution_survives():
    first = metadata("a")
    second = metadata("b")
    observations = [observation(first, 100), observation(second, 900)]
    caps = capabilities("a", "b", unsupported=("b",))

    result = select(
        [first, second],
        observations,
        capabilities_=caps,
        health_=health("a", "b"),
    )

    assert len(result.active) == 1
    assert result.active[0].aggregate_turnover == Decimal("100")
    assert SelectionReason.UNSUPPORTED_SOURCE in result.active[0].reasons


def test_duplicate_observation_is_rejected_before_selection():
    item = metadata("a")
    record = observation(item, 100)

    with pytest.raises(DuplicateTurnoverObservationError):
        select([item], [record, record])


def test_shuffled_input_has_identical_decimal_ranking_and_snapshot():
    items = [metadata("a", "BTC"), metadata("b", "ETH"), metadata("c", "SOL"), metadata("d", "XRP")]
    records = [observation(item, value) for item, value in zip(items, [100, 100, 90, 80])]
    first = select(items, records)
    second = select(list(reversed(items)), list(reversed(records)))

    assert first.snapshot.to_json() == second.snapshot.to_json()
    assert first.snapshot.from_json(first.snapshot.to_json()) == first.snapshot
    assert [item.logical_market_key.base_asset for item in first.active] == ["BTC", "ETH"]
    assert SelectionReason.DETERMINISTIC_TIE_BREAK in first.active[1].reasons


def test_capacity_and_buffer_boundaries_are_explicit():
    items = [metadata(chr(97 + index), base) for index, base in enumerate(["A", "B", "C", "D", "E"])]
    records = [observation(item, 100 - index) for index, item in enumerate(items)]

    result = select(items, records)

    assert [item.rank for item in result.active] == [1, 2]
    assert [item.rank for item in result.buffer] == [3, 4]
    assert all(item.rank <= 4 for item in result.capacity_candidates)
    assert any(decision.state is SelectionMembershipState.OUTSIDE_CAPACITY for decision in result.decisions)


def test_entry_dwell_requires_a_second_observation_boundary():
    item = metadata("a")
    policy = config(entry_dwell=timedelta(seconds=60), minimum_coverage=Decimal("0"))
    first = select([item], [observation(item, 100)], selection_config=policy, as_of=T0)

    assert not first.active
    assert first.buffer[0].reasons == (SelectionReason.ENTRY_DWELL_PENDING,)

    second = select([item], [observation(item, 100)], previous=first.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=60))

    assert len(second.active) == 1


def test_existing_active_membership_wins_hysteresis_boundary_over_new_entry():
    items = [metadata("a", "BTC"), metadata("b", "ETH")]
    policy = config(
        active_size=1,
        buffer_first_rank=2,
        buffer_last_rank=3,
        capacity=3,
        entry_rank=1,
        exit_rank=2,
        minimum_coverage=Decimal("0"),
    )
    first = select(items, [observation(items[0], 100), observation(items[1], 90)], selection_config=policy, as_of=T0)
    second = select(
        items,
        [observation(items[0], 100), observation(items[1], 110)],
        previous=first.snapshot,
        selection_config=policy,
        as_of=T0 + timedelta(seconds=60),
    )

    assert second.active[0].logical_market_key == items[0].logical_market_key
    assert second.buffer[0].logical_market_key == items[1].logical_market_key
    assert second.buffer[0].rank == 1


def test_hard_ineligibility_is_not_silently_converted_to_turnover_zero():
    item = metadata("a", active=False)
    record = observation(item, 100)

    result = select([item], [record], selection_config=config(minimum_coverage=Decimal("0")))

    assert not result.active
    assert result.decisions[0].state is SelectionMembershipState.INELIGIBLE
    assert SelectionReason.INACTIVE_MARKET in result.decisions[0].reasons


def test_coverage_floor_excludes_candidate():
    item = metadata("a")
    result = select(
        [item],
        [observation(item, 100)],
        health_=health("a", coverage=Decimal("0.25")),
        selection_config=config(minimum_coverage=Decimal("0.5")),
    )

    assert result.decisions[0].state is SelectionMembershipState.INELIGIBLE
    assert SelectionReason.INSUFFICIENT_COVERAGE in result.decisions[0].reasons


def test_future_metadata_and_turnover_are_not_eligible_at_as_of():
    item = metadata("a")
    future_item = replace(item, available_at=T0 + timedelta(seconds=1))
    future_observation = replace(
        observation(item, 10),
        available_at=T0 + timedelta(seconds=1),
        received_at=T0 + timedelta(seconds=1),
    )

    result = select([future_item], [future_observation], as_of=T0)

    assert not result.active
    assert result.decisions[0].state is SelectionMembershipState.INELIGIBLE
    assert SelectionReason.FUTURE_EVIDENCE in result.decisions[0].reasons


def test_only_explicit_configured_24h_window_contributes():
    item = metadata("a")
    second_item = metadata("b")
    records = [
        observation(item, 100, source="a", window="rolling-24h"),
        observation(second_item, 900, source="b", window="rolling-1h"),
    ]

    result = select(
        [item, second_item],
        records,
        capabilities_=capabilities("a", "b"),
        health_=health("a", "b"),
        selection_config=config(minimum_coverage=Decimal("0")),
    )

    assert result.active[0].aggregate_turnover == Decimal("100")
    evidence = {item.source_reference: item for item in result.contribution_evidence}
    assert evidence["a"].included
    assert not evidence["b"].included
    assert evidence["b"].exclusion_reason is SelectionReason.INCOMPATIBLE_WINDOW


def test_incompatible_window_is_explicitly_ineligible_without_implicit_selection():
    item = metadata("a")

    result = select(
        [item],
        [observation(item, 100, window="rolling-1h")],
        selection_config=config(minimum_coverage=Decimal("0")),
    )

    assert result.decisions[0].state is SelectionMembershipState.INELIGIBLE
    assert SelectionReason.INCOMPATIBLE_WINDOW in result.decisions[0].reasons


def test_turnover_identity_cannot_cross_base_asset_logical_market():
    btc = metadata("a", "BTC")
    eth_key = metadata("a", "ETH").logical_market_key

    with pytest.raises(ValueError, match="base assets must match"):
        TurnoverObservation(
            instrument=btc.instrument,
            logical_market_key=eth_key,
            source_reference="a",
            native_value=Decimal("1"),
            native_semantic_type=NativeTurnoverSemantic.QUOTE_NOTIONAL,
            native_unit=CanonicalUnit.quote_notional("USDT"),
            normalized_quote_notional=Decimal("1"),
            normalization_method=TurnoverNormalizationMethod.NATIVE_QUOTE_NOTIONAL,
            price_reference=UnknownValue.UNKNOWN,
            contract_metadata_reference=UnknownValue.UNKNOWN,
            window_semantics=TurnoverWindow(WindowKind.ROLLING, "rolling-24h", 86_400),
            event_time=T0,
            available_at=T0,
            received_at=T0,
            quality_status=EvidenceStatus.FRESH,
            raw_lineage_reference=UnknownValue.UNKNOWN,
            normalized_lineage_reference=UnknownValue.UNKNOWN,
            parser_version="parser-v1",
            normalization_version="normalizer-v1",
            normalized_quote_asset="USDT",
        )


def test_exit_dwell_starts_at_first_breach_and_requires_continuity():
    items = [metadata("a", "BTC"), metadata("b", "ETH")]
    policy = config(
        active_size=1,
        buffer_first_rank=2,
        buffer_last_rank=2,
        capacity=2,
        entry_rank=1,
        exit_rank=1,
        exit_dwell=timedelta(seconds=60),
        minimum_coverage=Decimal("0"),
    )
    first = select(items, [observation(items[0], 100), observation(items[1], 90)], selection_config=policy, as_of=T0)
    breach = select(items, [observation(items[0], 90), observation(items[1], 100)], previous=first.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=1))
    interrupted = select(items, [observation(items[0], 100), observation(items[1], 90)], previous=breach.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=30))
    breach_again = select(items, [observation(items[0], 90), observation(items[1], 100)], previous=interrupted.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=31))
    completed = select(items, [observation(items[0], 90), observation(items[1], 100)], previous=breach_again.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=92))

    assert breach.active[0].logical_market_key == items[0].logical_market_key
    assert interrupted.active[0].logical_market_key == items[0].logical_market_key
    assert breach_again.active[0].logical_market_key == items[0].logical_market_key
    assert completed.active[0].logical_market_key == items[1].logical_market_key


def test_entry_qualification_resets_when_candidate_loses_rank():
    items = [metadata("a", "BTC"), metadata("b", "ETH")]
    policy = config(
        active_size=1,
        buffer_first_rank=2,
        buffer_last_rank=2,
        capacity=2,
        entry_rank=1,
        exit_rank=2,
        entry_dwell=timedelta(seconds=60),
        minimum_coverage=Decimal("0"),
    )
    first = select(items, [observation(items[0], 100), observation(items[1], 90)], selection_config=policy, as_of=T0)
    qualified = select(items, [observation(items[0], 100), observation(items[1], 110)], previous=first.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=1))
    lost = select(items, [observation(items[0], 110), observation(items[1], 100)], previous=qualified.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=30))
    regained = select(items, [observation(items[0], 100), observation(items[1], 110)], previous=lost.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=60))
    completed = select(items, [observation(items[0], 100), observation(items[1], 110)], previous=regained.snapshot, selection_config=policy, as_of=T0 + timedelta(seconds=121))

    assert not qualified.active
    lost_eth = next(item for item in lost.buffer if item.logical_market_key == items[1].logical_market_key)
    assert lost_eth.qualification_since is UnknownValue.UNKNOWN
    assert not regained.active
    assert completed.active[0].logical_market_key == items[1].logical_market_key


def test_operation_profile_contains_static_operation_identity_and_capability_reference():
    identity = OperationIdentity("venue-a", MarketType.PERPETUAL, "turnover", AcquisitionMethod.REST, "op-v1")
    capability = CapabilityIdentity("venue-a", MarketType.PERPETUAL, "turnover")
    constraint = RateLimitConstraint(
        constraint_id="venue-a-public-minute",
        request_cost=Decimal("2"),
        bucket_id="venue-a-public",
        capacity=Decimal("1200"),
        window_seconds=60,
        scope=RateLimitScope.VENUE,
        operation_identity="turnover",
        venue_identity="venue-a",
        maximum_concurrency=4,
    )
    profile = OperationProfile(
        operation_identity=identity,
        capability_identity=capability,
        support_state=SupportState.SUPPORTED,
        rate_limit_constraints=(constraint,),
        timeout_policy_reference="timeout-v1",
        retry_policy_reference="retry-v1",
        authentication_requirement=AuthenticationRequirement.PUBLIC,
        access_cost=AccessCostClass.FREE,
        parser_version="parser-v1",
        schema_version="schema-v1",
    )

    restored = OperationProfile.from_json(profile.to_json())

    assert restored == profile
    assert restored.operation_identity.market_type is MarketType.PERPETUAL
    assert restored.request_weight == Decimal("2")
