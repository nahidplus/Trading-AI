from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.domain import (
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CanonicalMarketMetadata,
    CanonicalQuantity,
    CanonicalUnit,
    ContractForm,
    ContractSpecification,
    EvidenceStatus,
    HardIneligibilityRule,
    ListingExpiryInfo,
    MarketLifecycleStatus,
    MarketType,
    NativeTurnoverSemantic,
    OperationIdentity,
    OperationProfile,
    RateLimitConstraint,
    RateLimitScope,
    SelectionMembershipState,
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
from backend.domain.coverage import SourceHealthState
from backend.domain.instrument import InstrumentIdentity
from backend.exchanges import (
    AdapterFailure,
    AsyncAdapterOrchestrator,
    FailureCategory,
    MarketListResult,
    OperationProfileResolver,
    RequestContext,
    ResolvedOperationPolicy,
    RetryExecutor,
    RetryPolicy,
    TimeoutPolicy,
)


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


def identity(operation: str = "fetch_turnover") -> OperationIdentity:
    return OperationIdentity("venue-a", MarketType.PERPETUAL, operation, AcquisitionMethod.REST, "v1")


def constraint(name: str, *, operation: str = "fetch_turnover", cost: str = "2", scope: RateLimitScope = RateLimitScope.IP, concurrency: int = 3) -> RateLimitConstraint:
    return RateLimitConstraint(
        request_cost=Decimal(cost),
        bucket_id=name,
        constraint_id=name,
        capacity=Decimal("1200"),
        window_seconds=60,
        maximum_concurrency=concurrency,
        scope=scope,
        operation_identity=operation,
        venue_identity="venue-a",
    )


def profile(*constraints: RateLimitConstraint, operation: str = "fetch_turnover") -> OperationProfile:
    return OperationProfile(
        operation_identity=identity(operation),
        support_state=SupportState.SUPPORTED,
        rate_limit_constraints=tuple(constraints),
        timeout_policy_reference="timeout-v1",
        retry_policy_reference="retry-v1",
        authentication_requirement=AuthenticationRequirement.PUBLIC,
        parser_version="parser-v1",
        schema_version="source-schema-v1",
    )


def resolver(*, max_attempts: int = 2, deadline_seconds: int = 5) -> OperationProfileResolver:
    timeout = TimeoutPolicy(
        connect_timeout=timedelta(seconds=1),
        response_timeout=timedelta(seconds=1),
        total_operation_deadline=timedelta(seconds=deadline_seconds),
        policy_reference="timeout-v1",
    )
    retry = RetryPolicy(
        max_attempts=max_attempts,
        max_cumulative_retry_delay=timedelta(0),
        policy_reference="retry-v1",
    )
    return OperationProfileResolver(
        timeout_policies={timeout.policy_reference: timeout},
        retry_policies={retry.policy_reference: retry},
    )


def market() -> CanonicalMarketMetadata:
    instrument = InstrumentIdentity("venue-a", MarketType.PERPETUAL, "BTC", "USDT", "BTCUSDT")
    return CanonicalMarketMetadata(
        instrument=instrument,
        venue_market_id="btc-usdt",
        settle_asset="USDT",
        lifecycle_status=MarketLifecycleStatus.ACTIVE,
        contract_form=ContractForm.LINEAR,
        perpetual=True,
        listing_expiry=ListingExpiryInfo(UnknownValue.UNKNOWN, UnknownValue.UNKNOWN),
        contract_specification_reference=UnknownValue.UNKNOWN,
        source_metadata_reference=UnknownValue.UNKNOWN,
        event_time=NOW,
        available_at=NOW,
        received_at=NOW,
        raw_lineage_reference="raw:market-a",
        parser_version="metadata-v1",
    )


def observation(**changes) -> TurnoverObservation:
    item = market()
    values = dict(
        instrument=item.instrument,
        logical_market_key=item.logical_market_key,
        source_reference="venue-a",
        native_value=Decimal("10"),
        native_semantic_type=NativeTurnoverSemantic.QUOTE_NOTIONAL,
        native_unit=CanonicalUnit.quote_notional("USDT"),
        normalized_quote_notional=Decimal("10"),
        normalization_method=TurnoverNormalizationMethod.NATIVE_QUOTE_NOTIONAL,
        price_reference=UnknownValue.UNKNOWN,
        contract_metadata_reference=UnknownValue.UNKNOWN,
        window_semantics=TurnoverWindow(WindowKind.ROLLING, "rolling-24h", 86400),
        event_time=NOW,
        available_at=NOW,
        received_at=NOW,
        quality_status=EvidenceStatus.FRESH,
        raw_lineage_reference="raw:turnover-a",
        normalized_lineage_reference="normalized:turnover-a",
        parser_version="turnover-parser-v1",
        normalization_version="turnover-normalizer-v1",
        normalized_quote_asset="USDT",
    )
    values.update(changes)
    return TurnoverObservation(**values)


def test_rate_limit_constraints_keep_cost_capacity_and_concurrency_separate():
    ip = constraint("ip-read", scope=RateLimitScope.IP)
    account = constraint("account-read", scope=RateLimitScope.ACCOUNT)
    item = profile(ip, account)

    assert item.request_cost == Decimal("2")
    assert item.rate_limit_constraints == (account, ip)  # deterministic identity ordering
    assert {limit.scope for limit in item.rate_limit_constraints} == {RateLimitScope.IP, RateLimitScope.ACCOUNT}
    assert all(limit.capacity == Decimal("1200") and limit.request_cost == Decimal("2") for limit in item.rate_limit_constraints)
    assert OperationProfile.from_json(item.to_json()) == item


def test_operation_profile_has_no_singular_governance_shortcuts():
    item = profile(constraint("ip-read"), constraint("account-read", scope=RateLimitScope.ACCOUNT))
    payload = item.to_dict()

    assert "request_cost" not in payload
    assert "rate_limit" not in payload
    assert "maximum_concurrency" not in payload
    for legacy_authority, value in (
        ("rate_limit", item.rate_limit_constraints[0].to_dict()),
        ("request_cost", "2"),
        ("maximum_concurrency", 3),
    ):
        with pytest.raises(ValueError, match="unknown fields"):
            OperationProfile.from_dict({**payload, legacy_authority: value})


def test_operation_profile_rejects_conflicting_governance_metadata():
    with pytest.raises(ValueError, match="operation identity"):
        profile(constraint("ip-read", operation="list_markets"))
    with pytest.raises(ValueError, match="request cost"):
        profile(constraint("ip-read"), constraint("account-read", cost="9"))
    with pytest.raises(ValueError, match="venue identity"):
        profile(replace(constraint("ip-read"), venue_identity="venue-b"))
    with pytest.raises(ValueError, match="unique constraint identities"):
        profile(constraint("ip-read"), constraint("ip-read"))
    with pytest.raises(ValueError, match="incompatible duplicate bucket authorities"):
        profile(constraint("ip-read"), replace(constraint("account-read"), bucket_id="ip-read"))
    with pytest.raises(ValueError, match="capability metric"):
        replace(
            profile(constraint("ip-read")),
            capability_identity=CapabilityIdentity("venue-a", MarketType.PERPETUAL, "list_markets"),
        )
    with pytest.raises(ValueError, match="market type"):
        replace(
            profile(constraint("ip-read")),
            capability_identity=CapabilityIdentity("venue-a", MarketType.SPOT, "fetch_turnover"),
        )


def test_operation_profile_resolver_returns_all_constraints_without_retrying():
    item = profile(constraint("ip-read"), constraint("account-read", scope=RateLimitScope.ACCOUNT))
    resolved = resolver().resolve(identity(), (item,))

    assert isinstance(resolved, ResolvedOperationPolicy)
    assert resolved.operation_profile is item
    assert tuple(limit.constraint_id for limit in resolved.rate_limit_constraints) == ("account-read", "ip-read")
    assert resolved.request_cost == Decimal("2")
    assert resolved.timeout_policy.policy_reference == "timeout-v1"
    assert resolved.retry_policy.policy_reference == "retry-v1"
    with pytest.raises(ValueError, match="request cost"):
        replace(resolved, request_cost=Decimal("9"))


def test_negative_turnover_values_are_rejected():
    with pytest.raises(ValueError, match="native_value"):
        observation(native_value=Decimal("-1"))
    with pytest.raises(ValueError, match="normalized_quote_notional"):
        observation(normalized_quote_notional=Decimal("-1"))


def test_temporal_contradiction_is_quarantined_and_future_evidence_is_ineligible():
    with pytest.raises(ValueError, match="event_time <= available_at <= received_at"):
        observation(available_at=NOW + timedelta(seconds=1))
    contradictory = observation(
        available_at=NOW + timedelta(seconds=1),
        quality_status=EvidenceStatus.QUARANTINED,
    )
    assert not contradictory.has_temporal_integrity
    assert not contradictory.is_usable_for_selection()

    item = market()
    future = observation(available_at=NOW + timedelta(seconds=1), received_at=NOW + timedelta(seconds=2))
    config = UniverseSelectionConfig(
        active_size=1,
        buffer_first_rank=2,
        buffer_last_rank=2,
        capacity=2,
        entry_rank=1,
        exit_rank=1,
        entry_dwell=timedelta(0),
        exit_dwell=timedelta(0),
        minimum_coverage=Decimal("0"),
        recovery_dwell=timedelta(0),
        hard_ineligibility_rules=(HardIneligibilityRule.INSUFFICIENT_COVERAGE,),
    )
    result = UniverseEngine().select(
        previous_snapshot=None,
        market_metadata=(item,),
        turnover_observations=(future,),
        capability_snapshot={"venue-a": SupportState.SUPPORTED},
        health_coverage_inputs=(UniverseSourceHealth("venue-a", SourceHealthState.HEALTHY, Decimal("1")),),
        configuration=config,
        as_of=NOW,
    )
    assert result.decisions[0].state is SelectionMembershipState.INELIGIBLE


def test_unknown_quote_asset_and_missing_lineage_are_not_usable():
    assert not observation(normalized_quote_asset=UnknownValue.UNKNOWN).is_usable_for_selection()
    assert not observation(raw_lineage_reference=UnknownValue.UNKNOWN).is_usable_for_selection()
    assert not observation(normalized_lineage_reference=UnknownValue.UNKNOWN).is_usable_for_selection()


def test_base_quantity_requires_price_evidence_and_contracts_require_specification():
    base = observation(
        native_semantic_type=NativeTurnoverSemantic.BASE_QUANTITY,
        native_unit=CanonicalUnit.base_quantity("BTC"),
        normalization_method=TurnoverNormalizationMethod.BASE_QUANTITY_TIMES_PRICE,
    )
    assert not base.is_usable_for_selection()

    contracts = observation(
        native_semantic_type=NativeTurnoverSemantic.CONTRACTS,
        native_unit=CanonicalUnit.contracts(market().instrument),
        normalization_method=TurnoverNormalizationMethod.CONTRACTS_TIMES_QUOTE_SPECIFICATION,
    )
    assert not contracts.is_usable_for_selection()

    specification = ContractSpecification(
        market().instrument,
        CanonicalQuantity(Decimal("1"), CanonicalUnit.quote_notional("USDT")),
    )
    usable_contracts = replace(contracts, contract_specification=specification)
    assert usable_contracts.is_usable_for_selection()


def test_turnover_arithmetic_reconciliation_covers_all_normalization_paths():
    assert not observation(normalized_quote_notional=Decimal("11")).is_usable_for_selection()

    price = CanonicalQuantity(Decimal("2"), CanonicalUnit.price("BTC", "USDT"))
    base = observation(
        native_semantic_type=NativeTurnoverSemantic.BASE_QUANTITY,
        native_unit=CanonicalUnit.base_quantity("BTC"),
        normalized_quote_notional=Decimal("20"),
        normalization_method=TurnoverNormalizationMethod.BASE_QUANTITY_TIMES_PRICE,
        price_reference=price,
        price_event_time=NOW,
        price_evidence_reference="normalized:price-a",
    )
    assert base.is_usable_for_selection()
    assert not replace(base, normalized_quote_notional=Decimal("21")).is_usable_for_selection()

    quote_specification = ContractSpecification(
        market().instrument,
        CanonicalQuantity(Decimal("3"), CanonicalUnit.quote_notional("USDT")),
    )
    quote_contracts = observation(
        native_semantic_type=NativeTurnoverSemantic.CONTRACTS,
        native_unit=CanonicalUnit.contracts(market().instrument),
        normalized_quote_notional=Decimal("30"),
        normalization_method=TurnoverNormalizationMethod.CONTRACTS_TIMES_QUOTE_SPECIFICATION,
        contract_specification=quote_specification,
    )
    assert quote_contracts.is_usable_for_selection()
    assert not replace(quote_contracts, normalized_quote_notional=Decimal("31")).is_usable_for_selection()

    base_specification = ContractSpecification(
        market().instrument,
        CanonicalQuantity(Decimal("0.5"), CanonicalUnit.base_quantity("BTC")),
    )
    base_contracts = replace(
        quote_contracts,
        normalized_quote_notional=Decimal("10"),
        normalization_method=TurnoverNormalizationMethod.CONTRACTS_TIMES_SPECIFICATION_AND_PRICE,
        contract_specification=base_specification,
        price_reference=price,
        price_event_time=NOW,
        price_evidence_reference="normalized:price-a",
    )
    assert base_contracts.is_usable_for_selection()
    assert not replace(base_contracts, normalized_quote_notional=Decimal("11")).is_usable_for_selection()


def test_turnover_reconciliation_tolerance_is_decimal_and_tightly_bounded():
    assert observation(normalized_quote_notional=Decimal("10.000000000005")).is_usable_for_selection()
    assert not observation(normalized_quote_notional=Decimal("10.0000001")).is_usable_for_selection()


class _RecordingGovernor:
    def __init__(self) -> None:
        self.calls: list[tuple[ResolvedOperationPolicy, RequestContext]] = []

    async def acquire(self, policy: ResolvedOperationPolicy, context: RequestContext) -> None:
        self.calls.append((policy, context))


class _PolicyAdapter:
    def __init__(self, operation_profile: OperationProfile, *, failures_before_success: int = 0, delay: float = 0.0) -> None:
        self._profile = operation_profile
        self._failures_before_success = failures_before_success
        self._delay = delay
        self.attempts = 0
        self.contexts: list[RequestContext] = []
        self.active = 0
        self.maximum_active = 0

    def venue_identity(self) -> str:
        return "venue-a"

    async def list_markets(self, request_context: RequestContext):
        self.attempts += 1
        self.contexts.append(request_context)
        self.active += 1
        self.maximum_active = max(self.maximum_active, self.active)
        try:
            if self._delay:
                await asyncio.sleep(self._delay)
            if self.attempts <= self._failures_before_success:
                return AdapterFailure.create(
                    FailureCategory.RATE_LIMITED,
                    venue="venue-a",
                    logical_operation="list_markets",
                    correlation_id=request_context.correlation_id,
                )
            return MarketListResult("venue-a", ())
        finally:
            self.active -= 1

    async def fetch_turnover(self, request_context, instruments):
        raise AssertionError("not used")

    def operation_profiles(self) -> tuple[OperationProfile, ...]:
        return (self._profile,)

    async def close(self) -> None:
        return None


def test_resolved_policy_is_bound_to_each_physical_execution_attempt():
    async def run():
        item = profile(constraint("ip-read", operation="list_markets", cost="7", concurrency=1), operation="list_markets")
        adapter = _PolicyAdapter(item, failures_before_success=1)
        governor = _RecordingGovernor()
        orchestrator = AsyncAdapterOrchestrator(
            max_concurrency=5,
            clock=lambda: NOW,
            retry_executor=RetryExecutor(clock=lambda: NOW),
            profile_resolver=resolver(max_attempts=2, deadline_seconds=5),
            rate_limit_governor=governor,
        )
        request_context = RequestContext("refresh-a", "correlation-a", NOW, NOW + timedelta(seconds=30))
        result = await orchestrator.list_markets((adapter,), request_context)

        assert isinstance(result[0].result, MarketListResult)
        assert adapter.attempts == 2
        assert len(governor.calls) == 2
        assert all(call[0].request_cost == Decimal("7") for call in governor.calls)
        assert all(len(call[0].rate_limit_constraints) == 1 for call in governor.calls)
        assert all(context.deadline == NOW + timedelta(seconds=5) for context in adapter.contexts)

        concurrent_adapter = _PolicyAdapter(item, delay=0.01)
        await asyncio.gather(
            orchestrator.list_markets((concurrent_adapter,), request_context),
            orchestrator.list_markets((concurrent_adapter,), request_context),
        )
        assert concurrent_adapter.maximum_active == 1

    asyncio.run(run())


def test_profile_resolved_execution_cannot_bypass_governance_dependencies():
    with pytest.raises(ValueError, match="RetryExecutor"):
        AsyncAdapterOrchestrator(
            max_concurrency=1,
            clock=lambda: NOW,
            profile_resolver=resolver(),
            rate_limit_governor=_RecordingGovernor(),
        )
    with pytest.raises(ValueError, match="RateLimitGovernor"):
        AsyncAdapterOrchestrator(
            max_concurrency=1,
            clock=lambda: NOW,
            profile_resolver=resolver(),
            retry_executor=RetryExecutor(clock=lambda: NOW),
        )


def test_resolved_support_state_prevents_a_physical_attempt():
    async def run():
        supported = profile(constraint("ip-read", operation="list_markets"), operation="list_markets")
        adapter = _PolicyAdapter(replace(supported, support_state=SupportState.UNSUPPORTED))
        orchestrator = AsyncAdapterOrchestrator(
            max_concurrency=1,
            clock=lambda: NOW,
            profile_resolver=resolver(),
            retry_executor=RetryExecutor(clock=lambda: NOW),
            rate_limit_governor=_RecordingGovernor(),
        )

        result = await orchestrator.list_markets(
            (adapter,),
            RequestContext("refresh-a", "correlation-a", NOW, NOW + timedelta(seconds=10)),
        )

        assert adapter.attempts == 0
        assert isinstance(result[0].result, AdapterFailure)

    asyncio.run(run())
