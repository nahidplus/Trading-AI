from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.domain import (
    AcquisitionMethod,
    AuthenticationRequirement,
    CanonicalMarketMetadata,
    CanonicalUnit,
    ContractForm,
    EvidenceStatus,
    ListingExpiryInfo,
    LogicalMarketKey,
    MarketLifecycleStatus,
    MarketType,
    NativeTurnoverSemantic,
    OperationProfile,
    SourceHealthState,
    SupportState,
    TurnoverNormalizationMethod,
    TurnoverObservation,
    TurnoverWindow,
    UnknownValue,
    WindowKind,
)
from backend.exchanges import (
    AdapterFailure,
    AsyncAdapterOrchestrator,
    BackoffStrategy,
    ExchangeAdapter,
    FailureCategory,
    MarketListResult,
    RateLimitContract,
    RateLimitScope,
    RequestContext,
    RetryAfterBehavior,
    RetryExecutor,
    RetryPolicy,
    TimeoutPolicy,
    TransportRequest,
    TransportResponse,
    SourceHealthEvent,
    TurnoverResult,
)
from backend.domain.instrument import InstrumentIdentity
from backend.domain.universe import OperationIdentity


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def operation_identity(venue: str = "fake") -> OperationIdentity:
    return OperationIdentity(
        venue,
        MarketType.PERPETUAL,
        "list_markets",
        AcquisitionMethod.REST,
        "v1",
    )


def context(*, deadline: datetime = NOW + timedelta(seconds=10)) -> RequestContext:
    return RequestContext("refresh-1", "corr-1", NOW, deadline)


def failure(category: FailureCategory, venue: str = "fake") -> AdapterFailure:
    return AdapterFailure.create(
        category,
        venue=venue,
        logical_operation="list_markets",
        first_attempt_at=NOW,
        final_attempt_at=NOW,
        correlation_id="corr-1",
        sanitized_message="sanitized",
    )


def test_transport_preserves_exact_bytes_and_deterministic_wire_round_trip():
    request = TransportRequest(
        operation_identity(),
        "get",
        "markets",
        {"b": "two", "a": 1},
        {"X-Trace": "safe"},
        request_cost=Decimal("2.5"),
        deadline=NOW + timedelta(seconds=3),
        correlation_id="corr-1",
    )
    response = TransportResponse(
        200,
        None,
        {"Content-Type": "application/octet-stream"},
        b"\\x00raw\\xff",
        NOW,
        NOW + timedelta(milliseconds=12),
    )

    assert response.body == b"\\x00raw\\xff"
    assert TransportRequest.from_json(request.to_json()) == request
    assert TransportResponse.from_json(response.to_json()) == response
    assert request.to_json() == request.to_json()


def test_transport_safe_projection_redacts_credential_bearing_headers_and_query_data():
    request = TransportRequest(
        operation_identity(),
        "GET",
        "https://example.test/markets?symbol=BTCUSDT&apiKey=api-secret&signature=signature-secret",
        {
            "apiKey": "api-secret",
            "signature": "signature-secret",
            "nested": {"token": "token-secret", "safe": "ok"},
        },
        {
            "X-MBX-APIKEY": "api-secret",
            "Authorization": "Bearer authorization-secret",
            "Cookie": "session=session-secret",
            "X-Trace": "safe",
        },
        deadline=NOW + timedelta(seconds=3),
        correlation_id="corr-1",
    )

    wire = request.to_json()
    for secret in ("api-secret", "signature-secret", "token-secret", "authorization-secret", "session-secret"):
        assert secret not in wire
    assert "BTCUSDT" in wire
    assert request.parameters[0][1] == "api-secret"  # physical execution data remains below the boundary


def test_request_context_exposes_explicit_deadline_without_wall_clock_reads():
    request_context = context(deadline=NOW + timedelta(seconds=5))
    assert request_context.remaining(NOW + timedelta(seconds=2)) == timedelta(seconds=3)
    assert not request_context.is_expired(NOW + timedelta(seconds=4))
    assert request_context.is_expired(NOW + timedelta(seconds=5))


def test_timeout_policy_is_explicit_and_validated():
    policy = TimeoutPolicy(timedelta(seconds=1), timedelta(seconds=2), timedelta(seconds=3))
    assert policy.total_operation_deadline == timedelta(seconds=3)
    with pytest.raises(ValueError):
        TimeoutPolicy(timedelta(0), timedelta(seconds=1), timedelta(seconds=1))


def test_all_failure_categories_serialize_deterministically():
    for category in FailureCategory:
        item = failure(category)
        restored = AdapterFailure.from_json(item.to_json())
        assert restored == item
        assert item.to_json() == item.to_json()

    assert not failure(FailureCategory.SCHEMA_MISMATCH).retryable
    assert failure(FailureCategory.TIMEOUT).retryable


def test_retry_executor_has_bounded_attempts_and_no_hidden_transport_retry():
    async def run():
        attempts = 0
        sleeps: list[float] = []

        async def operation():
            nonlocal attempts
            attempts += 1
            return failure(FailureCategory.TRANSPORT_FAILURE)

        async def sleep(delay: float):
            sleeps.append(delay)

        executor = RetryExecutor(clock=lambda: NOW, sleep=sleep)
        policy = RetryPolicy(
            max_attempts=3,
            max_cumulative_retry_delay=timedelta(seconds=10),
            backoff_strategy=BackoffStrategy.FIXED,
            base_delay=timedelta(seconds=1),
            max_delay=timedelta(seconds=2),
        )
        result = await executor.execute(operation, context=context(), policy=policy)

        assert isinstance(result, AdapterFailure)
        assert result.attempt_count == 3
        assert attempts == 3
        assert sleeps == [1.0, 1.0]

    asyncio.run(run())


def test_retry_executor_honors_retry_after_but_does_not_retry_schema_failure():
    async def run():
        attempts = 0

        async def operation():
            nonlocal attempts
            attempts += 1
            return AdapterFailure.create(
                FailureCategory.RATE_LIMITED,
                venue="fake",
                logical_operation="list_markets",
                first_attempt_at=NOW,
                final_attempt_at=NOW,
                retry_after=timedelta(seconds=3),
                correlation_id="corr-1",
            )

        sleeps: list[float] = []
        executor = RetryExecutor(clock=lambda: NOW, sleep=lambda value: _record_sleep(sleeps, value))
        result = await executor.execute(
            operation,
            context=context(),
            policy=RetryPolicy(
                max_attempts=2,
                max_cumulative_retry_delay=timedelta(seconds=10),
                backoff_strategy=BackoffStrategy.NONE,
                retry_after_behavior=RetryAfterBehavior.HONOR,
            ),
        )
        assert isinstance(result, AdapterFailure)
        assert attempts == 2
        assert sleeps == [3.0]

        schema_attempts = 0

        async def schema_operation():
            nonlocal schema_attempts
            schema_attempts += 1
            return failure(FailureCategory.SCHEMA_MISMATCH)

        schema_result = await executor.execute(schema_operation, context=context(), policy=RetryPolicy(3, timedelta(seconds=10)))
        assert isinstance(schema_result, AdapterFailure)
        assert schema_attempts == 1

    asyncio.run(run())


async def _record_sleep(values: list[float], value: float) -> None:
    values.append(value)


def test_rate_limit_contract_retains_numeric_cost_and_scope():
    contract = RateLimitContract(
        constraint_id="fake-public-read-minute",
        request_cost=Decimal("7"),
        bucket_id="public-read",
        window_seconds=60,
        capacity=Decimal("1200"),
        maximum_concurrency=4,
        scope=RateLimitScope.VENUE,
        operation_identity="list_markets",
        venue_identity="fake",
        retry_after_behavior=RetryAfterBehavior.HONOR,
    )
    assert contract.request_cost == Decimal("7")
    assert contract.capacity == Decimal("1200")
    assert contract.maximum_concurrency == 4
    assert contract.scope is RateLimitScope.VENUE
    assert RateLimitContract.from_json(contract.to_json()) == contract


class FakeAdapter:
    def __init__(self, venue: str, result=None, *, delay: float = 0.0, identity_error: Exception | None = None, operation_error: Exception | None = None, close_error: Exception | None = None, turnover_result=None):
        self._venue = venue
        self.result = result
        self.turnover_result = turnover_result
        self.delay = delay
        self.identity_error = identity_error
        self.operation_error = operation_error
        self.close_error = close_error
        self.closed = False
        self.started = asyncio.Event()

    def venue_identity(self) -> str:
        if self.identity_error is not None:
            raise self.identity_error
        return self._venue

    async def list_markets(self, request_context: RequestContext):
        self.started.set()
        if self.operation_error is not None:
            raise self.operation_error
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.result is not None:
            return self.result
        return MarketListResult(self._venue, ())

    async def fetch_turnover(self, request_context: RequestContext, instruments):
        if self.operation_error is not None:
            raise self.operation_error
        if self.turnover_result is not None:
            return self.turnover_result
        return TurnoverResult(self._venue, ())

    def operation_profiles(self):
        return ()

    async def close(self):
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


def test_adapter_protocol_and_orchestration_are_typed_isolated_and_ordered():
    async def run():
        healthy = FakeAdapter("zeta", delay=0.01)
        failing = FakeAdapter("alpha", result=failure(FailureCategory.SCHEMA_MISMATCH, "alpha"))
        assert isinstance(healthy, ExchangeAdapter)

        orchestrator = AsyncAdapterOrchestrator(max_concurrency=2, clock=lambda: NOW)
        results = await orchestrator.list_markets([healthy, failing], context())

        assert [item.venue for item in results] == ["alpha", "zeta"]
        assert isinstance(results[0].failure, AdapterFailure)
        assert results[0].failure.category is FailureCategory.SCHEMA_MISMATCH
        assert isinstance(results[1].result, MarketListResult)

    asyncio.run(run())


def canonical_metadata(venue: str = "fake", base: str = "BTC") -> CanonicalMarketMetadata:
    instrument = InstrumentIdentity(
        venue=venue,
        market_type=MarketType.PERPETUAL,
        base_asset=base,
        quote_asset="USDT",
        venue_symbol=f"{base}USDT-{venue}",
    )
    return CanonicalMarketMetadata(
        instrument=instrument,
        venue_market_id=f"{base}-USDT-{venue}",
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
        raw_lineage_reference=UnknownValue.UNKNOWN,
        parser_version="metadata-v1",
    )


def canonical_observation(venue: str = "fake") -> TurnoverObservation:
    item = canonical_metadata(venue)
    return TurnoverObservation(
        instrument=item.instrument,
        logical_market_key=item.logical_market_key,
        source_reference=venue,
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
        raw_lineage_reference="raw:turnover-test",
        normalized_lineage_reference="normalized:turnover-test",
        parser_version="turnover-parser-v1",
        normalization_version="turnover-normalizer-v1",
        normalized_quote_asset="USDT",
    )


def test_rate_limit_contract_composes_with_canonical_operation_profile_without_loss():
    contract = RateLimitContract(
        constraint_id="fake-public-read-minute",
        request_cost=Decimal("7.25"),
        bucket_id="public-read",
        window_seconds=60,
        capacity=Decimal("1200"),
        maximum_concurrency=4,
        scope=RateLimitScope.VENUE,
        retry_after_behavior=RetryAfterBehavior.HONOR,
        operation_identity="list_markets",
        venue_identity="fake",
    )
    profile = OperationProfile(
        operation_identity=operation_identity(),
        support_state=SupportState.SUPPORTED,
        rate_limit_constraints=(contract,),
        timeout_policy_reference="timeout-v1",
        retry_policy_reference="retry-v1",
        authentication_requirement=AuthenticationRequirement.PUBLIC,
        parser_version="parser-v1",
        schema_version="schema-v1",
    )

    restored = OperationProfile.from_json(profile.to_json())
    restored_contract = restored.rate_limit_constraints[0]
    assert restored_contract.request_cost == Decimal("7.25")
    assert restored_contract.bucket_id == "public-read"
    assert restored_contract.capacity == Decimal("1200")
    assert restored_contract.maximum_concurrency == 4
    assert restored_contract.scope is RateLimitScope.VENUE
    assert restored_contract.retry_after_behavior is RetryAfterBehavior.HONOR
    assert restored_contract.operation_identity == "list_markets"


def test_response_safe_projection_preserves_raw_body_but_redacts_sensitive_headers():
    response = TransportResponse(
        200,
        None,
        {
            "Set-Cookie": "session-secret",
            "Authorization": "Bearer response-secret",
            "X-MBX-APIKEY": "api-secret",
            "Content-Type": "application/json",
        },
        b"raw-body-without-transformation",
        NOW,
        NOW + timedelta(milliseconds=12),
    )
    wire = response.to_json()
    assert response.body == b"raw-body-without-transformation"
    assert dict(response.headers)["Set-Cookie"] == "session-secret"
    for secret in ("session-secret", "response-secret", "api-secret"):
        assert secret not in wire
    assert "application/json" in wire


def test_failure_messages_are_sanitized_at_construction_and_by_orchestration():
    message = "GET https://example.test/private?signature=sig-secret&token=tok-secret Authorization: Bearer auth-secret apiKey=key-secret"
    direct = AdapterFailure.create(
        FailureCategory.INTERNAL_ADAPTER_ERROR,
        venue="fake",
        logical_operation="list_markets",
        correlation_id="corr-1",
        sanitized_message=message,
    )
    for secret in ("sig-secret", "tok-secret", "auth-secret", "key-secret"):
        assert secret not in direct.to_json()

    async def run():
        adapter = FakeAdapter("bad", operation_error=RuntimeError(message))
        healthy = FakeAdapter("good")
        results = await AsyncAdapterOrchestrator(max_concurrency=2, clock=lambda: NOW).list_markets([adapter, healthy], context())
        assert [item.venue for item in results] == ["bad", "good"]
        assert results[0].failure is not None
        assert results[0].failure.category is FailureCategory.INTERNAL_ADAPTER_ERROR
        assert all(secret not in results[0].failure.to_json() for secret in ("sig-secret", "tok-secret", "auth-secret", "key-secret"))
        assert isinstance(results[1].result, MarketListResult)

    asyncio.run(run())


def test_request_deadline_is_required_and_timeout_policy_clamps_remaining_time():
    with pytest.raises(ValueError, match="deadline is required"):
        TransportRequest(operation_identity(), "GET", "markets", {}, correlation_id="corr-1")
    with pytest.raises((TypeError, ValueError)):
        TransportRequest(operation_identity(), "GET", "markets", {}, deadline="not-a-time", correlation_id="corr-1")
    with pytest.raises(ValueError, match="connect_timeout"):
        TimeoutPolicy(timedelta(seconds=4), timedelta(seconds=1), timedelta(seconds=3))
    with pytest.raises(ValueError, match="response_timeout"):
        TimeoutPolicy(timedelta(seconds=1), timedelta(seconds=4), timedelta(seconds=3))
    policy = TimeoutPolicy(timedelta(seconds=3), timedelta(seconds=4), timedelta(seconds=5))
    assert policy.effective_timeouts(timedelta(seconds=2)) == (timedelta(seconds=2), timedelta(seconds=2))


def test_transport_latency_is_derived_and_contradictions_are_rejected():
    with pytest.raises(ValueError, match="latency_ms"):
        TransportResponse(200, None, {}, b"", NOW, NOW + timedelta(milliseconds=12), Decimal("11"))
    response = TransportResponse(200, None, {}, b"", NOW, NOW + timedelta(milliseconds=12), Decimal("12"))
    assert response.latency_ms == Decimal("12")


def test_retry_expiry_before_first_attempt_retains_operation_identity_and_correlation():
    async def run():
        executor = RetryExecutor(clock=lambda: NOW)
        result = await executor.execute(
            lambda: _never_called(),
            context=context(deadline=NOW),
            policy=RetryPolicy(3, timedelta(seconds=10)),
            venue="fake",
            logical_operation="list_markets",
        )
        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.TIMEOUT
        assert result.venue == "fake"
        assert result.logical_operation == "list_markets"
        assert result.correlation_id == "corr-1"
        assert result.attempt_count == 1

    asyncio.run(run())


def test_retry_timestamps_preserve_first_logical_attempt_time():
    async def run():
        times = iter((NOW, NOW + timedelta(seconds=1), NOW + timedelta(seconds=2)))
        attempts = 0

        async def operation():
            nonlocal attempts
            attempts += 1
            return failure(FailureCategory.TRANSPORT_FAILURE)

        async def no_sleep(_delay: float):
            return None

        result = await RetryExecutor(clock=lambda: next(times), sleep=no_sleep).execute(
            operation,
            context=context(deadline=NOW + timedelta(seconds=10)),
            policy=RetryPolicy(3, timedelta(seconds=10)),
            venue="fake",
            logical_operation="list_markets",
        )
        assert isinstance(result, AdapterFailure)
        assert attempts == 3
        assert result.first_attempt_at == NOW
        assert result.final_attempt_at == NOW + timedelta(seconds=2)

    asyncio.run(run())


async def _never_called():
    raise AssertionError("operation should not run after deadline expiry")


def test_result_venue_ownership_is_enforced_without_symbol_parsing():
    metadata = canonical_metadata("venue-b")
    with pytest.raises(ValueError, match="instrument venue"):
        MarketListResult("venue-a", (metadata,))
    observation = canonical_observation("venue-b")
    with pytest.raises(ValueError, match="instrument venue"):
        TurnoverResult("venue-a", (observation,))


def test_health_event_coherence_is_enforced():
    bad_failure = failure(FailureCategory.SCHEMA_MISMATCH)
    with pytest.raises(ValueError, match="health"):
        SourceHealthEvent("fake", "list_markets", SourceHealthState.HEALTHY, NOW, failure=bad_failure)
    with pytest.raises(ValueError, match="successful"):
        SourceHealthEvent("fake", "list_markets", SourceHealthState.UNAVAILABLE, NOW)
    with pytest.raises(ValueError, match="operation"):
        MarketListResult("fake", (), SourceHealthEvent("fake", "fetch_turnover", SourceHealthState.HEALTHY, NOW))


def test_operation_type_enforcement_and_failure_isolation_matrix():
    async def run():
        cases = (
            FakeAdapter("identity", identity_error=RuntimeError("identity failed")),
            FakeAdapter("timeout", operation_error=asyncio.TimeoutError()),
            FakeAdapter("wrong-type", result=TurnoverResult("wrong-type", ())),
            FakeAdapter("mismatch", result=MarketListResult("other", ())),
            FakeAdapter("schema", result=object()),
            FakeAdapter("unexpected", operation_error=RuntimeError("apiKey=secret-value")),
        )
        healthy = FakeAdapter("healthy")
        results = await AsyncAdapterOrchestrator(max_concurrency=3, clock=lambda: NOW).list_markets([healthy, *cases], context())
        assert [item.venue for item in results] == ["healthy", "mismatch", "schema", "timeout", "unexpected", "wrong-type", "identity-error-1"]
        assert isinstance(results[0].result, MarketListResult)
        assert all(item.failure is not None for item in results[1:])
        assert all(item.failure.category in {FailureCategory.TIMEOUT, FailureCategory.INVALID_RESPONSE, FailureCategory.SCHEMA_MISMATCH, FailureCategory.INTERNAL_ADAPTER_ERROR} for item in results[1:])
        turnover_wrong_type = FakeAdapter("turnover", turnover_result=MarketListResult("turnover", ()))
        turnover_results = await AsyncAdapterOrchestrator(max_concurrency=1, clock=lambda: NOW).fetch_turnover([healthy, turnover_wrong_type], context(), {})
        assert isinstance(turnover_results[0].result, TurnoverResult)
        assert turnover_results[1].failure is not None
        assert turnover_results[1].failure.category is FailureCategory.INVALID_RESPONSE

    asyncio.run(run())


def test_close_attempts_every_adapter_and_reports_failures_deterministically():
    async def run():
        first = FakeAdapter("zeta", close_error=RuntimeError("secret=close-secret"))
        second = FakeAdapter("alpha")
        failures = await AsyncAdapterOrchestrator(max_concurrency=2, clock=lambda: NOW).close([first, second])
        assert first.closed and second.closed
        assert [item.venue for item in failures] == ["zeta"]
        assert failures[0].logical_operation == "close"
        assert "close-secret" not in failures[0].to_json()

    asyncio.run(run())


def test_orchestration_cancellation_propagates():
    async def run():
        gate = asyncio.Event()
        adapter = FakeAdapter("blocked")

        async def blocked(_context):
            await gate.wait()
            return MarketListResult("blocked", ())

        adapter.list_markets = blocked
        orchestrator = AsyncAdapterOrchestrator(max_concurrency=1, clock=lambda: NOW)
        task = asyncio.create_task(orchestrator.list_markets([adapter], context()))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
