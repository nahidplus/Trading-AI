"""Bounded async orchestration for venue-neutral adapter operations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Iterable

from backend.domain.instrument import InstrumentIdentity
from backend.domain.temporal import canonical_utc
from backend.domain.universe import OperationIdentity
from backend.exchanges.adapter import (
    ExchangeAdapter,
    MarketListResult,
    SourceHealthEvent,
    TurnoverResult,
)
from backend.exchanges.failures import AdapterFailure, FailureCategory
from backend.exchanges.policies import (
    OperationProfileResolutionError,
    OperationProfileResolver,
    RateLimitGovernor,
    RequestContext,
    ResolvedOperationPolicy,
    RetryExecutor,
)
from backend.exchanges.safety import sanitize_text


@dataclass(frozen=True, slots=True)
class AdapterBatchResult:
    """One isolated venue result in a deterministic batch."""

    venue: str
    result: MarketListResult | TurnoverResult | AdapterFailure
    health_event: SourceHealthEvent | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.venue, str) or not self.venue.strip():
            raise ValueError("venue must be non-empty")
        object.__setattr__(self, "venue", self.venue.strip().casefold())
        if not isinstance(self.result, (MarketListResult, TurnoverResult, AdapterFailure)):
            raise TypeError("result must be a typed adapter result or AdapterFailure")
        if self.result.venue != self.venue:
            raise ValueError("result venue must match batch venue")
        if self.health_event is not None:
            if self.health_event.venue != self.venue:
                raise ValueError("health_event venue must match batch venue")
            expected_operation = self.result.logical_operation if isinstance(self.result, AdapterFailure) else (
                "list_markets" if isinstance(self.result, MarketListResult) else "fetch_turnover"
            )
            if self.health_event.operation != expected_operation:
                raise ValueError("health_event operation must match batch operation")
            if isinstance(self.result, AdapterFailure):
                if self.health_event.failure != self.result:
                    raise ValueError("failure health event must reference batch failure")
                if self.health_event.health is not self.result.source_health_impact:
                    raise ValueError("failure health event must match failure impact")

    @property
    def failure(self) -> AdapterFailure | None:
        return self.result if isinstance(self.result, AdapterFailure) else None


@dataclass(frozen=True, slots=True)
class _AdapterEntry:
    adapter: ExchangeAdapter
    venue: str
    index: int
    identity_failure: AdapterFailure | None = None

    @property
    def sort_key(self) -> tuple[int, str | int]:
        return (0, self.venue) if self.identity_failure is None else (1, self.index)


class AsyncAdapterOrchestrator:
    """Execute independent venue operations with bounded concurrency."""

    def __init__(
        self,
        *,
        max_concurrency: int,
        clock: Callable[[], datetime],
        retry_executor: RetryExecutor | None = None,
        profile_resolver: OperationProfileResolver | None = None,
        rate_limit_governor: RateLimitGovernor | None = None,
    ) -> None:
        if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int) or max_concurrency <= 0:
            raise ValueError("max_concurrency must be a positive integer")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._max_concurrency = max_concurrency
        self._clock = clock
        self._retry_executor = retry_executor
        if profile_resolver is not None and not isinstance(profile_resolver, OperationProfileResolver):
            raise TypeError("profile_resolver must be an OperationProfileResolver or null")
        if rate_limit_governor is not None and not isinstance(rate_limit_governor, RateLimitGovernor):
            raise TypeError("rate_limit_governor must implement RateLimitGovernor")
        if profile_resolver is not None and retry_executor is None:
            raise ValueError("profile-resolved execution requires RetryExecutor")
        if profile_resolver is not None and rate_limit_governor is None:
            raise ValueError("profile-resolved execution requires RateLimitGovernor")
        self._profile_resolver = profile_resolver
        self._rate_limit_governor = rate_limit_governor
        self._operation_semaphores: dict[str, asyncio.Semaphore] = {}

    async def list_markets(
        self,
        adapters: Iterable[ExchangeAdapter],
        request_context: RequestContext,
    ) -> tuple[AdapterBatchResult, ...]:
        entries = self._ordered_entries(adapters, request_context, "list_markets")
        return await self._run_entries(entries, request_context, "list_markets")

    async def fetch_turnover(
        self,
        adapters: Iterable[ExchangeAdapter],
        request_context: RequestContext,
        instruments_by_venue: dict[str, tuple[InstrumentIdentity, ...]],
    ) -> tuple[AdapterBatchResult, ...]:
        entries = self._ordered_entries(adapters, request_context, "fetch_turnover")
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def run(entry: _AdapterEntry) -> AdapterBatchResult:
            async with semaphore:
                if entry.identity_failure is not None:
                    return self._batch(entry.venue, "fetch_turnover", entry.identity_failure)
                instruments = instruments_by_venue.get(entry.venue, ())
                return await self._isolated_call(
                    entry.venue,
                    "fetch_turnover",
                    request_context,
                    lambda effective_context: entry.adapter.fetch_turnover(effective_context, instruments),
                    adapter=entry.adapter,
                )

        return tuple(await asyncio.gather(*(run(entry) for entry in entries)))

    async def close(self, adapters: Iterable[ExchangeAdapter]) -> tuple[AdapterFailure, ...]:
        """Attempt every close and return deterministic typed close failures."""

        entries = self._ordered_entries(adapters, None, "close")

        async def close_one(entry: _AdapterEntry) -> AdapterFailure | None:
            try:
                await entry.adapter.close()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                return self._failure(
                    FailureCategory.INTERNAL_ADAPTER_ERROR,
                    entry.venue,
                    "close",
                    None,
                    str(error),
                )
            return None

        tasks = [asyncio.create_task(close_one(entry)) for entry in entries]
        try:
            values = await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return tuple(value for value in values if value is not None)

    async def prepare_inputs(
        self,
        adapters: Iterable[ExchangeAdapter],
        request_context: RequestContext,
        instruments_by_venue: dict[str, tuple[InstrumentIdentity, ...]] | None = None,
    ) -> tuple[AdapterBatchResult, ...]:
        """Run list-markets only; this layer never ranks or persists results."""

        return await self.list_markets(adapters, request_context)

    def _ordered_entries(
        self,
        adapters: Iterable[ExchangeAdapter],
        context: RequestContext | None,
        operation: str,
    ) -> tuple[_AdapterEntry, ...]:
        if not isinstance(adapters, Iterable):
            raise TypeError("adapters must be iterable")
        materialized = tuple(adapters)
        if not all(isinstance(adapter, ExchangeAdapter) for adapter in materialized):
            raise TypeError("adapters must implement ExchangeAdapter")
        entries: list[_AdapterEntry] = []
        for index, adapter in enumerate(materialized):
            try:
                raw_venue = adapter.venue_identity()
                venue = raw_venue.strip().casefold() if isinstance(raw_venue, str) else ""
                if not venue:
                    raise ValueError("adapter venue identity must be non-empty text")
                entries.append(_AdapterEntry(adapter, venue, index))
            except asyncio.CancelledError:
                raise
            except Exception as error:
                # This is an explicit diagnostic placeholder, not a claim about
                # the venue. It preserves batch isolation and deterministic order.
                venue = f"identity-error-{index}"
                entries.append(
                    _AdapterEntry(
                        adapter,
                        venue,
                        index,
                        self._failure(FailureCategory.INTERNAL_ADAPTER_ERROR, venue, operation, context, str(error)),
                    )
                )
        known = [entry for entry in entries if entry.identity_failure is None]
        if len({entry.venue for entry in known}) != len(known):
            raise ValueError("adapter venues must be unique")
        return tuple(sorted(entries, key=lambda entry: entry.sort_key))

    async def _run_entries(
        self,
        entries: tuple[_AdapterEntry, ...],
        context: RequestContext,
        operation: str,
    ) -> tuple[AdapterBatchResult, ...]:
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def run(entry: _AdapterEntry) -> AdapterBatchResult:
            async with semaphore:
                if entry.identity_failure is not None:
                    return self._batch(entry.venue, operation, entry.identity_failure)
                method = entry.adapter.list_markets
                return await self._isolated_call(
                    entry.venue,
                    operation,
                    context,
                    lambda effective_context: method(effective_context),
                    adapter=entry.adapter,
                )

        return tuple(await asyncio.gather(*(run(entry) for entry in entries)))

    def resolve_operation(
        self,
        adapter: ExchangeAdapter,
        operation: str | OperationIdentity,
    ) -> ResolvedOperationPolicy:
        """Resolve static execution governance before a physical attempt."""

        if self._profile_resolver is None:
            raise OperationProfileResolutionError("no operation-profile resolver is configured")
        if not isinstance(adapter, ExchangeAdapter):
            raise TypeError("adapter must implement ExchangeAdapter")
        venue = adapter.venue_identity().strip().casefold()
        return self._profile_resolver.resolve(operation, adapter.operation_profiles(), venue=venue if isinstance(operation, str) else None)

    async def _isolated_call(
        self,
        venue: str,
        operation: str,
        context: RequestContext,
        operation_callable: Callable[[RequestContext], Awaitable[object]],
        *,
        adapter: ExchangeAdapter | None = None,
    ) -> AdapterBatchResult:
        try:
            resolved_policy: ResolvedOperationPolicy | None = None
            if self._profile_resolver is not None:
                if adapter is None:
                    raise OperationProfileResolutionError("adapter is required for profile resolution")
                resolved_policy = self.resolve_operation(adapter, operation)
            result = await self._execute(
                operation_callable,
                context,
                venue=venue,
                operation=operation,
                resolved_policy=resolved_policy,
            )
            result = self._validate_result(result, venue, operation, context)
            return self._batch(venue, operation, result)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            failure = self._failure(
                FailureCategory.SCHEMA_MISMATCH,
                venue,
                operation,
                context,
                str(error),
            )
            return self._batch(venue, operation, failure)

    def _validate_result(
        self,
        result: object,
        venue: str,
        operation: str,
        context: RequestContext,
    ) -> MarketListResult | TurnoverResult | AdapterFailure:
        expected = MarketListResult if operation == "list_markets" else TurnoverResult
        if isinstance(result, AdapterFailure):
            if result.venue != venue or result.logical_operation != operation:
                return self._failure(FailureCategory.SCHEMA_MISMATCH, venue, operation, context, "adapter failure identity mismatch")
            return result
        if not isinstance(result, expected):
            return self._failure(FailureCategory.INVALID_RESPONSE, venue, operation, context, "adapter returned an unexpected result type")
        if result.venue != venue:
            return self._failure(FailureCategory.SCHEMA_MISMATCH, venue, operation, context, "adapter result venue mismatch")
        return result

    async def _execute(
        self,
        operation_callable: Callable[[RequestContext], Awaitable[object]],
        context: RequestContext,
        *,
        venue: str,
        operation: str,
        resolved_policy: ResolvedOperationPolicy | None,
    ) -> object:
        now = canonical_utc(self._clock(), "now")
        if now is None:
            raise ValueError("clock must return a timestamp")
        effective_context = context
        if resolved_policy is not None:
            policy_deadline = now + resolved_policy.timeout_policy.total_operation_deadline
            if policy_deadline < context.deadline:
                effective_context = replace(context, deadline=policy_deadline)
        remaining = effective_context.remaining(now)
        if remaining <= timedelta(0):
            return self._failure(FailureCategory.TIMEOUT, venue, operation, effective_context, "operation deadline expired")

        async def safe_operation() -> object:
            try:
                if resolved_policy is None:
                    return await operation_callable(effective_context)
                if self._rate_limit_governor is None:
                    raise RuntimeError("resolved execution has no rate-limit governor")
                concurrency = resolved_policy.maximum_concurrency
                operation_limit = (
                    min(self._max_concurrency, concurrency)
                    if isinstance(concurrency, int)
                    else self._max_concurrency
                )
                semaphore_key = resolved_policy.operation_identity.canonical_id
                semaphore = self._operation_semaphores.get(semaphore_key)
                if semaphore is None:
                    semaphore = asyncio.Semaphore(operation_limit)
                    self._operation_semaphores[semaphore_key] = semaphore
                async with semaphore:
                    await self._rate_limit_governor.acquire(resolved_policy, effective_context)
                    return await operation_callable(effective_context)
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                return self._failure(FailureCategory.TIMEOUT, venue, operation, effective_context, "operation attempt timed out")
            except Exception as error:
                return self._failure(FailureCategory.INTERNAL_ADAPTER_ERROR, venue, operation, effective_context, str(error))

        try:
            if resolved_policy is None:
                return await asyncio.wait_for(safe_operation(), timeout=remaining.total_seconds())
            if self._retry_executor is None:
                raise RuntimeError("resolved execution has no retry executor")
            return await asyncio.wait_for(
                self._retry_executor.execute(
                    safe_operation,
                    context=effective_context,
                    policy=resolved_policy.retry_policy,
                    idempotent=True,
                    public=True,
                    venue=venue,
                    logical_operation=operation,
                ),
                timeout=remaining.total_seconds(),
            )
        except asyncio.TimeoutError:
            return self._failure(FailureCategory.TIMEOUT, venue, operation, effective_context, "operation deadline expired")

    def _failure(
        self,
        category: FailureCategory,
        venue: str,
        operation: str,
        context: RequestContext | None,
        message: str = "",
    ) -> AdapterFailure:
        now = canonical_utc(self._clock(), "now")
        if now is None:
            raise ValueError("clock must return a timestamp")
        return AdapterFailure.create(
            category,
            venue=venue,
            logical_operation=operation,
            first_attempt_at=now,
            final_attempt_at=now,
            correlation_id=context.correlation_id if context is not None else f"close-{venue}",
            sanitized_message=sanitize_text(message),
        )

    def _batch(
        self,
        venue: str,
        operation: str,
        result: MarketListResult | TurnoverResult | AdapterFailure,
    ) -> AdapterBatchResult:
        event = result.health_event if isinstance(result, (MarketListResult, TurnoverResult)) else None
        if isinstance(result, AdapterFailure) and event is None:
            now = canonical_utc(self._clock(), "now")
            if now is None:
                raise ValueError("clock must return a timestamp")
            event = SourceHealthEvent(
                venue=venue,
                operation=operation,
                health=result.source_health_impact,
                observed_at=now,
                failure=result,
            )
        return AdapterBatchResult(venue, result, event)


def utc_now() -> datetime:
    """Explicit runtime clock helper; pure domain code never calls this."""

    return datetime.now(timezone.utc)
