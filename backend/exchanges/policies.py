"""Explicit runtime policy contracts for STEP-1C.

Retry execution lives here and nowhere in the physical transport boundary.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any, Awaitable, Callable, Mapping, Protocol, TypeVar, runtime_checkable

from backend.domain.capability import SupportState
from backend.domain.temporal import canonical_utc
from backend.domain.universe import (
    OperationIdentity,
    OperationProfile,
    RateLimitConstraint,
    RateLimitScope,
    RetryAfterBehavior,
    UnknownValue,
)
from backend.exchanges.failures import AdapterFailure, FailureCategory


POLICY_SCHEMA_VERSION = "1.0"
T = TypeVar("T")


class BackoffStrategy(str, Enum):
    NONE = "none"
    FIXED = "fixed"
    EXPONENTIAL = "exponential"


@dataclass(frozen=True, slots=True)
class RequestContext:
    """Immutable caller-owned context propagated through adapter execution."""

    refresh_id: str
    correlation_id: str
    as_of: datetime | None
    deadline: datetime
    cancellation_reference: str | None = None
    configuration_reference: str | None = None
    policy_version: str = POLICY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("refresh_id", "correlation_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text")
            object.__setattr__(self, name, value.strip())
        object.__setattr__(self, "as_of", canonical_utc(self.as_of, "as_of"))
        deadline = canonical_utc(self.deadline, "deadline")
        if deadline is None:
            raise ValueError("deadline is required")
        object.__setattr__(self, "deadline", deadline)
        for name in ("cancellation_reference", "configuration_reference"):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"{name} must be null or non-empty text")
                object.__setattr__(self, name, value.strip())
        if self.policy_version != POLICY_SCHEMA_VERSION:
            raise ValueError(f"policy_version must be {POLICY_SCHEMA_VERSION!r}")

    def remaining(self, now: datetime) -> timedelta:
        normalized_now = canonical_utc(now, "now")
        if normalized_now is None:
            raise ValueError("now is required")
        return self.deadline - normalized_now

    def is_expired(self, now: datetime) -> bool:
        return self.remaining(now) <= timedelta(0)


@dataclass(frozen=True, slots=True)
class TimeoutPolicy:
    connect_timeout: timedelta
    response_timeout: timedelta
    total_operation_deadline: timedelta
    policy_reference: str = "default-timeout"
    schema_version: str = POLICY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("connect_timeout", "response_timeout", "total_operation_deadline"):
            value = getattr(self, name)
            if not isinstance(value, timedelta) or value <= timedelta(0):
                raise ValueError(f"{name} must be positive")
        if self.connect_timeout > self.total_operation_deadline:
            raise ValueError("connect_timeout cannot exceed total_operation_deadline")
        if self.response_timeout > self.total_operation_deadline:
            raise ValueError("response_timeout cannot exceed total_operation_deadline")
        if not isinstance(self.policy_reference, str) or not self.policy_reference.strip():
            raise ValueError("policy_reference must be non-empty")
        object.__setattr__(self, "policy_reference", self.policy_reference.strip())
        if self.schema_version != POLICY_SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {POLICY_SCHEMA_VERSION!r}")

    def effective_timeouts(self, remaining: timedelta) -> tuple[timedelta, timedelta]:
        """Clamp both per-attempt phases to the remaining logical deadline."""

        if not isinstance(remaining, timedelta) or remaining <= timedelta(0):
            raise ValueError("remaining must be positive")
        return min(self.connect_timeout, remaining), min(self.response_timeout, remaining)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int
    max_cumulative_retry_delay: timedelta
    backoff_strategy: BackoffStrategy = BackoffStrategy.NONE
    base_delay: timedelta = timedelta(0)
    max_delay: timedelta = timedelta(0)
    retry_after_behavior: RetryAfterBehavior = RetryAfterBehavior.HONOR_WITH_CAP
    retryable_categories: frozenset[FailureCategory] = frozenset(
        {
            FailureCategory.RATE_LIMITED,
            FailureCategory.TIMEOUT,
            FailureCategory.TRANSPORT_FAILURE,
            FailureCategory.VENUE_UNAVAILABLE,
        }
    )
    idempotent_public_reads_only: bool = True
    policy_reference: str = "default-retry"
    schema_version: str = POLICY_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int) or self.max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        for name in ("max_cumulative_retry_delay", "base_delay", "max_delay"):
            value = getattr(self, name)
            if not isinstance(value, timedelta) or value < timedelta(0):
                raise ValueError(f"{name} must be a non-negative timedelta")
        if not isinstance(self.backoff_strategy, BackoffStrategy):
            raise TypeError("backoff_strategy must be a BackoffStrategy")
        if not isinstance(self.retry_after_behavior, RetryAfterBehavior):
            raise TypeError("retry_after_behavior must be a RetryAfterBehavior")
        if not isinstance(self.retryable_categories, frozenset) or not all(isinstance(item, FailureCategory) for item in self.retryable_categories):
            raise TypeError("retryable_categories must be a FailureCategory frozenset")
        if not isinstance(self.idempotent_public_reads_only, bool):
            raise TypeError("idempotent_public_reads_only must be boolean")
        if not isinstance(self.policy_reference, str) or not self.policy_reference.strip():
            raise ValueError("policy_reference must be non-empty")
        object.__setattr__(self, "policy_reference", self.policy_reference.strip())
        if self.schema_version != POLICY_SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {POLICY_SCHEMA_VERSION!r}")

    def delay_for(self, retry_number: int, failure: AdapterFailure) -> timedelta:
        if retry_number < 1:
            raise ValueError("retry_number must be positive")
        if self.backoff_strategy is BackoffStrategy.NONE:
            delay = timedelta(0)
        elif self.backoff_strategy is BackoffStrategy.FIXED:
            delay = self.base_delay
        else:
            delay = self.base_delay * (2 ** (retry_number - 1))
        if self.max_delay > timedelta(0):
            delay = min(delay, self.max_delay)
        if self.retry_after_behavior is RetryAfterBehavior.HONOR:
            delay = max(delay, failure.retry_after or timedelta(0))
        elif self.retry_after_behavior is RetryAfterBehavior.HONOR_WITH_CAP:
            delay = max(delay, failure.retry_after or timedelta(0))
            if self.max_delay > timedelta(0):
                delay = min(delay, self.max_delay)
        return delay

    def permits(self, failure: AdapterFailure, *, idempotent: bool, public: bool) -> bool:
        return (
            failure.retryable
            and failure.category in self.retryable_categories
            and (not self.idempotent_public_reads_only or (idempotent and public))
        )


# Rate limits are canonical domain metadata, not a second exchange-only model.
RateLimitContract = RateLimitConstraint


class OperationProfileResolutionError(ValueError):
    """Raised when an operation cannot be resolved to one coherent profile."""


@dataclass(frozen=True, slots=True)
class ResolvedOperationPolicy:
    """Immutable pre-attempt resolution output for venue-neutral orchestration."""

    operation_identity: OperationIdentity
    operation_profile: OperationProfile
    rate_limit_constraints: tuple[RateLimitConstraint, ...]
    request_cost: Decimal | UnknownValue
    maximum_concurrency: int | UnknownValue
    timeout_policy: TimeoutPolicy
    retry_policy: RetryPolicy

    def __post_init__(self) -> None:
        if not isinstance(self.operation_identity, OperationIdentity):
            raise TypeError("operation_identity must be an OperationIdentity")
        if not isinstance(self.operation_profile, OperationProfile):
            raise TypeError("operation_profile must be an OperationProfile")
        if self.operation_profile.support_state is not SupportState.SUPPORTED:
            raise ValueError("resolved operation profile must be supported")
        if self.operation_profile.operation_identity != self.operation_identity:
            raise ValueError("resolved operation identity must match operation profile")
        if not isinstance(self.rate_limit_constraints, tuple) or not all(isinstance(item, RateLimitConstraint) for item in self.rate_limit_constraints):
            raise TypeError("rate_limit_constraints must contain RateLimitConstraint values")
        if self.rate_limit_constraints != self.operation_profile.rate_limit_constraints:
            raise ValueError("resolved rate-limit constraints must match operation profile")
        if not isinstance(self.request_cost, (Decimal, UnknownValue)):
            raise TypeError("request_cost must be Decimal or unknown")
        if self.request_cost != self.operation_profile.request_cost:
            raise ValueError("resolved request cost must match operation profile")
        if isinstance(self.maximum_concurrency, bool) or not isinstance(self.maximum_concurrency, (int, UnknownValue)):
            raise TypeError("maximum_concurrency must be an integer or unknown")
        if self.maximum_concurrency != self.operation_profile.maximum_concurrency:
            raise ValueError("resolved concurrency must match operation profile")
        if not isinstance(self.timeout_policy, TimeoutPolicy):
            raise TypeError("timeout_policy must be a TimeoutPolicy")
        if self.timeout_policy.policy_reference != self.operation_profile.timeout_policy_reference:
            raise ValueError("resolved timeout policy must match operation profile reference")
        if not isinstance(self.retry_policy, RetryPolicy):
            raise TypeError("retry_policy must be a RetryPolicy")
        if self.retry_policy.policy_reference != self.operation_profile.retry_policy_reference:
            raise ValueError("resolved retry policy must match operation profile reference")

    @property
    def timeout_policy_reference(self) -> str:
        return self.timeout_policy.policy_reference

    @property
    def retry_policy_reference(self) -> str:
        return self.retry_policy.policy_reference


@runtime_checkable
class RateLimitGovernor(Protocol):
    """Process-local pre-attempt boundary for resolved rate constraints."""

    async def acquire(
        self,
        policy: ResolvedOperationPolicy,
        context: RequestContext,
    ) -> None:
        ...


class OperationProfileResolver:
    """Resolve one static operation into its profile and all rate constraints.

    This resolves policy references only. It does not acquire tokens, sleep,
    coordinate processes, or retry physical attempts.
    """

    def __init__(
        self,
        *,
        timeout_policies: Mapping[str, TimeoutPolicy],
        retry_policies: Mapping[str, RetryPolicy],
    ) -> None:
        if not isinstance(timeout_policies, Mapping) or not all(
            isinstance(key, str) and isinstance(value, TimeoutPolicy)
            for key, value in timeout_policies.items()
        ):
            raise TypeError("timeout_policies must map references to TimeoutPolicy values")
        if not isinstance(retry_policies, Mapping) or not all(
            isinstance(key, str) and isinstance(value, RetryPolicy)
            for key, value in retry_policies.items()
        ):
            raise TypeError("retry_policies must map references to RetryPolicy values")
        self._timeout_policies = dict(timeout_policies)
        self._retry_policies = dict(retry_policies)

    def resolve(
        self,
        operation: OperationIdentity | str,
        profiles: tuple[OperationProfile, ...] | list[OperationProfile],
        *,
        venue: str | None = None,
    ) -> ResolvedOperationPolicy:
        if not isinstance(profiles, (tuple, list)) or not all(isinstance(item, OperationProfile) for item in profiles):
            raise TypeError("profiles must contain OperationProfile values")
        if isinstance(operation, OperationIdentity):
            matches = [item for item in profiles if item.operation_identity == operation]
        elif isinstance(operation, str) and operation.strip():
            logical_operation = operation.strip().casefold()
            normalized_venue = venue.strip().casefold() if isinstance(venue, str) and venue.strip() else None
            matches = [
                item for item in profiles
                if item.operation_identity.logical_operation == logical_operation
                and (normalized_venue is None or item.operation_identity.venue is UnknownValue.UNKNOWN or str(item.operation_identity.venue).casefold() == normalized_venue)
            ]
        else:
            raise TypeError("operation must be an OperationIdentity or non-empty operation name")
        if not matches:
            raise OperationProfileResolutionError("no operation profile matches the requested operation")
        if len(matches) != 1:
            raise OperationProfileResolutionError("operation profiles are ambiguous")
        profile = matches[0]
        if profile.support_state is not SupportState.SUPPORTED:
            raise OperationProfileResolutionError("requested operation is not supported")
        identity = profile.operation_identity
        timeout_reference = profile.timeout_policy_reference
        retry_reference = profile.retry_policy_reference
        if not isinstance(timeout_reference, str) or timeout_reference not in self._timeout_policies:
            raise OperationProfileResolutionError("timeout policy reference cannot be resolved")
        if not isinstance(retry_reference, str) or retry_reference not in self._retry_policies:
            raise OperationProfileResolutionError("retry policy reference cannot be resolved")
        return ResolvedOperationPolicy(
            operation_identity=identity,
            operation_profile=profile,
            rate_limit_constraints=profile.rate_limit_constraints,
            request_cost=profile.request_cost,
            maximum_concurrency=profile.maximum_concurrency,
            timeout_policy=self._timeout_policies[timeout_reference],
            retry_policy=self._retry_policies[retry_reference],
        )


class RetryExecutor:
    """The single retry owner for idempotent public adapter operations."""

    def __init__(
        self,
        *,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if not callable(clock) or not callable(sleep):
            raise TypeError("clock and sleep must be callable")
        self._clock = clock
        self._sleep = sleep

    async def execute(
        self,
        operation: Callable[[], Awaitable[T | AdapterFailure]],
        *,
        context: RequestContext,
        policy: RetryPolicy,
        idempotent: bool = True,
        public: bool = True,
        venue: str | None = None,
        logical_operation: str | None = None,
    ) -> T | AdapterFailure:
        if not isinstance(context, RequestContext) or not isinstance(policy, RetryPolicy):
            raise TypeError("context and policy have invalid types")
        first_attempt_at: datetime | None = None
        cumulative_delay = timedelta(0)
        last_failure: AdapterFailure | None = None
        for attempt in range(1, policy.max_attempts + 1):
            now = canonical_utc(self._clock(), "now")
            if now is None:
                raise ValueError("clock must return a timestamp")
            if context.is_expired(now):
                if last_failure is not None:
                    return last_failure.with_attempt(attempt - 1, now)
                if not venue or not logical_operation:
                    raise ValueError("venue and logical_operation are required before the first retry attempt")
                return AdapterFailure.create(
                    FailureCategory.TIMEOUT,
                    venue=venue,
                    logical_operation=logical_operation,
                    attempt_count=max(attempt - 1, 1),
                    first_attempt_at=first_attempt_at or now,
                    final_attempt_at=now,
                    correlation_id=context.correlation_id,
                    sanitized_message="operation deadline expired before attempt",
                )
            attempt_started_at = now
            if first_attempt_at is None:
                first_attempt_at = attempt_started_at
            result = await operation()
            if not isinstance(result, AdapterFailure):
                return result
            last_failure = result.with_attempt(attempt, attempt_started_at, first_attempt_at=first_attempt_at)
            if attempt >= policy.max_attempts or not policy.permits(last_failure, idempotent=idempotent, public=public):
                return last_failure
            delay = policy.delay_for(attempt, last_failure)
            remaining = context.remaining(now)
            if delay > remaining or cumulative_delay + delay > policy.max_cumulative_retry_delay:
                return last_failure
            cumulative_delay += delay
            if delay > timedelta(0):
                await self._sleep(delay.total_seconds())
        return last_failure
