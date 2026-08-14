"""Venue-neutral exchange adapter foundation contracts."""

from backend.exchanges.adapter import (
    AdapterResult,
    ExchangeAdapter,
    MarketListResult,
    SourceHealthEvent,
    TurnoverResult,
)
from backend.exchanges.failures import (
    AdapterFailure,
    FailureCategory,
    NON_RETRYABLE_FAILURE_CATEGORIES,
    RETRYABLE_FAILURE_CATEGORIES,
)
from backend.exchanges.orchestration import (
    AdapterBatchResult,
    AsyncAdapterOrchestrator,
)
from backend.exchanges.policies import (
    BackoffStrategy,
    OperationProfileResolutionError,
    OperationProfileResolver,
    RateLimitContract,
    RateLimitGovernor,
    RateLimitScope,
    ResolvedOperationPolicy,
    RequestContext,
    RetryAfterBehavior,
    RetryExecutor,
    RetryPolicy,
    TimeoutPolicy,
)
from backend.exchanges.transport import (
    AsyncTransport,
    TransportRequest,
    TransportResponse,
)

__all__ = (
    "AdapterBatchResult",
    "AdapterFailure",
    "AdapterResult",
    "AsyncAdapterOrchestrator",
    "AsyncTransport",
    "BackoffStrategy",
    "ExchangeAdapter",
    "FailureCategory",
    "MarketListResult",
    "OperationProfileResolutionError",
    "OperationProfileResolver",
    "NON_RETRYABLE_FAILURE_CATEGORIES",
    "RETRYABLE_FAILURE_CATEGORIES",
    "RateLimitContract",
    "RateLimitGovernor",
    "RateLimitScope",
    "ResolvedOperationPolicy",
    "RequestContext",
    "RetryAfterBehavior",
    "RetryExecutor",
    "RetryPolicy",
    "SourceHealthEvent",
    "TimeoutPolicy",
    "TransportRequest",
    "TransportResponse",
    "TurnoverResult",
)
