"""Venue-neutral async exchange adapter contracts for STEP-1C."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from backend.domain.coverage import SourceHealthState
from backend.domain.observability import SourceMetricTelemetry
from backend.domain.temporal import canonical_utc
from backend.domain.instrument import InstrumentIdentity
from backend.domain.universe import (
    CanonicalMarketMetadata,
    OperationProfile,
    TurnoverObservation,
)
from backend.exchanges.failures import AdapterFailure
from backend.exchanges.policies import RequestContext


@dataclass(frozen=True, slots=True)
class SourceHealthEvent:
    """Immutable health observation emitted beside an adapter result.

    Static capability and operation declarations remain separate. This event is
    the runtime boundary that can later be consumed by observability systems.
    """

    venue: str
    operation: str
    health: SourceHealthState
    observed_at: datetime
    telemetry: SourceMetricTelemetry | None = None
    failure: AdapterFailure | None = None
    latency_ms: Decimal | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.venue, str) or not self.venue.strip():
            raise ValueError("venue must be non-empty")
        object.__setattr__(self, "venue", self.venue.strip().casefold())
        if not isinstance(self.operation, str) or not self.operation.strip():
            raise ValueError("operation must be non-empty")
        object.__setattr__(self, "operation", self.operation.strip().casefold())
        if not isinstance(self.health, SourceHealthState):
            raise TypeError("health must be a SourceHealthState")
        observed_at = canonical_utc(self.observed_at, "observed_at")
        if observed_at is None:
            raise ValueError("observed_at is required")
        object.__setattr__(self, "observed_at", observed_at)
        if self.telemetry is not None and not isinstance(self.telemetry, SourceMetricTelemetry):
            raise TypeError("telemetry must be SourceMetricTelemetry or null")
        if self.failure is not None and not isinstance(self.failure, AdapterFailure):
            raise TypeError("failure must be AdapterFailure or null")
        if self.failure is not None:
            if self.failure.venue != self.venue or self.failure.logical_operation != self.operation:
                raise ValueError("failure identity must match source health event")
            if self.failure.source_health_impact is not self.health:
                raise ValueError("failure source health impact must match event health")
        elif self.health not in {SourceHealthState.HEALTHY, SourceHealthState.DEGRADED}:
            raise ValueError("successful health event must be healthy or degraded")
        if self.telemetry is not None and self.telemetry.venue is not None and self.telemetry.venue != self.venue:
            raise ValueError("telemetry venue must match source health event")
        if self.latency_ms is not None:
            if not isinstance(self.latency_ms, Decimal) or not self.latency_ms.is_finite() or self.latency_ms < 0:
                raise ValueError("latency_ms must be a non-negative Decimal or null")


@dataclass(frozen=True, slots=True)
class MarketListResult:
    """Typed canonical market metadata returned by an adapter."""

    venue: str
    markets: tuple[CanonicalMarketMetadata, ...]
    health_event: SourceHealthEvent | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.venue, str) or not self.venue.strip():
            raise ValueError("venue must be non-empty")
        object.__setattr__(self, "venue", self.venue.strip().casefold())
        if not isinstance(self.markets, tuple) or not all(isinstance(item, CanonicalMarketMetadata) for item in self.markets):
            raise TypeError("markets must be a tuple of CanonicalMarketMetadata")
        for item in self.markets:
            if item.instrument.venue != self.venue:
                raise ValueError("market instrument venue must match result venue")
        ordered = tuple(sorted(self.markets, key=lambda item: item.instrument.canonical_id))
        if len(set(item.instrument for item in ordered)) != len(ordered):
            raise ValueError("markets must not contain duplicate instruments")
        object.__setattr__(self, "markets", ordered)
        if self.health_event is not None:
            if self.health_event.venue != self.venue:
                raise ValueError("health_event venue must match result venue")
            if self.health_event.operation != "list_markets":
                raise ValueError("market result health event operation must be list_markets")
            if self.health_event.failure is not None:
                raise ValueError("successful market result cannot carry a failure event")


@dataclass(frozen=True, slots=True)
class TurnoverResult:
    """Typed canonical turnover observations returned by an adapter."""

    venue: str
    observations: tuple[TurnoverObservation, ...]
    health_event: SourceHealthEvent | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.venue, str) or not self.venue.strip():
            raise ValueError("venue must be non-empty")
        object.__setattr__(self, "venue", self.venue.strip().casefold())
        if not isinstance(self.observations, tuple) or not all(isinstance(item, TurnoverObservation) for item in self.observations):
            raise TypeError("observations must be a tuple of TurnoverObservation")
        for item in self.observations:
            if item.instrument.venue != self.venue:
                raise ValueError("turnover instrument venue must match result venue")
            if item.source_reference.split(":", 1)[0] != self.venue:
                raise ValueError("turnover source venue must match result venue")
        ordered = tuple(sorted(self.observations, key=lambda item: (item.logical_market_key.canonical_id, item.instrument.canonical_id, item.event_time)))
        object.__setattr__(self, "observations", ordered)
        if self.health_event is not None:
            if self.health_event.venue != self.venue:
                raise ValueError("health_event venue must match result venue")
            if self.health_event.operation != "fetch_turnover":
                raise ValueError("turnover result health event operation must be fetch_turnover")
            if self.health_event.failure is not None:
                raise ValueError("successful turnover result cannot carry a failure event")


AdapterResult = MarketListResult | TurnoverResult | AdapterFailure


@runtime_checkable
class ExchangeAdapter(Protocol):
    """Small async adapter boundary; venue semantics stay behind it."""

    def venue_identity(self) -> str:
        ...

    async def list_markets(self, request_context: RequestContext) -> MarketListResult | AdapterFailure:
        ...

    async def fetch_turnover(
        self,
        request_context: RequestContext,
        instruments: tuple[InstrumentIdentity, ...],
    ) -> TurnoverResult | AdapterFailure:
        ...

    def operation_profiles(self) -> tuple[OperationProfile, ...]:
        ...

    async def close(self) -> None:
        ...
