"""Binance proof-adapter boundary for public market metadata.

Physical transport attempts, retries, timeouts, and rate-limit governance stay
owned by the generic STEP-1C layers. Binance payload parsing stays in
``market_parser``.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from datetime import timedelta, timezone
from email.utils import parsedate_to_datetime

from backend.domain.capability import AccessCostClass, AuthenticationRequirement, SupportState
from backend.domain.coverage import SourceHealthState
from backend.domain.observability import SourceMetricTelemetry
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.universe import (
    AcquisitionMethod,
    CanonicalMarketMetadata,
    OperationIdentity,
    OperationProfile,
    RateLimitConstraint,
    RateLimitScope,
    RetryAfterBehavior,
)
from backend.exchanges.adapter import ExchangeAdapter, MarketListResult, SourceHealthEvent, TurnoverResult
from backend.exchanges.failures import AdapterFailure, FailureCategory
from backend.exchanges.binance.market_parser import (
    BINANCE_MARKET_PARSER_VERSION,
    BinanceMarketParserError,
    BinanceMarketParseResult,
    parse_exchange_info_result,
)
from backend.exchanges.policies import RequestContext
from backend.exchanges.transport import AsyncTransport, TransportRequest, TransportResponse


BINANCE_ADAPTER_SCHEMA_VERSION = "binance-adapter-v2"
BINANCE_TIMEOUT_POLICY_REFERENCE = "binance-public-read-v1"
BINANCE_RETRY_POLICY_REFERENCE = "binance-public-read-v1"
BINANCE_RATE_LIMIT_CAPACITY = Decimal("1200")
BINANCE_RATE_LIMIT_WINDOW_SECONDS = 60
BINANCE_RATE_LIMIT_REQUEST_COST = Decimal("1")


def _operation_identity(logical_operation: str) -> OperationIdentity:
    return OperationIdentity(
        venue="binance",
        market_type=MarketType.PERPETUAL,
        logical_operation=logical_operation,
        acquisition_method=AcquisitionMethod.REST,
        operation_version="v1",
    )


def _operation_profile(logical_operation: str) -> OperationProfile:
    identity = _operation_identity(logical_operation)
    if logical_operation != "list_markets":
        return OperationProfile(
            operation_identity=identity,
            support_state=SupportState.UNSUPPORTED,
            rate_limit_constraints=(),
            timeout_policy_reference=BINANCE_TIMEOUT_POLICY_REFERENCE,
            retry_policy_reference=BINANCE_RETRY_POLICY_REFERENCE,
            authentication_requirement=AuthenticationRequirement.PUBLIC,
            access_cost=AccessCostClass.UNKNOWN,
            parser_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            limitations=("fetch_turnover is deferred until STEP-1D.4",),
        )
    constraint = RateLimitConstraint(
        constraint_id=f"binance-public-{logical_operation}-minute",
        request_cost=BINANCE_RATE_LIMIT_REQUEST_COST,
        bucket_id="binance-public-list-markets-minute",
        capacity=BINANCE_RATE_LIMIT_CAPACITY,
        window_seconds=BINANCE_RATE_LIMIT_WINDOW_SECONDS,
        scope=RateLimitScope.VENUE,
        operation_identity=logical_operation,
        venue_identity="binance",
        maximum_concurrency=1,
        retry_after_behavior=RetryAfterBehavior.HONOR_WITH_CAP,
    )
    return OperationProfile(
        operation_identity=identity,
        support_state=SupportState.SUPPORTED,
        rate_limit_constraints=(constraint,),
        timeout_policy_reference=BINANCE_TIMEOUT_POLICY_REFERENCE,
        retry_policy_reference=BINANCE_RETRY_POLICY_REFERENCE,
        authentication_requirement=AuthenticationRequirement.PUBLIC,
        access_cost=AccessCostClass.FREE,
        parser_version=BINANCE_ADAPTER_SCHEMA_VERSION,
        schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
    )


BINANCE_OPERATION_PROFILES: tuple[OperationProfile, ...] = (
    _operation_profile("fetch_turnover"),
    _operation_profile("list_markets"),
)


class BinanceAdapter:
    """Binance adapter foundation with an injected transport boundary."""

    def __init__(self, transport: AsyncTransport) -> None:
        if not isinstance(transport, AsyncTransport):
            raise TypeError("transport must implement AsyncTransport")
        self._transport = transport
        self._closed = False

    @property
    def transport(self) -> AsyncTransport:
        """Return the injected transport without constructing a venue client."""

        return self._transport

    def venue_identity(self) -> str:
        return "binance"

    def operation_profiles(self) -> tuple[OperationProfile, ...]:
        return BINANCE_OPERATION_PROFILES

    async def list_markets(self, request_context: RequestContext) -> MarketListResult | AdapterFailure:
        response_or_failure = await self._fetch_exchange_info(request_context)
        if isinstance(response_or_failure, AdapterFailure):
            return response_or_failure
        response = response_or_failure
        try:
            parse_result = parse_exchange_info_result(
                response.body,
                observed_at=response.received_at,
            )
        except BinanceMarketParserError as error:
            category = (
                FailureCategory.INVALID_RESPONSE
                if "not valid" in str(error)
                else FailureCategory.SCHEMA_MISMATCH
            )
            return self._parser_failure(request_context, response, category, str(error))
        except (TypeError, ValueError) as error:
            return self._parser_failure(
                request_context,
                response,
                FailureCategory.SCHEMA_MISMATCH,
                str(error) or type(error).__name__,
            )
        if not isinstance(parse_result, BinanceMarketParseResult):
            return self._parser_failure(
                request_context,
                response,
                FailureCategory.SCHEMA_MISMATCH,
                "Binance market parser returned invalid quality evidence",
            )
        if parse_result.total_symbol_rows == 0 or parse_result.accepted_rows == 0:
            return self._parser_failure(
                request_context,
                response,
                FailureCategory.SCHEMA_MISMATCH,
                "Binance exchangeInfo contained no usable canonical markets",
            )
        if not all(isinstance(item, CanonicalMarketMetadata) for item in parse_result.markets):
            return self._parser_failure(
                request_context,
                response,
                FailureCategory.SCHEMA_MISMATCH,
                "Binance market parser returned invalid metadata",
            )
        health = (
            SourceHealthState.DEGRADED
            if parse_result.rejected_rows
            else SourceHealthState.HEALTHY
        )
        telemetry = SourceMetricTelemetry(
            source="binance",
            metric="list_markets_quality",
            as_of=response.received_at,
            freshness_ms=0,
            ingestion_lag_ms=0,
            error_count=parse_result.rejected_rows,
            sequence_gap_count=0,
            quarantine_count=0,
            coverage_score=parse_result.accepted_rows / parse_result.total_symbol_rows,
            venue="binance",
        )
        try:
            return MarketListResult(
                venue="binance",
                markets=parse_result.markets,
                health_event=SourceHealthEvent(
                    venue="binance",
                    operation="list_markets",
                    health=health,
                    observed_at=response.received_at,
                    telemetry=telemetry,
                    latency_ms=response.latency_ms,
                ),
            )
        except (TypeError, ValueError) as error:
            return self._parser_failure(
                request_context,
                response,
                FailureCategory.SCHEMA_MISMATCH,
                str(error) or type(error).__name__,
            )

    async def fetch_turnover(
        self,
        request_context: RequestContext,
        instruments: tuple[InstrumentIdentity, ...],
    ) -> TurnoverResult | AdapterFailure:
        return self._unsupported_failure("fetch_turnover", request_context)

    async def _fetch_exchange_info(
        self,
        request_context: RequestContext,
    ) -> TransportResponse | AdapterFailure:
        if not isinstance(request_context, RequestContext):
            raise TypeError("request_context must be a RequestContext")
        request = TransportRequest(
            operation_identity=_operation_identity("list_markets"),
            method="GET",
            endpoint_reference="/fapi/v1/exchangeInfo",
            parameters=(),
            sanitized_headers=(),
            configuration_reference=request_context.configuration_reference,
            request_cost=BINANCE_RATE_LIMIT_REQUEST_COST,
            deadline=request_context.deadline,
            correlation_id=request_context.correlation_id,
        )
        try:
            response = await self._transport.request(request)
        except (asyncio.TimeoutError, TimeoutError) as error:
            return self._transport_failure(request_context, FailureCategory.TIMEOUT, str(error) or "Binance HTTP request timed out")
        except OSError as error:
            return self._transport_failure(request_context, FailureCategory.TRANSPORT_FAILURE, str(error) or "Binance HTTP transport failed")
        except Exception as error:
            category = (
                FailureCategory.TIMEOUT
                if "timeout" in type(error).__name__.casefold()
                else FailureCategory.TRANSPORT_FAILURE
            )
            return self._transport_failure(request_context, category, str(error) or type(error).__name__)
        if not isinstance(response, TransportResponse):
            return self._transport_failure(request_context, FailureCategory.INVALID_RESPONSE, "Binance transport returned an invalid response object")
        if response.status_code in {418, 429}:
            return self._response_failure(request_context, FailureCategory.RATE_LIMITED, response, "Binance exchangeInfo request was rate limited")
        if response.status_code in {401, 403}:
            return self._response_failure(request_context, FailureCategory.AUTHENTICATION_FAILED, response, "Binance exchangeInfo request was rejected")
        if response.status_code is None or not 200 <= response.status_code < 300:
            category = FailureCategory.VENUE_UNAVAILABLE if response.status_code is not None and response.status_code >= 500 else FailureCategory.INVALID_RESPONSE
            return self._response_failure(request_context, category, response, "Binance exchangeInfo request returned an unsuccessful status")
        return response

    async def close(self) -> None:
        """Close the injected transport once; no retry or reconnect is performed."""

        if self._closed:
            return
        await self._transport.close()
        self._closed = True

    @staticmethod
    def _unsupported_failure(
        operation: str,
        request_context: RequestContext,
        *,
        sanitized_message: str | None = None,
        status_code: int | None = None,
    ) -> AdapterFailure:
        if not isinstance(request_context, RequestContext):
            raise TypeError("request_context must be a RequestContext")
        return AdapterFailure.create(
            FailureCategory.CAPABILITY_UNAVAILABLE,
            venue="binance",
            logical_operation=operation,
            correlation_id=request_context.correlation_id,
            parser_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            status_code=status_code,
            sanitized_message=sanitized_message or f"Binance {operation} proof implementation is not enabled in the skeleton",
        )

    @classmethod
    def _transport_failure(
        cls,
        request_context: RequestContext,
        category: FailureCategory,
        message: str,
    ) -> AdapterFailure:
        return AdapterFailure.create(
            category,
            venue="binance",
            logical_operation="list_markets",
            parser_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            correlation_id=request_context.correlation_id,
            sanitized_message=message,
        )

    @classmethod
    def _response_failure(
        cls,
        request_context: RequestContext,
        category: FailureCategory,
        response: TransportResponse,
        message: str,
    ) -> AdapterFailure:
        return AdapterFailure.create(
            category,
            venue="binance",
            logical_operation="list_markets",
            first_attempt_at=response.sent_at,
            final_attempt_at=response.received_at,
            status_code=response.status_code,
            code=response.code,
            parser_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            correlation_id=request_context.correlation_id,
            retry_after=_retry_after(response) if category is FailureCategory.RATE_LIMITED else None,
            sanitized_message=message,
        )

    @classmethod
    def _parser_failure(
        cls,
        request_context: RequestContext,
        response: TransportResponse,
        category: FailureCategory,
        message: str,
    ) -> AdapterFailure:
        return AdapterFailure.create(
            category,
            venue="binance",
            logical_operation="list_markets",
            first_attempt_at=response.sent_at,
            final_attempt_at=response.received_at,
            status_code=response.status_code,
            code=response.code,
            parser_version=BINANCE_MARKET_PARSER_VERSION,
            schema_version=BINANCE_ADAPTER_SCHEMA_VERSION,
            correlation_id=request_context.correlation_id,
            sanitized_message=message,
        )


def _retry_after(response: TransportResponse) -> timedelta | None:
    """Parse only deterministic Retry-After delta-seconds or HTTP-date values."""

    raw_value = next(
        (
            value
            for key, value in response.headers
            if str(key).casefold() == "retry-after"
        ),
        None,
    )
    if not isinstance(raw_value, str):
        return None
    value = raw_value.strip()
    if not value:
        return None
    if value.isdecimal():
        try:
            return timedelta(seconds=int(value))
        except (OverflowError, ValueError):
            return None
    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            return None
        delay = retry_at.astimezone(timezone.utc) - response.received_at
        return max(delay, timedelta(0))
    except (TypeError, ValueError, OverflowError, IndexError):
        return None


__all__ = (
    "BINANCE_ADAPTER_SCHEMA_VERSION",
    "BINANCE_OPERATION_PROFILES",
    "BinanceAdapter",
)
