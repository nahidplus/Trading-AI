from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import inspect
import json

import pytest

from backend.domain.coverage import SourceHealthState
from backend.domain.capability import SupportState
from backend.domain.instrument import MarketType
from backend.domain.universe import RateLimitScope
from backend.exchanges.adapter import ExchangeAdapter, MarketListResult
from backend.exchanges.failures import AdapterFailure, FailureCategory
from backend.exchanges.binance.adapter import BinanceAdapter
from backend.exchanges.binance.market_parser import BinanceMarketParserError
from backend.exchanges.policies import RequestContext
from backend.exchanges.transport import TransportRequest, TransportResponse


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


class FakeTransport:
    def __init__(self, *, body: bytes | None = None, status_code: int = 200, error: Exception | None = None) -> None:
        self.request_count = 0
        self.close_count = 0
        self.requests: list[TransportRequest] = []
        self.body = valid_exchange_info() if body is None else body
        self.status_code = status_code
        self.error = error

    async def request(self, request: TransportRequest) -> TransportResponse:
        self.request_count += 1
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return TransportResponse(
            self.status_code,
            None,
            {"Content-Type": "application/json"},
            self.body,
            NOW,
            NOW + timedelta(milliseconds=1),
        )

    async def close(self) -> None:
        self.close_count += 1


def valid_exchange_info() -> bytes:
    return json.dumps(
        {
            "symbols": [
                {
                    "symbol": "ETHUSDT",
                    "pair": "ETHUSDT",
                    "baseAsset": "ETH",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "onboardDate": 1577836800000,
                },
                {
                    "symbol": "BTCUSDT",
                    "pair": "BTCUSDT",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "onboardDate": 1577836800000,
                },
            ]
        }
    ).encode("utf-8")


def response_with(body: bytes, status_code: int = 200) -> FakeTransport:
    return FakeTransport(body=body, status_code=status_code)


def request_context() -> RequestContext:
    return RequestContext(
        refresh_id="refresh-binance",
        correlation_id="correlation-binance",
        as_of=NOW,
        deadline=NOW + timedelta(seconds=30),
    )


def test_binance_adapter_satisfies_exchange_adapter_protocol():
    adapter = BinanceAdapter(FakeTransport())

    assert isinstance(adapter, ExchangeAdapter)


def test_venue_identity_returns_binance():
    assert BinanceAdapter(FakeTransport()).venue_identity() == "binance"


def test_operation_profiles_are_immutable_and_coherent():
    profiles = BinanceAdapter(FakeTransport()).operation_profiles()

    assert isinstance(profiles, tuple)
    assert {profile.operation_identity.logical_operation for profile in profiles} == {
        "list_markets",
        "fetch_turnover",
    }
    by_operation = {profile.operation_identity.logical_operation: profile for profile in profiles}
    for profile in profiles:
        identity = profile.operation_identity
        assert identity.venue == "binance"
        assert identity.market_type is MarketType.PERPETUAL
        assert identity.acquisition_method.value == "rest"
        assert profile.authentication_requirement.value == "public_no_auth"
        assert profile.timeout_policy_reference == "binance-public-read-v1"
        assert profile.retry_policy_reference == "binance-public-read-v1"
        assert profile.parser_version == "binance-adapter-v2"
        assert profile.schema_version == "binance-adapter-v2"
    assert by_operation["list_markets"].support_state is SupportState.SUPPORTED
    assert len(by_operation["list_markets"].rate_limit_constraints) == 1
    assert by_operation["fetch_turnover"].support_state is SupportState.UNSUPPORTED
    assert by_operation["fetch_turnover"].rate_limit_constraints == ()
    assert by_operation["fetch_turnover"].request_cost.value == "unknown"
    for constraint in by_operation["list_markets"].rate_limit_constraints:
        assert constraint.venue_identity == "binance"
        assert constraint.operation_identity == "list_markets"
        assert constraint.scope is RateLimitScope.VENUE
        assert constraint.request_cost == Decimal("1")
        assert constraint.capacity == Decimal("1200")
        assert constraint.window_seconds == 60


def test_injected_transport_is_owned_without_constructing_legacy_binance_rest():
    transport = FakeTransport()
    adapter = BinanceAdapter(transport)

    assert adapter.transport is transport
    assert transport.request_count == 0


def test_exchange_info_response_returns_ordered_market_list_and_healthy_source_event():
    async def run():
        transport = FakeTransport()
        adapter = BinanceAdapter(transport)

        market_result = await adapter.list_markets(request_context())

        assert isinstance(market_result, MarketListResult)
        assert market_result.venue == "binance"
        assert tuple(item.instrument.venue_symbol for item in market_result.markets) == (
            "BTCUSDT",
            "ETHUSDT",
        )
        assert market_result.health_event is not None
        assert market_result.health_event.health is SourceHealthState.HEALTHY
        assert market_result.health_event.operation == "list_markets"
        assert market_result.health_event.latency_ms == Decimal("1")
        assert transport.requests[0].method == "GET"
        assert transport.requests[0].endpoint_reference == "/fapi/v1/exchangeInfo"
        assert transport.request_count == 1

    asyncio.run(run())


def test_malformed_exchange_info_maps_to_invalid_response():
    async def run():
        result = await BinanceAdapter(response_with(b"{not-json")).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.INVALID_RESPONSE
        assert result.logical_operation == "list_markets"

    asyncio.run(run())


def test_exchange_info_schema_mismatch_maps_to_typed_failure():
    async def run():
        result = await BinanceAdapter(response_with(b'{"symbols": {}}')).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.SCHEMA_MISMATCH

    asyncio.run(run())


def test_parser_failure_maps_to_schema_mismatch(monkeypatch):
    def fail_parser(*args, **kwargs):
        raise BinanceMarketParserError("exchangeInfo symbols must be a list")

    monkeypatch.setattr("backend.exchanges.binance.adapter.parse_exchange_info_result", fail_parser)

    async def run():
        result = await BinanceAdapter(FakeTransport()).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.SCHEMA_MISMATCH

    asyncio.run(run())


@pytest.mark.parametrize(
    ("error", "category"),
    (
        (TimeoutError("timed out"), FailureCategory.TIMEOUT),
        (OSError("network unavailable"), FailureCategory.TRANSPORT_FAILURE),
    ),
)
def test_transport_failures_map_to_typed_failures(error: Exception, category: FailureCategory):
    async def run():
        result = await BinanceAdapter(FakeTransport(error=error)).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is category

    asyncio.run(run())


@pytest.mark.parametrize(
    ("status_code", "category"),
    (
        (418, FailureCategory.RATE_LIMITED),
        (429, FailureCategory.RATE_LIMITED),
        (500, FailureCategory.VENUE_UNAVAILABLE),
        (503, FailureCategory.VENUE_UNAVAILABLE),
        (401, FailureCategory.AUTHENTICATION_FAILED),
        (403, FailureCategory.AUTHENTICATION_FAILED),
    ),
)
def test_http_failures_map_to_typed_failures(status_code: int, category: FailureCategory):
    async def run():
        result = await BinanceAdapter(response_with(b"error", status_code)).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is category
        assert result.status_code == status_code

    asyncio.run(run())


def test_adapter_does_not_depend_on_legacy_binance_clients():
    source = inspect.getsource(inspect.getmodule(BinanceAdapter))

    assert "BinanceREST" not in source
    assert "BinanceClient" not in source
    assert BinanceAdapter(FakeTransport()).transport is not None


def test_close_delegates_once_and_is_idempotent():
    async def run():
        transport = FakeTransport()
        adapter = BinanceAdapter(transport)

        await adapter.close()
        await adapter.close()

        assert transport.close_count == 1

    asyncio.run(run())
