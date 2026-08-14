from __future__ import annotations

import asyncio
import inspect
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from backend.domain.instrument import MarketType
from backend.domain.universe import OperationIdentity
from backend.exchanges.failures import AdapterFailure, FailureCategory
from backend.exchanges.binance.adapter import BinanceAdapter
from backend.exchanges.policies import RequestContext
from backend.exchanges.transport import AsyncTransport, TransportRequest, TransportResponse
from tests.exchanges._binance_http_test_support import build_binance_transport_for_test


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


def operation_identity() -> OperationIdentity:
    return OperationIdentity(
        venue="binance",
        market_type=MarketType.PERPETUAL,
        logical_operation="list_markets",
        acquisition_method="rest",
        operation_version="v1",
    )


def transport_request() -> TransportRequest:
    return TransportRequest(
        operation_identity(),
        "GET",
        "/fapi/v1/exchangeInfo",
        {"symbol": "BTCUSDT"},
        {"X-Test": "safe"},
        request_cost=Decimal("1"),
        deadline=NOW + timedelta(seconds=10),
        correlation_id="corr-http",
    )


class FakeHttpResponse:
    def __init__(self, status_code: int, headers: dict[str, str], content: bytes) -> None:
        self.status_code = status_code
        self.headers = headers
        self.content = content


class FakeAsyncHttpClient:
    def __init__(self, response: FakeHttpResponse | None = None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.calls: list[tuple[str, str, dict, dict]] = []
        self.timeout_seconds: list[float] = []
        self.close_count = 0

    async def request(self, method: str, url: str, **kwargs):
        self.calls.append((method, url, kwargs["params"], kwargs["headers"]))
        self.timeout_seconds.append(kwargs["timeout"])
        if self.error is not None:
            raise self.error
        return self.response

    async def aclose(self) -> None:
        self.close_count += 1


def test_http_transport_is_async_transport_and_makes_one_physical_attempt():
    async def run():
        client = FakeAsyncHttpClient(FakeHttpResponse(200, {"X-Test": "value"}, b"\x00raw\xff"))
        transport = build_binance_transport_for_test(
            client,
            base_url="https://example.test/",
            clock=iter((NOW, NOW + timedelta(milliseconds=12))).__next__,
        )

        assert isinstance(transport, AsyncTransport)
        response = await transport.request(transport_request())

        assert len(client.calls) == 1
        assert client.calls[0] == (
            "GET",
            "https://example.test/fapi/v1/exchangeInfo",
            {"symbol": "BTCUSDT"},
            {"X-Test": "safe"},
        )
        assert client.timeout_seconds == [10.0]
        assert response.status_code == 200
        assert response.headers == (("X-Test", "value"),)
        assert response.body == b"\x00raw\xff"
        assert response.sent_at == NOW
        assert response.received_at == NOW + timedelta(milliseconds=12)
        assert response.latency_ms == Decimal("12")

    asyncio.run(run())


def test_http_transport_maps_no_retry_at_physical_boundary_for_timeout_and_network_errors():
    async def run():
        for error in (TimeoutError("slow"), OSError("offline")):
            client = FakeAsyncHttpClient(error=error)
            transport = build_binance_transport_for_test(client, clock=lambda: NOW)

            try:
                await transport.request(transport_request())
            except type(error):
                pass
            else:
                raise AssertionError("transport must expose the single client failure")
            assert len(client.calls) == 1

    asyncio.run(run())


def test_http_transport_owns_injected_client_and_close_is_idempotent():
    async def run():
        client = FakeAsyncHttpClient(FakeHttpResponse(200, {}, b"ok"))
        transport = build_binance_transport_for_test(client)

        await transport.close()
        await transport.close()

        assert client.close_count == 1
        assert transport.is_closed

    asyncio.run(run())


def test_http_transport_does_not_mark_close_success_when_client_close_fails():
    async def run():
        class CloseFailsClient(FakeAsyncHttpClient):
            async def aclose(self) -> None:
                self.close_count += 1
                raise RuntimeError("close failed")

        client = CloseFailsClient(FakeHttpResponse(200, {}, b"ok"))
        transport = build_binance_transport_for_test(client)

        try:
            await transport.close()
        except RuntimeError:
            pass
        else:
            raise AssertionError("close failure must be exposed")
        assert not transport.is_closed

    asyncio.run(run())


class FakeTransport:
    def __init__(self, result: TransportResponse | Exception) -> None:
        self.result = result
        self.requests: list[TransportRequest] = []

    async def request(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result

    async def close(self) -> None:
        return None


def request_context() -> RequestContext:
    return RequestContext(
        refresh_id="refresh-binance",
        correlation_id="correlation-binance",
        as_of=NOW,
        deadline=NOW + timedelta(seconds=30),
    )


def response(status_code: int = 200) -> TransportResponse:
    return TransportResponse(status_code, None, {"Content-Type": "application/json"}, b"{}", NOW, NOW + timedelta(milliseconds=1))


def test_binance_adapter_uses_injected_transport_and_returns_deterministic_unparsed_failure():
    async def run():
        transport = FakeTransport(response())
        adapter = BinanceAdapter(transport)

        result = await adapter.list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.SCHEMA_MISMATCH
        assert result.status_code == 200
        assert len(transport.requests) == 1
        request = transport.requests[0]
        assert request.method == "GET"
        assert request.endpoint_reference == "/fapi/v1/exchangeInfo"
        assert request.parameters == ()
        assert request.operation_identity.logical_operation == "list_markets"
        assert request.correlation_id == "correlation-binance"

    asyncio.run(run())


def test_binance_adapter_maps_timeout_and_network_failures_without_raw_exceptions():
    async def run():
        for error, category in ((TimeoutError("slow"), FailureCategory.TIMEOUT), (OSError("offline"), FailureCategory.TRANSPORT_FAILURE)):
            result = await BinanceAdapter(FakeTransport(error)).list_markets(request_context())
            assert isinstance(result, AdapterFailure)
            assert result.category is category
            assert result.logical_operation == "list_markets"

    asyncio.run(run())


def test_binance_adapter_has_no_legacy_binance_rest_dependency():
    source = inspect.getsource(inspect.getmodule(BinanceAdapter))
    assert "BinanceREST" not in source
