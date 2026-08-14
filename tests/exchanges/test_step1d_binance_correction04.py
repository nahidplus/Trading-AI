from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

import pytest

import backend.exchanges.binance.http_client as http_client_module
import backend.exchanges.binance.http_transport as http_transport_module
from backend.domain.instrument import MarketType
from backend.domain.universe import OperationIdentity
from backend.exchanges.binance.http_client import (
    BinanceOneAttemptHttpClient,
    create_binance_one_attempt_http_client,
)
from backend.exchanges.binance.http_transport import BinanceHttpTransport
from backend.exchanges.transport import TransportRequest
from tests.exchanges._binance_http_test_support import build_binance_transport_for_test


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


class FakeHttpResponse:
    status_code = 200
    headers = {"X-Test": "controlled"}
    content = b"controlled-bytes"


class RecordingAsyncClient:
    def __init__(
        self,
        *,
        response: FakeHttpResponse | None = None,
        request_error: Exception | None = None,
        close_error: Exception | None = None,
    ) -> None:
        self.response = response or FakeHttpResponse()
        self.request_error = request_error
        self.close_error = close_error
        self.calls: list[tuple[str, str, dict[str, object]]] = []
        self.close_count = 0

    async def request(self, method: str, url: str, **kwargs):
        self.calls.append((method, url, kwargs))
        if self.request_error is not None:
            raise self.request_error
        return self.response

    async def aclose(self) -> None:
        self.close_count += 1
        if self.close_error is not None:
            raise self.close_error


def transport_request(*, deadline: datetime = NOW + timedelta(seconds=10)) -> TransportRequest:
    return TransportRequest(
        OperationIdentity("binance", MarketType.PERPETUAL, "list_markets", "rest", "v1"),
        "GET",
        "/fapi/v1/exchangeInfo",
        {},
        {},
        request_cost=Decimal("1"),
        deadline=deadline,
        correlation_id="correction-04",
    )


def build_controlled_transport(
    underlying_client: RecordingAsyncClient,
    *,
    clock,
) -> tuple[BinanceHttpTransport, object]:
    physical_transport = object()
    with (
        patch(
            "backend.exchanges.binance.http_client.httpx.AsyncHTTPTransport",
            return_value=physical_transport,
        ) as transport_factory,
        patch(
            "backend.exchanges.binance.http_client.httpx.AsyncClient",
            return_value=underlying_client,
        ) as client_factory,
    ):
        transport = BinanceHttpTransport(clock=clock)
    transport_factory.assert_called_once_with(retries=0)
    client_factory.assert_called_once_with(
        transport=physical_transport,
        follow_redirects=False,
        timeout=None,
    )
    return transport, physical_transport


def test_production_construction_controls_retry_redirect_and_default_timeout():
    async def run():
        underlying = RecordingAsyncClient()
        transport, _ = build_controlled_transport(
            underlying,
            clock=iter((NOW, NOW + timedelta(milliseconds=4))).__next__,
        )

        response = await transport.request(transport_request())

        assert len(underlying.calls) == 1
        assert underlying.calls[0][2]["timeout"] == 10.0
        assert response.body == b"controlled-bytes"
        await transport.close()

    asyncio.run(run())


def test_client_and_transport_do_not_expose_replaceable_http_implementation():
    async def run():
        client = create_binance_one_attempt_http_client()
        transport = BinanceHttpTransport()
        try:
            assert type(client) is BinanceOneAttemptHttpClient
            assert not hasattr(client, "__dict__")
            assert not hasattr(client, "httpx_client")
            assert not hasattr(client, "httpx_transport")
            assert not hasattr(transport, "__dict__")
            assert not hasattr(transport, "client")
            assert not hasattr(http_client_module, "_CLIENT_STATES")
            assert not hasattr(http_transport_module, "_TRANSPORT_STATES")
            assert not hasattr(http_client_module, "_state_for")
            assert not hasattr(http_transport_module, "_state_for")
            with pytest.raises(AttributeError):
                client._client = object()
            with pytest.raises(AttributeError):
                transport._client = object()
            with pytest.raises(RuntimeError, match="already initialized"):
                http_client_module._register_client(client)
            with pytest.raises(RuntimeError, match="already initialized"):
                http_transport_module._register_transport(
                    transport,
                    "https://unsafe.example",
                    lambda: NOW,
                )
            with pytest.raises(TypeError):
                BinanceHttpTransport(object())
        finally:
            await client.aclose()
            await transport.close()

    asyncio.run(run())


def test_expired_deadline_prevents_physical_request():
    async def run():
        client = RecordingAsyncClient()
        transport = build_binance_transport_for_test(client, clock=lambda: NOW)

        with pytest.raises(TimeoutError, match="deadline expired"):
            await transport.request(transport_request(deadline=NOW))
        assert client.calls == []

    asyncio.run(run())


@pytest.mark.parametrize("error", (TimeoutError("slow"), OSError("offline")))
def test_concrete_client_does_not_retry_timeout_or_network_failure(error: Exception):
    async def run():
        underlying = RecordingAsyncClient(request_error=error)
        transport, _ = build_controlled_transport(underlying, clock=lambda: NOW)

        with pytest.raises(type(error)):
            await transport.request(transport_request())
        assert len(underlying.calls) == 1

    asyncio.run(run())


def test_close_is_idempotent_and_failure_safe_for_controlled_client():
    async def run():
        underlying = RecordingAsyncClient()
        transport, _ = build_controlled_transport(underlying, clock=lambda: NOW)
        await transport.close()
        await transport.close()
        assert underlying.close_count == 1
        assert transport.is_closed

        failing = RecordingAsyncClient(close_error=RuntimeError("close failed"))
        failing_transport, _ = build_controlled_transport(failing, clock=lambda: NOW)
        with pytest.raises(RuntimeError, match="close failed"):
            await failing_transport.close()
        assert failing.close_count == 1
        assert not failing_transport.is_closed

    asyncio.run(run())
