"""One-attempt async HTTP transport for the Binance public API."""

from __future__ import annotations

import inspect
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Protocol, runtime_checkable

from backend.exchanges.transport import TransportRequest, TransportResponse


BINANCE_FAPI_BASE_URL = "https://fapi.binance.com"


@runtime_checkable
class AsyncHttpClient(Protocol):
    async def request(self, method: str, url: str, **kwargs: Any) -> Any:
        ...


class BinanceHttpTransport:
    """One physical HTTP attempt with no retry, timeout, or rate-limit policy."""

    def __init__(
        self,
        client: AsyncHttpClient,
        *,
        base_url: str = BINANCE_FAPI_BASE_URL,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not isinstance(client, AsyncHttpClient):
            raise TypeError("client must implement AsyncHttpClient")
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError("base_url must be non-empty")
        self._client = client
        self._base_url = base_url.rstrip("/")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._closed = False

    @property
    def client(self) -> AsyncHttpClient:
        return self._client

    @property
    def is_closed(self) -> bool:
        return self._closed

    async def request(self, request: TransportRequest) -> TransportResponse:
        if not isinstance(request, TransportRequest):
            raise TypeError("request must be a TransportRequest")
        if self._closed:
            raise RuntimeError("transport is closed")
        url = self._url_for(request.endpoint_reference)
        sent_at = self._clock()
        response = await self._client.request(
            request.method,
            url,
            params=dict(request.parameters),
            headers=dict(request.sanitized_headers),
        )
        received_at = self._clock()
        status_code = getattr(response, "status_code", None)
        headers = getattr(response, "headers", None)
        body = getattr(response, "content", None)
        if not isinstance(status_code, int):
            raise TypeError("HTTP response status_code must be an integer")
        if not isinstance(headers, Mapping):
            raise TypeError("HTTP response headers must be a mapping")
        if not isinstance(body, bytes):
            raise TypeError("HTTP response content must be bytes")
        return TransportResponse(
            status_code=status_code,
            code=None,
            headers=tuple((str(key), str(value)) for key, value in headers.items()),
            body=body,
            sent_at=sent_at,
            received_at=received_at,
        )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close_method = getattr(self._client, "aclose", None) or getattr(self._client, "close", None)
        if close_method is None:
            raise TypeError("injected client must provide aclose or close")
        result = close_method()
        if inspect.isawaitable(result):
            await result

    def _url_for(self, endpoint_reference: str) -> str:
        if endpoint_reference.startswith(("http://", "https://")):
            return endpoint_reference
        return f"{self._base_url}/{endpoint_reference.lstrip('/')}"


__all__ = ("AsyncHttpClient", "BINANCE_FAPI_BASE_URL", "BinanceHttpTransport")
