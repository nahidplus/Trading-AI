"""One-attempt async HTTP transport for the Binance public API."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Mapping
from urllib.parse import urlsplit
from weakref import WeakKeyDictionary

from backend.exchanges.binance.http_client import (
    BinanceOneAttemptHttpClient,
    create_binance_one_attempt_http_client,
)
from backend.exchanges.transport import TransportRequest, TransportResponse


BINANCE_FAPI_BASE_URL = "https://fapi.binance.com"


@dataclass(slots=True)
class _TransportState:
    client: BinanceOneAttemptHttpClient
    base_url: str
    clock: Callable[[], datetime]
    closed: bool = False


class BinanceHttpTransport:
    """One physical HTTP attempt with no retry, timeout policy, or rate limiting."""

    __slots__ = ("__weakref__",)

    def __init__(
        self,
        *,
        base_url: str = BINANCE_FAPI_BASE_URL,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        normalized_base_url = _normalize_base_url(base_url)
        _register_transport(
            self,
            normalized_base_url,
            clock or (lambda: datetime.now(timezone.utc)),
        )

    @property
    def is_closed(self) -> bool:
        return _transport_is_closed(self)

    async def request(self, request: TransportRequest) -> TransportResponse:
        if not isinstance(request, TransportRequest):
            raise TypeError("request must be a TransportRequest")
        base_url, sent_at = _request_start(self)
        url = _url_for(base_url, request.endpoint_reference)
        remaining_seconds = (request.deadline - sent_at).total_seconds()
        if remaining_seconds <= 0:
            raise TimeoutError("Binance HTTP request deadline expired")
        response = await _request_with_transport_client(
            self,
            request.method,
            url,
            params=dict(request.parameters),
            headers=dict(request.sanitized_headers),
            timeout_seconds=remaining_seconds,
        )
        received_at = _transport_now(self)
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
        await _close_transport(self)


def _build_transport_state_accessors() -> tuple[
    Callable[
        [
            BinanceHttpTransport,
            str,
            Callable[[], datetime],
        ],
        None,
    ],
    Callable[[BinanceHttpTransport], bool],
    Callable[[BinanceHttpTransport], tuple[str, datetime]],
    Callable[..., Coroutine[Any, Any, Any]],
    Callable[[BinanceHttpTransport], datetime],
    Callable[[BinanceHttpTransport], Coroutine[Any, Any, None]],
]:
    states: WeakKeyDictionary[BinanceHttpTransport, _TransportState] = (
        WeakKeyDictionary()
    )

    def register(
        owner: BinanceHttpTransport,
        base_url: str,
        clock: Callable[[], datetime],
    ) -> None:
        if owner in states:
            raise RuntimeError("Binance HTTP transport is already initialized")
        states[owner] = _TransportState(
            client=create_binance_one_attempt_http_client(),
            base_url=base_url,
            clock=clock,
        )

    def is_closed(owner: BinanceHttpTransport) -> bool:
        try:
            return states[owner].closed
        except KeyError as error:
            raise RuntimeError("Binance HTTP transport state is unavailable") from error

    def request_start(owner: BinanceHttpTransport) -> tuple[str, datetime]:
        try:
            state = states[owner]
        except KeyError as error:
            raise RuntimeError("Binance HTTP transport state is unavailable") from error
        if state.closed:
            raise RuntimeError("transport is closed")
        return state.base_url, state.clock()

    async def request_with_client(
        owner: BinanceHttpTransport,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> Any:
        try:
            client = states[owner].client
        except KeyError as error:
            raise RuntimeError("Binance HTTP transport state is unavailable") from error
        return await client.request(method, url, **kwargs)

    def now(owner: BinanceHttpTransport) -> datetime:
        try:
            return states[owner].clock()
        except KeyError as error:
            raise RuntimeError("Binance HTTP transport state is unavailable") from error

    async def close(owner: BinanceHttpTransport) -> None:
        try:
            state = states[owner]
        except KeyError as error:
            raise RuntimeError("Binance HTTP transport state is unavailable") from error
        if state.closed:
            return
        await state.client.aclose()
        state.closed = True

    return register, is_closed, request_start, request_with_client, now, close


(
    _register_transport,
    _transport_is_closed,
    _request_start,
    _request_with_transport_client,
    _transport_now,
    _close_transport,
) = _build_transport_state_accessors()


def _normalize_base_url(base_url: str) -> str:
    if not isinstance(base_url, str) or not base_url.strip():
        raise ValueError("base_url must be non-empty")
    base = urlsplit(base_url.strip())
    if base.scheme not in {"http", "https"} or not base.netloc or base.path not in {"", "/"}:
        raise ValueError("base_url must be an absolute HTTP origin")
    return base.geturl().rstrip("/")


def _url_for(base_url: str, endpoint_reference: str) -> str:
    if endpoint_reference.startswith(("http://", "https://")):
        endpoint = urlsplit(endpoint_reference)
        base = urlsplit(base_url)
        if (endpoint.scheme.casefold(), endpoint.netloc.casefold()) != (
            base.scheme.casefold(),
            base.netloc.casefold(),
        ):
            raise ValueError("absolute endpoint origin must match base_url")
        return endpoint_reference
    return f"{base_url}/{endpoint_reference.lstrip('/')}"


__all__ = (
    "BINANCE_FAPI_BASE_URL",
    "BinanceHttpTransport",
)
