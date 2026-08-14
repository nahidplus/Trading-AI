"""Concrete one-attempt async HTTP client owned by the Binance transport."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Coroutine, final
from weakref import WeakKeyDictionary

import httpx


@dataclass(slots=True)
class _ClientState:
    client: httpx.AsyncClient
    closed: bool = False


@final
class BinanceOneAttemptHttpClient:
    """Internally configured client with no replaceable HTTP implementation."""

    __slots__ = ("__weakref__",)

    def __init__(self) -> None:
        _register_client(self)

    @property
    def is_closed(self) -> bool:
        return _client_is_closed(self)

    async def request(
        self,
        method: str,
        url: str,
        *,
        timeout_seconds: float,
        **kwargs: Any,
    ) -> httpx.Response:
        return await _request_with_client(
            self,
            method,
            url,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )

    async def aclose(self) -> None:
        await _close_client(self)


def _build_client_state_accessors() -> tuple[
    Callable[[BinanceOneAttemptHttpClient], None],
    Callable[[BinanceOneAttemptHttpClient], bool],
    Callable[..., Coroutine[Any, Any, httpx.Response]],
    Callable[[BinanceOneAttemptHttpClient], Coroutine[Any, Any, None]],
]:
    states: WeakKeyDictionary[BinanceOneAttemptHttpClient, _ClientState] = (
        WeakKeyDictionary()
    )

    def register(owner: BinanceOneAttemptHttpClient) -> None:
        if owner in states:
            raise RuntimeError("Binance HTTP client is already initialized")
        transport = httpx.AsyncHTTPTransport(retries=0)
        client = httpx.AsyncClient(
            transport=transport,
            follow_redirects=False,
            timeout=None,
        )
        states[owner] = _ClientState(client=client)

    def is_closed(owner: BinanceOneAttemptHttpClient) -> bool:
        try:
            return states[owner].closed
        except KeyError as error:
            raise RuntimeError("Binance HTTP client state is unavailable") from error

    async def request(
        owner: BinanceOneAttemptHttpClient,
        method: str,
        url: str,
        *,
        timeout_seconds: float,
        **kwargs: Any,
    ) -> httpx.Response:
        try:
            state = states[owner]
        except KeyError as error:
            raise RuntimeError("Binance HTTP client state is unavailable") from error
        if state.closed:
            raise RuntimeError("Binance HTTP client is closed")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or timeout_seconds <= 0
        ):
            raise TimeoutError("Binance HTTP request deadline expired")
        return await state.client.request(
            method,
            url,
            timeout=float(timeout_seconds),
            **kwargs,
        )

    async def close(owner: BinanceOneAttemptHttpClient) -> None:
        try:
            state = states[owner]
        except KeyError as error:
            raise RuntimeError("Binance HTTP client state is unavailable") from error
        if state.closed:
            return
        await state.client.aclose()
        state.closed = True

    return register, is_closed, request, close


(
    _register_client,
    _client_is_closed,
    _request_with_client,
    _close_client,
) = _build_client_state_accessors()


def create_binance_one_attempt_http_client() -> BinanceOneAttemptHttpClient:
    """Create the controlled physical client used by BinanceHttpTransport."""

    return BinanceOneAttemptHttpClient()


__all__ = (
    "BinanceOneAttemptHttpClient",
    "create_binance_one_attempt_http_client",
)
