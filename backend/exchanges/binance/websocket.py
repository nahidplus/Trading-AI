"""Binance USD-M Futures WebSocket transport layer.

Two layers live here:

1. ``BinanceRealWebSocketClient`` — the concrete client over the installed
   ``websocket-client`` library. It owns the socket: creation, connection
   establishment, raw message reception, and close. It has NO knowledge of
   Binance stream semantics, performs NO JSON parsing, and never mutates
   message content.

2. ``BinanceStreamTransport`` — the caller-controlled transport over an
   injected raw WebSocket client (see P0-WS-01).

There is deliberately NO retry logic, NO heartbeat, NO subscription
manager, and NO background execution anywhere in this module. This is the
narrow, caller-controlled seam that future realtime sources (order-book
diff-depth, liquidations, trades, bookTicker) will consume.
"""

from __future__ import annotations

import re
from enum import Enum
from typing import Callable, Protocol, runtime_checkable

import websocket as _ws_lib

WS_BASE_URL = "wss://fstream.binance.com/ws/"

# Stream paths are case-sensitive venue stream names (camelCase stream
# names such as forceOrder / aggTrade / depth@100ms): letters, digits, and
# the '@', '!', '_', '-' separators used by Binance streams.
_STREAM_PATH_PATTERN = re.compile(r"^[A-Za-z0-9!@._-]+$")


class BinanceWebSocketErrorCode(str, Enum):
    WS_CONNECTION_FAILED = "ws-connection-failed"
    WS_TIMEOUT = "ws-timeout"
    WS_INVALID_PAYLOAD = "ws-invalid-payload"


class BinanceWebSocketError(RuntimeError):
    """Explicit transport error; never silently swallowed by the transport."""

    def __init__(self, code: BinanceWebSocketErrorCode, detail: str) -> None:
        if not isinstance(code, BinanceWebSocketErrorCode):
            raise TypeError("code must be a BinanceWebSocketErrorCode")
        if not isinstance(detail, str) or not detail.strip():
            raise ValueError("detail is required")
        self.code = code
        self.detail = detail.strip()
        super().__init__(f"{code.value}: {self.detail}")


@runtime_checkable
class BinanceWebSocketClient(Protocol):
    """Injectable raw WebSocket seam.

    The injected client is responsible for enforcing the supplied timeout on
    connect and receive (the transport cannot interrupt a blocking socket
    without background execution). It must raise BinanceWebSocketError with
    WS_CONNECTION_FAILED / WS_TIMEOUT for the corresponding failure and
    return exactly the raw message bytes from ``receive``.
    """

    def connect(self, url: str, timeout: float) -> None:
        ...

    def receive(self, timeout: float) -> bytes:
        ...

    def close(self) -> None:
        ...


class BinanceRealWebSocketClient:
    """Concrete WebSocket client implementing :class:`BinanceWebSocketClient`.

    Responsibilities (owned):

    * socket creation / connection establishment (``connect``)
    * receiving raw messages (``receive``)
    * closing the socket (``close``)

    Explicitly NOT owned: Binance stream semantics, JSON parsing,
    normalization, evidence creation. Messages are returned exactly as
    received — ``str`` text frames are UTF-8 encoded to ``bytes`` without
    touching their content; binary frames pass through untouched.

    The connection factory is injectable (defaults to
    ``websocket.create_connection``) so offline tests can supply a fake
    WebSocket backend.
    """

    def __init__(
        self,
        connection_factory: Callable[..., _ws_lib.WebSocket] | None = None,
    ) -> None:
        self._connection_factory = connection_factory or _ws_lib.create_connection
        self._socket: _ws_lib.WebSocket | None = None
        self._closed = False

    def connect(self, url: str, timeout: float) -> None:
        if self._closed:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                "client is closed",
            )
        if self._socket is not None:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                "client is already connected",
            )
        try:
            self._socket = self._connection_factory(url, timeout=timeout)
        except _ws_lib.WebSocketTimeoutException as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                str(error) or "connection timed out",
            ) from error
        except TimeoutError as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                str(error) or "connection timed out",
            ) from error
        except (_ws_lib.WebSocketException, OSError) as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                str(error) or type(error).__name__,
            ) from error

    def receive(self, timeout: float) -> bytes:
        if self._socket is None:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                "receive requires an open connection",
            )
        try:
            self._socket.settimeout(timeout)
            payload = self._socket.recv()
        except _ws_lib.WebSocketTimeoutException as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                str(error) or "receive timed out",
            ) from error
        except TimeoutError as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                str(error) or "receive timed out",
            ) from error
        except _ws_lib.WebSocketConnectionClosedException as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                str(error) or "connection closed",
            ) from error
        except (_ws_lib.WebSocketException, OSError) as error:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                str(error) or type(error).__name__,
            ) from error
        if isinstance(payload, str):
            try:
                return payload.encode("utf-8")
            except UnicodeEncodeError as error:
                raise BinanceWebSocketError(
                    BinanceWebSocketErrorCode.WS_INVALID_PAYLOAD,
                    "text frame is not UTF-8 encodable",
                ) from error
        if isinstance(payload, bytes):
            return payload
        raise BinanceWebSocketError(
            BinanceWebSocketErrorCode.WS_INVALID_PAYLOAD,
            f"unsupported frame payload type: {type(payload).__name__}",
        )

    def close(self) -> None:
        if self._closed:
            return
        socket_obj = self._socket
        self._socket = None
        self._closed = True
        if socket_obj is not None:
            try:
                socket_obj.close()
            except (_ws_lib.WebSocketException, OSError) as error:
                raise BinanceWebSocketError(
                    BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                    str(error) or type(error).__name__,
                ) from error


def build_stream_url(stream_path: str) -> str:
    """Return the USD-M futures WebSocket URL for one stream path.

    The path is validated but never interpreted: no knowledge of order book,
    liquidation, trade, or symbol semantics lives here.
    """

    if not isinstance(stream_path, str) or not stream_path.strip():
        raise ValueError("stream_path must be a non-empty string")
    trimmed = stream_path.strip()
    if not _STREAM_PATH_PATTERN.fullmatch(trimmed):
        raise ValueError("stream_path contains unsupported characters")
    return WS_BASE_URL + trimmed


class BinanceStreamTransport:
    """Caller-controlled transport over an injected raw WebSocket client.

    Lifecycle is explicit and caller-driven: connect, receive (blocking up to
    the configured timeout), close. No reconnect, no background threads, no
    scheduler, no subscription manager.
    """

    def __init__(
        self,
        client: BinanceWebSocketClient,
        *,
        timeout_seconds: float,
        stream_path: str | None = None,
    ) -> None:
        if not isinstance(client, BinanceWebSocketClient):
            raise TypeError("client must implement BinanceWebSocketClient")
        if isinstance(timeout_seconds, bool) or not isinstance(
            timeout_seconds, (int, float)
        ):
            raise TypeError("timeout_seconds must be a positive number")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if stream_path is not None:
            build_stream_url(stream_path)  # validate eagerly
        self._client = client
        self._timeout_seconds = float(timeout_seconds)
        self._stream_path = stream_path.strip() if stream_path is not None else None
        self._url = build_stream_url(self._stream_path) if stream_path else None
        self._connected = False
        self._closed = False

    @property
    def url(self) -> str | None:
        return self._url

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def is_closed(self) -> bool:
        return self._closed

    def connect(self, stream_path: str | None = None) -> None:
        if self._closed:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                "transport is closed",
            )
        path = stream_path.strip() if stream_path is not None else self._stream_path
        if path is None:
            raise ValueError("a stream path is required")
        url = build_stream_url(path)
        try:
            self._client.connect(url, self._timeout_seconds)
        except BinanceWebSocketError:
            raise
        except Exception as error:  # noqa: BLE001
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                str(error) or type(error).__name__,
            ) from error
        self._url = url
        self._stream_path = path
        self._connected = True

    def receive(self) -> bytes:
        if not self._connected:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                "receive requires an open connection",
            )
        try:
            payload = self._client.receive(self._timeout_seconds)
        except BinanceWebSocketError:
            raise
        except Exception as error:  # noqa: BLE001
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                str(error) or type(error).__name__,
            ) from error
        if not isinstance(payload, bytes):
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_INVALID_PAYLOAD,
                "receive must return bytes",
            )
        return payload

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._client.close()
        except BinanceWebSocketError:
            raise
        except Exception as error:  # noqa: BLE001
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
                str(error) or type(error).__name__,
            ) from error
        self._connected = False
        self._closed = True
