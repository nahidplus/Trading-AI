"""Offline tests for the real Binance USD-M futures WebSocket client.

Covers the eight required behaviours from the P0-WS-02 spec:

1. Protocol compliance (``BinanceRealWebSocketClient`` satisfies the
   ``BinanceWebSocketClient`` protocol).
2. Connect passes URL and timeout to the underlying backend.
3. Binary frame bytes are returned exactly.
4. String frames are UTF-8 encoded without mutation.
5. Underlying timeout maps to WS_TIMEOUT.
6. Underlying connection error maps to WS_CONNECTION_FAILED.
7. Close is called once; repeated close is safe.
8. Importing the module has no side effects (no network/socket/tasks).

All tests are offline: the connection factory is injected with a fake
WebSocket backend so no real network is touched.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import websocket as _ws_lib

from backend.exchanges.binance.websocket import (
    WS_BASE_URL,
    BinanceRealWebSocketClient,
    BinanceWebSocketClient,
    BinanceWebSocketError,
    BinanceWebSocketErrorCode,
)

STREAM_URL = WS_BASE_URL + "btcusdt@aggTrade"
PRECISE_BYTES = b'{"p":"61234.50000000"}'


class FakeWebSocketBackend:
    """Minimal fake socket used as the injected connection factory output."""

    def __init__(self, *, payloads=(), receive_error=None, close_error=None):
        self.payloads = list(payloads)
        self.receive_error = receive_error
        self.close_error = close_error
        self.close_calls = 0
        self.timeout_values = []
        self.closed = False

    def settimeout(self, timeout):
        self.timeout_values.append(timeout)

    def recv(self):
        if self.receive_error is not None:
            raise self.receive_error
        if not self.payloads:
            raise TimeoutError("no message within timeout")
        return self.payloads.pop(0)

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error
        self.closed = True


class FakeConnectionFactory:
    """Records connect(url, timeout) calls and returns the fake socket."""

    def __init__(self, backend):
        self.backend = backend
        self.connect_calls = []

    def __call__(self, url, timeout=None):
        self.connect_calls.append((url, timeout))
        return self.backend


def _make_client(backend=None, factory_error=None):
    backend = backend or FakeWebSocketBackend()
    factory = FakeConnectionFactory(backend)

    def _factory(url, timeout=None):
        if factory_error is not None:
            raise factory_error
        return factory(url, timeout=timeout)

    client = BinanceRealWebSocketClient(connection_factory=_factory)
    return client, factory, backend


def test_real_client_satisfies_binance_websocket_client_protocol():
    # runtime_checkable isinstance check against the P0-WS-01 protocol.
    assert isinstance(BinanceRealWebSocketClient(), BinanceWebSocketClient)


def test_connect_passes_url_and_timeout_to_backend():
    client, factory, _ = _make_client()

    client.connect(STREAM_URL, 5.0)

    assert factory.connect_calls == [(STREAM_URL, 5.0)]


def test_receive_binary_frame_returns_exact_bytes():
    backend = FakeWebSocketBackend(payloads=[PRECISE_BYTES])
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    received = client.receive(5.0)

    assert received == PRECISE_BYTES
    assert backend.timeout_values == [5.0]


def test_receive_string_frame_encodes_utf8_without_mutation():
    backend = FakeWebSocketBackend(payloads=['{"p":"61234.50000000"}'])
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    received = client.receive(5.0)

    assert received == PRECISE_BYTES
    assert received.decode("utf-8") == '{"p":"61234.50000000"}'


def test_receive_timeout_maps_to_ws_timeout():
    backend = FakeWebSocketBackend(
        receive_error=_ws_lib.WebSocketTimeoutException("slow peer"),
    )
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.receive(5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_TIMEOUT


def test_receive_bare_timeout_maps_to_ws_timeout():
    backend = FakeWebSocketBackend(receive_error=TimeoutError("slow peer"))
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.receive(5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_TIMEOUT


def test_connection_error_maps_to_ws_connection_failed():
    client, _, _ = _make_client(factory_error=ConnectionError("refused"))

    with pytest.raises(BinanceWebSocketError) as captured:
        client.connect(STREAM_URL, 5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_receive_closed_connection_maps_to_ws_connection_failed():
    backend = FakeWebSocketBackend(
        receive_error=_ws_lib.WebSocketConnectionClosedException(),
    )
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.receive(5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_receive_unsupported_payload_type_maps_to_ws_invalid_payload():
    backend = FakeWebSocketBackend(payloads=[{"e": "aggTrade"}])
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.receive(5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_INVALID_PAYLOAD


def test_connect_timeout_maps_to_ws_timeout():
    client, _, _ = _make_client(factory_error=TimeoutError("handshake slow"))

    with pytest.raises(BinanceWebSocketError) as captured:
        client.connect(STREAM_URL, 5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_TIMEOUT


def test_close_called_once_and_repeated_close_is_safe():
    backend = FakeWebSocketBackend()
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    client.close()
    client.close()

    assert backend.close_calls == 1


def test_close_error_maps_to_ws_connection_failed():
    backend = FakeWebSocketBackend(close_error=ConnectionError("sock dead"))
    client, _, _ = _make_client(backend)
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.close()

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_receive_before_connect_is_rejected():
    client, _, _ = _make_client()

    with pytest.raises(BinanceWebSocketError) as captured:
        client.receive(5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_connect_twice_is_rejected():
    client, _, _ = _make_client()
    client.connect(STREAM_URL, 5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        client.connect(STREAM_URL, 5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_connect_after_close_is_rejected():
    client, _, _ = _make_client()
    client.connect(STREAM_URL, 5.0)
    client.close()

    with pytest.raises(BinanceWebSocketError) as captured:
        client.connect(STREAM_URL, 5.0)

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_import_is_side_effect_free_and_has_no_network_or_background_execution(
    tmp_path,
):
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; import backend.exchanges.binance.websocket as ws; "
        "threads = [t for t in __import__('threading').enumerate() if t is not "
        "__import__('threading').main_thread()]; "
        "print(ws.WS_BASE_URL, len(threads))"
    )
    result = subprocess.run(
        [sys.executable, "-c", command],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "wss://fstream.binance.com/ws/ 0"
