"""Offline tests for the minimal Binance USD-M futures WebSocket transport."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from backend.exchanges.binance.websocket import (
    WS_BASE_URL,
    BinanceStreamTransport,
    BinanceWebSocketClient,
    BinanceWebSocketError,
    BinanceWebSocketErrorCode,
    build_stream_url,
)

PRECISE_BYTES = b'{"price":"61234.50000000"}'
FORCE_ORDER_BYTES = (
    b'{"e":"forceOrder","E":1786449600000,'
    b'"o":{"s":"BTCUSDT","p":"61234.50","q":"1.250","X":"FILLED"}}'
)


class FakeRawClient:
    def __init__(
        self,
        *,
        messages=(),
        connect_error=None,
        receive_error=None,
        close_error=None,
        invalid_value=... ,
    ):
        self.messages = list(messages)
        self.connect_calls = []
        self.receive_calls = []
        self.close_calls = 0
        self.connect_error = connect_error
        self.receive_error = receive_error
        self.close_error = close_error
        self.invalid_value = invalid_value

    def connect(self, url, timeout):
        self.connect_calls.append((url, timeout))
        if self.connect_error is not None:
            raise self.connect_error

    def receive(self, timeout):
        self.receive_calls.append(timeout)
        if self.receive_error is not None:
            raise self.receive_error
        if self.invalid_value is not ...:
            return self.invalid_value
        if not self.messages:
            raise BinanceWebSocketError(
                BinanceWebSocketErrorCode.WS_TIMEOUT,
                "no message within timeout",
            )
        return self.messages.pop(0)

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


@pytest.mark.parametrize(
    ("path", "expected"),
    (
        ("btcusdt@forceOrder", WS_BASE_URL + "btcusdt@forceOrder"),
        ("btcusdt@depth@100ms", WS_BASE_URL + "btcusdt@depth@100ms"),
        ("btcusdt@aggTrade", WS_BASE_URL + "btcusdt@aggTrade"),
        ("!forceOrder@arr", WS_BASE_URL + "!forceOrder@arr"),
        ("BTCUSDT@forceOrder", WS_BASE_URL + "BTCUSDT@forceOrder"),
    ),
)
def test_build_stream_url_supports_arbitrary_stream_paths(path, expected):
    assert build_stream_url(path) == expected


@pytest.mark.parametrize(
    ("path", "message"),
    (
        ("", "non-empty"),
        ("   ", "non-empty"),
        (5, "non-empty"),
        ("btcusdt forceOrder", "unsupported characters"),
        ("btcusdt/forceOrder", "unsupported characters"),
    ),
)
def test_build_stream_url_rejects_invalid_paths(path, message):
    with pytest.raises(ValueError, match=message):
        build_stream_url(path)


def test_transport_requires_injectable_client_seam():
    with pytest.raises(TypeError, match="BinanceWebSocketClient"):
        BinanceStreamTransport(object(), timeout_seconds=5.0)


def test_transport_rejects_invalid_timeout():
    for timeout in (0, -1, True, "5"):
        with pytest.raises((TypeError, ValueError)):
            BinanceStreamTransport(FakeRawClient(), timeout_seconds=timeout)


def test_connect_lifecycle_builds_url_and_passes_timeout():
    client = FakeRawClient()
    transport = BinanceStreamTransport(
        client,
        timeout_seconds=5.0,
        stream_path="btcusdt@forceOrder",
    )

    transport.connect()

    assert client.connect_calls == [
        (WS_BASE_URL + "btcusdt@forceOrder", 5.0)
    ]
    assert transport.is_connected
    assert transport.url == WS_BASE_URL + "btcusdt@forceOrder"


def test_receive_preserves_exact_bytes_without_mutation():
    client = FakeRawClient(messages=[PRECISE_BYTES])
    transport = BinanceStreamTransport(client, timeout_seconds=5.0)
    transport.connect(stream_path="btcusdt@forceOrder")

    received = transport.receive()

    assert received == PRECISE_BYTES
    assert received == b'{"price":"61234.50000000"}'
    assert client.receive_calls == [5.0]


def test_receive_preserves_force_order_envelope_bytes():
    client = FakeRawClient(messages=[FORCE_ORDER_BYTES])
    transport = BinanceStreamTransport(client, timeout_seconds=3.0)
    transport.connect(stream_path="!forceOrder@arr")

    assert transport.receive() == FORCE_ORDER_BYTES


def test_close_called_exactly_once_and_is_idempotent():
    client = FakeRawClient()
    transport = BinanceStreamTransport(client, timeout_seconds=5.0)
    transport.connect(stream_path="btcusdt@aggTrade")

    transport.close()
    transport.close()

    assert client.close_calls == 1
    assert transport.is_closed
    assert not transport.is_connected


def test_connect_failure_raises_connection_error():
    client = FakeRawClient(
        connect_error=RuntimeError("host unreachable"),
    )
    transport = BinanceStreamTransport(client, timeout_seconds=5.0)

    with pytest.raises(BinanceWebSocketError) as captured:
        transport.connect(stream_path="btcusdt@forceOrder")

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED
    assert not transport.is_connected


def test_connect_propagates_explicit_transport_error():
    error = BinanceWebSocketError(
        BinanceWebSocketErrorCode.WS_CONNECTION_FAILED,
        "handshake refused",
    )
    transport = BinanceStreamTransport(
        FakeRawClient(connect_error=error),
        timeout_seconds=5.0,
    )

    with pytest.raises(BinanceWebSocketError) as captured:
        transport.connect(stream_path="btcusdt@forceOrder")

    assert captured.value is error


def test_receive_timeout_raises_explicit_timeout_error():
    client = FakeRawClient(
        receive_error=BinanceWebSocketError(
            BinanceWebSocketErrorCode.WS_TIMEOUT,
            "no message within timeout",
        )
    )
    transport = BinanceStreamTransport(client, timeout_seconds=5.0)
    transport.connect(stream_path="btcusdt@forceOrder")

    with pytest.raises(BinanceWebSocketError) as captured:
        transport.receive()

    assert captured.value.code is BinanceWebSocketErrorCode.WS_TIMEOUT


def test_receive_rejects_invalid_payload_types():
    for invalid in (PRECISE_BYTES.decode(), None, ["x"], {"price": "1"}):
        client = FakeRawClient(invalid_value=invalid)
        transport = BinanceStreamTransport(client, timeout_seconds=5.0)
        transport.connect(stream_path="btcusdt@forceOrder")

        with pytest.raises(BinanceWebSocketError) as captured:
            transport.receive()

        assert captured.value.code is BinanceWebSocketErrorCode.WS_INVALID_PAYLOAD


def test_receive_requires_open_connection():
    transport = BinanceStreamTransport(
        FakeRawClient(),
        timeout_seconds=5.0,
    )

    with pytest.raises(BinanceWebSocketError) as captured:
        transport.receive()

    assert captured.value.code is BinanceWebSocketErrorCode.WS_CONNECTION_FAILED


def test_connect_after_close_is_rejected():
    client = FakeRawClient()
    transport = BinanceStreamTransport(client, timeout_seconds=5.0)
    transport.connect(stream_path="btcusdt@forceOrder")
    transport.close()

    with pytest.raises(BinanceWebSocketError) as captured:
        transport.connect(stream_path="btcusdt@forceOrder")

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
