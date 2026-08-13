import json
from datetime import datetime, timezone

from backend.domain.book import BookUpdateAction
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.exchanges.binance.orderbook_ws import (
    BinanceOrderBookSynchronizationCoordinator,
    BinanceOrderBookSynchronizer,
    build_depth_ws_stream_path,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.exchanges.binance.websocket import BinanceStreamTransport


NOW = datetime(2026, 8, 12, 12, tzinfo=timezone.utc)


def raw(value):
    return json.dumps(value, separators=(",", ":")).encode()


def snapshot(last_update_id):
    return raw({"lastUpdateId": last_update_id, "bids": [["10.0", "1.0"]], "asks": [["11.0", "2.0"]]})


def diff(U, u, pu, event_time=1786521600001):
    return raw({"e": "depthUpdate", "E": event_time, "s": "BTCUSDT", "U": U, "u": u, "pu": pu, "b": [], "a": []})


class Client:
    def __init__(self, messages, log):
        self.messages = list(messages)
        self.log = log

    def connect(self, url, timeout):
        self.log.append("connect")

    def receive(self, timeout):
        self.log.append("receive")
        return self.messages.pop(0)

    def close(self):
        self.log.append("close")


class Snapshots:
    def __init__(self, payloads, log):
        self.payloads = list(payloads)
        self.log = log

    def get_depth_raw(self, symbol, limit):
        self.log.append("snapshot")
        return self.payloads.pop(0)


def synchronizer():
    instrument = InstrumentIdentity("binance", MarketType.PERPETUAL, "BTC", "USDT", "BTCUSDT")
    adapter = BinancePublicRestShadowAdapter(StaticBinanceInstrumentResolver((instrument,)))
    return BinanceOrderBookSynchronizer(adapter, symbol="BTCUSDT", clock=lambda: NOW)


def coordinator(messages, snapshots, log):
    transport = BinanceStreamTransport(
        Client(messages, log), timeout_seconds=1,
        stream_path=build_depth_ws_stream_path("BTCUSDT"),
    )
    return BinanceOrderBookSynchronizationCoordinator(
        transport, Snapshots(snapshots, log), synchronizer(), limit=5,
    )


def test_connects_before_snapshot_and_discards_stale_then_selects_bracket():
    log = []
    result = coordinator(
        [diff(990, 1000, 989), diff(999, 1002, 998), diff(1003, 1004, 1002)],
        [snapshot(1000)], log,
    ).run(max_messages=3, max_snapshots=1)

    assert log[:2] == ["connect", "snapshot"]
    assert [item.action for item in result.results] == [
        BookUpdateAction.IGNORED_OLD,
        BookUpdateAction.APPLIED,
        BookUpdateAction.APPLIED,
    ]
    assert result.results[1].diff.first_update_id == 999
    assert result.results[1].diff.final_update_id == 1002
    assert result.results[1].diff.previous_final_update_id == 998
    assert result.synchronized


def test_gap_reacquires_fresh_snapshot_and_reseeds_with_hard_bounds():
    log = []
    result = coordinator(
        [diff(1001, 1002, 999), diff(1005, 1006, 777), diff(2000, 2002, 1999)],
        [snapshot(1000), snapshot(2000)], log,
    ).run(max_messages=3, max_snapshots=2)

    assert [item.action for item in result.results] == [
        BookUpdateAction.APPLIED,
        BookUpdateAction.RESET_REQUIRED,
        BookUpdateAction.APPLIED,
    ]
    assert result.snapshots_fetched == 2
    assert result.messages_received == 3
    assert log.count("snapshot") == 2
    assert result.synchronized


def test_same_ms_sequence_and_replay_are_deterministic():
    messages = [diff(1001, 1002, 999, 1), diff(1004, 1005, 1002, 1)]
    first = coordinator(messages, [snapshot(1000)], []).run(max_messages=2, max_snapshots=1)
    second = coordinator(messages, [snapshot(1000)], []).run(max_messages=2, max_snapshots=1)

    assert first == second
    assert all(item.action is BookUpdateAction.APPLIED for item in first.results)
