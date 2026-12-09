"""Transient failures must not leave a lasting restart or reconnect delay behind."""

import asyncio
import json
import random
import sqlite3
from collections import deque
from types import SimpleNamespace

import pytest

from bybit_flow import native_streams, supervision
from bybit_flow.cross_venue import CrossVenue
from bybit_flow.db_runtime import diagnostic_key
from bybit_flow.lifecycle import tick
from bybit_flow.native_streams import NativeStreams
from bybit_flow.orderflow import Book, Tape
from bybit_flow.storage import Store


class Done(Exception):
    pass


class MemoryStore:
    def __init__(self):
        self.kv = {}

    def get(self, key, default=None):
        return self.kv.get(key, default)

    def put(self, key, value):
        self.kv[key] = value


def fake_time(monkeypatch, module):
    clock = [0.0]
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock[0]), raising=False)
    monkeypatch.setattr(random, "random", lambda: 0.0)
    return clock


def fake_sleep(monkeypatch, limit):
    delays = []

    async def sleep(delay):
        delays.append(delay)
        if len(delays) == limit:
            raise Done

    monkeypatch.setattr(asyncio, "sleep", sleep)
    return delays


async def test_supervisor_restarts_quickly_again_after_a_long_healthy_run(monkeypatch):
    clock = fake_time(monkeypatch, supervision)
    runs = iter([1] * 7 + [400, 1, 1])  # Seconds each attempt ran before it failed.

    async def factory():
        clock[0] += next(runs)
        raise RuntimeError("transient")

    delays = fake_sleep(monkeypatch, 10)
    store = MemoryStore()
    with pytest.raises(Done):
        await supervision.supervise(store, "lifecycle", factory)
    # Quick failures back off to the cap; one long healthy run starts over.
    assert delays == [2, 4, 8, 16, 32, 60, 60, 2, 4, 8]
    record = store.get("supervisor:lifecycle")
    assert record["state"] == "RECOVERING" and record["retries"] == 3 and record["retry_seconds"] == 8


async def test_supervisor_cancellation_still_propagates(monkeypatch):
    async def factory():
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await supervision.supervise(MemoryStore(), "lifecycle", factory)


async def test_native_stream_backoff_resets_after_a_healthy_connection(monkeypatch):
    clock = fake_time(monkeypatch, native_streams)
    symbol = "BTCUSDT"
    settings = SimpleNamespace(book_stale_ms=5000, trade_stale_ms=15000, tape_max_trades=100)
    recorder = SimpleNamespace(healthy=True, offer=lambda *args, **kwargs: True)
    streams = NativeStreams(settings, MemoryStore(), recorder, SimpleNamespace(name="okx", metadata={}))
    streams.books[symbol], streams.tapes[symbol] = Book(), Tape(100, source="okx", symbol=symbol)
    streams.liquidations[symbol], streams.frames[symbol] = deque(maxlen=10), deque(maxlen=10)
    runs = iter([1] * 7 + [120, 1, 1])  # Seconds each connection lasted before it dropped.

    async def okx(name):
        clock[0] += next(runs)
        raise ConnectionError("dropped")

    streams.okx = okx
    delays = fake_sleep(monkeypatch, 10)
    with pytest.raises(Done):
        await streams.run_symbol(symbol)
    # Consecutive connect failures still double; a healthy connection starts over.
    assert delays == [1, 2, 4, 8, 16, 32, 60, 1, 2, 4]
    assert streams.reconnects[symbol] == 10


def test_diagnostic_key_recognises_peer_venue_and_lifecycle_status_keys():
    for key in (
        "secondary:binance:feed:binance:BTCUSDT",
        "secondary:binance:feed:BTCUSDT",
        "secondary:okx:liquidity:okx:BTCUSDT",
        "secondary:binance:stream_health",
        "secondary:binance:depth_recovery:binance:BTCUSDT",
        "active_lifecycle",
        "required_candidate_symbols:bybit",
        "active_lifecycle_symbols:okx",
        "lifecycle_error:abc",
        "feed:bybit:BTCUSDT",
    ):
        assert diagnostic_key(key), key
    for key in (
        "secondary:binance:signal:abc",
        "secondary:binance",
        "secondary:",
        "critical-receipt",
        "thesis_health:abc",
        "bybitflow_v2_cutover",
        "cross_health:binance",
        "active_exchange",
    ):
        assert not diagnostic_key(key), key


async def test_lifecycle_tick_survives_a_locked_status_write(tmp_path):
    store = Store(tmp_path)
    store.enable_runtime()

    class Streams:
        required_symbols = set()
        tapes, books = {}, {}

        async def select(self, symbols, *, retain_selected=False):
            pass

    scanner = SimpleNamespace(
        store=store,
        exchange="bybit",
        streams=Streams(),
        recorder=SimpleNamespace(critical_symbols=set(), healthy=True),
        reconcile_pending=set(),
    )
    scanner.cross_venue = CrossVenue(scanner)
    blocker = sqlite3.connect(tmp_path / "research.sqlite")
    blocker.execute("BEGIN IMMEDIATE")
    await tick(scanner, 1_000)  # Another writer holds the lock: the tick must carry on.
    blocker.rollback()
    blocker.close()
    await tick(scanner, 2_000)
    await store.stop_runtime()
    rows = dict(store.db.execute("SELECT key, payload FROM kv").fetchall())
    assert json.loads(rows["active_lifecycle"])["at_ms"] == 2_000
    assert json.loads(rows["active_lifecycle"])["status"] == "MONITOR_READY"
    for key in (
        "required_candidate_symbols:bybit",
        "active_lifecycle_symbols:bybit",
        "required_candidate_symbols:binance",
        "active_lifecycle_symbols:binance",
    ):
        assert json.loads(rows[key]) == [], key
    store.close()


async def test_peer_venue_feed_status_write_survives_a_locked_database(tmp_path):
    from bybit_flow.cross_venue import ScopedStore

    store = Store(tmp_path)
    store.enable_runtime()
    blocker = sqlite3.connect(tmp_path / "research.sqlite")
    blocker.execute("BEGIN IMMEDIATE")
    try:
        # Another writer holds the lock: a peer venue's feed status must not raise.
        ScopedStore(store, "binance").put("feed:binance:BTCUSDT", {"state": "LIVE", "at_ms": 1_000})
    finally:
        blocker.rollback()
        blocker.close()
    await store.stop_runtime()
    store.close()
