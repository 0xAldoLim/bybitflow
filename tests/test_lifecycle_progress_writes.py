"""A tick writes a setup when something happened to it, and read progress only now and then."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from bybit_flow.lifecycle import (
    PROGRESS_WRITE_MS,
    TAPE_MARGIN_MS,
    progress_interval,
    progress_only,
    tick,
)
from bybit_flow.models import Signal, Trade
from bybit_flow.orderflow import Book, Tape
from bybit_flow.storage import Store

START = 1_000_000  # Well after the tape started, as in a running system.


def harness(settings, signal, store):
    signal.source = "binance"
    signal.state = "ALERTED"
    signal.direction = "LONG"
    signal.horizon_profile = "CORE_INTRADAY"
    signal.stop, signal.tp1, signal.tp2 = 95, 115, 120
    signal.zone = (99.0, 101.0)
    signal.created_ms = START
    signal.trigger_expires_ms = START + 600_000
    signal.holding_deadline_ms = signal.expires_ms = START + 3_600_000
    store.signal(signal)
    tape, book = Tape(), Book()
    tape.reset(0)
    book.valid = True
    book.bids, book.asks = {Decimal("103.99"): Decimal(10)}, {Decimal("104.01"): Decimal(10)}
    streams = SimpleNamespace(
        tapes={signal.symbol: tape},
        books={signal.symbol: book},
        selected=(signal.symbol,),
        select=AsyncMock(),
    )
    scanner = SimpleNamespace(
        store=store,
        settings=settings,
        exchange="binance",
        api=Mock(),
        streams=streams,
        recorder=Mock(healthy=True),
        reconcile_pending=set(),
    )
    writes = []
    real = store.monitor
    store.monitor = lambda s: writes.append(s.coverage.get("last_monitor_ms")) or real(s)

    async def at(now, price=None):
        if price is not None:
            tape.add(
                Trade(signal.symbol, now - 100, now - 100, f"t{now}", "Buy", Decimal(str(price)), Decimal(1))
            )
        book.event_ms = book.receipt_ms = now
        await tick(scanner, now)
        return store.signals()[0]

    at.tape, at.recorder = tape, scanner.recorder
    return at, writes


async def test_quiet_ticks_write_progress_once_per_interval_and_events_at_once(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    interval = progress_interval(settings)
    assert interval == PROGRESS_WRITE_MS and interval * 3 <= settings.trade_stale_ms

    first = await at(START + 1000, 104)  # Outside the zone: nothing but read progress.
    assert len(writes) == 1 and first["coverage"]["monitor_cursor_event_ms"] == START + 900
    for second in range(2, 5):
        saved = await at(START + second * 1000, 104 + second / 10)
    assert len(writes) == 1  # Three quiet seconds: nothing written.
    assert saved["coverage"]["monitor_cursor_event_ms"] == START + 900
    assert "observed_entry_ms" not in saved["evidence"]

    saved = await at(START + 5000, 100)  # A trade in the zone is an event: written this tick.
    assert len(writes) == 2
    assert saved["evidence"]["observed_entry_ms"] == START + 4900
    assert saved["coverage"]["monitor_cursor_event_ms"] == START + 4900

    for second in range(6, 10):
        await at(START + second * 1000, 104)
    assert len(writes) == 2
    saved = await at(START + 5000 + interval, 104)  # The interval is up: progress is written.
    assert len(writes) == 3
    assert saved["coverage"]["monitor_cursor_event_ms"] == START + 5000 + interval - 100
    assert saved["evidence"]["latest_observed_price"] == 104
    store.close()


async def test_progress_left_unwritten_is_read_again_so_no_event_is_missed(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    await at(START + 1000, 100)  # Entry: a target only counts after one.
    await at(START + 2000, 104.5)  # Not written.
    assert len(writes) == 1
    # The target trades one second later. The tick starts again from the stored cursor,
    # reads the unwritten trade and the target trade, and ends the setup.
    saved = await at(START + 3000, 116)
    assert saved["state"] == "RESOLVED"
    assert saved["coverage"]["terminal_reason"] == "PLANNED_TARGET_CROSSED"
    assert saved["evidence"]["terminal_event"]["effective_ms"] == START + 2900
    store.close()


async def test_a_stop_in_an_unwritten_stretch_is_still_found(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    await at(START + 1000, 100)  # Entry.
    await at(START + 2000, 99.5)
    saved = await at(START + 3000, 94)
    assert saved["state"] == "INVALIDATED"
    assert saved["coverage"]["terminal_reason"] == "PLANNED_STOP_CROSSED"
    store.close()


def test_progress_only_sees_any_other_change(signal):
    signal.coverage = {"monitor_cursor_event_ms": 1, "monitoring": "active"}
    signal.evidence = {"latest_observed_price": 1.0, "flow": {"available": True}}
    stored = signal.model_dump(mode="json")

    def changed(**edit):
        copy = Signal.model_validate(stored)
        for path, value in edit.items():
            target, _, key = path.partition("__")
            if key:
                getattr(copy, target)[key] = value
            else:
                setattr(copy, target, value)
        return progress_only(stored, copy)

    assert changed()
    assert changed(coverage__monitor_cursor_event_ms=2, coverage__last_monitor_ms=3)
    assert changed(coverage__last_checked_trade_id="a", coverage__monitor_cursor_receipt_ms=4)
    assert changed(evidence__latest_observed_price=2.0)
    assert not changed(coverage__monitoring="paused")
    assert not changed(coverage__monitor_status="FEED_STALE")
    assert not changed(evidence__observed_entry_ms=5)
    assert not changed(evidence__flow={"available": False})
    assert not changed(state="ALERTED" if stored["state"] != "ALERTED" else "CONFIRMED")
    assert not changed(invalidation="x")


def test_progress_interval_stays_inside_the_freshness_window(settings):
    assert progress_interval(settings.model_copy(update={"trade_stale_ms": 3000})) == 1000
    assert progress_interval(settings.model_copy(update={"trade_stale_ms": 60_000})) == PROGRESS_WRITE_MS


async def test_progress_is_written_every_tick_while_the_tape_is_close_to_the_cursor(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    await at(START + 1000, 104)
    tape = at.tape
    tape.coverage_start = START - TAPE_MARGIN_MS + 10_000  # The tape keeps under a minute behind.
    for second in range(2, 5):
        saved = await at(START + second * 1000, 104)
    assert len(writes) == 4
    assert saved["coverage"]["monitor_cursor_event_ms"] == START + 3900
    assert saved["coverage"]["monitor_status"] == "MONITOR_READY"
    store.close()


async def test_a_status_change_alone_and_a_clock_step_back_are_written(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    await at(START + 1000, 104)
    await at(START + 2000, 104)
    assert len(writes) == 1
    at.recorder.healthy = False  # Monitoring pauses: a change of status, no trade involved.
    saved = await at(START + 3000, 104)
    assert len(writes) == 2 and saved["coverage"]["monitoring"] == "paused"
    at.recorder.healthy = True
    await at(START + 4000, 104)
    assert len(writes) == 3
    await at(START + 3500)  # The clock was corrected backwards: written, not skipped.
    assert len(writes) == 4
    store.close()


async def test_a_reconnect_after_unwritten_progress_pauses_from_the_stored_cursor(settings, signal):
    store = Store(settings.data_dir)
    at, writes = harness(settings, signal, store)
    await at(START + 1000, 104)
    await at(START + 2000, 104)  # Not written.
    at.tape.reset(START + 2500)  # The stream reconnected: trades before this are gone.
    saved = await at(START + 3000, 104)
    assert saved["coverage"]["monitor_status"] == "RECONCILIATION_PENDING"
    assert saved["coverage"]["monitor_cursor_event_ms"] == START + 900  # Reconciliation starts here.
    store.close()
