"""Lightweight original-venue executed-path monitoring of immutable plans."""

import asyncio
import math

from .models import Signal
from .storage import now_ms

TERMINAL = {"INVALIDATED", "EXPIRED", "RESOLVED"}


def expiry_mark(signal, price, price_ms, deadline_ms, max_age_ms, method, entered_ms=None):
    """Estimate the frozen plan's value at expiry without claiming an account fill."""
    entered = entered_ms if entered_ms is not None else signal.evidence.get("observed_entry_ms")
    if entered is None or price_ms is None or not entered < price_ms <= deadline_ms:
        return None
    if deadline_ms - price_ms > max_age_ms:
        return None
    try:
        price = float(price)
        entry = float(signal.entry)
        distance = abs(entry - float(signal.stop))
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(x) and x > 0 for x in (price, entry, distance)):
        return None
    gross_move = (1 if signal.direction == "LONG" else -1) * (price - entry)
    result = dict(
        policy="expiry-mark-v1",
        method=method,
        mark_price=price,
        mark_ms=price_ms,
        deadline_ms=deadline_ms,
        observed_entry_ms=entered,
        gross_pct=100 * gross_move / entry,
        gross_r=gross_move / distance,
        estimated_net_r=None,
        estimated_net_pct=None,
        classification="FAVORABLE_GROSS_COSTS_UNKNOWN"
        if gross_move > 0
        else "UNFAVORABLE_GROSS_COSTS_UNKNOWN"
        if gross_move < 0
        else "FLAT_GROSS_COSTS_UNKNOWN",
        account_fill_verified=False,
    )
    cost = signal.risk.get("cost_per_base")
    if cost is not None:
        try:
            cost = float(cost)
        except (TypeError, ValueError):
            return result
        if math.isfinite(cost) and cost >= 0:
            net_move = gross_move - cost
            result.update(
                estimated_net_r=net_move / distance,
                estimated_net_pct=100 * net_move / entry,
                classification="ESTIMATED_PROFIT"
                if net_move > 0
                else "ESTIMATED_LOSS"
                if net_move < 0
                else "ESTIMATED_FLAT",
            )
    return result


def retire_tradingview(store):
    """Close legacy nonterminal chart setups once, preserving their frozen plans."""
    retired = 0
    for payload in store.active_signals():
        if payload.get("source") != "tradingview":
            continue
        signal = Signal.model_validate(payload)
        signal.state = "INVALIDATED"
        signal.invalidation = "TRADINGVIEW_SUBSYSTEM_RETIRED"
        signal.coverage["terminal_reason"] = signal.invalidation
        signal.evidence["terminal_event"] = dict(
            source="tradingview", method="SUBSYSTEM_RETIREMENT", detected_ms=now_ms()
        )
        store.signal(signal, signal.invalidation)
        retired += 1
    return retired


def source_feed(scanner, source):
    if source == scanner.exchange:
        return scanner.api, scanner.streams
    manager = getattr(scanner, "cross_venue", None)
    return manager.peers.get(source, (None, None)) if manager else (None, None)


def advance_trades(signal, tape, now):
    cursor = signal.coverage.get("monitor_cursor_event_ms", signal.created_ms)
    last_id = signal.coverage.get("last_checked_trade_id")
    path = []
    for trade in reversed(tape.trades):
        if trade.trade_id == last_id or trade.event_ms < cursor:
            break
        path.append(trade)
    path.reverse()
    deadline = (
        (signal.holding_deadline_ms or signal.expires_ms)
        if signal.state == "ALERTED"
        else (signal.trigger_expires_ms or signal.expires_ms)
    )
    for trade in path:
        if trade.receipt_ms > now or trade.event_ms > now or trade.event_ms > deadline:
            continue
        price = float(trade.price)
        signal.coverage.update(
            monitor_cursor_event_ms=trade.event_ms,
            monitor_cursor_receipt_ms=trade.receipt_ms,
            last_checked_trade_id=trade.trade_id,
        )
        signal.evidence["latest_observed_price"] = price
        if signal.zone[0] <= price <= signal.zone[1] and trade.event_ms <= (
            signal.trigger_expires_ms or signal.expires_ms
        ):
            if "observed_entry_ms" not in signal.evidence:
                signal.evidence.update(
                    observed_entry_ms=trade.event_ms,
                    observed_entry_price=price,
                    observed_entry_method="LIVE_EXECUTED_TRADE",
                    observed_entry_source=trade.exchange,
                    observed_entry_trade_id=trade.trade_id,
                )
        stop = price <= signal.stop if signal.direction == "LONG" else price >= signal.stop
        entered = signal.evidence.get("observed_entry_ms") is not None
        tp1 = entered and (price >= signal.tp1 if signal.direction == "LONG" else price <= signal.tp1)
        tp2 = entered and (price >= signal.tp2 if signal.direction == "LONG" else price <= signal.tp2)
        for name, touched in (("tp1", tp1), ("tp2", tp2)):
            if touched:
                signal.evidence.setdefault(name + "_touch_ms", trade.event_ms)
        if stop or (tp1 and signal.state == "ALERTED" and signal.horizon_profile != "LEGACY"):
            signal.state = "INVALIDATED" if stop else "RESOLVED"
            reason = "PLANNED_STOP_CROSSED" if stop else "PLANNED_TARGET_CROSSED"
            signal.coverage["terminal_reason"] = signal.invalidation = reason
            signal.evidence["primary_outcome"] = "STOP" if stop else "TARGET"
            signal.evidence["terminal_event"] = dict(
                effective_ms=trade.event_ms,
                detected_ms=now,
                event_price=price,
                reference_price=signal.stop if stop else signal.tp1,
                stop_price=signal.stop,
                source=signal.source,
                method="LIVE_EXECUTED_TRADE",
                trigger_basis="LAST_EXECUTED_TRADE",
            )
            break
    signal.coverage["last_monitor_ms"] = now


async def bootstrap(scanner):
    """Restore original-venue subscriptions before broad discovery and reconcile gaps."""
    scanner.store.put("active_lifecycle", dict(status="BOOTSTRAPPING", at_ms=now_ms()))
    active = scanner.store.active_signals()
    native = [s for s in active if s["source"] != "tradingview"]
    if native and not scanner.source_ready:
        # Prefer the original venue; let its stream reconnect before considering rotation.
        from .exchanges import VenueAPI
        from .native_streams import NativeStreams
        from .streams import Streams

        source = next((s["source"] for s in native if s["state"] == "ALERTED"), native[0]["source"])
        await scanner.api.close()
        scanner.api = VenueAPI(source, scanner.settings, scanner.recorder)
        scanner.streams = (
            Streams(scanner.settings, scanner.store, scanner.recorder)
            if source == "bybit"
            else NativeStreams(scanner.settings, scanner.store, scanner.recorder, scanner.api)
        )
        scanner.source_ready = True
        scanner.store.put(
            "active_exchange",
            dict(current=source, at_ms=now_ms(), reason="Restored original-source lifecycle feed"),
        )
    scanner.streams.required_symbols = set(scanner.pending_symbols())
    scanner.recorder.critical_symbols = {s["symbol"] for s in native} | {"BTCUSDT", "ETHUSDT"}
    await scanner.streams.select(scanner.pending_symbols(), retain_selected=True)
    if getattr(scanner, "cross_venue", None):
        await scanner.cross_venue.restore_required()
    for payload in native:
        signal = Signal.model_validate(payload)
        signal.coverage.update(monitoring="paused", monitor_status="RECONCILIATION_PENDING")
        scanner.store.signal(signal, "Startup reconciliation required")
    scanner.lifecycle_bootstrapped.set()


# What a tick changes when nothing happened to the setup: how far the tape has been read.
PROGRESS_COVERAGE = frozenset(
    {"last_checked_trade_id", "last_monitor_ms", "monitor_cursor_event_ms", "monitor_cursor_receipt_ms"}
)
PROGRESS_EVIDENCE = frozenset({"latest_observed_price"})
PROGRESS_WRITE_MS = 5000
# A tape that keeps less than this behind the stored cursor could drop trades that
# have been read but not recorded as read; then progress is written every tick.
TAPE_MARGIN_MS = 60_000


def progress_only(stored, signal):
    """True when the setup differs from its stored record only in read progress.

    A tick re-reads every active setup from the store, so progress that is not written is
    simply read again from the tape on the next tick: an entry, target or stop found there
    is a real change and is written at once.
    """
    current = signal.model_dump(mode="json")
    for key, value in current.items():
        if key == "coverage":
            ignore = PROGRESS_COVERAGE
        elif key == "evidence":
            ignore = PROGRESS_EVIDENCE
        elif value != stored.get(key):
            return False
        else:
            continue
        before = stored.get(key) or {}
        if value.keys() - ignore != before.keys() - ignore:
            return False
        if any(value[k] != before[k] for k in value.keys() - ignore):
            return False
    return current.keys() == stored.keys()


def tape_keeps(tape, stored):
    cursor = (stored.get("coverage") or {}).get("monitor_cursor_event_ms", stored["created_ms"])
    return bool(tape) and tape.coverage_start is not None and cursor - tape.coverage_start >= TAPE_MARGIN_MS


def progress_interval(settings):
    # Other loops judge a setup's freshness by its stored progress against trade_stale_ms.
    return min(PROGRESS_WRITE_MS, getattr(settings, "trade_stale_ms", PROGRESS_WRITE_MS) // 3)


async def tick(scanner, now):
    stored = [p for p in scanner.store.active_signals() if p["source"] != "tradingview"]
    active = [Signal.model_validate(p) for p in stored]
    stored = {p["id"]: p for p in stored}
    written = getattr(scanner, "_progress_written", None)
    if not isinstance(written, dict):
        written = scanner._progress_written = {}
    for ident in [i for i in written if i not in stored]:
        del written[ident]
    required = {s.symbol for s in active if s.source == scanner.exchange}
    scanner.store.put(
        "required_candidate_symbols:" + scanner.exchange,
        sorted({s.symbol for s in active if s.source == scanner.exchange and s.state != "ALERTED"}),
    )
    scanner.store.put(
        "active_lifecycle_symbols:" + scanner.exchange,
        sorted({s.symbol for s in active if s.source == scanner.exchange and s.state == "ALERTED"}),
    )
    scanner.streams.required_symbols = required
    scanner.recorder.critical_symbols = {s.symbol for s in active} | {"BTCUSDT", "ETHUSDT"}
    await scanner.streams.select(list(required), retain_selected=True)
    if getattr(scanner, "cross_venue", None):
        await scanner.cross_venue.restore_required()
    ready = pending = unavailable = stale = 0
    for signal in active:
        try:
            _, streams = source_feed(scanner, signal.source)
            tape = streams.tapes.get(signal.symbol) if streams else None
            book = streams.books.get(signal.symbol) if streams else None
            cursor = signal.coverage.get("monitor_cursor_event_ms", signal.created_ms)
            gap = not tape or tape.coverage_start is None or tape.coverage_start > cursor
            tape_fresh = bool(
                tape
                and 0 <= now - tape.last_receipt <= scanner.settings.trade_stale_ms
                and -2000 <= now - tape.last_event <= scanner.settings.trade_stale_ms
            )
            book_fresh = bool(book and book.fresh(now, scanner.settings.book_stale_ms))
            fresh = tape_fresh and book_fresh and scanner.recorder.healthy
            if gap:
                scanner.reconcile_pending.add(signal.id)
            if signal.id in scanner.reconcile_pending:
                signal.coverage.update(monitoring="paused", monitor_status="RECONCILIATION_PENDING")
                signal.coverage["reason_codes"] = [
                    "COVERAGE_SOURCE_RECONNECT_GAP" if gap else "COVERAGE_RECONCILIATION_PENDING"
                ]
                pending += 1
            else:
                if tape_fresh:
                    advance_trades(signal, tape, now)
                source_missing = not tape and not book
                monitor_status = (
                    "MONITOR_READY" if fresh else "SOURCE_UNAVAILABLE" if source_missing else "FEED_STALE"
                )
                signal.coverage.update(
                    monitoring="active" if fresh else "paused",
                    monitor_status=monitor_status,
                )
                ready += int(fresh)
                unavailable += int(source_missing)
                stale += int(not fresh and not source_missing)
                deadline = (
                    (signal.holding_deadline_ms or signal.expires_ms)
                    if signal.state == "ALERTED"
                    else (signal.trigger_expires_ms or signal.expires_ms)
                )
                if signal.state not in TERMINAL and now >= deadline:
                    signal.coverage["tracking_end"] = signal.state == "ALERTED"
                    if signal.state == "ALERTED" and fresh and not gap:
                        mark = expiry_mark(
                            signal,
                            signal.evidence.get("latest_observed_price"),
                            signal.coverage.get("monitor_cursor_event_ms"),
                            deadline,
                            scanner.settings.trade_stale_ms,
                            "LIVE_EXECUTED_TRADE",
                        )
                        if mark:
                            signal.evidence["expiry_mark"] = mark
                    signal.state = "EXPIRED"
                    signal.invalidation = "Original lifecycle deadline elapsed"
                    signal.coverage["terminal_reason"] = signal.invalidation
                    signal.evidence["terminal_event"] = dict(
                        effective_ms=deadline,
                        detected_ms=now,
                        reference_price=signal.entry,
                        source=signal.source,
                        method="LIFECYCLE_DEADLINE",
                    )
            if signal.state in TERMINAL:
                if signal.coverage.get("terminal_reason") == "PLANNED_STOP_CROSSED":
                    scanner.store.put(
                        "thesis_health:" + signal.id,
                        dict(
                            policy="thesis-health-v2",
                            state="HARD_FAILURE",
                            checked_ms=now,
                            reason="PLANNED_STOP_CROSSED",
                        ),
                    )
                scanner.store.signal(signal, signal.invalidation)
            elif (
                0 <= now - written.get(signal.id, 0) < progress_interval(scanner.settings)
                and tape_keeps(tape, stored[signal.id])
                and progress_only(stored[signal.id], signal)
            ):
                # Writing 100 KB a second per setup for a moved cursor stalls everything else.
                pass
            else:
                scanner.store.monitor(signal)
                written[signal.id] = now
        except Exception as exc:
            unavailable += 1
            scanner.store.put("lifecycle_error:" + signal.id, dict(at_ms=now, error_type=type(exc).__name__))
    scanner.store.put(
        "active_lifecycle",
        dict(
            at_ms=now,
            active_total=len(active),
            unique_symbols=len({s.symbol for s in active}),
            monitor_ready=ready,
            reconciliation_pending=pending,
            source_unavailable=unavailable,
            feed_stale=stale,
            degraded=unavailable + stale,
            status="RECONCILIATION_PENDING"
            if pending
            else "SOURCE_UNAVAILABLE"
            if unavailable
            else "FEED_STALE"
            if stale
            else "MONITOR_READY",
            oldest_monitor_age_ms=max(
                (now - s.coverage.get("last_monitor_ms", now) for s in active), default=0
            ),
        ),
    )


async def run(scanner):
    await bootstrap(scanner)
    while True:
        await tick(scanner, now_ms())
        await asyncio.sleep(1)


async def reconcile_loop(scanner):
    from .reconciliation import reconcile

    await scanner.lifecycle_bootstrapped.wait()
    while True:
        for payload in scanner.store.active_signals():
            if payload["id"] not in scanner.reconcile_pending:
                continue
            try:
                await reconcile(scanner, Signal.model_validate(payload), now_ms())
            except Exception as exc:
                scanner.store.put("reconciliation_error", dict(at_ms=now_ms(), error_type=type(exc).__name__))
        await asyncio.sleep(1)
