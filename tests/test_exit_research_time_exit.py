"""Forward exit research closes open exits at the last full 1m bar before a frozen deadline."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from test_setup_v22 import NOW, tagged

from bybit_flow import path_research, setup_research
from bybit_flow.models import Candle
from bybit_flow.quality_v22 import apply
from bybit_flow.setup_research import advance, advance_mixed_batch
from bybit_flow.storage import Store

MINUTE = 60000
# Deadlines derive from creation time, so they rarely fall on a minute boundary.
OFFSET = 23456
LAST = NOW + 5 * MINUTE  # End of the last full bar before NOW + 5 min + OFFSET.


def candle(start, opening=100, high=100.1, low=99.9, close=100):
    return Candle(start, MINUTE, opening, high, low, close, 100, 10000)


def mirror(price, direction):
    return price if direction == "LONG" else 200 - price


def bar(start, direction="LONG", opening=100, high=100.1, low=99.9, close=100):
    """A LONG-frame bar; SHORT plans see the same path mirrored around 100."""
    if direction == "LONG":
        return candle(start, opening, high, low, close)
    return candle(start, 200 - opening, 200 - low, 200 - high, 200 - close)


def job(signal, settings, instrument, deadline, direction="LONG", hold_min=10000, root=None):
    s, b = tagged(signal, settings, instrument)
    if direction == "SHORT":
        s.direction, s.zone = "SHORT", (99, 101)
        s.stop, s.tp1, s.tp2 = 102, 94, 92
    s.holding_deadline_ms = deadline
    s.expected_hold_min = hold_min
    s.trigger_expires_ms = NOW + 2 * MINUTE
    apply(s, 100.01 if direction == "LONG" else 99.99, NOW, book=b, settings=settings)
    store = Store(root or settings.data_dir)
    with store.db:
        setup_research.register(store, s, NOW)
    row = store.db.execute("SELECT deadline_ms,payload FROM setup_path_jobs WHERE signal_id=?", (s.id,))
    deadline_ms, raw = row.fetchone()
    p = json.loads(raw)
    assert deadline_ms == deadline and p["direction"] == direction and p["decision_ms"] == NOW
    assert p["decay_after_ms"] > deadline  # Edge decay stays out of these paths.
    return s, store, p


def label(store, ident):
    raw = store.db.execute("SELECT payload FROM setup_path_labels WHERE signal_id=?", (ident,)).fetchone()
    return json.loads(raw[0]) if raw else None


def pending(store, ident):
    return store.db.execute(
        "SELECT next_ms,cursor_ms,payload FROM setup_path_jobs WHERE signal_id=?", (ident,)
    ).fetchone()


def quiet_path(direction, last_close=100.8, after=None):
    """Entry on the first bar, no level touched later, final full bar closing at last_close."""
    bars = [bar(NOW + i * MINUTE, direction) for i in range(4)]
    bars.append(bar(NOW + 4 * MINUTE, direction, high=100.9, low=99.9, close=last_close))
    if after:
        bars.append(after)
    return bars


@pytest.mark.parametrize("direction", ["LONG", "SHORT"])
def test_open_exits_close_at_last_full_bar_before_unaligned_deadline(signal, settings, instrument, direction):
    s, store, plan = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET, direction)
    # The bar spanning the deadline would hit every target; it must never be used.
    beyond = bar(NOW + 5 * MINUTE, direction, high=110, low=99.9, close=109)
    advance(store, s.id, quiet_path(direction, after=beyond), NOW + 10 * MINUTE)
    p = label(store, s.id)
    assert pending(store, s.id) is None
    assert store.db.execute("SELECT count(*) FROM setup_path_labels").fetchone()[0] == 1
    assert p["state"] == "OBSERVED" and p["complete"]
    gross = 0.4  # (100.8 - 100) / 2 for LONG, mirrored for SHORT.
    for row in p["policies"].values():
        assert row["outcome"] == "TIME_EXIT" and row["complete"]
        assert row["exit_ms"] == LAST and row["exit_price"] == pytest.approx(mirror(100.8, direction))
        assert row["net_r"] == pytest.approx(gross - plan["cost_per_base"] / plan["risk"])
    assert p["time_exit_r"] == p["policies"]["execution_tp1"]["net_r"]
    assert "idle_passes" not in p
    assert p["end_rule"] == "last_full_bar_at_or_before_deadline"
    assert p["policy"] == "setup-exit-research-v22"
    store.close()


def test_bar_ending_after_the_deadline_is_never_read(signal, settings, instrument):
    s, store, _ = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET)
    bars = quiet_path("LONG")[:-1]  # The final full bar is missing from this response.
    advance(store, s.id, bars + [candle(NOW + 5 * MINUTE, high=110, close=109)], NOW + 10 * MINUTE)
    p = label(store, s.id)
    assert p["state"] == "INCOMPLETE" and not p["complete"]
    assert all(r["outcome"] is None and r["net_r"] is None for r in p["policies"].values())
    store.close()


def test_minute_aligned_deadline_keeps_its_time_exit(signal, settings, instrument):
    s, store, plan = job(signal, settings, instrument, NOW + 5 * MINUTE)
    advance(store, s.id, quiet_path("LONG", after=candle(NOW + 5 * MINUTE, high=110)), NOW + 10 * MINUTE)
    p = label(store, s.id)
    assert pending(store, s.id) is None and p["complete"]
    row = p["policies"]["execution_tp1"]
    assert row["outcome"] == "TIME_EXIT" and row["exit_ms"] == LAST
    assert row["net_r"] == pytest.approx(0.4 - plan["cost_per_base"] / plan["risk"])
    store.close()


def test_stop_or_target_on_the_last_bar_wins_over_the_time_exit(signal, settings, instrument):
    s, store, plan = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET)
    bars = quiet_path("LONG")[:-1] + [candle(NOW + 4 * MINUTE, high=101.2, low=99.9, close=100.9)]
    advance(store, s.id, bars, NOW + 10 * MINUTE)
    p = label(store, s.id)
    cost = plan["cost_per_base"] / plan["risk"]
    assert p["policies"]["r050"]["outcome"] == "TARGET"
    assert p["policies"]["r050"]["net_r"] == pytest.approx(0.5 - cost)
    assert p["policies"]["r075"]["outcome"] == "TIME_EXIT"
    assert p["policies"]["r075"]["net_r"] == pytest.approx(0.45 - cost)
    signal.id = "stopped"
    s, store2, plan = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET, root=settings.data_dir)
    bars = quiet_path("LONG")[:-1] + [candle(NOW + 4 * MINUTE, high=100.2, low=97.5, close=98.5)]
    advance(store2, s.id, bars, NOW + 10 * MINUTE)
    p = label(store2, s.id)
    assert all(r["outcome"] == "STOP" for r in p["policies"].values())
    assert p["policies"]["r100"]["net_r"] == pytest.approx(-1 - plan["cost_per_base"] / plan["risk"])
    store.close()
    store2.close()


def old_rule(cursor, deadline):
    """The rule before this release: only a bar ending at/after the deadline closed a job."""
    return cursor >= deadline


def stuck(signal, settings, instrument, monkeypatch, direction="LONG"):
    s, store, plan = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET, direction)
    with monkeypatch.context() as m:
        m.setattr(setup_research, "at_end", old_rule)
        advance(store, s.id, quiet_path(direction), NOW + 10 * MINUTE)
    next_ms, cursor, raw = pending(store, s.id)
    assert cursor == LAST and label(store, s.id) is None
    assert all(r["outcome"] is None for r in json.loads(raw)["policies"].values())
    return s, store, plan


def worker_window(cursor, direction="LONG", count=300, closes=None):
    """What the research worker fetches: 300 bars from one minute before the cursor."""
    closes = closes or {}
    return [
        # The entry bar at NOW touches the entry only, so no exit ordering is ambiguous.
        bar(t, direction) if t == NOW else bar(t, direction, high=100.9, close=closes.get(t, 100.8))
        for t in range(cursor - MINUTE, cursor - MINUTE + count * MINUTE, MINUTE)
    ]


def test_job_stuck_at_its_last_bar_finishes_from_that_bar_close(signal, settings, instrument, monkeypatch):
    s, store, plan = stuck(signal, settings, instrument, monkeypatch)
    # Replaying the last bar through the bar loop would flag a coverage gap (its start
    # is not the cursor) and erase every net R; it is used for its close only.
    advance(store, s.id, worker_window(LAST, closes={LAST - MINUTE: 100.8}), NOW + 20 * MINUTE)
    p = label(store, s.id)
    assert pending(store, s.id) is None
    assert p["state"] == "OBSERVED" and p["complete"] and p["coverage_complete"]
    for row in p["policies"].values():
        assert row["outcome"] == "TIME_EXIT" and row["exit_ms"] == LAST
        assert row["net_r"] == pytest.approx(0.4 - plan["cost_per_base"] / plan["risk"])
    store.close()


def test_entry_on_the_final_bar_keeps_exits_open(signal, settings, instrument, monkeypatch):
    # The entry candle cannot order entry and exits, before or after this release.
    deadline = NOW + 2 * MINUTE + OFFSET
    bars = [candle(NOW, 101, 101.2, 100.5, 101), candle(NOW + MINUTE, close=100.05)]
    for name, rule in (("old", old_rule), ("new", setup_research.at_end)):
        signal.id = name
        s, store, _ = job(signal, settings, instrument, deadline)
        with monkeypatch.context() as m:
            m.setattr(setup_research, "at_end", rule)
            advance(store, s.id, bars, NOW + 10 * MINUTE)
        if name == "old":
            assert pending(store, s.id)[1] == NOW + 2 * MINUTE  # Saved at its final bar.
            advance(store, s.id, worker_window(NOW + 2 * MINUTE), NOW + 20 * MINUTE)
        p = label(store, s.id)
        assert p["entered_ms"] == NOW + 2 * MINUTE and not p["complete"]
        assert all(r["outcome"] is None for r in p["policies"].values())
        store.close()


def test_stuck_job_without_its_last_bar_ends_incomplete_without_a_price(
    signal, settings, instrument, monkeypatch
):
    s, store, _ = stuck(signal, settings, instrument, monkeypatch)
    advance(store, s.id, worker_window(LAST)[1:], NOW + 20 * MINUTE)  # History gap at the last bar.
    p = label(store, s.id)
    assert pending(store, s.id) is None
    assert p["state"] == "INCOMPLETE" and not p["complete"]
    assert all(r["outcome"] is None and r["net_r"] is None for r in p["policies"].values())
    store.close()


def test_stuck_job_waits_when_the_response_has_no_bars(signal, settings, instrument, monkeypatch):
    s, store, _ = stuck(signal, settings, instrument, monkeypatch)
    advance(store, s.id, [], NOW + 20 * MINUTE)
    next_ms, cursor, raw = pending(store, s.id)
    assert cursor == LAST and next_ms == NOW + 22 * MINUTE and json.loads(raw)["idle_passes"] == 1
    assert label(store, s.id) is None
    # The scheduling counter is job state only; it never enters the label.
    advance(store, s.id, worker_window(LAST), NOW + 30 * MINUTE)
    p = label(store, s.id)
    assert p["complete"] and "idle_passes" not in p
    store.close()


def test_unusable_final_bar_ends_incomplete(signal, settings, instrument, monkeypatch):
    s, store, _ = stuck(signal, settings, instrument, monkeypatch)
    window = worker_window(LAST)
    window[0] = candle(LAST - MINUTE, high=99, low=101)  # Inconsistent OHLC.
    advance(store, s.id, window, NOW + 20 * MINUTE)
    p = label(store, s.id)
    assert p["state"] == "INCOMPLETE" and pending(store, s.id) is None
    assert all(r["outcome"] is None for r in p["policies"].values())
    store.close()


def test_no_entry_result_is_unchanged(signal, settings, instrument, monkeypatch, tmp_path):
    results = []
    for rule in (old_rule, setup_research.at_end):
        root = tmp_path / rule.__name__
        s, store, _ = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET, root=root)
        bars = [candle(NOW + i * MINUTE, 101, 101.2, 100.5, 101) for i in range(7)]
        with monkeypatch.context() as m:
            m.setattr(setup_research, "at_end", rule)
            advance(store, s.id, bars, NOW + 10 * MINUTE)
        p = label(store, s.id)
        assert p["state"] == "NO_ENTRY" and pending(store, s.id) is None
        results.append(p)
        store.close()
    assert results[0] == results[1]


def test_existing_label_is_never_overwritten(signal, settings, instrument):
    s, store, _ = job(signal, settings, instrument, NOW + 5 * MINUTE + OFFSET)
    with store.db:
        store.db.execute("INSERT INTO setup_path_labels VALUES(?,?,?)", (s.id, 1, '{"kept": true}'))
    advance(store, s.id, quiet_path("LONG"), NOW + 10 * MINUTE)
    assert label(store, s.id) == {"kept": True} and pending(store, s.id) is None
    store.close()


def test_far_behind_job_closes_after_several_bounded_passes(signal, settings, instrument):
    deadline = NOW + 1000 * MINUTE + OFFSET
    s, store, plan = job(signal, settings, instrument, deadline)
    last = NOW + 1000 * MINUTE
    now, passes = NOW + 2000 * MINUTE, 0
    while pending(store, s.id):
        passes += 1
        assert passes <= 5
        cursor = pending(store, s.id)[1]
        window = worker_window(cursor, closes={last - MINUTE: 100.6})
        advance(store, s.id, [b for b in window if b.end <= now], now)
    p = label(store, s.id)
    assert passes == 4  # 299 new bars per pass after the one-bar overlap.
    for row in p["policies"].values():
        assert row["outcome"] == "TIME_EXIT" and row["exit_ms"] == last
        assert row["net_r"] == pytest.approx(0.3 - plan["cost_per_base"] / plan["risk"])
    assert p["complete"]
    store.close()


def test_no_progress_backs_off_to_a_cap_and_progress_resets_it(signal, settings, instrument):
    s, store, _ = job(signal, settings, instrument, NOW + 200 * MINUTE + OFFSET)
    now = NOW + 100 * MINUTE
    waits = []
    for i in range(9):
        advance(store, s.id, [], now)
        waits.append(pending(store, s.id)[0] - now)
        if i == 1:
            # A response that stops before the cursor (shared with a job further behind) is neutral.
            advance(store, s.id, [candle(NOW - 5 * MINUTE)], now)
            assert json.loads(pending(store, s.id)[2])["idle_passes"] == 2
            assert pending(store, s.id)[0] - now == 4 * MINUTE
            # So is a shared window that ends exactly at the cursor: nothing was fetched past it.
            advance(store, s.id, [candle(NOW - 2 * MINUTE), candle(NOW - MINUTE)], now)
            assert json.loads(pending(store, s.id)[2])["idle_passes"] == 2
            assert pending(store, s.id)[0] - now == 4 * MINUTE
    waits = [w // MINUTE for w in waits]
    assert waits == [2, 4, 8, 16, 32, 60, 60, 60, 60]
    advance(store, s.id, [candle(NOW)], now)
    next_ms, cursor, raw = pending(store, s.id)
    assert cursor == NOW + MINUTE and next_ms == now + MINUTE and "idle_passes" not in json.loads(raw)
    # Waiting for a bar that has not closed yet is not counted.
    advance(store, s.id, [], NOW + MINUTE + 30000)
    assert "idle_passes" not in json.loads(pending(store, s.id)[2])
    store.close()


# ------------------------------------------------------------------ swing engine


def swing(settings, signal, deadline):
    store = Store(settings.data_dir)
    signal.horizon_profile = "SWING"
    signal.trigger_expires_ms = NOW + 2 * MINUTE
    signal.holding_deadline_ms = deadline
    signal.evidence.update(
        score_components={"x": 1}, setup_features={"atr": 4}, execution={"short_horizon_noise": 6}
    )
    signal.risk = {"cost_per_base": 0.1}
    with store.db:
        path_research.register(store, signal, 61000)
        # The job deadline is max(primary, decision + 7 days); shortened as in existing tests.
        store.db.execute("UPDATE swing_path_jobs SET deadline_ms=?", (deadline,))
    return store


def swing_bars():
    return [
        Candle(60000, MINUTE, 101, 101.5, 100.5, 101, 10, 1000),  # Partial decision bar, no level.
        Candle(120000, MINUTE, 100, 100.2, 99.8, 100, 10, 1000),  # Entry.
        Candle(180000, MINUTE, 100, 101, 99, 100.5, 10, 1000),
        Candle(240000, MINUTE, 100.5, 102.5, 100, 102, 10, 1000),  # Last full bar before 323456.
    ]


def swing_label(store, ident):
    raw = store.db.execute("SELECT payload FROM swing_path_labels WHERE signal_id=?", (ident,)).fetchone()
    return json.loads(raw[0]) if raw else None


def test_swing_open_policies_expire_at_last_full_bar(settings, signal):
    store = swing(settings, signal, 300000 + OFFSET)
    beyond = Candle(300000, MINUTE, 102, 120, 101, 119, 10, 1000)
    path_research.advance(store, signal.id, swing_bars() + [beyond], 600000)
    p = swing_label(store, signal.id)
    assert store.db.execute("SELECT 1 FROM swing_path_jobs").fetchone() is None
    assert p["complete"] and p["end_rule"] == "last_full_bar_at_or_before_deadline"
    assert p["policy"] == "swing-path-v1"
    for row in p["policies"].values():
        assert row["outcome"] == "EXPIRED" and row["exit_ms"] == 300000 and not row["ambiguous"]
        assert row["net_r"] == pytest.approx((2 - 0.1) / row["risk"])
    store.close()


def test_swing_job_stuck_at_its_last_bar_finishes(settings, signal, monkeypatch):
    store = swing(settings, signal, 300000 + OFFSET)
    with monkeypatch.context() as m:
        m.setattr(setup_research, "at_end", old_rule)
        path_research.advance(store, signal.id, swing_bars(), 600000)
    assert store.db.execute("SELECT cursor_ms FROM swing_path_jobs").fetchone()[0] == 300000
    window = swing_bars()[-1:] + [Candle(300000, MINUTE, 102, 120, 101, 119, 10, 1000)]
    path_research.advance(store, signal.id, window, 700000)
    p = swing_label(store, signal.id)
    assert p["complete"] and p["coverage_complete"]
    for row in p["policies"].values():
        assert row["outcome"] == "EXPIRED" and row["exit_ms"] == 300000
        assert row["net_r"] == pytest.approx((2 - 0.1) / row["risk"])
    store.close()


def test_swing_stuck_job_with_a_gap_ends_incomplete(settings, signal, monkeypatch):
    store = swing(settings, signal, 300000 + OFFSET)
    with monkeypatch.context() as m:
        m.setattr(setup_research, "at_end", old_rule)
        path_research.advance(store, signal.id, swing_bars(), 600000)
    path_research.advance(store, signal.id, [Candle(300000, MINUTE, 102, 120, 101, 119, 10, 1000)], 700000)
    p = swing_label(store, signal.id)
    assert not p["complete"] and p["classification"] == "PATH_AMBIGUOUS"
    assert all(row["outcome"] is None for row in p["policies"].values())
    store.close()


def test_swing_job_never_entered_ends_at_the_deadline(settings, signal):
    store = swing(settings, signal, 300000 + OFFSET)
    above = [Candle(t, MINUTE, 101, 101.5, 100.5, 101, 10, 1000) for t in range(60000, 360000, MINUTE)]
    path_research.advance(store, signal.id, above, 600000)
    p = swing_label(store, signal.id)
    assert store.db.execute("SELECT 1 FROM swing_path_jobs").fetchone() is None
    assert p["entered_ms"] is None and not p["complete"]
    assert all(row["outcome"] is None for row in p["policies"].values())
    store.close()


def test_swing_entry_on_the_final_bar_is_ambiguous(settings, signal):
    store = swing(settings, signal, 300000 + OFFSET)
    bars = [Candle(t, MINUTE, 101, 101.5, 100.5, 101, 10, 1000) for t in range(60000, 240000, MINUTE)]
    bars.append(Candle(240000, MINUTE, 100.5, 100.6, 99.8, 100.2, 10, 1000))  # Entry on the final bar.
    path_research.advance(store, signal.id, bars, 600000)
    p = swing_label(store, signal.id)
    assert p["entered_ms"] == 300000 and not p["complete"]
    assert p["classification"] == "PATH_AMBIGUOUS"
    for row in p["policies"].values():
        # Whole-bar bounds cannot order the entry and the exit inside one bar.
        assert row["outcome"] == "EXPIRED" and row["exit_ms"] == 300000 and row["ambiguous"]
    store.close()


def test_jobs_sharing_one_window_each_finish_correctly(signal, settings, instrument):
    deadline = NOW + 1000 * MINUTE + OFFSET
    last = NOW + 1000 * MINUTE
    signal.id = "behind"
    behind, store, plan = job(signal, settings, instrument, deadline)
    signal.id = "ahead"
    ahead, other, _ = job(signal, settings, instrument, deadline)
    other.close()
    now = NOW + 2000 * MINUTE
    closes = {last - MINUTE: 100.6}
    for _ in range(2):  # The second job alone moves ahead first.
        advance(store, ahead.id, worker_window(pending(store, ahead.id)[1], closes=closes), now)
    assert pending(store, ahead.id)[1] == NOW + 598 * MINUTE
    ids = [(behind.id, "v22"), (ahead.id, "v22")]
    window = worker_window(NOW, closes=closes)  # One shared response from the oldest cursor.
    advance_mixed_batch(settings.data_dir, ids, window, now)
    assert pending(store, behind.id)[1] == NOW + 299 * MINUTE
    next_ms, cursor, raw = pending(store, ahead.id)
    assert cursor == NOW + 598 * MINUTE and next_ms == now + MINUTE  # Neither closed nor idle.
    assert "idle_passes" not in json.loads(raw) and label(store, ahead.id) is None
    passes = 0
    while any(pending(store, ident) for ident, _ in ids):
        passes += 1
        assert passes <= 5
        start = min(pending(store, ident)[1] for ident, _ in ids if pending(store, ident))
        advance_mixed_batch(settings.data_dir, ids, worker_window(start, closes=closes), now)
    for ident, _ in ids:
        p = label(store, ident)
        assert p["complete"] and p["coverage_complete"]
        for row in p["policies"].values():
            assert row["outcome"] == "TIME_EXIT" and row["exit_ms"] == last
            assert row["net_r"] == pytest.approx(0.3 - plan["cost_per_base"] / plan["risk"])
    store.close()


# ------------------------------------------------------------------ worker


class Venue:
    """Public candles for the research worker; listed symbols fail like a delisted market."""

    def __init__(self, failing=()):
        self.failing, self.calls = set(failing), []

    async def candles(self, symbol, interval, asof, limit=200, start=None):
        self.calls.append((symbol, start))
        if symbol in self.failing:
            raise RuntimeError("symbol not found")
        return [b for b in worker_window(start + MINUTE, count=limit) if b.end <= asof]


def one_pass(monkeypatch, store, settings, venue, exchange):
    """Run exactly one research-loop pass, stopping at its closing 60 s sleep."""
    from bybit_flow import operational
    from bybit_flow.scanner_research import ResearchScheduler

    async def stop_after_pass(delay):
        if delay == 60:
            raise asyncio.CancelledError

    with monkeypatch.context() as m:
        m.setattr(operational, "allowed", lambda *a, **k: True)
        m.setattr(asyncio, "sleep", stop_after_pass)
        runtime = SimpleNamespace(
            source_ready=True,
            settings=SimpleNamespace(post_terminal_enabled=True, data_dir=settings.data_dir),
            store=store,
            api=venue,
            exchange=exchange,
        )
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(ResearchScheduler(runtime).research_loop())
    health = store.get("observation_health")
    assert "error_type" not in health and "processed" in health  # The pass reached its ingest step.


def test_worker_pass_finishes_a_stuck_job_in_one_pass(signal, settings, instrument, monkeypatch):
    s, store, plan = stuck(signal, settings, instrument, monkeypatch)
    venue = Venue()
    one_pass(monkeypatch, store, settings, venue, s.source)
    assert venue.calls == [(s.symbol, LAST - MINUTE)]
    assert pending(store, s.id) is None
    assert label(store, s.id)["policies"]["execution_tp1"]["outcome"] == "TIME_EXIT"
    store.close()


def test_failing_market_backs_off_without_stopping_the_pass(signal, settings, instrument, monkeypatch):
    from bybit_flow import scanner_research

    signal.id = "finishing"
    s, store, _ = stuck(signal, settings, instrument, monkeypatch)
    signal.id = "delisted"
    bad, other, _ = job(signal, settings, instrument, NOW + 1000 * MINUTE + OFFSET)
    other.close()
    with store.db:  # Oldest due, in another market whose candle request fails.
        store.db.execute(
            "UPDATE setup_path_jobs SET symbol='GONEUSDT',next_ms=0 WHERE signal_id=?", (bad.id,)
        )
    clock = NOW + 5000 * MINUTE
    monkeypatch.setattr(scanner_research, "now_ms", lambda: clock)
    before = store.db.health.snapshot().get("path_research_fetch_errors", 0)
    venue = Venue(failing={"GONEUSDT"})
    one_pass(monkeypatch, store, settings, venue, s.source)
    assert [c[0] for c in venue.calls] == ["GONEUSDT", s.symbol]
    assert store.db.health.snapshot()["path_research_fetch_errors"] == before + 1
    # The other market's stuck job still finished in the same pass.
    assert pending(store, s.id) is None and label(store, s.id)["end_rule"]
    next_ms, cursor, raw = pending(store, bad.id)
    assert cursor == NOW and next_ms == clock + 2 * MINUTE and json.loads(raw)["idle_passes"] == 1
    assert label(store, bad.id) is None  # A fetch error never writes a label.
    one_pass(monkeypatch, store, settings, venue, s.source)  # Not due yet: not fetched again.
    assert len(venue.calls) == 2
    clock += 2 * MINUTE
    one_pass(monkeypatch, store, settings, venue, s.source)
    next_ms, _, raw = pending(store, bad.id)
    assert json.loads(raw)["idle_passes"] == 2 and next_ms == clock + 4 * MINUTE
    clock += 4 * MINUTE
    venue.failing.clear()
    one_pass(monkeypatch, store, settings, venue, s.source)
    next_ms, cursor, raw = pending(store, bad.id)
    assert cursor == NOW + 299 * MINUTE and next_ms == clock + MINUTE
    assert "idle_passes" not in json.loads(raw)  # A fetch that moves the job resets the backoff.
    store.close()


def test_mixed_batch_shares_one_window_across_engines(signal, settings, instrument, monkeypatch):
    s, store, _ = stuck(signal, settings, instrument, monkeypatch)
    advance_mixed_batch(settings.data_dir, [(s.id, "v22")], worker_window(LAST), NOW + 20 * MINUTE)
    assert pending(store, s.id) is None and label(store, s.id)["complete"]
    store.close()
