"""Gates and durability on the path that posts a new setup to Discord."""

import json
import sqlite3
from copy import deepcopy

import httpx
import pytest
from pydantic import SecretStr
from test_setup_v22 import NOW
from test_v22_delivery import harness, transport_recorder

from bybit_flow.daily_status import BLOCKS
from bybit_flow.identity import fingerprint, same_v22_execution_event
from bybit_flow.notifications import Notifier
from bybit_flow.storage import Store

HOOK = "https://discord.com/api/webhooks/mock/test"
DAY = 20_000 * 86_400_000
PROOF = "Proven record of this rule"


def configured(settings, **update):
    return settings.model_copy(update=dict(research_alerts=True, research_webhook=SecretStr(HOOK)) | update)


def clock_at(monkeypatch, at_ms):
    clock = [at_ms]
    monkeypatch.setattr("bybit_flow.notifications.now_ms", lambda: clock[0])
    return clock


def confirmed(signal, store, start_ms, ident=None, symbol=None):
    update = dict(created_ms=start_ms, expires_ms=start_ms + 4 * 3_600_000, state="CONFIRMED")
    if ident:
        update.update(id=ident, symbol=symbol)
    plan = signal.model_copy(update=update)
    store.signal(plan)
    return plan


def outbox_status(store, ident):
    return store.db.execute(
        "SELECT status FROM outbox WHERE key=?", (f"research:{ident}:initial",)
    ).fetchone()[0]


async def test_v22_card_actually_posted_carries_verdict_and_mention(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    notifier.settings.alert_mention = "role:42"
    s.evidence["rule_evidence"] = dict(verdict="NOT_EVALUATED")
    s.evidence["outcome_grade"] = dict(grade="C", expected_r=0.1)
    assert await notifier.send_research(s) == "sent"
    card = posts[0]["embeds"][0]
    assert [f["name"] for f in card["fields"]].count(PROOF) == 1
    assert posts[0]["content"] == "<@&42>" and posts[0]["allowed_mentions"] == {"roles": ["42"]}
    # The outbox keeps the exact card that was posted.
    saved = json.loads(
        store.db.execute("SELECT payload FROM outbox WHERE signal_id=?", (s.id,)).fetchone()[0]
    )
    assert saved == posts[0]
    store.close()


async def test_kill_zone_hold_lasts_through_the_open(signal, settings, monkeypatch):
    posts, transport = transport_recorder()
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings, kill_zone_quiet_minutes=60), store, transport)
    # Day 20,000 is 4 October 2024, summer time: New York opens at 13:30 UTC.
    clock = clock_at(monkeypatch, DAY + (13 * 60 + 25) * 60_000)  # Five minutes before the open.
    held = confirmed(signal, store, DAY + 13 * 3_600_000)
    assert await notifier.send_research(held) == "blocked:KILL_ZONE_QUIET"
    for minute in (13 * 60 + 30, 13 * 60 + 31, 15 * 60):  # The open itself, then well after it.
        clock[0] = DAY + minute * 60_000
        assert await notifier.send_research(held) == "blocked:KILL_ZONE_QUIET"
    assert not posts
    # The hold survives a restart of the notifier.
    restarted = Notifier(configured(settings, kill_zone_quiet_minutes=60), store, transport)
    assert await restarted.send_research(held) == "blocked:KILL_ZONE_QUIET"
    # A setup that was never held is sent normally once the window has passed.
    fresh = confirmed(signal, store, DAY + 13 * 3_600_000, "never-held", "OTHERUSDT")
    assert await notifier.send_research(fresh) == "sent"
    assert len(posts) == 1
    # Turning the window off releases nothing it did not hold, and holds nothing.
    off = Notifier(configured(settings, kill_zone_quiet_minutes=0), store, transport)
    assert await off.send_research(held) == "sent"
    store.close()


async def test_tier_lowered_by_last_mile_rescore_is_not_posted_and_can_retry(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    tier = s.raw_tier
    notifier.settings.min_alert_tier = tier
    assert tier != "F" and notifier.meets_min_tier(s)

    def downgrade(signal):
        blocked = runtime.finalize_delivery(signal)
        signal.raw_tier = "F"
        return blocked

    notifier.finalize_initial = downgrade
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_ALERT_TIER"
    assert not posts
    assert store.get(BLOCKS)[s.id][0] == "BELOW_MIN_ALERT_TIER"
    assert outbox_status(store, s.id) == "blocked:BELOW_MIN_ALERT_TIER"
    # Nothing was dispatched, so a later attempt at the original grade is still possible.
    s.raw_tier = tier
    notifier.finalize_initial = runtime.finalize_delivery
    assert await notifier.send_research(s) == "sent"
    assert len(posts) == 1
    store.close()


async def test_rate_limited_initial_is_sent_after_retry_after(signal, settings, monkeypatch):
    posts = []

    def handle(request):
        posts.append(json.loads(request.content))
        if len(posts) == 1:
            return httpx.Response(429, json={"retry_after": 2.5, "global": False})
        return httpx.Response(200, json={"id": "card", "channel_id": "signals"})

    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings), store, httpx.MockTransport(handle))
    clock = clock_at(monkeypatch, DAY + 3_600_000)
    plan = confirmed(signal, store, DAY)
    assert await notifier.send_research(plan) == "blocked:rate-limited"
    # Not before Discord's retry-after has elapsed.
    clock[0] += 2_000
    assert await notifier.send_research(plan) == "blocked:rate-limited"
    assert len(posts) == 1
    clock[0] += 600
    assert await notifier.send_research(plan) == "sent"
    assert len(posts) == 2
    assert outbox_status(store, plan.id) == "sent"
    assert notifier.was_initially_delivered(plan.id, "research")
    assert await notifier.send_research(plan) == "duplicate-plan-suppressed"
    assert len(posts) == 2
    store.close()


async def test_busy_database_after_post_is_retried_until_row_is_sent(signal, settings, monkeypatch):
    posts, transport = transport_recorder()
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings), store, transport)
    clock_at(monkeypatch, DAY + 3_600_000)
    plan = confirmed(signal, store, DAY)
    sleeps = []

    async def no_wait(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", no_wait)
    execute, failures = store.db.execute, [2]

    def locked_twice(sql, *args):
        if sql.startswith("UPDATE outbox SET status=?,message_id=?") and failures[0]:
            failures[0] -= 1
            raise sqlite3.OperationalError("database is locked")
        return execute(sql, *args)

    monkeypatch.setattr(store.db, "execute", locked_twice)
    assert await notifier.send_research(plan) == "sent"
    assert len(posts) == 1 and len(sleeps) == 2
    monkeypatch.undo()
    assert outbox_status(store, plan.id) == "sent"
    assert notifier.was_initially_delivered(plan.id, "research")
    store.close()


def limited_once(posts):
    def handle(request):
        posts.append(json.loads(request.content))
        if len(posts) == 1:
            return httpx.Response(429, json={"retry_after": 1})
        return httpx.Response(200, json={"id": str(len(posts)), "channel_id": "signals"})

    return httpx.MockTransport(handle)


def move_v22_clock(monkeypatch, at_ms):
    monkeypatch.setattr("bybit_flow.notifications.now_ms", lambda: at_ms)
    monkeypatch.setattr("bybit_flow.setup_runtime.now_ms", lambda: at_ms)


async def test_v22_rate_limited_initial_is_sent_on_a_later_call(signal, settings, instrument, monkeypatch):
    posts = []
    s, b, store, scanner, runtime, notifier = harness(
        signal, settings, instrument, monkeypatch, limited_once(posts)
    )
    assert await notifier.send_research(s) == "blocked:rate-limited"
    assert await notifier.send_research(s) == "blocked:rate-limited"  # Retry-after not yet elapsed.
    assert len(posts) == 1
    move_v22_clock(monkeypatch, NOW + 1_500)
    b.event_ms = b.receipt_ms = NOW + 1_500
    assert await notifier.send_research(s) == "sent"
    assert len(posts) == 2 and outbox_status(store, s.id) == "sent"
    store.close()


async def test_rate_limited_setup_is_not_reopened_after_its_twin_was_sent(
    signal, settings, instrument, monkeypatch
):
    posts = []
    s, b, store, scanner, runtime, notifier = harness(
        signal, settings, instrument, monkeypatch, limited_once(posts)
    )
    twin = economic_twin(s, store)
    assert await notifier.send_research(s) == "blocked:rate-limited"
    assert await notifier.send_research(twin) == "sent"
    move_v22_clock(monkeypatch, NOW + 5_000)
    # The same execution event is already visible: the refused setup is suppressed, not posted.
    assert await notifier.send_research(s) == "duplicate-plan-suppressed"
    attempts = attempt_rows(store, s.id)
    # The suppression is final: later passes neither claim, count nor post again.
    for _ in range(3):
        assert await notifier.send_research(s) == "duplicate-plan-suppressed"
    assert attempt_rows(store, s.id) == attempts
    assert outbox_status(store, s.id) == "duplicate-plan-suppressed"
    assert len(posts) == 2
    assert store.db.execute("SELECT count(*) FROM outbox WHERE status='sent'").fetchone()[0] == 1
    assert notifier.was_initially_delivered(twin.id, "research")
    assert not notifier.was_initially_delivered(s.id, "research")
    # Recorded once in the funnel and once in the daily status.
    assert funnel_count(store, "duplicate_suppressed") == 1
    assert store.get(BLOCKS)[s.id][0] == "DUPLICATE_PLAN_SUPPRESSED"
    store.close()


def economic_twin(s, store):
    s.evidence["trigger_bar_end"] = NOW - 60_000
    s.evidence.setdefault("frozen_structure", {})["event_start_ms"] = NOW - 600_000
    store.signal(s)
    twin = deepcopy(s)
    twin.id = "economic-twin"
    twin.evidence["frozen_structure"]["event_start_ms"] = NOW - 300_000
    store.signal(twin)
    assert fingerprint(twin) != fingerprint(s) and same_v22_execution_event(s, twin)
    return twin


def attempt_rows(store, ident):
    return store.db.execute(
        "SELECT count(*) FROM real_delivery_attempts WHERE signal_id=?", (ident,)
    ).fetchone()[0]


def funnel_count(store, metric):
    row = store.db.execute(
        "SELECT n FROM funnel_totals WHERE metric=? AND dimension='all'", (metric,)
    ).fetchone()
    return row[0] if row else 0


def blocked_once(notifier, ident):
    real, calls = notifier.finalize_initial, []

    def finalize(signal):
        calls.append(signal.id)
        if signal.id == ident and calls.count(ident) == 1:
            return "blocked:test-finalize"
        return real(signal)

    notifier.finalize_initial = finalize


async def test_finalize_blocked_setup_is_suppressed_after_its_twin_was_sent(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    twin = economic_twin(s, store)
    blocked_once(notifier, twin.id)
    assert await notifier.send_research(twin) == "blocked:test-finalize"
    assert await notifier.send_research(s) == "sent"
    move_v22_clock(monkeypatch, NOW + 5_000)
    assert await notifier.send_research(twin) == "duplicate-plan-suppressed"
    assert await notifier.send_research(twin) == "duplicate-plan-suppressed"
    assert len(posts) == 1
    assert not notifier.was_initially_delivered(twin.id, "research")
    store.close()


async def test_finalize_blocked_setup_without_a_twin_is_still_sent_once(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    blocked_once(notifier, s.id)
    assert await notifier.send_research(s) == "blocked:test-finalize"
    assert await notifier.send_research(s) == "sent"
    assert await notifier.send_research(s) != "sent"
    assert len(posts) == 1
    assert funnel_count(store, "duplicate_suppressed") == 0
    store.close()


def answer(posts, failure):
    def handle(request):
        posts.append(json.loads(request.content))
        if failure == "server-error":
            return httpx.Response(500, json={})
        raise httpx.ReadTimeout("timed out", request=request)

    return httpx.MockTransport(handle)


@pytest.mark.parametrize("failure,status", [("server-error", "rejected"), ("timeout", "uncertain")])
async def test_server_error_and_timeout_on_an_initial_stay_final(
    signal, settings, monkeypatch, failure, status
):
    posts = []
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings), store, answer(posts, failure))
    clock = clock_at(monkeypatch, DAY + 3_600_000)
    plan = confirmed(signal, store, DAY)
    assert await notifier.send_research(plan) == status
    clock[0] += 3_600_000
    assert await notifier.send_research(plan) != "sent"
    assert len(posts) == 1 and outbox_status(store, plan.id) == status
    store.close()


@pytest.mark.parametrize(
    "error,failures,sleeps_expected", [("no such table: x", 1, 0), ("database is locked", 5, 4)]
)
async def test_post_send_commit_gives_up_on_other_errors_and_persistent_lock(
    signal, settings, monkeypatch, error, failures, sleeps_expected
):
    posts, transport = transport_recorder()
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings), store, transport)
    clock_at(monkeypatch, DAY + 3_600_000)
    plan = confirmed(signal, store, DAY)
    sleeps = []

    async def no_wait(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", no_wait)
    execute, calls = store.db.execute, [0]

    def failing(sql, *args):
        if sql.startswith("UPDATE outbox SET status=?,message_id=?"):
            calls[0] += 1
            raise sqlite3.OperationalError(error)
        return execute(sql, *args)

    monkeypatch.setattr(store.db, "execute", failing)
    with pytest.raises(sqlite3.OperationalError, match=error):
        await notifier.send_research(plan)
    assert len(posts) == 1 and calls[0] == failures and len(sleeps) == sleeps_expected
    monkeypatch.undo()
    # The POST happened but its result is unknown to the store: never retried, never 'sent'.
    assert outbox_status(store, plan.id) == "sending"
    store.close()


async def test_rate_limited_initial_is_delivered_once_after_a_restart(signal, settings, monkeypatch):
    posts = []
    transport = limited_once(posts)
    store = Store(settings.data_dir)
    clock = clock_at(monkeypatch, DAY + 3_600_000)
    plan = confirmed(signal, store, DAY)
    assert (
        await Notifier(configured(settings), store, transport).send_research(plan) == "blocked:rate-limited"
    )
    clock[0] += 1_001
    restarted = Notifier(configured(settings), store, transport)
    assert await restarted.send_research(plan) == "sent"
    assert await restarted.send_research(plan) != "sent"
    assert len(posts) == 2 and outbox_status(store, plan.id) == "sent"
    store.close()


async def test_related_card_carries_the_verdict(signal, settings, monkeypatch):
    posts, transport = transport_recorder()
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings, alert_mention="everyone"), store, transport)
    clock_at(monkeypatch, DAY + 3_600_000)
    first = confirmed(signal, store, DAY)
    first.evidence["rule_evidence"] = dict(verdict="NOT_EVALUATED")
    assert await notifier.send_research(first) == "sent"
    first.state = "ALERTED"
    store.signal(first)
    other = confirmed(signal, store, DAY, "swing-confirmation", first.symbol)
    other.horizon_profile = "SWING"
    other.evidence["rule_evidence"] = dict(verdict="NOT_EVALUATED")
    store.signal(other)
    assert await notifier.send_research(other) == "sent"
    card = posts[1]["embeds"][0]
    assert card["title"].startswith("NEW SETUP [")  # The related-setup layout.
    assert [f["name"] for f in card["fields"]].count(PROOF) == 1
    assert posts[1]["content"] == "@everyone"
    store.close()
