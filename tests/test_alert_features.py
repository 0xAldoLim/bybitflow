"""Risk line on new-setup cards, notifying follow-ups and the complete held-back record."""

import json
import sqlite3
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import SecretStr
from test_alert_delivery_gates import DAY, clock_at, configured, confirmed
from test_v22_delivery import harness, transport_recorder

from bybit_flow.daily_status import BLOCKS, REASONS, summary
from bybit_flow.lifecycle import tick
from bybit_flow.models import Trade
from bybit_flow.notifications import Notifier, embed
from bybit_flow.orderflow import Book, Tape
from bybit_flow.setup_presentation import risk_lines
from bybit_flow.storage import Store

T0 = DAY + 3_600_000  # The alert goes out an hour after the setup was created.
DEADLINE = DAY + 4 * 3_600_000  # confirmed() gives a four-hour plan.
HOOK_OLD = "https://discord.com/api/webhooks/old/test"  # A retired signals webhook.


def card_text(payload):
    return json.dumps(payload["embeds"][0], ensure_ascii=False)


def setup_field(payload):
    return next(f["value"] for f in payload["embeds"][0]["fields"] if f["name"] == "Setup")


def within_discord_limits(payload):
    card = payload["embeds"][0]
    return len(card["fields"]) <= 25 and all(len(f["value"]) <= 1024 for f in card["fields"])


# Feature 1: risk line ------------------------------------------------------------------


def test_older_card_shows_distances_and_size_only_with_a_dollar_risk(signal):
    plain = embed(signal, "http://localhost")
    assert "Risk 5.00% · Target +15.00% from entry" in setup_field(plain)
    assert "Size for" not in card_text(plain)
    sized = embed(signal, "http://localhost", 50)
    # 50 / |100 - 95| = 10 TEST; 10 x 100 = $1,000.
    assert (
        "Size for $50 risk: 10 TEST (≈ $1,000 notional). Arithmetic on the planned stop, "
        "before fees and slippage." in setup_field(sized)
    )
    assert within_discord_limits(sized)


def test_size_is_rounded_down_and_short_targets_count_as_gains(signal):
    eth = signal.model_copy(
        update=dict(symbol="ETHUSDT", entry=2500, zone=(2495, 2505), stop=2376, tp1=2552.5, tp2=2600)
    )
    # 124 from entry is 4.96%; TP1 is +2.10%. 50 / 124 = 0.40322... -> 0.4032 ETH, x 2500 = $1,008.
    assert risk_lines(eth, 50) == [
        "Risk 4.96% · Target +2.10% from entry",
        "Size for $50 risk: 0.4032 ETH (≈ $1,008 notional). Arithmetic on the planned stop, "
        "before fees and slippage.",
    ]
    short = signal.model_copy(update=dict(direction="SHORT", stop=105, tp1=85, tp2=80))
    assert risk_lines(short)[0] == "Risk 5.00% · Target +15.00% from entry"


def test_no_risk_or_size_line_when_entry_equals_stop(signal):
    flat = signal.model_copy(update=dict(stop=100))
    assert risk_lines(flat, 50) == []
    text = card_text(embed(flat, "http://localhost", 50))
    assert "Size for" not in text and "Risk " not in text


async def test_posted_older_card_carries_the_configured_size(signal, settings, monkeypatch):
    posts, transport = transport_recorder()
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    plan = confirmed(signal, store, DAY)
    notifier = Notifier(configured(settings, alert_risk_usd=50), store, transport)
    assert await notifier.send_research(plan) == "sent"
    assert "Size for $50 risk: 10 TEST (≈ $1,000 notional)" in setup_field(posts[0])
    store.close()


@pytest.mark.parametrize("risk_usd", [0, 50])
async def test_v22_card_carries_the_risk_line_in_the_trade_plan(
    signal, settings, instrument, monkeypatch, risk_usd
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(
        signal, settings.model_copy(update=dict(alert_risk_usd=risk_usd)), instrument, monkeypatch, transport
    )
    assert await notifier.send_research(s) == "sent"
    plan = next(f["value"] for f in posts[0]["embeds"][0]["fields"] if f["name"] == "Trade plan")
    # Entry 100, stop 98, TP1 106: 2.00% and +6.00%; 50 / 2 = 25 TEST, $2,500.
    assert "Risk 2.00% · Target +6.00% from entry" in plan
    assert ("Size for $50 risk: 25 TEST (≈ $2,500 notional)" in plan) == bool(risk_usd)
    assert ("Size for" in plan) == bool(risk_usd)
    assert within_discord_limits(posts[0])
    store.close()


# Feature 2: follow-up messages ---------------------------------------------------------


class Discord:
    """Records every request; follow-up POSTs can be made to fail."""

    def __init__(self):
        self.calls, self.posts, self.fail_followups = [], [], False

    def handle(self, request):
        self.calls.append(request.method)
        if request.method == "PATCH":
            return httpx.Response(200, json={"id": "card"})
        if self.fail_followups and self.posts:
            raise httpx.ConnectError("unreachable", request=request)
        self.posts.append(json.loads(request.content))
        return httpx.Response(200, json={"id": f"m{len(self.posts)}", "channel_id": "signals"})

    def transport(self):
        return httpx.MockTransport(self.handle)

    def titles(self):
        return [p["embeds"][0]["title"] for p in self.posts]


async def delivered(signal, settings, monkeypatch, discord, **update):
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    cfg = configured(settings, alert_mention="everyone", **update)
    notifier = Notifier(cfg, store, discord.transport())
    plan = confirmed(signal, store, DAY)
    assert await notifier.send_research(plan) == "sent"
    assert discord.posts[0]["content"] == "@everyone"  # The new setup itself pings.
    plan.state = "ALERTED"
    store.signal(plan)
    return store, cfg, notifier, plan


class Market:
    """The original venue's tape and book, as the lifecycle tick reads them."""

    def __init__(self, store, settings, plan):
        self.tape, self.book = Tape(), Book()
        self.tape.coverage_start = DAY
        self.book.valid = True
        self.book.bids, self.book.asks = {Decimal("99.99"): Decimal(100)}, {Decimal("100.01"): Decimal(100)}
        self.symbol = plan.symbol
        self.scanner = SimpleNamespace(
            store=store,
            settings=settings,
            exchange=plan.source,
            api=None,
            streams=SimpleNamespace(
                books={plan.symbol: self.book}, tapes={plan.symbol: self.tape}, select=AsyncMock()
            ),
            recorder=SimpleNamespace(healthy=True),
            reconcile_pending=set(),
        )

    async def tick(self, now, *prints):
        for at, price in prints:
            self.tape.add(Trade(self.symbol, at, at, str(at), "Buy", Decimal(price), Decimal(1)))
        self.book.event_ms = self.book.receipt_ms = now
        await tick(self.scanner, now)


def saved(store, ident):
    return json.loads(store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0])


def outbox_keys(store, ident):
    return {
        k.split(":", 2)[2] for (k,) in store.db.execute("SELECT key FROM outbox WHERE signal_id=?", (ident,))
    }


def repend(store):
    with store.db:
        store.db.execute("UPDATE terminal_events SET notification_status='pending',next_ms=0")


async def test_entry_message_is_sent_once_across_ticks_and_a_restart(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    assert saved(store, plan.id)["evidence"]["observed_entry_ms"] == T0 + 60_000
    await notifier.send_entry_followups()
    await market.tick(T0 + 121_000, (T0 + 120_000, "100.5"))
    await notifier.send_entry_followups()
    await Notifier(cfg, store, discord.transport()).send_entry_followups()  # After a restart.
    assert discord.titles()[1:] == ["ENTRY ZONE REACHED · TESTUSDT LONG"]
    message = discord.posts[1]
    assert "content" not in message and message["allowed_mentions"] == {"parse": []}
    text = card_text(message)
    assert "public trade print, not a fill" in text and "printed at 100 " in text
    assert "zone 99–101" in text and "Stop 95" in text and "TP1 115" in text
    assert saved(store, plan.id)["state"] == "ALERTED"
    store.close()


async def test_entry_already_in_the_zone_when_the_alert_went_out_sends_nothing(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    await market.tick(T0 - 1_000, (T0 - 2_000, "100"))  # Printed in the zone before the alert.
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    assert await notifier.send_entry_reached(market_signal(store, plan)) == "blocked:entry-before-alert"
    await notifier.send_entry_followups()
    assert len(discord.posts) == 1
    store.close()


def market_signal(store, plan):
    from bybit_flow.models import Signal

    return Signal.model_validate(saved(store, plan.id))


@pytest.mark.parametrize(
    "status",
    ["uncertain", "rejected", "blocked:rate-limited", "duplicate-plan-suppressed", "blocked:KILL_ZONE_QUIET"],
)
async def test_no_follow_up_without_a_visible_initial(signal, settings, monkeypatch, status):
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    plan = confirmed(signal, store, DAY)
    plan.state = "ALERTED"
    store.signal(plan)
    with store.db:
        store.db.execute(
            "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
            (f"research:{plan.id}:initial", plan.id, status, "{}", "m", 1),
        )
    store.put(f"discord_initial_webhook_id:{plan.id}", "mock")

    def forbidden(request):
        pytest.fail("A setup whose initial was not delivered must not get any follow-up")

    notifier = Notifier(configured(settings), store, httpx.MockTransport(forbidden))
    market = Market(store, notifier.settings, plan)
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    await notifier.send_entry_followups()
    await market.tick(DEADLINE, (DEADLINE - 500, "104"))
    assert saved(store, plan.id)["state"] == "EXPIRED"
    await notifier.retry_terminals()
    assert await notifier.send_price_result(plan) == "blocked:no-visible-initial"
    store.close()


async def test_expired_after_entry_sends_entry_then_estimated_result_once(signal, settings, monkeypatch):
    discord = Discord()
    signal.risk["cost_per_base"] = 0.5
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    # Entry and expiry are both pending when the terminal worker runs.
    await market.tick(DEADLINE, (T0 + 60_000, "100"), (DEADLINE - 500, "104"))
    assert saved(store, plan.id)["state"] == "EXPIRED"
    await notifier.retry_terminals()
    assert discord.calls == ["POST", "PATCH", "POST", "POST"]
    assert discord.titles()[1:] == [
        "ENTRY ZONE REACHED · TESTUSDT LONG",
        "RESULT · TRACKING ENDED · TESTUSDT LONG",
    ]
    result = card_text(discord.posts[2])
    # (104 - 100 - 0.5) / 5 = +0.70R; 3.5 / 100 = +3.50%.
    assert "Estimated +0.70R (+3.50%) at the last observed price 104" in result
    assert "estimate from public prices after assumed costs" in result
    assert "content" not in discord.posts[2] and discord.posts[2]["allowed_mentions"] == {"parse": []}
    repend(store)
    await notifier.retry_terminals()
    await Notifier(cfg, store, discord.transport()).retry_terminals()
    assert len(discord.posts) == 3
    assert outbox_keys(store, plan.id) == {"initial", "entered", "result"}
    store.close()


async def test_expired_without_entry_says_the_entry_was_never_reached(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    await market.tick(DEADLINE, (DEADLINE - 500, "103"))  # Never traded in 99-101.
    assert saved(store, plan.id)["state"] == "EXPIRED"
    await notifier.retry_terminals()
    assert discord.titles()[1:] == ["RESULT · ENTRY NOT REACHED · TESTUSDT LONG"]
    assert "The entry was never reached" in card_text(discord.posts[1])
    repend(store)
    await notifier.retry_terminals()
    assert len(discord.posts) == 2
    store.close()


async def test_invalidated_before_entry_is_a_withdrawal_not_a_loss(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state, plan.invalidation = "INVALIDATED", "Structure lost"
    plan.coverage["terminal_reason"] = "STRUCTURAL_PREMISE_FAILED"
    store.signal(plan, plan.invalidation)
    await notifier.retry_terminals()
    assert discord.titles()[1:] == ["RESULT · SETUP WITHDRAWN · TESTUSDT LONG"]
    text = card_text(discord.posts[1])
    assert "Structural premise failed" in text and "never reached, so this is not a loss" in text
    repend(store)
    await notifier.retry_terminals()
    assert len(discord.posts) == 2
    store.close()


async def test_ambiguous_ending_after_entry_gets_a_result_without_a_claim(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state = "RESOLVED"
    plan.coverage["terminal_reason"] = "PLANNED_TARGET_CROSSED"
    plan.evidence.update(
        primary_outcome="UNCLEAR",
        observed_entry_ms=T0 + 1000,
        terminal_event=dict(effective_ms=T0 + 60_000, method="CLOSED_1M_OHLC", ambiguous=True),
    )
    store.signal(plan)
    await notifier.retry_terminals()
    assert discord.titles()[1:] == ["RESULT · SETUP CLOSED · TESTUSDT LONG"]
    assert "profit or loss is not established" in card_text(discord.posts[1])
    store.close()


async def test_clean_target_result_is_unchanged(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state = "RESOLVED"
    plan.evidence.update(
        primary_outcome="TARGET",
        observed_entry_ms=T0 + 1000,
        terminal_event=dict(effective_ms=T0 + 2000, method="LIVE_EXECUTED_TRADE"),
    )
    store.signal(plan)
    await notifier.retry_terminals()
    assert discord.calls == ["POST", "PATCH", "POST"]
    assert discord.titles()[1].startswith("TP1 REACHED")
    assert outbox_keys(store, plan.id) == {"initial", "price-result"}
    store.close()


async def test_no_entry_message_once_a_result_exists(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(
        signal, settings, monkeypatch, discord, alert_followups=False
    )
    plan.horizon_profile = "CORE_INTRADAY"
    store.signal(plan)
    market = Market(store, cfg, plan)
    await market.tick(T0 + 121_000, (T0 + 60_000, "100"), (T0 + 120_000, "115"))
    assert saved(store, plan.id)["state"] == "RESOLVED"
    await notifier.retry_terminals()
    assert discord.titles()[1].startswith("TP1 REACHED")
    on = Notifier(configured(settings, alert_followups=True), store, discord.transport())
    assert await on.send_entry_reached(market_signal(store, plan)) == "blocked:result-already-sent"
    await on.send_entry_followups()
    repend(store)
    await on.retry_terminals()
    assert len(discord.posts) == 2
    store.close()


async def test_follow_ups_off_sends_none_of_them(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(
        signal, settings, monkeypatch, discord, alert_followups=False
    )
    market = Market(store, cfg, plan)
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    await notifier.send_entry_followups()
    await market.tick(DEADLINE, (DEADLINE - 500, "104"))
    await notifier.retry_terminals()
    assert discord.calls == ["POST", "PATCH"]  # The initial, then the silent card edit.
    store.close()


async def test_failed_follow_up_does_not_raise_or_change_the_setup(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    discord.fail_followups = True
    market = Market(store, cfg, plan)
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    before = saved(store, plan.id)
    await notifier.send_entry_followups()
    assert saved(store, plan.id) == before
    await market.tick(DEADLINE, (DEADLINE - 500, "104"))
    terminal = saved(store, plan.id)
    await notifier.retry_terminals()
    assert saved(store, plan.id) == terminal and terminal["state"] == "EXPIRED"
    statuses = dict(store.db.execute("SELECT key,status FROM outbox WHERE signal_id=?", (plan.id,)))
    assert statuses[f"research:{plan.id}:entered"] == "uncertain"
    assert statuses[f"research:{plan.id}:result"] == "uncertain"
    status = store.db.execute("SELECT notification_status FROM terminal_events").fetchone()[0]
    assert status == "sent"  # The card edit itself succeeded.
    # An uncertain follow-up is never posted again.
    repend(store)
    await notifier.retry_terminals()
    assert discord.calls.count("POST") == 3
    store.close()


async def test_busy_database_in_a_follow_up_stays_inside_the_worker(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    await market.tick(T0 + 61_000, (T0 + 60_000, "100"))
    before = saved(store, plan.id)
    execute = store.db.execute

    def locked(sql, *args):
        if "observed_entry_method" in sql:
            raise sqlite3.OperationalError("database is locked")
        return execute(sql, *args)

    class Stop(Exception):
        pass

    async def stop(seconds):
        raise Stop

    monkeypatch.setattr(store.db, "execute", locked)
    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", stop)
    with pytest.raises(Stop):
        await notifier.terminal_loop()
    monkeypatch.setattr(store.db, "execute", execute)
    assert store.get("followup_delivery_error")["error_type"] == "OperationalError"
    assert saved(store, plan.id) == before and len(discord.posts) == 1
    store.close()


@pytest.mark.parametrize("write_error,survives", [("database is locked", True), ("no such table: kv", False)])
async def test_busy_database_while_recording_a_loop_error_does_not_end_the_loop(
    settings, monkeypatch, write_error, survives
):
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings), store)

    async def failing():
        raise RuntimeError("worker pass failed")

    put = store.put

    def busy_put(key, value):
        if key.endswith("_delivery_error"):
            raise sqlite3.OperationalError(write_error)
        return put(key, value)

    class Stop(Exception):
        pass

    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 2:
            raise Stop

    monkeypatch.setattr(notifier, "retry_terminals", failing)
    monkeypatch.setattr(notifier, "send_entry_followups", failing)
    monkeypatch.setattr(store, "put", busy_put)
    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", sleep)
    with pytest.raises(Stop if survives else sqlite3.OperationalError):
        await notifier.terminal_loop()
    # A busy database is tolerated and the loop goes round again; other errors still surface.
    assert len(sleeps) == (2 if survives else 0)
    monkeypatch.undo()
    store.close()


async def test_stop_crossed_before_entry_without_a_clean_result_is_not_a_withdrawal(
    signal, settings, monkeypatch
):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state, plan.invalidation = "INVALIDATED", "PLANNED_STOP_CROSSED"
    plan.coverage["terminal_reason"] = "PLANNED_STOP_CROSSED"
    plan.evidence.update(
        primary_outcome="UNCLEAR",
        terminal_event=dict(effective_ms=T0 + 60_000, method="CLOSED_1M_OHLC", ambiguous=True),
    )
    store.signal(plan, plan.invalidation)
    frozen = saved(store, plan.id)
    await notifier.retry_terminals()
    assert discord.titles()[1:] == ["RESULT · SETUP CLOSED · TESTUSDT LONG"]
    text = card_text(discord.posts[1])
    assert "The planned stop was crossed before price reached the entry zone; no entry was observed." in text
    assert "not a loss" not in text and "WITHDRAWN" not in text
    assert saved(store, plan.id) == frozen  # Stored outcome untouched.
    store.close()


def entered_setup(store, signal, ident, created, webhook="mock", message="m"):
    """An open, delivered setup whose entry printed after its alert, as stored."""
    plan = signal.model_copy(
        deep=True, update=dict(id=ident, created_ms=created, expires_ms=DEADLINE, state="ALERTED")
    )
    plan.evidence.update(
        observed_entry_ms=T0 + 60_000, observed_entry_price=100.0, observed_entry_method="LIVE_EXECUTED_TRADE"
    )
    store.signal(plan)
    with store.db:
        store.db.execute(
            "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
            (f"research:{ident}:initial", ident, "sent", "{}", message, T0),
        )
    if webhook:
        store.put(f"discord_initial_webhook_id:{ident}", webhook)
    return plan


def footprint(store):
    return tuple(store.db.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ("kv", "outbox"))


async def test_permanently_refused_entry_is_finalised_and_retired_destinations_cost_nothing(
    signal, settings, monkeypatch
):
    discord = Discord()
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    notifier = Notifier(configured(settings), store, discord.transport())
    entered_setup(store, signal, "no-destination", DAY, webhook=None)  # Never recorded: final.
    entered_setup(store, signal, "retired", DAY + 1, webhook="old")  # Can be restored: not final.
    await notifier.send_entry_followups()
    statuses = dict(store.db.execute("SELECT key,status FROM outbox WHERE key LIKE '%:entered'"))
    assert statuses == {"research:no-destination:entered": "blocked:no-visible-initial"}
    writes, put = [], store.put
    monkeypatch.setattr(store, "put", lambda key, value: (writes.append(key), put(key, value)))
    before = footprint(store)
    for _ in range(3):
        await notifier.send_entry_followups()
    assert footprint(store) == before and writes == [] and not discord.posts
    # Restoring the original webhook makes the retired setup's entry deliverable again.
    monkeypatch.undo()
    clock_at(monkeypatch, T0)
    old = Notifier(configured(settings, research_webhook=SecretStr(HOOK_OLD)), store, discord.transport())
    await old.send_entry_followups()
    assert discord.titles() == ["ENTRY ZONE REACHED · TESTUSDT LONG"]
    store.close()


async def test_an_eligible_setup_behind_many_refused_ones_is_still_served(signal, settings, monkeypatch):
    discord = Discord()
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    notifier = Notifier(configured(settings), store, discord.transport())
    for i in range(21):
        entered_setup(store, signal, f"refused-{i:02d}", DAY + i, webhook=None)
    for i in range(25):
        entered_setup(store, signal, f"retired-{i:02d}", DAY + 100 + i, webhook="old")
    entered_setup(store, signal, "eligible", DAY + 1000)
    for _ in range(3):
        await notifier.send_entry_followups()
    assert discord.titles() == ["ENTRY ZONE REACHED · TESTUSDT LONG"]
    sent = store.db.execute("SELECT signal_id FROM outbox WHERE key LIKE '%:entered' AND status='sent'")
    assert [row[0] for row in sent] == ["eligible"]
    store.close()


# Feature 3: why nothing was sent -------------------------------------------------------


def blocks(store):
    return {k: v[0] for k, v in store.get(BLOCKS, {}).items()}


async def attempt(notifier, plan, times=3):
    return [await notifier.send_research(plan) for _ in range(times)]


def poster(statuses=None):
    def handle(request):
        status = (statuses or [200]).pop(0) if statuses else 200
        if status == 429:
            return httpx.Response(429, json={"retry_after": 1})
        return httpx.Response(status, json={"id": "m", "channel_id": "signals"})

    return httpx.MockTransport(handle)


def opposing_visible(store, plan):
    other = plan.model_copy(deep=True)
    other.id, other.direction, other.state = "visible-short", "SHORT", "ALERTED"
    other.stop, other.tp1, other.tp2 = 105, 85, 80
    store.signal(other)
    with store.db:
        store.db.execute(
            "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
            (f"research:{other.id}:initial", other.id, "sent", "{}", "m", 1),
        )
    store.put(f"discord_initial_webhook_id:{other.id}", "mock")


def macro_event(store, at):
    store.put("macro_calendar", dict(fetched_ms=at, events=[dict(title="CPI", scheduled_ms=at + 600_000)]))


@pytest.mark.parametrize(
    "code",
    [
        "REDUNDANT_OPPORTUNITY",
        "SHADOW_ONLY_HORIZON",
        "RESEARCH_ALERTS_OFF",
        "NO_VALIDATED_MODEL",
        "ENDED_BEFORE_SEND",
        "ENTRY_WINDOW_EXPIRED",
        "ENTRY_WINDOW_TOO_SHORT",
        "OPPOSING_VISIBLE_SETUP",
        "MACRO_PAUSED",
        "DISCORD_REJECTED",
        "DUPLICATE_PLAN_SUPPRESSED",
    ],
)
async def test_each_reason_a_setup_was_not_sent_is_recorded_once(signal, settings, monkeypatch, code):
    store = Store(settings.data_dir)
    clock = clock_at(monkeypatch, T0)
    cfg = configured(settings, macro_news_enabled=code == "MACRO_PAUSED")
    statuses = [500] if code == "DISCORD_REJECTED" else None
    plan = confirmed(signal, store, DAY)
    if code == "REDUNDANT_OPPORTUNITY":
        plan.evidence["delivery_policy"] = "REDUNDANT_OPPORTUNITY"
    elif code == "SHADOW_ONLY_HORIZON":
        plan.horizon_profile = "EXTENDED_SWING"
    elif code == "RESEARCH_ALERTS_OFF":
        cfg = cfg.model_copy(update=dict(research_alerts=False))
    elif code == "NO_VALIDATED_MODEL":
        cfg = cfg.model_copy(update=dict(research_alerts=False))
        plan.validation_status = "validated"
    elif code == "ENDED_BEFORE_SEND":
        store.signal(plan.model_copy(update=dict(state="EXPIRED")))
    elif code == "ENTRY_WINDOW_EXPIRED":
        clock[0] = DEADLINE + 1
    elif code == "ENTRY_WINDOW_TOO_SHORT":
        clock[0] = DEADLINE - 5_000
    elif code == "OPPOSING_VISIBLE_SETUP":
        plan.horizon_profile = "CORE_INTRADAY"
        store.signal(plan)
        opposing_visible(store, plan)
    elif code == "MACRO_PAUSED":
        macro_event(store, T0)
    elif code == "DUPLICATE_PLAN_SUPPRESSED":
        twin = plan.model_copy(update=dict(id="first-copy"))
        store.signal(twin)
        assert await Notifier(cfg, store, poster()).send_research(twin) == "sent"
    notifier = Notifier(cfg, store, poster(statuses))
    results = await attempt(notifier, plan)
    assert "sent" not in results
    assert blocks(store)[plan.id] == code and code in REASONS
    held = summary(store, cfg, T0 + 1000)["held_back"]
    assert held == {code: 1}
    store.close()


async def test_failed_live_check_is_recorded(signal, settings, instrument, monkeypatch):
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch)
    notifier.prepare_initial = None
    assert await notifier.send_research(s) == "blocked:v22-live-check-unavailable"
    assert blocks(store) == {s.id: "LIVE_CHECK_FAILED"} and "LIVE_CHECK_FAILED" in REASONS
    store.close()


async def test_rate_limit_is_provisional_and_a_later_send_clears_the_hold(signal, settings, monkeypatch):
    store = Store(settings.data_dir)
    clock = clock_at(monkeypatch, T0)
    plan = confirmed(signal, store, DAY)
    notifier = Notifier(configured(settings), store, poster([429, 200]))
    assert await notifier.send_research(plan) == "blocked:rate-limited"
    assert blocks(store) == {plan.id: "DISCORD_RATE_LIMITED"} and "DISCORD_RATE_LIMITED" in REASONS
    clock[0] += 1_001
    assert await notifier.send_research(plan) == "sent"
    assert blocks(store) == {}
    store.close()


async def test_a_low_grade_setup_in_the_quiet_window_is_recorded_as_below_the_grade(
    signal, settings, monkeypatch
):
    store = Store(settings.data_dir)
    cfg = configured(settings, kill_zone_quiet_minutes=60, min_alert_tier="C")
    # Five minutes before the New York open on day 20,000 (13:30 UTC in summer).
    clock_at(monkeypatch, DAY + (13 * 60 + 25) * 60_000)
    low = confirmed(signal, store, DAY + 13 * 3_600_000)
    low.raw_tier = "D"
    good = confirmed(signal, store, DAY + 13 * 3_600_000, "good", "GOODUSDT")
    good.raw_tier = "A"
    notifier = Notifier(cfg, store, poster())
    for plan in (low, good):
        assert set(await attempt(notifier, plan)) == {"blocked:KILL_ZONE_QUIET"}
        assert store.get("kill_zone_hold:" + plan.id)  # The sticky hold is unchanged.
    assert blocks(store) == {low.id: "BELOW_MIN_ALERT_TIER", good.id: "KILL_ZONE_QUIET"}
    store.close()


async def test_nothing_is_recorded_for_dry_run_or_updates(signal, settings, monkeypatch):
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    plan = confirmed(signal, store, DAY)
    dry = Notifier(configured(settings, research_webhook=SecretStr("")), store)
    assert await dry.send_research(plan) == "dry-run"
    plan.coverage["monitoring_event"] = "paused"
    notifier = Notifier(configured(settings), store, poster())
    assert await notifier.send_research(plan, update=True) == "blocked:no-visible-initial"
    assert blocks(store) == {}
    store.close()


# Final wave: pacing and one result per setup ---------------------------------------------


def no_real_sleep(monkeypatch):
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", sleep)
    return sleeps


@pytest.mark.parametrize("count", [1, 2])
async def test_follow_up_posts_in_one_pass_are_spaced(signal, settings, monkeypatch, count):
    from bybit_flow.notifications import FOLLOWUP_SPACING_SECONDS

    discord = Discord()
    store = Store(settings.data_dir)
    clock_at(monkeypatch, T0)
    notifier = Notifier(configured(settings), store, discord.transport())
    for i in range(count):
        entered_setup(store, signal, f"entered-{i}", DAY + i)
    sleeps = no_real_sleep(monkeypatch)
    await notifier.send_entry_followups()
    assert len(discord.posts) == count
    # A pause only between two requests that were actually sent, never after the last.
    assert sleeps == [FOLLOWUP_SPACING_SECONDS] * (count - 1)
    sleeps.clear()
    await notifier.send_entry_followups()  # Nothing left to send: no pause.
    assert sleeps == [] and len(discord.posts) == count
    store.close()


async def test_card_edit_and_result_in_one_terminal_pass_are_spaced(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    market = Market(store, cfg, plan)
    await market.tick(DEADLINE, (DEADLINE - 500, "103"))
    sleeps = no_real_sleep(monkeypatch)
    await notifier.retry_terminals()
    assert discord.calls == ["POST", "PATCH", "POST"] and sleeps == [0.5]
    # The initial itself is never paced, and an edit alone needs no pause.
    off = Notifier(configured(settings, alert_followups=False), store, discord.transport())
    plan2 = confirmed(signal, store, DAY, "second", "OTHERUSDT")
    assert await off.send_research(plan2) == "sent"
    assert sleeps == [0.5]
    store.close()


def rewrite_payload(store, plan, **evidence):
    payload = saved(store, plan.id)
    payload["evidence"].update(evidence)
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), plan.id))


async def test_a_sent_result_blocks_a_later_price_result(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state, plan.invalidation = "INVALIDATED", "Structure lost"
    store.signal(plan, plan.invalidation)
    await notifier.retry_terminals()
    assert discord.titles()[1].startswith("RESULT · SETUP WITHDRAWN")
    # Crash before the terminal commit, and the evidence now reads as a clean stop.
    rewrite_payload(
        store,
        plan,
        primary_outcome="STOP",
        terminal_event=dict(effective_ms=T0 + 2000, method="LIVE_EXECUTED_TRADE"),
    )
    repend(store)
    assert await notifier.send_price_result(plan) == "already-attempted"
    await notifier.retry_terminals()
    assert len(discord.posts) == 2 and outbox_keys(store, plan.id) == {"initial", "result"}
    store.close()


async def test_a_sent_price_result_blocks_a_later_result(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.state = "RESOLVED"
    plan.evidence.update(
        primary_outcome="TARGET",
        observed_entry_ms=T0 + 1000,
        terminal_event=dict(effective_ms=T0 + 2000, method="LIVE_EXECUTED_TRADE"),
    )
    store.signal(plan)
    await notifier.retry_terminals()
    assert discord.titles()[1].startswith("TP1 REACHED")
    # The evidence now reads as ambiguous, which would otherwise choose the short result.
    rewrite_payload(store, plan, primary_outcome="UNCLEAR")
    repend(store)
    assert await notifier.send_price_result(plan) == "already-attempted"
    await notifier.retry_terminals()
    assert len(discord.posts) == 2 and outbox_keys(store, plan.id) == {"initial", "price-result"}
    store.close()
