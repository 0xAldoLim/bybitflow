"""One reminder shortly before an entered setup's time exit, with the last observed price."""

import json

import pytest
from test_alert_delivery_gates import clock_at
from test_alert_features import DEADLINE, T0, Discord, Market, card_text, delivered, outbox_keys, saved

from bybit_flow.models import Signal
from bybit_flow.notifications import TIME_EXIT_WARNING_SQL, Notifier
from bybit_flow.storage import Store

WINDOW = 15 * 60_000  # The default FLOW_TIME_EXIT_WARNING_MINUTES.
WARN = DEADLINE - 10 * 60_000  # Inside the window.
SOON = "TIME EXIT SOON"


async def entered_setup(signal, settings, monkeypatch, discord, *, entry_at=T0 + 60_000, cost=0.5, **cfg):
    """A delivered CORE_INTRADAY setup whose entry printed at entry_at; the entry message is out."""
    if cost is not None:
        signal.risk["cost_per_base"] = cost
    store, config, notifier, plan = await delivered(signal, settings, monkeypatch, discord, **cfg)
    plan.horizon_profile, plan.holding_deadline_ms = "CORE_INTRADAY", DEADLINE
    store.signal(plan)
    market = Market(store, config, plan)
    clock = clock_at(monkeypatch, entry_at + 1_000)
    await market.tick(entry_at + 1_000, (entry_at, "100"))
    assert saved(store, plan.id)["evidence"]["observed_entry_ms"] == entry_at
    await notifier.send_entry_followups()
    return store, config, notifier, plan, market, clock


async def at(market, clock, now, price="104"):
    """A lifecycle tick with a fresh print half a second earlier; the notifier's clock follows."""
    await market.tick(now, (now - 500, price))
    clock[0] = now


def warnings(discord):
    return [p for p in discord.posts if p["embeds"][0]["title"].startswith(SOON)]


def current(store, plan):
    return Signal.model_validate(saved(store, plan.id))


def rewrite(store, plan, section, **values):
    payload = saved(store, plan.id)
    payload[section].update(values)
    for key, value in values.items():
        if value is None:
            payload[section].pop(key)
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), plan.id))


async def test_long_reminder_states_deadline_price_gross_and_net(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    assert discord.titles()[1:] == ["ENTRY ZONE REACHED · TESTUSDT LONG", "TIME EXIT SOON · TESTUSDT LONG"]
    message = discord.posts[2]
    assert "content" not in message and message["allowed_mentions"] == {"parse": []}
    text = message["embeds"][0]["description"]
    deadline = DEADLINE // 1000
    assert f"time exit is at <t:{deadline}:t> (<t:{deadline}:R>)" in text
    assert "Neither the stop nor TP1 has been reached so far" in text
    # (104 - 100) / 5 = +0.80R, +4.00%; after 0.5 of costs 3.5 / 5 = +0.70R, +3.50%.
    assert "price 104 against the planned entry 100: +0.80R (+4.00%) gross" in text
    assert "estimated +0.70R (+3.50%) after assumed costs" in text
    assert "An estimate from public prices, not an account result." in text
    assert "zone 99–101" in card_text(message) and "Stop 95" in card_text(message)
    assert saved(store, plan.id)["state"] == "ALERTED"
    store.close()


async def test_long_behind_the_entry_shows_negative_figures(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN, "98")
    await notifier.send_time_exit_warnings()
    text = warnings(discord)[0]["embeds"][0]["description"]
    # (98 - 100) / 5 = -0.40R, -2.00%; net (-2 - 0.5) / 5 = -0.50R, -2.50%.
    assert "price 98 against the planned entry 100: -0.40R (-2.00%) gross" in text
    assert "estimated -0.50R (-2.50%) after assumed costs" in text
    store.close()


async def test_short_reminder_counts_a_lower_price_as_ahead(signal, settings, monkeypatch):
    discord = Discord()
    short = signal.model_copy(update=dict(direction="SHORT", stop=105, tp1=85, tp2=80))
    store, cfg, notifier, plan, market, clock = await entered_setup(short, settings, monkeypatch, discord)
    await at(market, clock, WARN, "98")
    await notifier.send_time_exit_warnings()
    assert discord.titles()[-1] == "TIME EXIT SOON · TESTUSDT SHORT"
    text = warnings(discord)[0]["embeds"][0]["description"]
    # (100 - 98) / 5 = +0.40R, +2.00%; net 1.5 / 5 = +0.30R, +1.50%.
    assert "price 98 against the planned entry 100: +0.40R (+2.00%) gross" in text
    assert "estimated +0.30R (+1.50%) after assumed costs" in text
    store.close()


async def test_without_a_valid_cost_only_the_gross_move_is_stated(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(
        signal, settings, monkeypatch, discord, cost=None
    )
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    text = warnings(discord)[0]["embeds"][0]["description"]
    assert "+0.80R (+4.00%) gross; costs unavailable." in text and "estimated" not in text
    store.close()


async def test_sent_once_across_passes_and_a_restart(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    await at(market, clock, WARN + 60_000, "105")
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "already-attempted"
    restarted = Notifier(cfg, store, discord.transport())
    await restarted.send_time_exit_warnings()
    assert await restarted.send_time_exit_warning(current(store, plan)) == "already-attempted"
    assert len(warnings(discord)) == 1
    assert outbox_keys(store, plan.id) == {"initial", "entered", "time-exit-soon"}
    store.close()


async def test_window_edges(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, DEADLINE - WINDOW - 1_000)  # Just before the window opens.
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    await at(market, clock, DEADLINE - WINDOW)  # The window's first millisecond.
    await notifier.send_time_exit_warnings()
    assert len(warnings(discord)) == 1
    store.close()


async def test_not_sent_at_or_after_the_deadline(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, DEADLINE - 1_000)
    for now in (DEADLINE, DEADLINE + 1_000):
        clock[0] = now  # The lifecycle has not yet recorded the time exit.
        await notifier.send_time_exit_warnings()
        assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    store.close()


async def test_not_sent_without_an_entry(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.horizon_profile, plan.holding_deadline_ms = "CORE_INTRADAY", DEADLINE
    store.signal(plan)
    market = Market(store, cfg, plan)
    clock = clock_at(monkeypatch, T0)
    await at(market, clock, T0 + 61_000, "103")  # Never traded in 99-101.
    await at(market, clock, WARN, "103")
    assert "observed_entry_ms" not in saved(store, plan.id)["evidence"]
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert len(discord.posts) == 1
    store.close()


@pytest.mark.parametrize(
    "update", [dict(time_exit_warning_minutes=0), dict(alert_followups=False)], ids=["zero", "followups-off"]
)
async def test_not_sent_when_turned_off(signal, settings, monkeypatch, update):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    off = Notifier(cfg.model_copy(update=update), store, discord.transport())
    await at(market, clock, WARN)
    await off.send_time_exit_warnings()
    assert await off.send_time_exit_warning(current(store, plan)) == "disabled"
    assert not warnings(discord)
    store.close()


def test_setting_defaults_to_fifteen_minutes_and_is_bounded(settings):
    from pydantic import ValidationError

    from bybit_flow.config import Settings

    assert Settings.model_fields["time_exit_warning_minutes"].default == 15
    with pytest.raises(ValidationError):
        Settings(_env_file=None, data_dir=settings.data_dir, time_exit_warning_minutes=-1)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, data_dir=settings.data_dir, time_exit_warning_minutes=241)


async def test_not_sent_for_a_legacy_horizon(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    rewrite_plan(store, plan, horizon_profile="LEGACY")
    await at(market, clock, WARN)
    assert saved(store, plan.id)["state"] == "ALERTED"
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    store.close()


async def test_not_sent_without_a_holding_deadline(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    rewrite_plan(store, plan, holding_deadline_ms=None)
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    store.close()


async def test_a_setup_that_ends_while_the_entry_message_goes_out_gets_no_reminder(
    signal, settings, monkeypatch
):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    send_entry = notifier.send_entry_reached

    async def ending(setup):
        status = await send_entry(setup)
        rewrite_plan(store, plan, state="INVALIDATED")  # The lifecycle commits the stop meanwhile.
        with store.db:
            store.db.execute("UPDATE signals SET state='INVALIDATED' WHERE id=?", (plan.id,))
        return status

    monkeypatch.setattr(notifier, "send_entry_reached", ending)
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    store.close()


def rewrite_plan(store, plan, **values):
    payload = saved(store, plan.id) | values
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), plan.id))


@pytest.mark.parametrize(
    "section,values",
    [
        ("evidence", dict(latest_observed_price=None)),  # Missing price.
        ("coverage", dict(monitor_cursor_event_ms=WARN - 16_000)),  # Price older than trade_stale_ms.
        ("coverage", dict(monitor_cursor_event_ms=None)),  # Price time unknown.
        ("coverage", dict(monitoring="paused", monitor_status="FEED_STALE")),
        ("coverage", dict(monitoring="paused")),
        ("coverage", dict(monitor_status="RECONCILED_PENDING_PATH")),
        ("coverage", dict(last_monitor_ms=WARN - 16_000)),  # Monitoring not fresh.
        ("evidence", dict(tp1_touch_ms=WARN - 60_000)),
    ],
    ids=[
        "missing-price",
        "stale-price",
        "no-price-time",
        "monitoring-paused",
        "monitoring-not-active",
        "not-monitor-ready",
        "monitor-stale",
        "tp1-touched",
    ],
)
async def test_not_sent_without_fresh_monitored_evidence(signal, settings, monkeypatch, section, values):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    rewrite(store, plan, section, **values)
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    assert not warnings(discord)
    store.close()


async def test_not_sent_when_the_lifecycle_pauses_on_a_stale_feed(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN - 120_000)
    await market.tick(WARN)  # No print for two minutes: the feed is stale.
    clock[0] = WARN
    assert saved(store, plan.id)["coverage"]["monitoring"] == "paused"
    await notifier.send_time_exit_warnings()
    assert not warnings(discord)
    store.close()


@pytest.mark.parametrize("before_deadline_ms,sent", [(WINDOW * 2 - 60_000, False), (WINDOW * 2, True)])
async def test_short_holding_period_after_entry_gets_no_reminder(
    signal, settings, monkeypatch, before_deadline_ms, sent
):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(
        signal, settings, monkeypatch, discord, entry_at=DEADLINE - before_deadline_ms
    )
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    assert len(warnings(discord)) == int(sent)
    store.close()


@pytest.mark.parametrize("status,message_id", [("uncertain", "m"), ("sent", None)])
async def test_not_sent_without_a_durable_visible_initial(signal, settings, monkeypatch, status, message_id):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    with store.db:
        store.db.execute(
            "UPDATE outbox SET status=?,message_id=? WHERE key=?",
            (status, message_id, f"research:{plan.id}:initial"),
        )
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:no-visible-initial"
    assert not warnings(discord)
    store.close()


async def test_not_sent_to_a_retired_destination(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    store.put(f"discord_initial_delivery:research:{plan.id}", dict(webhook_id="old"))
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:no-visible-initial"
    assert not warnings(discord)
    store.close()


async def test_not_sent_after_a_terminal_state(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN, "94")  # The stop is crossed inside the window.
    assert saved(store, plan.id)["state"] == "INVALIDATED"
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:not-due"
    await notifier.retry_terminals()
    await notifier.send_time_exit_warnings()
    assert not warnings(discord)
    assert outbox_keys(store, plan.id) == {"initial", "entered", "price-result"}
    store.close()


@pytest.mark.parametrize("kind", ["result", "price-result"])
async def test_never_sent_after_a_result_message(signal, settings, monkeypatch, kind):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    with store.db:
        store.db.execute(
            "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
            (f"research:{plan.id}:{kind}", plan.id, "sent", "{}", "r", 1),
        )
    await notifier.send_time_exit_warnings()
    assert await notifier.send_time_exit_warning(current(store, plan)) == "blocked:result-already-sent"
    assert not warnings(discord)
    store.close()


async def test_a_pending_entry_message_goes_out_first(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan = await delivered(signal, settings, monkeypatch, discord)
    plan.horizon_profile, plan.holding_deadline_ms = "CORE_INTRADAY", DEADLINE
    store.signal(plan)
    market = Market(store, cfg, plan)
    clock = clock_at(monkeypatch, T0)
    await at(market, clock, T0 + 61_000, "100")  # Entry; the entry worker has not run yet.
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    assert discord.titles()[1:] == ["ENTRY ZONE REACHED · TESTUSDT LONG", "TIME EXIT SOON · TESTUSDT LONG"]
    store.close()


async def test_transport_failure_is_uncertain_final_and_does_not_raise(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    discord.fail_followups = True
    await at(market, clock, WARN)
    before = saved(store, plan.id)
    await notifier.send_time_exit_warnings()
    assert saved(store, plan.id) == before
    statuses = dict(store.db.execute("SELECT key,status FROM outbox WHERE signal_id=?", (plan.id,)))
    assert statuses[f"research:{plan.id}:time-exit-soon"] == "uncertain"
    # An uncertain follow-up is never posted again.
    await at(market, clock, WARN + 60_000)
    await notifier.send_time_exit_warnings()
    await Notifier(cfg, store, discord.transport()).send_time_exit_warnings()
    assert discord.calls.count("POST") == 3  # Initial, entry, and the one failed reminder.
    store.close()


async def test_the_time_exit_result_still_follows_in_order(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    await notifier.send_time_exit_warnings()
    await at(market, clock, DEADLINE)
    assert saved(store, plan.id)["state"] == "EXPIRED"
    await notifier.retry_terminals()
    await notifier.send_time_exit_warnings()
    assert discord.titles()[1:] == [
        "ENTRY ZONE REACHED · TESTUSDT LONG",
        "TIME EXIT SOON · TESTUSDT LONG",
        "RESULT · TIME EXIT · TESTUSDT LONG",
    ]
    assert outbox_keys(store, plan.id) == {"initial", "entered", "time-exit-soon", "result"}
    store.close()


async def test_the_worker_only_considers_entered_visible_setups_inside_their_window(
    signal, settings, monkeypatch
):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    considered = []

    async def spy(setup):
        considered.append(clock[0])
        return "spied"

    monkeypatch.setattr(notifier, "send_time_exit_warning", spy)
    await at(market, clock, DEADLINE - WINDOW - 1_000)
    await notifier.send_time_exit_warnings()  # Before the window: not read.
    await at(market, clock, WARN)
    rewrite(store, plan, "evidence", observed_entry_ms=None)
    await notifier.send_time_exit_warnings()  # Not entered: not read.
    rewrite(store, plan, "evidence", observed_entry_ms=T0 + 60_000)
    initial = f"research:{plan.id}:initial"
    with store.db:
        store.db.execute("UPDATE outbox SET message_id=NULL WHERE key=?", (initial,))
    await notifier.send_time_exit_warnings()  # No durable visible initial: not read.
    with store.db:
        store.db.execute("UPDATE outbox SET message_id='m1' WHERE key=?", (initial,))
    await notifier.send_time_exit_warnings()
    assert considered == [WARN]
    clock[0] = DEADLINE
    await notifier.send_time_exit_warnings()  # At the deadline: not read.
    assert considered == [WARN]
    store.close()


def query_plan(store, sql):
    return [row[-1] for row in store.db.execute("EXPLAIN QUERY PLAN " + sql, ("w", 0, 1))]


def test_the_selection_reads_only_active_setups_through_indexes(settings):
    store = Store(settings.data_dir)
    plan = query_plan(store, TIME_EXIT_WARNING_SQL)
    assert "SCAN s USING INDEX signals_active_lifecycle" in plan
    assert "SCAN s" not in plan and not any(step.startswith("SCAN ") and "INDEX" not in step for step in plan)
    assert any(step.startswith("SEARCH o") and "outbox_signal" in step for step in plan)
    assert any(step.startswith("SEARCH f") and "outbox_signal" in step for step in plan)
    # The check tells the two apart: an ALERTED-only predicate scans every stored setup.
    alerted_only = TIME_EXIT_WARNING_SQL.replace(
        "s.state NOT IN ('INVALIDATED','EXPIRED','RESOLVED') AND s.state='ALERTED' ", "s.state='ALERTED' "
    )
    assert alerted_only != TIME_EXIT_WARNING_SQL and "SCAN s" in query_plan(store, alerted_only)
    store.close()


@pytest.mark.parametrize("kind", ["legacy", "no-horizon", "tp1-touched"])
async def test_setups_that_can_never_qualify_do_not_take_the_limit(signal, settings, monkeypatch, kind):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)
    template = saved(store, plan.id)
    with store.db:
        for i in range(21):  # More than the 20 rows read per pass.
            other = json.loads(json.dumps(template))
            other["id"] = ident = f"never-{i:02d}"
            other["holding_deadline_ms"] = DEADLINE - 1_000 * (i + 1)  # Earlier: sorted first.
            if kind == "legacy":
                other["horizon_profile"] = "LEGACY"
            elif kind == "no-horizon":
                other.pop("horizon_profile")  # A missing horizon counts as LEGACY.
            else:
                other["evidence"]["tp1_touch_ms"] = WARN - 60_000
            store.db.execute(
                "INSERT INTO signals VALUES(?,?,?,?,?)",
                (ident, other["symbol"], other["created_ms"], "ALERTED", json.dumps(other)),
            )
            store.db.execute(
                "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
                (f"research:{ident}:initial", ident, "sent", "{}", f"m-{ident}", T0),
            )
    await notifier.send_time_exit_warnings()
    assert len(warnings(discord)) == 1
    assert outbox_keys(store, plan.id) == {"initial", "entered", "time-exit-soon"}
    store.close()


async def test_the_worker_loop_sends_the_reminder(signal, settings, monkeypatch):
    discord = Discord()
    store, cfg, notifier, plan, market, clock = await entered_setup(signal, settings, monkeypatch, discord)
    await at(market, clock, WARN)

    class Stop(Exception):
        pass

    async def stop(seconds):
        raise Stop

    monkeypatch.setattr("bybit_flow.notifications.asyncio.sleep", stop)
    with pytest.raises(Stop):
        await notifier.terminal_loop()
    assert len(warnings(discord)) == 1
    store.close()
