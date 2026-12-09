import asyncio
import json
import logging
from types import SimpleNamespace

import httpx
import pytest
from pydantic import SecretStr

from bybit_flow import health_alert
from bybit_flow.notifications import Notifier
from bybit_flow.storage import Store

HOOK = "https://discord.com/api/webhooks/mock/alerts"
MONITOR = "https://discord.com/api/webhooks/mock/monitor"
MINUTE = 60_000
T0 = 1_800_000_000_000


@pytest.fixture
def clock(monkeypatch):
    """One injected clock for evaluation and for the outbox timestamps Notifier writes."""
    now = dict(ms=T0)
    monkeypatch.setattr("bybit_flow.notifications.now_ms", lambda: now["ms"])
    return now


def configured(settings, **update):
    return settings.model_copy(
        update={
            "health_alerts": True,
            "scan_enabled": True,
            "research_webhook": SecretStr(HOOK),
            "monitoring_webhook": SecretStr(MONITOR),
        }
        | update
    )


class Discord:
    """Mock webhook: records every POST and answers with the next scripted response."""

    def __init__(self, *responses):
        self.posts, self.responses, self.accepted = [], list(responses), 0

    def __call__(self, request):
        self.posts.append((str(request.url), json.loads(request.content)))
        response = self.responses.pop(0) if self.responses else httpx.Response(200, json={"id": "m"})
        if isinstance(response, Exception):
            raise response
        self.accepted += response.is_success  # Messages Discord would show in the channel.
        return response


def runtime(cfg, store, discord):
    return SimpleNamespace(
        settings=cfg, store=store, notifier=Notifier(cfg, store, httpx.MockTransport(discord))
    )


def unhealthy(store, now, started=T0):
    store.put("scanner_process_start", dict(at_ms=started))
    store.put("scan_health", dict(at_ms=T0 - 3_600_000, state="HEALTHY", last_success_ms=T0 - 3_600_000))
    store.put(
        "operational_health",
        dict(at_ms=now - 30_000, required_feeds_stale=True, websocket_stale_duration_ms=6 * MINUTE),
    )


def failing(store, name, at):
    """Supervision after a failure: the error time advances, the state may already be RUNNING again."""
    store.put("supervisor:" + name, dict(state="RECOVERING", last_error_ms=int(at), retries=3))


def healthy(store, now):
    store.put("scan_health", dict(at_ms=now, state="HEALTHY", last_success_ms=now))
    store.put(
        "operational_health",
        dict(at_ms=now - 30_000, required_feeds_stale=False, websocket_stale_duration_ms=0),
    )
    store.put("supervisor:quotes", dict(state="RUNNING", last_attempt_ms=now, retries=0))


async def evaluate(rt, clock, minutes):
    clock["ms"] = T0 + int(minutes * MINUTE)
    return await health_alert.evaluate(rt, clock["ms"])


async def test_one_message_per_episode_survives_restart_and_recovers_once(settings, clock):
    cfg = configured(settings)
    store = Store(settings.data_dir)
    discord = Discord()
    rt = runtime(cfg, store, discord)
    unhealthy(store, T0 + 5 * MINUTE)
    assert await evaluate(rt, clock, 5) == "warming-up"
    assert not discord.posts
    unhealthy(store, T0 + 25 * MINUTE)
    failing(store, "quotes", T0 + 24.5 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    assert len(discord.posts) == 1
    url, body = discord.posts[0]
    assert url.startswith(MONITOR) and body["allowed_mentions"] == {"parse": []} and "content" not in body
    card = body["embeds"][0]
    assert card["title"] == "HEALTH · NEEDS ATTENTION"
    assert "No successful market scan for 25 minutes." in card["description"]
    assert "Required market feeds have been stale for 6 minutes." in card["description"]
    assert "quotes" not in card["description"]  # Restarting for less than 5 minutes so far.
    for minutes in (26, 28, 31):  # Later evaluations, now also with the task condition, add nothing.
        unhealthy(store, T0 + minutes * MINUTE)
        failing(store, "quotes", T0 + (minutes - 0.5) * MINUTE)
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(discord.posts) == 1
    assert "task:quotes" in store.get(health_alert.KEY)["open"]["codes"]
    store.close()

    # Restart: a new process, still unhealthy. No new episode, no repeated message.
    store = Store(settings.data_dir)
    rt = runtime(cfg, store, discord)
    unhealthy(store, T0 + 32 * MINUTE, started=T0 + 32 * MINUTE)
    assert await evaluate(rt, clock, 33) == "warming-up"
    unhealthy(store, T0 + 43 * MINUTE, started=T0 + 32 * MINUTE)
    assert await evaluate(rt, clock, 43) == "ongoing"  # No scan has succeeded since the episode began.
    assert len(discord.posts) == 1

    healthy(store, T0 + 44 * MINUTE)
    assert await evaluate(rt, clock, 45) == "clearing"
    assert await evaluate(rt, clock, 49) == "clearing"
    assert len(discord.posts) == 1
    assert await evaluate(rt, clock, 50) == "recovered"
    assert len(discord.posts) == 2
    card = discord.posts[1][1]["embeds"][0]
    assert card["title"] == "HEALTH · RECOVERED" and discord.posts[1][1]["allowed_mentions"] == {"parse": []}
    assert "every check has been clear for 5 minutes" in card["description"]
    assert "It lasted about 25 minutes" in card["description"]
    assert "The quotes task has been failing and restarting" in card["description"]
    for minutes in (51, 60):  # The last successful scan was at minute 44.
        assert await evaluate(rt, clock, minutes) == "clear"
    assert len(discord.posts) == 2
    keys = [row[0] for row in store.db.execute("SELECT key FROM outbox ORDER BY key")]
    start = T0 + 25 * MINUTE
    assert keys == [f"status:health:{start}:down", f"status:health:{start}:up"]


async def test_a_problem_during_the_clear_spell_keeps_the_episode_open(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord()
    rt = runtime(configured(settings, scan_enabled=False), store, discord)
    unhealthy(store, T0 + 15 * MINUTE)
    assert await evaluate(rt, clock, 15) == "needs-attention"
    healthy(store, T0 + 16 * MINUTE)
    assert await evaluate(rt, clock, 16) == "clearing"
    unhealthy(store, T0 + 19 * MINUTE)
    assert await evaluate(rt, clock, 19) == "ongoing"
    healthy(store, T0 + 20 * MINUTE)
    assert await evaluate(rt, clock, 20) == "clearing"
    assert await evaluate(rt, clock, 24) == "clearing"  # The clear spell restarted at minute 20.
    assert await evaluate(rt, clock, 25) == "recovered"
    assert len(discord.posts) == 2
    assert "market scan" not in discord.posts[0][1]["embeds"][0]["description"]  # Scanning disabled.


async def test_stale_operational_sample_and_old_supervisor_records_are_not_problems(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord()
    rt = runtime(configured(settings, scan_enabled=False), store, discord)
    store.put("scanner_process_start", dict(at_ms=T0))
    store.put(
        "operational_health",
        dict(at_ms=T0, required_feeds_stale=True, websocket_stale_duration_ms=30 * MINUTE),
    )
    # Left behind by an earlier process: its error predates this process.
    store.put("supervisor:macro", dict(state="RECOVERING", last_error_ms=T0 - MINUTE))
    assert await evaluate(rt, clock, 30) == "clear"
    assert not discord.posts


async def test_disabled_flag_or_missing_monitoring_webhook_sends_nothing(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord()
    unhealthy(store, T0 + 30 * MINUTE)
    off = runtime(configured(settings, health_alerts=False), store, discord)
    assert await evaluate(off, clock, 30) == "disabled"
    # Never falls back to the alerts webhook.
    no_monitor = runtime(configured(settings, monitoring_webhook=SecretStr("")), store, discord)
    assert await evaluate(no_monitor, clock, 30) == "dry-run"
    assert not discord.posts and store.get(health_alert.KEY) is None


async def test_rejected_post_is_retried_once_discord_accepted_nothing(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord(httpx.Response(503), httpx.Response(429, json={"retry_after": 1}))
    rt = runtime(configured(settings), store, discord)
    unhealthy(store, T0 + 25 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    unhealthy(store, T0 + 25.5 * MINUTE)
    assert await evaluate(rt, clock, 25.5) == "ongoing"  # Within a minute of the failed attempt.
    assert len(discord.posts) == 1
    unhealthy(store, T0 + 26.5 * MINUTE)
    assert await evaluate(rt, clock, 26.5) == "ongoing"
    unhealthy(store, T0 + 28 * MINUTE)
    assert await evaluate(rt, clock, 28) == "ongoing"
    assert len(discord.posts) == 3  # 503, 429, then accepted.
    for minutes in (30, 40):
        unhealthy(store, T0 + minutes * MINUTE)
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(discord.posts) == 3
    assert discord.posts[0][1] == discord.posts[2][1]  # The same message, not a new one.
    start = T0 + 25 * MINUTE
    rows = dict(store.db.execute("SELECT key,status FROM outbox"))
    assert rows == {
        f"status:health:{start}:down": "rejected",
        f"status:health:{start}:down:retry:1": "rate-limited",
        f"status:health:{start}:down:retry:2": "sent",
    }
    assert store.get(health_alert.KEY)["pending"] == []


async def test_ambiguous_failure_is_not_reposted_and_never_raises(settings, clock, monkeypatch):
    store = Store(settings.data_dir)
    discord = Discord(httpx.ReadTimeout("no answer"))
    rt = runtime(configured(settings), store, discord)
    unhealthy(store, T0 + 25 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    for minutes in (27, 30):
        unhealthy(store, T0 + minutes * MINUTE)
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(discord.posts) == 1  # Discord may have shown it: a repeat could duplicate it.

    def broken(*args):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(health_alert, "conditions", broken)
    assert await evaluate(rt, clock, 31) == "error:RuntimeError"


@pytest.mark.parametrize("error", [httpx.ConnectError("refused or DNS"), httpx.ConnectTimeout("no connect")])
async def test_connection_never_established_is_retried_and_delivered_once(settings, clock, error):
    store = Store(settings.data_dir)
    discord = Discord(error)
    rt = runtime(configured(settings), store, discord)
    unhealthy(store, T0 + 25 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    base = f"status:health:{T0 + 25 * MINUTE}:down"
    assert dict(store.db.execute("SELECT key,status FROM outbox")) == {base: "not-sent"}
    for minutes in (25.5, 26.5, 28, 35):
        unhealthy(store, T0 + int(minutes * MINUTE))
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(discord.posts) == 2 and discord.accepted == 1
    assert discord.posts[0][1] == discord.posts[1][1]
    assert dict(store.db.execute("SELECT key,status FROM outbox")) == {
        base: "not-sent",
        base + ":retry:1": "sent",
    }
    assert store.get("discord_transport:monitoring")["status"] == "sent"


async def test_slow_webhook_is_cut_off_and_treated_as_possibly_delivered(settings, clock, monkeypatch):
    monkeypatch.setattr(health_alert, "REQUEST_TIMEOUT", 0.01)
    never = asyncio.Event()
    posts = []

    async def slow(request):
        posts.append(request)
        await never.wait()

    store = Store(settings.data_dir)
    cfg = configured(settings)
    rt = SimpleNamespace(settings=cfg, store=store, notifier=Notifier(cfg, store, httpx.MockTransport(slow)))
    unhealthy(store, T0 + 25 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    for minutes in (27, 30):
        unhealthy(store, T0 + minutes * MINUTE)
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(posts) == 1
    assert [row[0] for row in store.db.execute("SELECT status FROM outbox")] == ["uncertain"]


async def test_task_failing_again_and_again_for_five_minutes_is_reported(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord()
    rt = runtime(configured(settings, scan_enabled=False), store, discord)
    store.put("scanner_process_start", dict(at_ms=T0))
    # One failure long ago and then healthy: not a problem.
    store.put("supervisor:macro", dict(state="RUNNING", last_error_ms=T0 + 9 * MINUTE, retries=0))
    for minute in range(12, 17):
        # Supervision writes RUNNING on each restart; the failure time keeps advancing.
        store.put(
            "supervisor:quotes",
            dict(state="RUNNING", last_error_ms=T0 + int((minute - 0.5) * MINUTE), retries=minute),
        )
        assert await evaluate(rt, clock, minute) == "clear"
    store.put("supervisor:quotes", dict(state="RUNNING", last_error_ms=T0 + int(16.5 * MINUTE), retries=17))
    assert await evaluate(rt, clock, 17) == "needs-attention"
    text = discord.posts[0][1]["embeds"][0]["description"]
    assert "The quotes task has been failing and restarting for 5 minutes." in text
    assert "macro" not in text
    # It stops failing: two minutes after the last failure the condition clears.
    assert await evaluate(rt, clock, 19) == "clearing"


async def test_evaluation_error_is_noted_and_logged_once_then_cleared(settings, clock, monkeypatch, caplog):
    store = Store(settings.data_dir)
    rt = runtime(configured(settings, scan_enabled=False), store, Discord())
    store.put("scanner_process_start", dict(at_ms=T0))
    real = health_alert.conditions

    def broken(*args):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(health_alert, "conditions", broken)
    with caplog.at_level(logging.WARNING, logger="bybit_flow.health_alert"):
        assert await evaluate(rt, clock, 20) == "error:RuntimeError"
        assert await evaluate(rt, clock, 21) == "error:RuntimeError"
    assert store.get(health_alert.ERROR_KEY) == dict(
        at_ms=T0 + 21 * MINUTE, error_type="RuntimeError", since_ms=T0 + 20 * MINUTE
    )
    assert [r.getMessage() for r in caplog.records] == ["health alert failed: RuntimeError"]
    monkeypatch.setattr(health_alert, "conditions", real)
    assert await evaluate(rt, clock, 22) == "clear"
    assert store.get(health_alert.ERROR_KEY)["error_type"] is None


async def test_two_pending_messages_go_out_one_per_evaluation_in_order(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord(httpx.ConnectError("refused"))
    rt = runtime(configured(settings, scan_enabled=False), store, discord)
    unhealthy(store, T0 + 15 * MINUTE)
    assert await evaluate(rt, clock, 15) == "needs-attention"  # Connection refused: not sent yet.
    healthy(store, T0 + 15.5 * MINUTE)
    assert await evaluate(rt, clock, 15.5) == "clearing"  # Too soon to retry.
    assert await evaluate(rt, clock, 20.5) == "recovered"
    # Both messages are pending; only the older one is posted in this evaluation.
    assert [p[1]["embeds"][0]["title"] for p in discord.posts] == ["HEALTH · NEEDS ATTENTION"] * 2
    assert len(store.get(health_alert.KEY)["pending"]) == 1
    assert await evaluate(rt, clock, 21) == "clear"
    titles = [p[1]["embeds"][0]["title"] for p in discord.posts]
    assert titles == ["HEALTH · NEEDS ATTENTION", "HEALTH · NEEDS ATTENTION", "HEALTH · RECOVERED"]
    assert discord.accepted == 2 and store.get(health_alert.KEY)["pending"] == []


async def test_rate_limit_waits_as_long_as_discord_asks(settings, clock):
    store = Store(settings.data_dir)
    discord = Discord(httpx.Response(429, json={"retry_after": 600}))
    rt = runtime(configured(settings), store, discord)
    unhealthy(store, T0 + 25 * MINUTE)
    assert await evaluate(rt, clock, 25) == "needs-attention"
    item = store.get(health_alert.KEY)["pending"][0]
    assert item["retry_after_s"] == 600.0
    assert "discord.com" not in json.dumps(store.get(health_alert.KEY))
    for minutes in (26, 27, 30, 34.5):  # 60 s would have passed; Discord asked for 600 s.
        unhealthy(store, T0 + int(minutes * MINUTE))
        assert await evaluate(rt, clock, minutes) == "ongoing"
    assert len(discord.posts) == 1
    unhealthy(store, T0 + 35 * MINUTE)
    assert await evaluate(rt, clock, 35) == "ongoing"
    unhealthy(store, T0 + 40 * MINUTE)
    assert await evaluate(rt, clock, 40) == "ongoing"
    assert len(discord.posts) == 2 and discord.accepted == 1
    start = T0 + 25 * MINUTE
    assert dict(store.db.execute("SELECT key,status FROM outbox")) == {
        f"status:health:{start}:down": "rate-limited",
        f"status:health:{start}:down:retry:1": "sent",
    }
