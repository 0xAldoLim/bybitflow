"""One monitoring message when the system needs attention, and one when it recovers.

Without it a stalled scanner or stale feeds go unnoticed until the daily status.
Three plain conditions, read from health records the system already keeps:

- no successful market scan for 20 minutes (only when scanning is enabled);
- required market feeds stale continuously for 5 minutes;
- a supervised task failing again and again: its last failure is never more than
  2 minutes old, continuously for 5 minutes.

The episode lives in kv, so a restart neither repeats "needs attention" for the
same episode nor forgets to send "recovered". Nothing is sent during the first
10 minutes after process start. "Recovered" follows only after every condition
has been clear for 5 minutes.

Each message has its own outbox key and is posted here rather than through
`Notifier.deliver`, because a retry must know whether the request could have
reached Discord, and `deliver` stores every transport error as "uncertain".
A retry (new attempt key) happens only when nothing can have reached Discord:
the connection was never established (connection refused, DNS failure, connect
or pool timeout), or Discord answered with a refusal (non-2xx). A read timeout,
a dropped connection after sending, or the overall time limit stay final, so a
message Discord may have accepted is never posted twice. A retry waits at least a
minute, longer when a 429 asked for it. Each evaluation makes at most one POST.
"""

import asyncio
import json
import logging
import sqlite3
from urllib.parse import urlparse

import httpx

from .notifications import retry_after_seconds
from .storage import now_ms

log = logging.getLogger(__name__)

MINUTE = 60_000
WARM_UP = 10 * MINUTE
SCAN_STALL = 20 * MINUTE
FEEDS_STALE = 5 * MINUTE
TASK_FAILING = 5 * MINUTE
RECENT_FAILURE = 2 * MINUTE  # Supervision restarts a failed task within about a minute.
CLEAR = 5 * MINUTE
OPERATIONS_FRESH = 3 * MINUTE  # An older operational sample says nothing about the feeds now.
RETRY_INTERVAL = MINUTE
MAX_ATTEMPTS = 30
REQUEST_TIMEOUT = 20  # Seconds; the health loop also monitors active setups.
KEY = "health_alert_state"
ERROR_KEY = "health_alert_error"
NOT_SENT = "not-sent"  # The connection was never established: nothing reached Discord.
RETRYABLE = {NOT_SENT, "rejected", "rate-limited"}  # Any other status may be on Discord: final.


def note_failure(store, key, exc, now):
    """Timestamped status note plus one log line per new kind of failure. Never raises."""
    kind = type(exc).__name__
    try:
        previous = store.get(key) or {}
        if previous.get("error_type") != kind:
            log.warning("%s failed: %s", key.removesuffix("_error").replace("_", " "), kind)
        store.put(key, dict(at_ms=now, error_type=kind, since_ms=previous.get("since_ms") or now))
    except (sqlite3.Error, OSError, ValueError, TypeError):
        pass


def note_success(store, key, now):
    """Overwrite an earlier failure note once the work succeeds again. Never raises."""
    try:
        if (store.get(key) or {}).get("error_type"):
            store.put(key, dict(at_ms=now, error_type=None, since_ms=None))
    except (sqlite3.Error, OSError, ValueError, TypeError):
        pass


def supervised(store):
    """Current supervisor records, including ones still queued in the metadata writer."""
    # A key range uses the primary-key index; LIKE would scan every kv row.
    names = {
        row[0]
        for row in store.db.execute("SELECT key FROM kv WHERE key >= 'supervisor:' AND key < 'supervisor;'")
    }
    writer = getattr(store, "_metadata", None)
    if writer:
        names |= {k for k in writer.overlay if k.startswith("supervisor:")}
    return {name.partition(":")[2]: store.get(name, {}) for name in sorted(names)}


def conditions(settings, store, now, started, state):
    """Active problems as {code: plain English}. Updates the per-task failure clocks."""
    found = {}
    episode = state.get("open")
    if settings.scan_enabled:
        health = store.get("scan_health", {})
        last = health.get("last_success_ms")
        if last is None and health.get("state") == "HEALTHY":
            last = health.get("at_ms")
        stalled_since = max(last or 0, started)
        # A scan stall that opened the episode lasts until a scan actually succeeds again.
        still_open = bool(episode and "scan" in episode["codes"] and (last or 0) < episode["start_ms"])
        if now - stalled_since >= SCAN_STALL or still_open:
            found["scan"] = f"No successful market scan for {(now - stalled_since) // MINUTE} minutes."
    ops = store.get("operational_health", {})
    stale_ms = ops.get("websocket_stale_duration_ms")
    if (
        0 <= now - ops.get("at_ms", -OPERATIONS_FRESH - 1) <= OPERATIONS_FRESH
        and ops.get("required_feeds_stale") is True
        and isinstance(stale_ms, (int, float))
        and stale_ms >= FEEDS_STALE
    ):
        found["feeds"] = f"Required market feeds have been stale for {stale_ms // MINUTE:.0f} minutes."
    clocks = state.setdefault("failing_since", {})
    for name, record in supervised(store).items():
        failed = record.get("last_error_ms")
        # Supervision writes RUNNING on every restart, so a task failing in a loop is seen
        # through its last failure time. Failures before this process started do not count.
        failing = (
            isinstance(failed, (int, float)) and failed >= started and 0 <= now - failed <= RECENT_FAILURE
        )
        if not failing:
            clocks.pop(name, None)
            continue
        since = clocks[name] = max(clocks.get(name, failed), started)
        if now - since >= TASK_FAILING:
            found["task:" + name] = (
                f"The {name} task has been failing and restarting for {(now - since) // MINUTE} minutes."
            )
    return found


def message(kind, episode, now):
    start = episode["start_ms"] // 1000
    if kind == "down":
        lines = [f"A problem started <t:{start}:f>:"]
        lines += ["- " + text for text in episode["reasons"].values()]
        lines.append(
            "Scanning and alerts may be interrupted until this clears. "
            "A recovery message follows once every check has been clear for 5 minutes."
        )
        title, color = "HEALTH · NEEDS ATTENTION", 0xD9534F
    else:
        minutes = (episode["ended_ms"] - episode["start_ms"]) // MINUTE
        lines = [
            f"The problem that started <t:{start}:f> has cleared; every check has been clear for 5 minutes.",
            f"It lasted about {minutes} minutes and reported:",
        ]
        lines += ["- " + text for text in episode["seen"].values()]
        title, color = "HEALTH · RECOVERED", 0x4CC9A4
    return dict(
        allowed_mentions=dict(parse=[]),
        embeds=[
            dict(
                title=title,
                description="\n".join(lines),
                color=color,
                footer=dict(text="One message when a problem starts and one when it ends."),
            )
        ],
    )


async def post(notifier, key, payload, secret, now):
    """Claim the outbox key, POST once within a time limit, record what Discord could have seen."""
    u = urlparse(secret)
    if u.scheme != "https" or u.hostname != "discord.com" or not u.path.startswith("/api/webhooks/"):
        raise ValueError("Expected official Discord HTTPS webhook")
    store = notifier.store
    with store.db:
        claimed = store.db.execute(
            "INSERT OR IGNORE INTO outbox VALUES(?,?,?,?,?,?)",
            (key, None, "sending", json.dumps(payload), None, now),
        ).rowcount
    if not claimed:
        return "already-attempted"
    status, message_id, retry_after = "uncertain", None, None
    detail = dict(at_ms=now, category="UNKNOWN", http_status=None)
    try:
        async with asyncio.timeout(REQUEST_TIMEOUT):
            timeout = httpx.Timeout(15, connect=5)
            async with httpx.AsyncClient(timeout=timeout, transport=notifier.transport) as client:
                response = await client.post(secret, params={"wait": "true"}, json=payload)
        detail.update(category="HTTP", http_status=response.status_code)
        if response.is_success:
            status = "sent"
            try:
                message_id = response.json().get("id")
            except (ValueError, AttributeError):
                pass
        else:
            status = "rate-limited" if response.status_code == 429 else "rejected"
            if response.status_code == 429:
                retry_after = retry_after_seconds(response)  # Seconds only; no URL is kept.
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
        # No connection was made, so no request bytes reached Discord.
        status = NOT_SENT
        detail.update(category="CONNECTION_NOT_ESTABLISHED", error_type=type(exc).__name__)
    except (httpx.TransportError, TimeoutError) as exc:
        # The request may have been received: keep it final ("uncertain"). Category only,
        # since exception text can contain the webhook secret.
        timed_out = isinstance(exc, (httpx.TimeoutException, TimeoutError))
        detail.update(category="TIMEOUT" if timed_out else "CONNECTION_ERROR", error_type=type(exc).__name__)
    for attempt_number in range(4):
        try:
            with store.db:
                store.db.execute(
                    "UPDATE outbox SET status=?,message_id=?,updated_ms=? WHERE key=?",
                    (status, message_id, now, key),
                )
            break
        except sqlite3.OperationalError:
            if attempt_number == 3:
                raise  # The row stays "sending": final, never re-posted.
            await asyncio.sleep(0.05 * 2**attempt_number)
    try:
        from .discord_health import record_transport

        record_transport(store, detail | dict(status=status), "monitoring", "POST")
    except (sqlite3.Error, ValueError, TypeError):
        pass  # Transport history is a diagnostic; the outbox row is the record.
    return status, retry_after


async def attempt(notifier, secret, item, now):
    """Post once per key; a new attempt key only after nothing can have reached Discord.

    Returns (status, posted). A 429 stores Discord's requested wait on the pending item,
    and no retry happens before the larger of that wait and the usual spacing.
    """
    base = item["key"]
    # Range over the primary key: the base key and its ":retry:<n>" attempts.
    rows = notifier.store.db.execute(
        "SELECT status,updated_ms FROM outbox WHERE key >= ? AND key < ? ORDER BY updated_ms",
        (base, base + ";"),
    ).fetchall()
    for status, _ in rows:
        if status not in RETRYABLE:
            return status, False
    if len(rows) >= MAX_ATTEMPTS:
        return "gave-up", False
    spacing = max(RETRY_INTERVAL, int(1000 * (item.get("retry_after_s") or 0)))
    if rows and now - (rows[-1][1] or 0) < spacing:
        return "retry-wait", False
    key = base if not rows else f"{base}:retry:{len(rows)}"
    status, retry_after = await post(notifier, key, item["payload"], secret, now)
    item["retry_after_s"] = retry_after
    return status, True


async def deliver_pending(notifier, secret, state, now):
    """Send or retry messages decided earlier, oldest first; at most one POST per evaluation.

    The health loop also monitors active setups, so a second message waits for a later
    evaluation instead of adding another request of up to REQUEST_TIMEOUT seconds.
    """
    pending = state.get("pending", [])
    while pending:
        status, posted = await attempt(notifier, secret, pending[0], now)
        if status in RETRYABLE or status == "retry-wait":
            break  # "Recovered" never overtakes its unsent "needs attention".
        pending.pop(0)
        if posted:
            break


async def evaluate(runtime, now=None):
    """Cheap check for the health loop: a few kv reads, at most two posts. Never raises."""
    settings, store, notifier = runtime.settings, runtime.store, runtime.notifier
    if not settings.health_alerts:
        return "disabled"
    secret = settings.monitoring_webhook.get_secret_value()
    if not secret:
        return "dry-run"
    now = now or now_ms()
    try:
        started = (store.get("scanner_process_start", {}) or {}).get("at_ms") or now
        if now - started < WARM_UP:
            return "warming-up"
        state = store.get(KEY, {}) or {}
        found = conditions(settings, store, now, started, state)
        episode, outcome = state.get("open"), "clear"
        if episode is None and found:
            episode = state["open"] = dict(start_ms=now, codes=sorted(found), reasons=found, seen=dict(found))
            state.setdefault("pending", []).append(
                dict(key=f"status:health:{now}:down", payload=message("down", episode, now))
            )
            outcome = "needs-attention"
        elif episode is not None and found:
            episode["seen"].update(found)
            episode["codes"] = sorted(set(episode["codes"]) | set(found))
            episode["clear_since_ms"] = None
            outcome = "ongoing"
        elif episode is not None:
            # A clear spell observed before this process started does not count.
            since = episode.get("clear_since_ms")
            since = episode["clear_since_ms"] = since if since is not None and since >= started else now
            outcome = "clearing"
            if now - since >= CLEAR:
                episode["ended_ms"] = now
                state.setdefault("pending", []).append(
                    dict(
                        key=f"status:health:{episode['start_ms']}:up",
                        payload=message("up", episode, now),
                    )
                )
                state["open"], outcome = None, "recovered"
        # Persist the decision before any post, so a crash mid-send cannot lose or repeat it.
        store.put(KEY, state)
        if state.get("pending"):
            await deliver_pending(notifier, secret, state, now)
            store.put(KEY, state)
        note_success(store, ERROR_KEY, now)
        return outcome
    except Exception as exc:  # Health messages must never stop scanning, lifecycle or alerts.
        note_failure(store, ERROR_KEY, exc, now)
        return "error:" + type(exc).__name__
