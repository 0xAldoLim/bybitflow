"""One status message a day, so a quiet channel can be told apart from a dead system.

Alerts are rare by design. Without a regular sign of life, "no setups qualified"
and "the scanner has been down since Tuesday" look identical in Discord. The
message states what was evaluated, what was sent, what was held back and why.
If it stops arriving, the system is not running.
"""

import asyncio
import time
from collections import Counter

from .storage import now_ms

DAY = 86_400_000
BLOCKS = "delivery_blocks_v1"
REASONS = {
    "BELOW_MIN_ALERT_TIER": "below the minimum grade",
    "COST_ABOVE_RISK_LIMIT": "cost too high for the stop distance (cost ceiling)",
    "BELOW_MIN_OUTCOME_GRADE": "measured outcome grade below the minimum",
    "OUTCOME_GRADE_UNAVAILABLE": "outcome grade could not be measured",
    "RULE_BLOCKED": "rule blocked as wrong-sided",
    "KILL_ZONE_QUIET": "found in the quiet hour before a session open",
    "RULE_NOT_ACCEPTED": "rule not accepted",
    "DUPLICATE_PLAN_SUPPRESSED": "duplicate of a setup already sent",
    "REDUNDANT_OPPORTUNITY": "overlapping a higher-ranked setup",
    "SHADOW_ONLY_HORIZON": "extended swing, tracked but never sent",
    "RESEARCH_ALERTS_OFF": "research alerts turned off",
    "NO_VALIDATED_MODEL": "no validated model for validated-only alerts",
    "SYMBOL_COOLDOWN": "symbol alerted too recently",
    "ENDED_BEFORE_SEND": "setup ended before it could be sent",
    "ENTRY_WINDOW_EXPIRED": "entry window over before sending",
    "ENTRY_WINDOW_TOO_SHORT": "too little entry time left to send",
    "OPPOSING_VISIBLE_SETUP": "opposite of a setup already sent",
    "MACRO_PAUSED": "paused around a macro event",
    "LIVE_CHECK_FAILED": "failed the live market check before sending",
    "DISCORD_RATE_LIMITED": "discord asked to wait (rate limit)",
    "DISCORD_REJECTED": "refused by discord",
}


def note_block(store, signal, code, at_ms=None):
    """Remember, once per setup, why a confirmed setup was not sent."""
    blocks = store.get(BLOCKS, {})
    if signal.id in blocks:
        return
    blocks[signal.id] = [code, now_ms() if at_ms is None else at_ms, signal.symbol, signal.raw_tier]
    for ident in sorted(blocks, key=lambda k: blocks[k][1])[:-500]:  # Bounded history.
        del blocks[ident]
    store.put(BLOCKS, blocks)


def mention(setting):
    """Discord content and allowed_mentions for the configured ping, or nothing."""
    value = (setting or "").strip()
    if value in {"everyone", "here"}:
        return "@" + value, {"parse": ["everyone"]}
    kind, _, ident = value.partition(":")
    if kind == "user" and ident.isdigit():
        return f"<@{ident}>", {"users": [ident]}
    if kind == "role" and ident.isdigit():
        return f"<@&{ident}>", {"roles": [ident]}
    return None, {"parse": []}


def longest_gap(store, since, now):
    """Longest stretch in the window with no recorded market data, as (start_ms, end_ms).

    The recorder writes a segment every few seconds while the system runs, so a
    long hole means the host was off, asleep or the stack was down.
    """
    previous, best = since, (since, since)
    for (at_ms,) in store.db.execute(
        "SELECT at_ms FROM segments WHERE at_ms>? AND at_ms<=? ORDER BY at_ms", (since, now)
    ):
        if at_ms - previous > best[1] - best[0]:
            best = (previous, at_ms)
        previous = at_ms
    if now - previous > best[1] - best[0]:
        best = (previous, now)
    return best


def summary(store, settings, now):
    since = now - DAY
    db = store.db
    one = lambda sql, *args: db.execute(sql, args).fetchone()[0]  # noqa: E731
    sent = one(
        "SELECT count(*) FROM outbox WHERE key LIKE '%:initial' AND status='sent' AND updated_ms>?", since
    )
    last = one("SELECT max(updated_ms) FROM outbox WHERE key LIKE '%:initial' AND status='sent'")
    blocks = Counter(v[0] for v in store.get(BLOCKS, {}).values() if v[1] > since)
    scanner, recorder = store.get("scanner", {}), store.get("recorder_health", {})
    storage = store.get("storage_status", {})
    started = store.get("scanner_process_start", {}).get("at_ms")
    gap_start, gap_end = longest_gap(store, since, now)
    return dict(
        at_ms=now,
        candidates=one("SELECT count(*) FROM signals WHERE created_ms>?", since),
        confirmed=one(
            "SELECT count(DISTINCT signal_id) FROM transitions WHERE state='CONFIRMED' AND at_ms>?", since
        ),
        alerts_sent=sent,
        last_alert_ms=last,
        held_back=dict(blocks),
        uncertain=one(
            "SELECT count(*) FROM outbox WHERE key LIKE '%:initial' AND status IN ('uncertain','sending') "
            "AND updated_ms>?",
            since,
        ),
        scanner_state=scanner.get("state", "unknown"),
        scanner_age_minutes=round((now - scanner.get("at_ms", now)) / 60_000),
        recorder_state=recorder.get("state", "unknown"),
        storage_percent=storage.get("usage_percent"),
        running_hours=round((now - started) / 3_600_000, 1) if started else None,
        minimum_grade=settings.min_alert_tier,
        gap_hours=round((gap_end - gap_start) / 3_600_000, 1),
        gap_ended_hours_ago=round((now - gap_end) / 3_600_000, 1),
        clock_correction_ms=(store.get("clock_discipline", {}) or {}).get("target_offset_ms", 0),
    )


def embed(s):
    ago = "never" if not s["last_alert_ms"] else f"{(s['at_ms'] - s['last_alert_ms']) / 3_600_000:.1f}h ago"
    held = ", ".join(f"{n} {REASONS.get(code, code)}" for code, n in sorted(s["held_back"].items())) or "none"
    healthy = s["scanner_state"] not in {"error", "blocked_by_storage", "disabled", "unknown"}
    lines = [
        f"**{s['alerts_sent']} setup alerts sent** in the last 24h (last one {ago}).",
        f"{s['candidates']} candidates evaluated, {s['confirmed']} confirmed. Held back: {held}.",
        f"Scanner: {s['scanner_state']} (updated {s['scanner_age_minutes']} min ago) · "
        f"recorder: {s['recorder_state']}"
        + (
            f" · storage {s['storage_percent']:.0f}%"
            if isinstance(s["storage_percent"], (int, float))
            else ""
        )
        + (f" · running {s['running_hours']}h" if s["running_hours"] is not None else ""),
    ]
    if (s.get("gap_hours") or 0) >= 0.5:
        lines.append(
            f"⚠ Not running for {s['gap_hours']}h of the last 24h "
            f"(that stretch ended {s['gap_ended_hours_ago']}h ago): no scanning and no alerts then. "
            "The PC was off or asleep, or Docker was not running."
        )
    if abs(s.get("clock_correction_ms") or 0) >= 500:
        lines.append(
            f"Host clock is off by {abs(s['clock_correction_ms']) / 1000:.1f}s; the app is correcting for it. "
            "Start the Windows Time service to fix it at the source."
        )
    if s["uncertain"]:
        lines.append(f"⚠ {s['uncertain']} alert deliveries were not confirmed by Discord.")
    return dict(
        allowed_mentions=dict(parse=[]),
        embeds=[
            dict(
                title="DAILY STATUS · " + ("running" if healthy else "NEEDS ATTENTION"),
                description="\n".join(lines),
                color=0x4CC9A4 if healthy else 0xD9534F,
                footer=dict(
                    text=f"Minimum grade {s['minimum_grade']}. "
                    "If this message stops arriving, the system is not running."
                ),
            )
        ],
    )


def due(now, hour_utc):
    """The status day starts at the configured UTC hour."""
    return (now - hour_utc * 3_600_000) // DAY


async def send(notifier, now=None):
    settings, store = notifier.settings, notifier.store
    if not settings.daily_status:
        return "disabled"
    secret = settings.monitoring_webhook.get_secret_value() or settings.research_webhook.get_secret_value()
    if not secret:
        return "dry-run"
    now = now or now_ms()
    key = f"status:daily:{due(now, settings.daily_status_hour_utc)}"
    if store.db.execute("SELECT 1 FROM outbox WHERE key=?", (key,)).fetchone():
        return "already-attempted"
    return await notifier.deliver(key, None, embed(summary(store, settings, now)), secret)


async def loop(runtime):
    """Checks every five minutes; the outbox key makes it once per status day."""
    started = time.monotonic()
    while True:
        # Give the scanner a few minutes to report a real state after a restart.
        if time.monotonic() - started >= 180:
            await send(runtime.notifier)
        await asyncio.sleep(300)
