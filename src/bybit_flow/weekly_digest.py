"""One message a week to the monitoring channel: what became of the alerts that were sent.

Counts come from the scorecard, which reads only setups whose initial alert has a
sent Discord receipt. Prices are public, costs are assumed and nothing here is a
fill or a validation; the message says which rules the acceptance test has
accepted, as recorded in the shipped acceptance report.
"""

import asyncio
import time
from datetime import UTC, datetime

from .health_alert import note_failure, note_success
from .storage import now_ms

DAY = 86_400_000
ERROR_KEY = "weekly_digest_error"
WINDOWS = (7, 30)


def utc(now):
    return datetime.fromtimestamp(now / 1000, UTC)


def week_key(now):
    """Outbox key of the ISO week containing `now` (UTC)."""
    year, week, _ = utc(now).isocalendar()
    return f"status:weekly:{year}-{week:02d}"


def due(now, weekday, hour):
    """On the configured UTC weekday, from the daily-status hour onward."""
    moment = utc(now)
    return moment.weekday() == weekday and moment.hour >= hour


def summary(root, now):
    """Built in a worker thread from a private read-only connection."""
    from .scorecard import read_only

    return dict(at_ms=now, windows={days: read_only(root, now - days * DAY) for days in WINDOWS})


def r(value):
    return f"{value:+.2f}R"


def window_lines(days, card):
    row = card["all"]
    other = row["invalidated"] + row["open"]
    lines = [
        f"**Last {days} days:** {row['delivered']} delivered, {row['entered']} entered · "
        f"{row['target']} target, {row['stop']} stop, {row['expired']} expired"
        + (f", {other} other or still open" if other else "")
        + "."
    ]
    if row["net_r_estimated"]:
        lines.append(
            f"Net R estimate: {r(row['net_r_estimate_total'])} total, "
            f"{r(row['net_r_estimate_average'])} average over {row['net_r_estimated']} entered setups."
        )
    else:
        lines.append("Net R estimate: none (no entered setup with a recorded cost or expiry estimate).")
    families = {
        name: v["net_r_estimate_total"]
        for name, v in card["by_family"].items()
        if v["net_r_estimate_total"] is not None
    }
    if len(families) > 1:
        best = max(families, key=lambda k: (families[k], k))
        worst = min(families, key=lambda k: (families[k], k))
        lines.append(
            f"Best family: {best} {r(families[best])} est. · worst: {worst} {r(families[worst])} est."
        )
    elif families:
        (name, value), *_ = families.items()
        lines.append(f"Only family with an estimate: {name} {r(value)} est.")
    return lines


def acceptance_line(acceptance):
    if not acceptance.get("available"):
        return "Acceptance report unavailable: no rule can be described as accepted."
    if not acceptance["accepted"]:
        return "No rule is accepted by the acceptance test; these figures are descriptive only."
    return (
        "Accepted by the acceptance test: "
        + ", ".join(acceptance["accepted"])
        + ". The delivered-alert figures above are still descriptive only."
    )


def embed(report):
    lines = []
    for days in WINDOWS:
        lines += window_lines(days, report["windows"][days]) + [""]
    lines.append(acceptance_line(report["windows"][WINDOWS[-1]]["acceptance"]))
    return dict(
        allowed_mentions=dict(parse=[]),
        embeds=[
            dict(
                title="WEEKLY DIGEST · delivered alerts",
                description="\n".join(lines),
                color=0x4CC9A4,
                footer=dict(
                    text="Public prices, assumed costs. Net R is an estimate, not fills; not a validation."
                ),
            )
        ],
    )


async def send(notifier, now=None):
    """Send this ISO week's digest once. Never raises into the caller."""
    settings, store = notifier.settings, notifier.store
    if not settings.weekly_digest:
        return "disabled"
    secret = settings.monitoring_webhook.get_secret_value()
    if not secret:
        return "dry-run"
    now = now or now_ms()
    if not due(now, settings.weekly_digest_weekday_utc, settings.daily_status_hour_utc):
        return "not-due"
    key = week_key(now)
    try:
        if store.db.execute("SELECT 1 FROM outbox WHERE key=?", (key,)).fetchone():
            return "already-attempted"
        report = await asyncio.to_thread(summary, store.root, now)
        status = await notifier.deliver(key, None, embed(report), secret)
        note_success(store, ERROR_KEY, now)
        return status
    except Exception as exc:  # A digest failure must never stop scanning or alerts.
        note_failure(store, ERROR_KEY, exc, now)
        return "error:" + type(exc).__name__


async def loop(runtime):
    """Checks every five minutes; the outbox key makes it once per ISO week."""
    started = time.monotonic()
    while True:
        if time.monotonic() - started >= 180:
            await send(runtime.notifier)
        await asyncio.sleep(300)
