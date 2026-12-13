"""One message a week to the monitoring channel: what became of the alerts that were sent.

Counts come from the scorecard, which reads only setups whose initial alert has a
sent Discord receipt. Prices are public, costs are assumed and nothing here is a
fill or a validation; the message says which rules the acceptance test has
accepted, as recorded in the shipped acceptance report.
"""

import asyncio
import json
import math
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path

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

    return dict(
        at_ms=now,
        windows={days: read_only(root, now - days * DAY) for days in WINDOWS},
        ticks=tick_progress(root),
        tick_digest=tick_digest_status(root),
    )


def stored(root, key):
    """One value the maintenance process stored, or None; never raises."""
    try:
        db = sqlite3.connect((Path(root) / "research.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
        try:
            row = db.execute("SELECT payload FROM kv WHERE key=?", (key,)).fetchone()
        finally:
            db.close()
        return json.loads(row[0]) if row else None
    except Exception:
        return None


def tick_progress(root):
    """The maintenance process's stored tick dataset progress, or None; never raises."""
    from .capacity import TICK_PROGRESS_KEY

    return stored(root, TICK_PROGRESS_KEY)


def tick_digest_status(root):
    """The maintenance process's stored tick digest status, or None; never raises."""
    from .capacity import TICK_DIGEST_KEY

    return stored(root, TICK_DIGEST_KEY)


def count(value):
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


def integrity_line(digest, progress):
    """Recorded data that failed its hash, or None when nothing did or nothing is known."""
    segments = count((digest or {}).get("checksum_mismatch_total") if isinstance(digest, dict) else None)
    parts = count((progress or {}).get("parts_checksum_mismatch") if isinstance(progress, dict) else None)
    found = []
    if segments:
        found.append(
            "1 recorded segment failed the checksum and was left as a gap"
            if segments == 1
            else f"{segments:,} recorded segments failed the checksum and were left as gaps"
        )
    if parts:
        found.append(f"{parts:,} dataset {'part' if parts == 1 else 'parts'} failed the recorded hash")
    return "Tick data integrity: " + "; ".join(found) + "." if found else None


def tick_line(progress):
    """One line toward the tick rules' fixed re-run point; None when nothing has been measured."""
    from .tick_progress import RERUN_DAYS, RERUN_SYMBOL_HOURS

    if not isinstance(progress, dict):
        return None
    hours, days, state = progress.get("symbol_hours"), progress.get("days"), progress.get("state")
    number = (int, float)
    if not isinstance(hours, number) or isinstance(hours, bool) or not math.isfinite(hours) or hours < 0:
        return None
    if not isinstance(days, int) or isinstance(days, bool) or days < 0:
        return None
    if state == "MEASURED":
        note = ""
    elif state == "MEASURING":
        pending = progress.get("parts_pending")
        if not isinstance(pending, int) or isinstance(pending, bool) or pending < 1:
            return None
        note = f" (so far; {pending} {'part' if pending == 1 else 'parts'} still to read)"
    elif state == "ERROR":
        measured = progress.get("at_ms")
        if not isinstance(measured, int) or isinstance(measured, bool) or measured <= 0:
            return None
        note = f" (measurement failed; figures from {utc(measured):%Y-%m-%d} UTC)"
    else:
        return None
    return (
        f"Tick dataset: {floor_tenth(hours):,.1f} of {RERUN_SYMBOL_HOURS:,} symbol-hours, "
        f"{days} of {RERUN_DAYS} UTC days{note} (the tick rules' fixed re-run point)."
    )


def floor_tenth(value):
    """Rounded down to 0.1, so a figure just short of a target never displays as reaching it."""
    return math.floor(round(value * 10, 6)) / 10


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


def outcome_grade_lines(days, card):
    """Delivered results by the outcome grade each alert stored when it was sent.

    A better grade is meant to show a better average. The line only reports what
    happened, so the reader can see whether that order holds; nothing is recomputed.
    """
    grades = card.get("by_outcome_grade") or {}
    parts = []
    for grade, row in grades.items():
        count = row["net_r_estimated"]
        result = f"{r(row['net_r_estimate_average'])} average over {count}" if count else "no estimate"
        parts.append(f"{grade}: {row['delivered']} delivered, {result}")
    if not parts:
        return []
    return [
        f"By outcome grade, last {days} days: " + " · ".join(parts) + ".",
        "A better grade should show a better average; small counts can break the order.",
    ]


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
    graded = outcome_grade_lines(WINDOWS[-1], report["windows"][WINDOWS[-1]])
    if graded:
        lines += graded + [""]
    lines.append(acceptance_line(report["windows"][WINDOWS[-1]]["acceptance"]))
    ticks = tick_line(report.get("ticks"))
    if ticks:
        lines += ["", ticks]
    integrity = integrity_line(report.get("tick_digest"), report.get("ticks"))
    if integrity:
        lines += [integrity] if ticks else ["", integrity]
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
