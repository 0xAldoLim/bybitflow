import asyncio
import contextvars
import json
import logging
import math
import sqlite3
from datetime import datetime, timezone
from urllib.parse import urlparse

import httpx

from .discord_health import record_transport
from .storage import now_ms

INITIAL_REQUEST_TIMEOUT = 15
# Discord answered 429: it accepted nothing, so the initial may be sent again later.
RATE_LIMITED = "blocked:rate-limited"
SUPPRESSED = "duplicate-plan-suppressed"
FINAL_COMMIT_ATTEMPTS = 5
# Pause between consecutive card edits and follow-up posts within one worker pass. Discord
# allows about 5 webhook requests per 2 s, and a 429 on a follow-up is final.
FOLLOWUP_SPACING_SECONDS = 0.5
# Requests made so far in the current terminal/follow-up pass; None outside a pass, so
# initials and other tasks are never paced.
PASS_REQUESTS = contextvars.ContextVar("bybitflow_followup_pass", default=None)
# Exception types already logged by the outcome grade check: one warning each per process.
GRADE_ERRORS_LOGGED = set()
log = logging.getLogger(__name__)
# Delivered, entered setups inside their time-exit window (?1 current webhook id, ?2 now,
# ?3 window ms). The state predicate matches the partial index signals_active_lifecycle,
# so only active setups are visited. Setups that can never qualify (LEGACY or a missing
# horizon, TP1 touched) are left out so they do not take a place in the limit.
TIME_EXIT_WARNING_SQL = (
    "SELECT s.payload FROM signals s WHERE s.state NOT IN ('INVALIDATED','EXPIRED','RESOLVED') "
    "AND s.state='ALERTED' "
    "AND json_extract(s.payload,'$.holding_deadline_ms')>?2 "
    "AND json_extract(s.payload,'$.holding_deadline_ms')<=?2+?3 "
    "AND json_extract(s.payload,'$.evidence.observed_entry_ms') IS NOT NULL "
    "AND json_extract(s.payload,'$.evidence.tp1_touch_ms') IS NULL "
    "AND coalesce(json_extract(s.payload,'$.horizon_profile'),'LEGACY')!='LEGACY' "
    "AND EXISTS (SELECT 1 FROM outbox o WHERE o.signal_id=s.id AND o.status='sent' "
    "AND o.message_id IS NOT NULL AND o.key LIKE '%:initial') "
    "AND NOT EXISTS (SELECT 1 FROM outbox f WHERE f.signal_id=s.id AND (f.key LIKE '%:time-exit-soon' "
    "OR f.key LIKE '%:result' OR f.key LIKE '%:price-result')) "
    "AND coalesce("
    "(SELECT json_extract(k.payload,'$.webhook_id') FROM kv k "
    "WHERE k.key='discord_initial_delivery:research:'||s.id),"
    "(SELECT json_extract(k.payload,'$.webhook_id') FROM kv k "
    "WHERE k.key='discord_initial_delivery:validated:'||s.id),"
    "(SELECT json_extract(k.payload,'$') FROM kv k WHERE k.key='discord_initial_webhook_id:'||s.id),"
    "?1)=?1 "
    "ORDER BY json_extract(s.payload,'$.holding_deadline_ms'),s.id LIMIT 20"
)


def worker_pass():
    """Start a pacing scope unless one is already open. Returns a token to reset, or None."""
    return PASS_REQUESTS.set([0]) if PASS_REQUESTS.get() is None else None


def end_worker_pass(token):
    if token is not None:
        PASS_REQUESTS.reset(token)


async def pace():
    """Before an HTTP request in a worker pass: wait only if one already went out."""
    sent = PASS_REQUESTS.get()
    if sent is None:
        return
    if sent[0]:
        await asyncio.sleep(FOLLOWUP_SPACING_SECONDS)
    sent[0] += 1


def retry_after_seconds(response):
    """Discord's requested wait (the larger of header and body), capped; never waited for in-line."""
    values = [response.headers.get("Retry-After")]
    try:
        body = response.json()
        if isinstance(body, dict):
            values.append(body.get("retry_after"))
    except ValueError:
        pass
    delays = [1.0]
    for value in values:
        try:
            seconds = float(value)
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(seconds) and seconds > 0:
            delays.append(seconds)
    return min(3600.0, max(delays))


def iso(ms):

    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


def price_result(signal):
    """Classify an evidenced price result, never an account fill or ambiguous bar."""
    event = signal.evidence.get("terminal_event") or {}
    if event.get("ambiguous") or event.get("method") not in {"LIVE_EXECUTED_TRADE", "CLOSED_1M_OHLC"}:
        return None
    outcome = signal.evidence.get("primary_outcome")
    if outcome == "TARGET" and signal.state == "RESOLVED":
        return "TARGET"
    if outcome == "STOP" and signal.state == "INVALIDATED":
        return "STOP"
    return None


# Delivery results for a confirmed new setup that mean it was not posted, by daily-status
# reason. "dry-run" (no webhook), "uncertain" (possibly visible) and "already-attempted"
# are not holds.
NOT_SENT = {
    "blocked:REDUNDANT_OPPORTUNITY": "REDUNDANT_OPPORTUNITY",
    "shadow-only horizon": "SHADOW_ONLY_HORIZON",
    "disabled": "RESEARCH_ALERTS_OFF",
    "blocked: no validated deployment model": "NO_VALIDATED_MODEL",
    "cooldown": "SYMBOL_COOLDOWN",
    "terminal-setup": "ENDED_BEFORE_SEND",
    "blocked:no-active-setup": "ENDED_BEFORE_SEND",
    "blocked:entry-window-expired": "ENTRY_WINDOW_EXPIRED",
    "blocked:entry-window-too-short": "ENTRY_WINDOW_TOO_SHORT",
    "blocked:opposing-visible-active-setup": "OPPOSING_VISIBLE_SETUP",
    "macro-paused": "MACRO_PAUSED",
    RATE_LIMITED: "DISCORD_RATE_LIMITED",
    "rejected": "DISCORD_REJECTED",
    SUPPRESSED: "DUPLICATE_PLAN_SUPPRESSED",
}


def not_sent_reason(status):
    """Daily-status reason for an initial that was not posted, or None if it is not a hold."""
    from .daily_status import REASONS

    if status in NOT_SENT:
        return NOT_SENT[status]
    if not status.startswith("blocked:"):
        return None
    code = status.removeprefix("blocked:")
    # The remaining blocks come from the last-mile v2.2 live check before dispatch.
    return code if code in REASONS else "LIVE_CHECK_FAILED"


def deadline_observed(signal):
    """True only when the stored record shows neither the stop nor TP1 was reached by the deadline.

    That needs a deadline price (lifecycle stores ``expiry_mark`` only with fresh, gap-free
    monitoring), a horizon whose lifecycle resolves on TP1 (not LEGACY), and no recorded TP1
    touch. Missing evidence never reads as an outcome.
    """
    e = signal.evidence
    return bool(
        isinstance(e.get("expiry_mark"), dict)
        and e["expiry_mark"].get("mark_price") is not None
        and signal.horizon_profile != "LEGACY"
        and e.get("tp1_touch_ms") is None
    )


def time_exit_text(signal):
    if deadline_observed(signal):
        return "Time exit: the holding period ended with neither the stop nor TP1 reached, so the plan ended."
    return (
        "Time exit: the holding period ended and the plan ends here. Whether the stop or TP1 was "
        "reached while price was not observed is unknown."
    )


def embed(signal, dashboard_url, risk_usd=0):

    s = signal

    terminal = s.state in {"INVALIDATED", "EXPIRED", "RESOLVED"}
    monitoring_event = s.coverage.get("monitoring_event")
    tracking_end = s.state == "EXPIRED" and s.coverage.get("tracking_end")
    # An entered setup that reached its holding deadline ended at the plan's time exit.
    time_exit = bool(tracking_end and s.evidence.get("observed_entry_ms") is not None)
    expiry_mark = s.evidence.get("expiry_mark") if tracking_end else None
    if terminal and monitoring_event in {"paused", "resumed"}:
        monitoring_event = None
    monitoring_update = monitoring_event in {"paused", "resumed", "ended"}
    if not terminal and not monitoring_update:
        from .quality_v22 import enabled

        if enabled(s):
            from .setup_presentation import embed as setup_embed

            return setup_embed(s, dashboard_url, risk_usd)
    from .setup_presentation import outcome_line

    status = {
        "CONFIRMED": "NEW SETUP",
        "ALERTED": "ACTIVE",
        "EXPIRED": "ENTRY EXPIRED",
        "INVALIDATED": "SETUP WITHDRAWN",
        "RESOLVED": "CLOSED",
    }.get(s.state, s.state)
    result = price_result(s)
    if result:
        status = "TP1 REACHED" if result == "TARGET" else "STOP REACHED"
    ended = "TIME EXIT" if time_exit else "TRACKING ENDED"
    if tracking_end:
        status = ended

    if monitoring_update:
        status = {"paused": "MONITORING PAUSED", "resumed": "MONITORING RESUMED", "ended": ended}[
            monitoring_event
        ]

    fields = []

    def field(name, value, inline=False):

        fields.append(dict(name=name, value=str(value)[:850], inline=inline))

    if monitoring_update:
        field(
            "Update",
            {
                "paused": "Live data interrupted. Monitoring is paused; this is not a stop-loss hit or setup invalidation. Do not open a new entry while data is unavailable.",
                "resumed": "Historical catch-up is complete and live data is fresh. Monitoring resumed.",
                "ended": (time_exit_text(s) if time_exit else "The tracking period has ended.")
                + (
                    " Any price result below is an estimate, not an account fill."
                    if expiry_mark
                    else " This does not establish a profit, loss, or account fill."
                ),
            }[monitoring_event],
        )

        field("Original plan", f"Entry {s.entry:g} · SL {s.stop:g} · TP1 {s.tp1:g} · TP2 {s.tp2:g}")

    elif terminal:
        reason = (
            s.invalidation
            if s.state == "INVALIDATED"
            else (
                time_exit_text(s)
                if time_exit
                else "The tracking period has ended."
                if tracking_end
                else "The entry window has ended."
                if s.state == "EXPIRED"
                else "Tracking has ended; see the recorded outcome."
            )
        )

        if s.state == "INVALIDATED" and s.coverage.get("reasons"):
            reason += " · " + "; ".join(s.coverage["reasons"])

        terminal_reason = s.coverage.get("terminal_reason", reason)
        if terminal_reason == "TRADINGVIEW_SUBSYSTEM_RETIRED":
            terminal_reason = "TradingView subsystem retired"
        if result:
            event = s.evidence["terminal_event"]
            level = s.tp1 if result == "TARGET" else s.stop
            terminal_reason = f"{'First target' if result == 'TARGET' else 'Planned stop'} {level:g} reached on {s.source.capitalize()}."
            at = event.get("effective_ms")
            if at is not None:
                terminal_reason += f"\nObserved <t:{at // 1000}:F>"
            if event["method"] == "CLOSED_1M_OHLC":
                terminal_reason += "\nRecovered from closed 1-minute candles; time is a candle-end bound."
            distance = abs(s.entry - s.stop)
            if distance > 0 and s.evidence.get("observed_entry_ms") is not None:
                move = (1 if s.direction == "LONG" else -1) * (level - s.entry)
                field(
                    "Planned price result",
                    f"{100 * move / s.entry:+.2f}% · {move / distance:+.2f}R gross, before fees",
                )
            terminal_reason += "\nPrice-path result only; account fills and realized profit are not verified."
        field("Update", terminal_reason)

        field("Original plan", f"Entry {s.entry:g} · SL {s.stop:g} · TP1 {s.tp1:g} · TP2 {s.tp2:g}")

    else:
        field("Entry", f"{s.entry:g}\nZone {s.zone[0]:g}–{s.zone[1]:g}", True)

        field("Stop loss", f"{s.stop:g}", True)

        from .setup_presentation import reach_line

        targets = f"TP1 {s.tp1:g}\nTP2 {s.tp2:g}"
        reach = reach_line(s)
        if reach:
            targets += "\n" + reach
        field("Targets", targets, True)

        deadline = min(s.expires_ms, s.trigger_expires_ms or s.expires_ms)

        timing = f"Entry valid until <t:{deadline // 1000}:t> · expires <t:{deadline // 1000}:R>"

        if s.holding_deadline_ms:
            timing += (
                f"\nTime exit <t:{s.holding_deadline_ms // 1000}:F> (local time): "
                "the plan ends there if neither the stop nor TP1 is reached"
            )

        field("Timing", timing)

        flow = s.evidence.get("flow", {})

        summary = s.family.replace("_", " ").capitalize()

        if s.source == "tradingview":
            summary += " · chart-volume confirmation (not executed order flow)"

        elif flow.get("available"):
            seconds = s.evidence.get("execution_window_ms", 900_000) // 1000

            delta = flow.get("delta_pct")

            summary += f" · {seconds}s executed-flow confirmation"

            if delta is not None:
                summary += f" · delta {delta:+.1f}%"

        if s.risk.get("net_rr") is not None:
            summary += f"\nNet reward:risk {s.risk['net_rr']:.2f}R to TP1"

        from .setup_presentation import risk_lines

        summary += "".join("\n" + line for line in risk_lines(s, risk_usd))

        field("Setup", summary)
        v2 = s.evidence.get("v2", {})
        if v2.get("score_profile") == "bybitflow-v2-evidence-1":
            field(
                "Evidence · v2",
                "\n".join(
                    (
                        f"Location {v2['location']['score']:.0f} · Mechanism {v2['mechanism']['score']:.0f} · Offer {v2['trade_offer']['score']:.0f}",
                        v2["mechanism"]["explanation"],
                        v2["trade_offer"]["explanation"],
                        f"Confidence cap {v2['evidence_confidence']:.0f}/100 · quality is not win probability",
                    )
                ),
            )
        ml = s.evidence.get("ml", {})
        if ml.get("track") == "bootstrap":
            field(
                "ML Research",
                f"Bootstrap score {ml['research_score']:g}/100\nOHLC-proxy historical challenger\nProduction authority: none",
            )
        elif ml.get("track") == "monitored":
            field(
                "ML Research",
                f"Monitored setup score {ml['research_score']:g}/100\nRecovered price-path research\nHypothetical fills · advisory only",
            )

        alignment = s.evidence.get("market_alignment", {})
        if alignment.get("alignment") == "IDIOSYNCRATIC_DIVERGENCE":
            prior = alignment.get("htf_factor_direction", "uncertain").lower()
            timeframe = alignment.get("timeframe", s.context_timeframe)
            field(
                "Market context",
                f"BTC {timeframe}M: {prior} · {s.direction} against market trend\n"
                "Override: idiosyncratic divergence",
            )
            reasons = [
                "beta-adjusted relative move",
                "trusted persistent executed flow",
                "price response",
                "acceptance beyond structure or value",
            ]
            if alignment.get("cross_venue_support"):
                reasons.append("trusted cross-venue support")
            field("Why override passed", " · ".join(reasons))
        local_quality = s.evidence.get("flow_quality", {})
        if local_quality.get("flow_trust_score") is not None and local_quality["flow_trust_score"] < 0.6:
            if s.evidence.get("flow_confirmation_mode") == "CROSS_VENUE_SUBSTITUTION":
                field(
                    "Flow quality",
                    "MIXED LOCAL / CONFIRMED CROSS-VENUE · local printed volume was de-emphasized; independent trusted venue flow confirmed the setup",
                )
            else:
                detail = (
                    "repetitive two-sided prints had weak price or book response"
                    if local_quality.get("flow_quality_state") == "REPETITIVE_TWO_SIDED_CHURN"
                    else "local printed volume did not provide trusted directional evidence"
                )
                field("Flow quality", "LOW · " + detail)

        if s.horizon_profile != "LEGACY":
            a, f, d, market, execution = (
                s.evidence.get(k, {})
                for k in ("auction", "flow", "derivatives", "market_factor", "execution")
            )

            def number(value, precision=2):

                return f"{value:.{precision}f}" if isinstance(value, (float, int)) else "unavailable"

            field(
                "Context",
                f"{s.entry_session or 'OFF_SESSION'} · {a.get('state', 'UNCLEAR')}\n"
                f"Flow Δ {number(f.get('delta_pct'))}% · CVD {number(f.get('cvd'))} · OBI {number(s.evidence.get('book', {}).get('obi_persistence'))}\n"
                f"OI {number(d.get('oi_change_pct'))}% · funding {number(d.get('funding_rate'), 5)}\n"
                f"BTC β {number(market.get('beta_to_btc'))} · residual {number(market.get('residual_return'), 5)}\n"
                f"Spread {number(s.evidence.get('book', {}).get('spread_bps'))} bps · stop/noise {number(execution.get('stop_noise_ratio'))}",
            )

            validated = s.validation_status == "validated" and s.calibrated_probability is not None

            field(
                "Model",
                f"P {s.calibrated_probability:.1%} · expected {number(s.expected_net_r)}R"
                if validated
                else "Collecting model validation evidence",
            )
            insights = []
            feature_states = s.evidence.get("v8_gate", {}).get("feature_states", {})
            for name, label in (
                ("spot_perp", "Spot/perp"),
                ("ofi", "OFI"),
                ("breadth", "Breadth"),
                ("anchored", "AVWAP"),
            ):
                row = feature_states.get(name, {})
                if row.get("gate_ready") and row.get("state") == "SUPPORT":
                    insights.append(label + ": " + row["reason"].replace("_", " ").lower())
            if insights:
                title = (
                    "V8 CONTEXT"
                    if alignment.get("alignment") == "IDIOSYNCRATIC_DIVERGENCE"
                    else "V8 CONFIRMATION"
                )
                field(title, "\n".join(insights[:4]))
            priority = s.evidence.get("opportunity_priority", {})
            if priority.get("rank_of", 0) > 1:
                field(
                    "Opportunity · informational",
                    f"#{priority['rank']} of {priority['rank_of']} · {priority['cluster_id'].replace('_', ' ')}",
                )

    if tracking_end:
        at_end = "At time exit" if time_exit else "At tracking end"
        if expiry_mark:
            method = (
                "last original-exchange trade"
                if expiry_mark["method"] == "LIVE_EXECUTED_TRADE"
                else "original-exchange closed 1-minute candle"
            )
            net_r = expiry_mark.get("estimated_net_r")
            if net_r is None:
                outcome = f"Directional move {expiry_mark['gross_pct']:+.2f}% · costs unavailable; profit unconfirmed"
            else:
                outcome = (
                    f"Estimated {'profit' if net_r > 0 else 'loss' if net_r < 0 else 'flat'} "
                    f"{net_r:+.2f}R ({expiry_mark['estimated_net_pct']:+.2f}%) after assumed costs"
                )
            field(
                at_end,
                f"Entry {s.entry:g} → observed {expiry_mark['mark_price']:g} · {outcome}\n"
                f"{method}; no account exit or fill verified. Record your actual close in the paper journal.",
            )
        else:
            field(
                at_end,
                "No reliable price near the deadline or entry-zone evidence was available; profit or loss is unknown.",
            )

    if monitoring_event in {"paused", "resumed"}:
        color = 0x8B949E
    elif s.state == "INVALIDATED":
        color = 0xD9534F
    elif s.state == "EXPIRED" or monitoring_event == "ended":
        color = 0xE6A23C
    elif s.state == "RESOLVED":
        color = 0x4CC9A4
    else:
        color = 0x4CC9A4 if s.direction == "LONG" else 0xEF7F86

    return {
        "allowed_mentions": {"parse": []},
        "embeds": [
            {
                "title": f"{status} · {s.symbol} {s.direction}",
                "description": (
                    f"**{s.horizon_profile} · {s.expected_hold_min / 60:g}–{s.expected_hold_max / 60:g} hours**"
                    if s.horizon_profile != "LEGACY"
                    else "**INTRADAY · up to 4 hours**"
                )
                + f"\n{s.raw_tier} · {s.quality:.1f}/100 quality · {s.source.capitalize()}"
                + (
                    "\nUpdate only · no new entry"
                    if terminal or monitoring_update
                    else "\n" + outcome_line(s)
                ),
                "url": f"{dashboard_url.rstrip('/')}/#signal/{s.id}",
                "color": color,
                "timestamp": iso(now_ms() if terminal or monitoring_update else s.created_ms),
                "fields": fields,
                "footer": {"text": f"{s.id}"},
            }
        ],
    }


def related_embed(signal, primary, relation, dashboard_url, cluster_id, risk_usd=0):
    """One setup-card layout; relationship changes presentation, never either plan."""

    category = {
        "CONFIRMING_HORIZON": "Setup confirmation",
        "STRONGER_REPLACEMENT": "Stronger setup",
        "CONFLICTING_HORIZON": "Conflicting horizon",
    }[relation]

    payload = embed(signal, dashboard_url, risk_usd)

    card = payload["embeds"][0]

    card["title"] = f"NEW SETUP [{category}] · {signal.symbol} {signal.direction}"

    card["description"] += f"\n[Updated information] {signal.family.replace('_', ' ')} · {signal.state}"

    deadline = min(primary.expires_ms, primary.trigger_expires_ms or primary.expires_ms)

    old_plan = (
        f"**{primary.symbol} {primary.direction} · {primary.horizon_profile}**\n"
        f"{primary.family.replace('_', ' ')} · {primary.raw_tier} · {primary.quality:.1f}/100 · {primary.state}\n"
        f"Entry {primary.entry:g} · zone {primary.zone[0]:g}–{primary.zone[1]:g}\n"
        f"SL {primary.stop:g} · TP1 {primary.tp1:g} · TP2 {primary.tp2:g}\n"
        f"Original entry deadline <t:{deadline // 1000}:t> · ID {primary.id}"
    )

    relationship_note = {
        "CONFIRMING_HORIZON": "The new setup supports the same direction with its own horizon and plan. It is not an instruction to double exposure.",
        "STRONGER_REPLACEMENT": "The new setup has a higher quality score. The earlier plan is not replaced or cancelled.",
        "CONFLICTING_HORIZON": "The plans point in opposite directions during overlapping tracking periods. Compare their horizons and entry conditions before choosing an entry.",
    }[relation]

    card["fields"].insert(
        0, dict(name="Relationship [" + category + "]", value=relationship_note, inline=False)
    )

    card["fields"].append(dict(name="Previous setup [at publication]", value=old_plan, inline=False))

    card["fields"].append(
        dict(
            name="Monitoring",
            value="Both setups retain their original stops, targets and deadlines and are separately monitored until terminal. The previous status is a snapshot at publication; check each original card for its current result. This is not an instruction to close or reverse an existing position.",
            inline=False,
        )
    )

    card["footer"]["text"] = f"New setup {signal.id} · {cluster_id}"

    return payload


def followup(signal, dashboard_url, title, description, fields, color):
    """A short notifying follow-up for a delivered setup. Never pings."""
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [
            {
                "title": f"{title} · {signal.symbol} {signal.direction}",
                "description": description,
                "url": f"{dashboard_url.rstrip('/')}/#signal/{signal.id}",
                "color": color,
                "timestamp": iso(now_ms()),
                "fields": [dict(name=n, value=str(v)[:850], inline=False) for n, v in fields],
                "footer": {"text": f"{signal.id} · Update only · no account position or fill is assumed"},
            }
        ],
    }


def plan_line(s):
    return f"Entry {s.entry:g} · zone {s.zone[0]:g}–{s.zone[1]:g}\nStop {s.stop:g} · TP1 {s.tp1:g}"


def entry_message(signal, dashboard_url):
    s, e = signal, signal.evidence
    price = e.get("observed_entry_price")
    printed = f"printed at {price:g}" if isinstance(price, (int, float)) else "printed"
    deadline = min(s.expires_ms, s.trigger_expires_ms or s.expires_ms)
    return followup(
        s,
        dashboard_url,
        "ENTRY ZONE REACHED",
        f"Price reached the entry zone: a public trade {printed} inside it on {s.source.capitalize()} "
        f"at <t:{e['observed_entry_ms'] // 1000}:T>. This is a public trade print, not a fill.",
        [("Plan", plan_line(s)), ("Entry window", f"Entry valid until <t:{deadline // 1000}:t>")],
        0x4CC9A4 if s.direction == "LONG" else 0xEF7F86,
    )


def time_exit_warning_mark(signal, now, window_ms, stale_ms):
    """The last observed price against the plan, when a time-exit reminder is due; else None.

    Due only for an entered, actively and freshly monitored, non-LEGACY ALERTED setup with
    neither the stop nor TP1 reached, inside the window before its holding deadline, whose
    holding period after entry is at least twice the window. The price must be recent by
    the expiry-mark staleness rule; missing or stale evidence gives None, never a price.
    """
    from .lifecycle import expiry_mark

    s, e, c = signal, signal.evidence, signal.coverage
    deadline, entered, monitored = s.holding_deadline_ms, e.get("observed_entry_ms"), c.get("last_monitor_ms")
    if (
        window_ms <= 0
        or s.state != "ALERTED"
        or s.horizon_profile == "LEGACY"
        or deadline is None
        or entered is None
        or e.get("tp1_touch_ms") is not None
        or not deadline - window_ms <= now < deadline
        or deadline - entered < 2 * window_ms
        or c.get("monitoring") != "active"
        or c.get("monitor_status") != "MONITOR_READY"
        or not isinstance(monitored, int)
        or not 0 <= now - monitored <= stale_ms
    ):
        return None
    return expiry_mark(
        s,
        e.get("latest_observed_price"),
        c.get("monitor_cursor_event_ms"),
        now,
        stale_ms,
        "LIVE_EXECUTED_TRADE",
    )


def time_exit_warning_message(signal, dashboard_url, mark):
    s = signal
    deadline = s.holding_deadline_ms // 1000
    text = (
        f"The plan's time exit is at <t:{deadline}:t> (<t:{deadline}:R>). Neither the stop nor TP1 has been "
        f"reached so far.\nLast observed public price {mark['mark_price']:g} against the planned entry "
        f"{s.entry:g}: {mark['gross_r']:+.2f}R ({mark['gross_pct']:+.2f}%) gross"
    )
    if mark.get("estimated_net_r") is not None:
        text += f", estimated {mark['estimated_net_r']:+.2f}R ({mark['estimated_net_pct']:+.2f}%) after assumed costs."
    else:
        text += "; costs unavailable."
    text += " An estimate from public prices, not an account result."
    return followup(s, dashboard_url, "TIME EXIT SOON", text, [("Plan", plan_line(s))], 0xE6A23C)


def result_message(signal, dashboard_url):
    """Every terminal ending without a clean target or stop price result."""
    s = signal
    entered = s.evidence.get("observed_entry_ms") is not None
    reason = str(s.coverage.get("terminal_reason") or s.invalidation or "").rstrip(".")
    if reason.replace("_", "").isupper():
        reason = reason.replace("_", " ").capitalize()
    reason = reason or "No reason recorded"
    if s.state == "EXPIRED" and not entered:
        title, color = "ENTRY NOT REACHED", 0xE6A23C
        text = "The entry window ended without a public trade in the entry zone. The entry was never reached."
    elif s.state == "EXPIRED":
        title, color = "TIME EXIT", 0xE6A23C
        text = (
            "The holding period ended after price reached the entry zone, with neither the stop nor TP1 "
            "reached. The plan ends at the price at this time exit."
            if deadline_observed(s)
            else "The holding period ended after price reached the entry zone, and the plan ends here. "
            "Whether the stop or TP1 was reached while price was not observed is unknown."
        )
        mark = s.evidence.get("expiry_mark")
        if mark and mark.get("estimated_net_r") is not None:
            text += (
                f"\nEstimated {mark['estimated_net_r']:+.2f}R ({mark['estimated_net_pct']:+.2f}%) at the last "
                f"observed price {mark['mark_price']:g}. An estimate from public prices after assumed costs, "
                "not an account result."
            )
        elif mark:
            text += (
                f"\nPrice moved {mark['gross_pct']:+.2f}% from entry to the last observed price "
                f"{mark['mark_price']:g}; costs unavailable. An estimate from public prices, not an account result."
            )
        else:
            text += "\nNo reliable price near the deadline was available; the result is unknown."
    elif not entered and (
        s.coverage.get("terminal_reason") == "PLANNED_STOP_CROSSED"
        or s.evidence.get("primary_outcome") == "STOP"
    ):
        # A stop crossing without a clean price result (for example recovered from
        # candles). Not a withdrawal: say what was observed and nothing more.
        title, color = "SETUP CLOSED", 0x8B949E
        text = "The planned stop was crossed before price reached the entry zone; no entry was observed."
    elif s.state == "INVALIDATED" and not entered:
        title, color = "SETUP WITHDRAWN", 0x8B949E
        text = f"Withdrawn before price reached the entry zone: {reason}. The entry was never reached, so this is not a loss."
    elif not entered:
        title, color = "SETUP CLOSED", 0x8B949E
        text = f"Tracking ended before price reached the entry zone: {reason}. The entry was never reached."
    else:
        title, color = "SETUP CLOSED", 0x8B949E
        text = (
            f"Tracking ended after price reached the entry zone: {reason}. The public price path gave no clean "
            "target or stop result; profit or loss is not established."
        )
    return followup(s, dashboard_url, "RESULT · " + title, text, [("Original plan", plan_line(s))], color)


class Notifier:
    def __init__(self, settings, store, transport=None):

        self.settings, self.store, self.transport = settings, store, transport
        self.prepare_initial = self.finalize_initial = self.guard_initial = None

    def was_initially_delivered(self, signal_id, channel):
        row = self.store.db.execute(
            "SELECT status,message_id FROM outbox WHERE key=? AND signal_id=?",
            (f"{channel}:{signal_id}:initial", signal_id),
        ).fetchone()
        delivery = self.store.get(f"discord_initial_delivery:{channel}:{signal_id}", {})
        webhook_id = delivery.get("webhook_id") or self.store.get(f"discord_initial_webhook_id:{signal_id}")
        current_path = urlparse(self.settings.research_webhook.get_secret_value()).path.split("/")
        current_webhook_id = current_path[3] if len(current_path) > 3 else None
        # A successful initial in a retired destination does not make a setup
        # visible in the currently configured signals channel.
        destination_matches = not webhook_id or webhook_id == current_webhook_id
        visible = bool(row and row[0] == "sent" and row[1] and destination_matches)
        self.store.put(
            f"discord_visibility:{channel}:{signal_id}",
            dict(
                user_visible_initial=visible,
                initial_delivery_status=row[0] if row else "never-attempted",
                initial_message_id=row[1] if row else None,
                initial_channel=channel,
                initial_webhook_id=webhook_id,
                initial_discord_channel_id=delivery.get("channel_id"),
            ),
        )
        return visible

    def note_block(self, signal, code):
        from .daily_status import note_block

        note_block(self.store, signal, code)

    def meets_min_tier(self, signal):
        from .scorecard import TIERS

        minimum = getattr(self.settings, "min_alert_tier", "F")
        tier = signal.raw_tier
        if getattr(self.settings, "grade_source", "setup_score") == "outcome":
            tier = (signal.evidence.get("outcome_grade") or {}).get("grade")
        tier = tier if tier in TIERS else "F"
        return TIERS.index(tier) <= TIERS.index(minimum)

    def grade_block(self, signal):
        """The reason a setup below the minimum grade is held back.

        COST_ABOVE_RISK_LIMIT when the Setup Score cost ceiling alone took the grade below
        the minimum; otherwise BELOW_MIN_ALERT_TIER.
        """
        ceiling = signal.evidence.get("cost_ceiling") or {}
        if (
            ceiling.get("state") == "APPLIED"
            and ceiling.get("score_lowered")
            and not signal.gates
            and getattr(self.settings, "grade_source", "setup_score") != "outcome"
        ):
            from .scoring import tier

            uncapped = signal.model_copy(update=dict(raw_tier=tier(ceiling["score_before_ceiling"])))
            if self.meets_min_tier(uncapped):
                return "COST_ABOVE_RISK_LIMIT"
        return "BELOW_MIN_ALERT_TIER"

    def outcome_grade_required(self):
        """True when FLOW_MIN_OUTCOME_GRADE asks for more than grade F."""
        return getattr(self.settings, "min_outcome_grade", "F") != "F"

    @staticmethod
    def compute_grade(signal):
        """The outcome grade from the model file (cached on its mtime). Fails closed as F.

        A model that raises gives grade F with the basis OUTCOME_GRADE_ERROR, so the
        failure is never reported as a measured grade. Logged once per exception type.
        """
        from .acceptance import outcome_grade

        try:
            return outcome_grade(signal)
        except Exception as exc:
            error = type(exc).__name__
            if error not in GRADE_ERRORS_LOGGED:
                GRADE_ERRORS_LOGGED.add(error)
                log.warning("outcome grade could not be computed (%s); the setup is held", error)
            return dict(
                grade="F", basis="OUTCOME_GRADE_ERROR", error_type=error, expected_r=None, lower_r=None
            )

    def outcome_grade_for(self, signal):
        """The grade recorded by attach_proof and the outcome grade source.

        With FLOW_MIN_OUTCOME_GRADE=F this is the model call exactly as before; an error
        still propagates. With the requirement on, a failure is recorded as an error grade
        and the setup is held.
        """
        if self.outcome_grade_required():
            return self.compute_grade(signal)
        from .acceptance import outcome_grade

        return outcome_grade(signal)

    @classmethod
    def measured_grade(cls, signal):
        """The setup's outcome grade: the one stored on it, else computed now."""
        stored = signal.evidence.get("outcome_grade")
        if isinstance(stored, dict) and stored.get("grade"):
            return stored
        return cls.compute_grade(signal)

    def outcome_block(self, signal):
        """Why the outcome grade requirement holds a setup, or None when it passes.

        OUTCOME_GRADE_UNAVAILABLE when no measured grade exists (no model, rule not
        evaluated, a model error); BELOW_MIN_OUTCOME_GRADE for a measured grade below
        the minimum. Both hold the setup.
        """
        if not self.outcome_grade_required():
            return None
        from .scorecard import TIERS
        from .setup_presentation import MEASURED_BASES

        measured = self.measured_grade(signal)
        grade = measured.get("grade")
        basis = measured.get("basis")
        if basis not in MEASURED_BASES or grade not in TIERS:
            # Model errors are logged where they are caught; other bases once each here.
            if basis != "OUTCOME_GRADE_ERROR" and str(basis) not in GRADE_ERRORS_LOGGED:
                GRADE_ERRORS_LOGGED.add(str(basis))
                log.warning("outcome grade unavailable (%s); the setup is held", basis)
            return "OUTCOME_GRADE_UNAVAILABLE"
        if TIERS.index(grade) > TIERS.index(self.settings.min_outcome_grade):
            return "BELOW_MIN_OUTCOME_GRADE"
        return None

    def delivery_block(self, signal):
        """Why a new setup is held by its grade, or None when it may be sent.

        The minimum-tier check and its reasons come first, unchanged; the outcome grade
        requirement is applied only to a setup that passes it.
        """
        if not self.meets_min_tier(signal):
            return self.grade_block(signal)
        return self.outcome_block(signal)

    def graded(self, signal):
        """The setup as the minimum-tier check will see it, without changing the setup."""
        if (
            getattr(self.settings, "grade_source", "setup_score") != "outcome"
            or "outcome_grade" in signal.evidence
        ):
            return signal
        return signal.model_copy(
            update=dict(evidence=signal.evidence | dict(outcome_grade=self.outcome_grade_for(signal)))
        )

    def attach_proof(self, signal):
        """Record what this setup's rule has demonstrated; frozen with the alert."""
        from .acceptance import forward_hypotheses, rule_evidence

        if "rule_evidence" not in signal.evidence:
            signal.evidence["rule_evidence"] = rule_evidence(signal)
            signal.evidence["outcome_grade"] = self.outcome_grade_for(signal)
            signal.evidence["forward_hypotheses"] = forward_hypotheses(signal, now_ms())
        return signal.evidence["rule_evidence"]

    @staticmethod
    def proof_field(signal):
        rule = signal.evidence.get("rule_evidence") or {}
        if rule.get("verdict") in {None, "NOT_EVALUATED"}:
            record = "This rule has not been through the acceptance test."
        else:
            state = "PROVEN PROFITABLE" if rule["verdict"] == "ACCEPTED" else "NOT PROVEN"
            record = (
                f"{state}: {100 * rule['hit_rate']:.1f}% reached +1R before -1R on {rule['n']:,} replayed "
                f"setups; plan {rule['plan_net_r']:+.2f}R after costs"
            )
        # The outcome grade is shown once, under the Setup Score headline.
        return dict(name="Proven record of this rule", value=record, inline=False)

    def initial_card(self, signal, payload):
        """The rule's verdict and the configured ping, on the card that is actually posted."""
        from .daily_status import mention

        if signal.evidence.get("rule_evidence"):
            proof = self.proof_field(signal)
            fields = payload["embeds"][0].setdefault("fields", [])
            if not any(field.get("name") == proof["name"] for field in fields):
                fields.append(proof)
        content, allowed = mention(getattr(self.settings, "alert_mention", ""))
        if content:  # New setups only, so the ping means there is something to look at.
            payload["content"], payload["allowed_mentions"] = content, allowed
        return payload

    @property
    def risk_usd(self):
        return getattr(self.settings, "alert_risk_usd", 0)

    def note_outcome(self, signal, status):
        """Record why a confirmed new setup was not sent; forget a hold once it is sent."""
        from .daily_status import BLOCKS

        try:
            code = None if status == "sent" else not_sent_reason(status)
            if status != "sent" and not code:
                return
            blocks = self.store.get(BLOCKS, {})
            noted = (blocks.get(signal.id) or [None])[0]
            # A setup that was held (live check, rate limit) but then sent is no longer held.
            # Discord's rate limit is only provisional: the later outcome is the reason.
            if noted and (status == "sent" or (noted == "DISCORD_RATE_LIMITED" and code != noted)):
                del blocks[signal.id]
                self.store.put(BLOCKS, blocks)
            if code:
                self.note_block(signal, code)
        except sqlite3.OperationalError:
            # A diagnostic record; a busy database must not turn a delivery result into an error.
            pass

    async def send_research(self, signal, update=False):
        status = await self.send_research_card(signal, update)
        if not update and not signal.synthetic:
            self.note_outcome(signal, status)
        return status

    async def send_research_card(self, signal, update=False):

        channel = (
            "validated"
            if signal.validation_status == "validated" and not self.settings.research_alerts
            else "research"
        )
        if not update and signal.evidence.get("delivery_policy") == "REDUNDANT_OPPORTUNITY":
            return "blocked:REDUNDANT_OPPORTUNITY"
        if update and not self.was_initially_delivered(signal.id, channel):
            return "blocked:no-visible-initial"

        if update and signal.state in {"INVALIDATED", "EXPIRED", "RESOLVED"}:
            # Store.signal commits the terminal event first. Delivery belongs to
            # the independent durable worker, never to lifecycle monitoring.
            return "terminal-persisted"

        if signal.synthetic:
            return "blocked: use explicitly labeled test-signal delivery"

        if not update and signal.horizon_profile == "EXTENDED_SWING":
            return "shadow-only horizon"

        if not update and f"{signal.horizon_profile}|{signal.family}" in getattr(
            self.settings, "alert_blocked_rules", ()
        ):
            # Evidence of a wrong-sided rule: tracked, never sent.
            self.note_block(signal, "RULE_BLOCKED")
            return "blocked:RULE_BLOCKED"

        quiet = getattr(self.settings, "kill_zone_quiet_minutes", 0)
        if not update and quiet:
            from .acceptance import minutes_to_session_open

            hold = "kill_zone_hold:" + signal.id
            held = self.store.get(hold)
            if held or 0 < minutes_to_session_open(now_ms()) <= quiet:
                # Owner's experiment from the Insilico material: no new position just before
                # a session open. The setup stays tracked; it is not sent, not even once the
                # open arrives, because the hold is durable for this setup.
                if not held:
                    self.store.put(hold, now_ms())
                # A setup below the minimum grade (or outcome grade) would not have been
                # sent outside the window either: that is the reason recorded. The hold is
                # unchanged.
                self.note_block(signal, self.delivery_block(self.graded(signal)) or "KILL_ZONE_QUIET")
                return "blocked:KILL_ZONE_QUIET"

        gate = getattr(self.settings, "acceptance_gate", "off")
        if not update and gate != "off":
            if self.attach_proof(signal)["verdict"] != "ACCEPTED" and gate == "enforce":
                self.note_block(signal, "RULE_NOT_ACCEPTED")
                return "blocked:RULE_NOT_ACCEPTED"
        elif not update and getattr(self.settings, "grade_source", "setup_score") == "outcome":
            self.attach_proof(signal)
        if not update and self.outcome_grade_required() and "outcome_grade" not in signal.evidence:
            # Stored before the card is rendered, so the card shows the grade that decided.
            signal.evidence["outcome_grade"] = self.compute_grade(signal)

        code = None if update else self.delivery_block(signal)
        if code:
            # The grade decides delivery. Follow-ups for already delivered
            # setups are unaffected.
            self.note_block(signal, code)
            return "blocked:" + code

        if signal.validation_status == "validated" and not self.settings.research_alerts:
            return await self.send_public(signal, update)

        if not (
            self.settings.research_alerts
            or (self.settings.sss_research and signal.final_tier.startswith("SSS RESEARCH"))
        ):
            return "disabled"

        monitoring_event = (
            signal.coverage.get("monitoring_event")
            if update and signal.state not in {"INVALIDATED", "EXPIRED", "RESOLVED"}
            else None
        )
        secret = (
            self.settings.monitoring_webhook
            if monitoring_event in {"paused", "resumed"}
            else self.settings.research_webhook
        ).get_secret_value()

        if not secret:
            return "dry-run"

        u = urlparse(secret)

        if u.scheme != "https" or u.hostname != "discord.com" or not u.path.startswith("/api/webhooks/"):
            raise ValueError("Expected official Discord HTTPS webhook")

        key = f"research:{signal.id}:{signal.state if update else 'initial'}"

        if update and signal.coverage.get("monitoring_event"):
            key = f"research:{signal.id}:monitoring:{signal.coverage['monitoring_event']}:{signal.coverage.get('pause_since_ms', 0)}"

        if update and self.store.db.execute("SELECT 1 FROM outbox WHERE key=?", (key,)).fetchone():
            return "already-attempted"

        payload = embed(signal, self.settings.dashboard_url, self.risk_usd)

        if not update:
            return await self.deliver_initial(key, signal, payload, secret)

        return await self.deliver(key, signal.id, payload, secret)

    async def terminal_loop(self):
        import asyncio

        from .db_runtime import busy

        def record(key, exc):
            try:
                self.store.put(key, dict(at_ms=now_ms(), error_type=type(exc).__name__))
            except sqlite3.OperationalError as write_error:
                if not busy(write_error):
                    raise  # Only a busy database is tolerated; it must not stop terminal delivery.

        while True:
            token = worker_pass()  # One pacing scope for both halves of the pass.
            try:
                try:
                    await self.retry_terminals()
                except Exception as exc:
                    record("terminal_delivery_error", exc)
                try:
                    # Follow-ups run here, never inside the lifecycle tick.
                    await self.send_entry_followups()
                except Exception as exc:
                    record("followup_delivery_error", exc)
                try:
                    await self.send_time_exit_warnings()
                except Exception as exc:
                    record("followup_delivery_error", exc)
            finally:
                end_worker_pass(token)
            await asyncio.sleep(5)

    async def retry_terminals(self):
        token = worker_pass()
        try:
            await self.retry_terminal_events()
        finally:
            end_worker_pass(token)

    async def retry_terminal_events(self):
        from .models import Signal

        rows = self.store.db.execute(
            "SELECT t.signal_id,t.attempts,s.payload FROM terminal_events t JOIN signals s ON s.id=t.signal_id WHERE t.notification_status='pending' AND t.next_ms<=? LIMIT 20",
            (now_ms(),),
        ).fetchall()
        for ident, attempts, raw in rows:
            initial = self.store.db.execute(
                "SELECT key,message_id,updated_ms FROM outbox WHERE signal_id=? AND key LIKE '%:initial' AND status='sent' ORDER BY updated_ms LIMIT 1",
                (ident,),
            ).fetchone()
            if not initial or not initial[1]:
                with self.store.db:
                    self.store.db.execute(
                        "UPDATE terminal_events SET notification_status='failed' WHERE signal_id=?", (ident,)
                    )
                continue
            if not self.was_initially_delivered(ident, initial[0].split(":", 1)[0]):
                with self.store.db:
                    self.store.db.execute(
                        "UPDATE terminal_events SET notification_status='blocked:no-visible-initial' WHERE signal_id=?",
                        (ident,),
                    )
                continue
            secret = self.settings.research_webhook.get_secret_value()
            u = urlparse(secret)
            if u.scheme != "https" or u.hostname != "discord.com" or not u.path.startswith("/api/webhooks/"):
                continue
            signal = Signal.model_validate_json(raw)
            status = "pending"
            delay = min(300, 2 ** min(attempts + 1, 8))
            current_webhook_id = u.path.split("/")[3]
            channel = initial[0].split(":", 1)[0]
            delivery = self.store.get(f"discord_initial_delivery:{channel}:{ident}", {})
            initial_webhook_id = delivery.get("webhook_id") or self.store.get(
                f"discord_initial_webhook_id:{ident}"
            )
            if initial_webhook_id == current_webhook_id:
                payload = embed(signal, self.settings.dashboard_url)
                card = payload["embeds"][0]
                # Keep the single-card display, but make its history explicit.
                # The outbox retains the immutable initial payload and send time.
                card["description"] += (
                    f"\n**Updated original card** · First posted <t:{initial[2] // 1000}:f>"
                )
                transport_detail = dict(category="UNKNOWN", http_status=None)
                try:
                    async with httpx.AsyncClient(timeout=15, transport=self.transport) as client:
                        from .db_runtime import measure_await

                        await pace()
                        response = await measure_await(
                            self.store,
                            client.patch(
                                secret.split("?")[0].rstrip("/") + "/messages/" + initial[1],
                                json=payload,
                            ),
                            "discord_request_latency_ms",
                        )
                        transport_detail.update(category="HTTP", http_status=response.status_code)
                        if response.is_success:
                            status = "sent"
                        elif response.status_code == 429:
                            delay = max(delay, min(3600, float(response.json().get("retry_after", delay))))
                        elif response.status_code < 500:
                            status = "failed"
                except httpx.TransportError as exc:
                    # Editing the same known message remains idempotent. Never
                    # persist exception text, which may contain webhook secrets.
                    transport_detail.update(
                        category="TIMEOUT" if isinstance(exc, httpx.TimeoutException) else "CONNECTION_ERROR",
                        error_type=type(exc).__name__,
                    )
                record_transport(
                    self.store, transport_detail | dict(at_ms=now_ms(), status=status), "signals", "PATCH"
                )
            else:
                # Never post a standalone terminal card when the original
                # destination is unknown or retired. Internal tracking continues.
                status = "blocked:no-visible-initial"
            if status == "sent":
                # PATCH is idempotent, but an edit does not notify Discord users.
                # Attempt before terminal commit: a crash resumes here safely,
                # while the durable outbox prevents a duplicate result POST.
                await self.send_price_result(signal)
            with self.store.db:
                self.store.db.execute(
                    "UPDATE terminal_events SET notification_status=?,attempts=attempts+1,next_ms=? WHERE signal_id=?",
                    (status, now_ms() + int(delay * 1000), ident),
                )
            if status == "sent":
                self.store.put("last_terminal_delivery_ms", now_ms())

    def followup_destination(self, signal_id):
        """(channel, webhook) of the setup's own visible initial, or (None, block status)."""
        channel = next(
            (c for c in ("research", "validated") if self.was_initially_delivered(signal_id, c)), None
        )
        if channel is None:
            return None, "blocked:no-visible-initial"
        secret = self.settings.research_webhook.get_secret_value()
        if not secret:
            return None, "dry-run"
        delivery = self.store.get(f"discord_initial_delivery:{channel}:{signal_id}", {})
        original_webhook_id = delivery.get("webhook_id") or self.store.get(
            f"discord_initial_webhook_id:{signal_id}"
        )
        path = urlparse(secret).path.split("/")
        if not original_webhook_id or len(path) <= 3 or original_webhook_id != path[3]:
            return None, "blocked:no-visible-initial"
        return channel, secret

    async def send_price_result(self, signal):
        """One notifying result message per delivered setup: the price-result card for a clean
        target or stop, otherwise (with follow-ups on) a short result for any other ending."""
        from .models import Signal

        saved = self.store.db.execute("SELECT payload FROM signals WHERE id=?", (signal.id,)).fetchone()
        if not saved:
            return "blocked:no-price-result"
        signal = Signal.model_validate_json(saved[0])
        result = price_result(signal)
        if not result and not (
            getattr(self.settings, "alert_followups", False)
            and signal.state in {"INVALIDATED", "EXPIRED", "RESOLVED"}
        ):
            return "blocked:no-price-result"
        if self.store.db.execute(
            "SELECT 1 FROM outbox WHERE signal_id=? AND (key LIKE '%:result' OR key LIKE '%:price-result')",
            (signal.id,),
        ).fetchone():
            # One result per setup, whichever kind was attempted first. A retry after a crash
            # must not reclassify the same ending and post a second result message.
            return "already-attempted"
        channel, secret = self.followup_destination(signal.id)
        if channel is None:
            return secret
        # Terminal ordering: a pending entry message goes out before any result.
        await self.send_entry_reached(signal)
        if result:
            payload = embed(signal, self.settings.dashboard_url)
            return await self.deliver(f"{channel}:{signal.id}:price-result", signal.id, payload, secret)
        payload = result_message(signal, self.settings.dashboard_url)
        return await self.deliver(f"{channel}:{signal.id}:result", signal.id, payload, secret)

    async def send_entry_reached(self, signal):
        """Once per delivered setup: price first printed in the entry zone after the alert."""
        if not getattr(self.settings, "alert_followups", False):
            return "disabled"
        evidence = signal.evidence
        at = evidence.get("observed_entry_ms")
        if at is None or evidence.get("observed_entry_method") != "LIVE_EXECUTED_TRADE":
            return "blocked:no-observed-entry"
        rows = self.store.db.execute(
            "SELECT key,status,updated_ms FROM outbox WHERE signal_id=?", (signal.id,)
        ).fetchall()
        kinds = {key.rsplit(":", 1)[-1] for key, _, _ in rows}
        if "entered" in kinds:
            return "already-attempted"
        if kinds & {"result", "price-result"}:
            return "blocked:result-already-sent"
        delivered = [
            updated for key, status, updated in rows if key.endswith(":initial") and status == "sent"
        ]
        if not delivered:
            return "blocked:no-visible-initial"
        # The cut-off is the initial's outbox commit time, written after Discord answered.
        # A print in the zone while that POST was in flight therefore gets no entry
        # message; accepted, since the card had just been posted at that price.
        if at < min(delivered):
            # Price was already in the zone when the alert went out; the card says so.
            return "blocked:entry-before-alert"
        channel, secret = self.followup_destination(signal.id)
        if channel is None:
            if secret == "blocked:no-visible-initial" and self.never_visible(signal.id):
                # Final: no later configuration can make this initial visible. Record it under
                # the entry key (never posted) so later passes stop considering this setup.
                initial = next(k for k, status, _ in rows if k.endswith(":initial") and status == "sent")
                with self.store.db:
                    self.store.db.execute(
                        "INSERT OR IGNORE INTO outbox VALUES(?,?,?,?,?,?)",
                        (
                            f"{initial.split(':', 1)[0]}:{signal.id}:entered",
                            signal.id,
                            secret,
                            "{}",
                            None,
                            now_ms(),
                        ),
                    )
            return secret
        payload = entry_message(signal, self.settings.dashboard_url)
        return await self.deliver(f"{channel}:{signal.id}:entered", signal.id, payload, secret)

    def never_visible(self, signal_id):
        """True when every sent initial lacks a Discord message id or a recorded destination.
        Both are committed together with the 'sent' status and never added later. A
        destination that differs from the current webhook is not final: it can be restored."""
        for key, message_id in self.store.db.execute(
            "SELECT key,message_id FROM outbox WHERE signal_id=? AND key LIKE '%:initial' AND status='sent'",
            (signal_id,),
        ).fetchall():
            delivery = self.store.get(f"discord_initial_delivery:{key.split(':', 1)[0]}:{signal_id}", {})
            if message_id and (
                delivery.get("webhook_id") or self.store.get(f"discord_initial_webhook_id:{signal_id}")
            ):
                return False
        return True

    async def send_entry_followups(self):
        """Entry messages for delivered setups that are still open. Bounded per pass."""
        from .models import Signal

        secret = self.settings.research_webhook.get_secret_value()
        path = urlparse(secret).path.split("/")
        if not getattr(self.settings, "alert_followups", False) or len(path) <= 3:
            return  # Off, or no webhook configured: nothing could be sent.
        # Setups whose initial went to a different (retired) webhook are left out without
        # touching the database: that refusal clears if the webhook is restored.
        rows = self.store.db.execute(
            "SELECT s.payload FROM signals s WHERE s.state NOT IN ('INVALIDATED','EXPIRED','RESOLVED') "
            "AND json_extract(s.payload,'$.evidence.observed_entry_method')='LIVE_EXECUTED_TRADE' "
            "AND json_extract(s.payload,'$.evidence.observed_entry_ms')>=(SELECT min(o.updated_ms) "
            "FROM outbox o WHERE o.signal_id=s.id AND o.status='sent' AND o.key LIKE '%:initial') "
            "AND NOT EXISTS (SELECT 1 FROM outbox f WHERE f.signal_id=s.id AND (f.key LIKE '%:entered' "
            "OR f.key LIKE '%:result' OR f.key LIKE '%:price-result')) "
            "AND coalesce("
            "(SELECT json_extract(k.payload,'$.webhook_id') FROM kv k "
            "WHERE k.key='discord_initial_delivery:research:'||s.id),"
            "(SELECT json_extract(k.payload,'$.webhook_id') FROM kv k "
            "WHERE k.key='discord_initial_delivery:validated:'||s.id),"
            "(SELECT json_extract(k.payload,'$') FROM kv k WHERE k.key='discord_initial_webhook_id:'||s.id),"
            "?1)=?1 "
            "ORDER BY s.created_ms,s.id LIMIT 20",
            (path[3],),
        ).fetchall()
        token = worker_pass()
        try:
            for (raw,) in rows:
                await self.send_entry_reached(Signal.model_validate_json(raw))
        finally:
            end_worker_pass(token)

    def time_exit_window_ms(self):
        if not getattr(self.settings, "alert_followups", False):
            return 0
        return 60_000 * getattr(self.settings, "time_exit_warning_minutes", 0)

    async def send_time_exit_warning(self, signal):
        """Once per delivered setup: shortly before its time exit, where price stands."""
        window = self.time_exit_window_ms()
        if not window:
            return "disabled"
        if time_exit_warning_mark(signal, now_ms(), window, self.settings.trade_stale_ms) is None:
            return "blocked:not-due"
        kinds = {
            key.rsplit(":", 1)[-1]
            for (key,) in self.store.db.execute("SELECT key FROM outbox WHERE signal_id=?", (signal.id,))
        }
        if "time-exit-soon" in kinds:
            return "already-attempted"
        if kinds & {"result", "price-result"}:
            return "blocked:result-already-sent"
        channel, secret = self.followup_destination(signal.id)
        if channel is None:
            return secret
        # Ordering: a pending entry message goes out first.
        await self.send_entry_reached(signal)
        # The entry message may have taken time; re-read the durable plan just before sending.
        saved = self.store.db.execute("SELECT payload FROM signals WHERE id=?", (signal.id,)).fetchone()
        current = signal.model_validate_json(saved[0]) if saved else None
        mark = current and time_exit_warning_mark(current, now_ms(), window, self.settings.trade_stale_ms)
        if not mark:
            return "blocked:not-due"
        payload = time_exit_warning_message(current, self.settings.dashboard_url, mark)
        return await self.deliver(f"{channel}:{signal.id}:time-exit-soon", signal.id, payload, secret)

    async def send_time_exit_warnings(self):
        """Time-exit reminders for delivered setups inside their window. Bounded per pass."""
        from .models import Signal

        window = self.time_exit_window_ms()
        secret = self.settings.research_webhook.get_secret_value()
        path = urlparse(secret).path.split("/")
        if not window or len(path) <= 3:
            return  # Off, or no webhook configured: nothing could be sent.
        # Only setups inside their window are read; one that is not costs nothing further.
        rows = self.store.db.execute(TIME_EXIT_WARNING_SQL, (path[3], now_ms(), window)).fetchall()
        token = worker_pass()
        try:
            for (raw,) in rows:
                await self.send_time_exit_warning(Signal.model_validate_json(raw))
        finally:
            end_worker_pass(token)

    def opposing_visible_setup(self, plan):
        """Presentation guard only: every original plan stays independently monitored."""
        from .notification_conflicts import POLICY, assess

        evidence = plan.setdefault("evidence", {})
        evidence.pop("discord_opposition_exception", None)
        reviews = []
        for ident, raw in self.store.db.execute(
            "SELECT id,payload FROM signals WHERE symbol=? AND "
            "state NOT IN ('INVALIDATED','EXPIRED','RESOLVED') AND id!=?",
            (plan["symbol"], plan["id"]),
        ).fetchall():
            other = json.loads(raw)
            if (
                other["direction"] == plan["direction"]
                or (other.get("holding_deadline_ms") or other["expires_ms"]) <= now_ms()
            ):
                continue
            if any(self.was_initially_delivered(ident, c) for c in ("research", "validated")):
                review = assess(plan, other, now_ms(), self.settings)
                reviews.append(review)
                if not review["allowed"]:
                    self.store.put(
                        "discord_conflict:" + plan["id"],
                        dict(
                            policy=POLICY,
                            blocking_signal_id=ident,
                            at_ms=now_ms(),
                            reason="OPPOSING_VISIBLE_ACTIVE_SETUP",
                            review=review,
                            lifecycle_changed=False,
                        ),
                    )
                    return ident
        if reviews:
            evidence["discord_opposition_exception"] = dict(policy=POLICY, allowed=True, reviews=reviews)
            self.store.put("discord_conflict:" + plan["id"], evidence["discord_opposition_exception"])
        return None

    def initial_delivery_block(self, signal_id, signal=None):
        current = self.store.db.execute(
            "SELECT state,payload FROM signals WHERE id=?", (signal_id,)
        ).fetchone()
        if current and current[0] in {"INVALIDATED", "EXPIRED", "RESOLVED"}:
            return "terminal-setup"
        plan = json.loads(current[1]) if current else signal.model_dump() if signal is not None else None
        if plan is None:
            return "blocked:no-active-setup"
        deadline = min(plan["expires_ms"], plan.get("trigger_expires_ms") or plan["expires_ms"])
        remaining = deadline - now_ms()
        if remaining <= 0:
            return "blocked:entry-window-expired"
        # Reserve the existing HTTP timeout, not extra time for the trading plan.
        if remaining < INITIAL_REQUEST_TIMEOUT * 1000:
            return "blocked:entry-window-too-short"
        if signal is not None:
            # The last-mile runtime may have refreshed evidence since Store.signal;
            # lifecycle state, prices and deadlines still come from the durable plan.
            plan["evidence"] = dict(signal.evidence)
        blocking = self.opposing_visible_setup(plan)
        if signal is not None:
            signal.evidence.pop("discord_opposition_exception", None)
            if not blocking and plan["evidence"].get("discord_opposition_exception"):
                signal.evidence["discord_opposition_exception"] = plan["evidence"][
                    "discord_opposition_exception"
                ]
        if blocking:
            return "blocked:opposing-visible-active-setup"
        return None

    async def deliver_initial(self, key, signal, payload, secret):
        previous = self.store.db.execute("SELECT status FROM outbox WHERE key=?", (key,)).fetchone()
        if previous and previous[0] == SUPPRESSED:
            # A retry already lost to a visible twin: final, never claimed or posted again.
            return SUPPRESSED
        blocked = self.initial_delivery_block(signal.id, signal)
        if blocked:
            return blocked
        from .quality_v22 import enabled as v22_enabled

        is_v22 = v22_enabled(signal)
        if is_v22:
            if not self.prepare_initial or not self.finalize_initial:
                return "blocked:v22-live-check-unavailable"
            blocked = await self.prepare_initial(signal)
            if blocked:
                return blocked
            code = self.delivery_block(signal)
            if code:
                # The fresh live score is below the minimum grade, or the outcome grade is
                # below its minimum: hold it before it claims an identity or records a
                # delivery attempt. The last-mile check stays below.
                self.note_block(signal, code)
                return "blocked:" + code

        from .identity import claim
        from .macro import state as macro_state

        if macro_state(self.store, self.settings, now_ms())["macro_pause_active"]:
            return "macro-paused"

        rate_limited = bool(previous and previous[0] == RATE_LIMITED)
        if rate_limited and now_ms() < self.store.get("discord_initial_retry_at:" + key, 0):
            # Discord refused the earlier POST; do not ask again before its retry-after.
            return RATE_LIMITED

        from .funnel import emit

        emit(self.store, "alert_claim_attempts", now_ms(), signal=signal, key="claim-attempt:" + signal.id)

        claimed = (
            claim(self.store, signal, now_ms(), retry_unattempted=True)
            if is_v22 or rate_limited
            else claim(self.store, signal, now_ms())
        )

        # A retry of a refused or blocked initial already counted its first claim.
        retry = bool(previous and previous[0].startswith("blocked:"))
        emit(
            self.store,
            "alert_claimed" if claimed["claimed"] else "duplicate_suppressed",
            now_ms(),
            signal=signal,
            key="claim-result:" + signal.id + (":retry" if retry and not claimed["claimed"] else ""),
        )

        if not claimed["claimed"]:
            if retry:
                # A twin of the same execution event became visible meanwhile. Make the
                # suppression final so later passes neither re-claim nor count it again.
                with self.store.db:
                    self.store.db.execute(
                        "UPDATE outbox SET status=?,updated_ms=? WHERE key=? AND status LIKE 'blocked:%'",
                        (SUPPRESSED, now_ms(), key),
                    )
                    self.store.db.execute(
                        "UPDATE initial_alert_claims SET delivery_status=? WHERE fingerprint=? "
                        "AND signal_id=? AND delivery_status LIKE 'blocked:%'",
                        (SUPPRESSED, claimed["fingerprint"], signal.id),
                    )
                self.note_block(signal, "DUPLICATE_PLAN_SUPPRESSED")
            return SUPPRESSED

        primary = claimed["primary"]

        relation = claimed["relationship"]

        if primary is not None:
            payload = related_embed(
                signal, primary, relation, self.settings.dashboard_url, claimed["cluster_id"], self.risk_usd
            )
        payload = self.initial_card(signal, payload)

        def payload_factory():
            if primary is not None:
                return self.initial_card(
                    signal,
                    related_embed(
                        signal,
                        primary,
                        relation,
                        self.settings.dashboard_url,
                        claimed["cluster_id"],
                        self.risk_usd,
                    ),
                )
            return self.initial_card(signal, embed(signal, self.settings.dashboard_url, self.risk_usd))

        status = await self.deliver(
            key,
            signal.id,
            payload,
            secret,
            initial_signal=signal,
            payload_factory=payload_factory if is_v22 else None,
        )
        self.was_initially_delivered(signal.id, key.split(":", 1)[0])
        if status == "sent":
            with self.store.db:
                self.store.db.execute(
                    "UPDATE terminal_events SET notification_status='pending' WHERE signal_id=? AND notification_status='unseen'",
                    (signal.id,),
                )

        row = self.store.db.execute("SELECT message_id FROM outbox WHERE key=?", (key,)).fetchone()

        message = row[0] if row else None

        with self.store.db:
            self.store.db.execute(
                "UPDATE initial_alert_claims SET delivery_status=?,message_id=? WHERE fingerprint=?",
                (status, message, claimed["fingerprint"]),
            )

            # The attempt itself was refused by Discord; the claim stays retryable.
            self.store.db.execute(
                "UPDATE real_delivery_attempts SET status=?,message_id=? WHERE id=?",
                ("rate-limited" if status == RATE_LIMITED else status, message, claimed["attempt"]),
            )

        return status

    def commit_delivery(
        self, key, signal_id, status, message_id, discord_channel_id, u, retry_after, real_initial
    ):
        channel = key.split(":", 1)[0]
        with self.store.db:
            self.store.db.execute(
                "UPDATE outbox SET status=?,message_id=?,updated_ms=? WHERE key=?",
                (status, message_id, now_ms(), key),
            )
            if status == RATE_LIMITED:
                # Nothing reached the channel: the claim may be retried once Discord allows it.
                self.store.db.execute(
                    "INSERT OR REPLACE INTO kv VALUES(?,?)",
                    ("v22_http_dispatched:" + signal_id, json.dumps(False)),
                )
                self.store.db.execute(
                    "INSERT OR REPLACE INTO kv VALUES(?,?)",
                    ("discord_initial_retry_at:" + key, json.dumps(now_ms() + int(retry_after * 1000))),
                )
            if real_initial and status == "sent" and message_id:
                # Destination and delivery status commit together, so a restart
                # after the POST cannot misroute a later lifecycle update.
                delivery = dict(
                    webhook_id=u.path.split("/")[3],
                    channel_id=discord_channel_id,
                    message_id=message_id,
                )
                self.store.db.execute(
                    "INSERT OR REPLACE INTO kv VALUES(?,?)",
                    (f"discord_initial_delivery:{channel}:{signal_id}", json.dumps(delivery)),
                )
                self.store.db.execute(
                    "INSERT OR REPLACE INTO kv VALUES(?,?)",
                    (f"discord_initial_webhook_id:{signal_id}", json.dumps(delivery["webhook_id"])),
                )

    async def deliver(self, key, signal_id, payload, secret, *, initial_signal=None, payload_factory=None):

        channel = key.split(":", 1)[0]
        if signal_id is not None and channel in {"research", "validated"} and not key.endswith(":initial"):
            if not self.was_initially_delivered(signal_id, channel):
                return "blocked:no-visible-initial"

        u = urlparse(secret)

        if u.scheme != "https" or u.hostname != "discord.com" or not u.path.startswith("/api/webhooks/"):
            raise ValueError("Expected official Discord HTTPS webhook")

        existing = self.store.db.execute("SELECT status FROM outbox WHERE key=?", (key,)).fetchone()
        # A 429 on an initial means Discord accepted nothing, so it is retried like a
        # block that never dispatched. Uncertain and rejected deliveries stay final.
        safe_retry = bool(
            existing
            and (
                (payload_factory and existing[0].startswith("blocked:"))
                or (signal_id is not None and key.endswith(":initial") and existing[0] == RATE_LIMITED)
            )
            and self.store.get("v22_http_dispatched:" + signal_id) is False
        )
        if existing and not safe_retry:
            return "already-attempted"

        real_initial = signal_id is not None and key.endswith(":initial")
        if real_initial:
            blocked = self.initial_delivery_block(signal_id, initial_signal)
            if blocked:
                return blocked

        with self.store.db:
            if safe_retry:
                claimed = self.store.db.execute(
                    "UPDATE outbox SET status='sending',payload=?,updated_ms=? WHERE key=? AND status LIKE 'blocked:%'",
                    (json.dumps(payload), now_ms(), key),
                ).rowcount
            else:
                claimed = self.store.db.execute(
                    "INSERT OR IGNORE INTO outbox VALUES(?,?,?,?,?,?)",
                    (key, signal_id, "sending", json.dumps(payload), None, now_ms()),
                ).rowcount

        if not claimed:
            return "already-attempted"
        if payload_factory:
            self.store.put("v22_http_dispatched:" + signal_id, False)
        # A second POST after a 429 is a separate HTTP attempt in the funnel counts.
        event_key = key + (f":retry:{now_ms()}" if safe_retry and existing[0] == RATE_LIMITED else "")

        # Discord has no atomic idempotency key. An ambiguous network failure is NOT retried:

        # reconcile it manually; at-most-once attempts prevent duplicate signal cards.

        from .funnel import emit

        http_attempted = False
        status, message_id, discord_channel_id = "uncertain", None, None
        retry_after = None

        transport_detail = dict(at_ms=now_ms(), category="UNKNOWN", http_status=None)

        try:
            async with httpx.AsyncClient(timeout=15, transport=self.transport) as client:
                # Claiming, SQLite contention and client setup can consume the entry window.
                # Re-read durable lifecycle state immediately before dispatching an initial.
                blocked = self.initial_delivery_block(signal_id, initial_signal) if real_initial else None
                if not blocked and payload_factory:
                    blocked = self.finalize_initial(initial_signal)
                    code = None if blocked else self.delivery_block(initial_signal)
                    if code:
                        # The last-mile re-score can lower the grade; the minimum tier and
                        # the outcome grade apply to the card that would actually be sent.
                        self.note_block(initial_signal, code)
                        blocked = "blocked:" + code
                    if not blocked:
                        payload = payload_factory()
                        # Persist the full observed snapshot before HTTP dispatch;
                        # the immutable outbox holds the exact card sent.
                        self.store.monitor(initial_signal)
                        with self.store.db:
                            self.store.db.execute(
                                "UPDATE outbox SET payload=? WHERE key=?", (json.dumps(payload), key)
                            )
                    blocked = blocked or self.initial_delivery_block(signal_id, initial_signal)
                    if not blocked and self.guard_initial:
                        blocked = self.guard_initial(initial_signal)
                if blocked:
                    status = blocked
                    transport_detail["category"] = "BLOCKED"
                else:
                    if real_initial:
                        emit(self.store, "discord_http_attempts", now_ms(), key="http:" + event_key)
                    if payload_factory or safe_retry:
                        self.store.put("v22_http_dispatched:" + signal_id, True)
                    # Durable accounting can also contend on SQLite. Do not send
                    # a stale snapshot merely because the earlier guard passed.
                    blocked = (
                        self.initial_delivery_block(signal_id, initial_signal)
                        or (self.guard_initial(initial_signal) if self.guard_initial else None)
                        if payload_factory
                        else None
                    )
                    if blocked:
                        self.store.put("v22_http_dispatched:" + signal_id, False)
                        status = blocked
                        transport_detail["category"] = "BLOCKED"
                    else:
                        if not real_initial:
                            await pace()  # Only inside a terminal/follow-up worker pass.
                        http_attempted = True
                        # HTTPX's timeout is per phase. Bound the full request.
                        async with asyncio.timeout(INITIAL_REQUEST_TIMEOUT if real_initial else None):
                            from .db_runtime import measure_await

                            response = await measure_await(
                                self.store,
                                client.post(secret, params={"wait": "true"}, json=payload),
                                "discord_request_latency_ms",
                            )
                        transport_detail.update(http_status=response.status_code, category="HTTP")
                        if response.status_code == 429:
                            status = "rate-limited"
                            if real_initial:
                                status, retry_after = RATE_LIMITED, retry_after_seconds(response)
                        elif response.is_success:
                            result = response.json()
                            status, message_id = "sent", result.get("id")
                            discord_channel_id = result.get("channel_id")
                        else:
                            status = "rejected"

        except (httpx.TransportError, TimeoutError) as exc:
            # Store a category only: exception messages can contain webhook secrets.

            transport_detail["category"] = (
                "TIMEOUT" if isinstance(exc, (httpx.TimeoutException, TimeoutError)) else "CONNECTION_ERROR"
            )

            transport_detail["error_type"] = type(exc).__name__

        from .db_runtime import busy

        for attempt in range(FINAL_COMMIT_ATTEMPTS):
            try:
                self.commit_delivery(
                    key, signal_id, status, message_id, discord_channel_id, u, retry_after, real_initial
                )
                break
            except sqlite3.OperationalError as exc:
                # The POST already happened. A brief writer lock must not leave the
                # row 'sending' forever, so retry this commit before giving up.
                if not busy(exc) or attempt == FINAL_COMMIT_ATTEMPTS - 1:
                    raise
                await asyncio.sleep(0.05 * 2**attempt)

        # Health and funnel accounting keep reporting a refused POST as rate-limited.
        transport_status = "rate-limited" if status == RATE_LIMITED else status
        if http_attempted:
            destination = (
                "monitoring" if ":monitoring:" in key else "operations" if channel == "ml-ops" else "signals"
            )
            record_transport(
                self.store,
                transport_detail | dict(at_ms=now_ms(), status=transport_status),
                destination,
                "POST",
            )

        if real_initial and http_attempted:
            metric = {"sent": "discord_sent", "uncertain": "discord_uncertain"}.get(
                status, "discord_rejected"
            )

            emit(
                self.store,
                metric,
                now_ms(),
                key="http-result:" + event_key,
                reason="" if status == "sent" else transport_status.upper(),
            )

        elif signal_id is not None and status == "sent":
            emit(self.store, "lifecycle_updates_sent", now_ms(), key="lifecycle:" + key)

        return status

    async def send_deterioration(self, signal, episode_ms):
        if signal.state != "ALERTED":
            return "blocked:terminal-or-unpublished"
        current_state = self.store.db.execute("SELECT state FROM signals WHERE id=?", (signal.id,)).fetchone()
        if not current_state or current_state[0] != "ALERTED":
            return "blocked:terminal-or-unpublished"
        channel = next(
            (c for c in ("research", "validated") if self.was_initially_delivered(signal.id, c)), None
        )
        if channel is None:
            return "blocked:no-visible-initial"
        secret = self.settings.research_webhook.get_secret_value()
        if not secret:
            return "dry-run"
        current = signal.coverage.get("v22_current", {})
        payload = dict(
            allowed_mentions=dict(parse=[]),
            embeds=[
                dict(
                    title=f"SETUP DETERIORATING · {signal.symbol} {signal.direction}",
                    description="Update only · no new entry · original plan remains independently monitored",
                    color=0xE6A23C,
                    timestamp=iso(now_ms()),
                    fields=[
                        dict(
                            name="Observed change",
                            value=current.get("reason", "Sustained adverse response"),
                            inline=False,
                        ),
                        dict(
                            name="Original plan",
                            value=f"Entry {signal.entry:g} · stop {signal.stop:g} · target {signal.tp1:g}",
                            inline=False,
                        ),
                    ],
                    footer=dict(text=f"{signal.id} · No account position or fill is assumed"),
                )
            ],
        )
        return await self.deliver(
            f"{channel}:{signal.id}:deteriorating:{episode_ms}", signal.id, payload, secret
        )

    async def send_public(self, signal, update=False):
        if not update and signal.evidence.get("delivery_policy") == "REDUNDANT_OPPORTUNITY":
            return "blocked:REDUNDANT_OPPORTUNITY"

        if update and not self.was_initially_delivered(signal.id, "validated"):
            return "blocked:no-visible-initial"

        from .ml.inference import delivery_eligible

        monitoring_event = (
            signal.coverage.get("monitoring_event")
            if update and signal.state not in {"INVALIDATED", "EXPIRED", "RESOLVED"}
            else None
        )
        if update:
            sent = self.store.db.execute(
                "SELECT 1 FROM outbox WHERE key=? AND status='sent'", (f"validated:{signal.id}:initial",)
            ).fetchone()

            if not sent or (
                signal.state not in {"EXPIRED", "INVALIDATED", "RESOLVED"}
                and monitoring_event not in {"paused", "resumed", "ended"}
            ):
                return "blocked: no prior validated delivery or terminal update"

        elif not delivery_eligible(signal, self.settings, self.store):
            return "blocked: no validated deployment model"

        from .quality_v22 import enabled as v22_enabled

        if not update and not v22_enabled(signal):
            recent = self.store.db.execute(
                "SELECT 1 FROM outbox o JOIN signals s ON s.id=o.signal_id WHERE s.symbol=? "
                "AND o.updated_ms>? AND o.status IN ('sent','uncertain','sending') LIMIT 1",
                (signal.symbol, now_ms() - self.settings.cooldown_minutes * 60_000),
            ).fetchone()

            if recent:
                return "cooldown"

        secret = (
            self.settings.monitoring_webhook
            if monitoring_event in {"paused", "resumed"}
            else self.settings.research_webhook
        ).get_secret_value()

        if not secret:
            return "dry-run"

        key = f"validated:{signal.id}:{signal.state if update else 'initial'}"

        if monitoring_event:
            key = f"validated:{signal.id}:monitoring:{monitoring_event}:{signal.coverage.get('pause_since_ms', 0)}"

        payload = embed(signal, self.settings.dashboard_url, self.risk_usd)

        return (
            await self.deliver(key, signal.id, payload, secret)
            if update
            else await self.deliver_initial(key, signal, payload, secret)
        )

    async def send_operational(self, topic, details):

        secret = self.settings.ops_webhook.get_secret_value()

        if not secret:
            return "disabled"

        # Fixed summaries avoid accidentally forwarding arbitrary exception strings or secrets.

        safe = {k: details[k] for k in ("status", "model_id", "n", "minimum") if k in details}

        payload = {
            "allowed_mentions": {"parse": []},
            "embeds": [
                {
                    "title": "ML OPERATIONS · " + topic,
                    "description": json.dumps(safe)[:1500],
                    "footer": {"text": "Research only; no risk changes"},
                }
            ],
        }

        return await self.deliver(f"ml-ops:{topic}:{now_ms() // 86_400_000}", None, payload, secret)
