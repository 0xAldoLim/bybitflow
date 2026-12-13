"""Compact public v2.2 setup explanation. No second headline or probability."""

from datetime import UTC, datetime
from decimal import ROUND_FLOOR, Decimal

from .setup_common import number


def label(value):
    return str(value or "UNKNOWN").replace("_", " ").capitalize()


def numeric(value, digits=2, suffix=""):
    return f"{value:.{digits}f}{suffix}" if number(value) else "Unknown"


def band(value):
    return (
        "Unknown"
        if not number(value)
        else "Strong"
        if value >= 75
        else "Good"
        if value >= 60
        else "Mixed"
        if value >= 40
        else "Weak"
    )


def base_unit(symbol):
    for quote in ("USDT", "USDC", "USD"):
        if symbol.endswith(quote) and len(symbol) > len(quote):
            return symbol.removesuffix(quote)
    return "units"


def floor_significant(value, digits=4):
    """Round down to a few significant digits, so the shown size never exceeds the risk."""
    places = digits - 1 - value.adjusted()
    return value.quantize(Decimal(1).scaleb(-places), rounding=ROUND_FLOOR)


def risk_lines(signal, risk_usd=0):
    """Stop and TP1 distance on the published plan and, when a dollar risk is set, the
    size that loses that amount at the stop. Display arithmetic only; no gate uses it."""
    try:
        entry, stop, tp1 = (Decimal(str(float(v))) for v in (signal.entry, signal.stop, signal.tp1))
        budget = Decimal(str(float(risk_usd or 0)))
    except (TypeError, ValueError, ArithmeticError):
        return []
    if not all(v.is_finite() for v in (entry, stop, tp1, budget)) or entry <= 0 or entry == stop:
        return []
    sign = 1 if signal.direction == "LONG" else -1
    distance = abs(entry - stop)
    lines = [
        f"Risk {100 * distance / entry:.2f}% · Target {100 * sign * (tp1 - entry) / entry:+.2f}% from entry"
    ]
    if budget > 0:
        quantity = floor_significant(budget / distance)
        if quantity > 0:
            notional = quantity * entry
            lines.append(
                f"Size for ${float(budget):,g} risk: {quantity.normalize():,f} {base_unit(signal.symbol)} "
                f"(≈ ${notional:,.{0 if notional >= 100 else 2}f} notional). "
                "Arithmetic on the planned stop, before fees and slippage."
            )
    return lines


def window_label(minutes):
    """'4-hour' or '90-minute' for a holding window given in minutes."""
    whole = round(minutes)
    if whole >= 60:
        hours = whole / 60
        return f"{hours:g}-hour" if hours == int(hours) else f"{hours:.1f}-hour"
    return f"{whole}-minute"


def reach_line(signal):
    """How often a move of TP1's size happened, from the stored reachability evidence.

    Plain words, or None when the evidence does not support a band. Not a win rate.
    """
    from .target_reachability import reach_band

    band = reach_band(signal.evidence.get("target_reachability"))
    if band is None:
        return None
    share = (
        "at least half of" if band["low"] >= 0.5 else f"{100 * band['low']:.0f}-{100 * band['high']:.0f}% of"
    )
    samples = f" {band['samples']:,}" if number(band["samples"]) else ""
    minutes = band["horizon_minutes"]
    window = f" {window_label(minutes)}" if number(minutes) and minutes > 0 else ""
    return (
        f"A move of TP1's distance from the scored price was covered in {share}{samples} comparable{window} windows "
        "(how far price moved, not a win rate)"
    )


MEASURED_BASES = {"CALIBRATED_MODEL", "RULE_EXPECTANCY"}


def outcome_line(signal):
    """The stored outcome grade in plain words: a replay measurement, not a win rate.

    "not recorded" when the setup carries no grade; "not measured" when it carries one
    without a measurement behind it (no model, rule not evaluated, a model error).
    """
    grade = signal.evidence.get("outcome_grade")
    if not isinstance(grade, dict):
        return "Outcome grade not recorded"
    if (
        grade.get("basis") not in MEASURED_BASES
        or not grade.get("grade")
        or not number(grade.get("expected_r"))
    ):
        return "Outcome grade not measured"
    samples = f" (n {grade['n']:,})" if number(grade.get("n")) else ""
    return (
        f"Outcome grade {grade['grade']}: setups like this averaged {grade['expected_r']:+.2f}R "
        f"after costs in replay{samples}"
    )


def embed(signal, dashboard_url, risk_usd=0):
    s, e = signal, signal.evidence
    v = e.get("v22") or {}
    snap = e.get("delivery_execution_snapshot") or {}
    q = e.get("entry_quality") or {}
    response = e.get("impact_efficiency") or {}
    target = e.get("target_reachability") or {}
    reach = target.get("reachability") or {}
    path = target.get("path") or {}
    stop = e.get("stop_viability") or {}
    ofi = e.get("event_ofi") or {}
    priority = e.get("opportunity_priority") or {}
    fields = []

    def field(name, value, inline=False):
        fields.append(dict(name=name, value=str(value)[:850], inline=inline))

    exception = e.get("discord_opposition_exception", {})
    if exception.get("allowed"):
        field(
            "Why an opposite setup is allowed",
            "\n".join(r["explanation"] for r in exception.get("reviews", [])),
        )

    price = snap.get("executable_price", q.get("executable_price"))
    entry = (
        f"{price:g} observed {'ask' if s.direction == 'LONG' else 'bid'}"
        if number(price)
        else f"{s.entry:g} planned"
    )
    field("Entry", f"{entry}\nPlan {s.entry:g} · zone {s.zone[0]:g}–{s.zone[1]:g}", True)
    field("Stop loss", f"{s.stop:g}\n{label(stop.get('state'))}", True)
    structural = e.get("structural_tp1", s.tp1)
    target_text = f"{s.tp1:g}"
    if structural != s.tp1:
        target_text += f"\nStructural objective {structural:g}"
    reach_text = reach_line(s)
    if reach_text:
        target_text += "\n" + reach_text
    field("Target", target_text, True)
    field(
        "Trade plan",
        f"Net reward:risk {numeric(q.get('cost_adjusted_rr_now'), suffix='R')} · "
        f"stop/noise {numeric(stop.get('stop_noise_ratio'), suffix='×')} · "
        f"target/setup ATR {numeric(reach.get('target_setup_atr'), suffix='×')}\n"
        f"Entry until <t:{min(s.expires_ms, s.trigger_expires_ms or s.expires_ms) // 1000}:t> · "
        f"time exit <t:{(s.holding_deadline_ms or s.expires_ms) // 1000}:f> if neither stop nor TP1 is reached"
        + "".join("\n" + line for line in risk_lines(s, risk_usd)),
    )
    evidence = v.get("evidence", {}).get("components", {})
    tradeability = v.get("tradeability", {}).get("components", {})
    field(
        "Assessment",
        f"Evidence {band(v.get('evidence_score'))} · Tradeability {band(v.get('tradeability_score'))}\n"
        f"Location {numeric(evidence.get('location', {}).get('score'), 0)} · "
        f"Structure {numeric(evidence.get('structure', {}).get('score'), 0)} · "
        f"Mechanism {numeric(response.get('mechanism_score'), 0)}\n"
        f"Follow-through {numeric(response.get('score'), 0)} · "
        f"Target {numeric(target.get('score'), 0)} · Stop {numeric(stop.get('score'), 0)} · "
        f"Execution {numeric(tradeability.get('execution', {}).get('score'), 0)}",
    )
    field(
        "Flow and execution",
        f"{label(response.get('state'))} · directional delta {numeric(response.get('directional_aggression'), 1, '%')}\n"
        f"Price response {numeric(response.get('displacement_bps'), 1, ' bps')} · "
        f"impact persistence {numeric(100 * response['impact_persistence'], 0, '%') if number(response.get('impact_persistence')) else 'Unknown'}\n"
        f"Quote {label(q.get('quote_state'))} · spread {numeric(snap.get('spread_bps'), 2, ' bps')} · "
        f"OFI {label(response.get('ofi_state'))} ({label(ofi.get('state'))})",
    )
    barrier = path.get("strongest_barrier_distance_r")
    field(
        "Target and context",
        f"Reachability {label(target.get('state'))} · path {label(path.get('state'))}\n"
        + (f"Strongest observed barrier {barrier:.2f}R from entry\n" if number(barrier) else "")
        + f"Market {label(e.get('market_alignment', {}).get('alignment'))} · "
        f"cross venue {'Available' if e.get('cross_exchange', {}).get('available') else 'Unknown'}\n"
        + f"Shared market exposure {label(priority.get('shared_exposure'))}"
        + (
            f" · rank {priority['rank']}/{priority['rank_of']} (informational)"
            if priority.get("rank")
            else ""
        ),
    )
    strengths = v.get("strengths") or ["No strong independently supported component"]
    weaknesses = v.get("weaknesses") or ["Market conditions can change after this observation"]
    field(
        "Strengths / limiting factors",
        "\n".join(["+ " + x for x in strengths[:2]] + ["• " + x for x in weaknesses[:2]]),
    )
    field(
        "Why this setup",
        f"{label(s.family)} with a frozen structural reference. {label(response.get('state'))}; "
        + (
            "Opposing pressure failed to extend, then price reclaimed and held the level with a fresh flow turn. "
            if e.get("flow_confirmation_mode") == "LOCAL_STAGED_REVERSAL"
            else ""
        )
        + f"the execution target is {label(target.get('state')).lower()} under the historical-horizon assumption. "
        "Component scores describe the evidence; they do not estimate success probability.",
    )
    field(
        "Invalidation",
        f"Planned stop {s.stop:g}, or failure of the frozen structural premise. "
        "Feed interruptions pause monitoring. No account entry or automatic execution is assumed.",
    )
    at = snap.get("available_ms", v.get("available_ms", s.created_ms))
    return dict(
        allowed_mentions=dict(parse=[]),
        embeds=[
            dict(
                title=f"NEW SETUP · {s.symbol} {s.direction}",
                description=f"**Setup Score {s.quality:.1f}/100 · {s.raw_tier}**\n"
                f"{outcome_line(s)}\n"
                f"{label(s.horizon_profile)} · {s.expected_hold_min / 60:g}–{s.expected_hold_max / 60:g} hours · "
                f"{label(s.family)} · {s.source.capitalize()}",
                url=f"{dashboard_url.rstrip('/')}/#signal/{s.id}",
                color=0x4CC9A4 if s.direction == "LONG" else 0xEF7F86,
                timestamp=datetime.fromtimestamp(at / 1000, UTC).isoformat(),
                fields=fields,
                footer=dict(text=f"{s.id} · Deterministic setup quality; not a win probability"),
            )
        ],
    )
