"""Plain outcome record of the alerts actually delivered to Discord.

Read-only. It answers one question the score cannot answer by itself: of the
setups that were sent, how many reached the planned target, how many reached
the planned stop, and how many simply ran out of time, split by grade.
Observed public prices only: no fills, fees or account results are implied.
Net R is an estimate after each plan's own assumed costs, never a fill.
"""

import json
import math
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from types import SimpleNamespace

TIERS = ("SSS", "SS", "S", "A", "B", "C", "D", "E", "F")
GROUPS = ("tier", "outcome_grade", "hypothesis", "family", "horizon", "symbol", "rule")
BASIS = (
    "Alerts with a sent initial Discord receipt; observed public prices, not account fills. "
    "Net R is an estimate after assumed costs. Not a validation: only `bybit-flow acceptance run` "
    "tests a rule."
)
NET_R_NOTE = (
    "Net R counts entered setups only (an entry-zone trade was observed): planned target or stop "
    "level minus the plan's assumed round-trip cost, in units of the planned stop distance; an "
    "entered setup that expired uses its recorded expiry estimate. Entered setups without a "
    "recorded cost or estimate are counted as unknown and left out of the totals."
)
RULE_NOTE = (
    "The definitions differ, so the rates are not directly comparable. Replay hit rate: +1R reached "
    "before -1R on public 5-minute candles (acceptance replay, structure only). Live: the planned "
    "first target at the planned reward:risk against the planned stop, on public trades. Live data "
    "does not record whether +1R was reached before a stop, so the replay definition is not "
    "computed for live alerts."
)


def outcome(state, reason):
    if state == "RESOLVED":
        return "target"
    if state == "INVALIDATED":
        return "stop" if "stop" in (reason or "").lower() else "invalidated"
    if state == "EXPIRED":
        return "expired"
    return "open"


def estimate(s, result):
    """(entered, estimated net R) of one delivered plan; the estimate is None when unknown.

    Uses the cost the plan froze at alert time (`risk.cost_per_base`, the same reserve the
    expiry mark subtracts) and, for an expired entered setup, the stored expiry estimate.
    """
    evidence = s.get("evidence") or {}
    if evidence.get("observed_entry_ms") is None:
        return False, None
    if result == "expired":
        value = (evidence.get("expiry_mark") or {}).get("estimated_net_r")
        finite = isinstance(value, (int, float)) and math.isfinite(value)
        return True, float(value) if finite else None
    if result not in ("target", "stop"):
        return True, None
    try:
        entry, stop = float(s["entry"]), float(s["stop"])
        level = float(s["tp1"] if result == "target" else s["stop"])
        cost = float((s.get("risk") or {})["cost_per_base"])
    except (KeyError, TypeError, ValueError):
        return True, None
    distance = abs(entry - stop)
    if not all(math.isfinite(x) for x in (entry, level, cost, distance)) or distance <= 0 or cost < 0:
        return True, None
    move = (1 if s.get("direction") == "LONG" else -1) * (level - entry)
    return True, (move - cost) / distance


class Tally:
    def __init__(self):
        self.counts, self.rr, self.net = Counter(), [], []
        self.entered = self.unknown = 0

    def add(self, result, planned, entered, net):
        self.counts[result] += 1
        if planned:
            self.rr.append(planned)
        self.entered += entered
        if net is not None:
            self.net.append(net)
        elif entered and result != "open":
            self.unknown += 1


def _row(tally):
    counts, planned_rr = tally.counts, tally.rr
    resolved = counts["target"] + counts["stop"]
    rate = counts["target"] / resolved if resolved else None
    rr = sum(planned_rr) / len(planned_rr) if planned_rr else None
    # Hit rate needed for zero expectancy at the average planned reward:risk.
    breakeven = 1 / (1 + rr) if rr and rr > 0 else None
    interval = None
    if resolved:
        # Wilson 95% interval: honest about small samples.
        z, p = 1.96, rate
        centre = (p + z * z / (2 * resolved)) / (1 + z * z / resolved)
        half = z * math.sqrt(p * (1 - p) / resolved + z * z / (4 * resolved**2)) / (1 + z * z / resolved)
        interval = [round(max(0, centre - half), 3), round(min(1, centre + half), 3)]
    alerts = sum(counts.values())
    return dict(
        alerts=alerts,
        **{k: counts[k] for k in ("target", "stop", "expired", "invalidated", "open")},
        target_rate_of_resolved=round(rate, 3) if rate is not None else None,
        target_rate_95ci=interval,
        average_planned_rr=round(rr, 2) if rr else None,
        breakeven_target_rate=round(breakeven, 3) if breakeven else None,
        gross_r_before_costs=round(counts["target"] * rr - counts["stop"], 1) if rr else None,
        verdict=verdict(interval, breakeven, resolved),
        delivered=alerts,
        entered=tally.entered,
        net_r_estimated=len(tally.net),
        net_r_unknown=tally.unknown,
        net_r_estimate_total=round(sum(tally.net), 2) if tally.net else None,
        net_r_estimate_average=round(sum(tally.net) / len(tally.net), 3) if tally.net else None,
    )


def verdict(interval, breakeven, resolved):
    if not resolved or resolved < 30 or breakeven is None:
        return "INSUFFICIENT SAMPLE"
    if interval[1] < breakeven:
        return "BELOW BREAKEVEN"
    if interval[0] > breakeven:
        return "ABOVE BREAKEVEN"
    return "INCONCLUSIVE"


def replay_evidence(rule, report):
    """The acceptance replay's figures for one HORIZON|family rule, as recorded."""
    from .acceptance import rule_evidence

    horizon, _, family = rule.partition("|")
    found = rule_evidence(SimpleNamespace(horizon_profile=horizon, family=family), report)
    keep = ("verdict", "n", "hit_rate", "plan_net_r", "holdout_net_r", "protocol")
    return {k: found[k] for k in keep if k in found}


def acceptance_summary(report):
    if not report:
        return dict(available=False, accepted=[])
    return dict(
        available=True,
        protocol=report.get("protocol"),
        generated_ms=report.get("generated_ms"),
        accepted=list(report.get("accepted") or []),
    )


def scorecard(store, since_ms=0, report=None):
    """Group delivered initial alerts by grade, family, horizon, symbol and rule."""
    if report is None:
        from .acceptance import REPORT_FILE, _load

        try:
            report = _load(REPORT_FILE)
        except (ValueError, OSError):  # Corrupt or unreadable: unavailable, never "accepted".
            report = None
        report = report or {}
    groups = {name: defaultdict(Tally) for name in GROUPS}
    total = Tally()
    # Start from the small outbox, then read each delivered signal by primary key.
    delivered = [
        row[0]
        for row in store.db.execute(
            "SELECT DISTINCT signal_id FROM outbox WHERE key LIKE '%:initial' AND status='sent'"
        )
    ]
    rows = []
    for ident in delivered:
        row = store.db.execute(
            "SELECT id,state,payload,symbol FROM signals WHERE id=? AND created_ms>=?", (ident, since_ms)
        ).fetchone()
        if row:
            rows.append(row)
    for signal_id, state, payload, symbol in rows:
        s = json.loads(payload)
        last = store.db.execute(
            "SELECT state,reason FROM transitions WHERE signal_id=? AND state IN "
            "('INVALIDATED','RESOLVED','EXPIRED') ORDER BY at_ms DESC,id DESC LIMIT 1",
            (signal_id,),
        ).fetchone()
        result = outcome(*(last or (state, "")))
        sign = 1 if s.get("direction") == "LONG" else -1
        risk = sign * (s["entry"] - s["stop"])
        planned = sign * (s["tp1"] - s["entry"]) / risk if risk > 0 else None
        entered, net = estimate(s, result)
        keys = dict(
            tier=s.get("raw_tier") or "F",
            family=s.get("family") or "unknown",
            horizon=s.get("horizon_profile") or "LEGACY",
            symbol=s.get("symbol") or symbol or "unknown",
        )
        keys["rule"] = f"{keys['horizon']}|{keys['family']}"
        measured = ((s.get("evidence") or {}).get("outcome_grade") or {}).get("grade")
        if measured:  # Recorded on alerts delivered since the outcome grade existed.
            keys["outcome_grade"] = measured
        tags = (s.get("evidence") or {}).get("forward_hypotheses") or {}
        for tag, value in tags.items():  # An alert counts under every tag it carries, true or false.
            label = tag if value else "not " + tag
            groups["hypothesis"][label].add(result, planned, entered, net)
        total.add(result, planned, entered, net)
        for name, key in keys.items():
            groups[name][key].add(result, planned, entered, net)
    order = {t: i for i, t in enumerate(TIERS)}
    card = dict(
        basis=BASIS,
        note="Expired alerts are neither wins nor losses. Target rate uses resolved alerts only.",
        net_r_note=NET_R_NOTE,
        since_ms=since_ms,
        all=_row(total),
        **{
            "by_" + name: {
                key: _row(groups[name][key])
                for key in sorted(groups[name], key=lambda k: (order.get(k, 99), k))
            }
            for name in GROUPS
        },
    )
    card["rule_comparison_note"] = RULE_NOTE
    card["rule_comparison"] = {
        rule: dict(
            live={
                k: row[k]
                for k in (
                    "delivered",
                    "entered",
                    "target",
                    "stop",
                    "expired",
                    "target_rate_of_resolved",
                    "average_planned_rr",
                    "net_r_estimate_average",
                )
            },
            replay=replay_evidence(rule, report),
        )
        for rule, row in card["by_rule"].items()
    }
    card["acceptance"] = acceptance_summary(report)
    return card


def read_only(root, since_ms=0):
    """Scorecard from a private read-only connection, for use off the event loop."""
    db = sqlite3.connect((Path(root) / "research.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return scorecard(SimpleNamespace(db=db), since_ms)
    finally:
        db.close()


def render(report):
    lines = [report["basis"], report["note"], report.get("net_r_note", ""), ""]
    header = (
        f"{'':22s}{'alerts':>7}{'entered':>8}{'target':>8}{'stop':>6}{'expired':>9}"
        f"{'hit%':>7}{'need%':>7}{'netR est':>10}  verdict"
    )

    def line(name, row):
        rate, need = row["target_rate_of_resolved"], row["breakeven_target_rate"]
        net = row.get("net_r_estimate_total")
        return (
            f"{name:22s}{row['alerts']:>7}{row.get('entered', 0):>8}{row['target']:>8}{row['stop']:>6}"
            f"{row['expired']:>9}"
            f"{'' if rate is None else f'{100 * rate:.0f}':>7}{'' if need is None else f'{100 * need:.0f}':>7}"
            f"{'' if net is None else f'{net:+.2f}':>10}  {row['verdict']}"
        )

    lines += [header, line("ALL DELIVERED", report["all"])]
    for section in ("by_tier", "by_outcome_grade", "by_hypothesis", "by_family", "by_horizon", "by_symbol"):
        if not report.get(section):
            continue
        lines += ["", section.replace("_", " ").upper()]
        lines += [line(key, row) for key, row in report[section].items()]
    if report.get("rule_comparison"):
        lines += ["", "RULES: LIVE VS ACCEPTANCE REPLAY", report["rule_comparison_note"]]
        lines.append(
            f"{'':40s}{'live':>6}{'target':>8}{'stop':>6}{'expired':>9}{'live tgt%':>11}"
            f"{'replay n':>10}{'replay +1R%':>13}  replay verdict"
        )
        for rule, row in report["rule_comparison"].items():
            live, replay = row["live"], row["replay"]
            rate, hit = live["target_rate_of_resolved"], replay.get("hit_rate")
            lines.append(
                f"{rule:40s}{live['delivered']:>6}{live['target']:>8}{live['stop']:>6}{live['expired']:>9}"
                f"{'' if rate is None else f'{100 * rate:.0f}':>11}{replay.get('n', ''):>10}"
                f"{'' if hit is None else f'{100 * hit:.1f}':>13}  {replay.get('verdict', 'NOT_EVALUATED')}"
            )
    accepted = (report.get("acceptance") or {}).get("accepted")
    if report.get("acceptance"):
        lines += ["", "ACCEPTED by the acceptance test: " + (", ".join(accepted) or "none")]
    return "\n".join(lines)
