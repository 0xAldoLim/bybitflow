"""Cost ceiling on the Setup Score: costs above a share of risk grade at most one tier below C."""

import json
from copy import deepcopy

import pytest
from pydantic import ValidationError
from test_setup_v22 import NOW, tagged
from test_v22_delivery import harness, transport_recorder

from bybit_flow import daily_status
from bybit_flow.config import Settings
from bybit_flow.forward_evidence import variants
from bybit_flow.models import Signal
from bybit_flow.quality_v22 import apply
from bybit_flow.scoring import tier
from bybit_flow.setup_scoring import (
    COST_CEILING_POLICY,
    COST_CEILING_SCORE,
    combine,
    cost_ceiling,
    cost_risk_fraction,
    execution,
    score,
    score_before_ceiling,
)
from bybit_flow.v2_evidence import score as v2_score

QUIET_DAY = 20_000 * 86_400_000  # 4 October 2024, UTC midnight.

# Causal market context lifts the shared fixture from grade D to grade C before any ceiling.
ALIGNED = dict(market_alignment_state="MARKET_ALIGNED", available_ms=60000)


def scored(signal, settings, instrument, limit):
    s, b = tagged(signal, settings, instrument)
    s.evidence["market_alignment"] = dict(ALIGNED)
    apply(
        s,
        100.01,
        NOW,
        minimum_rr=settings.min_net_rr,
        book=b,
        settings=settings.model_copy(update=dict(max_cost_risk_fraction=limit)),
    )
    return s


def measured(signal, settings, instrument):
    return scored(signal, settings, instrument, 0).evidence["cost_ceiling"]["cost_risk_fraction"]


def graded_c(s, b, store, notifier):
    """Lift the delivery harness setup to grade C, scored under the current limit."""
    s.evidence["market_alignment"] = dict(ALIGNED)
    apply(s, 100.01, NOW, minimum_rr=notifier.settings.min_net_rr, book=b, settings=notifier.settings)
    store.signal(s)
    notifier.settings.min_alert_tier = "C"
    assert notifier.meets_min_tier(s), "fixture must grade C or better before the ceiling"
    return s.evidence["cost_ceiling"]["cost_risk_fraction"]


def test_cap_is_one_tier_below_c_derived_from_the_tier_table():
    assert COST_CEILING_SCORE == 49.9
    assert tier(COST_CEILING_SCORE) == "D" and tier(COST_CEILING_SCORE + 0.1) == "C"


@pytest.mark.parametrize(
    "fraction,state,capped,grade",
    [
        (0.1999, "WITHIN_LIMIT", 70.0, "B"),
        (0.20, "WITHIN_LIMIT", 70.0, "B"),  # At the limit is not above it.
        (0.2001, "APPLIED", 49.9, "D"),
    ],
)
def test_limit_boundaries(signal, fraction, state, capped, grade):
    quality, row = cost_ceiling(signal, NOW, 70.0, fraction, 0.20)
    assert (quality, row["state"], tier(quality)) == (capped, state, grade)
    assert row["policy"] == COST_CEILING_POLICY == "setup-cost-ceiling-v1"
    assert row["score_before_ceiling"] == 70.0 and row["limit"] == 0.20
    assert row["cost_risk_fraction"] == fraction
    assert row["score_lowered"] is (state == "APPLIED")


def test_score_already_below_the_cap_is_unchanged(signal):
    quality, row = cost_ceiling(signal, NOW, 40.0, 0.5, 0.20)
    assert quality == 40.0 and row["state"] == "APPLIED" and row["score_lowered"] is False


@pytest.mark.parametrize("fraction", [None, float("nan"), float("inf")])
def test_unknown_fraction_is_not_capped(signal, fraction):
    quality, row = cost_ceiling(signal, NOW, 70.0, fraction, 0.20)
    assert quality == 70.0 and row["state"] == "UNKNOWN" and row["cost_risk_fraction"] is None


def test_zero_disables(signal):
    quality, row = cost_ceiling(signal, NOW, 70.0, 5.0, 0)
    assert quality == 70.0 and row["state"] == "DISABLED" and row["limit"] == 0.0


def test_execution_and_ceiling_share_one_fraction(signal, settings, instrument):
    s = scored(signal, settings, instrument, 0.20)
    q = s.evidence["entry_quality"]
    fraction = cost_risk_fraction(s, q)
    assert fraction == q["current_execution_cost_estimate"]["cost_per_base"] / abs(
        q["executable_price"] - s.stop
    )
    assert execution(s, NOW)["cost_risk_fraction"] == fraction
    assert s.evidence["cost_ceiling"]["cost_risk_fraction"] == fraction


def test_ceiling_is_its_own_evidence_object_with_provenance(signal, settings, instrument):
    s = scored(signal, settings, instrument, 0.20)
    row = s.evidence["cost_ceiling"]
    assert "cost_ceiling" not in s.evidence["v22"]
    assert (row["policy"], row["source"], row["symbol"], row["available_ms"]) == (
        "setup-cost-ceiling-v1",
        s.source,
        s.symbol,
        NOW,
    )
    assert row["limit"] == 0.20 and row["state"] == "WITHIN_LIMIT"
    assert row["score_before_ceiling"] == s.quality


def test_full_score_at_and_above_the_measured_limit(signal, settings, instrument):
    fraction = measured(signal, settings, instrument)
    assert 0 < fraction < 1
    off = scored(signal, settings, instrument, 0)
    assert off.quality >= 50, "fixture must grade C or better before the ceiling"
    at = scored(signal, settings, instrument, fraction)
    above = scored(signal, settings, instrument, fraction * 0.999)
    assert at.evidence["cost_ceiling"]["state"] == "WITHIN_LIMIT" and at.quality == off.quality
    v22 = above.evidence["v22"]
    assert above.evidence["cost_ceiling"]["state"] == "APPLIED"
    assert above.quality == v22["setup_score"] == COST_CEILING_SCORE
    assert above.raw_tier == v22["grade"] == "D"
    assert above.evidence["cost_ceiling"]["score_before_ceiling"] == off.quality
    # Evidence and tradeability stay as computed.
    for key in ("evidence_score", "tradeability_score", "confidence_cap"):
        assert v22[key] == off.evidence["v22"][key]
    line = v22["weaknesses"][0]
    assert line.startswith(f"Cost: {fraction:.2f}R of risk, above the ") and line.endswith("graded D at most")
    assert line in above.evidence["score_reasons"]
    assert not any(w.startswith("Cost:") for w in off.evidence["v22"]["weaknesses"])


def test_disabled_score_is_identical_to_the_uncapped_formula(signal, settings, instrument):
    for limit in (0, 1):
        s = scored(signal, settings, instrument, limit)
        v22 = s.evidence["v22"]
        assert s.quality == combine(v22["evidence_score"], v22["tradeability_score"], v22["confidence_cap"])
    # Direct callers that do not pass a limit keep the previous behaviour.
    s = scored(signal, settings, instrument, 0.20)
    copy = deepcopy(s)
    score(copy, True, NOW)
    assert copy.evidence["cost_ceiling"]["state"] == "DISABLED"


def test_unknown_cost_in_a_scored_setup_leaves_the_score_and_says_unknown(signal, settings, instrument):
    s = scored(signal, settings, instrument, 0.20)
    s.evidence["entry_quality"]["current_execution_cost_estimate"]["cost_per_base"] = None
    capped, uncapped = deepcopy(s), deepcopy(s)
    score(capped, True, NOW, cost_limit=1e-9)
    score(uncapped, True, NOW)
    assert capped.evidence["cost_ceiling"]["state"] == "UNKNOWN"
    assert capped.quality == uncapped.quality


@pytest.mark.parametrize("value", [-0.01, 1.01])
def test_invalid_setting_rejected(value):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, max_cost_risk_fraction=value)


def test_setting_default_and_environment(monkeypatch):
    assert Settings(_env_file=None).max_cost_risk_fraction == 0.20
    monkeypatch.setenv("FLOW_MAX_COST_RISK_FRACTION", "0")
    assert Settings(_env_file=None).max_cost_risk_fraction == 0
    monkeypatch.setenv("FLOW_MAX_COST_RISK_FRACTION", "1")
    assert Settings(_env_file=None).max_cost_risk_fraction == 1


async def test_setup_above_the_limit_is_held_with_the_cost_reason(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert s.raw_tier == "D"
    assert await notifier.send_research(s) == "blocked:COST_ABOVE_RISK_LIMIT"
    assert not posts
    blocks = store.get(daily_status.BLOCKS)
    assert blocks[s.id][0] == "COST_ABOVE_RISK_LIMIT"
    report = daily_status.summary(store, notifier.settings, blocks[s.id][1] + 1000)
    assert report["held_back"] == {"COST_ABOVE_RISK_LIMIT": 1}
    assert (
        daily_status.REASONS["COST_ABOVE_RISK_LIMIT"]
        in daily_status.embed(report)["embeds"][0]["description"]
    )
    assert s.evidence["v22"]["weaknesses"][0].startswith("Cost: ")
    store.close()


async def test_setup_below_the_minimum_anyway_keeps_the_grade_reason(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    notifier.settings.min_alert_tier = "SSS"
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert s.evidence["cost_ceiling"]["state"] == "APPLIED"
    # Without the ceiling it would not have met SSS either: the grade is the reason.
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_ALERT_TIER"
    assert store.get(daily_status.BLOCKS)[s.id][0] == "BELOW_MIN_ALERT_TIER"
    store.close()


def claim_rows(store):
    return {
        table: store.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        for table in ("initial_alert_claims", "alert_members", "real_delivery_attempts", "outbox")
    }


def reloaded(store, ident):
    """The scanner reloads each active setup from storage on every pass."""
    return Signal.model_validate_json(
        store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0]
    )


async def test_cost_rise_before_send_is_held_before_any_claim(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    # Stored as grade C; the cost-to-risk limit is exceeded only at the live delivery check.
    notifier.settings.max_cost_risk_fraction = fraction / 2
    assert notifier.meets_min_tier(s)
    assert await notifier.send_research(s) == "blocked:COST_ABOVE_RISK_LIMIT"
    assert not posts
    assert s.raw_tier == "D" and s.quality == COST_CEILING_SCORE
    assert store.get(daily_status.BLOCKS)[s.id][0] == "COST_ABOVE_RISK_LIMIT"
    # No identity claim, cluster membership, delivery attempt or outbox row.
    assert claim_rows(store) == dict(
        initial_alert_claims=0, alert_members=0, real_delivery_attempts=0, outbox=0
    )
    noted = store.get(daily_status.BLOCKS)
    for _ in range(2):  # Later scanner passes start again from the stored grade C.
        again = reloaded(store, s.id)
        assert again.raw_tier != "D"
        changes = store.db.total_changes
        assert await notifier.send_research(again) == "blocked:COST_ABOVE_RISK_LIMIT"
        assert store.db.total_changes == changes
    assert store.get(daily_status.BLOCKS) == noted
    assert claim_rows(store)["real_delivery_attempts"] == 0
    store.close()


async def test_twin_is_not_related_to_a_setup_held_by_the_ceiling(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    twin = deepcopy(s)
    twin.id, twin.family = "twin-recognizer", "breakout_retest"
    store.signal(twin)
    notifier.settings.max_cost_risk_fraction = fraction / 2
    assert await notifier.send_research(s) == "blocked:COST_ABOVE_RISK_LIMIT"
    # Cost falls back within the limit before the twin is checked.
    notifier.settings.max_cost_risk_fraction = 0.20
    assert await notifier.send_research(twin) == "sent"
    card = posts[0]["embeds"][0]
    assert s.id not in json.dumps(posts[0]) and "[" not in card["title"]
    members = {r[0] for r in store.db.execute("SELECT signal_id FROM alert_members")}
    assert s.id not in members
    store.close()


async def test_capped_setup_held_in_the_quiet_window_records_the_cost_reason(
    signal, settings, instrument, monkeypatch
):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    notifier.settings.kill_zone_quiet_minutes = 60
    # 4 October 2024, five minutes before the New York open (13:30 UTC).
    monkeypatch.setattr("bybit_flow.notifications.now_ms", lambda: QUIET_DAY + (13 * 60 + 25) * 60_000)
    assert await notifier.send_research(s) == "blocked:KILL_ZONE_QUIET"
    assert store.get(daily_status.BLOCKS)[s.id][0] == "COST_ABOVE_RISK_LIMIT"
    store.close()


async def test_gated_setup_keeps_the_grade_reason(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert s.evidence["cost_ceiling"]["score_lowered"]
    s.gates = ["TARGET_GEOMETRY_UNTRADEABLE"]  # A rejected setup is held by its gate, not its cost.
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_ALERT_TIER"
    assert store.get(daily_status.BLOCKS)[s.id][0] == "BELOW_MIN_ALERT_TIER"
    store.close()


async def test_outcome_grade_source_never_names_the_cost_ceiling(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert notifier.grade_block(s) == "COST_ABOVE_RISK_LIMIT"
    # With the outcome grade deciding delivery, the Setup Score ceiling is never the reason.
    notifier.settings.grade_source = "outcome"
    s.evidence["outcome_grade"] = dict(grade="A")
    assert notifier.grade_block(s) == "BELOW_MIN_ALERT_TIER"
    store.close()


def test_v2_evidence_dispatch_passes_the_limit(signal, settings, instrument):
    s = scored(signal, settings, instrument, 0)
    fraction = s.evidence["cost_ceiling"]["cost_risk_fraction"]
    v2_score(s, True, NOW, cost_limit=fraction / 2)
    assert s.evidence["cost_ceiling"]["state"] == "APPLIED"
    assert s.evidence["cost_ceiling"]["limit"] == fraction / 2
    assert s.quality == COST_CEILING_SCORE


def test_research_variants_use_the_score_before_the_ceiling(signal, settings, instrument):
    fraction = measured(signal, settings, instrument)
    off = scored(signal, settings, instrument, 0)
    capped = scored(signal, settings, instrument, fraction / 2)
    uncapped = off.quality
    assert capped.quality == COST_CEILING_SCORE < uncapped
    v22 = capped.evidence["v22"]
    ablations = v22["research_ablations"]
    # v22_full equals an ablation that removes nothing: the uncapped formula.
    nothing_removed = combine(v22["evidence_score"], v22["tradeability_score"], v22["confidence_cap"])
    assert ablations["variants"]["v22_full"]["score"] == nothing_removed == uncapped
    assert ablations["variants"] == off.evidence["v22"]["research_ablations"]["variants"]
    assert ablations["cost_ceiling"]["state"] == "APPLIED"
    assert ablations["cost_ceiling"]["limit"] == fraction / 2
    assert ablations["cost_ceiling"]["delivered_score"] == COST_CEILING_SCORE
    forward = variants(capped, NOW)
    assert forward["v22_actual"]["score"] == uncapped
    assert forward == variants(off, NOW)


def test_research_rows_are_unchanged_when_the_ceiling_does_not_apply(signal, settings, instrument):
    off = scored(signal, settings, instrument, 0)
    within = scored(signal, settings, instrument, 0.20)
    assert within.evidence["cost_ceiling"]["state"] == "WITHIN_LIMIT"
    assert within.evidence["v22"]["research_ablations"] == off.evidence["v22"]["research_ablations"]
    assert "cost_ceiling" not in within.evidence["v22"]["research_ablations"]
    assert variants(within, NOW) == variants(off, NOW)
    assert variants(within, NOW)["v22_actual"]["score"] == within.quality


def test_pre_change_rows_without_a_record_keep_their_stored_score(signal, settings, instrument):
    s = scored(signal, settings, instrument, 0.20)
    s.evidence.pop("cost_ceiling")
    s.quality = 61.5
    assert score_before_ceiling(s) == 61.5
    assert variants(s, NOW)["v22_actual"]["score"] == 61.5


async def delivered_alert(signal, settings, instrument, monkeypatch):
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    fraction = graded_c(s, b, store, notifier)
    assert await notifier.send_research(s) == "sent"
    s.state = "ALERTED"
    store.signal(s)
    return s, b, store, runtime, notifier, posts, fraction


def stored_grade(store, ident):
    saved = json.loads(store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0])
    e = saved["evidence"]
    return (
        saved["quality"],
        saved["raw_tier"],
        e["v22"],
        e["score_reasons"],
        e.get("cost_ceiling", "ABSENT"),
    )


async def test_delivered_setup_rescored_over_the_limit_keeps_its_stored_grade(
    signal, settings, instrument, monkeypatch
):
    s, b, store, runtime, notifier, posts, fraction = await delivered_alert(
        signal, settings, instrument, monkeypatch
    )
    delivered = stored_grade(store, s.id)
    assert delivered[4]["state"] == "WITHIN_LIMIT"
    # A later re-score over the limit, then a save, must not re-grade the delivered alert.
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert s.evidence["cost_ceiling"]["state"] == "APPLIED" and s.raw_tier == "D"
    store.signal(s)
    assert stored_grade(store, s.id) == delivered
    # Lifecycle monitoring and follow-ups keep working on the delivered grade.
    await runtime.observe_health(s, deepcopy(s.evidence["flow"]), b.features(NOW), True, b, NOW)
    assert await notifier.send_research(s, update=True) == "sent"
    assert len(posts) == 2
    assert stored_grade(store, s.id) == delivered
    assert s.id not in store.get(daily_status.BLOCKS, {})
    store.close()


async def test_alert_delivered_before_the_ceiling_existed_gets_no_record(
    signal, settings, instrument, monkeypatch
):
    s, b, store, runtime, notifier, posts, fraction = await delivered_alert(
        signal, settings, instrument, monkeypatch
    )
    # Make the stored row look like one delivered before this change: no cost_ceiling.
    saved = json.loads(store.db.execute("SELECT payload FROM signals WHERE id=?", (s.id,)).fetchone()[0])
    saved["evidence"].pop("cost_ceiling")
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(saved), s.id))
    before = stored_grade(store, s.id)
    assert before[4] == "ABSENT"
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    store.signal(s)
    assert stored_grade(store, s.id) == before
    assert "cost_ceiling" not in s.evidence
    store.close()


def enrolled(signal, settings, instrument, limit, folder):
    """A confirmed setup saved once, as the scanner does, enrolling it in forward research."""
    from bybit_flow.forward_evidence import initialize as initialize_forward
    from bybit_flow.forward_power import initialize as initialize_power
    from bybit_flow.storage import Store

    store = Store(settings.data_dir / folder)
    initialize_forward(store, 0)
    initialize_power(store, 0)
    s = scored(signal, settings, instrument, limit)
    store.signal(s)
    raw = store.db.execute("SELECT id,payload FROM policy_opportunities").fetchone()
    assert raw, "the setup must enroll in forward research"
    job = store.db.execute("SELECT payload FROM setup_path_jobs WHERE signal_id=?", (s.id,)).fetchone()
    return s, store, raw[0], json.loads(raw[1]), json.loads(job[0])


def test_forward_research_rows_store_the_score_before_the_ceiling(signal, settings, instrument, monkeypatch):
    from bybit_flow import forward_power, forward_stats

    fraction = measured(signal, settings, instrument)
    s, store, ident, row, job = enrolled(signal, settings, instrument, fraction / 2, "capped")
    uncapped = s.evidence["cost_ceiling"]["score_before_ceiling"]
    assert s.quality == COST_CEILING_SCORE < uncapped
    assert row["score"] == row["variants"]["v22_actual"]["score"] == uncapped
    assert row["frozen_path"]["score"] == job["score"] == uncapped
    assert row["cost_ceiling"]["state"] == "APPLIED"
    assert row["cost_ceiling"]["delivered_score"] == COST_CEILING_SCORE
    # The score/outcome correlation reads the stored row's score.
    with store.db:
        store.db.execute(
            "INSERT INTO policy_results VALUES(?,?,?,?,?)",
            (
                ident,
                "v22_actual",
                "verified_prints",
                NOW,
                json.dumps(dict(accepted=True, complete=True, net_r=1.0)),
            ),
        )
    seen = []

    def correlation(values, *args):
        seen.extend(values)
        return dict(status="CAPTURED")

    monkeypatch.setattr(forward_stats, "correlation", correlation)
    forward_power.report_section(store, NOW + 1)
    assert [v["score"] for v in seen] == [uncapped]
    store.close()


def test_forward_research_rows_are_unchanged_when_the_ceiling_does_not_apply(signal, settings, instrument):
    s0, off_store, _, off, off_job = enrolled(signal, settings, instrument, 0, "off")
    s1, within_store, _, within, within_job = enrolled(signal, settings, instrument, 0.20, "within")
    assert s1.evidence["cost_ceiling"]["state"] == "WITHIN_LIMIT"
    assert within["score"] == s1.quality and "cost_ceiling" not in within
    assert json.dumps(within, sort_keys=True) == json.dumps(off, sort_keys=True)
    assert within_job == off_job
    off_store.close()
    within_store.close()


def test_structure_control_rows_store_the_score_before_the_ceiling(signal, settings, instrument):
    from bybit_flow.forward_power import initialize as initialize_power
    from bybit_flow.storage import Store

    store = Store(settings.data_dir / "control")
    initialize_power(store, 0)
    s, b = tagged(signal, settings, instrument)
    s.id = "control-signal"
    s.evidence["flow_confirmed"] = False
    s.gates = ["executed order flow did not confirm family trigger"]
    apply(s, 100.01, NOW, book=b, settings=settings)
    store.signal(s)
    row = json.loads(store.db.execute("SELECT payload FROM structure_controls").fetchone()[0])
    # Without confirmed flow the confidence cap is 0, so both scores are 0 here; the row
    # follows the record's score before the ceiling.
    assert row["score"] == s.evidence["cost_ceiling"]["score_before_ceiling"]
    store.close()
