"""execution-target-v2: nearest viable target in the best measured reach class, the reach
band shown on the card, and the plan's time exit wording."""

from copy import deepcopy

import pytest

from bybit_flow import target_reachability
from bybit_flow.notifications import embed, result_message
from bybit_flow.quality_v22 import prepare_generation
from bybit_flow.target_reachability import TARGET_POLICY, reach_band, select_target

NOW = 120000
READY = dict(state="READY", available_ms=NOW, q75_atr=0.5, q90_atr=1, current_setup_atr=2)


def plan(signal, structural=106, levels=()):
    """Entry 100, stop 99.8, zero costs: a viable target needs at least 100.4 at RR 2.
    With setup ATR 2, REACHABLE is up to 101 and STRETCH up to 102."""
    signal.stop, signal.tp1 = 99.8, structural
    signal.evidence.update(structural_tp1=structural, price_tick="0.01", setup_features=dict(atr=2))
    signal.evidence["level_policy"] = dict(
        available_ms=NOW,
        candidates=[dict(price=p, kind="FROZEN_STRUCTURE", available_ms=NOW) for p in levels],
    )
    signal.risk.update(fee_bps_assumption=0, slippage_bps_assumption=0, funding_reserve_bps=0)
    return signal


def chosen(result):
    return next(r for r in result["choices"] if r["target"] == result["execution_tp1"])


def test_nearest_in_class_beats_farther_candidate_with_higher_rr(signal):
    # 100.6 and the q75 capacity point 101 are both REACHABLE; 101 has the higher RR.
    r = select_target(plan(signal, levels=[100.6]), READY, NOW, 2)
    assert r["execution_tp1"] == 100.6 and r["selection"] == "NEAREST_IN_CLASS"
    farther = next(c for c in r["choices"] if c["target"] == 101)
    assert farther["viable"] and farther["reachability"] == "REACHABLE"
    assert farther["net_rr"] > chosen(r)["net_rr"]


def test_nearest_in_class_beats_farther_candidate_with_better_path(signal, monkeypatch):
    real = target_reachability.path

    def scored(sig, target, price, now):
        return real(sig, target, price, now) | dict(score=95.0 if target == 101 else 10.0)

    monkeypatch.setattr(target_reachability, "path", scored)
    r = select_target(plan(signal, levels=[100.6]), READY, NOW, 2)
    assert {c["target"]: c["path_score"] for c in r["choices"]}[101] == 95.0
    assert r["execution_tp1"] == 100.6


def test_nearest_stretch_when_no_reachable_candidate_is_viable(signal):
    # Minimum RR 6 needs 101.2 or more: only the STRETCH candidates 101.5 and 102 qualify.
    r = select_target(plan(signal, levels=[101.5]), READY, NOW, 6)
    assert r["execution_tp1"] == 101.5 and r["selection"] == "NEAREST_IN_CLASS"
    assert chosen(r)["reachability"] == "STRETCH"


def test_reachable_class_beats_a_nearer_stretch_candidate(signal, monkeypatch):
    real = target_reachability.reachability

    def classed(sig, target, price, capacity, now):
        state = "STRETCH" if target == 100.6 else real(sig, target, price, capacity, now)["state"]
        return real(sig, target, price, capacity, now) | dict(state=state)

    monkeypatch.setattr(target_reachability, "reachability", classed)
    r = select_target(plan(signal, levels=[100.6]), READY, NOW, 2)
    assert r["execution_tp1"] == 101 and chosen(r)["reachability"] == "REACHABLE"


def test_reachable_structural_target_loses_to_a_nearer_reachable_candidate(signal):
    r = select_target(plan(signal, structural=100.9, levels=[100.6]), READY, NOW, 2)
    assert r["execution_tp1"] == 100.6 and r["structural_tp1"] == 100.9


def test_non_viable_nearer_candidates_are_never_chosen(signal):
    # 100.3 is below the minimum RR; nothing nearer than 100.6 qualifies.
    r = select_target(plan(signal, levels=[100.3, 100.6]), READY, NOW, 2)
    assert not next(c for c in r["choices"] if c["target"] == 100.3)["viable"]
    assert r["execution_tp1"] == 100.6
    # A target beyond TP2 is not viable either, however near the class ranking puts it.
    s = plan(deepcopy(signal), levels=[100.6])
    s.tp2 = 100.5
    r = select_target(s, READY, NOW, 2)
    assert r["execution_tp1"] is None and r["state"] == "UNTRADEABLE" and r["selection"] is None


def test_unmeasured_capacity_keeps_the_structural_objective(signal):
    unknown = dict(state="UNKNOWN", available_ms=NOW)
    r = select_target(plan(signal, structural=100.8, levels=[100.6]), unknown, NOW, 2)
    assert r["execution_tp1"] == 100.8 and r["selection"] == "STRUCTURAL_UNMEASURED"
    assert all(c["reachability"] == "UNKNOWN" for c in r["choices"])


def test_unmeasured_capacity_without_viable_structural_uses_the_previous_order(signal):
    # Structural 106 lies beyond TP2 105: the v1 order (path, then RR) picks the higher RR.
    s = plan(signal, structural=106, levels=[100.6, 101.4])
    s.tp2 = 105
    r = select_target(s, dict(state="UNKNOWN", available_ms=NOW), NOW, 2)
    assert r["execution_tp1"] == 101.4 and r["selection"] == "PATH_THEN_RR_UNMEASURED"


def test_policy_name_and_selection_are_recorded(signal):
    r = select_target(plan(signal, levels=[100.6]), READY, NOW, 2)
    assert r["policy"] == TARGET_POLICY == "execution-target-v2"
    assert "Nearest viable candidate in the best measured reach class" in r["assumptions"]
    assert {"structural_tp1", "execution_tp1", "state", "reason", "choices", "assumptions"} <= set(r)


def test_prepare_generation_records_v2_and_never_reselects_a_frozen_target(signal, settings, instrument):
    from test_setup_v22 import NOW as V22_NOW
    from test_setup_v22 import tagged

    fresh, book = tagged(signal, settings, instrument)
    prepare_generation(fresh, [], V22_NOW, settings, instrument, book)
    assert fresh.evidence["production_policies"]["target"] == "execution-target-v2"
    assert fresh.evidence["execution_target"]["policy"] == "execution-target-v2"

    frozen, book = tagged(signal, settings, instrument)
    old = dict(policy="execution-target-v1", execution_tp1=105, state="VIABLE")
    frozen.tp1 = 105
    frozen.evidence["execution_target"] = deepcopy(old)
    before = deepcopy(frozen.evidence)
    prepare_generation(frozen, [], V22_NOW, settings, instrument, book)
    assert frozen.evidence == before and frozen.tp1 == 105
    assert "target" not in frozen.evidence["production_policies"]


# ------------------------------------------------------------------ reach band


def evidence(state="STRETCH", distance=0.8, capacity_state="READY", **capacity):
    """The stored scored shape: the reachability envelope nests under the component."""
    quantiles = dict(q50_atr=0.4, q75_atr=0.6, q90_atr=1.0, samples=182, horizon_minutes=240.0)
    reach = dict(
        state=state,
        target_setup_atr=distance,
        capacity=dict(state=capacity_state, **(quantiles | capacity)),
    )
    return dict(state=state, score=40.0, reachability=reach, path={})


@pytest.mark.parametrize(
    "distance,low,high",
    [
        (0.2, 0.50, 1.00),
        (0.4, 0.50, 1.00),  # Exactly q50.
        (0.5, 0.25, 0.50),
        (0.6, 0.25, 0.50),  # Exactly q75.
        (0.8, 0.10, 0.25),
        (1.0, 0.10, 0.25),  # Exactly q90.
    ],
)
def test_reach_band_reads_the_stored_quantiles(distance, low, high):
    band = reach_band(evidence(distance=distance))
    assert band == dict(low=low, high=high, samples=182, horizon_minutes=240.0)
    # The flat reachability envelope gives the same band.
    assert reach_band(evidence(distance=distance)["reachability"]) == band


@pytest.mark.parametrize(
    "stored",
    [
        evidence(state="UNKNOWN"),
        evidence(state="LOW_REACHABILITY", distance=1.5),
        evidence(capacity_state="UNKNOWN"),
        evidence(distance=None),
        evidence(distance=0.0),
        evidence(q50_atr=None),
        evidence(q90_atr=float("nan")),
        evidence(distance=1.2),  # Beyond q90 although labelled STRETCH: no band is invented.
        {},
        None,
    ],
)
def test_reach_band_is_none_without_measured_evidence(stored):
    assert reach_band(stored) is None


# ------------------------------------------------------------------ cards


def card(signal):
    signal.holding_deadline_ms = 14_400_000
    return embed(signal, "http://localhost")["embeds"][0]


def value(card, name):
    return next(f["value"] for f in card["fields"] if f["name"] == name)


def test_card_states_the_reach_band_and_the_time_exit(signal):
    signal.evidence["target_reachability"] = evidence(distance=0.8)
    c = card(signal)
    assert value(c, "Targets") == (
        "TP1 115\nTP2 120\nA move of TP1's distance from the scored price was covered in 10-25% of 182 comparable 4-hour windows "
        "(how far price moved, not a win rate)"
    )
    assert (
        "Time exit <t:14400:F> (local time): the plan ends there if neither the stop nor TP1 is reached"
        in value(c, "Timing")
    )
    assert "Tracking ends" not in value(c, "Timing")
    assert all(len(f["value"]) <= 1024 for f in c["fields"])


def test_card_says_at_least_half_for_the_top_band(signal):
    signal.evidence["target_reachability"] = evidence(distance=0.3)
    assert "covered in at least half of 182 comparable 4-hour windows" in value(card(signal), "Targets")


def test_card_omits_the_reach_line_when_unknown(signal):
    signal.evidence["target_reachability"] = evidence(state="UNKNOWN")
    assert value(card(signal), "Targets") == "TP1 115\nTP2 120"
    del signal.evidence["target_reachability"]
    assert value(card(signal), "Targets") == "TP1 115\nTP2 120"


def production_card(signal, settings, instrument, stored):
    """The card actually sent for a v2.2 setup, through the public notifications entry point."""
    from test_setup_v22 import NOW as V22_NOW
    from test_setup_v22 import tagged

    from bybit_flow.quality_v22 import apply, enabled

    s, book = tagged(signal, settings, instrument)
    apply(s, 100.01, V22_NOW, minimum_rr=settings.min_net_rr, book=book, settings=settings)
    s.state = "CONFIRMED"
    assert enabled(s)
    if stored is None:
        s.evidence.pop("target_reachability", None)
    else:
        s.evidence["target_reachability"] = stored
    c = embed(s, "http://localhost")["embeds"][0]
    assert "Trade plan" in {f["name"] for f in c["fields"]}  # The v2.2 layout, not the legacy one.
    return s, c


def test_production_card_states_the_reach_band(signal, settings, instrument):
    s, c = production_card(signal, settings, instrument, evidence(distance=0.5))
    assert value(c, "Target") == (
        f"{s.tp1:g}\nA move of TP1's distance from the scored price was covered in 25-50% of 182 comparable 4-hour windows "
        "(how far price moved, not a win rate)"
    )
    assert all(len(f["value"]) <= 1024 for f in c["fields"])


@pytest.mark.parametrize("stored", [evidence(state="UNKNOWN"), None])
def test_production_card_omits_the_reach_line_when_unknown(signal, settings, instrument, stored):
    s, c = production_card(signal, settings, instrument, stored)
    assert value(c, "Target") == f"{s.tp1:g}"
    assert "covered in" not in value(c, "Target")


def test_production_card_states_the_time_exit(signal, settings, instrument):
    s, c = production_card(signal, settings, instrument, None)
    plan = value(c, "Trade plan")
    assert f"time exit <t:{s.holding_deadline_ms // 1000}:f> if neither stop nor TP1 is reached" in plan
    assert "tracking until" not in plan
    assert len(plan) <= 1024


def expired(signal, entered=True, mark=None, horizon="CORE_INTRADAY"):
    signal.state = "EXPIRED"
    signal.horizon_profile = horizon
    signal.coverage.update(tracking_end=True, terminal_reason="Original lifecycle deadline elapsed")
    if entered:
        signal.evidence["observed_entry_ms"] = 100_000
    if mark:
        signal.evidence["expiry_mark"] = mark
    return signal


MARK = dict(
    method="LIVE_EXECUTED_TRADE", mark_price=104, gross_pct=4.0, estimated_net_r=0.7, estimated_net_pct=3.5
)
CLAIM = "neither the stop nor TP1 reached"
UNKNOWN = "Whether the stop or TP1 was reached while price was not observed is unknown."


def test_observed_entered_expiry_result_is_a_time_exit(signal):
    message = result_message(expired(signal, mark=MARK), "http://localhost")["embeds"][0]
    assert message["title"] == "RESULT · TIME EXIT · TESTUSDT LONG"
    assert message["description"].startswith(
        "The holding period ended after price reached the entry zone, with neither the stop nor TP1 "
        "reached. The plan ends at the price at this time exit."
    )
    assert UNKNOWN not in message["description"]
    assert "Estimated +0.70R (+3.50%) at the last observed price 104" in message["description"]
    assert "not an account result" in message["description"]


def test_entered_expiry_without_a_mark_does_not_claim_an_outcome(signal):
    message = result_message(expired(signal), "http://localhost")["embeds"][0]
    assert message["title"] == "RESULT · TIME EXIT · TESTUSDT LONG"
    assert CLAIM not in message["description"]
    assert message["description"].startswith(
        "The holding period ended after price reached the entry zone, and the plan ends here. " + UNKNOWN
    )
    assert (
        "No reliable price near the deadline was available; the result is unknown." in message["description"]
    )


@pytest.mark.parametrize("variant", ["legacy", "tp1_touch"])
def test_unresolved_tp1_evidence_does_not_claim_an_outcome(signal, variant):
    s = expired(signal, mark=MARK, horizon="LEGACY" if variant == "legacy" else "CORE_INTRADAY")
    if variant == "tp1_touch":
        s.evidence["tp1_touch_ms"] = 110_000
    message = result_message(s, "http://localhost")["embeds"][0]
    assert message["title"] == "RESULT · TIME EXIT · TESTUSDT LONG"
    assert CLAIM not in message["description"] and UNKNOWN in message["description"]
    s.coverage["monitoring_event"] = "ended"
    update = value(embed(s, "http://localhost")["embeds"][0], "Update")
    assert CLAIM not in update and UNKNOWN in update


@pytest.mark.asyncio
async def test_paused_monitoring_expiry_after_entry_does_not_claim_an_outcome(signal, settings):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from bybit_flow.scanner import Scanner

    scanner = Scanner.__new__(Scanner)
    scanner.settings, scanner.store, scanner.recorder = settings, Mock(), Mock(healthy=True)
    scanner.api, scanner.context = SimpleNamespace(name="binance"), {}
    scanner.streams = SimpleNamespace(books={}, tapes={})
    scanner.notifier = SimpleNamespace(send_research=AsyncMock(return_value="sent"))
    signal.state, signal.source, signal.horizon_profile = "ALERTED", "binance", "CORE_INTRADAY"
    signal.holding_deadline_ms = 100_000
    signal.evidence["observed_entry_ms"] = 50_000
    await scanner.monitor_alerted(signal, 100_000)
    assert signal.state == "EXPIRED" and "expiry_mark" not in signal.evidence
    c = embed(signal, "http://localhost")["embeds"][0]
    assert c["title"] == "TIME EXIT · TESTUSDT LONG"
    assert CLAIM not in value(c, "Update") and UNKNOWN in value(c, "Update")
    description = result_message(signal, "http://localhost")["embeds"][0]["description"]
    assert CLAIM not in description and UNKNOWN in description


def test_unentered_expiry_result_is_unchanged(signal):
    message = result_message(expired(signal, entered=False), "http://localhost")["embeds"][0]
    assert message["title"] == "RESULT · ENTRY NOT REACHED · TESTUSDT LONG"


def test_edited_card_for_an_observed_entered_expiry_says_time_exit(signal):
    c = embed(expired(signal, mark=MARK), "http://localhost")["embeds"][0]
    assert c["title"] == "TIME EXIT · TESTUSDT LONG"
    assert "Estimated profit +0.70R" in value(c, "At time exit")
    assert "no account exit or fill verified" in value(c, "At time exit")
    # The monitoring 'ended' event of the same expiry uses the same words.
    signal.coverage["monitoring_event"] = "ended"
    c = embed(signal, "http://localhost")["embeds"][0]
    assert c["title"] == "TIME EXIT · TESTUSDT LONG"
    assert value(c, "Update").startswith("Time exit: the holding period ended with neither the stop nor TP1")
    assert "estimate, not an account fill" in value(c, "Update")


def test_edited_card_for_an_unentered_deadline_still_says_tracking_ended(signal):
    c = embed(expired(signal, entered=False), "http://localhost")["embeds"][0]
    assert c["title"] == "TRACKING ENDED · TESTUSDT LONG"
    assert "At tracking end" in {f["name"] for f in c["fields"]}


# ------------------------------------------------------------------ known effects and provenance


def test_short_direction_takes_the_nearest_in_class(signal):
    # SHORT entry 100, stop 100.2: 99.4 and the q75 point 99 are REACHABLE, q90 98 is STRETCH.
    signal.direction = "SHORT"
    s = plan(signal, structural=94, levels=[99.4])
    s.stop, s.tp2 = 100.2, 92
    r = select_target(s, READY, NOW, 2)
    assert r["execution_tp1"] == 99.4 and r["selection"] == "NEAREST_IN_CLASS"
    assert next(c for c in r["choices"] if c["target"] == 99)["viable"]


def test_nearer_target_leaves_less_rr_margin_at_a_chased_price(signal):
    """Known effect: the unchanged minimum-RR check at the executable price fails sooner
    for the nearer target. Same in-zone price, same costs, same stop."""
    from bybit_flow.quality_v211 import entry_quality
    from bybit_flow.risk import execution_cost

    signal.stop, signal.tp1, signal.tp2, signal.zone = 98, 106, 108, (99.4, 100.6)
    signal.evidence.update(
        structural_tp1=106,
        price_tick="0.01",
        setup_features=dict(atr=2),
        level_policy=dict(
            available_ms=NOW,
            candidates=[dict(price=p, kind="FROZEN_STRUCTURE", available_ms=NOW) for p in (104.2, 105)],
        ),
    )
    signal.risk.update(fee_bps_assumption=5.5, slippage_bps_assumption=2, funding_reserve_bps=0)
    capacity = dict(state="READY", available_ms=NOW, q75_atr=3, q90_atr=4, current_setup_atr=2)
    r = select_target(signal, capacity, NOW, 2)
    assert r["execution_tp1"] == 105 and r["selection"] == "NEAREST_IN_CLASS"

    def reasons(target, price):
        signal.tp1 = target
        signal.risk["cost_per_base"] = execution_cost(100, 98, target, 5.5, 2, 0)["cost_per_base"]
        return entry_quality(signal, price, NOW, 2).get("reasons")

    assert reasons(105, 100.0) == [] and reasons(106, 100.0) == []
    assert "RR_DEGRADED" in reasons(105, 100.2)
    assert reasons(106, 100.2) == []


def test_research_payload_records_the_target_policy(signal, settings, instrument):
    import json

    from test_setup_v22 import NOW as V22_NOW
    from test_setup_v22 import tagged

    from bybit_flow.quality_v22 import apply
    from bybit_flow.setup_research import delayed_plan
    from bybit_flow.storage import Store

    s, book = tagged(signal, settings, instrument)
    s.evidence["production_policies"]["target"] = TARGET_POLICY
    s.holding_deadline_ms, s.expected_hold_min, s.trigger_expires_ms = V22_NOW + 300000, 2, V22_NOW + 120000
    apply(s, 100.01, V22_NOW, book=book, settings=settings)
    store = Store(settings.data_dir)
    store.signal(s)
    raw = store.db.execute("SELECT payload FROM setup_path_jobs WHERE signal_id=?", (s.id,)).fetchone()[0]
    payload = json.loads(raw)
    store.close()
    assert payload["target_policy"] == "execution-target-v2"
    later = dict(payload, delivered_ms=V22_NOW, entry=100.01)
    assert delayed_plan(later, {}, 60000)["target_policy"] == "execution-target-v2"
