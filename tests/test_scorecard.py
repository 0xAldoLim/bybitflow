import json

import httpx
import pytest
from pydantic import SecretStr

from bybit_flow.notifications import Notifier
from bybit_flow.scorecard import outcome, render, scorecard, verdict
from bybit_flow.storage import Store


def add(store, ident, tier, state, reason, sent=True):
    payload = dict(
        id=ident,
        direction="LONG",
        entry=100,
        stop=99,
        tp1=103,
        raw_tier=tier,
        family="liquidity_sweep",
        horizon_profile="CORE_INTRADAY",
    )
    with store.db:
        store.db.execute(
            "INSERT INTO signals VALUES(?,?,?,?,?)", (ident, "TESTUSDT", 1000, state, json.dumps(payload))
        )
        store.db.execute(
            "INSERT INTO transitions(signal_id,at_ms,state,reason) VALUES(?,?,?,?)",
            (ident, 2000, state, reason),
        )
        if sent:
            store.db.execute(
                "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
                (f"research:{ident}:initial", ident, "sent", "{}", "1", 1500),
            )


def test_outcome_classification():
    assert outcome("RESOLVED", "PLANNED_TARGET_CROSSED") == "target"
    assert outcome("INVALIDATED", "PLANNED_STOP_CROSSED") == "stop"
    assert outcome("INVALIDATED", "Stop observed during downtime") == "stop"
    assert outcome("INVALIDATED", "Required live feed lost") == "invalidated"
    assert outcome("EXPIRED", "Tracking period ended") == "expired"
    assert outcome("ALERTED", "") == "open"


def test_scorecard_counts_only_delivered_alerts_by_grade(settings):
    store = Store(settings.data_dir)
    add(store, "a", "B", "RESOLVED", "PLANNED_TARGET_CROSSED")
    add(store, "b", "B", "INVALIDATED", "PLANNED_STOP_CROSSED")
    add(store, "c", "B", "EXPIRED", "Tracking period ended")
    add(store, "d", "D", "INVALIDATED", "PLANNED_STOP_CROSSED")
    add(store, "never-sent", "A", "RESOLVED", "PLANNED_TARGET_CROSSED", sent=False)
    report = scorecard(store)
    assert report["all"]["alerts"] == 4
    b = report["by_tier"]["B"]
    assert (b["target"], b["stop"], b["expired"]) == (1, 1, 1)
    assert b["target_rate_of_resolved"] == 0.5
    assert b["average_planned_rr"] == 3.0 and b["breakeven_target_rate"] == 0.25
    assert b["gross_r_before_costs"] == 2.0
    assert b["verdict"] == "INSUFFICIENT SAMPLE"
    assert "A" not in report["by_tier"] and list(report["by_tier"]) == ["B", "D"]
    text = render(report)
    assert "ALL DELIVERED" in text and "BY TIER" in text


def test_verdict_needs_a_sample_and_respects_the_interval():
    assert verdict([0.05, 0.15], 0.25, 149) == "BELOW BREAKEVEN"
    assert verdict([0.30, 0.45], 0.25, 149) == "ABOVE BREAKEVEN"
    assert verdict([0.20, 0.30], 0.25, 149) == "INCONCLUSIVE"
    assert verdict([0.0, 0.2], 0.25, 12) == "INSUFFICIENT SAMPLE"


@pytest.mark.parametrize(
    "minimum,grade,expected",
    [
        ("C", "D", "blocked:BELOW_MIN_ALERT_TIER"),
        ("C", "F", "blocked:BELOW_MIN_ALERT_TIER"),
        ("C", "C", "sent"),
        ("C", "A", "sent"),
        ("A", "B", "blocked:BELOW_MIN_ALERT_TIER"),
        ("F", "F", "sent"),
    ],
)
async def test_minimum_grade_decides_initial_delivery(
    settings, signal, notification_clock, minimum, grade, expected
):
    cfg = settings.model_copy(
        update={
            "research_alerts": True,
            "min_alert_tier": minimum,
            "research_webhook": SecretStr("https://discord.com/api/webhooks/mock/test"),
        }
    )
    signal.raw_tier, signal.final_tier, signal.state = grade, "RESEARCH", "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(200, json={"id": "mock-id"})

    notifier = Notifier(cfg, store, httpx.MockTransport(handle))
    assert await notifier.send_research(signal) == expected
    assert bool(calls) == (expected == "sent")


def test_default_minimum_grade_is_c():
    from bybit_flow.config import Settings

    assert Settings(_env_file=None).min_alert_tier == "C"


def test_scorecard_groups_by_recorded_hypothesis_tags(settings):
    store = Store(settings.data_dir)
    add(store, "a", "B", "RESOLVED", "PLANNED_TARGET_CROSSED")
    add(store, "b", "B", "INVALIDATED", "PLANNED_STOP_CROSSED")
    add(store, "c", "B", "EXPIRED", "Tracking period ended")
    for ident, tags in (("a", {"absorption_with_trade": True}), ("b", {"absorption_with_trade": False})):
        payload = json.loads(
            store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0]
        )
        payload["evidence"] = {"forward_hypotheses": tags}
        with store.db:
            store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), ident))
    report = scorecard(store)
    assert report["by_hypothesis"]["absorption_with_trade"]["target"] == 1
    assert report["by_hypothesis"]["not absorption_with_trade"]["stop"] == 1
    assert sum(row["alerts"] for row in report["by_hypothesis"].values()) == 2  # Untagged alert is absent.
    assert "BY HYPOTHESIS" in render(report)


EXISTING_ROW_KEYS = {
    "alerts",
    "target",
    "stop",
    "expired",
    "invalidated",
    "open",
    "target_rate_of_resolved",
    "target_rate_95ci",
    "average_planned_rr",
    "breakeven_target_rate",
    "gross_r_before_costs",
    "verdict",
}


def enrich(store, ident, symbol="TESTUSDT", **evidence):
    payload = json.loads(store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0])
    payload.update(symbol=symbol, risk={"cost_per_base": 0.2})
    payload["evidence"] = evidence
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), ident))


REPLAY = {
    "protocol": "barrier-acceptance-v1",
    "generated_ms": 5,
    "accepted": [],
    "segments": {
        "CORE_INTRADAY|liquidity_sweep|as_published": {
            "verdict": "REJECTED",
            "all": {"n": 900, "hit_rate": 0.47, "plan_net_r": -0.08},
            "holdout": {"plan_net_r": -0.1},
        }
    },
}


def test_scorecard_net_r_after_assumed_costs_matches_hand_computation(settings):
    store = Store(settings.data_dir)
    add(store, "a", "B", "RESOLVED", "PLANNED_TARGET_CROSSED")
    add(store, "b", "B", "INVALIDATED", "PLANNED_STOP_CROSSED")
    add(store, "c", "B", "EXPIRED", "Tracking period ended")
    add(store, "d", "B", "EXPIRED", "Tracking period ended")  # Never entered: no R at all.
    add(store, "e", "B", "INVALIDATED", "PLANNED_STOP_CROSSED")  # Entered, cost not recorded.
    add(store, "never-sent", "B", "RESOLVED", "PLANNED_TARGET_CROSSED", sent=False)
    enrich(store, "a", "AAAUSDT", observed_entry_ms=1100)
    enrich(store, "b", "BBBUSDT", observed_entry_ms=1100)
    enrich(store, "c", "AAAUSDT", observed_entry_ms=1100, expiry_mark={"estimated_net_r": 0.5})
    enrich(store, "d", "AAAUSDT")
    enrich(store, "never-sent", "AAAUSDT", observed_entry_ms=1100)
    payload = json.loads(store.db.execute("SELECT payload FROM signals WHERE id='e'").fetchone()[0])
    payload["evidence"] = {"observed_entry_ms": 1100}
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id='e'", (json.dumps(payload),))
    report = scorecard(store, report=REPLAY)
    row = report["all"]
    # Entry 100, stop 99, TP1 103, assumed cost 0.2 per unit: target (3 - 0.2) / 1 = +2.8R,
    # stop (-1 - 0.2) / 1 = -1.2R, expiry estimate +0.5R. Total +2.1R over 3, average +0.7R.
    assert (row["delivered"], row["entered"], row["target"], row["stop"], row["expired"]) == (5, 4, 1, 2, 2)
    assert row["net_r_estimate_total"] == 2.1 and row["net_r_estimate_average"] == 0.7
    assert row["net_r_estimated"] == 3 and row["net_r_unknown"] == 1
    assert EXISTING_ROW_KEYS <= set(row) and row["alerts"] == 5
    assert row["gross_r_before_costs"] == 1.0  # Unchanged meaning: 1 target x 3R - 2 stops, before costs.
    assert set(report["by_symbol"]) == {"AAAUSDT", "BBBUSDT", "TESTUSDT"}
    aaa = report["by_symbol"]["AAAUSDT"]
    assert (aaa["delivered"], aaa["entered"], aaa["target"], aaa["expired"]) == (3, 2, 1, 2)
    assert aaa["net_r_estimate_total"] == 3.3
    assert report["by_symbol"]["BBBUSDT"]["net_r_estimate_total"] == -1.2
    for key in ("basis", "note", "since_ms", "all", "by_tier", "by_outcome_grade", "by_hypothesis"):
        assert key in report
    assert {"by_family", "by_horizon"} <= set(report)
    for words in ("public prices", "not account fills", "assumed costs", "Not a validation"):
        assert words in report["basis"]
    text = render(report)
    assert "BY SYMBOL" in text and "+2.10" in text and "ACCEPTED by the acceptance test: none" in text


def test_scorecard_sets_live_counts_beside_the_replay_with_both_definitions(settings):
    store = Store(settings.data_dir)
    add(store, "a", "B", "RESOLVED", "PLANNED_TARGET_CROSSED")
    add(store, "b", "B", "INVALIDATED", "PLANNED_STOP_CROSSED")
    report = scorecard(store, report=REPLAY)
    rule = report["rule_comparison"]["CORE_INTRADAY|liquidity_sweep"]
    assert rule["replay"] == {
        "verdict": "REJECTED",
        "n": 900,
        "hit_rate": 0.47,
        "plan_net_r": -0.08,
        "holdout_net_r": -0.1,
        "protocol": "barrier-acceptance-v1",
    }
    assert (rule["live"]["delivered"], rule["live"]["target"], rule["live"]["stop"]) == (1 + 1, 1, 1)
    assert rule["live"]["target_rate_of_resolved"] == 0.5
    assert "+1R reached before -1R" in report["rule_comparison_note"]
    assert "not directly comparable" in report["rule_comparison_note"]
    assert report["acceptance"] == dict(
        available=True, protocol="barrier-acceptance-v1", generated_ms=5, accepted=[]
    )
    unknown = scorecard(store, report={"protocol": "p", "generated_ms": 1, "accepted": [], "segments": {}})
    assert unknown["rule_comparison"]["CORE_INTRADAY|liquidity_sweep"]["replay"]["verdict"] == "NOT_EVALUATED"
    assert "RULES: LIVE VS ACCEPTANCE REPLAY" in render(report)


def test_scorecard_api_requires_auth_bounds_days_and_returns_the_report(settings):
    from fastapi.testclient import TestClient

    from bybit_flow.app import create_app

    cfg = settings.model_copy(update={"admin_token": SecretStr("test-password")})
    with TestClient(create_app(cfg)) as client:
        assert client.get("/api/scorecard").status_code == 401
        auth = ("research", "test-password")
        assert client.get("/api/scorecard?days=0", auth=auth).status_code == 422
        assert client.get("/api/scorecard?days=366", auth=auth).status_code == 422
        response = client.get("/api/scorecard", auth=auth)
        assert response.status_code == 200
        body = response.json()
        assert body["days"] == 30 and body["all"]["delivered"] == 0
        assert {"basis", "by_family", "by_tier", "by_symbol", "rule_comparison", "acceptance"} <= set(body)
        assert client.get("/api/scorecard?days=365", auth=auth).json()["days"] == 365


def test_scorecard_net_r_for_a_short_plan(settings):
    store = Store(settings.data_dir)
    for ident, state, reason in (
        ("st", "RESOLVED", "PLANNED_TARGET_CROSSED"),
        ("ss", "INVALIDATED", "PLANNED_STOP_CROSSED"),
    ):
        add(store, ident, "B", state, reason)
        payload = json.loads(
            store.db.execute("SELECT payload FROM signals WHERE id=?", (ident,)).fetchone()[0]
        )
        payload.update(
            direction="SHORT",
            entry=100,
            stop=102,
            tp1=95,
            risk={"cost_per_base": 0.3},
            evidence={"observed_entry_ms": 1100},
        )
        with store.db:
            store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), ident))
    row = scorecard(store, report=REPLAY)["all"]
    # Short, entry 100, stop 102 (risk 2), TP1 95, cost 0.3: target (5 - 0.3) / 2 = +2.35R,
    # stop (-2 - 0.3) / 2 = -1.15R. Total +1.2R, average +0.6R.
    assert row["net_r_estimate_total"] == 1.2 and row["net_r_estimate_average"] == 0.6
    assert row["average_planned_rr"] == 2.5 and row["gross_r_before_costs"] == 1.5


def test_corrupt_acceptance_report_is_unavailable_in_scorecard_and_api(settings, monkeypatch, tmp_path):
    from fastapi.testclient import TestClient

    from bybit_flow import acceptance
    from bybit_flow.app import create_app

    corrupt = tmp_path / "acceptance_report.json"
    corrupt.write_text("{not json")
    monkeypatch.setattr(acceptance, "REPORT_FILE", corrupt)
    store = Store(settings.data_dir)
    add(store, "a", "B", "RESOLVED", "PLANNED_TARGET_CROSSED")
    report = scorecard(store)
    assert report["acceptance"] == dict(available=False, accepted=[])
    assert report["rule_comparison"]["CORE_INTRADAY|liquidity_sweep"]["replay"]["verdict"] == "NOT_EVALUATED"
    store.close()
    # The app validates stored signals at startup, so it gets its own empty data directory.
    with TestClient(create_app(settings.model_copy(update={"data_dir": tmp_path / "app"}))) as client:
        response = client.get("/api/scorecard")
        assert response.status_code == 200
        assert response.json()["acceptance"] == dict(available=False, accepted=[])
