"""Minimum outcome grade: a requirement on new alerts in addition to the minimum grade."""

import json
from copy import deepcopy

import pytest
from pydantic import ValidationError
from test_alert_delivery_gates import DAY, clock_at, configured, confirmed
from test_alert_features import DEADLINE, T0, Discord, Market, delivered, saved
from test_cost_ceiling import QUIET_DAY, claim_rows, graded_c, reloaded
from test_setup_v22 import NOW
from test_v22_delivery import harness, transport_recorder

from bybit_flow import acceptance, daily_status
from bybit_flow.config import Settings
from bybit_flow.notifications import Notifier, embed
from bybit_flow.quality_v22 import apply
from bybit_flow.setup_presentation import outcome_line
from bybit_flow.storage import Store

MEASURED_D = dict(grade="D", basis="CALIBRATED_MODEL", expected_r=-0.0361, lower_r=-0.1188, n=2116)
MEASURED_E = dict(grade="E", basis="CALIBRATED_MODEL", expected_r=-0.1824, lower_r=-0.2418, n=2116)
LINE_D = "Outcome grade D: setups like this averaged -0.04R after costs in replay (n 2,116)"


def grades(monkeypatch, *values):
    """The outcome grade model answers with these grades in turn (the last one repeats)."""
    calls = []

    def outcome_grade(signal, model=None):
        calls.append(signal.id)
        return dict(values[min(len(calls), len(values)) - 1])

    monkeypatch.setattr("bybit_flow.acceptance.outcome_grade", outcome_grade)
    return calls


def failing(monkeypatch):
    def outcome_grade(signal, model=None):
        raise ValueError("model cannot score this setup")

    monkeypatch.setattr("bybit_flow.acceptance.outcome_grade", outcome_grade)


def v22(signal, settings, instrument, monkeypatch, minimum="D"):
    """The delivery harness lifted to grade C, so it passes FLOW_MIN_ALERT_TIER=C."""
    posts, transport = transport_recorder()
    s, b, store, scanner, runtime, notifier = harness(signal, settings, instrument, monkeypatch, transport)
    graded_c(s, b, store, notifier)
    notifier.settings.min_outcome_grade = minimum
    return s, b, store, runtime, notifier, posts


@pytest.fixture(autouse=True)
def fresh_log_record(monkeypatch):
    """Each test sees the once-per-type warning afresh."""
    monkeypatch.setattr("bybit_flow.notifications.GRADE_ERRORS_LOGGED", set())


def held(store, ident):
    return (store.get(daily_status.BLOCKS, {}).get(ident) or [None])[0]


# Setting ------------------------------------------------------------------------------


def test_setting_default_and_environment(monkeypatch):
    assert Settings(_env_file=None).min_outcome_grade == "D"
    monkeypatch.setenv("FLOW_MIN_OUTCOME_GRADE", "F")
    assert Settings(_env_file=None).min_outcome_grade == "F"
    monkeypatch.setenv("FLOW_MIN_OUTCOME_GRADE", "C")
    assert Settings(_env_file=None).min_outcome_grade == "C"


def test_invalid_setting_rejected():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, min_outcome_grade="G")


def test_setting_is_part_of_the_config_provenance():
    from bybit_flow.provenance import CONFIG_FIELDS

    assert "min_outcome_grade" in CONFIG_FIELDS


# Delivery -----------------------------------------------------------------------------


async def test_below_the_outcome_minimum_is_held_before_any_claim(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    assert notifier.meets_min_tier(s), "the Setup Score minimum alone would send it"
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert not posts
    assert held(store, s.id) == "BELOW_MIN_OUTCOME_GRADE"
    # No identity claim, cluster membership, delivery attempt or outbox row.
    assert claim_rows(store) == dict(
        initial_alert_claims=0, alert_members=0, real_delivery_attempts=0, outbox=0
    )
    noted = store.get(daily_status.BLOCKS)
    for _ in range(2):  # Later scanner passes reload the setup and write nothing.
        again = reloaded(store, s.id)
        changes = store.db.total_changes
        assert await notifier.send_research(again) == "blocked:BELOW_MIN_OUTCOME_GRADE"
        assert store.db.total_changes == changes
    assert store.get(daily_status.BLOCKS) == noted
    assert claim_rows(store)["real_delivery_attempts"] == 0
    store.close()


async def test_first_pass_writes_only_the_hold_note(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    changes = store.db.total_changes
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert store.db.total_changes == changes + 1  # The one held-back note.
    store.close()


async def test_passing_both_minimums_is_sent_with_the_outcome_line(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_D)
    assert await notifier.send_research(s) == "sent"
    description = posts[0]["embeds"][0]["description"]
    assert description.splitlines()[0].startswith("**Setup Score ")
    assert description.splitlines()[1] == LINE_D
    # The grade that decided is stored with the alert.
    assert saved(store, s.id)["evidence"]["outcome_grade"] == MEASURED_D
    assert held(store, s.id) is None
    store.close()


async def test_failing_the_setup_score_minimum_keeps_its_reason(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    notifier.settings.min_alert_tier = "SSS"
    for outcome in (MEASURED_D, MEASURED_E):  # Passing or failing the outcome minimum.
        grades(monkeypatch, outcome)
        copy = deepcopy(s)
        assert await notifier.send_research(copy) == "blocked:BELOW_MIN_ALERT_TIER"
    assert held(store, s.id) == "BELOW_MIN_ALERT_TIER"
    assert not posts
    store.close()


async def test_cost_ceiling_reason_comes_before_the_outcome_reason(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    fraction = s.evidence["cost_ceiling"]["cost_risk_fraction"]
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    assert s.raw_tier == "D"
    assert await notifier.send_research(s) == "blocked:COST_ABOVE_RISK_LIMIT"
    assert held(store, s.id) == "COST_ABOVE_RISK_LIMIT"
    store.close()


async def test_gated_setup_keeps_the_grade_reason(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    fraction = s.evidence["cost_ceiling"]["cost_risk_fraction"]
    notifier.settings.max_cost_risk_fraction = fraction / 2
    apply(s, 100.01, NOW, minimum_rr=settings.min_net_rr, book=b, settings=notifier.settings)
    s.gates = ["TARGET_GEOMETRY_UNTRADEABLE"]
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_ALERT_TIER"
    store.close()


@pytest.mark.parametrize(
    "update,expected",
    [
        (dict(alert_blocked_rules="RULE"), "RULE_BLOCKED"),
        (dict(acceptance_gate="enforce"), "RULE_NOT_ACCEPTED"),
    ],
)
async def test_delivery_gates_still_come_first(signal, settings, instrument, monkeypatch, update, expected):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    monkeypatch.setattr(
        "bybit_flow.acceptance.rule_evidence", lambda signal: dict(verdict="REJECTED", hit_rate=0.5, n=1)
    )
    for key, value in update.items():
        setattr(notifier.settings, key, [f"{s.horizon_profile}|{s.family}"] if value == "RULE" else value)
    assert await notifier.send_research(s) == "blocked:" + expected
    assert held(store, s.id) == expected
    store.close()


async def test_held_in_the_quiet_window_records_the_outcome_reason(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_E)
    notifier.settings.kill_zone_quiet_minutes = 60
    # 4 October 2024, five minutes before the New York open (13:30 UTC).
    monkeypatch.setattr("bybit_flow.notifications.now_ms", lambda: QUIET_DAY + (13 * 60 + 25) * 60_000)
    assert await notifier.send_research(s) == "blocked:KILL_ZONE_QUIET"
    assert held(store, s.id) == "BELOW_MIN_OUTCOME_GRADE"
    store.close()


async def test_outcome_grade_lowered_at_the_live_check_is_held_before_any_claim(
    signal, settings, instrument, monkeypatch
):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_D)
    prepare = notifier.prepare_initial

    async def prepared(signal):
        blocked = await prepare(signal)
        signal.evidence["outcome_grade"] = dict(MEASURED_E)
        return blocked

    notifier.prepare_initial = prepared
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert not posts
    assert claim_rows(store) == dict(
        initial_alert_claims=0, alert_members=0, real_delivery_attempts=0, outbox=0
    )
    store.close()


async def test_outcome_grade_lowered_at_the_last_mile_is_not_sent(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_D)
    finalize = notifier.finalize_initial

    def finalized(signal):
        blocked = finalize(signal)
        signal.evidence["outcome_grade"] = dict(MEASURED_E)
        return blocked

    notifier.finalize_initial = finalized
    assert await notifier.send_research(s) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert not posts
    assert held(store, s.id) == "BELOW_MIN_OUTCOME_GRADE"
    store.close()


async def test_grade_f_turns_the_requirement_off(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch, minimum="F")
    failing(monkeypatch)  # Not consulted at all.
    assert await notifier.send_research(s) == "sent"
    assert "outcome_grade" not in s.evidence  # Exactly as before: nothing extra recorded.
    assert "Outcome grade not recorded" in posts[0]["embeds"][0]["description"]
    store.close()


@pytest.mark.parametrize(
    "outcome,minimum,expected",
    [
        ("B", "D", "sent"),
        ("B", "A", "blocked:BELOW_MIN_OUTCOME_GRADE"),
        ("E", "D", "blocked:BELOW_MIN_ALERT_TIER"),  # The existing check and its reason first.
        ("E", "F", "blocked:BELOW_MIN_ALERT_TIER"),
    ],
)
async def test_composes_with_the_outcome_grade_source(
    settings, signal, notification_clock, monkeypatch, outcome, minimum, expected
):
    cfg = configured(settings, grade_source="outcome", min_alert_tier="C", min_outcome_grade=minimum)
    grades(monkeypatch, dict(MEASURED_D, grade=outcome))
    signal.raw_tier, signal.state = "A", "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(cfg, store, transport)
    assert await notifier.send_research(signal) == expected
    assert bool(posts) == (expected == "sent")
    store.close()


@pytest.mark.parametrize("source", ["setup_score", "outcome"])
async def test_grade_failure_is_held_as_unavailable_and_logged(
    settings, signal, notification_clock, monkeypatch, caplog, source
):
    cfg = configured(
        settings, grade_source=source, min_alert_tier="F", acceptance_gate="report", min_outcome_grade="D"
    )
    failing(monkeypatch)
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(cfg, store, transport)
    with caplog.at_level("WARNING", logger="bybit_flow.notifications"):
        assert await notifier.send_research(signal) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
        again = signal.model_copy(deep=True)
        again.evidence.pop("outcome_grade")
        again.evidence.pop("rule_evidence", None)
        assert await notifier.send_research(again) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
    assert signal.evidence["outcome_grade"] == dict(
        grade="F", basis="OUTCOME_GRADE_ERROR", error_type="ValueError", expected_r=None, lower_r=None
    )
    assert held(store, signal.id) == "OUTCOME_GRADE_UNAVAILABLE"
    warnings = [r.getMessage() for r in caplog.records if "outcome grade" in r.getMessage()]
    assert warnings == ["outcome grade could not be computed (ValueError); the setup is held"]
    assert "model cannot score" not in caplog.text  # The type only, never the message.
    assert not posts
    store.close()


@pytest.mark.parametrize("source", ["setup_score", "outcome"])
async def test_feature_off_leaves_a_raising_model_as_before(
    settings, signal, notification_clock, monkeypatch, source
):
    """With FLOW_MIN_OUTCOME_GRADE=F the acceptance gate and grade source raise as in 2.13.0."""
    cfg = configured(settings, grade_source=source, acceptance_gate="report", min_outcome_grade="F")
    failing(monkeypatch)
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(cfg, store, transport)
    with pytest.raises(ValueError, match="model cannot score"):
        await notifier.send_research(signal)
    assert "OUTCOME_GRADE_ERROR" not in json.dumps(signal.evidence)
    assert not posts
    store.close()


async def test_measured_low_grade_is_not_reported_as_unavailable(
    settings, signal, notification_clock, monkeypatch, caplog
):
    grades(monkeypatch, MEASURED_E)
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    notifier = Notifier(configured(settings, min_outcome_grade="D"), store, transport_recorder()[1])
    with caplog.at_level("WARNING", logger="bybit_flow.notifications"):
        assert await notifier.send_research(signal) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert not caplog.records
    store.close()


def test_missing_file_loads_as_none_and_is_reread_when_it_appears(tmp_path):
    path = tmp_path / "outcome_model.json"
    assert acceptance._load(path) is None
    assert acceptance._load(path) is None
    path.write_text('{"version": "x"}')
    assert acceptance._load(path) == {"version": "x"}


async def test_missing_model_is_held_as_no_model(
    settings, signal, notification_clock, monkeypatch, tmp_path, caplog
):
    monkeypatch.setattr(acceptance, "MODEL_FILE", tmp_path / "outcome_model.json")
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(configured(settings, min_outcome_grade="D"), store, transport)
    with caplog.at_level("WARNING", logger="bybit_flow.notifications"):
        assert await notifier.send_research(signal) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
    assert signal.evidence["outcome_grade"]["basis"] == "NO_OUTCOME_MODEL"
    assert held(store, signal.id) == "OUTCOME_GRADE_UNAVAILABLE"
    assert [r.getMessage() for r in caplog.records] == [
        "outcome grade unavailable (NO_OUTCOME_MODEL); the setup is held"
    ]
    assert not posts
    store.close()


# An unreadable file is an error, held as unavailable, never reported as a measured grade.
@pytest.mark.parametrize("content,error", [("{not json", "JSONDecodeError")])
async def test_missing_or_unreadable_model_is_held(
    settings, signal, notification_clock, monkeypatch, tmp_path, caplog, content, error
):
    path = tmp_path / "outcome_model.json"
    if content is not None:
        path.write_text(content)
    monkeypatch.setattr(acceptance, "MODEL_FILE", path)
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(configured(settings, min_outcome_grade="D"), store, transport)
    with caplog.at_level("WARNING", logger="bybit_flow.notifications"):
        assert await notifier.send_research(signal) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
    assert signal.evidence["outcome_grade"]["basis"] == "OUTCOME_GRADE_ERROR"
    assert signal.evidence["outcome_grade"]["error_type"] == error
    assert held(store, signal.id) == "OUTCOME_GRADE_UNAVAILABLE"
    assert [r.getMessage() for r in caplog.records] == [
        f"outcome grade could not be computed ({error}); the setup is held"
    ]
    assert not posts
    store.close()


@pytest.mark.parametrize("basis", ["NO_OUTCOME_MODEL", "RULE_NOT_EVALUATED"])
async def test_unmeasured_grade_is_held_as_unavailable_and_logged_once(
    settings, signal, notification_clock, monkeypatch, caplog, basis
):
    grades(monkeypatch, dict(grade="F", basis=basis, expected_r=None, lower_r=None))
    store = Store(settings.data_dir)
    notifier = Notifier(configured(settings, min_outcome_grade="D"), store, transport_recorder()[1])
    with caplog.at_level("WARNING", logger="bybit_flow.notifications"):
        for ident in ("first", "second"):
            plan = confirmed(signal, store, DAY, ident=ident, symbol=ident.upper() + "USDT")
            plan.evidence = {}
            assert await notifier.send_research(plan) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
            assert held(store, ident) == "OUTCOME_GRADE_UNAVAILABLE"
    assert [r.getMessage() for r in caplog.records] == [
        f"outcome grade unavailable ({basis}); the setup is held"
    ]
    store.close()


def test_model_file_is_read_once_until_it_changes(signal, tmp_path, monkeypatch):
    import os
    from pathlib import Path

    path = tmp_path / "outcome_model.json"
    path.write_text(acceptance.MODEL_FILE.read_text())
    monkeypatch.setattr(acceptance, "MODEL_FILE", path)
    reads = []
    original = Path.read_text

    def counted(self, *args, **kwargs):
        if self == path:
            reads.append(self)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counted)
    for _ in range(3):
        Notifier.compute_grade(signal)
    assert len(reads) == 1
    stamp = path.stat().st_mtime_ns
    os.utime(path, ns=(stamp + 1_000_000_000, stamp + 1_000_000_000))
    Notifier.compute_grade(signal)
    assert len(reads) == 2


async def test_the_real_model_grades_the_fixture_and_the_card_says_so(
    settings, signal, notification_clock, monkeypatch
):
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(configured(settings, min_outcome_grade="E"), store, transport)
    status = await notifier.send_research(signal)
    grade = signal.evidence["outcome_grade"]
    assert grade["basis"] in {"CALIBRATED_MODEL", "RULE_EXPECTANCY"} and grade["grade"] in acceptance.TIERS
    expected = "sent" if acceptance.TIERS.index(grade["grade"]) <= acceptance.TIERS.index("E") else None
    if expected:
        assert status == "sent"
        assert outcome_line(signal) in posts[0]["embeds"][0]["description"]
    else:
        assert status == "blocked:BELOW_MIN_OUTCOME_GRADE"
    store.close()


# Related setups -----------------------------------------------------------------------


async def test_each_related_setup_is_checked_on_its_own(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    twin = deepcopy(s)
    twin.id, twin.family = "twin-recognizer", "breakout_retest"
    store.signal(twin)
    by_id = {s.id: MEASURED_D, twin.id: MEASURED_E}
    monkeypatch.setattr("bybit_flow.acceptance.outcome_grade", lambda signal, model=None: by_id[signal.id])
    assert await notifier.send_research(s) == "sent"
    assert await notifier.send_research(twin) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    assert len(posts) == 1
    members = {r[0] for r in store.db.execute("SELECT signal_id FROM alert_members")}
    assert members == {s.id}
    assert held(store, twin.id) == "BELOW_MIN_OUTCOME_GRADE"
    store.close()


# Already delivered setups -------------------------------------------------------------


async def test_delivered_setup_keeps_its_updates_and_terminal_follow_up(signal, settings, monkeypatch):
    grades(monkeypatch, MEASURED_D)
    discord = Discord()
    signal.risk["cost_per_base"] = 0.5
    store, cfg, notifier, plan = await delivered(
        signal, settings, monkeypatch, discord, min_outcome_grade="D"
    )
    assert saved(store, plan.id)["evidence"]["outcome_grade"]["grade"] == "D"
    # The minimum rises above the delivered grade; the model now grades it lower too.
    notifier.settings.min_outcome_grade = "A"
    later = grades(monkeypatch, MEASURED_E)
    market = Market(store, cfg, plan)
    await market.tick(DEADLINE, (T0 + 60_000, "100"), (DEADLINE - 500, "104"))
    assert saved(store, plan.id)["state"] == "EXPIRED"
    await notifier.retry_terminals()
    assert discord.titles()[1:] == [
        "ENTRY ZONE REACHED · TESTUSDT LONG",
        "RESULT · TIME EXIT · TESTUSDT LONG",
    ]
    assert held(store, plan.id) is None
    assert later == []  # Graded only as a new setup; never re-evaluated once delivered.
    store.close()


async def test_delivered_setup_update_is_sent_below_the_minimum(signal, settings, instrument, monkeypatch):
    s, b, store, runtime, notifier, posts = v22(signal, settings, instrument, monkeypatch)
    grades(monkeypatch, MEASURED_D)
    assert await notifier.send_research(s) == "sent"
    s.state = "ALERTED"
    store.signal(s)
    notifier.settings.min_outcome_grade = "A"
    s.evidence["outcome_grade"] = dict(MEASURED_E)
    await runtime.observe_health(s, deepcopy(s.evidence["flow"]), b.features(NOW), True, b, NOW)
    assert await notifier.send_research(s, update=True) == "sent"
    assert len(posts) == 2
    assert held(store, s.id) is None
    store.close()


# Card ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "stored,line",
    [
        (MEASURED_D, LINE_D),
        (
            dict(grade="C", basis="RULE_EXPECTANCY", expected_r=0.0603, lower_r=-0.0824, n=1146),
            "Outcome grade C: setups like this averaged +0.06R after costs in replay (n 1,146)",
        ),
        (
            dict(grade="D", basis="CALIBRATED_MODEL", expected_r=-0.12),
            "Outcome grade D: setups like this averaged -0.12R after costs in replay",
        ),
        (None, "Outcome grade not recorded"),
        (
            dict(grade="F", basis="OUTCOME_GRADE_ERROR", error_type="ValueError", expected_r=None),
            "Outcome grade not measured",
        ),
        (
            dict(grade="F", basis="NO_OUTCOME_MODEL", expected_r=None, lower_r=None),
            "Outcome grade not measured",
        ),
        (
            dict(grade="F", basis="RULE_NOT_EVALUATED", expected_r=None, lower_r=None),
            "Outcome grade not measured",
        ),
    ],
)
def test_outcome_line(signal, stored, line):
    if stored is not None:
        signal.evidence["outcome_grade"] = stored
    assert outcome_line(signal) == line
    text = line.lower()
    assert "win" not in text and "profit" not in text and "validated" not in text


def test_older_card_shows_the_outcome_line_on_new_setups_only(signal):
    signal.evidence["outcome_grade"] = dict(MEASURED_D)
    signal.state = "CONFIRMED"
    lines = embed(signal, "http://localhost")["embeds"][0]["description"].splitlines()
    assert lines[1].endswith("/100 quality · Bybit") and lines[2] == LINE_D
    signal.state = "INVALIDATED"
    assert LINE_D not in embed(signal, "http://localhost")["embeds"][0]["description"]


# Daily status -------------------------------------------------------------------------


async def test_daily_status_counts_the_outcome_reason(settings, signal, monkeypatch):
    clock_at(monkeypatch, DAY)
    store = Store(settings.data_dir)
    plan = confirmed(signal, store, DAY)
    grades(monkeypatch, MEASURED_E)
    notifier = Notifier(configured(settings, min_outcome_grade="D"), store, transport_recorder()[1])
    assert await notifier.send_research(plan) == "blocked:BELOW_MIN_OUTCOME_GRADE"
    other = confirmed(signal, store, DAY, ident="second-signal", symbol="OTHERUSDT")
    other.evidence = {}  # Its own evidence, without the first setup's stored grade.
    failing(monkeypatch)
    assert await notifier.send_research(other) == "blocked:OUTCOME_GRADE_UNAVAILABLE"
    report = daily_status.summary(store, notifier.settings, DAY + 1000)
    assert report["held_back"] == {"BELOW_MIN_OUTCOME_GRADE": 1, "OUTCOME_GRADE_UNAVAILABLE": 1}
    description = daily_status.embed(report)["embeds"][0]["description"]
    assert "1 measured outcome grade below the minimum" in description
    assert "1 outcome grade could not be measured" in description
    assert json.dumps(report)  # Serializable as stored.
    store.close()


async def test_outcome_grade_appears_once_on_a_card_with_the_rule_record(
    settings, signal, notification_clock, monkeypatch
):
    grades(monkeypatch, MEASURED_D)
    monkeypatch.setattr(
        "bybit_flow.acceptance.rule_evidence",
        lambda s: dict(verdict="REJECTED", hit_rate=0.49, n=6351, plan_net_r=-0.32),
    )
    signal.state = "CONFIRMED"
    store = Store(settings.data_dir)
    store.signal(signal)
    posts, transport = transport_recorder()
    notifier = Notifier(
        configured(settings, acceptance_gate="report", min_outcome_grade="D"), store, transport
    )
    assert await notifier.send_research(signal) == "sent"
    card = posts[0]["embeds"][0]
    proof = next(f for f in card["fields"] if f["name"] == "Proven record of this rule")
    assert proof["value"] == (
        "NOT PROVEN: 49.0% reached +1R before -1R on 6,351 replayed setups; plan -0.32R after costs"
    )
    assert json.dumps(card, ensure_ascii=False).count("Outcome grade") == 1
    assert LINE_D in card["description"]
    store.close()
