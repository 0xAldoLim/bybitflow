import json
from datetime import UTC, datetime

import httpx
from pydantic import SecretStr

from bybit_flow import weekly_digest
from bybit_flow.notifications import Notifier
from bybit_flow.storage import Store

HOOK = "https://discord.com/api/webhooks/mock/alerts"
MONITOR = "https://discord.com/api/webhooks/mock/monitor"
HOUR = 3_600_000
MONDAY = int(datetime(2026, 12, 7, tzinfo=UTC).timestamp() * 1000)  # A Monday, 00:00 UTC.

REPORT = {"protocol": "barrier-acceptance-v1", "generated_ms": 1, "accepted": [], "segments": {}}


def configured(settings, **update):
    return settings.model_copy(
        update={
            "weekly_digest": True,
            "weekly_digest_weekday_utc": 0,
            "daily_status_hour_utc": 6,
            "research_webhook": SecretStr(HOOK),
            "monitoring_webhook": SecretStr(MONITOR),
        }
        | update
    )


def transport(sent, response=None):
    def handle(request):
        sent.append((str(request.url), json.loads(request.content)))
        if isinstance(response, Exception):
            raise response
        return response or httpx.Response(200, json={"id": "mock-id"})

    return httpx.MockTransport(handle)


def delivered(store, ident, created_ms, family, state, reason, entered=True, symbol="TESTUSDT", **evidence):
    payload = dict(
        id=ident,
        symbol=symbol,
        direction="LONG",
        entry=100,
        stop=99,
        tp1=103,
        raw_tier="B",
        family=family,
        horizon_profile="CORE_INTRADAY",
        risk={"cost_per_base": 0.2},
        evidence=(dict(observed_entry_ms=created_ms + 1) if entered else {}) | evidence,
    )
    with store.db:
        store.db.execute(
            "INSERT INTO signals VALUES(?,?,?,?,?)", (ident, symbol, created_ms, state, json.dumps(payload))
        )
        store.db.execute(
            "INSERT INTO transitions(signal_id,at_ms,state,reason) VALUES(?,?,?,?)",
            (ident, created_ms + 2, state, reason),
        )
        store.db.execute(
            "INSERT INTO outbox VALUES(?,?,?,?,?,?)",
            (f"research:{ident}:initial", ident, "sent", "{}", "1", created_ms),
        )


def test_monday_is_a_monday():
    assert datetime.fromtimestamp(MONDAY / 1000, UTC).weekday() == 0
    assert weekly_digest.week_key(MONDAY) == "status:weekly:2026-50"
    assert weekly_digest.week_key(MONDAY + 6 * 24 * HOUR) == "status:weekly:2026-50"
    assert weekly_digest.week_key(MONDAY + 7 * 24 * HOUR) == "status:weekly:2026-51"


async def test_digest_is_sent_once_on_the_configured_weekday_and_hour(settings):
    cfg = configured(settings)
    store = Store(settings.data_dir)
    sent = []
    notifier = Notifier(cfg, store, transport(sent))
    assert await weekly_digest.send(notifier, MONDAY + 5 * HOUR) == "not-due"  # Before the hour.
    assert await weekly_digest.send(notifier, MONDAY + 24 * HOUR + 7 * HOUR) == "not-due"  # Tuesday.
    assert await weekly_digest.send(notifier, MONDAY - 24 * HOUR + 7 * HOUR) == "not-due"  # Sunday.
    assert not sent
    assert await weekly_digest.send(notifier, MONDAY + 6 * HOUR) == "sent"
    assert await weekly_digest.send(notifier, MONDAY + 9 * HOUR) == "already-attempted"
    store.close()
    # A restart later the same Monday finds the durable outbox row.
    restarted = Store(settings.data_dir)
    again = Notifier(cfg, restarted, transport(sent))
    assert await weekly_digest.send(again, MONDAY + 23 * HOUR) == "already-attempted"
    assert len(sent) == 1
    assert await weekly_digest.send(again, MONDAY + 7 * 24 * HOUR + 6 * HOUR) == "sent"
    assert len(sent) == 2 and all(url.startswith(MONITOR) for url, _ in sent)
    assert all(body["allowed_mentions"] == {"parse": []} and "content" not in body for _, body in sent)
    keys = [row[0] for row in restarted.db.execute("SELECT key FROM outbox ORDER BY key")]
    assert keys == ["status:weekly:2026-50", "status:weekly:2026-51"]


async def test_digest_other_weekday_setting(settings):
    cfg = configured(settings, weekly_digest_weekday_utc=2, daily_status_hour_utc=0)
    sent = []
    notifier = Notifier(cfg, Store(settings.data_dir), transport(sent))
    assert await weekly_digest.send(notifier, MONDAY + 12 * HOUR) == "not-due"
    assert await weekly_digest.send(notifier, MONDAY + 2 * 24 * HOUR) == "sent"


async def test_digest_disabled_or_without_monitoring_webhook_sends_nothing(settings):
    store = Store(settings.data_dir)
    sent = []
    off = Notifier(configured(settings, weekly_digest=False), store, transport(sent))
    assert await weekly_digest.send(off, MONDAY + 7 * HOUR) == "disabled"
    # Never falls back to the alerts webhook.
    no_monitor = Notifier(configured(settings, monitoring_webhook=SecretStr("")), store, transport(sent))
    assert await weekly_digest.send(no_monitor, MONDAY + 7 * HOUR) == "dry-run"
    assert not sent and not store.db.execute("SELECT 1 FROM outbox").fetchone()


async def test_digest_failure_does_not_raise(settings, monkeypatch):
    cfg = configured(settings)
    store = Store(settings.data_dir)
    sent = []
    broken = Notifier(cfg, store, transport(sent, httpx.ConnectError("down")))
    assert await weekly_digest.send(broken, MONDAY + 7 * HOUR) == "uncertain"

    def fail(root, now):
        raise RuntimeError("summary failed")

    monkeypatch.setattr(weekly_digest, "summary", fail)
    later = MONDAY + 7 * 24 * HOUR + 7 * HOUR
    assert await weekly_digest.send(Notifier(cfg, store, transport(sent)), later) == "error:RuntimeError"
    assert len(sent) == 1
    # The failure leaves a timestamped note instead of vanishing.
    assert store.get(weekly_digest.ERROR_KEY) == dict(at_ms=later, error_type="RuntimeError", since_ms=later)
    monkeypatch.undo()
    week_after = later + 7 * 24 * HOUR
    assert await weekly_digest.send(Notifier(cfg, store, transport(sent)), week_after) == "sent"
    assert store.get(weekly_digest.ERROR_KEY)["error_type"] is None


async def test_corrupt_acceptance_report_reads_as_unavailable(settings, monkeypatch, tmp_path):
    from bybit_flow import acceptance

    corrupt = tmp_path / "acceptance_report.json"
    corrupt.write_text("{not json")
    monkeypatch.setattr(acceptance, "REPORT_FILE", corrupt)
    store = Store(settings.data_dir)
    sent = []
    assert (
        await weekly_digest.send(Notifier(configured(settings), store, transport(sent)), MONDAY + 7 * HOUR)
        == "sent"
    )
    text = sent[0][1]["embeds"][0]["description"]
    assert "Acceptance report unavailable: no rule can be described as accepted." in text
    assert "Accepted by the acceptance test" not in text


async def test_digest_content_counts_delivered_alerts_in_each_window(settings, monkeypatch):
    from bybit_flow import acceptance

    monkeypatch.setattr(acceptance, "_load", lambda path: REPORT)
    cfg = configured(settings)
    store = Store(settings.data_dir)
    now = MONDAY + 7 * HOUR
    day = 24 * HOUR
    delivered(store, "t", now - 2 * day, "liquidity_sweep", "RESOLVED", "PLANNED_TARGET_CROSSED")
    delivered(store, "s", now - 3 * day, "breakout_retest", "INVALIDATED", "PLANNED_STOP_CROSSED")
    delivered(
        store,
        "x",
        now - 20 * day,
        "liquidity_sweep",
        "EXPIRED",
        "Original lifecycle deadline elapsed",
        expiry_mark={"estimated_net_r": -0.4},
    )
    delivered(store, "n", now - 20 * day, "breakout_retest", "EXPIRED", "deadline", entered=False)
    delivered(store, "old", now - 40 * day, "liquidity_sweep", "RESOLVED", "PLANNED_TARGET_CROSSED")
    sent = []
    assert await weekly_digest.send(Notifier(cfg, store, transport(sent)), now) == "sent"
    card = sent[0][1]["embeds"][0]
    text = card["description"]
    assert card["title"] == "WEEKLY DIGEST · delivered alerts"
    assert "**Last 7 days:** 2 delivered, 2 entered · 1 target, 1 stop, 0 expired." in text
    assert "Net R estimate: +1.60R total, +0.80R average over 2 entered setups." in text
    assert "Best family: liquidity_sweep +2.80R est. · worst: breakout_retest -1.20R est." in text
    assert "**Last 30 days:** 4 delivered, 3 entered · 1 target, 1 stop, 2 expired." in text
    assert "Net R estimate: +1.20R total, +0.40R average over 3 entered setups." in text
    assert "No rule is accepted by the acceptance test; these figures are descriptive only." in text
    assert "not fills" in card["footer"]["text"] and "not a validation" in card["footer"]["text"]
    for word in ("profitable", "validated", "win rate"):
        assert word not in text.lower()


async def test_digest_reports_delivered_results_by_stored_outcome_grade(settings, monkeypatch):
    from bybit_flow import acceptance

    monkeypatch.setattr(acceptance, "_load", lambda path: REPORT)
    store = Store(settings.data_dir)
    now = MONDAY + 7 * HOUR
    day = 24 * HOUR
    grade = lambda letter: dict(outcome_grade=dict(grade=letter))  # noqa: E731
    delivered(
        store, "d1", now - 2 * day, "liquidity_sweep", "RESOLVED", "PLANNED_TARGET_CROSSED", **grade("D")
    )
    delivered(
        store, "d2", now - 9 * day, "liquidity_sweep", "INVALIDATED", "PLANNED_STOP_CROSSED", **grade("D")
    )
    delivered(
        store, "f1", now - 3 * day, "liquidity_sweep", "INVALIDATED", "PLANNED_STOP_CROSSED", **grade("F")
    )
    delivered(
        store, "e1", now - 4 * day, "liquidity_sweep", "EXPIRED", "deadline", entered=False, **grade("E")
    )
    delivered(store, "none", now - 5 * day, "liquidity_sweep", "RESOLVED", "PLANNED_TARGET_CROSSED")
    delivered(
        store, "old", now - 40 * day, "liquidity_sweep", "RESOLVED", "PLANNED_TARGET_CROSSED", **grade("D")
    )
    sent = []
    assert await weekly_digest.send(Notifier(configured(settings), store, transport(sent)), now) == "sent"
    text = sent[0][1]["embeds"][0]["description"]
    assert (
        "By outcome grade, last 30 days: D: 2 delivered, +0.80R average over 2 · "
        "E: 1 delivered, no estimate · F: 1 delivered, -1.20R average over 1." in text
    )
    assert "A better grade should show a better average; small counts can break the order." in text
    assert text.index("By outcome grade") > text.index("**Last 30 days:**")
    assert text.index("By outcome grade") < text.index("No rule is accepted")


def test_no_outcome_grade_line_when_no_alert_stored_a_grade():
    row = dict(delivered=1, net_r_estimated=1, net_r_estimate_average=0.5)
    assert weekly_digest.outcome_grade_lines(30, dict(by_outcome_grade={})) == []
    assert weekly_digest.outcome_grade_lines(30, {}) == []
    assert weekly_digest.outcome_grade_lines(30, dict(by_outcome_grade=dict(D=row)))[0] == (
        "By outcome grade, last 30 days: D: 1 delivered, +0.50R average over 1."
    )


def test_acceptance_line_reads_the_report():
    line = weekly_digest.acceptance_line
    assert line(dict(available=False, accepted=[])).startswith("Acceptance report unavailable")
    assert line(dict(available=True, accepted=[])).startswith("No rule is accepted")
    assert "SWING|x|as_published" in line(dict(available=True, accepted=["SWING|x|as_published"]))


def test_integrity_line_only_reports_failures():
    line = weekly_digest.integrity_line
    assert line(None, None) is None
    assert line({}, {}) is None
    assert line(dict(checksum_mismatch_total=0, unverified_total=40), dict(parts_checksum_mismatch=0)) is None
    assert line(dict(checksum_mismatch_total=True), dict(parts_checksum_mismatch="3")) is None
    assert line(dict(checksum_mismatch_total=1), None) == (
        "Tick data integrity: 1 recorded segment failed the checksum and was left as a gap."
    )
    assert line(dict(checksum_mismatch_total=1200), dict(parts_checksum_mismatch=2)) == (
        "Tick data integrity: 1,200 recorded segments failed the checksum and were left as gaps; "
        "2 dataset parts failed the recorded hash."
    )


def test_digest_embed_carries_the_integrity_line_only_when_something_failed():
    card = dict(
        all=dict(
            delivered=0, entered=0, target=0, stop=0, expired=0, invalidated=0, open=0, net_r_estimated=0
        ),
        by_family={},
        acceptance=dict(available=True, accepted=[]),
    )
    report = dict(windows={7: card, 30: card}, ticks=None, tick_digest=dict(checksum_mismatch_total=3))
    text = weekly_digest.embed(report)["embeds"][0]["description"]
    assert "Tick data integrity: 3 recorded segments failed the checksum and were left as gaps." in text
    clean = weekly_digest.embed(report | dict(tick_digest=dict(checksum_mismatch_total=0)))
    assert "integrity" not in clean["embeds"][0]["description"].lower()
