"""Reusing the decoding of active setups must never change what callers see."""

import json

from bybit_flow.storage import Store


def raw(store):
    return [
        json.loads(r[0])
        for r in store.db.execute(
            "SELECT payload FROM signals WHERE state NOT IN ('INVALIDATED','EXPIRED','RESOLVED') "
            "ORDER BY CASE WHEN state='ALERTED' THEN 0 ELSE 1 END, created_ms DESC"
        )
    ]


def test_active_signals_equal_a_fresh_decode_and_are_independent_objects(settings, signal):
    store = Store(settings.data_dir)
    signal.evidence = {
        "nested": {"values": [1, 2.5, None, True, "x"], "big": 2**70},
        "order": {"b": 1, "a": 2},
    }
    store.signal(signal)
    first, second = store.active_signals(), store.active_signals()
    assert first == second == raw(store)
    assert list(second[0]["evidence"]["order"]) == list(raw(store)[0]["evidence"]["order"])  # Key order kept.
    assert first[0] is not second[0]
    first[0]["evidence"]["nested"]["values"].append("changed by a caller")
    first[0]["state"] = "ALSO CHANGED"
    assert store.active_signals() == raw(store)  # The next reader is unaffected.


def test_active_signals_follow_every_change_to_the_table(settings, signal):
    store = Store(settings.data_dir)
    store.signal(signal)
    assert store.active_signals()[0]["state"] == signal.state
    signal.state = "CONFIRMED"
    store.signal(signal, "confirmed")
    assert store.active_signals() == raw(store) and store.active_signals()[0]["state"] == "CONFIRMED"
    # A change made behind the store's back, by another process, is seen too.
    payload = raw(store)[0] | {"reason": "edited elsewhere"}
    with store.db:
        store.db.execute("UPDATE signals SET payload=? WHERE id=?", (json.dumps(payload), signal.id))
    assert store.active_signals()[0]["reason"] == "edited elsewhere"
    signal.state = "EXPIRED"
    store.signal(signal, "expired")
    assert store.active_signals() == [] and store._active_decoded == {}
    assert store.active_signals(limit=0) == []


def test_first_alert_lookup_uses_the_outbox_index(settings):
    store = Store(settings.data_dir)
    plan = store.db.execute(
        "EXPLAIN QUERY PLAN SELECT 1 FROM outbox WHERE signal_id=? AND status='sent' "
        "AND message_id IS NOT NULL AND key LIKE '%:initial' LIMIT 1",
        ("x",),
    ).fetchall()
    assert any("outbox_signal" in row[3] for row in plan)
