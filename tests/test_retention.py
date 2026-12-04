import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from bybit_flow.ml.labels import close_pre_retention_decisions, label_recordings
from bybit_flow.ml.recordings import worker_rows
from bybit_flow.ml.store import FeatureStore
from bybit_flow.packing import compact
from bybit_flow.retention import prune_recordings, storage_status
from bybit_flow.storage import Recorder, Store, directory_bytes


def test_storage_measurement_survives_concurrent_retention(tmp_path, monkeypatch):
    from contextlib import nullcontext

    gone = SimpleNamespace(path=str(tmp_path / "gone"), is_dir=lambda **k: False, is_file=lambda **k: True)

    def missing(**kwargs):
        raise FileNotFoundError("removed by retention")

    gone.stat = missing
    remaining = SimpleNamespace(
        is_dir=lambda **k: False, is_file=lambda **k: True, stat=lambda **k: SimpleNamespace(st_size=42)
    )
    monkeypatch.setattr("bybit_flow.storage.os.scandir", lambda _: nullcontext(iter([gone, remaining])))
    assert directory_bytes(tmp_path) == 42


def test_storage_measurement_does_not_hide_permission_errors(tmp_path, monkeypatch):
    def denied(_):
        raise PermissionError("unreadable evidence")

    monkeypatch.setattr("bybit_flow.storage.os.scandir", denied)
    with pytest.raises(PermissionError):
        directory_bytes(tmp_path)


def test_retention_preserves_learning_and_active_history(settings, signal):
    store = Store(settings.data_dir)
    rec = Recorder(store, settings)
    now = 8 * 3_600_000
    for at in (1000, now - 1000):
        rec.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="TESTUSDT",
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload=json.dumps({"symbols": ["TESTUSDT"]}),
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda m: m["max_receipt_ms"])
    ident = FeatureStore(store).capture(signal, 2000, "decision")
    FeatureStore(store).label(
        ident, {"policy": "prints-v1", "complete": False, "classification": "incomplete"}, 3000
    )
    before = store.db.execute("SELECT * FROM ml_snapshots").fetchall()
    model = store.root / "ml" / "models" / "preserved.json"
    model.parent.mkdir(parents=True, exist_ok=True)
    model.write_text('{"fixture": "preserve"}')
    store.put("ml_monitor", dict(status="observed", at_ms=now))
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=0.000001)
    result = prune_recordings(store, cfg, now)
    assert result["freed_bytes"] > 0
    assert not Path(manifests[0]["raw"]).exists()
    assert Path(manifests[1]["raw"]).exists()
    assert store.db.execute("SELECT * FROM ml_snapshots").fetchall() == before
    assert model.read_text() == '{"fixture": "preserve"}'
    assert len(store.rows("segments")) == 2
    assert len(list(worker_rows(store))) == 1
    assert store.get("ml_recordings")["excluded"] == 0
    assert prune_recordings(store, cfg, now)["freed_bytes"] == 0
    store.close()


def test_retention_rejects_paths_outside_segments(settings, tmp_path):
    store = Store(settings.data_dir)
    outside = tmp_path / "important.jsonl.gz"
    outside.write_text("keep")
    with store.db:
        store.db.execute(
            "INSERT INTO segments VALUES(?,?,?)",
            ("unsafe", 1, json.dumps(dict(max_receipt_ms=1, raw=str(outside), parquet=str(outside)))),
        )
    now = 8 * 3_600_000
    store.put("ml_monitor", dict(status="observed", at_ms=now))
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=0.000001)
    with pytest.raises(ValueError, match="outside managed"):
        prune_recordings(store, cfg, now)
    assert outside.read_text() == "keep"
    store.close()


def test_retention_retires_unprotected_corrupt_pack_and_prunes_independent_pack(settings):
    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    archives = []
    for batch in range(2):
        for at in (batch * 2 + 1, batch * 2 + 2):
            recorder.flush(
                [
                    dict(
                        source="control/subscribed",
                        symbol="TESTUSDT",
                        event_ms=at,
                        receipt_ms=at,
                        schema_version=1,
                        complete=True,
                        payload='{"symbols":["TESTUSDT"]}',
                    )
                ]
            )
        archives.append(Path(compact(store, limit=2)["archive"]))
    archives[0].write_bytes(b"damaged pack")
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=0.000001)
    result = prune_recordings(store, cfg, 8 * 3_600_000)
    assert result["corrupt_packs_retired"] == 1
    assert result["freed_bytes"] > 0
    assert not archives[0].exists()
    assert not archives[1].exists()
    health = json.loads(
        store.db.execute(
            "SELECT payload FROM archive_health WHERE archive=?", (str(archives[0]),)
        ).fetchone()[0]
    )
    assert health["status"] == "RETIRED_CORRUPT"
    assert health["error_type"] == "BadZipFile"
    store.close()


def test_pre_retention_decision_becomes_incomplete_not_a_trade_result(settings, signal):
    store = Store(settings.data_dir)
    ident = FeatureStore(store).capture(signal, 2000, "decision")
    store.put("recording_retention", dict(through_ms=3000))
    assert close_pre_retention_decisions(store) == 1
    assert close_pre_retention_decisions(store) == 0
    label = json.loads(
        store.db.execute("SELECT payload FROM ml_labels WHERE snapshot_id=?", (ident,)).fetchone()[0]
    )
    assert label["classification"] == "incomplete"
    assert label["net_r"] is None
    assert not label["complete"]
    store.close()


def test_force_retention_prunes_safe_evidence_below_budget(settings):
    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    for at in (1000, 2000):
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="TESTUSDT",
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload='{"symbols":["TESTUSDT"]}',
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda m: m["max_receipt_ms"])
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=1)
    assert prune_recordings(store, cfg, 8 * 3_600_000)["freed_bytes"] == 0
    assert prune_recordings(store, cfg, 8 * 3_600_000, force=True, max_reclaim_bytes=1)["freed_bytes"] > 0
    assert not Path(manifests[0]["raw"]).exists()
    assert Path(manifests[1]["raw"]).exists()
    assert prune_recordings(store, cfg, 8 * 3_600_000, force=True, max_reclaim_bytes=1)["freed_bytes"] > 0
    assert not Path(manifests[1]["raw"]).exists()
    store.close()


def test_finalized_incomplete_outcome_releases_recent_raw_evidence(settings, signal):
    store = Store(settings.data_dir)
    now = 8 * 3_600_000
    decision = now - 3_600_000
    recorder = Recorder(store, settings)
    recorder.flush(
        [
            dict(
                source="control/subscribed",
                symbol=signal.symbol,
                event_ms=decision,
                receipt_ms=decision,
                schema_version=1,
                complete=True,
                payload=json.dumps({"symbols": [signal.symbol]}),
            )
        ]
    )
    manifest = store.rows("segments")[0]
    ident = FeatureStore(store).capture(signal, decision, "decision")
    FeatureStore(store).label(
        ident,
        dict(policy="prints-v1", complete=False, classification="incomplete", net_r=None),
        decision + 1,
    )
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=1)
    assert prune_recordings(store, cfg, now)["freed_bytes"] == 0
    assert prune_recordings(store, cfg, now, force=True)["freed_bytes"] > 0
    assert not Path(manifest["raw"]).exists()
    assert store.db.execute("SELECT 1 FROM ml_labels WHERE snapshot_id=?", (ident,)).fetchone()
    store.close()


def test_incomplete_label_does_not_release_active_setup_evidence(settings, signal):
    store = Store(settings.data_dir)
    now = 8 * 3_600_000
    decision = now - 3_600_000
    signal.created_ms = decision
    signal.expires_ms = now + 3_600_000
    signal.state = "ALERTED"
    with store.db:
        store.db.execute(
            "INSERT INTO signals VALUES(?,?,?,?,?)",
            (signal.id, signal.symbol, decision, signal.state, signal.model_dump_json()),
        )
    Recorder(store, settings).flush(
        [
            dict(
                source="control/subscribed",
                symbol=signal.symbol,
                event_ms=decision,
                receipt_ms=decision,
                schema_version=1,
                complete=True,
                payload=json.dumps({"symbols": [signal.symbol]}),
            )
        ]
    )
    raw = Path(store.rows("segments")[0]["raw"])
    ident = FeatureStore(store).capture(signal, decision, "decision")
    FeatureStore(store).label(
        ident,
        dict(policy="prints-v1", complete=False, classification="incomplete", net_r=None),
        decision + 1,
    )
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=1)
    assert prune_recordings(store, cfg, now, force=True)["freed_bytes"] == 0
    assert raw.exists()
    store.close()


def test_labels_restart_observed_coverage_after_pruned_subscription(settings, signal):
    store = Store(settings.data_dir)
    store.put("recording_retention", dict(through_ms=1000))
    FeatureStore(store).capture(signal, 2000, "decision")
    rows = [
        dict(
            source="ws/publicTrade.TESTUSDT",
            symbol="TESTUSDT",
            event_ms=at,
            receipt_ms=at,
            complete=True,
            payload=json.dumps({"data": [dict(T=at, p=str(price), v="1000", i=str(at), S="Buy")]}),
        )
        for at, price in ((1500, 100), (2500, 100), (5000, 116))
    ]
    result = label_recordings(store, rows, settings)
    assert result["complete"] == 1
    assert result["outcomes"][0]["data_gaps"] == []
    store.close()


def test_routine_floor_keeps_recent_raw_but_reclaims_finalized_old_raw(settings):
    store = Store(settings.data_dir)
    now = 8 * 3_600_000
    recorder = Recorder(store, settings)
    for at in (now - 70 * 60_000, now - 30 * 60_000):
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="TESTUSDT",
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload='{"symbols":["TESTUSDT"]}',
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda row: row["max_receipt_ms"])
    cfg = settings.model_copy(update={"max_storage_gb": 1, "ml_raw_retention_minutes": 60})
    assert prune_recordings(store, cfg, now, force=True)["freed_bytes"] > 0
    assert not Path(manifests[0]["raw"]).exists()
    assert Path(manifests[1]["raw"]).exists()
    store.close()


def test_pressure_floor_preserves_active_evidence(settings, signal):
    store = Store(settings.data_dir)
    now = 8 * 3_600_000
    signal.created_ms = now - 5 * 60_000
    signal.expires_ms = now + 3_600_000
    signal.state = "ALERTED"
    with store.db:
        store.db.execute(
            "INSERT INTO signals VALUES(?,?,?,?,?)",
            (signal.id, signal.symbol, signal.created_ms, signal.state, signal.model_dump_json()),
        )
    for at in (now - 30 * 60_000, signal.created_ms):
        Recorder(store, settings).flush(
            [
                dict(
                    source="control/subscribed",
                    symbol=signal.symbol,
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload=json.dumps({"symbols": [signal.symbol]}),
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda row: row["max_receipt_ms"])
    cfg = settings.model_copy(update={"max_storage_gb": 0.000001, "ml_raw_retention_minutes": 60})
    assert prune_recordings(store, cfg, now)["freed_bytes"] > 0
    assert not Path(manifests[0]["raw"]).exists()
    assert Path(manifests[1]["raw"]).exists()
    store.close()


def test_replayable_boundary_skips_tombstone_and_accepts_verified_pack(settings):
    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    for at in (1000, 2000):
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="TESTUSDT",
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload='{"symbols":["TESTUSDT"]}',
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda row: row["min_event_ms"])
    assert compact(store, limit=2)["status"] == "packed"
    store.put("pruned_segment:" + manifests[0]["id"], {"at_ms": 3000})
    # Legacy manifests can outnumber retained files by orders of magnitude.
    with store.db:
        store.db.executemany(
            "INSERT INTO segments VALUES(?,?,?)",
            (
                (
                    f"missing-{i}",
                    0,
                    json.dumps(
                        dict(
                            id=f"missing-{i}",
                            raw=str(store.root / "segments" / f"missing-{i}.jsonl.gz"),
                            min_event_ms=i,
                            max_event_ms=i,
                            min_receipt_ms=i,
                            max_receipt_ms=i,
                            sha256="absent",
                        )
                    ),
                )
                for i in range(500)
            ),
        )
    status = storage_status(store, settings)
    assert status["oldest_replayable_event_ms"] == 2000
    assert status["newest_replayable_event_ms"] == 2000
    assert status["raw_retention_floor_minutes"] == 60
    assert status["pressure_raw_retention_floor_minutes"] == 15
    store.close()


def test_nonprefix_pruning_does_not_advance_logical_boundary_past_unresolved_decision(settings, signal):
    store = Store(settings.data_dir)
    now = 8 * 3_600_000
    FeatureStore(store).capture(signal, 2000, "decision")
    for at in (1000, now - 70 * 60_000):
        Recorder(store, settings).flush(
            [
                dict(
                    source="control/subscribed",
                    symbol=signal.symbol,
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload=json.dumps({"symbols": [signal.symbol]}),
                )
            ]
        )
    manifests = sorted(store.rows("segments"), key=lambda row: row["max_receipt_ms"])
    cfg = settings.model_copy(update={"max_storage_gb": 1})
    assert prune_recordings(store, cfg, now, force=True)["freed_bytes"] > 0
    assert Path(manifests[0]["raw"]).exists()
    assert not Path(manifests[1]["raw"]).exists()
    assert store.get("recording_retention", {}).get("through_ms", 0) == 0
    assert close_pre_retention_decisions(store) == 0
    assert [r["receipt_ms"] for r in worker_rows(store)] == [1000]
    store.close()


def test_cleanup_builds_the_protection_list_once_not_once_per_segment(settings, monkeypatch):
    from bybit_flow import retention

    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    for at in range(1000, 13000, 1000):
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="TESTUSDT",
                    event_ms=at,
                    receipt_ms=at,
                    schema_version=1,
                    complete=True,
                    payload='{"symbols":["TESTUSDT"]}',
                )
            ]
        )
    manifests = store.rows("segments")
    calls, real = [], retention.protection_ranges

    def counted(*args, **kwargs):
        calls.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(retention, "protection_ranges", counted)
    cfg = SimpleNamespace(recording_retention_enabled=True, max_storage_gb=1)
    result = prune_recordings(store, cfg, 8 * 3_600_000, force=True)
    assert result["freed_bytes"] > 0 and len(manifests) == 12
    assert not any(Path(m["raw"]).exists() for m in manifests)
    # One build for the plan and one for the run, however many segments there are.
    assert len(calls) <= 3
    store.close()


def test_unresolved_ml_outcomes_stop_pinning_raw_when_ml_is_off(settings, signal):
    from bybit_flow.ml.store import FeatureStore
    from bybit_flow.retention import protection_ranges

    store = Store(settings.data_dir)
    signal.state = "EXPIRED"
    store.signal(signal)
    FeatureStore(store).capture(signal, 2_000_000, "decision")
    kinds = lambda: {r[2] for r in protection_ranges(store, 3_000_000)}  # noqa: E731
    assert "unresolved primary outcome" in kinds()
    store.put("ml_outcomes_protect_raw", False)
    assert "unresolved primary outcome" not in kinds()
    # Active setups stay protected whatever the ML setting.
    store.signal(signal.model_copy(update={"id": "live", "state": "CONFIRMED"}))
    assert "active setup" in kinds()
    store.close()


def test_storage_status_estimates_without_reading_the_archive_and_cleanup_still_verifies(
    settings, monkeypatch
):
    from bybit_flow import recording_maintenance

    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    recorder.flush(
        [
            dict(
                source="control/subscribed",
                symbol="ALL",
                event_ms=1000,
                receipt_ms=1000,
                schema_version=1,
                complete=True,
                payload='{"symbols":["TESTUSDT"]}',
            )
        ]
    )
    read = []
    real = recording_maintenance.originals
    monkeypatch.setattr(recording_maintenance, "originals", lambda *a: read.append(1) or real(*a))
    status = storage_status(store, settings)
    assert read == [] and status["raw_bytes"] > 0
    plan = recording_maintenance.planning(store, settings, 10 * 3_600_000)
    assert read == [1] and len(plan["items"]) == 1  # A plan that can be executed checks the hash.
    estimate = recording_maintenance.planning(store, settings, 10 * 3_600_000, verify_originals=False)
    assert estimate["items"][0]["classes"] == plan["items"][0]["classes"]
    assert estimate["class_bytes"] == plan["class_bytes"]
    store.close()
