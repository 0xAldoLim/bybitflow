"""The tick digest keeps a durable compact copy of recorded ticks; it never loses or duplicates."""

import glob
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bybit_flow import capacity, tick_digest
from bybit_flow.normalization import SCHEMA
from bybit_flow.storage import Store, now_ms

REPO = Path(__file__).resolve().parents[1]
STEP = 15_000
FRAME = {"available": True, "mid": 100.5, "event_ms": 1400}
FRAME["depth"] = {"5": {"bid": 1, "ask": 2}, "10": {"bid": 3, "ask": 4}, "25": {"bid": 5, "ask": 6}}


def row(
    source,
    kind,
    symbol,
    event_ms,
    exchange="bybit",
    trade_id=None,
    side=None,
    price=None,
    quantity=None,
    payload=None,
):
    return dict(
        source=source,
        exchange=exchange,
        connection_id="c",
        kind=kind,
        symbol=symbol,
        event_ms=event_ms,
        receipt_ms=event_ms,
        schema_version=1,
        normalization_version=2,
        complete=True,
        trade_id=trade_id,
        side=side,
        price=price,
        quantity=quantity,
        notional=None,
        payload=json.dumps(payload or {}),
    )


def trade(t, ident, side="Buy", price="100", quantity="1", exchange="bybit", symbol="BTCUSDT"):
    return row("ws/publicTrade", "trade", symbol, t, exchange, ident, side, price, quantity)


def segment(directory, stamp, rows, manifest=True, receipts=None):
    """A recorder segment flushed at `stamp`; by default it covers the 14 s before it."""
    directory.mkdir(parents=True, exist_ok=True)
    ident = f"{stamp}-{stamp % 0xFFFFFFFF:08x}"
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), directory / f"{ident}.parquet")
    if manifest:
        lo, hi = receipts or (stamp - 14_000, stamp)
        stated = (
            {"id": ident} if receipts is False else {"id": ident, "min_receipt_ms": lo, "max_receipt_ms": hi}
        )
        (directory / f"{ident}.manifest.json").write_text(json.dumps(stated))
    return ident


def series(directory, first, count, start=1_000_000):
    """`count` segments of one trade each, ids `first..`, 15 s apart."""
    return [
        segment(directory, start + i * STEP, [trade(start + i * STEP, f"t{i}", price=str(100 + i))])
        for i in range(first, first + count)
    ]


def tail(directory, start):
    """Three newest segments the recorder may still be writing."""
    return [segment(directory, start + i * STEP, [trade(start + i * STEP, f"tail{i}")]) for i in range(3)]


def union(out):
    merged = {}
    for path in sorted(glob.glob(os.path.join(out, "part-*.npz"))):
        with np.load(path) as part:
            for key in part.files:
                merged.setdefault(key, []).append(part[key])
    return {k: np.concatenate(v) for k, v in merged.items()}


def merged_coverage(data):
    """Coverage stated per part; intervals that touch across a part boundary are one."""
    merged = []
    for lo, hi in zip(data["cv|from"].tolist(), data["cv|to"].tolist()):
        if merged and lo == merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return merged


def assert_same(a, b):
    assert a.keys() == b.keys()
    for key in a:
        if not key.startswith("cv|"):
            np.testing.assert_array_equal(a[key], b[key])
    assert merged_coverage(a) == merged_coverage(b)


def test_digest_signs_deduplicates_and_keeps_every_record_kind(tmp_path):
    segments = tmp_path / "segments"
    first = segment(
        segments,
        1_000_000,
        [
            trade(1000, "a", "Buy", "100", "2"),
            trade(1000, "a", "Buy", "100", "2"),  # The same trade twice: kept once.
            trade(900, "b", "Sell", "101", "1.5"),
            trade(950, "c", "Buy", None, "1"),  # No price: not a trade print.
            row(
                "ws/liquidation",
                "liquidation",
                "BTCUSDT",
                1100,
                side="liquidated_short",
                price="100",
                quantity="3",
            ),
            row(
                "ws/liquidation",
                "liquidation",
                "ETHUSDT",
                1150,
                side="liquidated_long",
                price="10",
                quantity="2",
            ),
            row(
                tick_digest.BINANCE_LIQUIDATION,
                "native",
                "BTCUSDT",
                1199,
                "binance",
                payload={"liquidated_side": "LONG", "notional": "500", "event_ms": 1200},
            ),
            row(
                tick_digest.BINANCE_OI,
                "raw",
                "BTCUSDT",
                1299,
                "binance",
                payload={"response": {"openInterest": "12345.5", "time": 1300}},
            ),
            row("native/binance/liquidity/frame", "frame", "BTCUSDT", 1399, "binance", payload=FRAME),
            row("liquidity/frame", "frame", "BTCUSDT", 1500, payload=dict(FRAME, available=False)),
        ],
    )
    tail(segments, 2_000_000)
    out = tmp_path / "ticks"
    summary = tick_digest.digest(segments, out, at_ms=2_100_000)
    assert summary == dict(
        locked=False,
        segments=1,
        unreadable=0,
        no_manifest=0,
        trades=3,  # Rows read before de-duplication, as the manual script always reported.
        parts=1,
        last=first,
        newest_event_ms=1400,
        behind_ms=2_000_000 + 2 * STEP - 1_000_000,
        newest_segment_age_ms=2_100_000 - (2_000_000 + 2 * STEP),
        gaps=0,
        gap_ms=0,
        gaps_total=0,
        gap_max_ms=0,
        last_gap_from_ms=None,
        last_gap_to_ms=None,
        unreadable_total=0,
        last_unreadable=None,
        last_unreadable_ms=None,
        failing_segment=None,
        failing_attempts=0,
        failing_error=None,
        # The test manifest states no `parquet_sha256`: digested, counted unverified.
        verified=0,
        checksum_mismatch=0,
        unverified=1,
        verified_total=0,
        checksum_mismatch_total=0,
        last_checksum_mismatch=None,
        last_checksum_mismatch_ms=None,
        unverified_total=1,
        capped=False,
        size_bytes=summary["size_bytes"],
        cap_bytes=None,
        pending=0,
        more=False,
    )
    assert sorted(os.listdir(out)) == ["part-1000000-1000000.npz", "state.json"]
    assert summary["size_bytes"] == sum(p.stat().st_size for p in out.iterdir())
    with np.load(out / "part-1000000-1000000.npz") as part:
        data = {k: part[k] for k in part.files}
    assert sorted(data) == [
        "cv|from",
        "cv|gap_ms",
        "cv|to",
        "fr|binance|BTCUSDT|mid",
        "fr|binance|BTCUSDT|t",
        "fr|binance|BTCUSDT|v",
        "lq|binance|BTCUSDT|t",
        "lq|binance|BTCUSDT|v",
        "lq|bybit|BTCUSDT|t",
        "lq|bybit|BTCUSDT|v",
        "lq|bybit|ETHUSDT|t",
        "lq|bybit|ETHUSDT|v",
        "oi|BTCUSDT|t",
        "oi|BTCUSDT|v",
        "tr|bybit|BTCUSDT|p",
        "tr|bybit|BTCUSDT|q",
        "tr|bybit|BTCUSDT|t",
    ]
    assert data["tr|bybit|BTCUSDT|t"].tolist() == [900, 1000]
    assert data["tr|bybit|BTCUSDT|p"].tolist() == [101.0, 100.0]
    assert data["tr|bybit|BTCUSDT|q"].dtype == np.float32
    assert data["tr|bybit|BTCUSDT|q"].tolist() == [-1.5, 2.0]
    assert data["lq|bybit|BTCUSDT|t"].tolist() == [1100] and data["lq|bybit|BTCUSDT|v"].tolist() == [[300.0]]
    assert data["lq|bybit|ETHUSDT|v"].tolist() == [[-20.0]]
    assert data["lq|binance|BTCUSDT|t"].tolist() == [1200]
    assert data["lq|binance|BTCUSDT|v"].tolist() == [[-500.0]]
    assert data["oi|BTCUSDT|t"].tolist() == [1300] and data["oi|BTCUSDT|v"].tolist() == [[12345.5]]
    assert data["fr|binance|BTCUSDT|t"].tolist() == [1400]
    assert data["fr|binance|BTCUSDT|v"].dtype == np.float32
    assert data["fr|binance|BTCUSDT|v"].tolist() == [[100.5, 1, 2, 3, 4, 5, 6]]
    assert data["fr|binance|BTCUSDT|mid"].tolist() == [100.5]
    assert data["cv|from"].dtype == data["cv|to"].dtype == np.int64
    assert (data["cv|from"].tolist(), data["cv|to"].tolist()) == ([986_000], [1_000_000])
    assert data["cv|gap_ms"].tolist() == [tick_digest.COVERAGE_GAP_MS] == [60_000]
    published = (out / "part-1000000-1000000.npz").read_bytes()
    assert json.loads((out / "state.json").read_text()) == tick_digest.STATE_FIELDS | {
        "last": first,
        "newest_event_ms": 1400,
        "coverage_to_ms": 1_000_000,
        "coverage_segment": first,
        "unverified_total": 1,
        "part_sha256": {
            "part-1000000-1000000.npz": {
                "sha256": hashlib.sha256(published).hexdigest(),
                "bytes": len(published),
            }
        },
    }


def test_second_call_digests_only_new_segments_and_matches_one_full_digest(tmp_path):
    segments = tmp_path / "segments"
    early = series(segments, 0, 4)
    newest = tail(segments, 1_000_000 + 4 * STEP)
    first = tick_digest.digest(segments, tmp_path / "ticks")
    assert first["segments"] == 4 and first["last"] == early[-1]
    # The three tail segments become old enough once three more arrive.
    later = series(segments, 7, 3)
    tail(segments, 1_000_000 + 10 * STEP)
    second = tick_digest.digest(segments, tmp_path / "ticks")
    assert second["segments"] == 6 and second["last"] == later[-1] and second["gaps"] == 0
    assert len(glob.glob(str(tmp_path / "ticks" / "part-*.npz"))) == 2
    full = tick_digest.digest(segments, tmp_path / "full")
    assert full["segments"] == 10 and full["last"] == later[-1]
    assert_same(union(tmp_path / "ticks"), union(tmp_path / "full"))
    assert union(tmp_path / "full")["tr|bybit|BTCUSDT|t"].size == 10
    assert newest[0] < later[0]


def test_crash_between_part_and_state_is_adopted_not_duplicated(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    series(segments, 0, 5)
    tail(segments, 1_000_000 + 5 * STEP)
    write_state = tick_digest._write_state

    def crash_on_advance(path, state):
        if "pending" not in state and state["last"]:
            raise RuntimeError("power lost")
        write_state(path, state)

    monkeypatch.setattr(tick_digest, "_write_state", crash_on_advance)
    with pytest.raises(RuntimeError):
        tick_digest.digest(segments, tmp_path / "ticks", part_segments=2)
    monkeypatch.undo()
    state = json.loads((tmp_path / "ticks" / "state.json").read_text())
    assert state["last"] == "" and state["pending"]["part"] == "part-1000000-1015000.npz"
    # A re-run with a different part size must not write the same segments again.
    again = tick_digest.digest(segments, tmp_path / "ticks", part_segments=4)
    assert again["segments"] == 3
    assert tick_digest.digest(segments, tmp_path / "full")["segments"] == 5
    assert_same(union(tmp_path / "ticks"), union(tmp_path / "full"))
    assert sorted(os.listdir(tmp_path / "ticks")) == [
        "part-1000000-1015000.npz",
        "part-1030000-1060000.npz",
        "state.json",
    ]


def test_crash_while_writing_part_redoes_it(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)

    def failing_save(file, **arrays):
        file.write(b"partial")
        raise OSError("disk full")

    monkeypatch.setattr(tick_digest.np, "savez_compressed", failing_save)
    with pytest.raises(tick_digest.OutputUnavailable):
        tick_digest.digest(segments, tmp_path / "ticks")
    monkeypatch.undo()
    assert os.listdir(tmp_path / "ticks") == ["state.json"]  # No partial part left behind.
    tick_digest.digest(segments, tmp_path / "ticks")
    tick_digest.digest(segments, tmp_path / "full")
    assert_same(union(tmp_path / "ticks"), union(tmp_path / "full"))
    assert "pending" not in json.loads((tmp_path / "ticks" / "state.json").read_text())


def test_unreadable_and_manifestless_segments_are_counted_and_newest_wait(tmp_path):
    segments = tmp_path / "segments"
    good = series(segments, 0, 2)
    segments.joinpath("1030000-deadbeef.parquet").write_bytes(b"not parquet")
    segments.joinpath("1030000-deadbeef.manifest.json").write_text("{}")
    segment(segments, 1_045_000, [trade(1_045_000, "x")], manifest=False)
    last = segment(segments, 1_060_000, [trade(1_060_000, "y")])
    newest = tail(segments, 1_075_000)
    before = {p.name: p.stat().st_mtime_ns for p in segments.iterdir()}
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert (summary["segments"], summary["unreadable"], summary["no_manifest"]) == (4, 1, 1)
    assert summary["last"] == last and summary["trades"] == 3
    assert {p.name: p.stat().st_mtime_ns for p in segments.iterdir()} == before  # Read-only.
    assert union(tmp_path / "ticks")["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_015_000, 1_060_000]
    # Skipped segments are not revisited: the state moved past them.
    assert tick_digest.digest(segments, tmp_path / "ticks")["segments"] == 0
    assert all(n > last for n in newest) and good[0] < last


def test_vanished_segment_is_skipped_as_unreadable(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    names = series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)
    read = tick_digest.pq.read_table

    def pruned(path, **kwargs):
        if names[1] in str(path):
            raise FileNotFoundError(path)
        return read(path, **kwargs)

    monkeypatch.setattr(tick_digest.pq, "read_table", pruned)
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert summary["unreadable"] == 1 and summary["last"] == names[-1]


def test_work_per_call_is_capped_and_the_next_call_continues(tmp_path):
    segments = tmp_path / "segments"
    names = series(segments, 0, 5)
    tail(segments, 1_000_000 + 5 * STEP)
    out = tmp_path / "ticks"
    first = tick_digest.digest(segments, out, part_segments=1, max_segments=2)
    assert (first["segments"], first["parts"], first["last"]) == (2, 2, names[1])
    assert first["more"] and first["pending"] == 3
    assert first["behind_ms"] == (5 + 2 - 1) * STEP
    second = tick_digest.digest(segments, out, part_segments=1, max_segments=2)
    assert second["last"] == names[3] and second["more"]
    third = tick_digest.digest(segments, out, part_segments=1, max_segments=2)
    assert third["last"] == names[4] and not third["more"] and third["pending"] == 0
    assert union(out)["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000 + i * STEP for i in range(5)]


def test_segments_pruned_before_digest_are_reported_as_a_gap(tmp_path):
    segments = tmp_path / "segments"
    names = series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    assert tick_digest.digest(segments, tmp_path / "ticks")["last"] == names[-1]
    for path in segments.iterdir():  # Retention removes everything up to ten minutes later.
        path.unlink()
    resumed = series(segments, 41, 2)
    tail(segments, 1_000_000 + 43 * STEP)
    summary = tick_digest.digest(segments, tmp_path / "ticks", gap_threshold_ms=4 * STEP)
    assert summary["gaps"] == 1 and summary["gap_ms"] == 40 * STEP
    assert summary["last"] == resumed[-1]


def test_gap_record_survives_the_calls_after_a_catch_up(settings, monkeypatch):
    segments = settings.data_dir / "segments"
    names = series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    start = now_ms()
    assert capacity.tick_digest_step(settings, store, at_ms=start)["last"] == names[-1]
    for path in segments.iterdir():  # Pruned before being digested.
        path.unlink()
    series(segments, 41, 3)
    tail(segments, 1_000_000 + 44 * STEP)
    monkeypatch.setattr(capacity, "TICK_DIGEST_MAX_SEGMENTS", 2)
    later = start + 31 * 60_000
    crossing = capacity.tick_digest_step(settings, store, at_ms=later)
    assert crossing["state"] == "CATCHING_UP" and crossing["gap_ms"] == 40 * STEP
    expected = dict(
        gaps_total=1,
        gap_max_ms=40 * STEP,
        last_gap_from_ms=1_000_000 + STEP,
        last_gap_to_ms=1_000_000 + 41 * STEP,
    )
    # The following poll finishes the backlog; the next due call finds nothing new.
    for at, state in ((later + 30_000, "DIGESTED"), (later + 62 * 60_000, "DIGESTED")):
        status = capacity.tick_digest_step(settings, store, at_ms=at)
        assert status["state"] == state and status["gap_ms"] == 0
        assert {k: status[k] for k in expected} == expected
        assert {k: store.get("tick_digest_health")[k] for k in expected} == expected
    store.close()


def test_old_state_file_without_gap_record_is_accepted(tmp_path):
    segments = tmp_path / "segments"
    names = series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)
    out = tmp_path / "ticks"
    out.mkdir()
    (out / "state.json").write_text(json.dumps({"last": names[0]}))
    summary = tick_digest.digest(segments, out)
    assert summary["segments"] == 2 and summary["gaps_total"] == 0 and summary["gap_max_ms"] == 0
    assert summary["last_gap_from_ms"] is None and summary["newest_event_ms"] == 1_000_000 + 2 * STEP
    assert summary["failing_segment"] is None and summary["failing_attempts"] == 0
    # No carried interval in an old state: coverage starts at the segment's own receipts.
    assert union(out)["cv|from"].tolist() == [1_001_000]


def test_stopped_recorder_shows_in_the_newest_segment_age(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    tick_digest.digest(segments, tmp_path / "ticks")
    quiet = tick_digest.digest(segments, tmp_path / "ticks", at_ms=1_000_000 + 4 * STEP + 3_600_000)
    assert quiet["behind_ms"] == 3 * STEP and quiet["newest_segment_age_ms"] == 3_600_000


def test_a_held_directory_is_skipped_and_an_abandoned_lock_is_taken_over(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    out = tmp_path / "ticks"
    out.mkdir()
    lock = out / tick_digest.LOCK
    lock.write_text(json.dumps({"pid": 1, "started_ms": 0}))
    held = tick_digest.digest(segments, out)
    assert held["locked"] and not held["more"] and held["gaps_total"] == 0
    assert sorted(os.listdir(out)) == [tick_digest.LOCK]  # Nothing read or written.
    abandoned = os.stat(lock).st_mtime - (tick_digest.LOCK_STALE_MS / 1000 + 60)
    os.utime(lock, (abandoned, abandoned))
    taken = tick_digest.digest(segments, out)
    assert not taken["locked"] and taken["segments"] == 2
    assert not lock.exists()  # Released after the run.


def test_maintenance_reports_a_held_directory(settings):
    series(settings.data_dir / "segments", 0, 2)
    tail(settings.data_dir / "segments", 1_000_000 + 2 * STEP)
    (settings.data_dir / "ticks").mkdir()
    (settings.data_dir / "ticks" / tick_digest.LOCK).write_text("{}")
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    status = capacity.tick_digest_step(settings, store)
    assert status["state"] == "SKIPPED_LOCKED" and status["segments"] is None
    assert store.get("tick_digest_health")["state"] == "SKIPPED_LOCKED"
    store.close()


def test_stale_temporary_parts_are_removed_at_the_start_of_a_run(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    out = tmp_path / "ticks"
    out.mkdir()
    (out / ".part-1-2.npz.tmp").write_bytes(b"killed mid-write")
    (out / "notes.txt").write_text("not ours")
    tick_digest.digest(segments, out)
    assert sorted(os.listdir(out)) == ["notes.txt", "part-1000000-1015000.npz", "state.json"]


def digest_settings(settings, **update):
    return settings.model_copy(update=dict(tick_digest=True, tick_digest_minutes=30) | update)


def test_maintenance_runs_digest_when_due_and_not_before_across_restarts(settings):
    series(settings.data_dir / "segments", 0, 2)
    tail(settings.data_dir / "segments", 1_000_000 + 2 * STEP)
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    start = now_ms()
    status = capacity.tick_digest_step(settings, store, at_ms=start)
    assert status["state"] == "DIGESTED" and status["segments"] == 2 and status["parts"] == 1
    assert store.get("tick_digest_health") == status
    assert capacity.tick_digest_step(settings, store, at_ms=start + 60_000) is None
    store.close()
    store = Store(settings.data_dir)  # A restarted maintenance container.
    assert capacity.tick_digest_step(settings, store, at_ms=start + 29 * 60_000) is None
    again = capacity.tick_digest_step(settings, store, at_ms=start + 31 * 60_000)
    assert again["state"] == "DIGESTED" and again["segments"] == 0
    assert store.get("tick_digest_health")["at_ms"] == start + 31 * 60_000
    store.close()


def test_status_lost_to_a_busy_database_falls_back_to_digest_state(settings, monkeypatch):
    series(settings.data_dir / "segments", 0, 2)
    tail(settings.data_dir / "segments", 1_000_000 + 2 * STEP)
    settings = digest_settings(settings)
    store = Store(settings.data_dir)

    def busy(*args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(store, "put", busy)
    start = now_ms()
    assert capacity.tick_digest_step(settings, store, at_ms=start)["state"] == "DIGESTED"
    monkeypatch.setattr(store, "get", busy)
    assert capacity.tick_digest_step(settings, store, at_ms=start + 60_000) is None
    store.close()


def test_backlog_runs_again_on_the_next_poll(settings, monkeypatch):
    series(settings.data_dir / "segments", 0, 5)
    tail(settings.data_dir / "segments", 1_000_000 + 5 * STEP)
    monkeypatch.setattr(capacity, "TICK_DIGEST_MAX_SEGMENTS", 2)
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    start = now_ms()
    assert capacity.tick_digest_step(settings, store, at_ms=start)["state"] == "CATCHING_UP"
    assert capacity.tick_digest_step(settings, store, at_ms=start + 30_000)["state"] == "CATCHING_UP"
    assert capacity.tick_digest_step(settings, store, at_ms=start + 60_000)["state"] == "DIGESTED"
    assert capacity.tick_digest_step(settings, store, at_ms=start + 90_000) is None
    store.close()


def test_failing_digest_is_recorded_without_text_and_never_raises(settings, monkeypatch):
    settings = digest_settings(settings)
    store = Store(settings.data_dir)

    def explode(*args, **kwargs):
        raise RuntimeError(f"secret at {settings.data_dir}")

    monkeypatch.setattr(tick_digest, "digest", explode)
    status = capacity.tick_digest_step(settings, store)
    assert status["state"] == "ERROR" and status["error_type"] == "RuntimeError"
    stored = json.dumps(store.get("tick_digest_health"))
    assert "secret" not in stored and str(settings.data_dir.name) not in stored
    store.close()


def test_unwritable_output_is_reported_and_maintenance_carries_on(settings):
    (settings.data_dir / "segments").mkdir(parents=True)
    (settings.data_dir / "ticks").write_text("in the way")  # makedirs cannot create it.
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    status = capacity.tick_digest_step(settings, store)
    assert status["state"] == "OUTPUT_UNAVAILABLE" and status["error_type"] == "FileExistsError"
    assert set(store.get("tick_digest_health")) == {"at_ms", "state", "error_type"}
    store.close()


def test_disabled_digest_does_nothing(settings):
    series(settings.data_dir / "segments", 0, 4)
    settings = digest_settings(settings, tick_digest=False)
    store = Store(settings.data_dir)
    assert capacity.tick_digest_step(settings, store) is None
    assert store.get("tick_digest_health") is None and not (settings.data_dir / "ticks").exists()
    store.close()


class Stop(Exception):
    pass


def test_maintenance_loop_result_is_unchanged_by_a_raising_digest(settings, monkeypatch, capsys):
    import bybit_flow.config

    settings = digest_settings(settings)
    stores, seen = [], []
    maintenance = dict(at_ms=1, state="NORMAL", used_bytes=5)

    def store_factory(root):
        stores.append(Store(root))
        return stores[-1]

    def explode(*args, **kwargs):
        seen.append(stores[-1].db.in_transaction)
        raise MemoryError

    def stop(seconds):
        raise Stop

    monkeypatch.setattr(bybit_flow.config, "Settings", lambda: settings)
    monkeypatch.setattr(capacity, "Store", store_factory)
    monkeypatch.setattr(capacity, "step", lambda s, store: dict(maintenance))
    monkeypatch.setattr(tick_digest, "digest", explode)
    monkeypatch.setattr(capacity.time, "sleep", stop)
    with pytest.raises(Stop):
        capacity.main()
    assert seen == [False]  # Ran, outside any SQLite transaction.
    assert json.loads(capsys.readouterr().out) == maintenance
    store = Store(settings.data_dir)
    assert store.get("capacity_health") == maintenance
    assert store.get("tick_digest_health")["error_type"] == "MemoryError"
    store.close()


def test_storage_categories_count_the_digest_separately(tmp_path):
    from bybit_flow.operational import category_bytes

    for name, size in (("segments/a.parquet", 3), ("packs/b.zip", 5), ("ticks/part-1-2.npz", 23)):
        file = tmp_path / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(b"x" * size)
    (tmp_path / "ticks" / "state.json").write_bytes(b"x" * 7)
    measured = category_bytes(tmp_path)
    assert measured == dict(
        database=0,
        wal=0,
        raw_segments=3,
        packed_archives=5,
        datasets=0,
        models=0,
        maintenance_audit=0,
        research_exports=0,
        tick_digest=30,
        other=0,
        total=38,
    )


def test_manual_script_still_digests_into_the_named_directory(tmp_path):
    segments = tmp_path / "segments"
    names = series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    env = dict(os.environ, FLOW_SEGMENTS=str(segments))
    env["PYTHONPATH"] = os.pathsep.join([str(REPO / "src"), env.get("PYTHONPATH", "")])
    done = subprocess.run(
        [sys.executable, str(REPO / "analysis" / "insilico" / "tick_digest.py"), str(tmp_path / "out")],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines()[0] == "2 new segments"
    assert "part-1000000-1015000.npz 2 segments, 2 trades, 0 unreadable" in done.stdout
    assert json.loads((tmp_path / "out" / "state.json").read_text())["last"] == names[-1]
    assert union(tmp_path / "out")["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_015_000]


def test_coverage_merges_contiguous_segments_and_breaks_at_every_hole(tmp_path):
    segments = tmp_path / "segments"
    at = [1_000_000 + i * STEP for i in range(8)] + [1_105_000 + 600_000]
    for i in (0, 1, 3, 5, 7, 8):
        segment(segments, at[i], [trade(at[i], f"c{i}")])
    segments.joinpath(f"{at[2]}-bad00000.parquet").write_bytes(b"not parquet")  # Unreadable.
    segments.joinpath(f"{at[2]}-bad00000.manifest.json").write_text(
        json.dumps({"min_receipt_ms": at[2] - 14_000, "max_receipt_ms": at[2]})
    )
    segment(segments, at[4], [trade(at[4], "c4")], receipts=False)  # Manifest without receipts.
    segment(segments, at[6], [trade(at[6], "c6")], manifest=False)  # Skipped: no manifest.
    tail(segments, at[8] + STEP)
    tick_digest.digest(segments, tmp_path / "ticks")
    data = union(tmp_path / "ticks")
    assert data["cv|from"].tolist() == [986_000, 1_031_000, 1_061_000, 1_091_000, 1_691_000]
    assert data["cv|to"].tolist() == [1_015_000, 1_045_000, 1_075_000, 1_105_000, 1_705_000]
    assert data["tr|bybit|BTCUSDT|t"].size == 7  # The no-receipt segment's trades are kept.


def test_old_readers_are_unaffected_by_coverage_keys(tmp_path):
    import importlib.util

    segments = tmp_path / "segments"
    series(segments, 0, 2, start=1_000_000)
    tail(segments, 1_000_000 + 2 * STEP)
    out = tmp_path / "ticks"
    tick_digest.digest(segments, out)
    # A part from before coverage existed, alongside a new one.
    np.savez_compressed(
        out / "part-0000001-0000002.npz",
        **{"tr|binance|BTCUSDT|t": np.array([5], dtype=np.int64), "tr|binance|BTCUSDT|p": np.array([1.0])},
    )
    spec = importlib.util.spec_from_file_location(
        "tick_rules", REPO / "analysis" / "insilico" / "tick_rules.py"
    )
    rules = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rules)
    store = rules.Store(str(out))
    assert store.symbols() == ["BTCUSDT"]
    assert store.get("tr|binance|BTCUSDT", ["t", "p"])[0].tolist() == [5]
    assert store.get("tr|bybit|BTCUSDT", ["t"])[0].tolist() == [1_000_000, 1_015_000]


def test_unreadable_record_persists_across_calls(settings):
    segments = settings.data_dir / "segments"
    series(segments, 0, 1)
    segments.joinpath("1015000-bad00000.parquet").write_bytes(b"not parquet")
    segments.joinpath("1015000-bad00000.manifest.json").write_text("{}")
    tail(segments, 1_030_000)
    out = settings.data_dir / "ticks"
    first = tick_digest.digest(segments, out)
    record = dict(unreadable_total=1, last_unreadable="1015000-bad00000", last_unreadable_ms=1_015_000)
    assert first["unreadable"] == 1 and {k: first[k] for k in record} == record
    again = tick_digest.digest(segments, out)
    assert again["unreadable"] == 0 and {k: again[k] for k in record} == record
    store = Store(settings.data_dir)
    # Due later than the digest's own state file; the record is still reported.
    status = capacity.tick_digest_step(digest_settings(settings), store, at_ms=now_ms() + 31 * 60_000)
    assert {k: status[k] for k in record} == record
    assert {k: store.get("tick_digest_health")[k] for k in record} == record
    store.close()


@pytest.mark.parametrize("failure", [MemoryError(), OSError(5, "Input/output error")])
def test_transient_read_failure_aborts_without_skipping_the_segment(settings, monkeypatch, failure):
    segments = settings.data_dir / "segments"
    names = series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)
    read = tick_digest.pq.read_table

    def flaky(path, **kwargs):
        if names[1] in str(path):
            raise failure
        return read(path, **kwargs)

    assert tick_digest.digest(segments, settings.data_dir / "ticks", max_segments=1)["last"] == names[0]
    monkeypatch.setattr(tick_digest.pq, "read_table", flaky)
    store = Store(settings.data_dir)
    later = now_ms() + 31 * 60_000
    status = capacity.tick_digest_step(digest_settings(settings), store, at_ms=later)
    assert status["state"] == "ERROR" and status["error_type"] == type(failure).__name__
    assert status["unreadable_total"] == 0 and status["last"] == names[0]
    assert status["behind_ms"] == 5 * STEP  # Newest listed segment minus the last digested one.
    state = json.loads((settings.data_dir / "ticks" / "state.json").read_text())
    assert state["last"] == names[0] and state["unreadable_total"] == 0
    if isinstance(failure, MemoryError):  # About the process, never counted against the segment.
        assert (state["failing_segment"], state["failing_attempts"]) == (None, 0)
    else:
        assert (state["failing_segment"], state["failing_attempts"]) == (names[1], 1)
        assert (status["failing_segment"], status["failing_attempts"]) == (names[1], 1)
    monkeypatch.undo()
    retried = tick_digest.digest(segments, settings.data_dir / "ticks")
    assert retried["segments"] == 2 and retried["unreadable"] == 0 and retried["last"] == names[-1]
    store.close()


def test_full_directory_is_capped_before_start_and_nothing_is_deleted(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    out = tmp_path / "ticks"
    out.mkdir()
    (out / "part-1-2.npz").write_bytes(b"x" * 100)
    summary = tick_digest.digest(segments, out, max_bytes=100)
    assert summary["capped"] and not summary["more"] and summary["segments"] == 0
    assert (summary["size_bytes"], summary["cap_bytes"], summary["pending"]) == (100, 100, 2)
    assert os.listdir(out) == ["part-1-2.npz"]  # Nothing written, nothing deleted.
    assert (out / "part-1-2.npz").read_bytes() == b"x" * 100


def test_catch_up_stops_once_a_part_reaches_the_cap(settings):
    segments = settings.data_dir / "segments"
    series(segments, 0, 4)
    tail(segments, 1_000_000 + 4 * STEP)
    settings = digest_settings(settings, tick_digest_max_gb=1e-9)  # One byte.
    store = Store(settings.data_dir)
    start = now_ms()
    status = capacity.tick_digest_step(settings, store, at_ms=start)
    assert status["state"] == "CAPPED" and status["segments"] == 4 and status["parts"] == 1
    assert status["cap_bytes"] == 1 and status["size_bytes"] > 1 and not status["more"]
    parts = sorted(os.listdir(settings.data_dir / "ticks"))
    later = capacity.tick_digest_step(settings, store, at_ms=start + 31 * 60_000)
    assert later["state"] == "CAPPED" and later["segments"] == 0
    assert sorted(os.listdir(settings.data_dir / "ticks")) == parts
    store.close()


def test_part_cap_stops_mid_run(tmp_path):
    segments = tmp_path / "segments"
    names = series(segments, 0, 4)
    tail(segments, 1_000_000 + 4 * STEP)
    summary = tick_digest.digest(segments, tmp_path / "ticks", part_segments=1, max_bytes=1)
    assert summary["capped"] and summary["parts"] == 1 and summary["last"] == names[0]
    assert summary["pending"] == 3 and not summary["more"]


def test_time_budget_publishes_what_was_read_and_continues(tmp_path):
    import itertools

    segments = tmp_path / "segments"
    names = series(segments, 0, 5)
    tail(segments, 1_000_000 + 5 * STEP)
    out = tmp_path / "ticks"
    ticks = itertools.count(0, 10)  # Ten seconds pass per clock reading.
    first = tick_digest.digest(segments, out, time_budget_s=20, clock=lambda: next(ticks))
    assert (first["segments"], first["parts"], first["last"]) == (3, 1, names[2])
    assert first["more"] and first["pending"] == 2 and not (out / tick_digest.LOCK).exists()
    second = tick_digest.digest(segments, out, time_budget_s=20, clock=lambda: next(ticks))
    assert second["last"] == names[-1] and not second["more"]
    assert union(out)["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000 + i * STEP for i in range(5)]


def test_storage_outlook_shows_the_digest_size():
    from bybit_flow.operational import storage_outlook

    class Cached:
        def get(self, key, default=None):
            return records.get(key, default)

    now = 500 * 3_600_000
    records = {
        "storage_forecast": dict(
            at_ms=now,
            categories=dict(total=10, raw_segments=3, tick_digest=4, other=1),
            windows={},
            sample_coverage={},
        )
    }
    report = storage_outlook(Cached(), now, 100)
    assert report["tick_digest_bytes"] == 4
    assert (report["raw_bytes"], report["permanent_bytes"], report["other_permanent_bytes"]) == (3, 7, 1)


@pytest.mark.parametrize("hole", ["unreadable", "no_manifest"])
def test_coverage_holes_survive_part_boundaries(tmp_path, hole):
    segments = tmp_path / "segments"
    stamps = [1_000_000 + i * STEP for i in range(5)]
    for i, at in enumerate(stamps):
        segment(segments, at, [trade(at, f"h{i}")], manifest=not (i == 2 and hole == "no_manifest"))
    if hole == "unreadable":
        next(segments.glob(f"{stamps[2]}-*.parquet")).write_bytes(b"not parquet")
    tail(segments, 1_000_000 + 5 * STEP)
    tick_digest.digest(segments, tmp_path / "ticks", part_segments=2)
    data = union(tmp_path / "ticks")
    # The hole (receipts 1_016_000..1_030_000) stays open; everything else touches.
    assert merged_coverage(data) == [[986_000, 1_015_000], [1_031_000, 1_060_000]]


def test_contiguous_parts_touch_across_parts_and_restarts(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 6)
    tail(segments, 1_000_000 + 6 * STEP)
    out = tmp_path / "ticks"
    first = tick_digest.digest(segments, out, part_segments=2, max_segments=2)
    state = json.loads((out / "state.json").read_text())
    assert (state["coverage_to_ms"], state["coverage_segment"]) == (1_015_000, first["last"])
    tick_digest.digest(segments, out, part_segments=2)  # A new run: the interval is carried.
    parts = [np.load(p) for p in sorted(glob.glob(str(out / "part-*.npz")))]
    spans = [(p["cv|from"].tolist(), p["cv|to"].tolist()) for p in parts]
    for p in parts:
        p.close()
    assert spans == [
        ([986_000], [1_015_000]),
        ([1_015_000], [1_045_000]),
        ([1_045_000], [1_075_000]),
    ]


def test_corrupt_segment_is_given_up_after_three_runs(settings, monkeypatch):
    segments = settings.data_dir / "segments"
    names = series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)
    read = tick_digest.pq.read_table

    def corrupt(path, **kwargs):
        if names[1] in str(path):
            raise OSError("Couldn't deserialize thrift: TProtocolException: Invalid data")
        return read(path, **kwargs)

    monkeypatch.setattr(tick_digest.pq, "read_table", corrupt)
    settings = digest_settings(settings)
    store = Store(settings.data_dir)
    start = now_ms()
    for attempt in (1, 2):
        status = capacity.tick_digest_step(settings, store, at_ms=start + attempt * 31 * 60_000)
        assert status["state"] == "ERROR" and status["error_type"] == "OSError"
        assert (status["failing_segment"], status["failing_attempts"]) == (names[1], attempt)
        assert status["last"] is None and status["behind_ms"] is None  # Nothing digested yet.
        stored = json.dumps(store.get("tick_digest_health"))
        assert "thrift" not in stored and str(settings.data_dir.name) not in stored
    third = capacity.tick_digest_step(settings, store, at_ms=start + 3 * 31 * 60_000)
    assert third["state"] == "DIGESTED" and third["last"] == names[-1]
    assert (third["unreadable"], third["unreadable_total"], third["last_unreadable"]) == (1, 1, names[1])
    assert third["failing_segment"] is None and third["failing_attempts"] == 0
    assert union(settings.data_dir / "ticks")["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_030_000]
    store.close()


@pytest.mark.parametrize("failure", [TypeError, AttributeError, KeyError, IndexError])
def test_malformed_rows_skip_the_segment_at_once_without_partial_rows(tmp_path, monkeypatch, failure):
    segments = tmp_path / "segments"
    names = series(segments, 0, 3)
    tail(segments, 1_000_000 + 3 * STEP)
    add = tick_digest.Part.add

    def half_then_fail(self, table):
        add(self, table)  # Rows from this segment are already in the part when it fails.
        if table["trade_id"].to_pylist() == ["t1"]:
            raise failure("malformed payload")

    monkeypatch.setattr(tick_digest.Part, "add", half_then_fail)
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert summary["unreadable"] == 1 and summary["last_unreadable"] == names[1]
    assert summary["failing_segment"] is None and summary["last"] == names[-1]
    assert union(tmp_path / "ticks")["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_030_000]


def envelope(source, symbol, at, payload, receipt=None, complete=False):
    """A recorder envelope, normalized exactly as the recorder writes it."""
    from bybit_flow.normalization import prepare

    raw = dict(
        source=source,
        symbol=symbol,
        event_ms=at,
        receipt_ms=at if receipt is None else receipt,
        schema_version=1,
        complete=complete,
        payload=json.dumps(payload),
    )
    return prepare([raw])[1]


def gap_keys(data, prefix=("gp|", "bg|")):
    return {k: v.tolist() for k, v in data.items() if k.startswith(prefix)}


def test_every_marker_form_is_digested_with_its_loss_window(tmp_path):
    segments = tmp_path / "segments"
    dropped = dict(
        coverage_gap=True, gap_start_ms=100_000, gap_end_ms=120_000, source="binance", dropped_events=4
    )
    rows = [
        trade(40_000, "real", exchange="binance"),
        # Recorder drops (storage.py): a stated window, stamped later; twice, kept once.
        *envelope("native/binance/control/gap", "BTCUSDT", 150_000, dropped),
        *envelope("native/binance/control/gap", "BTCUSDT", 150_000, dropped),
        *envelope(
            "native/binance/control/gap",
            "BTCUSDT",
            130_000,
            dropped | dict(gap_start_ms=125_000, gap_end_ms=129_000),
        ),
        # An unusable stated window falls back to the silence-plus-resume window.
        *envelope(
            "native/binance/control/gap",
            "BTCUSDT",
            160_000,
            dropped | dict(gap_start_ms=170_000, gap_end_ms=160_000),
        ),
        # A native venue disconnect, noticed when the receive timed out.
        *envelope(
            "native/okx/control/gap", "ETHUSDT", 60_000, {"reason": "ConnectionClosed", "exchange": "okx"}
        ),
        # The Bybit stream invalidated for every symbol.
        *envelope("control/gap", "ALL", 70_000, {"reason": "subscription rotation failed"}),
        # The market source switched (scanner_market_data.py): a break for the whole venue.
        *envelope("control/source_change", "ALL", 90_000, {"previous": "bybit", "current": "binance"}),
        # A malformed Bybit trade envelope, preserved by the recorder as a gap.
        *envelope("ws/publicTrade.XRPUSDT", "XRPUSDT", 80_000, {"data": [{"p": "-1"}]}, complete=True),
        # A depth gap: the book, not the trades.
        *envelope(
            "native/binance/control/book_gap", "BTCUSDT", 95_000, {"reason": "TimeoutError"}, complete=True
        ),
        # Not recording gaps for trades.
        *envelope(
            "native/binance/control/subscribed", "BTCUSDT", 96_000, {"symbols": ["BTCUSDT"]}, complete=True
        ),
        *envelope("control/rotation", "ALL", 97_000, {"added": [], "removed": ["ETHUSDT"]}, complete=True),
    ]
    segment(segments, 1_000_000, rows)
    tail(segments, 2_000_000)
    tick_digest.digest(segments, tmp_path / "ticks")
    data = union(tmp_path / "ticks")
    silence, resume = tick_digest.STREAM_SILENCE_MS, tick_digest.RESUME_MS
    assert (silence, resume) == (35_000, 120_000)
    assert gap_keys(data) == {
        "gp|binance|BTCUSDT|t": [150_000, 130_000, 160_000],
        "gp|binance|BTCUSDT|from": [100_000, 125_000, 160_000 - silence],
        "gp|binance|BTCUSDT|to": [120_000, 129_000, 160_000 + resume],  # Stated windows kept.
        "gp|okx|ETHUSDT|t": [60_000],
        "gp|okx|ETHUSDT|from": [60_000 - silence],
        "gp|okx|ETHUSDT|to": [60_000 + resume],
        "gp|bybit|*|t": [70_000, 90_000],
        "gp|bybit|*|from": [70_000 - silence, 90_000 - silence],
        "gp|bybit|*|to": [70_000 + resume, 90_000 + resume],
        "gp|bybit|XRPUSDT|t": [80_000],
        "gp|bybit|XRPUSDT|from": [80_000 - silence],
        "gp|bybit|XRPUSDT|to": [80_000 + resume],
        "bg|binance|BTCUSDT|t": [95_000],
    }
    assert all(v.dtype == np.int64 for k, v in data.items() if k.startswith(("gp|", "bg|")))
    assert sorted(k for k in data if k.startswith("tr|")) == [f"tr|binance|BTCUSDT|{c}" for c in "pqt"]
    assert data["tr|binance|BTCUSDT|t"].tolist() == [40_000]


def test_recovery_marker_window_is_the_lost_batch_not_its_row_time(tmp_path):
    """A failed batch is dropped, recording is suspended, and the next batch carries the marker."""
    segments = tmp_path / "segments"
    t0 = 1_765_000_000_000
    lost = dict(
        coverage_gap=True,
        gap_start_ms=t0 + 165_000,
        gap_end_ms=t0 + 194_000,
        reason="RECORDER_RECOVERY",
        source="binance",
        dropped_events=40,
    )
    marker = envelope("native/binance/control/gap", "BTCUSDT", t0 + 209_000, lost)
    segment(segments, t0 + 210_000, [trade(t0 + 200_000, "after", exchange="binance"), *marker])
    tail(segments, t0 + 300_000)
    tick_digest.digest(segments, tmp_path / "ticks")
    assert gap_keys(union(tmp_path / "ticks")) == {
        "gp|binance|BTCUSDT|t": [t0 + 209_000],
        "gp|binance|BTCUSDT|from": [t0 + 165_000],
        "gp|binance|BTCUSDT|to": [t0 + 194_000],
    }


def test_interval_after_a_break_never_touches_even_when_receipts_reach_back(tmp_path):
    segments = tmp_path / "segments"
    segment(segments, 1_000_000, [trade(1_000_000, "a")])
    segments.joinpath("1015000-bad00000.parquet").write_bytes(b"not parquet")
    segments.joinpath("1015000-bad00000.manifest.json").write_text("{}")
    # A clock step back: this segment's receipts start before the previous interval ended.
    segment(segments, 1_030_000, [trade(1_030_000, "b")], receipts=(999_000, 1_030_000))
    tail(segments, 1_045_000)
    tick_digest.digest(segments, tmp_path / "ticks")
    data = union(tmp_path / "ticks")
    assert data["cv|from"].tolist() == [986_000, 1_000_002]
    assert data["cv|to"].tolist() == [1_000_000, 1_030_000]
    assert data["cv|from"][1] > data["cv|to"][0] + 1  # Not joined by a reader's 1 ms touching rule.


def test_marker_without_a_stated_window_covers_the_silence_and_the_resume_tail(tmp_path):
    segments = tmp_path / "segments"
    t0 = 1_765_000_000_000
    stopped = {"reason": "subscription stopped", "exchange": "binance", "connection_id": "c"}
    stated = dict(coverage_gap=True, gap_start_ms=t0 + 1_000, gap_end_ms=t0 + 2_000)
    rows = [
        *envelope("native/binance/control/gap", "BTCUSDT", t0 + 230_000, stopped),
        *envelope("native/binance/control/gap", "ETHUSDT", t0 + 9_000, stated),
    ]
    segment(segments, t0 + 240_000, rows)
    tail(segments, t0 + 300_000)
    tick_digest.digest(segments, tmp_path / "ticks")
    data = union(tmp_path / "ticks")
    assert data["gp|binance|BTCUSDT|from"].tolist() == [t0 + 230_000 - tick_digest.STREAM_SILENCE_MS]
    assert data["gp|binance|BTCUSDT|to"].tolist() == [t0 + 230_000 + tick_digest.RESUME_MS]
    assert data["gp|binance|ETHUSDT|from"].tolist() == [t0 + 1_000]
    assert data["gp|binance|ETHUSDT|to"].tolist() == [t0 + 2_000]


# Integrity: the recorder states the parquet's SHA-256; the digest verifies it and records its parts'.


def sealed(directory, name):
    """Add the recorder's `parquet_sha256` to a test segment's manifest."""
    manifest_path = directory / f"{name}.manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["parquet_sha256"] = hashlib.sha256((directory / f"{name}.parquet").read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest))
    return name


def flip_byte(path, at=None):
    data = bytearray(path.read_bytes())
    at = len(data) // 2 if at is None else at
    data[at] ^= 0x01
    path.write_bytes(bytes(data))


def test_verified_segment_is_digested_and_counted_verified(tmp_path):
    segments = tmp_path / "segments"
    names = [sealed(segments, n) for n in series(segments, 0, 2)]
    tail(segments, 1_000_000 + 2 * STEP)
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert (summary["verified"], summary["unverified"], summary["checksum_mismatch"]) == (2, 0, 0)
    assert (summary["verified_total"], summary["unverified_total"], summary["checksum_mismatch_total"]) == (
        2,
        0,
        0,
    )
    assert summary["last"] == names[-1] and summary["unreadable"] == 0
    assert union(tmp_path / "ticks")["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_015_000]


def test_flipped_byte_skips_the_segment_at_once_and_leaves_a_hole(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    names = [sealed(segments, n) for n in series(segments, 0, 4)]
    tail(segments, 1_000_000 + 4 * STEP)
    flip_byte(segments / f"{names[1]}.parquet")
    before = {p.name: (p.stat().st_mtime_ns, p.read_bytes()) for p in segments.iterdir()}
    out = tmp_path / "ticks"
    summary = tick_digest.digest(segments, out, part_segments=2)
    assert {p.name: (p.stat().st_mtime_ns, p.read_bytes()) for p in segments.iterdir()} == before
    assert (summary["checksum_mismatch"], summary["unreadable"], summary["verified"]) == (1, 1, 3)
    record = dict(
        checksum_mismatch_total=1,
        last_checksum_mismatch=names[1],
        last_checksum_mismatch_ms=1_015_000,
        unreadable_total=1,
        last_unreadable=names[1],
        last_unreadable_ms=1_015_000,
    )
    assert {k: summary[k] for k in record} == record
    # Not retried: wrong bytes are not transient; later segments are digested in the same run.
    assert summary["failing_segment"] is None and summary["failing_attempts"] == 0
    assert summary["last"] == names[-1]
    data = union(out)
    assert data["tr|bybit|BTCUSDT|t"].tolist() == [1_000_000, 1_030_000, 1_045_000]
    # Its receipts (1_001_000..1_015_000) are a hole: the next interval never touches the first.
    assert merged_coverage(data) == [[986_000, 1_000_000], [1_016_000, 1_045_000]]
    again = tick_digest.digest(segments, out)
    assert again["segments"] == 0 and {k: again[k] for k in record} == record


def test_mismatch_never_reaches_the_parquet_reader(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    names = [sealed(segments, n) for n in series(segments, 0, 2)]
    tail(segments, 1_000_000 + 2 * STEP)
    flip_byte(segments / f"{names[0]}.parquet")
    read, calls = tick_digest.pq.read_table, []

    def spy(source, **kwargs):
        calls.append(source)
        return read(source, **kwargs)

    monkeypatch.setattr(tick_digest.pq, "read_table", spy)
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert summary["checksum_mismatch"] == 1 and len(calls) == 1  # Only the intact segment is parsed.


def test_manifest_without_a_usable_hash_is_digested_and_counted_unverified(tmp_path):
    segments = tmp_path / "segments"
    plain = series(segments, 0, 1)[0]  # No `parquet_sha256`: recorded before the key existed.
    unusable = []
    for at, value in ((1_015_000, "not hex"), (1_030_000, "abc123"), (1_045_000, None)):
        name = segment(segments, at, [trade(at, f"odd{at}")])
        manifest = json.loads((segments / f"{name}.manifest.json").read_text())
        (segments / f"{name}.manifest.json").write_text(json.dumps(manifest | {"parquet_sha256": value}))
        unusable.append(name)
    tail(segments, 1_060_000)
    summary = tick_digest.digest(segments, tmp_path / "ticks")
    assert (summary["unverified"], summary["verified"], summary["checksum_mismatch"]) == (4, 0, 0)
    assert summary["unverified_total"] == 4 and summary["unreadable"] == 0
    assert summary["last"] == unusable[-1] and plain < unusable[0]
    assert union(tmp_path / "ticks")["tr|bybit|BTCUSDT|t"].tolist() == [
        1_000_000,
        1_015_000,
        1_030_000,
        1_045_000,
    ]


def test_old_state_without_integrity_keys_loads_and_counts_from_zero(tmp_path):
    segments = tmp_path / "segments"
    names = [sealed(segments, n) for n in series(segments, 0, 3)]
    tail(segments, 1_000_000 + 3 * STEP)
    out = tmp_path / "ticks"
    out.mkdir()
    old = {
        k: v for k, v in tick_digest.STATE_FIELDS.items() if k not in ("verified_total", "unverified_total")
    }
    old = {k: v for k, v in old.items() if "checksum" not in k and k != "part_sha256"}
    (out / "state.json").write_text(json.dumps(old | {"last": names[0], "unreadable_total": 4}))
    summary = tick_digest.digest(segments, out)
    assert summary["segments"] == 2 and summary["verified_total"] == 2 and summary["unreadable_total"] == 4
    assert summary["checksum_mismatch_total"] == 0 and summary["last_checksum_mismatch"] is None
    assert summary["unverified_total"] == 0
    assert tick_digest.persistent_fields(out)["verified_total"] == 2


def recorded_parts(out):
    return json.loads((out / "state.json").read_text())["part_sha256"]


def test_part_hash_is_recorded_and_survives_later_runs(tmp_path):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    out = tmp_path / "ticks"
    tick_digest.digest(segments, out)
    first = recorded_parts(out)
    assert list(first) == ["part-1000000-1015000.npz"]
    data = (out / "part-1000000-1015000.npz").read_bytes()
    assert first["part-1000000-1015000.npz"] == dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))
    series(segments, 5, 2)  # The old tail becomes digestible, and a new tail arrives.
    tail(segments, 1_000_000 + 7 * STEP)
    tick_digest.digest(segments, out)  # A new run (a restarted process) keeps the earlier record.
    later = recorded_parts(out)
    assert len(later) == 2 and later["part-1000000-1015000.npz"] == first["part-1000000-1015000.npz"]
    for name, entry in later.items():
        data = (out / name).read_bytes()
        assert entry == dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))


def test_crash_after_the_part_is_placed_keeps_its_hash(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    write_state = tick_digest._write_state

    def crash_on_advance(path, state):
        if "pending" not in state and state["last"]:
            raise RuntimeError("power lost")
        write_state(path, state)

    monkeypatch.setattr(tick_digest, "_write_state", crash_on_advance)
    with pytest.raises(RuntimeError):
        tick_digest.digest(segments, tmp_path / "ticks")
    monkeypatch.undo()
    out = tmp_path / "ticks"
    pending = json.loads((out / "state.json").read_text())["pending"]
    assert pending["part"] in pending["state"]["part_sha256"]  # Durable before the part moved.
    assert tick_digest.digest(segments, out)["segments"] == 0  # Adopted, not redone.
    data = (out / pending["part"]).read_bytes()
    assert recorded_parts(out)[pending["part"]]["sha256"] == hashlib.sha256(data).hexdigest()


def test_crash_before_the_part_is_placed_redoes_it_with_a_hash(tmp_path, monkeypatch):
    segments = tmp_path / "segments"
    series(segments, 0, 2)
    tail(segments, 1_000_000 + 2 * STEP)
    real = os.replace

    def replace(src, dst):
        if str(src).endswith(".npz.tmp"):
            raise RuntimeError("power lost")
        real(src, dst)

    monkeypatch.setattr(tick_digest.os, "replace", replace)
    with pytest.raises(RuntimeError):
        tick_digest.digest(segments, tmp_path / "ticks")
    monkeypatch.undo()
    out = tmp_path / "ticks"
    assert not list(out.glob("part-*.npz"))
    redo = tick_digest.digest(segments, out)
    assert redo["segments"] == 2
    assert sorted(os.listdir(out)) == ["part-1000000-1015000.npz", "state.json"]
    data = (out / "part-1000000-1015000.npz").read_bytes()
    assert recorded_parts(out) == {
        "part-1000000-1015000.npz": dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))
    }


def test_maintenance_status_reports_the_integrity_counts(settings):
    segments = settings.data_dir / "segments"
    names = [sealed(segments, n) for n in series(segments, 0, 2)]
    series(segments, 2, 1)  # One unverified segment.
    tail(segments, 1_000_000 + 3 * STEP)
    flip_byte(segments / f"{names[0]}.parquet")
    store = Store(settings.data_dir)
    status = capacity.tick_digest_step(digest_settings(settings), store, at_ms=now_ms())
    expected = dict(
        verified=1,
        checksum_mismatch=1,
        unverified=1,
        verified_total=1,
        checksum_mismatch_total=1,
        last_checksum_mismatch=names[0],
        last_checksum_mismatch_ms=1_000_000,
        unverified_total=1,
        unreadable_total=1,
    )
    assert {k: status[k] for k in expected} == expected
    assert {k: store.get("tick_digest_health")[k] for k in expected} == expected
    store.close()


def test_recorder_states_the_parquet_hash_and_the_digest_verifies_it(settings):
    from bybit_flow.storage import Recorder

    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    base = 1_800_000_000_000
    for i in range(5):
        at = base + i * STEP
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="BTCUSDT",
                    receipt_ms=at,
                    event_ms=at,
                    schema_version=1,
                    complete=True,
                    payload=json.dumps({"symbols": ["BTCUSDT"]}),
                )
            ]
        )
    segments = settings.data_dir / "segments"
    manifests = sorted(segments.glob("*.manifest.json"))
    assert len(manifests) == 5
    for path in manifests:
        manifest = json.loads(path.read_text())
        parquet = (segments / (manifest["id"] + ".parquet")).read_bytes()
        assert manifest["parquet_sha256"] == hashlib.sha256(parquet).hexdigest()
        stored = store.db.execute("SELECT payload FROM segments WHERE id=?", (manifest["id"],)).fetchone()
        assert json.loads(stored[0]) == manifest
    summary = tick_digest.digest(segments, settings.data_dir / "ticks")
    assert (summary["segments"], summary["verified"], summary["unverified"]) == (2, 2, 0)
    store.close()


def test_completeness_accepts_new_manifests_and_old_ones_without_the_parquet_hash(settings):
    from bybit_flow.ml.completeness import EvidenceReader
    from bybit_flow.storage import Recorder

    store = Store(settings.data_dir)
    recorder = Recorder(store, settings)
    base = 1_800_000_000_000
    for i in range(2):
        at = base + i * STEP
        recorder.flush(
            [
                dict(
                    source="control/subscribed",
                    symbol="ALL",
                    receipt_ms=at,
                    event_ms=at,
                    schema_version=1,
                    complete=True,
                    payload="{}",
                )
            ]
        )
    rows = [json.loads(r[0]) for r in store.db.execute("SELECT payload FROM segments ORDER BY id")]
    new, old = rows
    assert "parquet_sha256" in new
    # A segment recorded before the key existed: neither the sidecar nor the stored row has it.
    old.pop("parquet_sha256")
    sidecar = settings.data_dir / "segments" / f"{old['id']}.manifest.json"
    sidecar.write_text(json.dumps(old, indent=2))
    with store.db:
        store.db.execute("UPDATE segments SET payload=? WHERE id=?", (json.dumps(old), old["id"]))
    reader = EvidenceReader(store, set())
    for manifest in (new, old):
        value = reader.read(manifest, None)
        assert value["valid"] and value["reason"] is None, value
    store.close()
