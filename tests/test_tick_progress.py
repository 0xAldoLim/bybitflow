"""Progress toward the tick rules' re-run point: equal to `ticks status`, cached per part, display only."""

import json
import os
import zipfile
from datetime import UTC, datetime

import numpy as np
import pytest
from pydantic import SecretStr
from test_weekly_digest import MONDAY, configured, transport

from bybit_flow import capacity, tick_features, tick_progress, weekly_digest
from bybit_flow.storage import Store, now_ms

DAY = 86_400_000
H = 3_600_000
M = 60_000
NOW = now_ms()
T0 = 1_800_000_000_000 - 1_800_000_000_000 % DAY + 22 * H  # 22:00 UTC: runs cross midnight


def trades(start, end, step=30_000):
    return np.arange(start, end + 1, step, dtype=np.int64)


def part(directory, name, symbols, coverage=None):
    """A part with the digest's keys: Binance trades per symbol, a Bybit tape and optional coverage."""
    out = {}
    for symbol, t in symbols.items():
        t = np.asarray(t, dtype=np.int64)
        out[f"tr|binance|{symbol}|t"] = t
        out[f"tr|binance|{symbol}|p"] = np.full(len(t), 100.0)
        out[f"tr|binance|{symbol}|q"] = np.ones(len(t), dtype=np.float32)
        out[f"tr|bybit|{symbol}|t"] = t[::2]  # Not Binance: never counted.
        out[f"tr|bybit|{symbol}|p"] = np.full(len(t[::2]), 100.0)
        out[f"tr|bybit|{symbol}|q"] = np.ones(len(t[::2]), dtype=np.float32)
        out[f"lq|binance|{symbol}|t"] = t[:1]
        out[f"lq|binance|{symbol}|v"] = np.ones((1, 1))
    if coverage is not None:
        out["cv|from"] = np.array([c[0] for c in coverage], dtype=np.int64)
        out["cv|to"] = np.array([c[1] for c in coverage], dtype=np.int64)
        out["cv|gap_ms"] = np.array([60_000], dtype=np.int64)
    path = directory / name
    np.savez_compressed(path, **out)
    return path


def digest_dir(tmp_path):
    """Four parts: a run spanning the first two, a 10-minute gap, a later day, and an overlapping part."""
    d = tmp_path / "ticks"
    d.mkdir()
    # BTC: one run from T0 to T0 + 3 h across parts 1 and 2 (the boundary step is 90 s, under 120 s).
    part(d, "part-1-2.npz", {"BTCUSDT": trades(T0, T0 + H)}, coverage=[(T0 - M, T0 + H + 20_000)])
    part(
        d,
        "part-3-4.npz",
        {
            "BTCUSDT": np.r_[trades(T0 + H + 90_000, T0 + 3 * H), trades(T0 + 3 * H + 10 * M, T0 + 4 * H)],
            "ETHUSDT": trades(T0 + 30 * M, T0 + 2 * H + 30 * M),
        },
        coverage=[(T0 + H + 20_000, T0 + 2 * H), (T0 + 2 * H + 5 * M, T0 + 4 * H)],
    )
    # Three days later: a separate run on another UTC day, no coverage keys (an old part).
    part(d, "part-5-6.npz", {"BTCUSDT": trades(T0 + 3 * DAY, T0 + 3 * DAY + 2 * H)})
    # Overlaps part 2 in time: fills nothing new but repeats rows, and extends ETH by one isolated trade.
    part(
        d,
        "part-7-8.npz",
        {"BTCUSDT": trades(T0 + 2 * H, T0 + 2 * H + 20 * M), "ETHUSDT": np.array([T0 + 5 * H])},
    )
    return d


def cli(directory):
    report = tick_features.status(directory)
    rows = report["symbols"]
    return dict(
        symbol_hours=round(sum(s["continuous_hours"] for s in rows), 2),
        known_hours=round(sum(s["known_hours"] for s in rows), 2),
        days=report["days"],
        text=tick_features.render_status(report),
    )


def counted(monkeypatch):
    opened = []
    real = tick_progress._open

    def spy(path):
        opened.append(os.path.basename(path))
        return real(path)

    monkeypatch.setattr(tick_progress, "_open", spy)
    return opened


def test_totals_equal_ticks_status_with_a_run_across_parts_and_a_gap(tmp_path):
    d = digest_dir(tmp_path)
    got = tick_progress.update(d, at_ms=5)
    expected = cli(d)
    assert (got["symbol_hours"], got["known_hours"], got["days"]) == (
        expected["symbol_hours"],
        expected["known_hours"],
        expected["days"],
    )
    # By hand: BTC 3 h + 50 min + 2 h; ETH 2 h (the isolated trade is a run of length zero).
    assert got["symbol_hours"] == round(3 + 50 / 60, 2) + 2.0 + 2.0
    # Days: 22:00 to 02:00 crosses midnight (two days), plus one day three days later.
    assert got["days"] == 3 and got["first_day"] != got["last_day"]
    assert f"{got['symbol_hours']:.2f} of 3,000 symbol-hours, 3 of 20 UTC days" in expected["text"]
    assert got["state"] == "MEASURED" and got["parts"] == got["parts_read"] == 4 and got["parts_pending"] == 0
    assert got["target_symbol_hours"] == 3000 and got["target_days"] == 20
    assert not got["symbol_hours_met"] and not got["days_met"] and not got["rerun_point_reached"]


def test_second_call_opens_no_unchanged_part_and_a_new_part_only_once(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    opened = counted(monkeypatch)
    first = tick_progress.update(d)
    assert sorted(opened) == ["part-1-2.npz", "part-3-4.npz", "part-5-6.npz", "part-7-8.npz"]
    opened.clear()
    second = tick_progress.update(d)
    assert opened == [] and second["symbol_hours"] == first["symbol_hours"]
    # A new part that continues the later run: only it is read, and the run joins across parts.
    part(d, "part-9-9.npz", {"BTCUSDT": trades(T0 + 3 * DAY + 2 * H + 60_000, T0 + 3 * DAY + 3 * H)})
    third = tick_progress.update(d)
    assert opened == ["part-9-9.npz"]
    assert third["symbol_hours"] == cli(d)["symbol_hours"] == first["symbol_hours"] + 1.0


def test_work_per_call_is_bounded_and_partial_totals_never_exceed_the_full_count(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    full = cli(d)
    opened = counted(monkeypatch)
    seen = []
    while True:
        got = tick_progress.update(d, max_parts=1)
        seen.append(got)
        if got["state"] == "MEASURED":
            break
        assert got["parts_pending"] > 0 and got["symbol_hours"] <= full["symbol_hours"]
        assert got["days"] <= full["days"]
    assert len(seen) == 4 and len(opened) == 4
    assert seen[-1]["symbol_hours"] == full["symbol_hours"] and seen[-1]["days"] == full["days"]
    # A time budget already spent still leaves the call bounded: nothing more is read.
    part(d, "part-9-9.npz", {"SOLUSDT": trades(T0, T0 + H)})
    late = tick_progress.update(d, time_budget_s=0, clock=iter([0, 1, 2]).__next__)
    assert late["state"] == "MEASURING" and late["parts_pending"] == 1


def test_changed_part_resets_the_cache_and_reads_everything_again(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    tick_progress.update(d)
    opened = counted(monkeypatch)
    part(d, "part-5-6.npz", {"BTCUSDT": trades(T0 + 3 * DAY, T0 + 3 * DAY + H)})
    os.utime(d / "part-5-6.npz", ns=(1, 1))  # A different identity even on a coarse clock.
    got = tick_progress.update(d)
    assert len(opened) == 4 and got["symbol_hours"] == cli(d)["symbol_hours"]


def test_corrupt_part_is_counted_and_matches_the_command_which_skips_it_too(tmp_path):
    d = digest_dir(tmp_path)
    (d / "part-6-6.npz").write_bytes(b"PK\x03\x04 not a zip at all")
    got = tick_progress.update(d)
    assert got["unreadable_parts"] == 1 and got["state"] == "MEASURED"
    assert got["symbol_hours"] == cli(d)["symbol_hours"]
    cache = json.loads((d / tick_progress.CACHE).read_text())
    assert cache["parts"]["part-6-6.npz"][2] == "unreadable"


@pytest.mark.parametrize("damage", ["{not json", '{"version": 1, "parts": []}', "[1, 2]"])
def test_damaged_cache_is_discarded_and_rebuilt(tmp_path, damage):
    d = digest_dir(tmp_path)
    (d / tick_progress.CACHE).write_text(damage)
    assert tick_progress.update(d)["symbol_hours"] == cli(d)["symbol_hours"]


def test_no_directory_is_not_measured(tmp_path):
    assert tick_progress.update(tmp_path / "missing") is None


def digest_settings(settings):
    return settings.model_copy(update=dict(tick_digest=True, tick_digest_minutes=30))


def test_maintenance_stores_progress_and_a_corrupt_part_does_not_break_the_step(settings, monkeypatch):
    d = digest_dir(settings.data_dir)
    (d / "part-6-6.npz").write_bytes(b"garbage")
    (settings.data_dir / "segments").mkdir()
    store = Store(settings.data_dir)
    status = capacity.tick_digest_step(digest_settings(settings), store, at_ms=NOW)
    assert status["state"] == "DIGESTED"
    stored = store.get(capacity.TICK_PROGRESS_KEY)
    assert stored["symbol_hours"] == cli(d)["symbol_hours"] and stored["unreadable_parts"] == 1
    assert stored["at_ms"] == NOW
    store.close()


def test_progress_failure_keeps_the_last_numbers_without_text_and_never_raises(settings, monkeypatch):
    digest_dir(settings.data_dir)
    (settings.data_dir / "segments").mkdir()
    store = Store(settings.data_dir)
    cfg = digest_settings(settings)
    first = capacity.tick_digest_step(cfg, store, at_ms=NOW)
    measured = store.get(capacity.TICK_PROGRESS_KEY)

    def explode(*args, **kwargs):
        raise RuntimeError(f"secret at {settings.data_dir}")

    monkeypatch.setattr(tick_progress, "update", explode)
    later = capacity.tick_digest_step(cfg, store, at_ms=NOW + 31 * M)
    assert first["state"] == later["state"] == "DIGESTED"
    stored = store.get(capacity.TICK_PROGRESS_KEY)
    assert stored["state"] == "ERROR" and stored["error_type"] == "RuntimeError"
    assert stored["symbol_hours"] == measured["symbol_hours"] and stored["error_at_ms"] == NOW + 31 * M
    assert "secret" not in json.dumps(stored)
    store.close()


def test_unfinished_measurement_continues_on_polls_between_digest_runs(settings, monkeypatch):
    digest_dir(settings.data_dir)
    (settings.data_dir / "segments").mkdir()
    monkeypatch.setattr(tick_progress, "MAX_PARTS", 1)
    store = Store(settings.data_dir)
    cfg = digest_settings(settings)
    capacity.tick_digest_step(cfg, store, at_ms=NOW)
    assert store.get(capacity.TICK_PROGRESS_KEY)["parts_pending"] == 3
    for poll in range(1, 4):  # Not due for the digest: only the measurement continues.
        assert capacity.tick_digest_step(cfg, store, at_ms=NOW + poll * 30_000) is None
    stored = store.get(capacity.TICK_PROGRESS_KEY)
    assert (
        stored["state"] == "MEASURED"
        and stored["symbol_hours"] == cli(settings.data_dir / "ticks")["symbol_hours"]
    )
    store.close()


def test_api_returns_targets_and_a_missing_value_as_none(settings):
    from fastapi.testclient import TestClient

    from bybit_flow.app import create_app

    cfg = settings.model_copy(update={"admin_token": SecretStr("test-password")})
    with TestClient(create_app(cfg)) as client:
        assert client.get("/api/ticks").status_code == 401
        auth = ("research", "test-password")
        body = client.get("/api/ticks", auth=auth).json()
        assert body["progress"] is None and body["digest"] is None
        assert body["targets"] == dict(symbol_hours=3000, days=20)
        store = Store(settings.data_dir)
        store.put(capacity.TICK_PROGRESS_KEY, dict(symbol_hours=12.5, days=2, state="MEASURED"))
        store.put(capacity.TICK_DIGEST_KEY, dict(at_ms=7, state="DIGESTED", segments=3))
        store.close()
        body = client.get("/api/ticks", auth=auth).json()
        assert body["progress"]["symbol_hours"] == 12.5
        assert body["digest"] == dict(state="DIGESTED", at_ms=7)


def test_dashboard_renders_missing_partial_and_met_values():
    import shutil
    import subprocess
    from pathlib import Path

    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js not installed")
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [node, str(root / "tests/dashboard_ticks.cjs")], cwd=root, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_weekly_digest_line_states_how_current_the_figures_are():
    line = weekly_digest.tick_line
    end = " (the tick rules' fixed re-run point)."
    assert line(dict(state="MEASURED", symbol_hours=895.36, days=12)) == (
        "Tick dataset: 895.3 of 3,000 symbol-hours, 12 of 20 UTC days" + end
    )
    assert line(dict(state="MEASURING", symbol_hours=10.0, days=1, parts_pending=4)) == (
        "Tick dataset: 10.0 of 3,000 symbol-hours, 1 of 20 UTC days (so far; 4 parts still to read)" + end
    )
    december = int(datetime(2026, 12, 1, 23, 59, tzinfo=UTC).timestamp() * 1000)
    failed = dict(state="ERROR", error_type="OSError", symbol_hours=10.0, days=1, at_ms=december)
    assert line(failed) == (
        "Tick dataset: 10.0 of 3,000 symbol-hours, 1 of 20 UTC days "
        "(measurement failed; figures from 2026-12-01 UTC)" + end
    )
    # A failure with no earlier figures, or anything malformed, is left out.
    for value in (
        None,
        [1, 2],
        dict(state="ERROR", error_type="RuntimeError"),
        dict(state="ERROR", symbol_hours=10.0, days=1),  # No measurement time.
        dict(state="MEASURING", symbol_hours=10.0, days=1),  # No pending count.
        dict(state="MEASURED", symbol_hours="10", days=1),
        dict(state="MEASURED", symbol_hours=float("nan"), days=1),
        dict(state="MEASURED", symbol_hours=10.0, days=-1),
        dict(state="MEASURED", symbol_hours=True, days=1),
        dict(state="SOMETHING", symbol_hours=10.0, days=1),
        dict(symbol_hours=10.0, days=1),
    ):
        assert line(value) is None, value


def test_display_is_rounded_down_so_a_target_is_never_shown_reached_early():
    assert weekly_digest.floor_tenth(2999.96) == 2999.9
    assert weekly_digest.floor_tenth(2.3) == 2.3 and weekly_digest.floor_tenth(3000.0) == 3000.0
    text = weekly_digest.tick_line(dict(state="MEASURED", symbol_hours=2999.96, days=20))
    assert "2,999.9 of 3,000 symbol-hours" in text


async def test_weekly_digest_message_carries_the_stored_progress(settings, monkeypatch):
    from bybit_flow.notifications import Notifier

    store = Store(settings.data_dir)
    sent = []
    hour = 3_600_000
    assert await weekly_digest.send(Notifier(configured(settings), store, transport(sent)), MONDAY + 7 * hour)
    assert "Tick dataset" not in sent[0][1]["embeds"][0]["description"]
    store.put(capacity.TICK_PROGRESS_KEY, dict(symbol_hours=3120.0, days=21, state="MEASURED"))
    week = MONDAY + 7 * 24 * hour + 7 * hour
    assert await weekly_digest.send(Notifier(configured(settings), store, transport(sent)), week) == "sent"
    text = sent[1][1]["embeds"][0]["description"]
    assert "Tick dataset: 3,120.0 of 3,000 symbol-hours, 21 of 20 UTC days (the tick" in text
    for word in ("validated", "sufficient", "profitable"):
        assert word not in text.lower()
    # A failure without earlier figures: the line is left out.
    store.put(capacity.TICK_PROGRESS_KEY, dict(state="ERROR", error_type="OSError", error_at_ms=week))
    later = week + 7 * 24 * hour
    assert await weekly_digest.send(Notifier(configured(settings), store, transport(sent)), later) == "sent"
    assert "Tick dataset" not in sent[2][1]["embeds"][0]["description"]
    store.close()


# --- Mutation-sensitive cases: run joins, deletions, transient failures, partial parts.


def test_runs_join_across_parts_at_exactly_120_s_and_split_one_ms_later(tmp_path):
    for gap, joined in ((120_000, True), (120_001, False)):
        d = tmp_path / str(gap)
        d.mkdir()
        part(d, "part-1-1.npz", {"BTCUSDT": trades(T0, T0 + H)})
        part(d, "part-2-2.npz", {"BTCUSDT": trades(T0 + H + gap, T0 + 2 * H + gap)})
        got = tick_progress.update(d)
        expected = round((2 * H + (gap if joined else 0)) / H, 2)
        assert got["symbol_hours"] == cli(d)["symbol_hours"] == expected


def test_a_deleted_part_resets_the_cache(tmp_path):
    d = digest_dir(tmp_path)
    before = tick_progress.update(d)
    (d / "part-3-4.npz").unlink()  # It joined the first run to the rest.
    after = tick_progress.update(d)
    assert after["symbol_hours"] == cli(d)["symbol_hours"] < before["symbol_hours"]
    assert after["parts"] == after["parts_read"] == 3


def failing_open(monkeypatch, name, times):
    """`_open` raises OSError for part `name` on its first `times` opens (always when None)."""
    real, opened = tick_progress._open, []

    def flaky(path):
        if os.path.basename(path) == name:
            opened.append(name)
            if times is None or len(opened) <= times:
                raise OSError(5, "Input/output error")
        return real(path)

    monkeypatch.setattr(tick_progress, "_open", flaky)
    return opened


def test_a_transient_open_failure_stays_pending_and_is_retried(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    failing_open(monkeypatch, "part-3-4.npz", 1)
    first = tick_progress.update(d)
    assert first["state"] == "MEASURING" and first["parts_pending"] == 1 and first["unreadable_parts"] == 0
    assert first["symbol_hours"] < cli(d)["symbol_hours"]
    second = tick_progress.update(d)
    assert second["state"] == "MEASURED" and second["unreadable_parts"] == 0
    assert second["symbol_hours"] == cli(d)["symbol_hours"]


def test_a_part_failing_on_every_call_counts_unreadable_until_it_changes(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    opened = failing_open(monkeypatch, "part-3-4.npz", None)
    for attempt in range(1, tick_progress.FAILURE_ATTEMPTS):
        got = tick_progress.update(d)
        assert got["state"] == "MEASURING" and got["unreadable_parts"] == 0
        cache = json.loads((d / tick_progress.CACHE).read_text())
        assert cache["failing"]["part-3-4.npz"][2] == attempt
    given_up = tick_progress.update(d)
    assert given_up["state"] == "MEASURED" and given_up["unreadable_parts"] == 1
    assert len(opened) == tick_progress.FAILURE_ATTEMPTS
    assert tick_progress.update(d)["unreadable_parts"] == 1 and len(opened) == tick_progress.FAILURE_ATTEMPTS
    monkeypatch.undo()
    os.utime(d / "part-3-4.npz", ns=(2, 2))  # Replaced: read again.
    again = tick_progress.update(d)
    assert again["unreadable_parts"] == 0 and again["symbol_hours"] == cli(d)["symbol_hours"]


def corrupt_member(path, member):
    """Rewrite the npz with one array cut short after its header; the archive itself stays valid."""
    with zipfile.ZipFile(path) as z:
        items = [(info.filename, z.read(info.filename)) for info in z.infolist()]
    with zipfile.ZipFile(path, "w") as z:
        for name, data in items:
            z.writestr(name, data[: len(data) // 2] if name == member + ".npy" else data)  # Truncated.


def test_one_unreadable_symbol_skips_that_symbol_only_as_the_command_does(tmp_path):
    d = tmp_path / "ticks"
    d.mkdir()
    part(d, "part-1-1.npz", {"BTCUSDT": trades(T0, T0 + H), "ETHUSDT": trades(T0, T0 + 2 * H)})
    corrupt_member(d / "part-1-1.npz", "tr|binance|ETHUSDT|t")
    part(d, "part-2-2.npz", {"ETHUSDT": trades(T0 + 3 * H, T0 + 4 * H)})
    got = tick_progress.update(d)
    assert got["symbol_hours"] == cli(d)["symbol_hours"] == 2.0  # BTC 1 h kept, ETH 1 h from part 2.
    assert got["unreadable_parts"] == 0


@pytest.mark.parametrize(
    "damage",
    [
        lambda c: c["runs"].update(BTCUSDT="ab"),
        lambda c: c["runs"].update(BTCUSDT=[["x"], ["y"]]),
        lambda c: c.update(coverage=["", ""]),
        lambda c: c.update(coverage=[[5, 1], [6, 2]]),
        lambda c: c.update(parts=[]),
        lambda c: c.update(failing="x"),
        lambda c: c["runs"].update(BTCUSDT=[[5], [1]]),
    ],
)
def test_valid_json_with_damaged_data_is_rebuilt_in_the_same_call(tmp_path, damage):
    d = digest_dir(tmp_path)
    tick_progress.update(d)
    cache = json.loads((d / tick_progress.CACHE).read_text())
    damage(cache)
    (d / tick_progress.CACHE).write_text(json.dumps(cache))
    got = tick_progress.update(d)
    assert got["state"] == "MEASURED" and got["symbol_hours"] == cli(d)["symbol_hours"]


@pytest.mark.parametrize(
    "change",
    [
        lambda c, m: c["rules"].update(run_gap_ms=60_000),
        lambda c, m: c["rules"].update(day_min_ms=1),
        lambda c, m: m.setattr(tick_features, "VERSION", "tick_features/other"),
        lambda c, m: m.setattr(tick_progress, "RUN_GAP_MS", 60_000),
        lambda c, m: m.setattr(tick_progress, "DAY_MIN_MS", 1),
    ],
)
def test_a_cache_built_under_other_rules_is_discarded(tmp_path, monkeypatch, change):
    d = digest_dir(tmp_path)
    tick_progress.update(d)
    cache = json.loads((d / tick_progress.CACHE).read_text())
    assert cache["rules"] == dict(run_gap_ms=120_000, day_min_ms=3_600_000, features=tick_features.VERSION)
    change(cache, monkeypatch)
    (d / tick_progress.CACHE).write_text(json.dumps(cache))
    opened = counted(monkeypatch)
    tick_progress.update(d)
    assert len(opened) == 4


def test_a_day_counts_only_with_one_symbol_hour(tmp_path):
    # The reviewer's case: one full day, then 19 days each holding two trades 1 ms apart.
    d = tmp_path / "days"
    d.mkdir()
    start = T0 - T0 % DAY
    np.savez_compressed(d / "part-0.npz", **{"tr|binance|BTC|t": np.arange(start, start + DAY, 1000)})
    for i in range(1, 20):
        t = np.array([start + i * DAY + 5, start + i * DAY + 6], dtype=np.int64)
        np.savez_compressed(d / f"part-{i:02d}.npz", **{"tr|binance|XYZ|t": t})
    assert tick_progress.update(d)["days"] == cli(d)["days"] == 1
    # A run across midnight: 30 min before and 45 min after count for neither day alone,
    # until a second symbol adds 30 min to the first day (summed over symbols: 1 h).
    m = tmp_path / "midnight"
    m.mkdir()
    midnight = start + 5 * DAY
    part(m, "part-1-1.npz", {"BTCUSDT": trades(midnight - 30 * M, midnight + 45 * M)})
    assert tick_progress.update(m)["days"] == cli(m)["days"] == 0
    part(m, "part-2-2.npz", {"ETHUSDT": trades(midnight - 40 * M, midnight - 10 * M)})
    assert tick_progress.update(m)["days"] == cli(m)["days"] == 1


def test_api_tolerates_values_of_the_wrong_type(settings):
    from fastapi.testclient import TestClient

    from bybit_flow.app import create_app

    store = Store(settings.data_dir)
    store.put(capacity.TICK_DIGEST_KEY, "not a dict")
    store.put(capacity.TICK_PROGRESS_KEY, [1, 2])
    store.close()
    with TestClient(create_app(settings)) as client:
        response = client.get("/api/ticks")
        assert response.status_code == 200
        assert response.json()["digest"] is None and response.json()["progress"] is None


# Integrity: parts with a hash in the digest's state.json are checked before they are read.


def record_hashes(d, names):
    """Record the parts' current SHA-256 and size as the digest does (`state.json`, `part_sha256`)."""
    import hashlib

    recorded = {}
    for name in names:
        data = (d / name).read_bytes()
        recorded[name] = dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))
    (d / "state.json").write_text(json.dumps({"last": "", "part_sha256": recorded}))


def rewrite(path):
    """The same part rewritten with other prices: still a valid npz, no longer the recorded bytes."""
    with np.load(path) as z:
        arrays = {k: z[k] for k in z.files}
    arrays = {k: (v * 2 if k.endswith("|p") else v) for k, v in arrays.items()}
    np.savez_compressed(path, **arrays)


def test_legacy_parts_without_hashes_are_read_and_counted_unverified(tmp_path):
    d = digest_dir(tmp_path)
    got = tick_progress.update(d)
    assert (got["parts_read"], got["unreadable_parts"]) == (4, 0)
    assert (got["parts_unverified"], got["parts_checksum_mismatch"]) == (4, 0)
    assert got["symbol_hours"] == cli(d)["symbol_hours"]


def test_mismatching_part_is_unreadable_with_its_cause_and_matches_the_command(tmp_path):
    d = digest_dir(tmp_path)
    names = ["part-1-2.npz", "part-3-4.npz", "part-5-6.npz", "part-7-8.npz"]
    record_hashes(d, names)
    rewrite(d / "part-5-6.npz")
    got = tick_progress.update(d)
    assert (got["unreadable_parts"], got["parts_checksum_mismatch"], got["parts_unverified"]) == (1, 1, 0)
    assert got["symbol_hours"] == cli(d)["symbol_hours"]  # The command skips it too.
    assert got["state"] == "MEASURED"
    cache = json.loads((d / tick_progress.CACHE).read_text())
    assert cache["parts"]["part-5-6.npz"][2] == tick_progress.MISMATCH


def test_cache_does_not_hide_a_hash_recorded_after_the_part_was_read(tmp_path, monkeypatch):
    d = digest_dir(tmp_path)
    first = tick_progress.update(d)
    assert first["parts_unverified"] == 4 and first["parts_checksum_mismatch"] == 0
    names = ["part-1-2.npz", "part-3-4.npz", "part-5-6.npz", "part-7-8.npz"]
    record_hashes(d, names)
    # The part itself is untouched (same size and time); only the record now disagrees with its
    # bytes. The cached "read" made before the record existed must not survive.
    record = json.loads((d / "state.json").read_text())
    record["part_sha256"]["part-5-6.npz"]["sha256"] = "0" * 64
    (d / "state.json").write_text(json.dumps(record))
    opened = counted(monkeypatch)
    got = tick_progress.update(d)
    assert sorted(opened) == ["part-1-2.npz", "part-3-4.npz", "part-7-8.npz"]  # Re-read, mismatch not opened.
    assert (got["unreadable_parts"], got["parts_checksum_mismatch"], got["parts_unverified"]) == (1, 1, 0)
    assert got["symbol_hours"] == cli(d)["symbol_hours"]


def test_maintenance_stores_the_part_integrity_counts(settings):
    d = digest_dir(settings.data_dir)
    record_hashes(d, ["part-1-2.npz", "part-3-4.npz"])
    rewrite(d / "part-3-4.npz")
    (settings.data_dir / "segments").mkdir()
    store = Store(settings.data_dir)
    capacity.tick_digest_step(digest_settings(settings), store, at_ms=NOW)
    stored = store.get(capacity.TICK_PROGRESS_KEY)
    assert (stored["parts_checksum_mismatch"], stored["parts_unverified"], stored["unreadable_parts"]) == (
        1,
        2,
        1,
    )
    store.close()
