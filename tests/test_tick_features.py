import json
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from bybit_flow import cli, tick_digest, tick_features
from bybit_flow.config import Settings
from bybit_flow.normalization import SCHEMA, prepare
from bybit_flow.tick_features import load, minute_table

T0 = 1_800_000_000_000  # minute aligned
S = 1000
M = 60_000


def stream():
    return {}


def add_trades(st, venue, symbol, rows):
    st[f"tr|{venue}|{symbol}"] = np.array(rows, dtype=np.float64).reshape(-1, 3)


def add(st, key, rows, width):
    st[key] = np.array(rows, dtype=np.float64).reshape(-1, 1 + width)


def write_part(path, st, until=None, since=None, shuffle=None):
    """Write a part with the digest's key scheme; market rows filtered to since <= t <= until.

    Coverage (`st["cv"]`, rows of [from, to]) and gap markers (`gp|...` keys, rows of [t])
    are recorder metadata known in hindsight: `until` (a lookahead cut) leaves them as
    they are; `since` (splitting a directory into parts) keeps the part's share."""
    out = {}
    for key, rows in st.items():
        if key == "cv":
            lo, hi = rows[:, 0].astype(np.int64), rows[:, 1].astype(np.int64)
            if since is not None:
                lo, hi = np.maximum(lo[hi >= since], since), hi[hi >= since]
            if len(lo):
                out["cv|from"], out["cv|to"] = lo, hi
            continue
        if key == "cv|gap_ms":  # the writer's stated gap rule, written as is
            out[key] = rows
            continue
        t = rows[:, 0].astype(np.int64)
        kind = key.split("|")[0]
        keep = np.ones(len(t), dtype=bool)
        if until is not None and kind not in ("gp", "bg"):  # gap markers are recorder metadata
            keep &= t <= until
        if since is not None:
            keep &= t >= since
        rows = rows[keep]
        if shuffle is not None:
            rows = rows[shuffle.permutation(len(rows))]
        if not len(rows):
            continue
        out[f"{key}|t"] = rows[:, 0].astype(np.int64)
        if kind in ("gp", "bg"):  # rows of [t] or, for windowed markers, [t, from, to]
            if rows.shape[1] == 3:
                out[f"{key}|from"], out[f"{key}|to"] = (
                    rows[:, 1].astype(np.int64),
                    rows[:, 2].astype(np.int64),
                )
            continue
        if kind == "tr":
            out[f"{key}|p"] = rows[:, 1]
            out[f"{key}|q"] = rows[:, 2].astype(np.float32)
        elif kind == "fr":
            out[f"{key}|v"] = rows[:, 1:].astype(np.float32)
            out[f"{key}|mid"] = rows[:, 1]
        else:
            out[f"{key}|v"] = rows[:, 1:]
    np.savez_compressed(path, **out)


def build(tmp_path, st, name="d", until=None, symbol="BTCUSDT"):
    d = tmp_path / name
    d.mkdir()
    write_part(d / "part-1-2.npz", st, until=until)
    data = load(d, symbol)
    return data, minute_table(data)


def frame(mid, bid5, ask5, bid10, ask10, bid25, ask25):
    return [mid, bid5, ask5, bid10, ask10, bid25, ask25]


def scenario():
    st = stream()
    trades = []
    for i in range(14):  # two Binance trades a minute, minutes 0-6
        trades.append([T0 + 30 * S * i, 100.0 + i, 1.0 if i % 2 == 0 else -0.5])
    add_trades(st, "binance", "BTCUSDT", trades)
    add_trades(st, "bybit", "BTCUSDT", [[T0 + 130 * S, 100.0, 2.0], [T0 + 200 * S, 105.0, -1.0]])
    add_trades(st, "okx", "BTCUSDT", [[T0 + 70 * S, 102.0, -1.0]])
    add(st, "lq|binance|BTCUSDT", [[T0 + 70 * S, -1000.0], [T0 + 200 * S, 500.0], [T0 + 210 * S, -300.0]], 1)
    add(st, "lq|bybit|BTCUSDT", [[T0 + 220 * S, 200.0]], 1)
    add(st, "lq|binance|ETHUSDT", [[T0 + 30 * S, 50.0]], 1)  # another symbol: the feeds were running
    add(st, "lq|bybit|ETHUSDT", [[T0 + 10 * S, -50.0]], 1)
    add(
        st,
        "fr|binance|BTCUSDT",
        [[T0 + (60 * m + 50) * S, *frame(100.5, 10, 20, 100 + 10 * m, 50, 300, 200)] for m in range(5)],
        7,
    )
    add(st, "fr|bybit|BTCUSDT", [[T0 + 100 * S, *frame(101.0, 5, 5, 80, 120, 200, 200)]], 7)
    add(st, "oi|BTCUSDT", [[T0 + 30 * S, 1000.0], [T0 + 106 * S, 1010.0], [T0 + 170 * S, 1020.0]], 1)
    return st


def test_hand_computed_scenario(tmp_path):
    data, tab = build(tmp_path, scenario())
    nan = np.nan
    m = np.arange(8)
    assert tab["t_end_ms"].tolist() == (T0 + (m + 1) * M).tolist()
    assert tab["run"].tolist() == [0] * 8
    assert tab["minutes_into_run"].tolist() == m.tolist()
    # Price: minute m has a buy of 1 at 100+2m and a sell of 0.5 at 101+2m; minute 7 has no trades.
    p = 100.0 + 2 * m[:7]
    assert tab["open"] == pytest.approx(np.r_[p, nan], nan_ok=True)
    assert tab["high"] == pytest.approx(np.r_[p + 1, nan], nan_ok=True)
    assert tab["low"] == pytest.approx(np.r_[p, nan], nan_ok=True)
    assert tab["close"] == pytest.approx(np.r_[p + 1, 113.0])
    assert tab["trades"].tolist() == [2] * 7 + [0]
    assert tab["volume"] == pytest.approx([1.5] * 7 + [0.0])
    assert tab["notional"] == pytest.approx(np.r_[p + 0.5 * (p + 1), 0.0])
    delta = np.r_[p - 0.5 * (p + 1), 0.0]
    assert tab["delta_notional"] == pytest.approx(delta)
    all_delta = delta + np.array([0, -102.0, 200.0, -105.0, 0, 0, 0, 0])
    assert tab["delta_notional_all"] == pytest.approx(all_delta)
    assert tab["cum_delta"] == pytest.approx(np.cumsum(delta))
    assert tab["cum_delta_all"] == pytest.approx(np.cumsum(all_delta))
    assert tab["trades_bybit"].tolist() == [0, 0, 1, 1, 0, 0, 0, 0]
    assert tab["trades_okx"].tolist() == [0, 1, 0, 0, 0, 0, 0, 0]
    # Liquidations, both venues: 1000 long in minute 1; 500 short + 300 long (Binance) and 200 short (Bybit) in 3.
    assert tab["liq_feed_binance"].tolist() == [True] * 8
    assert tab["liq_feed_bybit"].tolist() == [True] * 8
    # Venue-wide last print (any symbol): Binance at 30, 70, 200, 210 s; Bybit at 10 and 220 s.
    assert tab["liq_feed_age_ms_binance"].tolist() == [
        30_000,
        50_000,
        110_000,
        30_000,
        90_000,
        150_000,
        210_000,
        270_000,
    ]
    assert tab["liq_feed_age_ms_bybit"].tolist() == [
        50_000,
        110_000,
        170_000,
        20_000,
        80_000,
        140_000,
        200_000,
        260_000,
    ]
    assert tab["liq_long_notional"] == pytest.approx([0, 1000, 0, 300, 0, 0, 0, 0])
    assert tab["liq_short_notional"] == pytest.approx([0, 0, 0, 700, 0, 0, 0, 0])
    assert tab["liq_count"] == pytest.approx([0, 1, 0, 3, 0, 0, 0, 0])
    assert tab["binance_liq_short_notional"] == pytest.approx([0, 0, 0, 500, 0, 0, 0, 0])
    assert tab["binance_liq_count"] == pytest.approx([0, 1, 0, 2, 0, 0, 0, 0])
    assert tab["liq_long_5m"] == pytest.approx([nan] * 4 + [1300, 1300, 300, 300], nan_ok=True)
    assert tab["liq_short_5m"] == pytest.approx([nan] * 4 + [700] * 4, nan_ok=True)
    assert tab["binance_liq_short_5m"] == pytest.approx([nan] * 4 + [500] * 4, nan_ok=True)
    assert tab["liq_net_5m"] == pytest.approx([nan] * 4 + [-600, -600, 400, 400], nan_ok=True)
    assert tab["liq_one_sided_5m"] == pytest.approx([nan] * 4 + [0.65, 0.65, 0.7, 0.7], nan_ok=True)
    assert tab["binance_liq_one_sided_5m"] == pytest.approx(
        [nan] * 4 + [1300 / 1800] * 2 + [0.625] * 2, nan_ok=True
    )
    for name in ("liq_long_15m", "liq_short_60m", "liq_intensity_5m", "liq_minutes_since_burst"):
        assert np.isnan(tab[name]).all(), name  # windows and baselines not yet full
    assert tab["price_change_prev_5m_bps"] == pytest.approx(
        [nan] * 5 + [(111 / 101 - 1) * 1e4, (113 / 103 - 1) * 1e4, (113 / 105 - 1) * 1e4], nan_ok=True
    )
    # Binance book: one frame 10 s before each of minutes 0-4 end; the frame of minute 4 is stale by minute 6.
    bid10 = np.array([100, 110, 120, 130, 140, 140, nan, nan])
    assert tab["book_age_ms"] == pytest.approx([10_000] * 5 + [70_000, 130_000, 190_000])
    assert tab["book_bid_10"] == pytest.approx(bid10, nan_ok=True)
    assert tab["book_mid"] == pytest.approx([100.5] * 6 + [nan, nan], nan_ok=True)
    assert tab["book_ask_25"] == pytest.approx([200] * 6 + [nan, nan], nan_ok=True)
    assert tab["book_imbalance_5"] == pytest.approx([-1 / 3] * 6 + [nan, nan], nan_ok=True)
    assert tab["book_imbalance_10"] == pytest.approx((bid10 - 50) / (bid10 + 50), nan_ok=True)
    assert tab["book_imbalance_25"] == pytest.approx([0.2] * 6 + [nan, nan], nan_ok=True)
    assert tab["book_bid_10_change_1m"] == pytest.approx(
        [nan, 0.1, 10 / 110, 10 / 120, 10 / 130, 0.0, nan, nan], nan_ok=True
    )
    assert tab["book_bid_10_change_5m"] == pytest.approx([nan] * 5 + [0.4, nan, nan], nan_ok=True)
    assert tab["book_ask_10_change_1m"] == pytest.approx([nan] + [0.0] * 5 + [nan, nan], nan_ok=True)
    assert np.isnan(tab["book_depth_10_rel_60m"]).all()
    assert tab["book_frames"].tolist() == [1] * 5 + [0] * 3
    # Absorption: minute-start book (none before minute 0) against the minute's Binance aggression.
    start_bid = np.array([nan, 100, 110, 120, 130, 140, 140, nan])
    sells, buys = 0.5 * (p + 1), p
    assert tab["absorb_bid_1m"] == pytest.approx(np.r_[sells / start_bid[:7], nan], nan_ok=True)
    assert tab["absorb_ask_1m"] == pytest.approx(np.r_[buys / np.r_[nan, [50] * 6], nan], nan_ok=True)
    # Bybit book: one frame at 100 s, fresh for minutes 1 and 2 only.
    assert tab["bybit_book_age_ms"] == pytest.approx(
        [nan, 20_000, 80_000, 140_000, 200_000, 260_000, 320_000, 380_000], nan_ok=True
    )
    assert tab["bybit_book_bid_10"] == pytest.approx([nan, 80, 80] + [nan] * 5, nan_ok=True)
    assert tab["bybit_book_imbalance_10"] == pytest.approx([nan, -0.2, -0.2] + [nan] * 5, nan_ok=True)
    assert tab["bybit_book_frames"].tolist() == [0, 1, 0, 0, 0, 0, 0, 0]
    assert tab["bybit_absorb_bid_1m"] == pytest.approx([nan, nan, 0.0, 105 / 80] + [nan] * 4, nan_ok=True)
    assert tab["bybit_absorb_ask_1m"] == pytest.approx([nan, nan, 200 / 120, 0.0] + [nan] * 4, nan_ok=True)
    # Open interest polled at 30, 106 and 170 s; stale after 5 minutes.
    assert tab["oi_age_ms"] == pytest.approx(
        [30_000, 14_000, 10_000, 70_000, 130_000, 190_000, 250_000, 310_000]
    )
    assert tab["oi"] == pytest.approx([1000, 1010, 1020, 1020, 1020, 1020, 1020, nan], nan_ok=True)
    assert tab["oi_change_5m_pct"] == pytest.approx(
        [nan] * 5 + [2.0, 1020 / 1010 * 100 - 100, nan], nan_ok=True
    )
    assert np.isnan(tab["oi_change_15m_pct"]).all()
    assert data.parts_read == 1 and data.parts_skipped == 0


def long_run(minutes, extra=None):
    """A steady Binance tape with a 100 USDT long liquidation every minute."""
    st = stream()
    t = T0 + np.arange(0, minutes * 60, 30) * S
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, np.full(len(t), 100.0), np.ones(len(t))]))
    liq = [[T0 + (60 * m + 10) * S, -100.0] for m in range(minutes)]
    liq += extra or []
    add(st, "lq|binance|BTCUSDT", sorted(liq), 1)
    add(st, "lq|bybit|ETHUSDT", [[T0 + (60 * m + 5) * S, 1.0] for m in range(minutes)], 1)
    return st


def test_intensity_and_burst_need_six_hours_of_trailing_history(tmp_path):
    _, tab = build(tmp_path, long_run(400, extra=[[T0 + (60 * 380 + 20) * S, -1000.0]]))
    total = tab["liq_long_notional"]
    assert total[380] == pytest.approx(1100.0) and total[379] == pytest.approx(100.0)
    intensity = tab["liq_intensity_5m"]
    assert np.isnan(intensity[:364]).all()  # fewer than 360 earlier 5-minute totals
    assert intensity[364] == pytest.approx(1.0)
    assert intensity[380] == pytest.approx(3.0)
    assert intensity[381] == pytest.approx(1500 / ((376 * 500 + 1500) / 377))
    since = tab["liq_minutes_since_burst"]
    assert np.isnan(since[:380]).all()
    assert since[380:386] == pytest.approx([0, 1, 2, 3, 4, 5])
    assert tab["binance_liq_minutes_since_burst"][383] == pytest.approx(3.0)
    assert np.isnan(tab["liq_long_60m"][:59]).all()  # NaN before 60 rows
    assert tab["liq_long_60m"][59] == pytest.approx(6000.0)
    assert np.isnan(tab["liq_long_15m"][:14]).all() and tab["liq_long_15m"][14] == pytest.approx(1500.0)
    assert tab["liq_short_5m"][10] == pytest.approx(0.0)
    assert np.isnan(tab["liq_one_sided_5m"][:4]).all() and tab["liq_one_sided_5m"][4] == pytest.approx(1.0)
    assert tab["liq_net_5m"][10] == pytest.approx(-500.0)


def test_minutes_since_burst_restarts_with_the_run(tmp_path):
    st = long_run(400, extra=[[T0 + (60 * 380 + 20) * S, -1000.0]])
    second = 405 * 60 + np.arange(0, 30 * 60, 30)  # trades resume after a 5-minute hole
    trades = st["tr|binance|BTCUSDT"]
    st["tr|binance|BTCUSDT"] = np.r_[
        trades, np.column_stack([T0 + second * S, np.full(len(second), 100.0), np.ones(len(second))])
    ]
    liq = [[T0 + (60 * m + 10) * S, -100.0] for m in range(405, 435)] + [[T0 + (60 * 420 + 20) * S, -1000.0]]
    st["lq|binance|BTCUSDT"] = np.r_[st["lq|binance|BTCUSDT"], sorted(liq)]
    st["lq|bybit|ETHUSDT"] = np.r_[
        st["lq|bybit|ETHUSDT"], [[T0 + (60 * m + 5) * S, 1.0] for m in range(405, 435)]
    ]
    _, tab = build(tmp_path, st)
    two = tab["run"] == 1
    minute = (tab["t_end_ms"][two] - T0) // M - 1
    since = tab["liq_minutes_since_burst"][two]
    assert tab["liq_minutes_since_burst"][~two][-1] > 15  # the first run's burst is still counted there
    assert np.isnan(since[minute < 420]).all()  # not carried into the new run
    assert since[minute == 420] == 0 and since[minute == 423] == 3  # the 24 h baseline still spans runs


def test_depth_median_and_open_interest_15m_change(tmp_path):
    st = stream()
    t = T0 + np.arange(0, 90 * 60, 20) * S
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, np.full(len(t), 100.0), np.ones(len(t))]))
    frames = [
        [T0 + (60 * m + 50) * S, *frame(100, 1, 1, 100 + m, 50, 3, 3)] for m in range(90) if not 10 <= m <= 41
    ]
    add(st, "fr|binance|BTCUSDT", frames, 7)
    add(st, "oi|BTCUSDT", [[T0 + (60 * m + 30) * S, 1000.0 + 10 * m] for m in range(90)], 1)
    _, tab = build(tmp_path, st)
    assert len(tab["t_end_ms"]) == 91  # the last row ends 80 s after the last trade
    tab = {name: values[:90] for name, values in tab.items()}
    m = np.arange(90)
    total = np.where((m >= 11) & (m <= 41), np.nan, 150.0 + m)
    total[10] = 159.0  # no frame in minute 10: the minute-9 frame is 70 s old, still fresh
    assert tab["book_bid_10"] + tab["book_ask_10"] == pytest.approx(total, nan_ok=True)
    expected = np.full(90, np.nan)
    for k in range(59, 90):
        window = total[k - 59 : k + 1]
        if np.isfinite(window).sum() >= 30:
            expected[k] = total[k] / np.nanmedian(window)
    assert np.isnan(expected[59:71]).all() and np.isfinite(expected[71:]).all()  # 29 fresh values, then 30
    assert tab["book_depth_10_rel_60m"] == pytest.approx(expected, nan_ok=True)
    oi = 1000.0 + 10 * m
    assert tab["oi_change_15m_pct"][15:] == pytest.approx((oi[15:] / oi[:-15] - 1) * 100)
    assert np.isnan(tab["oi_change_15m_pct"][:15]).all()


BURST = T0 + 7 * 3_600_000 + 120_000


def unique_times(rng, span, n, offset=0):
    """Distinct event times: the order of same-millisecond events is the order stored in a part."""
    return T0 + offset + np.unique(rng.integers(0, span, n))


def random_stream(seed=7):
    """Nine hours with a hole in Binance trades, liquidation bursts, irregular frames and polls."""
    rng = np.random.default_rng(seed)
    st = stream()
    span = 9 * 3_600_000
    t = unique_times(rng, span, 30_000, offset=1234)
    hole = (t > T0 + 3 * 3_600_000) & (t < T0 + 3 * 3_600_000 + 600_000)  # ten minutes without trades
    t = t[~hole]
    price = 100 * np.exp(np.cumsum(rng.normal(0, 3e-4, len(t))))
    qty = rng.choice([-1, 1], len(t)) * rng.exponential(1.0, len(t))
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, price, qty]))
    for venue, n in (("bybit", 8_000), ("okx", 3_000)):
        tv = unique_times(rng, span, n)
        n = len(tv)
        add_trades(
            st, venue, "BTCUSDT", np.column_stack([tv, 100 + rng.normal(0, 1, n), rng.normal(0, 1, n)])
        )
    for venue in ("binance", "bybit"):
        tl = np.unique(np.r_[unique_times(rng, span, 500), BURST + rng.integers(0, 90_000, 40)])
        add(st, f"lq|{venue}|BTCUSDT", np.column_stack([tl, rng.normal(0, 5_000, len(tl))]), 1)
        quiet = tl[(tl < T0 + 1_800_000) | (tl > T0 + 5_400_000)]  # other symbols: feed gap in hour one
        add(st, f"lq|{venue}|ETHUSDT", np.column_stack([quiet, np.ones(len(quiet))]), 1)
        tf = np.unique(np.cumsum(rng.exponential(20_000, 2_000)).astype(np.int64))
        tf = T0 + tf[tf < span]
        tf = tf[(tf < T0 + 7_000_000) | (tf > T0 + 7_400_000)]  # stale book for a while
        depth = rng.uniform(1e5, 1e6, (len(tf), 6))
        add(st, f"fr|{venue}|BTCUSDT", np.column_stack([tf, 100 + rng.normal(0, 1, len(tf)), depth]), 7)
    to = T0 + np.arange(0, span, 76_000) + rng.integers(0, 5_000, span // 76_000 + 1)
    to = to[(to < T0 + 4 * 3_600_000) | (to > T0 + 4 * 3_600_000 + 900_000)]
    add(st, "oi|BTCUSDT", np.column_stack([to, 1e6 + np.cumsum(rng.normal(0, 100, len(to)))]), 1)
    return st


def assert_rows_equal(full, part, upto):
    keep = full["t_end_ms"] <= upto
    keep_part = part["t_end_ms"] <= upto
    assert list(full) == list(part)
    for name in full:
        a, b = full[name][keep], part[name][keep_part]
        assert a.dtype == b.dtype, name
        if a.dtype.kind == "f":
            assert np.array_equal(a, b, equal_nan=True), name
        else:
            assert np.array_equal(a, b), name


GAP_START = T0 + 3 * 3_600_000
CUTS = [
    T0 + 6 * M,
    T0 + 2 * 3_600_000,
    GAP_START + 60_000,  # inside the trade hole: the run is still "alive" at its first minutes
    GAP_START + 180_000,
    GAP_START + 660_000,  # just after trades resume
    GAP_START + 900_000,
    (BURST // M + 1) * M,  # inside the liquidation burst
    (BURST // M + 2) * M,
    T0 + 7_260_000,  # stale book
    T0 + 8 * 3_600_000 + 30 * M,
]


H = 3_600_000
# Coverage from hour one: a 90 s hole, a 150 s hole after an interval ending exactly on a minute end,
# and two intervals that touch at 7 h (as contiguous parts of the writer do).
COVER = np.array(
    [
        [T0 + H, T0 + 5 * H + 20 * S],
        [T0 + 5 * H + 110 * S, T0 + 6 * H + 30 * M],
        [T0 + 6 * H + 32 * M + 30 * S, T0 + 7 * H],
        [T0 + 7 * H, T0 + 9 * H],
    ],
    dtype=np.int64,
)
# Recorder metadata: a Binance marker for every symbol with its written loss window (stamped 90 s
# after the loss started), Bybit and OKX markers with their row time only (older parts: the 35 s
# fallback window), and a Bybit order-book gap.
MARKERS = {
    "gp|binance|*": [T0 + 4 * H + 10 * M + 35 * S, T0 + 4 * H + 8 * M + 50 * S, T0 + 4 * H + 9 * M + 5 * S],
    "gp|bybit|BTCUSDT": [T0 + 2 * H + 30 * M + 20 * S],
    "gp|okx|*": [T0 + 3 * H + 40 * M + 1 * S],
    "bg|bybit|BTCUSDT": [T0 + 1 * H + 30 * M + 10 * S],
}
COVER_CUTS = [
    T0 + H - 1,  # one millisecond either side of where coverage begins
    T0 + H + 1,
    T0 + H + 2 * M,
    T0 + 5 * H + 20 * S - 1,  # either side of the end of the first interval
    T0 + 5 * H + 20 * S + 1,
    T0 + 5 * H + 60 * S,  # inside the 90 s hole
    T0 + 5 * H + 110 * S - 1,  # either side of the start of the next interval
    T0 + 5 * H + 110 * S + 1,
    T0 + 5 * H + 4 * M,
    T0 + 6 * H + 30 * M - 1,  # either side of an interval end on a minute end, and on it
    T0 + 6 * H + 30 * M,
    T0 + 6 * H + 30 * M + 1,
    T0 + 6 * H + 31 * M,  # inside the 150 s hole
    T0 + 6 * H + 32 * M + 30 * S - 1,  # either side of the start after it
    T0 + 6 * H + 32 * M + 30 * S + 1,
    T0 + 7 * H - 1,  # either side of where two intervals touch
    T0 + 7 * H + 1,
    T0 + 7 * H + M,
    T0 + 1 * H + 30 * M,  # the minutes the order-book gap touches
    T0 + 1 * H + 31 * M,
    T0 + 2 * H + 30 * M,  # the minutes the Bybit marker touches
    T0 + 2 * H + 31 * M,
    T0 + 3 * H + 41 * M,  # the OKX marker's
    T0 + 4 * H + 8 * M + 50 * S - 1,  # either side of the Binance window's ends, its row time, and the
    T0 + 4 * H + 8 * M + 50 * S + 1,  # minutes around it
    T0 + 4 * H + 9 * M + 5 * S - 1,
    T0 + 4 * H + 9 * M + 5 * S + 1,
    T0 + 4 * H + 10 * M + 35 * S,
    T0 + 4 * H + 11 * M,
    T0 + 4 * H + 12 * M,
]


def with_probes(st, cuts):
    """Add an event 1 ms after every cut to every market stream, so any lookahead changes the cut row."""
    out = {}
    for key, rows in st.items():
        if key == "cv" or key.startswith(("gp|", "bg|")):  # recorder metadata, not market events
            out[key] = rows
            continue
        probes = []
        for cut in cuts:
            if key == "tr|binance|BTCUSDT" and GAP_START <= cut <= GAP_START + 600_000:
                continue  # keep the hole in Binance trades
            probe = rows[np.searchsorted(rows[:, 0], cut)].copy()
            probe[0] = cut + 1
            probes.append(probe)
        rows = np.r_[rows, probes]
        out[key] = rows[np.argsort(rows[:, 0], kind="stable")]
    return out


@pytest.mark.parametrize("covered", [False, True], ids=["no_recorder_metadata", "coverage_and_gap_markers"])
def test_no_lookahead_at_any_minute_end(tmp_path, covered):
    """Market inputs are cut; coverage and gap markers are recorder metadata, used as loaded."""
    cuts = CUTS + (COVER_CUTS if covered else [])
    st = random_stream()
    if covered:
        st["cv"] = COVER
        st.update({key: np.array([row], dtype=np.float64) for key, row in MARKERS.items()})
    st = with_probes(st, cuts)
    _, full = build(tmp_path, st, name="full")
    t_end = full["t_end_ms"]
    burst_rows = (t_end > BURST) & (t_end <= BURST + 300_000)
    assert np.nanmax(full["liq_intensity_5m"][burst_rows]) > 3  # the burst is visible in the full table
    assert (full["run"] == 1).any() and np.isfinite(full["liq_intensity_5m"]).any()
    assert not np.isin(
        np.arange(GAP_START + 4 * M, GAP_START + 10 * M, M), t_end
    ).any()  # the hole has no rows
    if covered:
        known = full["coverage_known"]
        assert not known[t_end <= T0 + H].any() and known[t_end > T0 + H + M].all()
        at = {int(e): i for i, e in enumerate(t_end)}
        k = full["minutes_into_run"]
        # Rows need 1 s of coverage before the minute and 10 s after it.
        assert T0 + H + M not in at and k[at[T0 + H + 2 * M]] == 0
        assert T0 + 5 * H in at and not np.isin(T0 + 5 * H + np.array([1, 2]) * M, t_end).any()
        assert k[at[T0 + 5 * H + 3 * M]] == 0  # a run restarts after each hole
        assert T0 + 6 * H + 29 * M in at and not np.isin(T0 + 6 * H + np.arange(30, 34) * M, t_end).any()
        assert k[at[T0 + 6 * H + 34 * M]] == 0
        assert full["run"][at[T0 + 7 * H + M]] == full["run"][at[T0 + 6 * H + 34 * M]]  # touching: one run
        # The Binance window [8:50, 9:05] widened to [8:40, 9:06] removes the minutes ending at 9:00
        # and 10:00 and breaks the run; the minute of its row time (10:35) is fully recorded and kept.
        assert T0 + 4 * H + 8 * M in at
        assert not np.isin(T0 + 4 * H + np.array([9, 10]) * M, t_end).any()
        assert k[at[T0 + 4 * H + 11 * M]] == 0
        # Bybit and OKX row-time markers stand for [t - 35 s, t + 120 s]; widened by -10 s and +1 s,
        # each blanks the four minutes it touches.
        bybit = [at[T0 + 2 * H + m * M] for m in (30, 31, 32, 33)]
        okx = [at[T0 + 3 * H + m * M] for m in (40, 41, 42, 43)]
        assert full["gaps_bybit"].sum() == 4 and (full["gaps_bybit"][bybit] == 1).all()
        assert full["gaps_okx"].sum() == 4 and (full["gaps_okx"][okx] == 1).all()
        for row in bybit + okx:
            assert np.isnan(full["delta_notional_all"][row]) and np.isfinite(full["delta_notional"][row])
        assert (
            np.isnan(full["bybit_book_mid"][bybit]).all() and np.isnan(full["liq_long_notional"][bybit]).all()
        )
        # The order-book gap blanks only the Bybit book of the minutes it touches.
        book = [at[T0 + 1 * H + 30 * M], at[T0 + 1 * H + 31 * M]]
        assert full["book_gaps_bybit"].sum() == 2 and (full["book_gaps_bybit"][book] == 1).all()
        assert (
            np.isnan(full["bybit_book_age_ms"][book]).all()
            and np.isfinite(full["delta_notional_all"][book]).all()
        )
    else:
        assert not full["coverage_known"].any()
    for i, cut in enumerate(cuts):
        _, part = build(tmp_path, st, name=f"cut{i}", until=cut)
        assert (part["t_end_ms"] <= cut).sum() == (t_end <= cut).sum()
        assert_rows_equal(full, part, cut)


def covered_tape(hole=(590, 690), cover=None, minutes=20):
    """Binance trades every 10 s, with no trades strictly inside `hole` (seconds from T0)."""
    st = stream()
    s = np.arange(0, minutes * 60, 10)
    s = s[(s <= hole[0]) | (s >= hole[1])]
    t = T0 + s * S
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, np.full(len(t), 100.0), np.ones(len(t))]))
    add(st, "lq|binance|ETHUSDT", [[T0 + (60 * m + 5) * S, 1.0] for m in range(minutes)], 1)
    add(st, "lq|bybit|ETHUSDT", [[T0 + (60 * m + 5) * S, 1.0] for m in range(minutes)], 1)
    if cover is not None:
        st["cv"] = np.array(cover, dtype=np.int64)
    return st


def minutes_of(tab):
    return ((tab["t_end_ms"] - T0) // M - 1).tolist()


def test_recording_hole_with_coverage_breaks_the_run(tmp_path):
    # A 100 s gap in trades (590 to 690 s): under 120 s, so trades alone call it continuous.
    _, plain = build(tmp_path, covered_tape(), name="plain")
    assert minutes_of(plain) == list(range(21)) and plain["run"].tolist() == [0] * 21
    assert plain["trades"][10] == 0  # unrecorded time counted as a quiet minute
    assert not plain["coverage_known"].any()
    # Recording ran from 5 s before T0 to 615 s, then from 700 s to 1215 s.
    cover = [[T0 - 5 * S, T0 + 615 * S], [T0 + 700 * S, T0 + 1215 * S]]
    data, tab = build(tmp_path, covered_tape(cover=cover), name="covered")
    assert (data.coverage_parts, data.coverage_malformed) == (1, 0)
    # Minute 10 (600-660 s) is mostly after the last receipt: no row, not a quiet zero-trade row.
    # Minute 11 starts in the hole; minute 20 would need coverage to 1270 s.
    assert minutes_of(tab) == list(range(10)) + list(range(12, 20))
    assert T0 + 660 * S not in tab["t_end_ms"] and plain["trades"][10] == 0
    assert (tab["trades"] > 0).all()  # no zero-trade row
    assert tab["run"].tolist() == [0] * 10 + [1] * 8
    assert tab["minutes_into_run"].tolist() == list(range(10)) + list(range(8))
    assert tab["coverage_known"].all()
    one = tab["run"] == 1
    assert tab["cum_delta"][one][0] == pytest.approx(600.0)  # restarted: six buys of 1 at 100
    assert np.isnan(tab["liq_long_5m"][one][:4]).all() and tab["liq_long_5m"][one][4] == 0.0
    assert np.isnan(tab["price_change_prev_5m_bps"][one][:5]).all()
    # Rows away from the hole are the rows the old rule gives.
    same = np.isin(plain["t_end_ms"], tab["t_end_ms"][~one])
    for name in ("close", "trades", "delta_notional", "liq_long_notional", "cum_delta"):
        assert np.array_equal(plain[name][same], tab[name][~one], equal_nan=True), name


@pytest.mark.parametrize(
    "cover, expected",
    [
        # Starts exactly at minute 2 and ends exactly at minute 11: both edge minutes are dropped.
        ([[T0 + 120 * S, T0 + 660 * S]], [0, 1, *range(3, 10)]),
        # 1 s before minute 2 and 10 s after minute 10: both kept.
        ([[T0 + 119 * S, T0 + 670 * S]], [0, 1, *range(2, 11)]),
        # 1 ms short on either side.
        ([[T0 + 119 * S + 1, T0 + 670 * S - 1]], [0, 1, *range(3, 10)]),
    ],
)
def test_coverage_margins_drop_the_edge_minutes(tmp_path, cover, expected):
    _, tab = build(tmp_path, covered_tape(hole=(0, 0), cover=cover))
    assert minutes_of(tab) == expected  # minutes 0 and 1 precede coverage: the old rule applies
    assert tab["coverage_known"].tolist() == [False, False] + [True] * (len(expected) - 2)
    # A dropped minute 2 breaks the run; minutes after the interval's end are not emitted.
    assert tab["run"].tolist() == [0 if m < 2 or 2 in expected else 1 for m in expected]


def test_a_15_second_coverage_hole_removes_its_minute(tmp_path):
    """The hole an unreadable or manifest-less segment leaves stays a hole: no bridging."""
    cover = [[T0 - 5 * S, T0 + 620 * S], [T0 + 635 * S, T0 + 1215 * S]]
    _, tab = build(tmp_path, covered_tape(hole=(0, 0), cover=cover))
    assert minutes_of(tab) == list(range(10)) + list(range(11, 20))
    assert tab["run"].tolist() == [0] * 10 + [1] * 9 and (tab["trades"] == 6).all()


@pytest.mark.parametrize(
    "gap_ms, one_run", [(0, True), (1, True), (2, False), (15_000, False)], ids=lambda v: str(v)
)
def test_coverage_intervals_at_a_part_boundary(tmp_path, gap_ms, one_run):
    """Contiguous parts touch exactly or are 1 ms apart and join; 2 ms or more apart is a hole."""
    st = covered_tape(hole=(0, 0), minutes=60)
    d = tmp_path / "parts"
    d.mkdir()
    write_part(
        d / "part-1-1.npz", dict(st, cv=np.array([[T0 - 5 * S, T0 + 1800 * S]])), until=T0 + 1800 * S - 1
    )
    second = np.array([[T0 + 1800 * S + gap_ms, T0 + 3615 * S]])
    write_part(d / "part-2-2.npz", dict(st, cv=second), since=T0 + 1800 * S)
    data = load(d, "BTCUSDT")
    assert data.coverage_parts == 2 and len(data.coverage[0]) == (1 if one_run else 2)
    tab = minute_table(data)
    if one_run:
        assert minutes_of(tab) == list(range(60)) and tab["run"].tolist() == [0] * 60
    else:  # minute 29 needs coverage to 1810 s; minute 30 needs it from 1799 s
        assert minutes_of(tab) == list(range(29)) + list(range(31, 60))
        assert tab["run"].tolist() == [0] * 29 + [1] * 29
        assert tab["minutes_into_run"][29] == 0 and tab["cum_delta"][29] == tab["delta_notional"][29]


def test_mixed_directory_old_parts_then_parts_with_coverage(tmp_path):
    st = covered_tape(hole=(0, 0), minutes=60)
    d = tmp_path / "mixed"
    d.mkdir()
    edge = T0 + 29 * M + 30 * S
    write_part(d / "part-1-1.npz", st, until=edge - 1)  # older writer: no coverage keys
    st["cv"] = np.array([[edge, T0 + 45 * M + 10 * S], [T0 + 47 * M, T0 + 60 * M + 10 * S]], dtype=np.int64)
    write_part(d / "part-2-2.npz", st, since=edge)
    data = load(d, "BTCUSDT")
    tab = minute_table(data)
    assert minutes_of(tab) == list(range(45)) + list(range(48, 60))  # the 110 s hole drops 45-47
    assert tab["coverage_known"].tolist() == [False] * 30 + [True] * 27
    assert tab["run"].tolist() == [0] * 45 + [1] * 12  # no break where the rule changes, one at the hole
    _, old = build(tmp_path, covered_tape(hole=(0, 0), minutes=60), name="old")
    for name in old:  # the part without keys behaves as before
        assert np.array_equal(old[name][:30], tab[name][:30], equal_nan=True), name


def marker(t, lo=None, hi=None):
    """Rows of one gap-marker group: [t] (older parts) or [t, from, to]."""
    return np.array([[t] if lo is None else [t, lo, hi]], dtype=np.float64)


@pytest.mark.parametrize("who", ["BTCUSDT", "*"])
@pytest.mark.parametrize("covered", [False, True], ids=["coverage_unknown", "coverage_known"])
def test_a_binance_row_time_marker_uses_the_fallback_window(tmp_path, who, covered):
    """A `|t`-only marker (older parts) stands for [t - 35 s, t + 120 s]: at 305 s that is
    [270, 425] s, widened to [260, 426] s, which touches minutes 4 to 7."""
    cover = [[T0 - 5 * S, T0 + 1215 * S]] if covered else None
    st = covered_tape(hole=(0, 0), cover=cover)
    st[f"gp|binance|{who}"] = marker(T0 + 305 * S)
    data, tab = build(tmp_path, st)
    assert (data.gap_windows["binance"][0] - T0).tolist() == [270_000]
    assert (data.gap_windows["binance"][1] - T0).tolist() == [425_000]
    last = 19 if covered else 20  # coverage ends at 1215 s; trades alone allow minute 20
    assert minutes_of(tab) == [*range(4), *range(8, last + 1)]
    assert tab["run"].tolist() == [0] * 4 + [1] * (last - 7)
    assert tab["minutes_into_run"][4] == 0 and tab["cum_delta"][4] == 600.0
    assert tab["coverage_known"].all() == covered


@pytest.mark.parametrize(
    "window, removed",
    [
        # The reviewer's dropped batch: lost 2:45-3:00, stamped on the next batch at 3:29. Widened to
        # [2:35, 3:01], it removes minutes 2 and 3; minute 4 onwards was fully recorded and stays.
        ((209, 165, 180), {2, 3}),
        # A disconnect lasting five minutes, stamped 30 s after it ended: [6:40, 11:41] widened.
        ((730, 400, 700), {6, 7, 8, 9, 10, 11}),
    ],
    ids=["dropped_batch", "several_minutes"],
)
def test_a_binance_marker_window_removes_every_minute_it_touches(tmp_path, window, removed):
    t, lo, hi = (T0 + x * S for x in window)
    st = covered_tape(hole=(0, 0))
    st["gp|binance|BTCUSDT"] = marker(t, lo, hi)
    data, tab = build(tmp_path, st)
    assert (data.gap_windows["binance"][0] - T0).tolist() == [window[1] * 1000]
    kept = [m for m in range(21) if m not in removed]
    assert minutes_of(tab) == kept
    first_after = kept.index(max(removed) + 1)
    # Every kept minute was fully recorded (minute 20 is the trailing minute after the last trade).
    assert tab["minutes_into_run"][first_after] == 0 and (tab["trades"][:-1] == 6).all()
    assert tab["cum_delta"][first_after] == 600.0  # restarts after the window


def test_bybit_and_okx_gap_markers_blank_exactly_the_minutes_they_touch(tmp_path):
    st = scenario()
    # Bybit lost 2:15-2:30, stamped at 2:50: widened [2:05, 2:31], minute 2 only.
    st["gp|bybit|*"] = marker(T0 + 170 * S, T0 + 135 * S, T0 + 150 * S)
    # OKX, row time only at 1:15: [0:40, 3:15] widened to [0:30, 3:16], minutes 0 to 3.
    st["gp|okx|BTCUSDT"] = marker(T0 + 75 * S)
    _, plain = build(tmp_path, scenario(), name="plain")
    data, tab = build(tmp_path, st, name="marked")
    nan = np.nan
    assert {v: len(w[0]) for v, w in data.gap_windows.items()} == {"binance": 0, "bybit": 1, "okx": 1}
    assert tab["t_end_ms"].tolist() == plain["t_end_ms"].tolist()  # no Binance marker: every row stays
    assert tab["gaps_bybit"].tolist() == [0, 0, 1, 0, 0, 0, 0, 0]
    assert tab["gaps_okx"].tolist() == [1, 1, 1, 1, 0, 0, 0, 0]
    all_delta = plain["delta_notional_all"].copy()
    all_delta[[0, 1, 2, 3]] = nan
    assert np.array_equal(tab["delta_notional_all"], all_delta, equal_nan=True)
    assert np.isnan(tab["cum_delta_all"]).all()  # unknown from the first minute OKX did not report
    # Bybit liquidations unknown in minute 2: the combined columns and every window holding it.
    assert tab["liq_long_notional"] == pytest.approx([0, 1000, nan, 300, 0, 0, 0, 0], nan_ok=True)
    assert tab["liq_long_5m"] == pytest.approx([nan] * 7 + [300], nan_ok=True)
    assert tab["liq_feed_bybit"].tolist() == plain["liq_feed_bybit"].tolist()
    # The Bybit book of minute 2 is not reported; minutes 1 and 3 are unchanged.
    assert tab["bybit_book_bid_10"] == pytest.approx([nan, 80, nan] + [nan] * 5, nan_ok=True)
    assert np.isnan(tab["bybit_book_age_ms"][2]) and tab["bybit_book_age_ms"][1] == 20_000
    assert np.isnan(tab["bybit_absorb_ask_1m"][2])
    assert tab["bybit_absorb_bid_1m"][3] == pytest.approx(105 / 80)
    assert tab["bybit_book_frames"].tolist() == plain["bybit_book_frames"].tolist()
    # Binance and its own columns do not change.
    for name in (
        "delta_notional",
        "cum_delta",
        "trades",
        "binance_liq_long_notional",
        "book_bid_10",
        "close",
    ):
        assert np.array_equal(tab[name], plain[name], equal_nan=True), name


def test_order_book_gaps_blank_the_book_and_keep_the_row(tmp_path):
    st = scenario()
    # Bybit book reset at 2:50: [2:15, 2:50] widened to [2:05, 2:51], minute 2 only.
    st["bg|bybit|BTCUSDT"] = marker(T0 + 170 * S)
    # Binance book reset at 4:50: [4:15, 4:50] widened to [4:05, 4:51], minute 4 only.
    st["bg|binance|BTCUSDT"] = marker(T0 + 290 * S)
    _, plain = build(tmp_path, scenario(), name="plain")
    data, tab = build(tmp_path, st, name="marked")
    nan = np.nan
    assert (plain["book_gaps_binance"] == 0).all() and (plain["book_gaps_bybit"] == 0).all()  # no `bg|` keys
    assert tab["t_end_ms"].tolist() == plain["t_end_ms"].tolist()  # never removes a row
    assert tab["book_gaps_bybit"].tolist() == [0, 0, 1, 0, 0, 0, 0, 0]
    assert tab["book_gaps_binance"].tolist() == [0, 0, 0, 0, 1, 0, 0, 0]
    assert tab["bybit_book_bid_10"] == pytest.approx([nan, 80, nan] + [nan] * 5, nan_ok=True)
    assert tab["book_bid_10"] == pytest.approx([100, 110, 120, 130, nan, 140, nan, nan], nan_ok=True)
    assert np.isnan(tab["book_age_ms"][4]) and np.isnan(tab["absorb_bid_1m"][4])
    assert np.isnan(tab["book_bid_10_change_1m"][5])  # its earlier value is not a book
    # Trades, flow and liquidations are untouched: a book gap is not a trade gap.
    for name in ("trades", "delta_notional_all", "cum_delta_all", "liq_long_notional", "gaps_bybit"):
        assert np.array_equal(tab[name], plain[name], equal_nan=True), name


def test_mixed_directory_with_and_without_gap_markers(tmp_path):
    st = covered_tape(hole=(0, 0))
    d = tmp_path / "mixed"
    d.mkdir()
    write_part(d / "part-1-1.npz", st, until=T0 + 600 * S - 1)  # older writer: no markers
    write_part(d / "part-2-2.npz", dict(st, **{"gp|binance|*": marker(T0 + 905 * S)}), since=T0 + 600 * S)
    data = load(d, "BTCUSDT")
    assert data.gap_markers_malformed == 0
    tab = minute_table(data)
    _, plain = build(tmp_path, covered_tape(hole=(0, 0)), name="plain")
    assert minutes_of(tab) == [*range(14), *range(18, 21)]  # [14:30, 17:05] widened: minutes 14-17
    assert_rows_equal(plain, tab, T0 + 14 * M)  # the part without markers is unchanged
    assert (tab["gaps_okx"] == 0).all()


BAD_MARKERS = {
    "float_t": {"t": np.array([T0 + 300.5 * S])},
    "unsorted_t": {"t": np.array([T0 + 400 * S, T0 + 300 * S])},
    "lengths": {"t": np.array([T0 + 300 * S]), "from": np.array([T0, T0]), "to": np.array([T0 + 9])},
    "from_after_to": {"t": np.array([T0 + 300 * S]), "from": np.array([T0 + 9]), "to": np.array([T0])},
    "unsorted_from": {
        "t": np.array([T0 + 300 * S, T0 + 310 * S]),
        "from": np.array([T0 + 200 * S, T0 + 100 * S]),
        "to": np.array([T0 + 250 * S, T0 + 150 * S]),
    },
    "half_window": {"t": np.array([T0 + 300 * S]), "from": np.array([T0])},
}


def write_with_bad_markers(directory, st, venue, fields, cover_to):
    """Part A (coverage to `cover_to`) carries malformed markers for `venue`; part B touches it."""
    directory.mkdir()
    a = directory / f"part-{T0 + 15_000}-{T0 + 600_000}.npz"
    write_part(a, dict(st, cv=np.array([[T0 - 5 * S, cover_to]])), until=cover_to)
    with np.load(a) as z:
        arrays = dict(z)
    arrays.update({f"gp|{venue}|BTCUSDT|{f}": np.asarray(x) for f, x in fields.items()})
    np.savez_compressed(a, **arrays)
    b = directory / f"part-{T0 + 630_000}-{T0 + 1_215_000}.npz"
    write_part(b, dict(st, cv=np.array([[cover_to, T0 + 1215 * S]])), since=cover_to + 1)


@pytest.mark.parametrize("kind", sorted(BAD_MARKERS))
def test_malformed_binance_markers_fail_closed_over_their_part(tmp_path, kind, monkeypatch, capsys):
    """Part A spans [-45 s, 615 s] (its name and its coverage); widened, minutes 0-10 are not emitted."""
    d = tmp_path / "ticks"
    write_with_bad_markers(d, covered_tape(hole=(0, 0)), "binance", BAD_MARKERS[kind], T0 + 615 * S)
    data = load(d, "BTCUSDT")
    assert data.gap_markers_malformed == 1
    assert (data.gap_windows["binance"][0] - T0).tolist() == [-45_000]
    assert (data.gap_windows["binance"][1] - T0).tolist() == [615_000]
    tab = minute_table(data)
    assert minutes_of(tab) == list(range(11, 20))
    run_cli(monkeypatch, tmp_path, "ticks", "status", "--dir", str(d))
    assert "1 malformed (their parts' spans are not trusted)" in capsys.readouterr().out


def test_malformed_bybit_markers_blank_bybit_over_their_part(tmp_path):
    d = tmp_path / "ticks"
    st = covered_tape(hole=(0, 0))
    write_with_bad_markers(d, st, "bybit", BAD_MARKERS["unsorted_t"], T0 + 615 * S)
    data = load(d, "BTCUSDT")
    assert data.gap_markers_malformed == 1
    tab = minute_table(data)
    assert minutes_of(tab) == list(range(20))  # Bybit never removes a row
    assert tab["gaps_bybit"].tolist() == [1] * 11 + [0] * 9  # minutes 0-10 meet [-55 s, 616 s]
    assert (
        np.isnan(tab["delta_notional_all"][:11]).all() and np.isfinite(tab["delta_notional_all"][11:]).all()
    )


def recorded(kind, t, ident=None, side="Buy", price="100", quantity="1", exchange="binance"):
    """One recorder row in the segment schema (minimum of tests/test_tick_digest.py's helper)."""
    return dict(
        source="ws/publicTrade" if kind == "trade" else "ws/liquidation",
        exchange=exchange,
        connection_id="c",
        kind=kind,
        symbol="BTCUSDT",
        event_ms=t,
        receipt_ms=t,
        schema_version=1,
        normalization_version=2,
        complete=True,
        trade_id=ident,
        side=side,
        price=price,
        quantity=quantity,
        notional=None,
        payload="{}",
    )


def gap_marker(source, exchange, symbol, t, **stated):
    """A recorder gap marker as storage.py flushes it (see tests/test_tick_digest.py)."""
    return recorded("trade", t) | dict(
        source=source,
        exchange=exchange,
        kind="observation",
        symbol=symbol,
        trade_id=None,
        side=None,
        price=None,
        quantity=None,
        payload=json.dumps({"coverage_gap": True, **stated}),
    )


def write_segments(directory, indices, unreadable=(), no_manifest=(), liquidation_at=None, markers=()):
    """Recorder segments: segment i is flushed at T0 + 15 s * i, covers receipts 14 s before it, and holds
    a Binance buy of 1 at 100 every 5 s, plus any `markers` rows whose time falls in it."""
    directory.mkdir(parents=True, exist_ok=True)
    for i in indices:
        stamp = T0 + i * 15_000
        rows = [recorded("trade", stamp - d, f"t{i}-{d}") for d in (10_000, 5_000, 0)]
        if liquidation_at is not None and stamp - 14_000 <= liquidation_at <= stamp:
            rows.append(recorded("liquidation", liquidation_at, side="liquidated_long", quantity="2"))
        rows += [m for m in markers if stamp - 14_000 <= m["event_ms"] <= stamp]
        ident = f"{stamp}-{stamp % 0xFFFFFFFF:08x}"
        path = directory / f"{ident}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path)
        if i in unreadable:
            path.write_bytes(b"not a parquet file")
        if i not in no_manifest:
            manifest = {"id": ident, "min_receipt_ms": stamp - 14_000, "max_receipt_ms": stamp}
            (directory / f"{ident}.manifest.json").write_text(json.dumps(manifest))


def test_digest_writer_output_end_to_end(tmp_path):
    """Segments through `bybit_flow.tick_digest` into a part with coverage, then the minute table.

    Segment 30 is unreadable and segment 50 has no manifest: each leaves a 15 s coverage hole.
    Segments 81-85 are missing: receipts stop at 1200 s and resume at 1276 s, under the 120 s
    trade gap. Segments 146-148 are the newest and are never digested. The recorder marked a
    Binance gap for BTCUSDT stamped at 908 s whose payload states the loss 880-890 s, a Bybit gap
    for every symbol at 1000 s (row time only), and a Binance order-book reset at 1150 s."""
    segments, out = tmp_path / "segments", tmp_path / "ticks"
    markers = [
        gap_marker(
            "native/binance/control/gap",
            "binance",
            "BTCUSDT",
            T0 + 908 * S,
            gap_start_ms=T0 + 880 * S,
            gap_end_ms=T0 + 890 * S,
        ),
        gap_marker("control/gap", None, "ALL", T0 + 1000 * S),
        gap_marker("native/binance/control/book_gap", "binance", "BTCUSDT", T0 + 1150 * S),
    ]
    write_segments(
        segments,
        [*range(1, 81), *range(86, 149)],
        unreadable={30},
        no_manifest={50},
        liquidation_at=T0 + 305 * S,
        markers=markers,
    )
    summary = tick_digest.digest(segments, out, part_segments=500)
    assert summary["parts"] == 1 and summary["unreadable"] == 1
    data = load(out, "BTCUSDT")
    assert data.coverage_parts == 1 and data.coverage_malformed == 0 and data.gap_markers_malformed == 0
    assert (data.coverage[0] - T0).tolist() == [1_000, 451_000, 751_000, 1_276_000]
    assert (data.coverage[1] - T0).tolist() == [435_000, 735_000, 1_200_000, 2_175_000]
    windows = {
        v: [(int(a - T0) // 1000, int(b - T0) // 1000) for a, b in zip(*w)]
        for v, w in data.gap_windows.items()
    }
    assert windows == {"binance": [(880, 890)], "bybit": [(965, 1120)], "okx": []}
    assert [
        (int(a - T0) // 1000, int(b - T0) // 1000) for a, b in zip(*data.book_gap_windows["binance"])
    ] == [(1115, 1150)]
    tab = minute_table(data)
    # Minute 7 holds the unreadable segment, 12 the one without a manifest, 14 the Binance loss
    # ([870, 891] s widened; minute 15, holding the marker's row time, stays), 19-21 the 76 s hole
    # (19 lacks the 10 s margin after 1200 s), 36 ends after 2175 s.
    minutes = [*range(1, 7), *range(8, 12), 13, *range(15, 19), *range(22, 36)]
    assert minutes_of(tab) == minutes
    assert tab["run"].tolist() == [0] * 6 + [1] * 4 + [2] * 1 + [3] * 4 + [4] * 14
    assert tab["coverage_known"].all() and (tab["trades"] == 12).all()  # no minute with lost trades
    # Bybit's [965, 1120] s (no stated window: 35 s before, 120 s after) widened to [955, 1121] s
    # touches minutes 15 to 18.
    assert [minutes[i] for i in np.flatnonzero(tab["gaps_bybit"])] == [15, 16, 17, 18]
    assert np.isnan(tab["delta_notional_all"][[minutes.index(m) for m in (15, 16, 17, 18)]]).all()
    assert tab["delta_notional_all"][minutes.index(22)] == 1200.0
    # The book reset [1115, 1150] s widened to [1105, 1151] s touches minutes 18 and 19; 19 has no row.
    assert [minutes[i] for i in np.flatnonzero(tab["book_gaps_binance"])] == [18]
    assert (tab["book_gaps_bybit"] == 0).all()
    five = minutes_of(tab).index(5)
    assert tab["notional"][five] == 1200.0 and tab["delta_notional"][five] == 1200.0
    assert tab["binance_liq_long_notional"][five] == 200.0 and tab["binance_liq_count"][five] == 1.0
    assert np.isnan(tab["binance_liq_long_notional"][five - 1])  # Binance feed not yet seen
    assert tab["binance_liq_long_notional"][five + 1] == 0.0


def binance_marker(at, reason):
    """A Binance gap envelope as the native stream writes it, without a stated loss window."""
    payload = {"reason": reason, "exchange": "binance", "connection_id": "c"}
    return dict(
        source="native/binance/control/gap",
        symbol="BTCUSDT",
        event_ms=at,
        receipt_ms=at,
        schema_version=1,
        complete=False,
        payload=json.dumps(payload),
    )


# Loss shapes from the recorder's reconnect paths (seconds from T0; trades every 2.5 s otherwise):
# 2b: connection closed at 3:58.6, back-off, resubscribed at 4:01.2.
# 2c: closed at 3:10, failed reconnects with doubling back-off until 3:43.5, resubscribed at 4:16.
# 2d: subscription stopped at 3:50 by rotation, subscribed again at 4:55 (65 s, under the 120 s run gap).
LOSS_SHAPES = {
    "2b_closed_then_backoff": ((238.6, 241.2), [(238.6, "ConnectionClosedError")]),
    "2c_outage_backoff": (
        (190, 256),
        [(190, "ConnectionClosedError"), *((t, "OSError") for t in (191.5, 194, 198.5, 207, 223.5))],
    ),
    "2d_rotation_stop_restart": ((230, 295), [(230, "subscription stopped")]),
}
# Each marker stands for [t - 35 s, t + 120 s], widened by 10 s before and 1 s after.
LOSS_REMOVED = {
    "2b_closed_then_backoff": {3, 4, 5},
    "2c_outage_backoff": {2, 3, 4, 5},
    "2d_rotation_stop_restart": {3, 4, 5},
}


def tape_with_loss(loss):
    """Binance trade times every 2.5 s over 600 s, without those received during `loss` (seconds)."""
    t = T0 + np.arange(0, 600_000, 2_500)
    return t[~((t >= T0 + loss[0] * S) & (t < T0 + loss[1] * S))]


def assert_only_whole_minutes(tab, trades, removed):
    """Minutes 0 and 9 lack the coverage margins; every other minute not removed is emitted whole."""
    expected = [m for m in range(1, 9) if m not in removed]
    assert minutes_of(tab) == expected
    for i, m in enumerate(expected):
        true = int(((trades >= T0 + m * M) & (trades < T0 + (m + 1) * M)).sum())
        assert tab["trades"][i] == true == 24, m  # fully recorded, with its true count
    assert tab["minutes_into_run"][expected.index(max(removed) + 1)] == 0


@pytest.mark.parametrize("shape", sorted(LOSS_SHAPES))
def test_loss_after_a_marker_through_the_real_writer(tmp_path, shape):
    loss, marks = LOSS_SHAPES[shape]
    trades = tape_with_loss(loss)
    segments, out = tmp_path / "segments", tmp_path / "ticks"
    segments.mkdir()
    for i in range(40 + 3):  # 15 s segments; the last 3 are the newest and wait
        lo, hi = T0 + i * 15_000, T0 + (i + 1) * 15_000
        rows = [recorded("trade", int(t), f"b{t}") for t in trades[(trades >= lo) & (trades < hi)]]
        for at, reason in marks:
            if lo <= T0 + at * S < hi:
                rows += prepare([binance_marker(int(T0 + at * S), reason)])[1]
        ident = f"{hi}-{hi % 0xFFFFFFFF:08x}"
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), segments / f"{ident}.parquet")
        manifest = {"id": ident, "min_receipt_ms": lo, "max_receipt_ms": hi - 1}
        (segments / f"{ident}.manifest.json").write_text(json.dumps(manifest))
    tick_digest.digest(segments, out)
    data = load(out, "BTCUSDT")
    stored = sorted((int(a - T0), int(b - T0)) for a, b in zip(*data.gap_windows["binance"]))
    expected = sorted(
        (int(at * S) - tick_digest.STREAM_SILENCE_MS, int(at * S) + tick_digest.RESUME_MS) for at, _ in marks
    )
    assert stored == expected
    assert_only_whole_minutes(minute_table(data), trades, LOSS_REMOVED[shape])


@pytest.mark.parametrize("shape", sorted(LOSS_SHAPES))
def test_loss_after_a_marker_in_older_parts_without_windows(tmp_path, shape):
    """Parts whose markers have `|t` only get the same 35 s + 120 s fallback window."""
    loss, marks = LOSS_SHAPES[shape]
    trades = tape_with_loss(loss)
    st = stream()
    add_trades(
        st, "binance", "BTCUSDT", np.column_stack([trades, np.full(len(trades), 100.0), np.ones(len(trades))])
    )
    st["cv"] = np.array([[T0, T0 + 600 * S - 1]], dtype=np.int64)
    st["gp|binance|BTCUSDT"] = np.array([[T0 + at * S] for at, _ in marks], dtype=np.float64)
    _, tab = build(tmp_path, st)
    assert_only_whole_minutes(tab, trades, LOSS_REMOVED[shape])


def test_fallback_windows_mirror_the_writer():
    assert tick_features.MARKER_SILENCE_MS == tick_digest.STREAM_SILENCE_MS
    assert tick_features.MARKER_RESUME_MS == tick_digest.RESUME_MS


def test_digest_writer_part_boundaries_do_not_break_the_run(tmp_path):
    """Contiguous parts of the writer touch exactly, so a part boundary is not a hole."""
    segments, out = tmp_path / "segments", tmp_path / "ticks"
    write_segments(segments, range(1, 64))  # 61-63 are the newest and wait
    summary = tick_digest.digest(segments, out, part_segments=20)
    assert summary["parts"] == 3
    for path in tick_features.part_files(out):
        with np.load(path) as z:
            assert z["cv|gap_ms"].tolist() == [tick_digest.COVERAGE_GAP_MS]
    data = load(out, "BTCUSDT")
    assert data.coverage_parts == 3 and data.coverage_gap_ms == [tick_digest.COVERAGE_GAP_MS]
    assert (data.coverage[0] - T0).tolist() == [1_000] and (data.coverage[1] - T0).tolist() == [900_000]
    tab = minute_table(data)
    assert minutes_of(tab) == list(range(1, 14)) and tab["run"].tolist() == [0] * 13


def test_malformed_coverage_is_counted_and_not_trusted(tmp_path):
    st = covered_tape()
    _, plain = build(tmp_path, st, name="plain")
    bad = {
        "lengths": {"cv|from": np.array([T0, T0 + 685 * S]), "cv|to": np.array([T0 + 595 * S])},
        "unsorted": {
            "cv|from": np.array([T0 + 685 * S, T0]),
            "cv|to": np.array([T0 + 1200 * S, T0 + 595 * S]),
        },
        "overlapping": {
            "cv|from": np.array([T0, T0 + 500 * S]),
            "cv|to": np.array([T0 + 595 * S, T0 + 1200 * S]),
        },
        "floats": {"cv|from": np.array([T0 * 1.0]), "cv|to": np.array([T0 + 1200.0 * S])},
        "half": {"cv|from": np.array([T0])},
    }
    for name, keys in bad.items():
        d = tmp_path / name
        d.mkdir()
        write_part(d / "part-1-2.npz", st)
        with np.load(d / "part-1-2.npz") as z:
            arrays = dict(z)
        np.savez_compressed(d / "part-1-2.npz", **arrays, **keys)
        data = load(d, "BTCUSDT")
        assert (data.parts_read, data.parts_skipped) == (1, 0), name  # the part's data is still read
        assert (data.coverage_parts, data.coverage_malformed) == (0, 1), name
        tab = minute_table(data)
        assert_rows_equal(plain, tab, int(plain["t_end_ms"][-1]))
    # Next to a trusted part, the malformed part's time is after coverage began and is not emitted.
    d = tmp_path / "both"
    d.mkdir()
    covered = dict(st, cv=np.array([[T0 - 5 * S, T0 + 615 * S]], dtype=np.int64))
    write_part(d / "part-1-1.npz", covered, until=T0 + 600 * S)  # the edge trade is in both parts
    write_part(d / "part-2-2.npz", st, since=T0 + 600 * S)
    with np.load(d / "part-2-2.npz") as z:
        arrays = dict(z)
    np.savez_compressed(d / "part-2-2.npz", **arrays, **bad["unsorted"])
    data = load(d, "BTCUSDT")
    assert (data.coverage_parts, data.coverage_malformed) == (1, 1)
    tab = minute_table(data)
    assert minutes_of(tab) == list(range(10))


def test_gap_starts_a_new_run_and_restarts_windows(tmp_path):
    st = stream()
    first = T0 + np.arange(0, 70 * 60, 10) * S  # last trade at 4190 s
    second = T0 + 4490 * S + np.arange(0, 70 * 60, 10) * S  # 300 s hole
    t = np.r_[first, second]
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, np.full(len(t), 100.0), np.ones(len(t))]))
    add(st, "lq|binance|BTCUSDT", [[x + 5 * S, -10.0] for x in T0 + np.arange(0, 8700, 60) * S], 1)
    add(st, "lq|bybit|ETHUSDT", [[x, 1.0] for x in T0 + np.arange(0, 8700, 60) * S], 1)
    _, tab = build(tmp_path, st)
    minutes = (tab["t_end_ms"] - T0) // M - 1
    assert minutes[tab["run"] == 0].tolist() == list(range(71))  # last emitted minute ends within 120 s
    assert minutes[tab["run"] == 1][0] == 75  # first minute starting after the hole
    assert not np.isin([71, 72, 73, 74], minutes).any()  # no rows for missing minutes
    assert tab["minutes_into_run"][tab["run"] == 1][:3].tolist() == [0, 1, 2]
    one = tab["run"] == 1
    long60 = tab["liq_long_60m"][one]
    assert np.isnan(long60[:59]).all() and long60[59] == pytest.approx(600.0)
    assert tab["liq_long_60m"][~one][59] == pytest.approx(600.0)
    assert np.isnan(tab["liq_long_5m"][one][:4]).all()
    cum = tab["cum_delta"][one]
    assert cum[0] == pytest.approx(tab["delta_notional"][one][0])
    assert cum[0] == pytest.approx(600.0)
    assert tab["close"][one][0] == 100.0
    assert np.isnan(tab["price_change_prev_5m_bps"][one][:5]).all()


def test_stale_book_and_open_interest_are_nan_with_their_age(tmp_path):
    st = stream()
    t = T0 + np.arange(0, 600, 20) * S
    add_trades(st, "binance", "BTCUSDT", np.column_stack([t, np.full(len(t), 100.0), np.ones(len(t))]))
    add(st, "fr|binance|BTCUSDT", [[T0 + 5 * S, *frame(100, 1, 1, 2, 2, 3, 3)]], 7)
    add(st, "oi|BTCUSDT", [[T0 + 5 * S, 500.0]], 1)
    _, tab = build(tmp_path, st)
    age = tab["book_age_ms"]
    assert age[:3].tolist() == [55_000, 115_000, 175_000]
    assert tab["book_bid_5"][0] == 1.0
    for name in ("book_mid", "book_bid_10", "book_ask_25", "book_imbalance_10", "book_bid_10_change_1m"):
        assert np.isnan(tab[name][1:]).all(), name  # older than 90 s
    assert tab["oi"][:5].tolist() == [500.0] * 5
    assert tab["oi_age_ms"][4:6].tolist() == [295_000, 355_000]
    assert np.isnan(tab["oi"][5:]).all()
    assert np.isnan(tab["oi_change_5m_pct"]).all()


def test_overlapping_unsorted_tmp_and_corrupt_parts(tmp_path):
    st = random_stream(seed=3)
    # Genuine repeats inside one part: two identical prints at the same millisecond.
    trades = st["tr|binance|BTCUSDT"]
    trades = np.r_[trades, trades[100:101]]
    st["tr|binance|BTCUSDT"] = trades[np.argsort(trades[:, 0], kind="stable")]
    clean = tmp_path / "clean"
    clean.mkdir()
    write_part(clean / "part-1-9.npz", st)
    messy = tmp_path / "messy"
    messy.mkdir()
    rng = np.random.default_rng(1)
    mid = T0 + 4 * 3_600_000
    write_part(messy / "part-5-9.npz", st, since=mid - 1_800_000, shuffle=rng)  # overlaps the first part
    write_part(messy / "part-1-6.npz", st, until=mid + 900_000, shuffle=rng)
    write_part(messy / "part-6-7.npz", st, since=mid, until=mid + 600_000, shuffle=rng)  # inside both
    extra = stream()
    add_trades(extra, "binance", "BTCUSDT", [[T0 + 10 * 3_600_000, 1.0, 1.0]])
    write_part(messy / "part-9-9.npz.tmp.npz", extra)  # still being written
    (messy / "part-8-8.npz").write_bytes(b"PK\x03\x04 not a zip")
    a, b = load(clean, "BTCUSDT"), load(messy, "BTCUSDT")
    assert (b.parts_read, b.parts_skipped) == (3, 1)
    for venue in ("binance", "bybit", "okx"):
        for x, y in zip(a.trades[venue], b.trades[venue]):
            assert np.array_equal(x, y), venue
    assert len(b.trades["binance"][0]) == len(trades)  # the genuine repeat survives the overlap merge
    assert (np.diff(b.trades["binance"][0]) == 0).sum() == 1
    for x, y in zip(a.frames["binance"], b.frames["binance"]):
        assert np.array_equal(x, y)
    assert np.array_equal(a.oi[0], b.oi[0]) and np.array_equal(a.liq_feed["bybit"], b.liq_feed["bybit"])
    ta, tb = minute_table(a), minute_table(b)
    assert_rows_equal(ta, tb, int(ta["t_end_ms"][-1]))
    assert len(ta["t_end_ms"]) == len(tb["t_end_ms"])


def test_symbol_without_liquidations_or_frames(tmp_path):
    st = stream()
    t = T0 + np.arange(0, 600, 20) * S
    add_trades(st, "binance", "SOLUSDT", np.column_stack([t, np.full(len(t), 50.0), np.ones(len(t))]))
    _, tab = build(tmp_path, st, symbol="SOLUSDT")
    assert len(tab["t_end_ms"]) == 11
    assert not tab["liq_feed_binance"].any() and not tab["liq_feed_bybit"].any()
    for name in ("liq_long_notional", "liq_count", "binance_liq_short_5m", "book_mid", "book_age_ms", "oi"):
        assert np.isnan(tab[name]).all(), name  # unknown, not zero
    assert tab["book_frames"].tolist() == [0] * 11 and tab["bybit_book_frames"].tolist() == [0] * 11
    assert tab["trades"].tolist() == [3] * 10 + [0]
    # Another symbol's liquidation print on Binance shows the feed ran: no SOL print then means zero.
    add(st, "lq|binance|ETHUSDT", [[T0 + 90 * S, 1.0]], 1)
    _, tab = build(tmp_path, st, name="feed", symbol="SOLUSDT")
    assert tab["liq_feed_binance"].tolist() == [False] + [True] * 10
    assert np.isnan(tab["binance_liq_long_notional"][0]) and (tab["binance_liq_long_notional"][1:] == 0).all()
    assert np.isnan(tab["liq_long_notional"]).all()  # Bybit unknown, so the venue total is unknown


def test_empty_symbol_gives_an_empty_table(tmp_path):
    st = stream()
    add(st, "oi|XRPUSDT", [[T0, 1.0]], 1)
    _, tab = build(tmp_path, st, symbol="XRPUSDT")
    assert all(len(v) == 0 for v in tab.values())
    assert "liq_intensity_5m" in tab and "bybit_absorb_ask_1m" in tab


def run_cli(monkeypatch, tmp_path, *argv):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["bybit-flow", *argv])
    cli.main()


def test_cli_status_and_features(tmp_path, monkeypatch, capsys):
    d = tmp_path / "ticks"
    d.mkdir()
    write_part(d / "part-1-2.npz", scenario())
    (d / "part-3-3.npz").write_bytes(b"broken")
    run_cli(monkeypatch, tmp_path, "ticks", "status", "--dir", str(d))
    text = capsys.readouterr().out
    assert "2 parts, 1 unreadable" in text
    btc = next(line for line in text.splitlines() if line.startswith("BTCUSDT"))
    # hours 0.11 (390 s of trades), none known, all unknown, 1 run, largest gap 30 s,
    # liquidations 3 and 1, frames 5 and 1
    assert btc.split()[-9:] == ["0.11", "0.00", "0.11", "1", "0.01", "3", "1", "5", "1"]
    assert "0 parts with intervals, 0 malformed (not trusted), known since never" in text
    assert any(line.startswith("ETHUSDT") for line in text.splitlines())
    out = tmp_path / "btc.npz"
    run_cli(
        monkeypatch, tmp_path, "ticks", "features", "--symbol", "btcusdt", "--dir", str(d), "--out", str(out)
    )
    summary = json.loads(capsys.readouterr().out)
    assert summary["rows"] == 8 and summary["parts_skipped"] == 1
    with np.load(out) as z:
        columns = z["columns"].tolist()
        meta = json.loads(str(z["meta"]))
        assert columns == list(minute_table(load(d, "BTCUSDT")))
        assert z["t_end_ms"].tolist() == (T0 + np.arange(1, 9) * M).tolist()
        assert z["liq_long_notional"][1] == 1000.0
    assert meta["version"] == tick_features.VERSION
    assert meta["symbol"] == "BTCUSDT" and meta["runs"] == 1 and meta["first_minute_end_ms"] == T0 + M
    assert meta["share_liq_feed_binance"] == 1.0


def test_cli_status_reports_known_and_unknown_hours(tmp_path, monkeypatch, capsys):
    st = covered_tape(hole=(0, 0), minutes=60)
    d = tmp_path / "ticks"
    d.mkdir()
    write_part(d / "part-1-1.npz", st, until=T0 + 30 * M - 1)
    st["cv"] = np.array([[T0 + 30 * M, T0 + 45 * M], [T0 + 47 * M, T0 + 60 * M]], dtype=np.int64)
    st["cv|gap_ms"] = np.array([60_000], dtype=np.int64)
    write_part(d / "part-2-2.npz", st, since=T0 + 30 * M)
    assert load(d, "BTCUSDT").coverage_gap_ms == [60_000]
    run_cli(monkeypatch, tmp_path, "ticks", "status", "--dir", str(d))
    lines = capsys.readouterr().out.splitlines()
    assert lines[1].startswith("recording coverage: 1 parts with intervals, 0 malformed (not trusted)")
    assert lines[1].endswith("known since 2027-01-15 08:30, writer gap rule 60000 ms")
    btc = next(line for line in lines if line.startswith("BTCUSDT")).split()
    # 3590 s of trades: 1800 s before coverage began, 900 + 770 s inside the intervals.
    assert btc[5:8] == ["1.00", "0.46", "0.50"]
    total = next(line for line in lines if line.startswith("total")).split()
    assert total == ["total", "1.00", "0.46", "0.50"]  # ETHUSDT has no Binance trades


def digest_dir(tmp_path):
    d = tmp_path / "ticks"
    d.mkdir()
    st = scenario()
    add_trades(st, "bybit", "NOBNUSDT", [[T0, 1.0, 1.0]])  # in the digest, but no Binance trades
    write_part(d / "part-1-2.npz", st)
    return d


def expect_cli_error(monkeypatch, tmp_path, capsys, *argv):
    with pytest.raises(SystemExit) as exc:
        run_cli(monkeypatch, tmp_path, *argv)
    assert exc.value.code == 2
    return capsys.readouterr().err


def test_cli_features_requires_symbol_and_out(tmp_path, monkeypatch, capsys):
    d = digest_dir(tmp_path)
    err = expect_cli_error(monkeypatch, tmp_path, capsys, "ticks", "features", "--dir", str(d))
    assert "requires --symbol and --out" in err


def test_cli_rejects_a_missing_or_empty_directory(tmp_path, monkeypatch, capsys):
    missing, empty = tmp_path / "nope", tmp_path / "empty"
    empty.mkdir()
    (empty / "part-1-2.npz.tmp.npz").write_bytes(b"")  # being written: not a part
    out = tmp_path / "out.npz"
    err = expect_cli_error(monkeypatch, tmp_path, capsys, "ticks", "status", "--dir", str(missing))
    assert "does not exist" in err
    err = expect_cli_error(monkeypatch, tmp_path, capsys, "ticks", "status", "--dir", str(empty))
    assert "holds no part-*.npz files" in err
    for d in (missing, empty):
        argv = ("ticks", "features", "--symbol", "BTCUSDT", "--dir", str(d), "--out", str(out))
        expect_cli_error(monkeypatch, tmp_path, capsys, *argv)
        assert not out.exists()


def test_cli_features_refuses_an_unknown_symbol_or_one_without_binance_trades(tmp_path, monkeypatch, capsys):
    d = digest_dir(tmp_path)
    out = tmp_path / "out.npz"
    argv = ("ticks", "features", "--dir", str(d), "--out", str(out), "--symbol")
    err = expect_cli_error(monkeypatch, tmp_path, capsys, *argv, "FOOUSDT")
    assert "has any key for FOOUSDT" in err and not out.exists()
    err = expect_cli_error(monkeypatch, tmp_path, capsys, *argv, "NOBNUSDT")
    assert "no Binance trades" in err and not out.exists()


def test_cli_ticks_with_dir_does_not_read_settings(tmp_path, monkeypatch, capsys):
    d = digest_dir(tmp_path)
    (tmp_path / ".env").write_text("FLOW_SCAN_SECONDS=1\n")  # invalid: other commands cannot start
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValidationError):
        Settings()
    run_cli(monkeypatch, tmp_path, "ticks", "status", "--dir", str(d))
    assert "BTCUSDT" in capsys.readouterr().out


# Integrity: parts are checked against the hash the digest recorded in its state.json.


def digested_parts(tmp_path):
    """Two parts through the real digest (hashes recorded), BTCUSDT trades every 5 s."""
    segments, out = tmp_path / "segments", tmp_path / "ticks"
    write_segments(segments, range(1, 44))
    tick_digest.digest(segments, out, part_segments=20)
    parts = tick_features.part_files(out)
    assert [p.name for p in parts] == sorted(json.loads((out / "state.json").read_text())["part_sha256"])
    return out, parts


def tamper(path):
    """Rewrite a part as a valid npz whose prices differ: it loads, but not as recorded."""
    with np.load(path) as z:
        arrays = {k: z[k] for k in z.files}
    arrays["tr|binance|BTCUSDT|p"] = arrays["tr|binance|BTCUSDT|p"] * 2
    np.savez_compressed(path, **arrays)


def test_verified_parts_are_read_and_a_tampered_part_is_skipped_as_unreadable(tmp_path):
    out, parts = digested_parts(tmp_path)
    intact = load(out, "BTCUSDT")
    assert (intact.parts_read, intact.parts_skipped) == (2, 0)
    assert (intact.parts_checksum_mismatch, intact.parts_unverified) == (0, 0)
    tamper(parts[1])
    data = load(out, "BTCUSDT")
    assert (data.parts_read, data.parts_skipped, data.parts_checksum_mismatch) == (1, 1, 1)
    assert (data.trades["binance"][1] == 100.0).all()  # Nothing from the tampered part.
    assert data.coverage[1].max() < intact.coverage[1].max()  # Its coverage is a hole too.
    report = tick_features.status(out)
    assert (report["parts_skipped"], report["parts_checksum_mismatch"], report["parts_unverified"]) == (
        1,
        1,
        0,
    )
    assert "1 unreadable (1 failed their recorded hash), 0 without a recorded hash" in (
        tick_features.render_status(report)
    )


def test_a_part_without_a_recorded_hash_is_read_and_counted_unverified(tmp_path):
    out, parts = digested_parts(tmp_path)
    state = json.loads((out / "state.json").read_text())
    del state["part_sha256"][parts[0].name]  # As if written before the digest recorded hashes.
    (out / "state.json").write_text(json.dumps(state))
    data = load(out, "BTCUSDT")
    assert (data.parts_read, data.parts_skipped) == (2, 0)
    assert (data.parts_checksum_mismatch, data.parts_unverified) == (0, 1)
    (out / "state.json").unlink()  # No record at all: every part unverified, none corrupt.
    report = tick_features.status(out)
    assert (report["parts_skipped"], report["parts_checksum_mismatch"], report["parts_unverified"]) == (
        0,
        0,
        2,
    )
