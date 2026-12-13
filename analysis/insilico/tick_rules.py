"""The parts of Insilico's method that candles cannot test, declared on recorded ticks.

`rules.py` tested what one-minute candles can express and listed what they cannot:
trade-size clustering, absorption at a level, order-book absorption, range bars,
the liquidation feed, and open interest at high resolution. BybitFlow's recorder
captures all of those. This file declares one rule per idea, with thresholds
fixed before any outcome was computed. The thresholds are my translation of
mechanisms he describes; he publishes none. A rejection rejects the translation.

Data: `tick_digest.py` output (public trades on Bybit, Binance and OKX,
liquidations, order-book depth frames, Binance open interest polled about
every 76 seconds). The recorder keeps raw ticks for roughly a day and a half of
market time, so the first run of this file has about 29 hours over four calendar
days. The digest accumulates from now on and this file is re-run unchanged.

Protocol: identical to `bybit_flow.acceptance`. Price path and execution are
Binance trades on a one-second grid, because the recording of Bybit trades has a
hole of two to eleven minutes about once an hour and Binance's is nearly
continuous (measured before any outcome was computed; the two venues trade
within about a basis point of each other). Flow is the combined tape of all
three venues unless stated. Entry is the last price of the signal second, barriers are
checked from the next second, and a second touching both counts as the stop.
R is the stop distance; a stop under 15 bps is not tradable and is dropped.
Costs are 15 bps a round trip. First 75% of setups in time are the test sample,
the last 25% are held out. The significance bar counts every rule ever tried:
85 before this file plus the 20 here. A setup is only taken when the full
holding window is inside continuous recording, so no outcome is cut by a gap.

Shared definitions. A run is a stretch of Binance trades with no gap over 120
seconds. "ATR" is the mean one-minute high-low range over the prior 60 minutes
of the run. A "large" trade has notional at or above the 99th percentile of that
symbol's trades (all venues) in the prior 60 minutes. Nothing fires in the first
60 minutes of a run. After a signal, the same rule, symbol and side waits 300
seconds.

tick_conviction -- "frequent large market orders, mostly one side": in 60
  seconds at least 8 large trades with 80% of their notional on one side, and
  price moved at least 1 ATR that way. Enter with them. Stop 3 ATR, target 1.5R,
  30 minutes.
tick_absorption -- "large market orders failing to overwhelm limit orders, then
  rotate opposite": the same large one-sided flow, but price moved no more than
  0.25 ATR its way. Enter against the flow. Stop 3 ATR, target 1R, 30 minutes.
tick_level_absorption -- the "mousetrap": the level is the high (low) of the two
  hours ending 15 minutes ago. In the last 60 seconds price reached within 0.5
  ATR of it, pierced it by no more than 1 ATR, and is now back inside, while
  60-second delta into the level was at least 2 standard deviations (of the
  prior hour's 60-second deltas). Enter against the trapped side. Stop 1 ATR
  beyond the 60-second extreme, target 1R, 30 minutes.
rb_exhaustion -- range bars ("time is noise"): a bar closes when price has moved
  2 ATR from its open. Four bars in a row the same way, each on less volume than
  the one before: "market orders getting smaller and rarer". Fade at the fourth
  close. Stop two bar sizes, target 1R, 60 minutes.
rb_momentum -- three range bars in a row the same way on rising volume. Enter
  with them. Stop two bar sizes, target 1.5R, 60 minutes.
rb_absorption -- a range bar that closed one way while at least 30% of its
  volume, net, was aggressive the other way: the aggressors were absorbed.
  Enter with price. Stop two bar sizes, target 1R, 60 minutes.
liq_knife -- knife-catching with the real liquidation feed: in 60 seconds at
  least 3 liquidation prints, 80% of the notional on one side, at least 5 times
  the average 60-second liquidation notional of the prior hour, and price moved
  at least 3 ATR over 120 seconds. Then, within 5 minutes, the first 15-second
  bar that moves at least 0.75 ATR against the flush on no more than half the
  volume of the flush's busiest 15 seconds. Enter with that bar. Stop 0.5 ATR
  beyond the flush extreme, target 1R, 30 minutes.
book_absorption -- order-book absorption on Binance alone: aggressive selling in
  60 seconds was at least twice the bid notional resting within 10 bps at the
  start, price fell no more than 0.25 ATR, and that bid notional is at least
  what it was: the bid was refilled. Go long (mirror for the ask). Stop 3 ATR,
  target 1R, 30 minutes.
oi_closing_fade -- open interest "next to the tape": price moved at least 3 ATR
  in 5 minutes while Binance open interest fell at least 0.2%: positions were
  closed, not opened. Fade the move. Stop 3 ATR, target 1R, 60 minutes.
oi_opening_follow -- the same move with open interest up at least 0.2%: new
  positions. Enter with it. Stop 3 ATR, target 1.5R, 60 minutes.

Every rule's mirror (same trigger, opposite side, same distances) is evaluated
too. Long and short triggers of a rule are one rule.

Still not tested: crowd sentiment, and his discretion.
"""

import glob
import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "src"))
TICKS = os.path.join(HERE, "..", "ticks")
HORIZON = "INSILICO_TICK"
PRIOR_RULES, NEW_RULES = 85, 20
COST_BPS = 15.0
MIN_STOP_BPS = 15.0
WARM = 3600
COOLDOWN = 300
RUN_GAP_MS = 120_000
VENUE = "binance"  # price path, execution and order book
MIN_RUN_S = 2 * 3600


class Store:
    def __init__(self, directory):
        from bybit_flow.tick_features import PartVerifier

        # A part whose bytes differ from the hash the digest recorded stops the run
        # (PartChecksumMismatch): results must not come from altered data. Parts written
        # before hashes were recorded are read as before and listed in `unverified`.
        verifier = PartVerifier(directory)
        self.parts = []
        for p in sorted(glob.glob(os.path.join(directory, "part-*.npz"))):
            verifier.check(p)
            self.parts.append(np.load(p))
        self.unverified = sorted(verifier.unverified)

    def symbols(self):
        return sorted({k.split("|")[2] for p in self.parts for k in p.files if k.startswith(f"tr|{VENUE}|")})

    def get(self, prefix, fields):
        cols = [[] for _ in fields]
        for p in self.parts:
            if f"{prefix}|t" in p.files:
                for col, f in zip(cols, fields):
                    col.append(p[f"{prefix}|{f}"])
        if not cols[0]:
            return None
        out = [np.concatenate(c) for c in cols]
        order = np.argsort(out[0], kind="stable")
        return [o[order] for o in out]


def roll(x, w):
    """Sum of the last w values, including the current one."""
    c = np.concatenate([[0.0], np.cumsum(x, dtype=np.float64)])
    i = np.arange(len(x))
    return c[i + 1] - c[np.maximum(i + 1 - w, 0)]


def shift(x, k):
    out = np.full(len(x), np.nan)
    if k < len(x):
        out[k:] = x[: len(x) - k]
    return out


def rolling_extreme(x, w, fn):
    if len(x) < w:
        return np.full(len(x), np.nan)
    v = fn(np.lib.stride_tricks.sliding_window_view(x, w), axis=1)
    return np.concatenate([np.full(w - 1, np.nan), v])


def forward_fill(times, values, grid_ms, stale_ms):
    out = np.full(len(grid_ms), np.nan)
    if times is None or not len(times):
        return out
    i = np.searchsorted(times, grid_ms, side="right") - 1
    ok = (i >= 0) & (grid_ms - times[np.maximum(i, 0)] <= stale_ms)
    out[ok] = values[i[ok]]
    return out


class Run:
    """One stretch of continuous recording for one symbol, on a one-second grid."""

    def __init__(self, symbol, s0, n):
        self.symbol, self.s0, self.n = symbol, s0, n

    def touch(self, i, entry, sign, up, risk, hold):
        hi, lo = self.h[i + 1 : i + 1 + hold], self.l[i + 1 : i + 1 + hold]
        target, stop = entry + sign * up * risk, entry - sign * risk
        stopped, reached = (lo <= stop, hi >= target) if sign > 0 else (hi >= stop, lo <= target)
        s = int(np.argmax(stopped)) if stopped.any() else None
        r = int(np.argmax(reached)) if reached.any() else None
        if s is not None and (r is None or s <= r):
            return ("DN", -1.0)
        if r is not None:
            return ("UP", float(up))
        return ("TIME", float(sign * (self.c[i + hold] - entry) / risk))

    def row(self, family, i, sign, risk, target_r, hold):
        entry = float(self.c[i])
        if not np.isfinite(risk) or risk <= 0 or i + 1 + hold > self.n:
            return None
        stop_bps = risk / entry * 1e4
        if stop_bps < MIN_STOP_BPS:
            return "tight"
        out = dict(
            symbol=self.symbol,
            t=int((self.s0 + i) * 1000),
            horizon=HORIZON,
            family=family,
            direction="LONG" if sign > 0 else "SHORT",
            stop_bps=float(stop_bps),
            features={},
        )
        for name, side in (("as_published", sign), ("mirrored", -sign)):
            out[name] = dict(
                even=self.touch(i, entry, side, 1.0, risk, hold),
                plan=self.touch(i, entry, side, target_r, risk, hold),
            )
        return out


def build_runs(store, symbol):
    own = store.get(f"tr|{VENUE}|{symbol}", ("t", "p", "q"))
    if own is None:
        return []
    tb, pb, qb = own
    venues = [
        v
        for v in (store.get(f"tr|{venue}|{symbol}", ("t", "p", "q")) for venue in ("bybit", "binance", "okx"))
        if v
    ]
    ta = np.concatenate([v[0] for v in venues])
    na = np.concatenate([v[1] * v[2] for v in venues])  # signed notional
    order = np.argsort(ta, kind="stable")
    ta, na = ta[order], na[order]
    # Large-trade threshold per minute from the prior 60 minutes, all venues.
    minute = ta // 60_000
    large = np.zeros(len(ta), dtype=bool)
    absn = np.abs(na)
    for m in np.unique(minute):
        lo, hi = np.searchsorted(ta, (m - 60) * 60_000), np.searchsorted(ta, m * 60_000)
        if hi - lo >= 500:
            a, b = hi, np.searchsorted(ta, (m + 1) * 60_000)
            large[a:b] = absn[a:b] >= np.percentile(absn[lo:hi], 99)
    liqs = [v for v in (store.get(f"lq|{venue}|{symbol}", ("t", "v")) for venue in ("bybit", "binance")) if v]
    frames = store.get(f"fr|{VENUE}|{symbol}", ("t", "v"))
    oi = store.get(f"oi|{symbol}", ("t", "v"))
    runs = []
    cuts = np.flatnonzero(np.diff(tb) > RUN_GAP_MS) + 1
    for a, b in zip(np.concatenate([[0], cuts]), np.concatenate([cuts, [len(tb)]])):
        s0, s1 = int(tb[a] // 1000), int(tb[b - 1] // 1000)
        n = s1 - s0 + 1
        if n < MIN_RUN_S:
            continue
        r = Run(symbol, s0, n)
        idx = (tb[a:b] // 1000 - s0).astype(np.int64)
        p = pb[a:b]
        last = np.searchsorted(idx, np.arange(n), side="right") - 1
        r.c = p[last]
        r.h, r.l = np.full(n, -np.inf), np.full(n, np.inf)
        np.maximum.at(r.h, idx, p)
        np.minimum.at(r.l, idx, p)
        empty = ~np.isfinite(r.h)
        r.h[empty], r.l[empty] = r.c[empty], r.c[empty]
        nb = p * qb[a:b]
        r.bbuy = np.bincount(idx, weights=np.maximum(nb, 0), minlength=n)
        r.bsell = np.bincount(idx, weights=np.maximum(-nb, 0), minlength=n)
        lo, hi = np.searchsorted(ta, s0 * 1000), np.searchsorted(ta, (s1 + 1) * 1000)
        ia, x, big = (ta[lo:hi] // 1000 - s0).astype(np.int64), na[lo:hi], large[lo:hi]
        r.buy = np.bincount(ia, weights=np.maximum(x, 0), minlength=n)
        r.sell = np.bincount(ia, weights=np.maximum(-x, 0), minlength=n)
        r.lbuy = np.bincount(ia, weights=np.maximum(x, 0) * big, minlength=n)
        r.lsell = np.bincount(ia, weights=np.maximum(-x, 0) * big, minlength=n)
        r.nlarge = np.bincount(ia, weights=big.astype(float), minlength=n)
        r.liq_long, r.liq_short, r.nliq = np.zeros(n), np.zeros(n), np.zeros(n)
        for tl, vl in liqs:
            vl = vl.reshape(-1)
            lo, hi = np.searchsorted(tl, s0 * 1000), np.searchsorted(tl, (s1 + 1) * 1000)
            il, x = (tl[lo:hi] // 1000 - s0).astype(np.int64), vl[lo:hi]
            r.liq_long += np.bincount(il, weights=np.maximum(-x, 0), minlength=n)
            r.liq_short += np.bincount(il, weights=np.maximum(x, 0), minlength=n)
            r.nliq += np.bincount(il, minlength=n)
        grid = (s0 + np.arange(n) + 1) * 1000
        r.bid10 = forward_fill(*(frames[0], frames[1][:, 3]) if frames else (None, None), grid, 30_000)
        r.ask10 = forward_fill(*(frames[0], frames[1][:, 4]) if frames else (None, None), grid, 30_000)
        r.oi = forward_fill(*(oi[0], oi[1].reshape(-1)) if oi else (None, None), grid, 180_000)
        # Minute blocks from the run start; ATR is the mean range of the 60 blocks before the current one.
        blocks = n // 60
        hm = r.h[: blocks * 60].reshape(blocks, 60).max(axis=1)
        lm = r.l[: blocks * 60].reshape(blocks, 60).min(axis=1)
        mean_range = np.full(blocks + 1, np.nan)
        cs = np.concatenate([[0.0], np.cumsum(hm - lm)])
        k = np.arange(60, blocks + 1)
        mean_range[60:] = (cs[k] - cs[k - 60]) / 60
        r.atr = mean_range[np.minimum(np.arange(n) // 60, blocks)]
        # Level: extreme of the 120 minute blocks ending 15 blocks before the current one.
        r.level_hi, r.level_lo = np.full(n, np.nan), np.full(n, np.nan)
        if blocks > 135:
            wh = np.lib.stride_tricks.sliding_window_view(hm, 120).max(axis=1)
            wl = np.lib.stride_tricks.sliding_window_view(lm, 120).min(axis=1)
            kk = np.arange(n) // 60
            ok = (kk >= 135) & (kk - 135 < len(wh))
            r.level_hi[ok], r.level_lo[ok] = wh[kk[ok] - 135], wl[kk[ok] - 135]
        runs.append(r)
    return runs


def emit(run, family, where, signs, risks, target_r, hold, rows, tally):
    last = {1: -COOLDOWN, -1: -COOLDOWN}
    for i in np.flatnonzero(where):
        sign = int(signs[i])
        if i < WARM or sign == 0 or i - last[sign] < COOLDOWN:
            continue
        made = run.row(family, int(i), sign, float(risks[i]), target_r, hold)
        if made is None:
            continue
        last[sign] = i
        if made == "tight":
            tally[family] = tally.get(family, 0) + 1
        else:
            rows.append(made)


def large_flow(r, rows, tally):
    lb, ls, count = roll(r.lbuy, 60), roll(r.lsell, 60), roll(r.nlarge, 60)
    total = lb + ls
    side = np.where(lb >= 0.8 * total, 1, np.where(ls >= 0.8 * total, -1, 0))
    flow = (count >= 8) & (total > 0) & np.isfinite(r.atr)
    move = (r.c - shift(r.c, 60)) * side
    emit(r, "tick_conviction", flow & (move >= r.atr), side, 3 * r.atr, 1.5, 1800, rows, tally)
    emit(r, "tick_absorption", flow & (move <= 0.25 * r.atr), -side, 3 * r.atr, 1.0, 1800, rows, tally)


def level_absorption(r, rows, tally):
    delta = roll(r.buy - r.sell, 60)
    mean = roll(delta, 3600) / 3600
    sd = shift(np.sqrt(np.maximum(roll(delta * delta, 3600) / 3600 - mean * mean, 0)), 1)
    hi60, lo60 = rolling_extreme(r.h, 60, np.max), rolling_extreme(r.l, 60, np.min)
    ok = np.isfinite(r.atr) & np.isfinite(sd) & (sd > 0)
    top = (
        ok
        & (hi60 >= r.level_hi - 0.5 * r.atr)
        & (hi60 <= r.level_hi + r.atr)
        & (r.c < r.level_hi)
        & (delta >= 2 * sd)
    )
    bottom = (
        ok
        & (lo60 <= r.level_lo + 0.5 * r.atr)
        & (lo60 >= r.level_lo - r.atr)
        & (r.c > r.level_lo)
        & (delta <= -2 * sd)
    )
    emit(r, "tick_level_absorption", top, np.full(r.n, -1), hi60 + r.atr - r.c, 1.0, 1800, rows, tally)
    emit(r, "tick_level_absorption", bottom, np.full(r.n, 1), r.c - (lo60 - r.atr), 1.0, 1800, rows, tally)


def range_bars(r, rows, tally):
    volume, delta = r.buy + r.sell, r.buy - r.sell
    bars, start, size = [], None, 0.0
    vol = dlt = 0.0
    for j in range(WARM, r.n):
        if start is None:
            if not np.isfinite(r.atr[j]) or r.atr[j] <= 0:
                continue
            start, size, vol, dlt = r.c[j], 2 * r.atr[j], 0.0, 0.0
            continue
        vol += volume[j]
        dlt += delta[j]
        if abs(r.c[j] - start) >= size:
            bars.append((j, 1 if r.c[j] > start else -1, size, vol, dlt))
            start = None if not np.isfinite(r.atr[j]) or r.atr[j] <= 0 else r.c[j]
            size, vol, dlt = 2 * r.atr[j], 0.0, 0.0
    signals = {"rb_exhaustion": [], "rb_momentum": [], "rb_absorption": []}
    for k, (j, d, s, v, dl) in enumerate(bars):
        prior = bars[max(0, k - 3) : k + 1]
        if (
            len(prior) == 4
            and all(b[1] == d for b in prior)
            and all(x[3] > y[3] for x, y in zip(prior, prior[1:]))
        ):
            signals["rb_exhaustion"].append((j, -d, 2 * s, 1.0))
        if (
            k >= 2
            and all(b[1] == d for b in prior[-3:])
            and all(x[3] < y[3] for x, y in zip(prior[-3:], prior[-2:]))
        ):
            signals["rb_momentum"].append((j, d, 2 * s, 1.5))
        if v > 0 and dl * d <= -0.3 * v:
            signals["rb_absorption"].append((j, d, 2 * s, 1.0))
    for family, found in signals.items():
        where, signs, risks = np.zeros(r.n, dtype=bool), np.zeros(r.n), np.zeros(r.n)
        for j, d, risk, _ in found:
            where[j], signs[j], risks[j] = True, d, risk
        emit(r, family, where, signs, risks, 1.5 if family == "rb_momentum" else 1.0, 3600, rows, tally)


def liq_knife(r, rows, tally):
    ll, ls, count = roll(r.liq_long, 60), roll(r.liq_short, 60), roll(r.nliq, 60)
    total = ll + ls
    usual = shift(roll(r.liq_long + r.liq_short, 3600), 60) / 60
    side = np.where(ll >= 0.8 * total, -1, np.where(ls >= 0.8 * total, 1, 0))  # direction of the flush
    move = (r.c - shift(r.c, 120)) * side
    trigger = (count >= 3) & (total > 0) & (total >= 5 * usual) & np.isfinite(r.atr) & (move >= 3 * r.atr)
    volume = r.buy + r.sell
    v15 = roll(volume, 15)
    cum = np.concatenate([[0.0], np.cumsum(volume)])
    where, signs, risks = np.zeros(r.n, dtype=bool), np.zeros(r.n), np.zeros(r.n)
    last = -COOLDOWN
    for i0 in np.flatnonzero(trigger):
        if i0 < WARM or i0 - last < COOLDOWN:
            continue
        last = i0
        s, atr = int(side[i0]), r.atr[i0]
        peak = v15[i0 - 120 : i0 + 1].max()
        for b in range(20):
            a, e = i0 + 15 * b, i0 + 15 * (b + 1)
            if e >= r.n:
                break
            if (r.c[e] - r.c[a]) * -s >= 0.75 * atr and cum[e + 1] - cum[a + 1] <= 0.5 * peak:
                extreme = r.l[i0 - 120 : e + 1].min() if s < 0 else r.h[i0 - 120 : e + 1].max()
                where[e], signs[e] = True, -s
                risks[e] = (r.c[e] - extreme if s < 0 else extreme - r.c[e]) + 0.5 * atr
                break
    emit(r, "liq_knife", where, signs, risks, 1.0, 1800, rows, tally)


def book_absorption(r, rows, tally):
    bid0, ask0 = shift(r.bid10, 60), shift(r.ask10, 60)
    move = r.c - shift(r.c, 60)
    ok = np.isfinite(r.atr) & np.isfinite(bid0) & np.isfinite(r.bid10) & (bid0 > 0) & (ask0 > 0)
    long = ok & (roll(r.bsell, 60) >= 2 * bid0) & (move >= -0.25 * r.atr) & (r.bid10 >= bid0)
    short = ok & (roll(r.bbuy, 60) >= 2 * ask0) & (move <= 0.25 * r.atr) & (r.ask10 >= ask0)
    emit(r, "book_absorption", long, np.full(r.n, 1), 3 * r.atr, 1.0, 1800, rows, tally)
    emit(r, "book_absorption", short, np.full(r.n, -1), 3 * r.atr, 1.0, 1800, rows, tally)


def open_interest(r, rows, tally):
    change = r.oi / shift(r.oi, 300) - 1
    move = r.c - shift(r.c, 300)
    big = np.isfinite(change) & np.isfinite(r.atr) & (np.abs(move) >= 3 * r.atr)
    side = np.sign(move)
    emit(r, "oi_closing_fade", big & (change <= -0.002), -side, 3 * r.atr, 1.0, 3600, rows, tally)
    emit(r, "oi_opening_follow", big & (change >= 0.002), side, 3 * r.atr, 1.5, 3600, rows, tally)


def main():
    from bybit_flow import acceptance

    store = Store(sys.argv[1] if len(sys.argv) > 1 else TICKS)
    rows, tally, seconds = [], {}, 0
    for symbol in store.symbols():
        runs = build_runs(store, symbol)
        before = len(rows)
        for r in runs:
            seconds += r.n
            for rule in (large_flow, level_absorption, range_bars, liq_knife, book_absorption, open_interest):
                rule(r, rows, tally)
        print(
            symbol,
            len(runs),
            "runs,",
            round(sum(r.n for r in runs) / 3600, 1),
            "h,",
            len(rows) - before,
            "setups",
            flush=True,
        )
    json.dump(rows, open(os.path.join(HERE, "tick_rows.json"), "w"))
    report = acceptance.evaluate(rows, COST_BPS, tried=PRIOR_RULES + NEW_RULES)
    json.dump(report, open(os.path.join(HERE, "tick_report.json"), "w"), indent=1)
    print(acceptance.render(report))
    print("symbol-hours of continuous recording:", round(seconds / 3600, 1))
    print("dropped because the stop was under", MIN_STOP_BPS, "bps:", tally)
    print("\nfamily                    n   days  +1R first   gross R   cost R   median stop bps")
    for family in sorted({r["family"] for r in rows}):
        sub = [r for r in rows if r["family"] == family]
        for variant in ("as_published", "mirrored"):
            even = [r[variant]["even"][0] for r in sub]
            resolved = sum(e in ("UP", "DN") for e in even)
            hit = sum(e == "UP" for e in even) / resolved if resolved else float("nan")
            gross = np.mean([r[variant]["plan"][1] for r in sub])
            cost = np.mean([COST_BPS / r["stop_bps"] for r in sub])
            print(
                f"{family:22s} {variant[:3]} {len(sub):5d} {len({r['t'] // 86_400_000 for r in sub}):4d}"
                f"   {hit:7.1%}   {gross:+.3f}   {cost:.3f}   {np.median([r['stop_bps'] for r in sub]):.0f}"
            )


if __name__ == "__main__":
    main()
