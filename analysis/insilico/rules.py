"""Insilico's method as declared, testable rules.

Source: his Telegram channel (read in full, 196 posts), his Medium articles, and
his X posts on absorption, trade size, breakouts and knife-catching. He does not
publish signals or thresholds; he describes mechanisms. Each rule below is my
translation of one mechanism into numbers, fixed before any result was computed.
The thresholds are mine, not his: a rejection here rejects this translation.

Data: three years of official Binance USDT-M one-minute candles for 12 liquid
perpetuals. Each minute carries taker-buy volume, so signed aggressor flow
(delta = buys minus sells) is real, not inferred.

Protocol: identical to `bybit_flow.acceptance`. Entry at the next one-minute
open (or a resting limit where stated). R is the distance to the stop. A bar
touching both barriers counts as the stop. First 75% of the period is the test
sample, the last 25% is held out. The significance bar counts every rule ever
tried: 59 before this file plus the 26 here.

Rules ("ATR" is the mean one-minute high-low range over the prior 24 hours):

knife_long / knife_short  -- "liquidation fade is mechanical": a flush (15-minute
  move of at least 6 ATR on at least 3x normal volume), then within 10 minutes a
  candle against the flush that is big (body >= 1.5 ATR) on low volume (<= half
  the busiest minute of the flush): the book is empty and the cascade is over.
  Enter with that candle, stop just beyond the flush extreme, target 1R, out
  after 60 minutes. "Do a round quickly."
knife_beta_long / knife_beta_short -- "chart corn, execute on the shitcoin": the
  same signal read on BTC only, traded on whichever of the other 11 symbols has
  the highest beta to BTC over the prior 7 days, with that symbol's own flush
  extreme as the stop.
absorption_long / absorption_short -- "large market orders failing to overwhelm
  limit orders, then rotate opposite": 10-minute delta at least 2.5 standard
  deviations one way while price refuses to follow (moves less than 0.5 ATR
  that way). Enter against the absorbed flow, stop beyond the window extreme,
  target 1R, 60 minutes.
retest_long / retest_short -- "two-touch rule; the retest always happens": a
  four-hour range no wider than 3.5 average 15-minute ranges, broken by a
  15-minute close at least half a range beyond it on at least 1.5x volume.
  Rest a limit at the broken boundary for 8 hours. Stop and target one average
  15-minute range either side ("ask at average candle size"). Maker fees on
  entry and target, taker on the stop. Four-hour hold.
single_print_fill -- "you see gap, you fill gap": a UTC day's profile in
  30-minute brackets and 0.1% price bins. An interior stretch at least 0.4% tall
  visited by exactly one bracket is a single-print zone. At the day's close, if
  price is outside the nearest zone and 0.3% to 3% from its far edge, trade
  toward the far edge with an equal stop. 24 hours.
weekend_reversion -- "we gravitate toward the collar on Monday": Sunday 22:00
  UTC, if price is at least 0.5% from Friday's 21:00 UTC close, trade back to
  it with an equal stop, out by Monday 21:00 UTC.
killzone_london / killzone_ny / killzone_asia -- "trends established out of
  these events often persist until the next kill zone": if price moved at least
  0.3% across the zone (London 07:00-09:00, New York 13:30-15:30, Asia
  00:00-04:00 UTC), enter with it at the zone's end, stop one average hourly
  range away, target 2R, out when the next zone begins.

Every rule's mirror (same trigger, opposite side, same distances) is evaluated
too, because a rule that is reliably wrong is also information.

Not testable from this data, and so not tested: volume-at-price profiles finer
than one minute, trade-size clustering, order-book absorption at a specific
level, high-resolution open interest, range (non-time) bars, and sentiment.
"""

import bisect
import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
M1 = os.path.join(HERE, "..", "backtest", "m1")
sys.path.insert(0, os.path.join(HERE, "..", "..", "src"))
MIN, HOUR, DAY = 60_000, 3_600_000, 86_400_000
HORIZON = "INSILICO"
MAKER_BPS, TAKER_SIDE_BPS = 2.0, 7.5
PRIOR_RULES, NEW_RULES = 59, 26
SYMBOLS = (
    "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT,DOGEUSDT,LINKUSDT,ADAUSDT,AVAXUSDT,LTCUSDT,BCHUSDT,TRXUSDT"
).split(",")


class Bars:
    """One symbol's one-minute history on a gap-free minute grid."""

    def __init__(self, symbol):
        raw = np.load(os.path.join(M1, symbol + ".npz"))["data"]
        self.symbol = symbol
        self.t = raw[:, 0].astype(np.int64)
        self.o, self.h, self.l, self.c = raw[:, 1], raw[:, 2], raw[:, 3], raw[:, 4]
        self.qv = raw[:, 6]
        self.delta = 2 * raw[:, 7] - raw[:, 6]
        self.atr = rolling_mean(self.h - self.l, 1440)
        self.vol = rolling_mean(self.qv, 1440)

    def index(self, at_ms):
        return bisect.bisect_left(self.t, at_ms)


def rolling_mean(x, n):
    """Mean of the previous n values (excluding the current one); nan until available.

    Leading nans in the input (a derived series that is not defined for its first
    few bars) count as zero, so they cannot poison the whole cumulative sum.
    """
    c = np.concatenate(([0.0], np.cumsum(np.nan_to_num(x))))
    out = np.full(len(x), np.nan)
    out[n:] = (c[n:-1] - c[: -n - 1]) / n
    return out


def rolling_sum(x, n):
    """Sum of the last n values including the current one."""
    c = np.concatenate(([0.0], np.cumsum(x)))
    out = np.full(len(x), np.nan)
    out[n - 1 :] = c[n:] - c[:-n]
    return out


def touch(b, start, entry, sign, up, down, risk, limit_bars, strict_target=False):
    """First barrier from bar `start`; tie is the stop; ("TIME", mark) at the limit."""
    end = min(len(b.t), start + limit_bars)
    if start >= end:
        return ("OPEN", 0.0)
    hi, lo = b.h[start:end], b.l[start:end]
    target, stop = entry + sign * up * risk, entry - sign * down * risk
    if sign > 0:
        stopped = lo <= stop
        reached = hi > target if strict_target else hi >= target
    else:
        stopped = hi >= stop
        reached = lo < target if strict_target else lo <= target
    s = int(np.argmax(stopped)) if stopped.any() else None
    r = int(np.argmax(reached)) if reached.any() else None
    if s is not None and (r is None or s <= r):
        return ("DN", -float(down))
    if r is not None:
        return ("UP", float(up))
    if end - start < limit_bars:
        return ("OPEN", 0.0)
    return ("TIME", float(sign * (b.c[end - 1] - entry) / risk))


def row(b, family, i, sign, entry, risk, target_r, hold_bars, maker=False, strict=False):
    """A trade from bar i (entry already known) and its mirror, in the acceptance row format."""
    if not np.isfinite(risk) or risk <= 0 or entry <= 0:
        return None
    stop_bps = risk / entry * 1e4
    if stop_bps < 15:  # A stop inside the round-trip cost cannot be traded.
        return None
    out = dict(
        symbol=b.symbol,
        t=int(b.t[i]),
        horizon=HORIZON,
        family=family,
        direction="LONG" if sign > 0 else "SHORT",
        stop_bps=float(stop_bps),
        features={},
    )
    for name, side in (("as_published", sign), ("mirrored", -sign)):
        plan = touch(b, i, entry, side, target_r, 1, risk, hold_bars, strict)
        variant = dict(even=touch(b, i, entry, side, 1, 1, risk, 5 * hold_bars), plan=plan)
        if maker:
            variant["cost_bps"] = MAKER_BPS + (MAKER_BPS if plan[0] == "UP" else TAKER_SIDE_BPS)
        out[name] = variant
    return out


# ---------------------------------------------------------------- knife catching


def flush_signals(b, sign):
    """Indices j of the reversal candle after a flush; sign=+1 fades a drop (long)."""
    n = len(b.t)
    move = np.full(n, np.nan)
    move[15:] = b.c[15:] - b.c[:-15]
    volume = rolling_sum(b.qv, 15)
    with np.errstate(invalid="ignore"):
        flush = (-sign * move >= 6 * b.atr) & (volume >= 3 * 15 * b.vol)
    out, skip_until = [], 0
    for i in np.flatnonzero(flush):
        if i < skip_until or i + 12 >= n:
            continue
        lo_idx = i - 15
        extreme = b.l[lo_idx : i + 1].min() if sign > 0 else b.h[lo_idx : i + 1].max()
        busiest = b.qv[lo_idx : i + 1].max()
        for j in range(i + 1, i + 11):
            extreme = min(extreme, b.l[j]) if sign > 0 else max(extreme, b.h[j])
            body = sign * (b.c[j] - b.o[j])
            if body >= 1.5 * b.atr[j] and b.qv[j] <= 0.5 * busiest:
                out.append((j, lo_idx, float(extreme)))
                skip_until = j + 30
                break
    return out


def knife(b):
    rows = []
    for sign, family in ((1, "knife_long"), (-1, "knife_short")):
        for j, _start, extreme in flush_signals(b, sign):
            entry = b.o[j + 1]
            stop = extreme - sign * 0.25 * b.atr[j]
            r = row(b, family, j + 1, sign, entry, sign * (entry - stop), 1, 60)
            if r:
                rows.append(r)
    return rows


def hourly_returns(b):
    idx = np.flatnonzero(b.t % HOUR == 0)
    return b.t[idx], np.diff(np.log(b.o[idx]), prepend=np.nan)


def knife_beta(bars):
    """BTC gives the signal; the highest-beta other symbol is the vehicle."""
    btc = bars["BTCUSDT"]
    bt, br = hourly_returns(btc)
    others = {s: hourly_returns(b) for s, b in bars.items() if s != "BTCUSDT"}
    rows = []
    for sign, family in ((1, "knife_beta_long"), (-1, "knife_beta_short")):
        for j, start, _extreme in flush_signals(btc, sign):
            at = int(btc.t[j])
            k = bisect.bisect_right(bt, at) - 1
            if k < 170:
                continue
            x = br[k - 167 : k + 1]
            best, best_beta = None, -np.inf
            for s, (ot, orr) in others.items():
                m = bisect.bisect_right(ot, at) - 1
                if m < 170 or ot[m] != bt[k]:
                    continue
                y = orr[m - 167 : m + 1]
                if np.isnan(x).any() or np.isnan(y).any() or x.var() == 0:
                    continue
                beta = float(np.cov(x, y)[0, 1] / x.var())
                if beta > best_beta:
                    best, best_beta = s, beta
            if best is None:
                continue
            alt = bars[best]
            a_j, a_start = alt.index(at), alt.index(int(btc.t[start]))
            if a_j + 2 >= len(alt.t) or alt.t[a_j] != at or a_start >= a_j:
                continue
            extreme = alt.l[a_start : a_j + 1].min() if sign > 0 else alt.h[a_start : a_j + 1].max()
            entry = alt.o[a_j + 1]
            stop = extreme - sign * 0.25 * alt.atr[a_j]
            r = row(alt, family, a_j + 1, sign, entry, sign * (entry - stop), 1, 60)
            if r:
                rows.append(r)
    return rows


# ---------------------------------------------------------------- absorption


def absorption(b):
    n = len(b.t)
    d10 = rolling_sum(b.delta, 10)
    mean = rolling_mean(d10, 1440)
    sq = rolling_mean(d10 * d10, 1440)
    with np.errstate(invalid="ignore"):
        sd = np.sqrt(np.maximum(sq - mean * mean, 0))
    move = np.full(n, np.nan)
    move[10:] = b.c[10:] - b.c[:-10]
    rows = []
    for sign, family in ((1, "absorption_long"), (-1, "absorption_short")):
        # Long: heavy selling (delta very negative) that price refuses to follow down.
        with np.errstate(invalid="ignore"):
            hit = (-sign * (d10 - mean) >= 2.5 * sd) & (sign * move >= -0.5 * b.atr) & (sd > 0)
        skip_until = 0
        for i in np.flatnonzero(hit):
            if i < skip_until or i + 2 >= n:
                continue
            skip_until = i + 30
            extreme = b.l[i - 9 : i + 1].min() if sign > 0 else b.h[i - 9 : i + 1].max()
            entry = b.o[i + 1]
            stop = extreme - sign * 0.25 * b.atr[i]
            r = row(b, family, i + 1, sign, entry, sign * (entry - stop), 1, 60)
            if r:
                rows.append(r)
    return rows


# ---------------------------------------------------------------- breakout retest


def retest(b):
    first = int(np.argmax(b.t % (15 * MIN) == 0))
    count = (len(b.t) - first) // 15
    sl = slice(first, first + count * 15)
    hi15 = b.h[sl].reshape(count, 15).max(axis=1)
    lo15 = b.l[sl].reshape(count, 15).min(axis=1)
    cl15 = b.c[sl].reshape(count, 15)[:, -1]
    vol15 = b.qv[sl].reshape(count, 15).sum(axis=1)
    rng = rolling_mean(hi15 - lo15, 96)
    avg_vol = rolling_mean(vol15, 96)
    rows, skip_until = [], 0
    for k in range(112, count - 34):
        if k < skip_until or not np.isfinite(rng[k]) or rng[k] <= 0:
            continue
        top, bottom = hi15[k - 16 : k].max(), lo15[k - 16 : k].min()
        if top - bottom > 3.5 * rng[k] or vol15[k] < 1.5 * avg_vol[k]:
            continue
        for sign, family, level in ((1, "retest_long", top), (-1, "retest_short", bottom)):
            if sign * (cl15[k] - level) < 0.5 * rng[k]:
                continue
            start = first + (k + 1) * 15  # First minute after the breakout bar closes.
            window_l, window_h = b.l[start : start + 480], b.h[start : start + 480]
            touched = (window_l < level) if sign > 0 else (window_h > level)
            if not touched.any():
                continue
            fill = start + int(np.argmax(touched))
            risk = float(rng[k])
            # The fill minute can stop the trade but cannot credit the target.
            stopped_now = (b.l[fill] <= level - risk) if sign > 0 else (b.h[fill] >= level + risk)
            r = row(b, family, fill + 1, sign, level, risk, 1, 240, maker=True, strict=True)
            if r and stopped_now:
                r["as_published"] = dict(
                    even=("DN", -1.0), plan=("DN", -1.0), cost_bps=MAKER_BPS + TAKER_SIDE_BPS
                )
            if r:
                r["t"] = int(b.t[fill])
                rows.append(r)
                skip_until = k + 16
    return rows


# ---------------------------------------------------------------- single prints


def single_print_fill(b):
    rows = []
    start = int(np.argmax(b.t % DAY == 0))
    for d0 in range(start, len(b.t) - 2 * 1440, 1440):
        if b.t[d0 + 1439] - b.t[d0] != 1439 * MIN:
            continue
        hi, lo = b.h[d0 : d0 + 1440], b.l[d0 : d0 + 1440]
        base = float(lo.min())
        bins = int(np.log(hi.max() / base) / 0.001) + 1
        if bins < 8:
            continue
        counts = np.zeros(bins, dtype=np.int32)
        for br in range(48):
            a = int(np.log(lo[br * 30 : br * 30 + 30].min() / base) / 0.001)
            z = int(np.log(hi[br * 30 : br * 30 + 30].max() / base) / 0.001)
            counts[a : z + 1] += 1
        zones, run = [], None
        for k in range(bins):
            if counts[k] == 1:
                run = [k, k] if run is None else [run[0], k]
            elif run is not None:
                zones.append(run)
                run = None
        if run is not None:
            zones.append(run)
        # Interior only: a run touching the day's extreme is a tail, not a single print.
        zones = [z for z in zones if z[0] > 0 and z[1] < bins - 1 and z[1] - z[0] + 1 >= 4]
        if not zones:
            continue
        i = d0 + 1440
        price = b.o[i]
        best = None
        for a, z in zones:
            low_edge, high_edge = base * np.exp(a * 0.001), base * np.exp((z + 1) * 0.001)
            if low_edge <= price <= high_edge:
                continue
            sign = 1 if price < low_edge else -1
            far = high_edge if sign > 0 else low_edge
            dist = abs(far - price)
            if 0.003 <= dist / price <= 0.03 and (best is None or dist < best[1]):
                best = (sign, dist)
        if best:
            r = row(b, "single_print_fill", i, best[0], price, best[1], 1, 1440)
            if r:
                rows.append(r)
    return rows


# ---------------------------------------------------------------- weekend


def weekend_reversion(b):
    rows = []
    week = 7 * DAY
    # Epoch day 0 was a Thursday: Friday 21:00 UTC is 1 day 21 hours into the cycle.
    friday = (b.t - (DAY + 21 * HOUR)) % week == 0
    for f in np.flatnonzero(friday):
        i = b.index(int(b.t[f]) + 2 * DAY + HOUR)  # Sunday 22:00 UTC.
        if i + 2 >= len(b.t) or b.t[i] != b.t[f] + 2 * DAY + HOUR:
            continue
        reference, price = b.o[f], b.o[i]
        gap = abs(price - reference)
        if gap / price < 0.005:
            continue
        r = row(b, "weekend_reversion", i, 1 if price < reference else -1, price, gap, 1, 23 * 60)
        if r:
            rows.append(r)
    return rows


# ---------------------------------------------------------------- kill zones

ZONES = (
    ("killzone_asia", 0, 4 * 60, 7 * 60),
    ("killzone_london", 7 * 60, 9 * 60, 13 * 60 + 30),
    ("killzone_ny", 13 * 60 + 30, 15 * 60 + 30, 24 * 60),
)


def killzones(b):
    rows = []
    hourly = rolling_mean(rolling_sum_range(b), 24 * 60)
    start = int(np.argmax(b.t % DAY == 0))
    for d0 in range(start + 1440, len(b.t) - 1440, 1440):
        if b.t[d0 + 1439] - b.t[d0] != 1439 * MIN:
            continue
        for family, a, z, until in ZONES:
            i = d0 + z
            move = b.o[i] - b.o[d0 + a]
            if abs(move) / b.o[i] < 0.003 or not np.isfinite(hourly[i]):
                continue
            r = row(b, family, i, 1 if move > 0 else -1, b.o[i], float(hourly[i]), 2, until - z)
            if r:
                rows.append(r)
    return rows


def rolling_sum_range(b):
    """High-low range of the trailing 60 minutes, per minute."""
    from numpy.lib.stride_tricks import sliding_window_view

    out = np.full(len(b.t), np.nan)
    out[59:] = sliding_window_view(b.h, 60).max(axis=1) - sliding_window_view(b.l, 60).min(axis=1)
    return out


def main():
    from bybit_flow import acceptance

    symbols = [s for s in SYMBOLS if os.path.exists(os.path.join(M1, s + ".npz"))]
    bars = {s: Bars(s) for s in symbols}
    rows = []
    for s in symbols:
        b = bars[s]
        found = knife(b) + absorption(b) + retest(b) + single_print_fill(b) + weekend_reversion(b) + killzones(b)
        rows += found
        print(s, len(b.t), "minutes,", len(found), "setups", flush=True)
    if "BTCUSDT" in bars:
        rows += knife_beta(bars)
    json.dump(rows, open(os.path.join(HERE, "rows.json"), "w"))
    report = acceptance.evaluate(rows, 15.0, tried=PRIOR_RULES + NEW_RULES)
    json.dump(report, open(os.path.join(HERE, "report.json"), "w"), indent=1)
    print(acceptance.render(report))


if __name__ == "__main__":
    main()
