"""Setup rules translated from the Insilico material. The owner's experiment; none is validated.

Each function is pure and causal: it reads completed bars or trades already on the tape and
returns the side its rule points to. The thresholds are a translation of mechanisms he
describes (docs/research/INSILICO_METHOD.md), not numbers he published. `strategy.candidates`
turns a side into a setup, and every setup is confirmed, graded and delivered exactly like
the older families.

knife_catch            a flush on volume, then a counter candle on low volume
beta_knife             the same signal read on Bitcoin, traded on a high-beta symbol
range_bar_momentum     three range bars the same way on rising volume: join
range_bar_exhaustion   four range bars the same way on falling volume: fade
size_conviction        large trades one-sided and price follows: join (live tape only)
size_absorption        large trades one-sided and price refuses: fade (live tape only)
gap_fill               price outside yesterday's single-print zone: trade to its far edge
"""

from statistics import mean

REVERSALS = ("knife_catch", "beta_knife", "range_bar_exhaustion", "size_absorption", "gap_fill")
CONTINUATIONS = ("range_bar_momentum", "size_conviction")
FAMILIES = ("knife_catch", "beta_knife", "range_bar_momentum", "range_bar_exhaustion") + (
    "size_conviction",
    "size_absorption",
    "gap_fill",
)
LEADER = "BTCUSDT"
MIN_BETA = 1.3
DAY = 86_400_000


def knife_catch(bars, atr, long):
    """Insilico's knife catch on completed bars: a flush, then a counter candle on low volume.

    The flush is the three bars before the last: at least 2.5 ATR from its open to its
    extreme, with a bar of at least 2.5 times the average volume of the 20 bars before it.
    The last bar closes against the flush by at least 0.5 ATR on no more than half the
    volume of the flush's busiest bar: selling (buying) has run out.
    """
    if len(bars) < 24 or not atr or atr <= 0 or not all(hasattr(b, "volume") for b in bars[-24:]):
        return False
    flush, last = bars[-4:-1], bars[-1]
    usual = sum(b.volume for b in bars[-24:-4]) / 20
    peak = max(b.volume for b in flush)
    extent = flush[0].open - min(b.low for b in flush) if long else max(b.high for b in flush) - flush[0].open
    body = last.close - last.open if long else last.open - last.close
    return bool(
        usual > 0
        and extent >= 2.5 * atr
        and peak >= 2.5 * usual
        and body >= 0.5 * atr
        and last.volume <= 0.5 * peak
    )


def beta(bars, leader, lookback=100):
    """Slope of this symbol's bar returns on the leader's, over bars both have."""
    theirs = {b.start: b for b in leader[-lookback - 1 :]}
    pairs = [(b, theirs[b.start]) for b in bars[-lookback - 1 :] if b.start in theirs]
    returns = [
        (b.close / a.close - 1, y.close / x.close - 1)
        for (a, x), (b, y) in zip(pairs, pairs[1:])
        if a.close > 0 and x.close > 0 and b.start - a.start == b.interval
    ]
    if len(returns) < 60:
        return None
    mx, my = mean(r[1] for r in returns), mean(r[0] for r in returns)
    variance = sum((r[1] - mx) ** 2 for r in returns)
    return sum((r[1] - mx) * (r[0] - my) for r in returns) / variance if variance > 0 else None


def leader_fit(bars, leader, lookback=168):
    """(beta, correlation) of this symbol's bar returns against the leader's, or None."""
    theirs = {b.start: b for b in leader[-lookback - 1 :]}
    pairs = [(b, theirs[b.start]) for b in bars[-lookback - 1 :] if b.start in theirs]
    returns = [
        (b.close / a.close - 1, y.close / x.close - 1)
        for (a, x), (b, y) in zip(pairs, pairs[1:])
        if a.close > 0 and x.close > 0 and b.start - a.start == b.interval
    ]
    if len(returns) < 100:
        return None
    mx, my = mean(r[1] for r in returns), mean(r[0] for r in returns)
    vx = sum((r[1] - mx) ** 2 for r in returns)
    vy = sum((r[0] - my) ** 2 for r in returns)
    if vx <= 0 or vy <= 0:
        return None
    covariance = sum((r[1] - mx) * (r[0] - my) for r in returns)
    return covariance / vx, covariance / (vx * vy) ** 0.5


def follows_leader(symbol, bars, leader, min_beta, min_correlation):
    """Is this symbol leverage on Bitcoin's direction? Returns (admitted, fit).

    "Altcoins are leverage on Bitcoin's direction and their own charts are noise": the
    universe is Bitcoin plus the symbols whose hourly returns over the last week move with
    it (correlation) and move at least as far (beta). Too little shared history is a no.
    """
    if symbol == LEADER:
        return True, None
    fit = leader_fit(bars, leader or [])
    if fit is None:
        return False, None
    return bool(fit[0] >= min_beta and fit[1] >= min_correlation), fit


def beta_knife(symbol, bars, leader, long):
    """ "Chart corn, execute on the shitcoin": Bitcoin's knife catch, traded on a high-beta symbol."""
    if symbol == LEADER or not leader or len(leader) < 24 or not bars or leader[-1].end != bars[-1].end:
        return False
    ranges = [
        max(c.high - c.low, abs(c.high - p.close), abs(c.low - p.close)) for p, c in zip(leader, leader[1:])
    ]
    if not knife_catch(leader, mean(ranges[-14:]), long):
        return False
    slope = beta(bars, leader)
    last = bars[-1]
    return bool(slope is not None and slope >= MIN_BETA and (last.close > last.open) == long)


def range_bars(bars, size):
    """Bars that close when price has travelled `size` from their open, built from closes."""
    out, start, volume = [], bars[0].close, 0.0
    for i, b in enumerate(bars[1:], 1):
        volume += b.volume
        if abs(b.close - start) >= size:
            out.append((i, 1 if b.close > start else -1, volume))
            start, volume = b.close, 0.0
    return out


def range_bar_sides(execution_bars):
    """ "Time is noise": read the last range bars instead of the last candles.

    The range-bar size is twice the average range of the last 100 execution bars. A rule
    fires only when its last range bar completed on the newest execution bar.
    """
    bars = execution_bars[-100:]
    if len(bars) < 60 or not all(hasattr(b, "volume") for b in bars):
        return {}
    size = 2 * mean(b.high - b.low for b in bars)
    if size <= 0:
        return {}
    found = range_bars(bars, size)
    if not found or found[-1][0] != len(bars) - 1:
        return {}
    out, side = {}, found[-1][1]
    three, four = found[-3:], found[-4:]
    if len(three) == 3 and all(b[1] == side for b in three) and three[0][2] < three[1][2] < three[2][2]:
        out["range_bar_momentum"] = side
    if (
        len(four) == 4
        and all(b[1] == side for b in four)
        and four[0][2] > four[1][2] > four[2][2] > four[3][2]
    ):
        out["range_bar_exhaustion"] = -side
    return out


STATS_TTL_MS = 300_000


def hour_stats(trades, now):
    """(large-trade threshold, average one-minute range) from the hour before the last minute."""
    notionals, minutes = [], {}
    for t in reversed(trades):
        if t.event_ms < now - 3_660_000:
            break
        if t.event_ms >= now - 60_000:
            continue
        price = float(t.price)
        notionals.append(price * float(t.size))
        low, high = minutes.get(t.event_ms // 60_000, (price, price))
        minutes[t.event_ms // 60_000] = (min(low, price), max(high, price))
    if len(notionals) < 500 or len(minutes) < 30:
        return None
    notionals.sort()
    return notionals[int(0.99 * (len(notionals) - 1))], mean(high - low for low, high in minutes.values())


def tape_sides(trades, now, coverage_start, memo=None):
    """ "Trade size gives timing": the large trades of the last 60 seconds.

    A large trade is at or above the 99th percentile of this tape's notional over the hour
    before. At least 8 of them with 80% of their notional on one side is one-sided flow.
    If price moved at least one average one-minute range with it, that is conviction; if it
    moved no more than a quarter of one, the flow was absorbed and the trade is against it.

    Reading an hour of tape is the expensive part, so with a `memo` dict the hour's two
    numbers are reused for five minutes and only the last minute is read each time.
    """
    if not coverage_start or coverage_start > now - 3_600_000:
        return {}
    window = []
    for t in reversed(trades):
        if t.event_ms < now - 60_000:
            break
        window.append(t)
    if len(window) < 8:
        return {}
    stats = (
        memo.get("stats")
        if memo is not None and 0 <= now - memo.get("at", -STATS_TTL_MS) < STATS_TTL_MS
        else None
    )
    if stats is None:
        stats = hour_stats(trades, now)
        if memo is not None:
            memo.update(at=now, stats=stats or ())
    if not stats:
        return {}
    threshold, usual = stats
    large = [t for t in window if float(t.price * t.size) >= threshold]
    buys = sum(float(t.price * t.size) for t in large if t.side == "Buy")
    total = sum(float(t.price * t.size) for t in large)
    if len(large) < 8 or total <= 0 or usual <= 0:
        return {}
    side = 1 if buys >= 0.8 * total else -1 if total - buys >= 0.8 * total else 0
    if not side:
        return {}
    move = side * float(window[0].price - window[-1].price)  # window is newest first
    if move >= usual:
        return {"size_conviction": side}
    if move <= 0.25 * usual:
        return {"size_absorption": -side}
    return {}


def single_print_gap(profile_bars, price, asof):
    """ "You see gap, you fill gap": yesterday's single-print zone nearest to price.

    Yesterday (UTC) is cut into 30-minute brackets and 0.1% price bins. An interior stretch
    at least 0.4% tall that only one bracket visited is a single-print zone. If price is
    outside it and 0.3% to 3% from its far edge, the trade is toward that far edge.
    Returns (side, far_edge) or None. Needs the whole of yesterday in `profile_bars`.
    """
    day = asof // DAY * DAY
    bars = [b for b in profile_bars or () if day - DAY <= b.start and b.end <= day]
    if not bars or sum(b.interval for b in bars) < DAY or price <= 0:
        return None
    step = bars[0].open * 0.001
    visits = {}
    for b in bars:
        bracket = (b.start - (day - DAY)) // 1_800_000
        for level in range(int(b.low // step), int(b.high // step) + 1):
            visits.setdefault(level, set()).add(bracket)
    levels = sorted(visits)
    zones, run = [], []
    for level in levels[1:-1]:  # The day's extremes are not interior.
        if len(visits[level]) == 1 and (not run or level == run[-1] + 1):
            run.append(level)
            continue
        if len(run) >= 4:
            zones.append((run[0] * step, (run[-1] + 1) * step))
        run = [level] if len(visits[level]) == 1 else []
    if len(run) >= 4:
        zones.append((run[0] * step, (run[-1] + 1) * step))
    best = None
    for low, high in zones:
        if low <= price <= high:
            continue
        side, edge = (1, high) if price < low else (-1, low)
        distance = abs(edge - price) / price
        if 0.003 <= distance <= 0.03 and (best is None or distance < best[0]):
            best = (distance, side, edge)
    return best[1:] if best else None


def observe(symbol, setup_bars, execution_bars, atr, asof, leader_bars=None, tape=None, profile_bars=None):
    """Every Insilico rule for one symbol at one moment: {family: (side, detail)}."""
    out = {}
    for long, side in ((True, 1), (False, -1)):
        if knife_catch(setup_bars, atr, long):
            out["knife_catch"] = (side, {})
        if beta_knife(symbol, setup_bars, leader_bars, long):
            out["beta_knife"] = (side, {"leader": LEADER, "beta": round(beta(setup_bars, leader_bars), 3)})
    for family, side in range_bar_sides(execution_bars).items():
        out[family] = (side, {})
    for family, side in (tape or {}).items():
        out[family] = (side, {})
    gap = single_print_gap(profile_bars, execution_bars[-1].close, asof) if profile_bars else None
    if gap:
        out["gap_fill"] = (gap[0], {"far_edge": gap[1]})
    return out
