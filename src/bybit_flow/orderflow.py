"""Executed-trade footprint and visible-book support. No inferred hidden orders."""

from bisect import bisect_left
from collections import defaultdict, deque
from decimal import ROUND_FLOOR, Decimal
from statistics import median

from .models import Trade
from .ofi import l1_event, update_bucket

D = Decimal
# The dashboard exposes only the latest ten minutes of five-second frames.
LIQUIDITY_FRAME_LIMIT = 120


class BookGap(ValueError):
    pass


class Book:
    def __init__(self):
        self.reset()

    def reset(self):
        self.bids, self.asks = {}, {}
        self.valid = False
        self.update = self.seq = self.event_ms = self.receipt_ms = 0
        self.changes = deque(maxlen=5000)
        self.pressure_samples = deque(maxlen=120)
        self.ofi_epoch = getattr(self, "ofi_epoch", 0) + 1
        self.ofi_buckets = deque(maxlen=120)
        self.event_ofi_epoch = getattr(self, "event_ofi_epoch", 0) + 1
        self.event_ofi_start_ms = self.event_ofi_last_ms = 0

    def apply(self, message, receipt_ms):
        d = message["data"]
        snapshot = message["type"] == "snapshot" or int(d["u"]) == 1
        if snapshot:
            self.reset()
        elif not self.valid:
            raise BookGap("Delta before snapshot")
        elif int(d["u"]) <= self.update or int(d["seq"]) < self.seq:
            self.reset()
            raise BookGap("Non-monotonic book update; resubscribe")
        bid = max(self.bids) if self.valid else None
        ask = min(self.asks) if self.valid else None
        before_bid = (bid, self.bids[bid]) if bid is not None else None
        before_ask = (ask, self.asks[ask]) if ask is not None else None
        changed = []
        # u/seq are NOT documented as consecutive; a jump alone cannot prove loss.
        for side, levels in (("bid", d["b"]), ("ask", d["a"])):
            book = self.bids if side == "bid" else self.asks
            for p, q in levels:
                p, q = D(p), D(q)
                if p <= 0 or q < 0:
                    self.reset()
                    raise BookGap("Invalid book price/quantity")
                old = book.get(p, D(0))
                if q == 0:
                    book.pop(p, None)
                else:
                    book[p] = q
                if not snapshot:
                    self.changes.append((receipt_ms, side, p, q - old))
                    changed.append((side, p, q - old))
        self.update, self.seq = int(d["u"]), int(d["seq"])
        self.event_ms, self.receipt_ms = int(message.get("cts", message["ts"])), receipt_ms
        bid = max(self.bids) if self.bids else None
        ask = min(self.asks) if self.asks else None
        self.valid = bid is not None and ask is not None and bid < ask
        if not self.valid:
            self.reset()
            raise BookGap("Empty or crossed book")
        if not snapshot and before_bid and before_ask:
            after_bid, after_ask = (bid, self.bids[bid]), (ask, self.asks[ask])
            old_mid = float((before_bid[0] + before_ask[0]) / 2)
            new_mid = float((bid + ask) / 2)
            old_micro = float(
                (before_ask[0] * before_bid[1] + before_bid[0] * before_ask[1])
                / (before_bid[1] + before_ask[1])
            )
            new_micro = float(
                (ask * self.bids[bid] + bid * self.asks[ask]) / (self.bids[bid] + self.asks[ask])
            )
            update_bucket(
                self,
                receipt_ms,
                l1_event(before_bid, before_ask, after_bid, after_ask),
                old_mid,
                new_mid,
                old_micro,
                new_micro,
                changed,
            )
        if not self.pressure_samples or receipt_ms - self.pressure_samples[-1][0] >= 1000:
            pressure = float((self.bids[bid] - self.asks[ask]) / (self.bids[bid] + self.asks[ask]))
            self.pressure_samples.append((receipt_ms, pressure))

    def fresh(self, now, max_age=5000):
        return (
            self.valid and 0 <= now - self.receipt_ms <= max_age and -2000 <= now - self.event_ms <= max_age
        )

    def impact(self, side, notional):
        levels = sorted(self.asks.items()) if side == "LONG" else sorted(self.bids.items(), reverse=True)
        remaining, qty, spent = D(str(notional)), D(0), D(0)
        for price, size in levels:
            take = min(size, remaining / price)
            qty += take
            spent += take * price
            remaining -= take * price
            if remaining <= D("0.000001"):
                break
        if not qty or remaining > D("0.000001"):
            return None
        mid = (max(self.bids) + min(self.asks)) / 2
        return dict(
            vwap=float(spent / qty),
            impact_bps=float(abs(spent / qty - mid) / mid * 10000),
            quantity=float(qty),
        )

    def features(self, now):
        if not self.valid:
            return {"available": False}
        bid, ask = max(self.bids), min(self.asks)
        mid = (bid + ask) / 2
        # Each level and each change is multiplied once and added to every sum it belongs
        # to, in the original order, so the results are the ones the separate passes gave.
        bands = [(str(bps), mid * (1 - D(bps) / 10000), mid * (1 + D(bps) / 10000)) for bps in (5, 10, 25)]
        within = {key: {"bid": 0, "ask": 0} for key, _, _ in bands}
        concentration = {}
        for side, levels in (("bid", self.bids), ("ask", self.asks)):
            notionals = []
            for p, q in levels.items():
                notional = p * q
                notionals.append(float(notional))
                for key, bid_min, ask_max in bands:
                    if p >= bid_min if side == "bid" else p <= ask_max:
                        within[key][side] += notional
            concentration[side] = max(notionals) / sum(notionals) if notionals else None
        depth = {}
        for key, _, _ in bands:
            b, a = within[key]["bid"], within[key]["ask"]
            depth[key] = dict(bid=float(b), ask=float(a), imbalance=float((b - a) / (b + a)) if b + a else 0)
        added, removed, signed = {"bid": 0, "ask": 0}, {"bid": 0, "ask": 0}, []
        for at, s, p, q in self.changes:
            if not now - 60_000 <= at <= now:
                continue
            notional = p * q
            if s in added:
                if q > 0:
                    added[s] += notional
                elif q < 0:
                    removed[s] += notional
            signed.append((1 if s == "bid" else -1) * float(notional))
        replenish = {side: float(added[side]) for side in ("bid", "ask")}
        # Depletion combines fills and cancellations; it is not cancellation volume.
        depletion = {side: float(-removed[side]) for side in ("bid", "ask")}
        return dict(
            available=True,
            event_ms=self.event_ms,
            receipt_ms=self.receipt_ms,
            spread_bps=float((ask - bid) / mid * 10000),
            mid=float(mid),
            obi_touch=float((self.bids[bid] - self.asks[ask]) / (self.bids[bid] + self.asks[ask])),
            obi_5bps=depth["5"]["imbalance"],
            obi_10bps=depth["10"]["imbalance"],
            obi_25bps=depth["25"]["imbalance"],
            obi_persistence=(
                sum(v for t, v in self.pressure_samples if now - 60_000 <= t <= now)
                / max(1, sum(now - 60_000 <= t <= now for t, v in self.pressure_samples))
            ),
            obi_samples=sum(now - 60_000 <= t <= now for t, v in self.pressure_samples),
            microprice_minus_mid=float(
                (ask * self.bids[bid] + bid * self.asks[ask]) / (self.bids[bid] + self.asks[ask]) - mid
            ),
            depth=depth,
            depth_concentration=concentration,
            book_slope_notional_per_bps={
                side: (depth["25"][side] - depth["5"][side]) / 20 for side in ("bid", "ask")
            },
            microprice=float(
                (ask * self.bids[bid] + bid * self.asks[ask]) / (self.bids[bid] + self.asks[ask])
            ),
            replenishment_60s=replenish,
            depletion_60s=depletion,
            visible_flow_imbalance=sum(signed),  # sum() keeps its compensated float addition
            bids=[[str(p), str(q)] for p, q in sorted(self.bids.items(), reverse=True)[:50]],
            asks=[[str(p), str(q)] for p, q in sorted(self.asks.items())[:50]],
        )


def value_area(levels, fraction=0.70):
    """Contiguous expansion from PoC, larger adjacent volume first, lower price wins ties."""
    if not 0 < fraction <= 1:
        raise ValueError("Invalid value area fraction")
    if not levels:
        return {"poc": None, "val": None, "vah": None}
    prices = sorted(levels)
    poc = max(range(len(prices)), key=lambda i: (levels[prices[i]], -prices[i]))
    lo = hi = poc
    covered, target = levels[prices[poc]], sum(levels.values()) * fraction
    while covered < target and (lo > 0 or hi < len(prices) - 1):
        lv = levels[prices[lo - 1]] if lo else -1
        hv = levels[prices[hi + 1]] if hi < len(prices) - 1 else -1
        if lv >= hv:
            lo -= 1
            covered += levels[prices[lo]]
        else:
            hi += 1
            covered += levels[prices[hi]]
    return dict(poc=float(prices[poc]), val=float(prices[lo]), vah=float(prices[hi]))


def footprint(trades, tick, atr, book=None):
    if not trades:
        return {"available": False}
    bucket = max(tick, (D(str(atr)) / 100 / tick).to_integral_value(rounding=ROUND_FLOOR) * tick)
    levels = defaultdict(lambda: [0.0, 0.0])
    buy = sell = buy_n = sell_n = 0.0
    cvd, cvd_path = 0.0, []
    trades = sorted(trades, key=lambda t: t.event_ms)
    for t in trades:
        p = (t.price / bucket).to_integral_value(rounding=ROUND_FLOOR) * bucket
        size, notional = float(t.size), float(t.size * t.price)
        levels[p][0 if t.side == "Buy" else 1] += size
        sign = 1 if t.side == "Buy" else -1
        if sign == 1:
            buy += size
            buy_n += notional
        else:
            sell += size
            sell_n += notional
        cvd += sign * size
        cvd_path.append([t.event_ms, cvd])
    typical = median(sum(v) for v in levels.values())
    floor = max(typical * 0.1, 1e-12)
    # Explicit liquidity-dependent denominator floor and volatility-dependent ratio.
    ratio = min(6.0, max(3.0, 3 + atr / float(trades[-1].price) * 100))
    buy_stack = sell_stack = max_buy = max_sell = 0
    previous = None
    imbalances = []
    for p in sorted(levels):
        if previous is None or p - previous != bucket:
            buy_stack = sell_stack = 0
        b, s = levels[p]
        below = levels.get(p - bucket, [0.0, 0.0])[1]
        above = levels.get(p + bucket, [0.0, 0.0])[0]
        ib = below >= floor and b >= ratio * below
        iss = above >= floor and s >= ratio * above
        buy_stack = buy_stack + 1 if ib else 0
        sell_stack = sell_stack + 1 if iss else 0
        max_buy, max_sell = max(max_buy, buy_stack), max(max_sell, sell_stack)
        if ib or iss:
            imbalances.append(dict(price=float(p), buy=ib, sell=iss))
        previous = p
    first, last = trades[0], trades[-1]
    displacement = float(last.price - first.price)
    delta_pct = 100 * (buy - sell) / (buy + sell)
    # Local price-level additions must overlap aggressive opposite-side trades.
    defended = {"LONG": 0.0, "SHORT": 0.0}
    if book and book.valid:
        receipt_index = defaultdict(list)
        for t in trades:
            receipt_index[(t.side, int(t.price / bucket))].append((t.receipt_ms, t.price))
        for key in receipt_index:
            receipt_index[key].sort()
        for ts, side, p, q in book.changes:
            if q <= 0:
                continue
            matched = False
            for price_bucket in range(int(p / bucket) - 1, int(p / bucket) + 2):
                series = receipt_index.get(("Sell" if side == "bid" else "Buy", price_bucket), [])
                index = bisect_left(series, (ts - 2000, D(0)))
                while index < len(series) and series[index][0] <= ts:
                    if abs(series[index][1] - p) <= bucket:
                        matched = True
                        break
                    index += 1
            if matched:
                defended["LONG" if side == "bid" else "SHORT"] += float(q * p)
    absorption_long = (
        sell_n > 2 * buy_n and abs(displacement) < 0.15 * atr and defended["LONG"] > 0.1 * sell_n
    )
    absorption_short = (
        buy_n > 2 * sell_n and abs(displacement) < 0.15 * atr and defended["SHORT"] > 0.1 * buy_n
    )
    total = {p: sum(v) for p, v in levels.items()}
    profile = value_area(total)
    vwap = (buy_n + sell_n) / (buy + sell)
    high, low = max(t.price for t in trades), min(t.price for t in trades)
    trapped_buyers = (
        delta_pct >= 20
        and float(high - first.price) >= 0.3 * atr
        and float(last.price) < min(float(first.price), vwap)
    )
    trapped_sellers = (
        delta_pct <= -20
        and float(first.price - low) >= 0.3 * atr
        and float(last.price) > max(float(first.price), vwap)
    )
    return dict(
        available=True,
        buy_base=buy,
        sell_base=sell,
        buy_notional=buy_n,
        sell_notional=sell_n,
        delta_base=buy - sell,
        delta_notional=buy_n - sell_n,
        delta_pct=delta_pct,
        delta_denominator="100 × (buy_base − sell_base) / (buy_base + sell_base)",
        cvd=cvd,
        cvd_scope="this complete execution window",
        cvd_path=cvd_path[:: max(1, len(cvd_path) // 200)],
        vwap=vwap,
        average_trade_size=(buy + sell) / len(trades),
        large_trade_count=sum(float(t.size) >= 5 * ((buy + sell) / len(trades)) for t in trades),
        large_trade_definition="at least 5 times this window mean reported execution size; not whale identity",
        potential_trapped_buyers=trapped_buyers,
        potential_trapped_sellers=trapped_sellers,
        trapped_definition="delta >=20% in excursion direction; >=0.3 ATR excursion then close through start and VWAP against aggression; inventory unknown",
        unfinished_auction_high=all(v >= floor for v in levels[max(levels)]),
        unfinished_auction_low=all(v >= floor for v in levels[min(levels)]),
        hvn=[float(p) for p, volume in total.items() if volume >= 1.5 * typical],
        lvn=[float(p) for p, volume in total.items() if 0 < volume <= 0.5 * typical],
        bucket=str(bucket),
        **profile,
        profile=[dict(price=float(p), buy=v[0], sell=v[1]) for p, v in sorted(levels.items())],
        imbalances=imbalances,
        imbalance_ratio=ratio,
        denominator_floor=floor,
        stacked_buy=max_buy,
        stacked_sell=max_sell,
        defended_notional=defended,
        absorption_long=absorption_long,
        absorption_short=absorption_short,
        initiative_long=delta_pct >= 20 and displacement > 0.15 * atr,
        initiative_short=delta_pct <= -20 and displacement < -0.15 * atr,
        delta_divergence=displacement * (buy - sell) < 0,
        trades=len(trades),
        duration_ms=last.event_ms - first.event_ms,
        trades_per_second=len(trades) / max(1, (last.event_ms - first.event_ms) / 1000),
    )


class Tape:
    def __init__(self, max_trades=200_000, *, source=None, symbol=None):
        self.trades = deque(maxlen=max_trades)
        self.ids = {}
        self.coverage_start = 0
        self.last_event = self.last_receipt = 0
        self.source, self.symbol = source, symbol
        self.event_features = None
        if source and symbol:
            from .event_features import EventFeatures

            self.event_features = EventFeatures(source, symbol)

    def reset(self, at_ms):
        self.trades.clear()
        self.ids.clear()
        self.coverage_start = at_ms
        self.last_event = self.last_receipt = 0
        if self.event_features:
            from .event_features import EventFeatures

            self.event_features = EventFeatures(self.source, self.symbol)

    def add(self, t: Trade):
        if not t.price.is_finite() or not t.size.is_finite() or t.price <= 0 or t.size <= 0:
            raise BookGap("Invalid trade price/quantity; continuity unknown")
        if self.event_features and (t.symbol != self.symbol or t.exchange != self.source):
            raise ValueError("Event features require a chronological, symbol-specific tape")
        if t.trade_id in self.ids:
            return False
        if t.event_ms < self.last_event:
            self.reset(t.receipt_ms)
            raise BookGap("Out-of-order trade: continuity unknown")
        if len(self.trades) == self.trades.maxlen:
            self.coverage_start = max(self.coverage_start, self.trades[0].event_ms + 1)
        self.ids[t.trade_id] = None
        if len(self.ids) > self.trades.maxlen:
            # The deque already owns the exact FIFO order.
            self.ids.pop(self.trades[0].trade_id)
        self.trades.append(t)
        if self.event_features:
            self.event_features.add(t)
        self.last_event, self.last_receipt = t.event_ms, t.receipt_ms
        return True

    def window(self, start, end):
        return [t for t in self.trades if start <= t.event_ms < end]
