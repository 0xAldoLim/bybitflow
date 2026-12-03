"""The single-pass book features give exactly the numbers the separate passes gave."""

import random
from decimal import Decimal as D

from bybit_flow.ofi import update_bucket
from bybit_flow.orderflow import Book


def random_book(rng, levels=120):
    book = Book()
    mid = D(rng.choice(["100", "0.004321", "61234.5"]))
    tick = mid / D(20000)
    book.bids = {mid - tick * D(i + 1): D(str(round(rng.uniform(0.01, 50), 3))) for i in range(levels)}
    book.asks = {mid + tick * D(i + 1): D(str(round(rng.uniform(0.01, 50), 3))) for i in range(levels)}
    book.valid, book.event_ms, book.receipt_ms = True, 1_000_000, 1_000_000
    for i in range(rng.randrange(0, 400)):
        side = rng.choice(["bid", "ask"])
        price = rng.choice(list(book.bids if side == "bid" else book.asks))
        book.changes.append(
            (1_000_000 - rng.randrange(0, 90_000), side, price, D(str(round(rng.uniform(-5, 5), 3))))
        )
    return book


def reference_frame(book, now):
    """The formulas as they were before the single pass."""
    bid, ask = max(book.bids), min(book.asks)
    mid = (bid + ask) / 2
    depth = {}
    for bps in (5, 10, 25):
        bid_min, ask_max = mid * (1 - D(bps) / 10000), mid * (1 + D(bps) / 10000)
        b = sum(p * q for p, q in book.bids.items() if p >= bid_min)
        a = sum(p * q for p, q in book.asks.items() if p <= ask_max)
        depth[str(bps)] = dict(bid=float(b), ask=float(a), imbalance=float((b - a) / (b + a)) if b + a else 0)
    changes = [c for c in book.changes if now - 60_000 <= c[0] <= now]
    concentration = {}
    for side, levels in (("bid", book.bids), ("ask", book.asks)):
        notionals = [float(p * q) for p, q in levels.items()]
        concentration[side] = max(notionals) / sum(notionals) if notionals else None
    return dict(
        depth=depth,
        depth_concentration=concentration,
        replenishment_60s={
            side: float(sum(p * q for _, s, p, q in changes if s == side and q > 0))
            for side in ("bid", "ask")
        },
        depletion_60s={
            side: float(-sum(p * q for _, s, p, q in changes if s == side and q < 0))
            for side in ("bid", "ask")
        },
        visible_flow_imbalance=sum((1 if s == "bid" else -1) * float(p * q) for _, s, p, q in changes),
    )


def test_liquidity_frame_matches_the_separate_pass_formulas_exactly():
    rng = random.Random(7)
    for _ in range(60):
        book = random_book(rng)
        got, want = book.features(1_000_000), reference_frame(book, 1_000_000)
        for key, value in want.items():
            assert got[key] == value, key
            assert repr(got[key]) == repr(value), key  # Same types and same last digit.


def test_second_bucket_depth_matches_the_three_pass_formula_exactly():
    rng = random.Random(11)
    for _ in range(60):
        book = random_book(rng, levels=rng.choice([1, 5, 120]))
        mid = float((max(book.bids) + min(book.asks)) / 2)
        want = {
            bps: sum(
                float(p * q)
                for levels in (book.bids, book.asks)
                for p, q in levels.items()
                if abs(float(p) / mid - 1) <= bps / 10_000
            )
            for bps in (5, 10, 25)
        }
        update_bucket(book, 2_000_000, 0.0, mid, mid, mid, mid, [])
        row = book.ofi_buckets[-1]
        got = {bps: row[f"depth_{bps}bps_mean"] for bps in (5, 10, 25)}
        assert got == want and repr(got) == repr(want)
