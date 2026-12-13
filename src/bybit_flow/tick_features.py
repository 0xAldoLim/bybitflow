"""Research feature table for liquidations and the order book, one row per minute.

Inputs only. Nothing here is a score, a gate, an alert input or a label: the
table carries no forward return, outcome or trading threshold, and nothing in
the scanner, delivery or ML pipeline reads it. Rule code computes outcomes
separately.

Source. The tick digest (`bybit_flow.tick_digest`) writes `part-*.npz` files
with these keys:

    tr|venue|symbol|t, |p, |q   public trades: event ms, price, signed base quantity (+ = buyer aggressor)
    lq|venue|symbol|t, |v       liquidations: event ms, signed USDT notional (+ = shorts, - = longs liquidated)
    oi|symbol|t, |v             Binance open interest in contracts, as polled
    fr|venue|symbol|t, |v, |mid order-book frames: v = mid, bid/ask notional within 5, 10 and 25 bps
    cv|from, cv|to              newer parts only: int64 ms intervals of continuously digested recording
    cv|gap_ms                   newer parts only: the writer's gap rule, one int64 (reported, never used)
    gp|venue|symbol|t, |from, |to   newer parts only: recorder gap markers (dropped events,
                                disconnects): row time and the receipt-time window lost; symbol
                                `*` marks every symbol of the venue. Earlier parts have `|t` only
    bg|venue|symbol|t           if present: order-book gaps (the venue's book was unreliable)

`load` reads one symbol from every `part-*.npz` file of a directory. The writer
builds a part under a hidden `.part-*.tmp` name that the glob cannot match;
`*.tmp.npz` files left by older writers are ignored too. A part that fails to
open or read is skipped as a whole and counted in `parts_skipped`. The digest
records each part's SHA-256 and size in its `state.json` (`part_sha256`); a part
whose bytes differ is skipped the same way and also counted in
`parts_checksum_mismatch`. A part with no recorded hash (written before the
digest recorded them) is read as before and counted in `parts_unverified`. Rows that
repeat across parts whose time ranges overlap are kept once (a row repeated
inside one part is a genuine repeat and is kept). Arrays are sorted by event time.

Recording coverage. A part with `cv|from` and `cv|to` states where recording was
continuous. The arrays must be one-dimensional integers of equal length, sorted,
with `from <= to` and no overlap; a part whose arrays break any of that is not
trusted, its coverage is ignored and it is counted in `coverage_malformed`.
Valid intervals of every part are merged and sorted. Two intervals join only when
the next starts exactly at the previous end or 1 ms after it (`next from <=
previous to + 1`, the most the writer leaves between contiguous parts); a gap of
2 ms or more is a hole of that size. The writer leaves at least 2 ms after an
unreadable or skipped segment, so such a segment's 15 s stays a hole. Intervals
are never extended. `cv|gap_ms` is exposed (`coverage_gap_ms`, `ticks status`)
but never used to bridge. Coverage is known from the start of the earliest interval onwards: a minute
starting at or after that time has `coverage_known` True. Before that (parts
written before the keys existed) it is unknown. After it, a minute that no
interval covers is never emitted, including minutes whose data comes from a part
without the keys or with malformed keys: unproven recording is not trusted.

Coverage is in receipt time while minutes are binned by event time, and the
recorder accepts receipts from 1 s before to 10 s after the event. So a minute is
covered only if one interval starts at least `COVERAGE_LEAD_MS` (1 s) before the
minute start and ends at least `COVERAGE_LAG_MS` (10 s) after the minute end. The
edge minute of an interval, which may be missing late-received events, is dropped.

Gap markers. The recorder writes explicit gap markers (dropped events, venue
disconnects), stored per venue under the symbol and under `*` for every symbol.
A marker is written when a loss is noticed or begins, so its row time does not
bound the loss: data may have stopped before it, and the loss may continue after it
until the stream is subscribed again. Each marker is therefore a window. When the
recorder states the loss window, `|from` to `|to` is that window. Otherwise the
writer stores the silence before the row time plus a resume tail after it,
[t - 35 s, t + 120 s] (`STREAM_SILENCE_MS`, `RESUME_MS`). The 120 s is chosen
because more than 120 s without Binance trades already breaks a run, so any longer
loss is caught by that rule and any shorter one falls inside the tail. Parts whose
markers have no windows (`|t` only, older parts) get the same fallback window
(`MARKER_SILENCE_MS`, `MARKER_RESUME_MS`), which is wider than a stated window
would be. The window is in receipt
time, so it affects every minute whose span `[start, end]` meets [from - 10 s,
to + 1 s] (`GAP_EVENT_BEFORE_MS`, `GAP_EVENT_AFTER_MS`); a long window affects
every minute it spans. Binance is the price venue: every minute a Binance marker
for the symbol or `*` affects is not emitted and breaks the run, whether or not
coverage is known, and a run after it starts after the widened window. A Bybit
or OKX marker counts in `gaps_bybit` / `gaps_okx` in each minute it affects. In
those minutes the venue did not report: its own columns (the `bybit_` book and
absorption columns, Bybit liquidations) and the all-venue columns it feeds
(`delta_notional_all`, `cum_delta_all` from then to the end of the run, the
combined `liq_` columns and their windows) are NaN. Order-book gaps
(`bg|venue|symbol|t`, when present) stand for [t - 35 s, t], widened the same
way: they blank that venue's book and absorption columns, count in
`book_gaps_<venue>`, and never remove a row. A marker group whose arrays are
malformed (not 1-D integers, lengths that differ, `t` unsorted in a `|t`-only
group or `from` unsorted in a windowed one (the writer sorts windows by `from`),
`from > to`, or only one of `from`/`to`) fails closed: the whole span of its part (the part's
coverage hull and the segment stamps in its name; all time if neither is known)
becomes one window for that venue. It is counted in `gap_markers_malformed` and
reported by `ticks status`.

Coverage and gap markers are recorder metadata, written by the digest after the
fact, so they are known in hindsight and are used as loaded, not truncated at a
minute end. They only remove rows (and so start runs) or blank a venue's values;
they never change a value, and every value still depends only on market events
at or before the minute end.

Rows and continuity. Continuity is defined on Binance trades, the price venue:
a trade run is a stretch of Binance trades with no gap over 120 s, and a new
run starts at the first trade after such a gap. A minute is labelled by its end
`t_end_ms` (UTC, minute aligned) and covers events with `t_end_ms - 60000 <= t <
t_end_ms`. A trade run emits every minute that starts at or after its first
trade and ends no later than 120 s after the latest Binance trade before the
minute end: minutes that, at their end, were inside continuous recording as far
as the trades could tell. Where coverage is known, a minute is also required to
lie, with the margins above, inside one coalesced coverage interval; a minute
that does not is dropped, as is a minute a Binance gap marker affects. A row's
`run` changes whenever its trade run changes or the previous minute has no row,
so a dropped minute breaks the run exactly like a trade gap. Minutes in a gap
have no row; nothing is interpolated across a gap. A run starts at the latest of
its trade run's first trade, the start of the coverage interval holding its
first row (where coverage is known), and just after the last widened Binance
gap-marker window.

No lookahead. Every value at a row uses only events with time <= `t_end_ms`.
Rolling windows count rows of the same run: a window of w minutes is NaN until
the row is at least w - 1 minutes into the run, so it never reaches across a
run boundary or before the run start. The 24-hour liquidation baseline is the
only statistic that spans runs: it uses earlier rows of the table (recorded
minutes only) whose end lies within the 24 hours before the current minute end.

Liquidation coverage. The digest stores liquidation prints, not feed status, so
a minute with no print cannot by itself be told from a feed that was down. The
rule used here: a venue's liquidation feed is "seen" at a minute end when that
venue printed a liquidation for any symbol in the digest within the previous
60 minutes and not before the current run's start. Only then is a minute
without prints a zero. Otherwise the venue's liquidation values are NaN and
`liq_feed_<venue>` is False. This is a proxy: a feed that stops is still counted
as seen for up to 60 minutes, and a quiet hour across every symbol reads as
unknown. `liq_feed_age_ms_<venue>` makes that tail visible: it is the age at the
minute end of the venue's last print for any symbol. A consumer that needs a
"zero" to mean zero should also require a small feed age, not only the boolean.
Liquidations are taken from Binance and Bybit only. The combined `liq_` columns
are NaN whenever either venue's feed is unknown at that minute.

Memory. Building BTCUSDT over about two weeks of digest (some 12 million trades
over three venues) peaks at about 500 MB. The command is meant to run on a
workstation against a copy of the digest, not inside the 512 MB maintenance
container.

Columns (float64 with NaN for unknown unless noted):

Time and price (Binance trades)
    t_end_ms            int64, minute end in UTC ms
    run                 int64, index of the run of consecutive rows (see Rows and continuity)
    minutes_into_run    int64, 0 for the run's first emitted minute
    coverage_known      bool, True where recording coverage is known and the coverage rule applied
    open, high, low     first, highest and lowest Binance trade price in the minute; NaN without trades
    close               last Binance trade price before the minute end, carried within the run;
                        NaN when that trade is older than the run start
    trades              int64, Binance trades in the minute
    volume, notional    Binance base quantity and USDT notional traded in the minute
Trade flow (context)
    delta_notional      Binance signed notional (buyer-aggressor minus seller-aggressor)
    delta_notional_all  the same over Binance, Bybit and OKX trades
    cum_delta, cum_delta_all   cumulative sums of the two within the run
    trades_bybit, trades_okx   int64, trades of the other venues in the minute (coverage)
    gaps_bybit, gaps_okx       int64, recorder gap-marker windows of the venue (symbol or `*`)
                               that affect the minute
    book_gaps_binance, book_gaps_bybit   int64, order-book gap windows of the venue that affect the
                               minute (0 when the digest has no `bg|` keys)
Liquidations, all venues (`liq_`) and Binance alone (`binance_liq_`)
    *_long_notional, *_short_notional   USDT liquidated on each side in the minute (positive)
    *_count             liquidation prints in the minute
    *_long_5m, *_short_5m, *_long_15m, *_short_15m, *_long_60m, *_short_60m   trailing sums
    *_net_5m            short_5m - long_5m
    *_one_sided_5m      max(long_5m, short_5m) / (long_5m + short_5m); NaN when both are 0
    *_intensity_5m      5-minute total over the mean 5-minute total of earlier rows in the past
                        24 hours; NaN with fewer than 360 such values or a zero mean
    *_minutes_since_burst   minutes since the last minute of this run whose total was at least
                        5 times the mean per-minute total of earlier rows in the past 24 hours
                        (at least 360 values); NaN before the first such minute of the run
    liq_feed_binance, liq_feed_bybit   bool, the coverage rule above
    liq_feed_age_ms_binance, liq_feed_age_ms_bybit   minute end minus the venue's last liquidation
                        print for any symbol at or before it; NaN when there is none
    price_change_prev_5m_bps   close over the close 5 minutes earlier, minus one, in bps: the PAST
                        move over the minutes the 5-minute liquidation sums cover, not a forward return
Order book, Binance frames (`book_`, `absorb_`) and Bybit frames (`bybit_book_`, `bybit_absorb_`)
    *_mid, *_bid_5, *_ask_5, *_bid_10, *_ask_10, *_bid_25, *_ask_25   last frame at or before the
                        minute end; notional resting within 5, 10 and 25 bps of mid
    *_age_ms            minute end minus that frame's time; NaN when no frame exists. A frame older
                        than 90 s makes every other book column NaN: a stale book is not a book
    *_imbalance_5, _10, _25   (bid - ask) / (bid + ask)
    *_depth_10_rel_60m  (bid_10 + ask_10) over its median across the last 60 rows of the run
                        (including this one); NaN until 60 rows and with fewer than 30 fresh values
    *_bid_10_change_1m, _5m, *_ask_10_change_1m, _5m   change over 1 and 5 minutes as a fraction
                        of the earlier value (pull or refill)
    *_frames            int64, frames received in the minute
    absorb_bid_1m       aggressive sell notional on the same venue in the minute over the bid notional
                        within 10 bps at the minute start (a fresh frame at or before the start);
                        NaN without that frame or without trades on the venue in the minute
    absorb_ask_1m       aggressive buy notional over the ask notional, mirrored
Open interest (Binance)
    oi                  last poll at or before the minute end; NaN if older than 5 minutes
    oi_age_ms           age of that poll (NaN when none exists)
    oi_change_5m_pct, oi_change_15m_pct   percent change from the row 5 or 15 minutes earlier in the
                        run; NaN unless both values are fresh
"""

import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

VERSION = "tick_features/6"
HEX64 = re.compile(r"[0-9a-fA-F]{64}")  # a SHA-256 as hexdigest() writes it
MINUTE_MS = 60_000
RUN_GAP_MS = 120_000
BOOK_STALE_MS = 90_000
OI_STALE_MS = 300_000
LIQ_FEED_MS = 3_600_000
BASELINE_MS = 86_400_000
BASELINE_MIN_VALUES = 360
BURST_MULTIPLE = 5.0
DEPTH_MEDIAN_ROWS = 60
DEPTH_MEDIAN_MIN = 30
TRADE_VENUES = ("binance", "bybit", "okx")
LIQ_VENUES = ("binance", "bybit")
BOOK_VENUES = ("binance", "bybit")
BANDS = ("5", "10", "25")
# Coverage is in receipt time and the recorder accepts receipts from 1 s before to 10 s after the
# event time, while minutes are binned by event time. A minute is covered only with this margin.
COVERAGE_LEAD_MS = 1_000  # the interval must start at least this long before the minute start
COVERAGE_LAG_MS = 10_000  # and end at least this long after the minute end
# A gap marker's window is in receipt time; the events it lost happened up to 10 s before and 1 s after.
# The 1 s is kept: it is not redundant for windows the recorder states, which end at the last loss.
GAP_EVENT_BEFORE_MS = COVERAGE_LAG_MS
GAP_EVENT_AFTER_MS = COVERAGE_LEAD_MS
# Mirror `bybit_flow.tick_digest`'s STREAM_SILENCE_MS and RESUME_MS (that module imports pyarrow, so
# they are not imported here; a test asserts they are equal). A marker stored without a window
# (older parts) stands for the silence before its row time plus the resume tail after it.
MARKER_SILENCE_MS = 35_000
MARKER_RESUME_MS = 120_000
MARKER_FALLBACK = (MARKER_SILENCE_MS, MARKER_RESUME_MS)
BOOK_GAP_FALLBACK = (MARKER_SILENCE_MS, 0)  # an order-book gap (`bg|...|t`) is [t - 35 s, t]
# A part named part-<first stamp>-<last stamp> holds segments flushed at those times; the first one
# began up to this long before its stamp. Used only to block a part whose marker arrays are malformed.
PART_NAME_LEAD_MS = 60_000


def part_files(directory):
    """Finished part files. `*.tmp.npz` files are partial parts of older writers."""
    return sorted(p for p in Path(directory).glob("part-*.npz") if not p.name.endswith(".tmp.npz"))


HASH_CHUNK = 1 << 20  # bytes read and hashed at a time


class PartChecksumMismatch(ValueError):
    """A part's bytes differ from the SHA-256 and size the digest recorded for it."""


def _usable_hash(entry):
    """A recorded {sha256, bytes} entry, or None when it is not usable (the part is then unverified)."""
    if not isinstance(entry, dict):
        return None
    sha, size = entry.get("sha256"), entry.get("bytes")
    if not isinstance(sha, str) or not HEX64.fullmatch(sha) or type(size) is not int or size < 0:
        return None
    return sha.lower(), size


def recorded_part_hashes(directory):
    """{part name: (sha256, bytes)} from the digest's `state.json`; empty when it has none or
    cannot be read. A part without a usable entry is unverified, never corrupt."""
    try:
        with open(Path(directory) / "state.json") as f:
            recorded = json.load(f).get("part_sha256")
    except (OSError, ValueError, AttributeError):
        return {}
    if not isinstance(recorded, dict):
        return {}
    usable = {name: _usable_hash(entry) for name, entry in recorded.items()}
    return {name: value for name, value in usable.items() if value is not None}


def part_matches(path, expected):
    """Whether the file's size and SHA-256 (read once in bounded chunks) equal `expected`.

    An OSError is raised: it may be transient and says nothing about the bytes."""
    sha, size = expected
    if os.stat(path).st_size != size:
        return False
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(HASH_CHUNK), b""):
            digest.update(block)
    return digest.hexdigest() == sha


class PartVerifier:
    """Checks each part against its recorded hash, once per part for one reading of a directory.

    `check` returns True (verified) or False (no recorded hash: unverified) and raises
    PartChecksumMismatch for a mismatch, so a caller that skips unreadable parts skips it too."""

    def __init__(self, directory, recorded=None):
        self.recorded = recorded_part_hashes(directory) if recorded is None else recorded
        self.verdicts = {}
        self.mismatched, self.unverified, self.verified = set(), set(), set()

    def check(self, path):
        name = Path(path).name
        expected = self.recorded.get(name)
        if expected is None:
            self.unverified.add(name)
            return False
        if name not in self.verdicts:
            self.verdicts[name] = part_matches(path, expected)
        if not self.verdicts[name]:
            self.mismatched.add(name)
            raise PartChecksumMismatch(name)
        self.verified.add(name)
        return True


def _coverage_select(keys):
    """Read `cv|from`/`cv|to` when either is present; a missing half is malformed, not unreadable.

    `cv|gap_ms`, the writer's stated gap rule, is read for reporting only."""
    present = tuple(f for f in ("from", "to") if f"cv|{f}" in keys)
    out = {"cv": ("cv", present)} if present else {}
    if "cv|gap_ms" in keys:
        out["cv_gap"] = ("cv", ("gap_ms",))
    return out


def _gap_rules(parts):
    """Distinct gap rules (ms) stated by the parts; values that are not one integer are ignored."""
    rules = set()
    for (x,) in parts:
        if x.ndim == 1 and len(x) == 1 and x.dtype.kind in "iu":
            rules.add(int(x[0]))
    return sorted(rules)


def _valid_intervals(cols):
    """The part's intervals, or None when the arrays break the documented shape."""
    if len(cols) != 2:
        return None
    lo, hi = cols
    if lo.ndim != 1 or hi.ndim != 1 or len(lo) != len(hi):
        return None
    if lo.dtype.kind not in "iu" or hi.dtype.kind not in "iu":
        return None
    lo, hi = lo.astype(np.int64), hi.astype(np.int64)
    if (hi < lo).any() or (lo[1:] < hi[:-1]).any():  # unsorted or overlapping
        return None
    return lo, hi


def coverage_intervals(parts):
    """Coalesced coverage intervals from per-part `[from, to]` arrays, and the count of malformed parts."""
    valid, malformed = [], 0
    for cols in parts:
        got = _valid_intervals(cols)
        if got is None:
            malformed += 1
        else:
            valid.append(got)
    lo = np.concatenate([v[0] for v in valid]) if valid else np.empty(0, np.int64)
    hi = np.concatenate([v[1] for v in valid]) if valid else np.empty(0, np.int64)
    order = np.argsort(lo, kind="stable")
    lo, hi = lo[order], hi[order]
    if len(lo):
        reach = np.maximum.accumulate(hi)
        # Only touching or overlapping intervals merge; a hole of any size between them stays.
        start = np.flatnonzero(np.r_[True, lo[1:] > reach[:-1] + 1])
        lo, hi = lo[start], np.maximum.reduceat(hi, start)
    return lo, hi, malformed


def _covered_ms(lo, hi, a, b):
    """Milliseconds of each [a, b] that the coalesced intervals cover."""
    if not len(lo):
        return np.zeros(len(a))
    before = np.r_[0, np.cumsum(hi - lo)]  # covered length of the intervals before each one

    def upto(x):
        i = np.searchsorted(lo, x, side="right") - 1  # last interval starting at or before x
        j = np.maximum(i, 0)
        return np.where(i >= 0, before[j] + np.minimum(x, hi[j]) - lo[j], 0)

    return upto(np.asarray(b)) - upto(np.asarray(a))


def _collect(directory, select, verifier=None):
    """Read the arrays `select(keys)` names from every part: {name: (prefix, fields)}.

    A part is read whole or not at all, so a part damaged mid-write is a skipped
    part, never half of one. A part failing its recorded hash is skipped the same way
    (`verifier.mismatched` names it)."""
    verifier = verifier or PartVerifier(directory)
    chunks, read, skipped = {}, 0, 0
    for path in part_files(directory):
        try:
            verifier.check(path)
            with np.load(path) as z:
                keys = set(z.files)
                got = {
                    name: [np.asarray(z[f"{prefix}|{f}"]) for f in fields]
                    for name, (prefix, fields) in select(keys).items()
                    if f"{prefix}|{fields[0]}" in keys
                }
        except Exception:  # A part that cannot be read is a coverage gap, not a failure.
            skipped += 1
            continue
        read += 1
        for name, cols in got.items():
            chunks.setdefault(name, []).append(cols)
    return chunks, read, skipped


def _merge(chunks, width):
    """Concatenate per-part columns, keep rows repeated across overlapping parts once, sort by time."""
    if not chunks:
        return [np.empty(0, dtype=np.int64)] + [np.empty(0) for _ in range(width - 1)]
    sizes = [len(c[0]) for c in chunks]
    lo = np.array([c[0].min() if len(c[0]) else 0 for c in chunks])
    hi = np.array([c[0].max() if len(c[0]) else -1 for c in chunks])
    cols = [np.concatenate([c[i] for c in chunks]) for i in range(width)]
    chunks = len(chunks)  # The per-part arrays are no longer needed; callers pass a popped list.
    t = cols[0].astype(np.int64, copy=False)
    pairs = [
        (i, j) for i in range(chunks) for j in range(chunks) if i != j and lo[i] <= hi[j] and lo[j] <= hi[i]
    ]
    shared = None
    if pairs:
        part = np.repeat(np.arange(chunks, dtype=np.int32), sizes)
        shared = np.zeros(len(t), dtype=bool)
        for i, j in pairs:
            shared |= (part == i) & (t >= lo[j]) & (t <= hi[j])
    if shared is None or not shared.any():
        if len(t) < 2 or (t[1:] >= t[:-1]).all():
            return [t] + cols[1:]
        order = np.argsort(t, kind="stable")
        return [t[order]] + [c[order] for c in cols[1:]]
    keep = ~shared
    ix = np.flatnonzero(shared)
    rows = np.column_stack([c[ix].astype(np.float64).reshape(len(ix), -1) for c in cols])
    _, key = np.unique(rows, axis=0, return_inverse=True)
    code = key.reshape(-1).astype(np.int64) * chunks + part[ix]
    ucode, inverse, counts = np.unique(code, return_inverse=True, return_counts=True)
    group, source = ucode // chunks, ucode % chunks
    # Per row value, the rows of the one part holding it most often (the first such part).
    order = np.lexsort((source, -counts, group))
    first = np.r_[True, np.diff(group[order]) != 0]
    chosen = np.zeros(len(ucode), dtype=bool)
    chosen[order[first]] = True
    keep[ix[chosen[inverse.reshape(-1)]]] = True
    kept = np.flatnonzero(keep)
    kept = kept[np.argsort(t[kept], kind="stable")]
    return [t[kept]] + [c[kept] for c in cols[1:]]


@dataclass
class TickData:
    """One symbol's digest arrays, each sorted by event time."""

    symbol: str
    trades: dict = field(default_factory=dict)  # venue -> (t, price, signed quantity)
    liquidations: dict = field(default_factory=dict)  # venue -> (t, signed notional)
    frames: dict = field(default_factory=dict)  # venue -> (t, mid, depth[n, 6])
    oi: tuple = ()  # (t, contracts)
    liq_feed: dict = field(default_factory=dict)  # venue -> times of liquidation prints, any symbol
    parts_read: int = 0
    parts_skipped: int = 0  # includes parts that failed their recorded hash
    parts_checksum_mismatch: int = 0  # parts skipped because their bytes differ from the recorded hash
    parts_unverified: int = 0  # parts without a recorded hash (written before it was recorded)
    symbol_found: bool = False  # any part holds any key of this symbol
    coverage: tuple = (np.empty(0, np.int64), np.empty(0, np.int64))  # coalesced (from, to) ms
    coverage_parts: int = 0  # parts whose coverage arrays were valid
    coverage_malformed: int = 0  # parts with coverage keys that were not trusted
    coverage_gap_ms: list = field(default_factory=list)  # gap rules the writer states, reported only
    gap_windows: dict = field(default_factory=dict)  # venue -> (from, to) of gap marker windows
    book_gap_windows: dict = field(default_factory=dict)  # venue -> (from, to) of order-book gap windows
    gap_markers_malformed: int = 0  # malformed marker groups; each blocks its part's span for the venue


_EMPTY_WINDOWS = (np.empty(0, np.int64), np.empty(0, np.int64))


def _part_span(path, z, keys):
    """The time a part covers: its coverage hull and its name's segment stamps; all time if neither."""
    lo, hi = [], []
    if "cv|from" in keys and "cv|to" in keys:
        got = _valid_intervals([np.asarray(z["cv|from"]), np.asarray(z["cv|to"])])
        if got is not None and len(got[0]):
            lo.append(int(got[0].min()))
            hi.append(int(got[1].max()))
    bits = path.name[: -len(".npz")].split("-")
    if len(bits) == 3 and bits[1].isdigit() and bits[2].isdigit():  # part-<first stamp>-<last stamp>
        lo.append(int(bits[1]) - PART_NAME_LEAD_MS)
        hi.append(int(bits[2]))
    if not lo:
        return np.iinfo(np.int64).min // 2, np.iinfo(np.int64).max // 2
    return min(lo), max(hi)


def _marker_windows(z, keys, prefix, fallback):
    """(from, to) windows of one marker group, or None when the group is malformed.

    With `|from` and `|to` the windows are as written; a group with only `|t` (older
    parts) uses [t - fallback[0], t + fallback[1]]."""
    names = [f for f in ("t", "from", "to") if f"{prefix}|{f}" in keys]
    if "t" not in names or len(names) == 2:  # a window needs both ends or neither
        return None
    cols = [np.asarray(z[f"{prefix}|{f}"]) for f in names]
    if any(c.ndim != 1 or c.dtype.kind not in "iu" or len(c) != len(cols[0]) for c in cols):
        return None
    cols = [c.astype(np.int64) for c in cols]
    if len(cols) == 1:  # `t` only: sorted by `t`
        return None if (np.diff(cols[0]) < 0).any() else (cols[0] - fallback[0], cols[0] + fallback[1])
    lo, hi = cols[1], cols[2]  # windows: the writer sorts them by `from`
    return None if (np.diff(lo) < 0).any() or (lo > hi).any() else (lo, hi)


def _read_markers(directory, symbol, verifier=None):
    """Gap-marker and book-gap windows per venue for `symbol`, and the count of malformed groups.

    A malformed group fails closed: its part's whole span becomes one window for that venue."""
    verifier = verifier or PartVerifier(directory)
    gaps = {v: [] for v in TRADE_VENUES}
    books = {v: [] for v in BOOK_VENUES}
    malformed = 0
    for path in part_files(directory):
        try:
            verifier.check(path)
            with np.load(path) as z:
                keys = set(z.files)
                groups = [
                    (gaps, v, f"gp|{v}|{who}", MARKER_FALLBACK) for v in TRADE_VENUES for who in (symbol, "*")
                ]
                groups += [(books, v, f"bg|{v}|{symbol}", BOOK_GAP_FALLBACK) for v in BOOK_VENUES]
                for store, v, prefix, fallback in groups:
                    if not any(k.startswith(prefix + "|") for k in keys):
                        continue
                    got = _marker_windows(z, keys, prefix, fallback)
                    if got is None:
                        malformed += 1
                        a, b = _part_span(path, z, keys)
                        got = (np.array([a], np.int64), np.array([b], np.int64))
                    store[v].append(got)
        except Exception:  # Unreadable parts are counted by the main read.
            continue

    def joined(windows):
        if not windows:
            return _EMPTY_WINDOWS
        lo = np.concatenate([w[0] for w in windows])
        hi = np.concatenate([w[1] for w in windows])
        rows = np.unique(np.column_stack([lo, hi]), axis=0)  # a window repeated across parts counts once
        return rows[:, 0].copy(), rows[:, 1].copy()

    return {v: joined(w) for v, w in gaps.items()}, {v: joined(w) for v, w in books.items()}, malformed


def _windows_per_row(windows, minute):
    """For each minute row, how many windows (widened to event time) intersect it, and the latest
    widened window end before the minute starts (or the minimum int64 when there is none)."""
    lo, hi = windows
    n = len(minute)
    count = np.zeros(n + 1, dtype=np.int64)
    a = lo - GAP_EVENT_BEFORE_MS  # events received in the window happened up to 10 s earlier
    b = hi + GAP_EVENT_AFTER_MS  # and up to 1 s later
    if len(lo) and n:
        # Minute m spans [m * 60 s, (m + 1) * 60 s]; it meets [a, b] when its start <= b and end >= a.
        first = np.searchsorted(minute, -(-a // MINUTE_MS) - 1, side="left")
        last = np.searchsorted(minute, b // MINUTE_MS, side="right")
        ok = first < last
        np.add.at(count, first[ok], 1)
        np.add.at(count, last[ok], -1)
    count = np.cumsum(count)[:n]
    ends = np.sort(b)
    j = np.searchsorted(ends, minute * MINUTE_MS, side="left") - 1
    before = np.where(j >= 0, ends[np.maximum(j, 0)] if len(ends) else 0, np.iinfo(np.int64).min)
    return count, before


def load(directory, symbol):
    """Concatenate one symbol's arrays across the part files of `directory`."""

    def select(keys):
        out = _coverage_select(keys)
        out.update({f"tr|{v}": (f"tr|{v}|{symbol}", ("t", "p", "q")) for v in TRADE_VENUES})
        out.update({f"lq|{v}": (f"lq|{v}|{symbol}", ("t", "v")) for v in LIQ_VENUES})
        out["oi"] = (f"oi|{symbol}", ("t", "v"))
        for v in BOOK_VENUES:
            prefix = f"fr|{v}|{symbol}"
            out[f"fr|{v}"] = (prefix, ("t", "v", "mid") if f"{prefix}|mid" in keys else ("t", "v"))
        for key in keys:  # Venue-wide liquidation times: the only evidence the feed was running.
            kind, venue, *rest = key.split("|")
            if kind == "lq" and venue in LIQ_VENUES and rest and rest[-1] == "t":
                out[f"feed|{venue}|{rest[0]}"] = (f"lq|{venue}|{rest[0]}", ("t",))
        return out

    verifier = PartVerifier(directory)
    chunks, read, skipped = _collect(directory, select, verifier)
    data = TickData(symbol=symbol, parts_read=read, parts_skipped=skipped)
    data.parts_checksum_mismatch = len(verifier.mismatched)
    data.parts_unverified = len(verifier.unverified)
    cv = chunks.pop("cv", [])
    lo, hi, data.coverage_malformed = coverage_intervals(cv)
    data.coverage, data.coverage_parts = (lo, hi), len(cv) - data.coverage_malformed
    data.coverage_gap_ms = _gap_rules(chunks.pop("cv_gap", []))
    data.gap_windows, data.book_gap_windows, data.gap_markers_malformed = _read_markers(
        directory, symbol, verifier
    )
    data.symbol_found = any(not name.startswith("feed|") for name in chunks)
    # Each name's per-part arrays are popped so they are freed once merged.
    for v in TRADE_VENUES:
        t, p, q = _merge(chunks.pop(f"tr|{v}", []), 3)
        data.trades[v] = (t, p.astype(np.float64, copy=False), q.astype(np.float64))
        del p, q
    for v in LIQ_VENUES:
        t, x = _merge(chunks.pop(f"lq|{v}", []), 2)
        data.liquidations[v] = (t, x.astype(np.float64).reshape(-1))
        feed = [c[0] for name in list(chunks) if name.startswith(f"feed|{v}|") for c in chunks.pop(name)]
        data.liq_feed[v] = np.unique(np.concatenate(feed).astype(np.int64)) if feed else np.empty(0, np.int64)
    for v in BOOK_VENUES:
        canonical = []
        for c in chunks.pop(f"fr|{v}", []):
            depth = np.asarray(c[1], dtype=np.float64).reshape(len(c[0]), 7)
            mid = np.asarray(c[2], dtype=np.float64) if len(c) > 2 else depth[:, 0]
            canonical.append([c[0], mid, depth[:, 1:]])
        t, mid, depth = _merge(canonical, 3)
        data.frames[v] = (t, mid.astype(np.float64), depth.astype(np.float64).reshape(len(t), 6))
    t, x = _merge(chunks.pop("oi", []), 2)
    data.oi = (t, x.astype(np.float64).reshape(-1))
    return data


def _window(x, w, k):
    """Sum of the last w rows of the run including this one; NaN until w rows or with any NaN."""
    if not len(x):
        return np.empty(0)
    padded = np.concatenate([np.full(w - 1, np.nan), x])
    out = np.lib.stride_tricks.sliding_window_view(padded, w).sum(axis=1)
    out[k < w - 1] = np.nan
    return out


def _lag(x, j, k):
    """Value j rows earlier in the same run."""
    out = np.full(len(x), np.nan)
    if j < len(x):
        out[j:] = np.where(k[j:] >= j, x[: len(x) - j], np.nan)
    return out


def _ratio(a, b):
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(np.isfinite(a) & np.isfinite(b) & (b != 0), a / b, np.nan)


def _bucket(times, minute):
    """Row of each event's minute, -1 when that minute is not a row."""
    if not len(minute):
        return np.full(len(times), -1, dtype=np.int64)
    em = times // MINUTE_MS
    i = np.searchsorted(minute, em)
    np.minimum(i, len(minute) - 1, out=i)
    i[minute[i] != em] = -1
    return i


def _per_row(idx, weights, n):
    ok = idx >= 0
    if ok.all():  # no copies when every event falls on a row
        return np.bincount(idx, weights=weights, minlength=n)
    return np.bincount(idx[ok], weights=None if weights is None else weights[ok], minlength=n)


def _last_at(times, when):
    """Index of the last event at or before each time, and its age (NaN when none)."""
    j = np.searchsorted(times, when, side="right") - 1
    age = np.full(len(when), np.nan)
    has = j >= 0
    age[has] = when[has] - times[j[has]]
    return j, age


def _trailing_mean(t_end, x):
    """Mean of the finite x of earlier rows ending within 24 hours, and how many there were."""
    ok = np.isfinite(x)
    c = np.concatenate([[0.0], np.cumsum(np.where(ok, x, 0.0))])
    n = np.concatenate([[0], np.cumsum(ok)])
    i = np.arange(len(x))
    lo = np.searchsorted(t_end, t_end - BASELINE_MS, side="right")
    count = n[i] - n[lo]
    mean = np.full(len(x), np.nan)
    enough = count >= BASELINE_MIN_VALUES
    mean[enough] = (c[i] - c[lo])[enough] / count[enough]
    return mean


def _liquidation_columns(prefix, long, short, count, t_end, run, k):
    total = long + short
    out = {f"{prefix}long_notional": long, f"{prefix}short_notional": short, f"{prefix}count": count}
    for w in (5, 15, 60):
        out[f"{prefix}long_{w}m"] = _window(long, w, k)
        out[f"{prefix}short_{w}m"] = _window(short, w, k)
    l5, s5 = out[f"{prefix}long_5m"], out[f"{prefix}short_5m"]
    out[f"{prefix}net_5m"] = s5 - l5
    out[f"{prefix}one_sided_5m"] = _ratio(np.fmax(l5, s5), l5 + s5)
    total5 = l5 + s5
    out[f"{prefix}intensity_5m"] = _ratio(total5, _trailing_mean(t_end, total5))
    base = _trailing_mean(t_end, total)
    burst = np.isfinite(base) & (total > 0) & (total >= BURST_MULTIPLE * np.nan_to_num(base))
    i = np.arange(len(total))
    last = np.maximum.accumulate(np.where(burst, i, -1))
    since = np.full(len(total), np.nan)
    same = (last >= 0) & (run[np.maximum(last, 0)] == run)
    since[same] = (i - last)[same]
    out[f"{prefix}minutes_since_burst"] = since
    return out


def _book_columns(prefix, absorb, frames, t_start, t_end, k, sells, buys, venue_trades, gapped):
    """Book columns of one venue; a minute where the venue has a gap marker is not reported at all."""
    t, mid, depth = frames
    n = len(t_end)
    j, age = _last_at(t, t_end)
    age[gapped] = np.nan
    fresh = np.isfinite(age) & (age <= BOOK_STALE_MS)
    row = np.full((n, 7), np.nan)
    row[fresh, 0] = mid[j[fresh]]
    row[fresh, 1:] = depth[j[fresh]]
    out = {f"{prefix}mid": row[:, 0]}
    for b, band in enumerate(BANDS):
        out[f"{prefix}bid_{band}"] = row[:, 1 + 2 * b]
        out[f"{prefix}ask_{band}"] = row[:, 2 + 2 * b]
    out[f"{prefix}age_ms"] = age
    for band in BANDS:
        bid, ask = out[f"{prefix}bid_{band}"], out[f"{prefix}ask_{band}"]
        out[f"{prefix}imbalance_{band}"] = _ratio(bid - ask, bid + ask)
    total = out[f"{prefix}bid_10"] + out[f"{prefix}ask_10"]
    median = np.full(n, np.nan)
    if n >= DEPTH_MEDIAN_ROWS:
        windows = np.sort(np.lib.stride_tricks.sliding_window_view(total, DEPTH_MEDIAN_ROWS), axis=1)
        valid = np.isfinite(windows).sum(axis=1)  # NaNs sort to the end of each window.
        r = np.arange(len(windows))
        lower = windows[r, np.maximum(valid - 1, 0) // 2]
        upper = windows[r, np.minimum(valid // 2, DEPTH_MEDIAN_ROWS - 1)]
        m = (lower + upper) / 2
        m[valid < DEPTH_MEDIAN_MIN] = np.nan
        median[DEPTH_MEDIAN_ROWS - 1 :] = m
    median[k < DEPTH_MEDIAN_ROWS - 1] = np.nan
    out[f"{prefix}depth_10_rel_60m"] = _ratio(total, median)
    for side in ("bid", "ask"):
        x = out[f"{prefix}{side}_10"]
        for w in (1, 5):
            earlier = _lag(x, w, k)
            out[f"{prefix}{side}_10_change_{w}m"] = _ratio(x - earlier, earlier)
    out[f"{prefix}frames"] = _per_row(_bucket(t, t_end // MINUTE_MS - 1), None, n).astype(np.int64)
    js, age_s = _last_at(t, t_start)
    start_fresh = np.isfinite(age_s) & (age_s <= BOOK_STALE_MS)
    bid0, ask0 = np.full(n, np.nan), np.full(n, np.nan)
    bid0[start_fresh] = depth[js[start_fresh], 2]
    ask0[start_fresh] = depth[js[start_fresh], 3]
    traded = (venue_trades > 0) & ~gapped
    out[f"{absorb}absorb_bid_1m"] = np.where(traded, _ratio(sells, bid0), np.nan)
    out[f"{absorb}absorb_ask_1m"] = np.where(traded, _ratio(buys, ask0), np.nan)
    return out


def minute_table(data):
    """One row per minute of continuous Binance recording; see the module docstring."""
    tb, pb, qb = data.trades.get("binance", (np.empty(0, np.int64), np.empty(0), np.empty(0)))
    if len(tb):
        cuts = np.flatnonzero(np.diff(tb) > RUN_GAP_MS) + 1
        first, last = tb[np.r_[0, cuts]], tb[np.r_[cuts, len(tb)] - 1]
    else:
        first = last = np.empty(0, dtype=np.int64)
    m0 = -(-first // MINUTE_MS)  # first minute starting at or after the run's first trade
    m1 = (last + RUN_GAP_MS) // MINUTE_MS - 1  # last minute ending within 120 s of its last trade
    count = np.maximum(m1 - m0 + 1, 0)
    trade_run = np.repeat(np.arange(len(first)), count)
    minute = np.repeat(m0, count) + (np.arange(count.sum()) - np.repeat(np.cumsum(count) - count, count))
    run_start = first[trade_run]
    # Recording coverage: where known, one interval must hold the minute with its receipt margins.
    cv_from, cv_to = data.coverage
    known = np.zeros(len(minute), dtype=bool)
    if len(cv_from):
        known = minute * MINUTE_MS >= cv_from[0]
        j = np.searchsorted(cv_from, minute * MINUTE_MS - COVERAGE_LEAD_MS, side="right") - 1
        inside = (j >= 0) & (cv_to[np.maximum(j, 0)] >= (minute + 1) * MINUTE_MS + COVERAGE_LAG_MS)
        keep = ~known | inside
        minute, trade_run, known, j = minute[keep], trade_run[keep], known[keep], j[keep]
        run_start = np.where(known, np.maximum(first[trade_run], cv_from[np.maximum(j, 0)]), first[trade_run])
    # Recorder gap markers on the price venue remove every minute their window touches, coverage
    # known or not; a run after one starts after its window.
    windows = data.gap_windows.get("binance", _EMPTY_WINDOWS)
    if len(windows[0]):
        hits, _ = _windows_per_row(windows, minute)
        keep = hits == 0
        minute, trade_run, known, run_start = minute[keep], trade_run[keep], known[keep], run_start[keep]
        _, before = _windows_per_row(windows, minute)
        run_start = np.maximum(run_start, before + 1)
    # A run is a stretch of consecutive minutes of one trade run.
    n = len(minute)
    new = np.r_[True, (np.diff(minute) != 1) | (np.diff(trade_run) != 0)] if n else np.empty(0, bool)
    starts = np.flatnonzero(new)
    per = np.diff(np.r_[starts, n])
    run = (np.cumsum(new) - 1).astype(np.int64)
    k = (np.arange(n) - np.repeat(starts, per)).astype(np.int64)
    run_first = run_start[starts][run] if n else np.empty(0, np.int64)  # each run's own start time
    minute = minute.astype(np.int64)
    t_start, t_end = minute * MINUTE_MS, (minute + 1) * MINUTE_MS
    out = {"t_end_ms": t_end, "run": run, "minutes_into_run": k, "coverage_known": known}

    # Binance price and volume. Trades are sorted, so each row's trades are contiguous.
    idx = _bucket(tb, minute)
    sel = idx >= 0
    ii, pp, qq = idx[sel], pb[sel], qb[sel]
    o, h, lo = np.full(n, np.nan), np.full(n, np.nan), np.full(n, np.nan)
    if len(ii):
        starts = np.flatnonzero(np.r_[True, np.diff(ii) != 0])
        o[ii[starts]] = pp[starts]
        h[ii[starts]] = np.maximum.reduceat(pp, starts)
        lo[ii[starts]] = np.minimum.reduceat(pp, starts)
    close = np.full(n, np.nan)
    if n:
        j = np.searchsorted(tb, t_end, side="left") - 1  # never -1: every row follows a trade
        close = np.where(tb[j] >= run_first, pb[j], np.nan)  # not carried from before the run
    out.update(open=o, high=h, low=lo, close=close)
    out["trades"] = _per_row(idx, None, n).astype(np.int64)
    del idx, sel
    out["volume"] = _per_row(ii, np.abs(qq), n)
    pp *= qq  # pp is a copy; it now holds the signed notional
    del qq
    out["notional"] = _per_row(ii, np.abs(pp), n)
    del ii, pp

    # Trade flow per venue.
    flow = {}
    for v in TRADE_VENUES:
        t, p, q = data.trades.get(v, (np.empty(0, np.int64), np.empty(0), np.empty(0)))
        iv, signed = _bucket(t, minute), p * q
        delta = _per_row(iv, signed, n)
        part = np.maximum(signed, 0.0)
        buys = _per_row(iv, part, n)
        np.maximum(np.negative(signed, out=signed), 0.0, out=part)
        sells = _per_row(iv, part, n)
        del signed, part
        flow[v] = dict(delta=delta, buys=buys, sells=sells, trades=_per_row(iv, None, n).astype(np.int64))
        del iv
    # A venue with a recorder gap marker window touching the minute did not report the minute.
    gap_count = {
        v: _windows_per_row(data.gap_windows.get(v, _EMPTY_WINDOWS), minute)[0] for v in TRADE_VENUES
    }
    gapped = {v: gap_count[v] > 0 for v in TRADE_VENUES}
    book_gap_count = {
        v: _windows_per_row(data.book_gap_windows.get(v, _EMPTY_WINDOWS), minute)[0] for v in BOOK_VENUES
    }
    out["delta_notional"] = flow["binance"]["delta"]
    out["delta_notional_all"] = np.where(
        gapped["bybit"] | gapped["okx"], np.nan, sum(flow[v]["delta"] for v in TRADE_VENUES)
    )
    for name, x in (("cum_delta", out["delta_notional"]), ("cum_delta_all", out["delta_notional_all"])):
        cum = np.empty(n)
        bounds = np.r_[0, np.cumsum(per)]
        for a, b in zip(bounds[:-1], bounds[1:]):
            cum[a:b] = np.cumsum(x[a:b])
        out[name] = cum
    out["trades_bybit"] = flow["bybit"]["trades"]
    out["trades_okx"] = flow["okx"]["trades"]
    for v in ("bybit", "okx"):
        out[f"gaps_{v}"] = gap_count[v]
    for v in BOOK_VENUES:
        out[f"book_gaps_{v}"] = book_gap_count[v]

    # Liquidations: zeros only while the venue's feed is known to be running.
    side = {}
    for v in LIQ_VENUES:
        feed = data.liq_feed.get(v, np.empty(0, np.int64))
        j, age = _last_at(feed, t_end)
        seen = np.isfinite(age) & (age <= LIQ_FEED_MS)
        seen[seen] &= feed[j[seen]] >= run_first[seen]
        t, x = data.liquidations.get(v, (np.empty(0, np.int64), np.empty(0)))
        il = _bucket(t, minute)
        reported = seen & ~gapped[v]
        long = np.where(reported, _per_row(il, np.maximum(-x, 0.0), n), np.nan)
        short = np.where(reported, _per_row(il, np.maximum(x, 0.0), n), np.nan)
        count = np.where(reported, _per_row(il, None, n), np.nan)
        side[v] = (long, short, count, seen, age)
    combined = [sum(side[v][i] for v in LIQ_VENUES) for i in range(3)]
    out.update(_liquidation_columns("liq_", *combined, t_end, run, k))
    out.update(_liquidation_columns("binance_liq_", *side["binance"][:3], t_end, run, k))
    for v in LIQ_VENUES:
        out[f"liq_feed_{v}"] = side[v][3]
    for v in LIQ_VENUES:
        out[f"liq_feed_age_ms_{v}"] = side[v][4]
    out["price_change_prev_5m_bps"] = (_ratio(close, _lag(close, 5, k)) - 1.0) * 1e4

    # Order book, each venue's frames against its own trades.
    empty_frames = (np.empty(0, np.int64), np.empty(0), np.empty((0, 6)))
    for v, prefix, absorb in (("binance", "book_", ""), ("bybit", "bybit_book_", "bybit_")):
        f = flow[v]
        out.update(
            _book_columns(
                prefix,
                absorb,
                data.frames.get(v, empty_frames),
                t_start,
                t_end,
                k,
                f["sells"],
                f["buys"],
                f["trades"],
                gapped[v] | (book_gap_count[v] > 0),
            )
        )

    # Open interest.
    t, x = data.oi if len(data.oi) else (np.empty(0, np.int64), np.empty(0))
    j, age = _last_at(t, t_end)
    oi = np.full(n, np.nan)
    fresh = np.isfinite(age) & (age <= OI_STALE_MS)
    oi[fresh] = x[j[fresh]]
    out["oi"], out["oi_age_ms"] = oi, age
    for w in (5, 15):
        out[f"oi_change_{w}m_pct"] = (_ratio(oi, _lag(oi, w, k)) - 1.0) * 100
    return out


def _iso(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M") if ms is not None else None


def coverage(data, table):
    """Span and coverage numbers of a minute table."""
    t_end = table["t_end_ms"]
    rows = len(t_end)

    def share(x):
        return round(float(np.mean(x)), 4) if rows else None

    return {
        "symbol": data.symbol,
        "rows": rows,
        "runs": int(len(np.unique(table["run"]))),
        "hours": round(rows / 60, 2),
        "first_minute_end_ms": int(t_end[0]) if rows else None,
        "last_minute_end_ms": int(t_end[-1]) if rows else None,
        "first_minute_end": _iso(int(t_end[0])) if rows else None,
        "last_minute_end": _iso(int(t_end[-1])) if rows else None,
        "parts_read": data.parts_read,
        "parts_skipped": data.parts_skipped,
        "parts_checksum_mismatch": data.parts_checksum_mismatch,
        "parts_unverified": data.parts_unverified,
        "share_liq_feed_binance": share(table["liq_feed_binance"]),
        "share_liq_feed_bybit": share(table["liq_feed_bybit"]),
        "share_book_fresh": share(np.isfinite(table["book_mid"])),
        "share_bybit_book_fresh": share(np.isfinite(table["bybit_book_mid"])),
        "share_oi_fresh": share(np.isfinite(table["oi"])),
        "share_bybit_trades": share(table["trades_bybit"] > 0),
        "share_coverage_known": share(table["coverage_known"]),
        "coverage_parts": data.coverage_parts,
        "coverage_malformed": data.coverage_malformed,
        "coverage_gap_ms": data.coverage_gap_ms,
        "gap_windows": {v: int(len(w[0])) for v, w in data.gap_windows.items()},
        "book_gap_windows": {v: int(len(w[0])) for v, w in data.book_gap_windows.items()},
        "gap_markers_malformed": data.gap_markers_malformed,
    }


class NoTable(Exception):
    """The digest holds no minute table for the requested symbol."""


def write_features(directory, symbol, out):
    """Write one symbol's minute table as a compressed npz with `columns` and a `meta` JSON string."""
    data = load(directory, symbol)
    if not data.symbol_found:
        raise NoTable(f"no readable part file in {directory} has any key for {symbol}; nothing written")
    if not len(data.trades["binance"][0]):
        raise NoTable(
            f"{symbol} is in the digest but has no Binance trades, so it has no minute table; nothing written"
        )
    table = minute_table(data)
    meta = {"version": VERSION, **coverage(data, table)}
    with open(out, "wb") as f:
        np.savez_compressed(f, **table, columns=np.array(list(table)), meta=np.array(json.dumps(meta)))
    return meta


def symbols(directory, verifier=None):
    """Symbols that appear in any finished part, and how many parts could not be listed."""
    verifier = verifier or PartVerifier(directory)
    found, skipped = set(), 0
    for path in part_files(directory):
        try:
            verifier.check(path)
            with np.load(path) as z:
                keys = z.files
        except Exception:  # Counted like any unreadable part.
            skipped += 1
            continue
        for key in keys:
            bits = key.split("|")
            if bits[0] in ("tr", "lq", "fr") and len(bits) == 4:
                found.add(bits[2])
            elif bits[0] == "oi" and len(bits) == 3:
                found.add(bits[1])
    return sorted(found), skipped


DAY_MS = 86_400_000
# A UTC day counts toward the tick rules' re-run point (docs/ACCEPTANCE.md) only when the
# continuous run time inside it, summed over symbols, is at least one symbol-hour.
DAY_MIN_MS = 3_600_000


def run_day_ms(first, last, into=None):
    """Add the milliseconds of each UTC day that the runs [first, last] cover to `into` {day: ms}."""
    into = {} if into is None else into
    for a, b in zip(np.asarray(first, dtype=np.int64).tolist(), np.asarray(last, dtype=np.int64).tolist()):
        day = a // DAY_MS
        while day * DAY_MS < b:
            into[day] = into.get(day, 0) + min(b, (day + 1) * DAY_MS) - max(a, day * DAY_MS)
            day += 1
    return into


def counted_days(day_ms):
    """UTC day numbers holding at least DAY_MIN_MS of continuous run time over all symbols."""
    return sorted(day for day, ms in day_ms.items() if ms >= DAY_MIN_MS)


def _marker_health(directory, verifier=None):
    """Gap-marker and book-gap groups across every symbol, and how many are malformed."""
    verifier = verifier or PartVerifier(directory)
    groups = {"gap_marker_groups": 0, "book_gap_groups": 0, "gap_markers_malformed": 0}
    for path in part_files(directory):
        try:
            verifier.check(path)
            with np.load(path) as z:
                keys = set(z.files)
                prefixes = {k.rsplit("|", 1)[0] for k in keys if k.startswith(("gp|", "bg|"))}
                for prefix in sorted(prefixes):
                    groups["gap_marker_groups" if prefix.startswith("gp|") else "book_gap_groups"] += 1
                    fallback = MARKER_FALLBACK if prefix.startswith("gp|") else BOOK_GAP_FALLBACK
                    if _marker_windows(z, keys, prefix, fallback) is None:
                        groups["gap_markers_malformed"] += 1
        except Exception:  # Counted as unreadable by `symbols`.
            continue
    return groups


def status(directory):
    """Per symbol: recorded span, continuous Binance coverage, runs, liquidation and frame counts."""
    verifier = PartVerifier(directory)  # Each part is hashed once for the whole report.
    names, unreadable = symbols(directory, verifier)
    chunks = _collect(directory, _coverage_select, verifier)[0]
    cv = chunks.get("cv", [])
    cv_from, cv_to, malformed = coverage_intervals(cv)
    gap_rules = _gap_rules(chunks.get("cv_gap", []))
    since = int(cv_from[0]) if len(cv_from) else None
    out = {
        "directory": str(directory),
        "parts": len(part_files(directory)),
        "parts_skipped": unreadable,
        "parts_checksum_mismatch": len(verifier.mismatched),
        "parts_unverified": len(verifier.unverified),
        "coverage_parts": len(cv) - malformed,
        "coverage_malformed": malformed,
        "coverage_gap_ms": gap_rules,
        "coverage_since": _iso(since),
        **_marker_health(directory, verifier),
        "symbols": [],
    }
    day_ms = {}
    for symbol in names:

        def select(keys, symbol=symbol):
            wanted = {"tr": (f"tr|binance|{symbol}", ("t",))}
            wanted.update({f"lq|{v}": (f"lq|{v}|{symbol}", ("t", "v")) for v in LIQ_VENUES})
            wanted.update({f"fr|{v}": (f"fr|{v}|{symbol}", ("t",)) for v in BOOK_VENUES})
            return wanted

        chunks, read, skipped = _collect(directory, select, verifier)
        (t,) = _merge(chunks.get("tr", []), 1)
        row = {"symbol": symbol, "parts_read": read, "parts_skipped": skipped}
        if len(t):
            cuts = np.flatnonzero(np.diff(t) > RUN_GAP_MS) + 1
            first, last = t[np.r_[0, cuts]], t[np.r_[cuts, len(t)] - 1]
            run_day_ms(first, last, day_ms)
            row.update(
                first=_iso(int(t[0])),
                last=_iso(int(t[-1])),
                continuous_hours=round(float((last - first).sum()) / 3_600_000, 2),
                runs=int(len(first)),
                largest_gap_hours=round(float(np.diff(t).max()) / 3_600_000, 2) if len(t) > 1 else 0.0,
                # Of the continuous trade time: inside recorded coverage, and before coverage began.
                known_hours=round(float(_covered_ms(cv_from, cv_to, first, last).sum()) / 3_600_000, 2),
                unknown_hours=round(
                    float((np.minimum(last, since if since is not None else last) - first).clip(0).sum())
                    / 3_600_000,
                    2,
                ),
            )
        else:
            row.update(
                first=None,
                last=None,
                continuous_hours=0.0,
                runs=0,
                largest_gap_hours=None,
                known_hours=0.0,
                unknown_hours=0.0,
            )
        for v in LIQ_VENUES:
            row[f"liquidations_{v}"] = int(len(_merge(chunks.get(f"lq|{v}", []), 2)[0]))
        for v in BOOK_VENUES:
            row[f"frames_{v}"] = int(len(_merge(chunks.get(f"fr|{v}", []), 1)[0]))
        out["symbols"].append(row)
    out["days"] = len(counted_days(day_ms))  # UTC days with at least DAY_MIN_MS over all symbols
    return out


def render_status(report):
    head = (
        f"{'symbol':<16}{'first (UTC)':<18}{'last (UTC)':<18}{'hours':>8}{'known h':>9}{'unknown h':>11}"
        f"{'runs':>6}{'max gap h':>11}{'liq bn':>8}{'liq bb':>8}{'frames bn':>11}{'frames bb':>11}"
    )
    since = report["coverage_since"] or "never (no part carries coverage)"
    lines = [
        f"tick digest {report['directory']}: {report['parts']} parts, {report['parts_skipped']} unreadable "
        f"({report['parts_checksum_mismatch']} failed their recorded hash), "
        f"{report['parts_unverified']} without a recorded hash (unverified)",
        f"recording coverage: {report['coverage_parts']} parts with intervals, "
        f"{report['coverage_malformed']} malformed (not trusted), known since {since}, "
        f"writer gap rule {', '.join(f'{g} ms' for g in report['coverage_gap_ms']) or 'not stated'}",
        f"recorder gap markers: {report['gap_marker_groups']} groups, {report['book_gap_groups']} order-book "
        f"gap groups, {report['gap_markers_malformed']} malformed (their parts' spans are not trusted)",
        "hours: continuous Binance trade time; known h: inside recorded coverage; "
        "unknown h: before coverage began",
        head,
    ]
    for s in report["symbols"]:
        gap = "-" if s["largest_gap_hours"] is None else f"{s['largest_gap_hours']:.2f}"
        lines.append(
            f"{s['symbol']:<16}{s['first'] or '-':<18}{s['last'] or '-':<18}{s['continuous_hours']:>8.2f}"
            f"{s['known_hours']:>9.2f}{s['unknown_hours']:>11.2f}"
            f"{s['runs']:>6}{gap:>11}{s['liquidations_binance']:>8}{s['liquidations_bybit']:>8}"
            f"{s['frames_binance']:>11}{s['frames_bybit']:>11}"
        )
    totals = {
        key: sum(s[key] for s in report["symbols"])
        for key in ("continuous_hours", "known_hours", "unknown_hours")
    }
    lines.append(
        f"{'total':<52}{totals['continuous_hours']:>8.2f}{totals['known_hours']:>9.2f}{totals['unknown_hours']:>11.2f}"
    )
    from .tick_progress import RERUN_DAYS, RERUN_SYMBOL_HOURS

    lines.append(
        f"tick rules re-run point (docs/ACCEPTANCE.md): {totals['continuous_hours']:.2f} of "
        f"{RERUN_SYMBOL_HOURS:,} symbol-hours, {report['days']} of {RERUN_DAYS} UTC days"
    )
    return "\n".join(lines)
