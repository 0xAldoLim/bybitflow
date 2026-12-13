"""Progress of the tick digest toward the fixed re-run point of the research tick rules.

docs/ACCEPTANCE.md fixes the stopping rule for `analysis/insilico/tick_rules.py`:
"`tick_rules.py` is re-run once, unchanged, when the digest holds at least 3,000
symbol-hours across at least 20 calendar days." The same section names
`bybit-flow ticks status` as the measure of the symbol-hours, so they are counted
exactly as that command totals them: per symbol, the continuous Binance trade time
(runs of trades with no gap over `tick_features.RUN_GAP_MS`, a run lasting from its
first to its last trade), summed over symbols. A calendar day is a UTC day whose
continuous run time, summed over symbols, is at least `tick_features.DAY_MIN_MS`
(one symbol-hour), as that document states.

Display only. Nothing here feeds scoring, gating, alerts, ML or acceptance, and
reaching the point says only that the fixed re-run point is reached: the rules are
then run once and their own protocol decides.

The maintenance process calls `update` after a digest step. Reading every part on
every call would not fit the maintenance container, so `progress.json` beside the
parts keeps what has been read: each part's name, size and modification time, and
the merged runs per symbol and the merged coverage of all those parts. Merging runs
is associative, so a new part is merged into the stored runs without re-reading the
others; the stored runs are the same runs `ticks status` derives from all parts at
once. A part that changes or disappears, a change of the rules the cache was built
under, or a cache that cannot be read or used discards the cache, and every part is
read again. Each call reads at most `max_parts` new parts and stops after
`time_budget_s`; totals cover the parts read so far (`parts_pending` says how many
remain), so a partial total never exceeds the complete one. A part whose reads fail
with an OSError is retried on later calls and counted unreadable after
FAILURE_ATTEMPTS consecutive failures, until its size or modification time changes.
"""

import json
import os
import time

import numpy as np

from . import tick_features
from .tick_features import (
    BOOK_VENUES,
    DAY_MIN_MS,
    LIQ_VENUES,
    RUN_GAP_MS,
    _covered_ms,
    _valid_intervals,
    counted_days,
    coverage_intervals,
    part_files,
    run_day_ms,
)

# The re-run point fixed in docs/ACCEPTANCE.md ("Insilico's method on recorded ticks").
RERUN_SYMBOL_HOURS = 3000
RERUN_DAYS = 20
CACHE = "progress.json"
CACHE_VERSION = 2
MAX_PARTS = 50
SECONDS = 5
FAILURE_ATTEMPTS = 3  # consecutive calls failing with an OSError before a part counts unreadable
DAY_MS = tick_features.DAY_MS
HOUR_MS = 3_600_000


def _rules():
    """What the cached runs depend on; a cache built under other rules is discarded."""
    return dict(run_gap_ms=RUN_GAP_MS, day_min_ms=DAY_MIN_MS, features=tick_features.VERSION)


def _open(path):
    """Every part read goes through here (tests count the opens)."""
    return np.load(path)


def _merge_runs(lo, hi, join_ms):
    """Sorted, merged [lo, hi] intervals; two join when the next starts at most `join_ms` after."""
    lo, hi = np.asarray(lo, dtype=np.int64), np.asarray(hi, dtype=np.int64)
    if not len(lo):
        return lo, hi
    order = np.argsort(lo, kind="stable")
    lo, hi = lo[order], hi[order]
    reach = np.maximum.accumulate(hi)
    start = np.flatnonzero(np.r_[True, lo[1:] - reach[:-1] > join_ms])
    return lo[start], np.maximum.reduceat(hi, start)


def _summarize(path):
    """One part's Binance trade runs per symbol and its coverage, read as `ticks status` reads it.

    Returns None when the part cannot be opened (skipped as a whole, as the command
    skips it). A symbol whose arrays fail to read is left out of this part, and so is
    coverage whose arrays fail to read, exactly as the command's per-read skips do.
    An OSError may be transient and is raised: the caller leaves the part unread.
    """
    try:
        z = _open(path)
    except OSError:
        raise  # May be transient: not cached, read again on a later call.
    except Exception:
        return None
    with z:
        try:
            keys = set(z.files)
        except Exception:
            return None
        runs, coverage = {}, None
        symbols = sorted(k.split("|")[2] for k in keys if k.startswith("tr|binance|") and k.endswith("|t"))
        for symbol in symbols:
            # The command reads a symbol's trades, liquidations and frames of a part together.
            wanted = [f"tr|binance|{symbol}|t"]
            for v in LIQ_VENUES:
                if f"lq|{v}|{symbol}|t" in keys:
                    wanted += [f"lq|{v}|{symbol}|t", f"lq|{v}|{symbol}|v"]
            wanted += [f"fr|{v}|{symbol}|t" for v in BOOK_VENUES if f"fr|{v}|{symbol}|t" in keys]
            try:
                arrays = [np.asarray(z[k]) for k in wanted]
            except OSError:
                raise
            except Exception:
                continue
            t = np.sort(arrays[0].astype(np.int64, copy=False).reshape(-1))
            del arrays
            if not len(t):
                continue
            cuts = np.flatnonzero(np.diff(t) > RUN_GAP_MS) + 1
            runs[symbol] = (t[np.r_[0, cuts]].tolist(), t[np.r_[cuts, len(t)] - 1].tolist())
        present = [f"cv|{f}" for f in ("from", "to") if f"cv|{f}" in keys]
        if present:
            try:
                cols = [np.asarray(z[k]) for k in present]
                if "cv|gap_ms" in keys:
                    np.asarray(z["cv|gap_ms"])
            except OSError:
                raise
            except Exception:
                cols = None
            if cols is not None:
                valid = _valid_intervals(cols)
                coverage = "malformed" if valid is None else (valid[0].tolist(), valid[1].tolist())
    return dict(runs=runs, coverage=coverage)


def _empty_cache():
    return dict(version=CACHE_VERSION, rules=_rules(), parts={}, failing={}, runs={}, coverage=[[], []])


def _load_cache(directory):
    """The stored cache, or an empty one when it is missing, unreadable or built under other rules."""
    try:
        with open(os.path.join(directory, CACHE)) as f:
            cache = json.load(f)
    except (OSError, ValueError):
        return _empty_cache()
    if not isinstance(cache, dict) or cache.get("version") != CACHE_VERSION or cache.get("rules") != _rules():
        return _empty_cache()
    return cache


def _write_cache(directory, cache):
    path = os.path.join(directory, CACHE)
    tmp = os.path.join(directory, "." + CACHE + ".tmp")
    with open(tmp, "w") as f:
        json.dump(cache, f, separators=(",", ":"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _identity(path):
    st = os.stat(path)
    return [st.st_size, st.st_mtime_ns]


def _add(cache, name, identity, summary):
    if summary is None:
        cache["parts"][name] = identity + ["unreadable"]
        return
    for symbol, (lo, hi) in summary["runs"].items():
        old_lo, old_hi = cache["runs"].get(symbol, ([], []))
        lo, hi = _merge_runs(list(old_lo) + lo, list(old_hi) + hi, RUN_GAP_MS)
        cache["runs"][symbol] = [lo.tolist(), hi.tolist()]
    state = "read"
    if summary["coverage"] == "malformed":
        state = "coverage_malformed"
    elif summary["coverage"] is not None:
        lo, hi = (np.asarray(x, dtype=np.int64) for x in cache["coverage"])
        new = tuple(np.asarray(x, dtype=np.int64) for x in summary["coverage"])
        lo, hi, malformed = coverage_intervals([(lo, hi), new])
        if malformed:
            raise ValueError("cached coverage is not sorted and disjoint")
        cache["coverage"] = [lo.tolist(), hi.tolist()]
    cache["parts"][name] = identity + [state]


def totals(cache):
    """Symbol-hours, hours inside recorded coverage and counted UTC days, from the cached runs."""

    def intervals(pair):
        """Sorted, disjoint int64 intervals as written here; anything else is damage."""
        lo, hi = (np.asarray(x, dtype=np.int64) for x in pair)
        if _valid_intervals((lo, hi)) is None:
            raise ValueError("cached intervals are not sorted and disjoint")
        return lo, hi

    cv_lo, cv_hi = intervals(cache["coverage"])
    hours, known, day_ms = [], [], {}
    for symbol in sorted(cache["runs"]):
        lo, hi = intervals(cache["runs"][symbol])
        # Rounded per symbol and then summed, as `ticks status` prints its total.
        hours.append(round(float((hi - lo).sum()) / HOUR_MS, 2))
        known.append(round(float(_covered_ms(cv_lo, cv_hi, lo, hi).sum()) / HOUR_MS, 2))
        run_day_ms(lo, hi, day_ms)
    days = counted_days(day_ms)
    return dict(
        symbol_hours=round(sum(hours), 2),
        known_hours=round(sum(known), 2),
        days=len(days),
        symbols=len(cache["runs"]),
        first_day=_day(days[0]) if days else None,
        last_day=_day(days[-1]) if days else None,
    )


def _day(index):
    return time.strftime("%Y-%m-%d", time.gmtime(index * DAY_MS / 1000))


def _measure(directory, cache, listed, identities, max_parts, time_budget_s, clock, started):
    """Read up to the bounded number of new parts into `cache`, store it, and total it."""
    # A part that changed or vanished cannot be taken out of the merged runs: start again.
    if any(name not in identities or identities[name] != entry[:2] for name, entry in cache["parts"].items()):
        cache = _empty_cache()
    failing = {
        name: entry
        for name, entry in cache["failing"].items()
        if name in identities and identities[name] == entry[:2]
    }
    dirty = failing != cache["failing"]
    cache["failing"] = failing
    todo = [name for name in sorted(identities) if name not in cache["parts"]]
    read = transient = 0
    for name in todo:
        if read + transient >= max_parts or (time_budget_s is not None and clock() - started > time_budget_s):
            break
        try:
            summary = _summarize(listed[name])
        except OSError:
            transient += 1
            dirty = True
            attempts = failing.get(name, [0, 0, 0])[2] + 1
            if attempts < FAILURE_ATTEMPTS:
                failing[name] = identities[name] + [attempts]  # Read again on a later call.
                continue
            failing.pop(name, None)
            summary = None  # Given up until the part's size or modification time changes.
        else:
            if failing.pop(name, None):
                dirty = True
        _add(cache, name, identities[name], summary)
        read += 1
    result = totals(cache)
    if read or dirty:
        _write_cache(directory, cache)
    return cache, result, read, transient


def update(directory, *, max_parts=MAX_PARTS, time_budget_s=SECONDS, clock=time.monotonic, at_ms=None):
    """Read parts not yet read (bounded), store the cache, return the progress summary.

    Returns None when the directory does not exist: nothing has been measured.
    """
    directory = os.fspath(directory)
    if not os.path.isdir(directory):
        return None
    started = clock()
    listed = {p.name: p for p in part_files(directory)}
    identities = {}
    for name, path in listed.items():
        try:
            identities[name] = _identity(path)
        except FileNotFoundError:
            continue

    def measure(cache):
        return _measure(directory, cache, listed, identities, max_parts, time_budget_s, clock, started)

    try:
        cache, out, read, transient = measure(_load_cache(directory))
    except OSError:
        raise  # Writing the cache failed: reported by the caller, not hidden by a rebuild.
    except Exception:  # The cached data cannot be used: discard it and rebuild from the parts.
        cache, out, read, transient = measure(_empty_cache())
    states = [entry[2] for entry in cache["parts"].values()]
    pending = len(identities) - len(cache["parts"])
    return dict(
        at_ms=int(time.time() * 1000) if at_ms is None else at_ms,
        state="MEASURED" if not pending else "MEASURING",
        **out,
        parts=len(identities),
        parts_read=len(states),
        unreadable_parts=states.count("unreadable"),
        parts_coverage_malformed=states.count("coverage_malformed"),
        parts_pending=pending,
        parts_read_now=read,
        parts_failed_now=transient,
        target_symbol_hours=RERUN_SYMBOL_HOURS,
        target_days=RERUN_DAYS,
        symbol_hours_met=out["symbol_hours"] >= RERUN_SYMBOL_HOURS,
        days_met=out["days"] >= RERUN_DAYS,
        rerun_point_reached=out["symbol_hours"] >= RERUN_SYMBOL_HOURS and out["days"] >= RERUN_DAYS,
    )
