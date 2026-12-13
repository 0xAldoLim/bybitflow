"""Compact, durable copy of the recorded ticks that research rules need.

The recorder keeps raw segments only until the disk budget is reached (about a
day and a half of market time). The digest reads the segments read-only and
appends what a tick-level rule needs to small files that survive that pruning:

    tr|venue|symbol  every public trade: time, price, signed quantity (+ = buyer aggressor)
    lq|venue|symbol  liquidations: time, signed notional (+ = shorts liquidated, - = longs)
    oi|symbol        Binance open interest as polled: time, contracts
    fr|venue|symbol  order-book frames: time, mid, resting notional within 5/10/25 bps per side
    gp|venue|symbol  recording gaps for trades: `t` the marker row's time, and `from`, `to`
                     the window of the loss (same length, sorted by `from`). Markers are
                     `control/gap` rows (dropped events, disconnects, malformed input) and
                     `control/source_change` rows (the market source switched; symbol `*`).
                     A marker is written when a loss is noticed or begins. When the
                     recorder states the loss (`gap_start_ms`/`gap_end_ms`) that window is
                     used; otherwise the window is the silence before the marker
                     (STREAM_SILENCE_MS) plus the resume tail after it (RESUME_MS).
                     Symbol `*` when it applies to every symbol of the venue.
    bg|venue|symbol  order-book gaps (`control/book_gap`): time of each marker. The depth
                     book for that symbol was reset; trades were not affected.
    cv|from, cv|to   recording coverage: receipt-time intervals of continuously digested
                     segments in the part. An interval continuing from the previous part
                     starts exactly at that part's last `cv|to`, so contiguous coverage
                     touches across parts and a hole never does.
    cv|gap_ms        the coverage rule in force (one value): consecutive segments whose
                     receipts are at most this many ms apart form one interval
                     Parts written before these keys existed lack them.

It is incremental: `state.json` holds the last segment already digested, and each
run writes new `part-<first>-<last>.npz` files only. The state names the part it
is about to publish before the part is written and advances only after the part
is in place, so an interrupted run is either adopted or redone, never duplicated.
Segments pruned before they were digested are a gap: they are reported, never filled,
and the gap record is kept in `state.json` so a later call cannot erase it. One run
at a time holds an output directory through a lock file.

Integrity. When a segment's manifest states `parquet_sha256`, the parquet is read
once, hashed while it is read, and its rows are used only if the hash matches. A
mismatch is unreadable at once (the bytes are wrong, nothing transient): no row of
it enters a part, its interval stays a hole, and it is counted in
`checksum_mismatch_total` as well as `unreadable_total`. Segments recorded before
the key existed are digested as before and counted in `unverified_total`, never as
verified. Each part's SHA-256 and size are written into the pending state before
the part is moved into place, so a published part always has its hash recorded in
`part_sha256`; a part without one (written before this record existed) is unverified.
"""

import array
import collections
import hashlib
import json
import os
import re
import time
import zlib

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PART_SEGMENTS = 1500  # segments per part file for a manual run; bounds memory.
SKIP_NEWEST = 3  # the recorder may still be writing these.
# A disconnect is noticed only when a receive times out, so a marker stamped at that time
# can follow the last received data by up to the longest receive timeout of a trade stream:
# 35 s for Bybit (streams.py) and Binance market data (native_streams.py); OKX uses 20 s.
STREAM_SILENCE_MS = 35_000
# A marker without a stated window may begin a loss that lasts until the stream is
# subscribed again: after a disconnect the stream backs off up to about 60 s before
# reconnecting, and "subscription stopped" marks the start of a loss. Rather than track
# subscriptions, such a marker covers this long after its row time. The reader already
# treats more than 120 s without Binance trades as a break in recording, so a longer loss
# is caught by that rule and any shorter loss after a marker falls inside this tail. The
# cost is up to two extra minutes dropped per disconnect, which is the safe side.
RESUME_MS = 120_000
GAP_THRESHOLD_MS = 60_000  # reported gaps: a jump between consecutive segment ids above this.
COVERAGE_GAP_MS = 60_000  # coverage: receipts of consecutive segments this close are continuous.
# A segment failing with an error that may be transient is retried on this many separate
# runs before it is recorded as unreadable and skipped. MemoryError never counts.
FAILURE_ATTEMPTS = 3
LOCK = ".digest.lock"
# A run refreshes its lock after every segment and an automatic call stops after a short
# time budget; a lock untouched this long belongs to a killed run.
LOCK_STALE_MS = 5 * 60_000
# Cumulative gap and unreadable-segment record kept in state.json; older state files
# load these as zero/None.
PERSISTENT_FIELDS = dict(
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
    # Source check: segments whose parquet matched the manifest's `parquet_sha256`, did not
    # match it (also counted unreadable) or were digested without one (recorded before the key).
    verified_total=0,
    checksum_mismatch_total=0,
    last_checksum_mismatch=None,
    last_checksum_mismatch_ms=None,
    unverified_total=0,
)
# Carried between runs: the open coverage interval's end and the segment it last covered,
# and the SHA-256 and size of every part this directory published ({name: {sha256, bytes}}).
CARRIED_FIELDS = dict(coverage_to_ms=None, coverage_segment=None, part_sha256=None)
STATE_FIELDS = PERSISTENT_FIELDS | CARRIED_FIELDS
COLUMNS = [
    "source",
    "exchange",
    "kind",
    "symbol",
    "event_ms",
    "receipt_ms",
    "trade_id",
    "side",
    "price",
    "quantity",
    "payload",
]
FRAME_SOURCES = {"liquidity/frame": "bybit", "native/binance/liquidity/frame": "binance"}
BINANCE_LIQUIDATION = "native/binance/liquidation"
BINANCE_OI = "raw/binance/rest/fapi/v1/openInterest"


HASH_CHUNK = 1 << 20  # bytes read and hashed at a time
HEX64 = re.compile(r"[0-9a-fA-F]{64}")  # a SHA-256 as hexdigest() writes it


class OutputUnavailable(OSError):
    """The digest output directory cannot be created or written."""


class SourceChecksumMismatch(ValueError):
    """A segment's parquet bytes differ from the manifest's `parquet_sha256`."""


# `_read` outcome of a segment whose parquet failed its manifest hash.
MISMATCH = "checksum_mismatch"


class Part:
    def __init__(self):
        self.sources = pa.array(list(FRAME_SOURCES) + [BINANCE_LIQUIDATION, BINANCE_OI])
        self.trades = collections.defaultdict(
            lambda: (array.array("q"), array.array("d"), array.array("d"), array.array("q"))
        )
        self.liquidations = collections.defaultdict(lambda: (array.array("q"), array.array("d")))
        self.oi = collections.defaultdict(lambda: (array.array("q"), array.array("d")))
        self.frames = collections.defaultdict(lambda: (array.array("q"), array.array("d")))
        self.gaps = collections.defaultdict(lambda: (array.array("q"), array.array("q"), array.array("q")))
        self.book_gaps = collections.defaultdict(lambda: (array.array("q"),))

    def stores(self):
        return (self.trades, self.liquidations, self.oi, self.frames, self.gaps, self.book_gaps)

    def add(self, table):
        kind = table["kind"]
        source = table["source"]
        trades = table.filter(pc.equal(kind, "trade")).select(
            ["exchange", "symbol", "event_ms", "side", "price", "quantity", "trade_id"]
        )
        for venue, symbol, t, side, price, quantity, trade_id in zip(
            *(c.to_pylist() for c in trades.columns)
        ):
            if not price or not quantity or t is None:
                continue
            ts, ps, qs, ids = self.trades[f"{venue}|{symbol}"]
            ts.append(t)
            ps.append(float(price))
            qs.append(float(quantity) if side == "Buy" else -float(quantity))
            ids.append((t << 20) ^ (zlib.crc32((trade_id or "").encode()) & 0xFFFFF))
        liq = table.filter(pc.equal(kind, "liquidation")).select(
            ["exchange", "symbol", "event_ms", "side", "price", "quantity"]
        )
        for venue, symbol, t, side, price, quantity in zip(*(c.to_pylist() for c in liq.columns)):
            if not price or not quantity or side not in ("liquidated_long", "liquidated_short"):
                continue
            ts, ns = self.liquidations[f"{venue}|{symbol}"]
            ts.append(t)
            ns.append(float(price) * float(quantity) * (1 if side == "liquidated_short" else -1))
        wanted = pc.is_in(source, value_set=self.sources)
        rest = table.filter(wanted).select(["source", "symbol", "event_ms", "payload"])
        for src, symbol, t, payload in zip(*(c.to_pylist() for c in rest.columns)):
            try:
                d = json.loads(payload)
            except (TypeError, ValueError):
                continue
            if src == BINANCE_LIQUIDATION:
                side = d.get("liquidated_side")
                if side in ("LONG", "SHORT") and d.get("notional"):
                    ts, ns = self.liquidations[f"binance|{symbol}"]
                    ts.append(int(d.get("event_ms") or t))
                    ns.append(float(d["notional"]) * (1 if side == "SHORT" else -1))
            elif src == BINANCE_OI:
                r = d.get("response") or {}
                if r.get("openInterest") and r.get("time"):
                    ts, vs = self.oi[symbol]
                    ts.append(int(r["time"]))
                    vs.append(float(r["openInterest"]))
            else:
                depth = d.get("depth") or {}
                if (
                    not d.get("available")
                    or not d.get("mid")
                    or not all(k in depth for k in ("5", "10", "25"))
                ):
                    continue
                ts, vs = self.frames[f"{FRAME_SOURCES[src]}|{symbol}"]
                ts.append(int(d.get("event_ms") or t))
                vs.append(float(d["mid"]))
                for k in ("5", "10", "25"):
                    vs.append(float(depth[k].get("bid") or 0.0))
                    vs.append(float(depth[k].get("ask") or 0.0))
        # Not recording gaps for trades: `control/subscribed` starts coverage and
        # `control/rotation` changes which symbols are followed; neither loses an event.
        wanted = pc.or_(
            pc.or_(pc.ends_with(source, "control/gap"), pc.ends_with(source, "control/source_change")),
            pc.ends_with(source, "control/book_gap"),
        )
        markers = table.filter(wanted).select(
            ["source", "exchange", "symbol", "event_ms", "receipt_ms", "payload"]
        )
        for src, venue, symbol, t, receipt, payload in zip(*(c.to_pylist() for c in markers.columns)):
            at = t if t is not None else receipt
            if at is None:
                continue
            key = f"{venue or _marker_venue(src, payload)}|{_marker_symbol(symbol)}"
            if src.endswith("control/book_gap"):
                (ts,) = self.book_gaps[key]
                ts.append(at)
                continue
            if src.endswith("control/source_change"):
                key = key.split("|")[0] + "|*"  # The whole venue's market data changed.
            ts, starts, ends = self.gaps[key]
            start, end = _marker_window(payload, at)
            ts.append(at)
            starts.append(start)
            ends.append(end)

    def mark(self):
        return [{key: [len(a) for a in arrays] for key, arrays in store.items()} for store in self.stores()]

    def rollback(self, mark):
        """Drop everything added since `mark`, so a failed segment leaves no partial rows."""
        for store, lengths in zip(self.stores(), mark):
            for key in [k for k in store if k not in lengths]:
                del store[key]
            for key, arrays in store.items():
                for a, n in zip(arrays, lengths[key]):
                    del a[n:]

    def trade_count(self):
        return sum(len(v[0]) for v in self.trades.values())

    def arrays(self):
        out = {}
        for key, (ts, ps, qs, ids) in self.trades.items():
            _, first = np.unique(np.frombuffer(ids, dtype=np.int64), return_index=True)
            keep = np.sort(first)
            t = np.frombuffer(ts, dtype=np.int64)[keep]
            order = np.argsort(t, kind="stable")
            out[f"tr|{key}|t"] = t[order]
            out[f"tr|{key}|p"] = np.frombuffer(ps, dtype=np.float64)[keep][order]
            out[f"tr|{key}|q"] = np.frombuffer(qs, dtype=np.float64)[keep][order].astype(np.float32)
        for name, store, width in (("lq", self.liquidations, 1), ("oi", self.oi, 1), ("fr", self.frames, 7)):
            for key, (ts, vs) in store.items():
                t = np.frombuffer(ts, dtype=np.int64)
                v = np.frombuffer(vs, dtype=np.float64).reshape(len(t), width)
                rows = np.unique(np.column_stack([t.astype(np.float64), v]), axis=0)
                out[f"{name}|{key}|t"] = rows[:, 0].astype(np.int64)
                out[f"{name}|{key}|v"] = rows[:, 1:].astype(np.float64 if name != "fr" else np.float32)
                if name == "fr":
                    out[f"{name}|{key}|mid"] = rows[:, 1]
        for key, columns in self.gaps.items():
            rows = np.unique(np.column_stack([np.frombuffer(c, dtype=np.int64) for c in columns]), axis=0)
            rows = rows[np.lexsort((rows[:, 0], rows[:, 2], rows[:, 1]))]  # By `from`.
            out[f"gp|{key}|t"], out[f"gp|{key}|from"], out[f"gp|{key}|to"] = (rows[:, i] for i in range(3))
        for key, (ts,) in self.book_gaps.items():
            out[f"bg|{key}|t"] = np.unique(np.frombuffer(ts, dtype=np.int64))
        return out


def _source_venue(source):
    """Venue of a recorder source: `native/<venue>/...` or `raw/<venue>/...`; else the Bybit wire."""
    if isinstance(source, str) and source.startswith(("native/", "raw/")):
        return source.split("/", 2)[1]
    return "bybit"


def _marker_venue(source, payload):
    """A gap marker without an exchange column: a malformed envelope names its own source."""
    try:
        original = json.loads(payload).get("original_envelope") or {}
        origin = original.get("source")
    except (AttributeError, TypeError, ValueError):
        origin = None
    return _source_venue(origin or source)


def _marker_window(payload, at):
    """The loss window a marker states, or the silence before its row time plus the resume tail."""
    try:
        stated = json.loads(payload)
    except (TypeError, ValueError):
        stated = None
    if isinstance(stated, dict):
        start, end = stated.get("gap_start_ms"), stated.get("gap_end_ms")
        if type(start) is int and type(end) is int and start <= end:
            return start, end
    return at - STREAM_SILENCE_MS, at + RESUME_MS


def _marker_symbol(symbol):
    return "*" if symbol in (None, "", "ALL") else symbol


def _stamp(name):
    """Recorder segment ids start with their flush time in milliseconds."""
    try:
        return int(name.split("-")[0])
    except (AttributeError, ValueError):
        return None


def _load_state(state_file):
    state = {"last": ""}
    if os.path.exists(state_file):
        with open(state_file) as f:
            state = json.load(f)
    return STATE_FIELDS | state


def persistent_fields(out, segments=None):
    """The durable record of an output directory, read-only: what is stuck and how far behind."""
    state_file = os.path.join(os.fspath(out), "state.json")
    if not os.path.exists(state_file):
        return {}
    state = _load_state(state_file)
    fields = {k: state[k] for k in PERSISTENT_FIELDS} | dict(last=state["last"] or None)
    if segments is not None:
        listed = [f[: -len(".parquet")] for f in os.listdir(segments) if f.endswith(".parquet")]
        newest, last = _stamp(max(listed)) if listed else None, _stamp(state["last"])
        fields["behind_ms"] = newest - last if newest is not None and last is not None else None
    return fields


def _unreadable(exc):
    """A corrupt, vanished or malformed segment is skipped at once; anything else may be transient."""
    if isinstance(exc, FileNotFoundError):
        return True
    if isinstance(exc, (OSError, MemoryError)):
        return False  # EIO, EACCES, ENOSPC, memory: retry the segment on a later run.
    return isinstance(exc, (pa.ArrowException, ValueError, TypeError, AttributeError, KeyError, IndexError))


def _manifest(segments, name):
    """The segment's manifest, or None when it is missing or not a JSON object."""
    try:
        with open(os.path.join(segments, name + ".manifest.json")) as f:
            manifest = json.load(f)
    except (FileNotFoundError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


def _expected_sha256(manifest):
    """The manifest's `parquet_sha256` when usable (64 hex digits), else None: not checked."""
    value = (manifest or {}).get("parquet_sha256")
    if isinstance(value, str) and HEX64.fullmatch(value):
        return value.lower()
    return None


def _verified_buffer(path, expected):
    """The file's bytes, read once in bounded chunks and hashed as they are read.

    Raises SourceChecksumMismatch when they differ from `expected`."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        size = os.fstat(f.fileno()).st_size
        data = bytearray(size)
        with memoryview(data) as view:
            got = 0
            while got < size:
                n = f.readinto(view[got : got + HASH_CHUNK])
                if not n:
                    break
                digest.update(view[got : got + n])
                got += n
        grew = f.read(1)
    if got != size or grew:
        # The file changed while it was read: not evidence of wrong bytes, so retried.
        raise OSError("segment changed size while it was read: " + str(path))
    if digest.hexdigest() != expected:
        raise SourceChecksumMismatch(path)
    return pa.py_buffer(data)


def _receipt_span(manifest):
    """The segment's recorded receipt interval from its manifest, or None when not stated."""
    if manifest is None:
        return None
    lo, hi = manifest.get("min_receipt_ms"), manifest.get("max_receipt_ms")
    if type(lo) is not int or type(hi) is not int or lo > hi:
        return None
    return lo, hi


def _directory_bytes(out):
    total = 0
    with os.scandir(out) as entries:
        for entry in entries:
            try:
                if entry.is_file(follow_symlinks=False) and entry.name != LOCK:
                    total += entry.stat(follow_symlinks=False).st_size
            except FileNotFoundError:
                continue
    return total


def _acquire(out):
    """Create the directory lock, replacing one abandoned by a killed run; None when held."""
    path = os.path.join(out, LOCK)
    for attempt in range(2):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                age = time.time() * 1000 - os.stat(path).st_mtime * 1000
            except FileNotFoundError:
                continue  # Released meanwhile.
            if attempt or age < LOCK_STALE_MS:
                return None
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            continue
        except OSError as exc:
            raise OutputUnavailable("tick digest lock cannot be created") from exc
        with os.fdopen(fd, "w") as f:
            json.dump(dict(pid=os.getpid(), started_ms=int(time.time() * 1000)), f)
        return path
    return None


def _heartbeat(lock):
    try:
        os.utime(lock)
    except OSError:
        pass


def _release(lock):
    try:
        os.remove(lock)
    except OSError:
        pass


def _remove_stale_temporaries(out):
    """Unpublished part files of an interrupted run; only this digest's own temporary names."""
    for name in os.listdir(out):
        if name.startswith(".part-") and name.endswith(".tmp"):
            try:
                os.remove(os.path.join(out, name))
            except OSError:
                pass


def _write_state(state_file, state):
    tmp = state_file + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, state_file)
    except OSError as exc:
        raise OutputUnavailable("tick digest state cannot be written") from exc


def _file_sha256(path):
    """SHA-256 and size of a file, read once in bounded chunks."""
    digest, size = hashlib.sha256(), 0
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(HASH_CHUNK), b""):
            digest.update(block)
            size += len(block)
    return dict(sha256=digest.hexdigest(), bytes=size)


def _discard(tmp):
    try:
        os.remove(tmp)
    except OSError:
        pass


def _prepare(path, arrays):
    """Write a part under its temporary name; return that name and the bytes' hash and size.

    The temporary name does not match `part-*.npz`, so readers never load a partial part."""
    tmp = os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".tmp")
    try:
        with open(tmp, "wb") as f:
            np.savez_compressed(f, **arrays)
            f.flush()
            os.fsync(f.fileno())
        return tmp, _file_sha256(tmp)
    except OSError as exc:
        _discard(tmp)
        raise OutputUnavailable("tick digest part cannot be written") from exc


def _publish(tmp, path):
    try:
        os.replace(tmp, path)
    except OSError as exc:
        _discard(tmp)
        raise OutputUnavailable("tick digest part cannot be written") from exc


def _recover(out, state_file, state):
    """Finish or discard a publication that a crash interrupted."""
    pending = state.get("pending")
    if not pending:
        return state
    if os.path.isfile(os.path.join(out, pending["part"])):
        # The part was replaced into place whole, so it holds exactly these segments.
        # Defaults first: a pending state written by an earlier release lacks newer fields.
        state = STATE_FIELDS | pending["state"]
    else:
        state = {k: v for k, v in state.items() if k != "pending"}
    _write_state(state_file, state)
    return state


def digest(
    segments,
    out,
    *,
    part_segments=PART_SEGMENTS,
    max_segments=None,
    gap_threshold_ms=GAP_THRESHOLD_MS,
    max_bytes=None,
    time_budget_s=None,
    clock=time.monotonic,
    at_ms=None,
    log=None,
):
    """Digest segments not yet digested from `segments` into `out`; return a summary.

    At most `max_segments` segments are read per call (all when None) and at most
    `part_segments` are held in memory at once. After `time_budget_s` seconds the
    segments read so far are published as a part and the call returns with `more`; the
    next call continues. When `out` holds `max_bytes` or more, nothing more is digested
    and the summary has `capped=True`; nothing is deleted. When another run holds `out`,
    nothing is read or written and the summary has `locked=True`. `gap_threshold_ms` only
    sets which jumps between segment ids are reported as gaps; coverage always uses
    COVERAGE_GAP_MS.
    """
    segments, out = os.fspath(segments), os.fspath(out)
    log = log or (lambda *args: None)
    try:
        os.makedirs(out, exist_ok=True)
    except OSError as exc:
        raise OutputUnavailable("tick digest output directory cannot be created") from exc
    state_file = os.path.join(out, "state.json")
    lock = _acquire(out)
    if lock is None:
        log("another digest holds", "the output directory")
        try:
            known = _load_state(state_file)
        except (OSError, ValueError):
            known = dict(PERSISTENT_FIELDS)
        return dict(locked=True, more=False, **{k: known.get(k) for k in PERSISTENT_FIELDS})
    try:
        _remove_stale_temporaries(out)
        return _run(
            segments,
            out,
            state_file,
            lock,
            part_segments=part_segments,
            max_segments=max_segments,
            gap_threshold_ms=gap_threshold_ms,
            max_bytes=max_bytes,
            time_budget_s=time_budget_s,
            clock=clock,
            at_ms=at_ms,
            log=log,
        )
    finally:
        _release(lock)


def _read(part, segments, name, state, state_file, log):
    """Add one segment whole; return (outcome, receipt span or None when not stated).

    The outcome is "verified" or "unverified" (the manifest states no usable
    `parquet_sha256`), False when the segment is unreadable and skipped, or MISMATCH
    when its parquet failed the manifest hash; no partial rows remain after either.
    A failure that may be transient aborts the run without advancing `last`, unless the
    same segment has already failed on FAILURE_ATTEMPTS - 1 earlier runs.
    """
    mark = part.mark()
    path = os.path.join(segments, name + ".parquet")
    try:
        manifest = _manifest(segments, name)
        expected = _expected_sha256(manifest)
        source = path if expected is None else pa.BufferReader(_verified_buffer(path, expected))
        part.add(pq.read_table(source, columns=COLUMNS))
        return ("unverified" if expected is None else "verified"), _receipt_span(manifest)
    except SourceChecksumMismatch:
        part.rollback(mark)
        log("skipped", name, "checksum mismatch")
        return MISMATCH, None  # Wrong bytes are not transient: never retried.
    except MemoryError:
        part.rollback(mark)
        raise  # The process, not the segment: always retried.
    except Exception as exc:
        part.rollback(mark)
        if not _unreadable(exc):
            attempts = state["failing_attempts"] + 1 if state["failing_segment"] == name else 1
            if attempts < FAILURE_ATTEMPTS:
                failing = dict(
                    failing_segment=name, failing_attempts=attempts, failing_error=type(exc).__name__
                )
                _write_state(state_file, state | failing)
                raise
            log("giving up on", name, "after", attempts, "runs")
        log("skipped", name, type(exc).__name__)
        return False, None


def _run(
    segments,
    out,
    state_file,
    lock,
    *,
    part_segments,
    max_segments,
    gap_threshold_ms,
    max_bytes,
    time_budget_s,
    clock,
    at_ms,
    log,
):
    started = clock()
    state = _recover(out, state_file, _load_state(state_file))
    started_after = state["last"]
    listed = sorted(f[: -len(".parquet")] for f in os.listdir(segments) if f.endswith(".parquet"))
    eligible = [n for n in listed[:-SKIP_NEWEST] if n > started_after]
    position = {n: i for i, n in enumerate(eligible)}
    names = [n for n in eligible if os.path.exists(os.path.join(segments, n + ".manifest.json"))]
    todo = names if max_segments is None else names[:max_segments]
    log(len(names), "new segments")
    size = _directory_bytes(out)
    capped = max_bytes is not None and size >= max_bytes
    summary = dict(
        locked=False,
        segments=0,
        unreadable=0,
        no_manifest=0,
        trades=0,
        parts=0,
        verified=0,
        checksum_mismatch=0,
        unverified=0,
    )
    gaps, gap_ms, previous, scanned = 0, 0, _stamp(started_after), 0
    done, out_of_time = 0, False
    # The open coverage interval, carried across parts and runs.
    cover_to, cover_segment = state["coverage_to_ms"], state["coverage_segment"]
    while done < len(todo) and not capped and not out_of_time:
        part, chunk, unreadable, intervals = Part(), [], [], []
        mismatched, checked = [], collections.Counter()
        while done < len(todo) and len(chunk) < part_segments:
            n = todo[done]
            # The listed segment just before this one, digested or not.
            before = eligible[position[n] - 1] if position[n] else started_after
            outcome, span = _read(part, segments, n, state, state_file, log)
            done += 1
            chunk.append(n)
            if outcome is False or outcome == MISMATCH:
                unreadable.append(n)
                if outcome == MISMATCH:
                    mismatched.append(n)
            else:
                checked[outcome] += 1
            if span is not None:
                lo, hi = span
                # Contiguous: the previous listed segment was covered, nothing unreadable or
                # manifest-less in between, and its receipts reach this one's.
                if cover_segment is not None and cover_segment == before and lo - cover_to <= COVERAGE_GAP_MS:
                    if intervals:
                        intervals[-1][1] = max(intervals[-1][1], hi)
                    else:
                        intervals.append([cover_to, max(cover_to, hi)])  # Touches the previous part.
                else:
                    # Never touch the previous interval across a break: the reader joins
                    # intervals within 1 ms, so keep at least 2 ms apart.
                    lo = lo if cover_to is None else max(lo, cover_to + 2)
                    if lo <= hi:
                        intervals.append([lo, hi])
                cover_to = max(hi, cover_to if cover_to is not None else hi)
                cover_segment = n
            _heartbeat(lock)
            if time_budget_s is not None and clock() - started > time_budget_s:
                out_of_time = True
                break
        arrays = part.arrays()
        trades = part.trade_count()
        del part
        times = [int(v.max()) for k, v in arrays.items() if k.endswith("|t") and len(v)]
        newest = max(times + [state.get("newest_event_ms") or 0]) or None
        arrays["cv|from"] = np.array([lo for lo, _ in intervals], dtype=np.int64)
        arrays["cv|to"] = np.array([hi for _, hi in intervals], dtype=np.int64)
        arrays["cv|gap_ms"] = np.array([COVERAGE_GAP_MS], dtype=np.int64)
        name = f"part-{chunk[0].split('-')[0]}-{chunk[-1].split('-')[0]}.npz"
        following = {k: state[k] for k in STATE_FIELDS} | dict(
            last=chunk[-1],
            newest_event_ms=newest,
            coverage_to_ms=cover_to,
            coverage_segment=cover_segment,
        )
        if following["failing_segment"] is not None and following["failing_segment"] <= chunk[-1]:
            following.update(failing_segment=None, failing_attempts=0, failing_error=None)
        if unreadable:
            following.update(
                unreadable_total=following["unreadable_total"] + len(unreadable),
                last_unreadable=unreadable[-1],
                last_unreadable_ms=_stamp(unreadable[-1]),
            )
        if mismatched:
            following.update(
                checksum_mismatch_total=following["checksum_mismatch_total"] + len(mismatched),
                last_checksum_mismatch=mismatched[-1],
                last_checksum_mismatch_ms=_stamp(mismatched[-1]),
            )
        following.update(
            verified_total=following["verified_total"] + checked["verified"],
            unverified_total=following["unverified_total"] + checked["unverified"],
        )
        # Jumps between consecutive listed segments this part passes over, manifest or not.
        while scanned < len(eligible) and eligible[scanned] <= chunk[-1]:
            stamp = _stamp(eligible[scanned])
            scanned += 1
            if previous is not None and stamp is not None and stamp - previous > gap_threshold_ms:
                gaps += 1
                gap_ms = max(gap_ms, stamp - previous)
                following.update(
                    gaps_total=following["gaps_total"] + 1,
                    gap_max_ms=max(following["gap_max_ms"], stamp - previous),
                    last_gap_from_ms=previous,
                    last_gap_to_ms=stamp,
                )
            previous = stamp if stamp is not None else previous
        path = os.path.join(out, name)
        _write_state(state_file, state | dict(pending=dict(part=name, state=following)))
        tmp, recorded = _prepare(path, arrays)
        del arrays
        # The part's hash is durable in the pending state before the part is moved into
        # place, so a crash after the move is adopted with its hash and a crash before it
        # discards both (the temporary file is removed by the next run).
        following = following | dict(part_sha256=dict(state["part_sha256"] or {}) | {name: recorded})
        try:
            _write_state(state_file, state | dict(pending=dict(part=name, state=following)))
        except BaseException:
            _discard(tmp)
            raise
        _publish(tmp, path)
        state = following
        _write_state(state_file, state)
        _heartbeat(lock)
        size = _directory_bytes(out)
        capped = max_bytes is not None and size >= max_bytes
        summary["segments"] += len(chunk)
        summary["unreadable"] += len(unreadable)
        summary["checksum_mismatch"] += len(mismatched)
        summary["verified"] += checked["verified"]
        summary["unverified"] += checked["unverified"]
        summary["trades"] += trades
        summary["parts"] += 1
        log(name, len(chunk), "segments,", trades, "trades,", len(unreadable), "unreadable")
    last = state["last"]
    # Segments passed over without a manifest are not read again; count them once.
    summary["no_manifest"] = sum(1 for n in eligible if n <= last) - summary["segments"]
    newest_listed = _stamp(listed[-1]) if listed else None
    last_stamp = _stamp(last)
    now = int(time.time() * 1000) if at_ms is None else at_ms
    summary.update(
        last=last or None,
        newest_event_ms=state.get("newest_event_ms"),
        behind_ms=newest_listed - last_stamp
        if newest_listed is not None and last_stamp is not None
        else None,
        # A stopped recorder leaves `behind_ms` small; the newest segment's age shows it.
        newest_segment_age_ms=now - newest_listed if newest_listed is not None else None,
        gaps=gaps,
        gap_ms=gap_ms,
        **{k: state[k] for k in PERSISTENT_FIELDS},
        capped=capped,
        size_bytes=size,
        cap_bytes=max_bytes,
        pending=len(names) - done,
        # A capped directory waits for its next due run; it is not polled again at once.
        more=len(names) > done and not capped,
    )
    return summary
