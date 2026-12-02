"""Compact, durable copy of the recorded ticks that research rules need.

The recorder keeps raw segments only until the disk budget is reached (about a
day and a half of market time). This script reads the segments read-only and
appends what a tick-level rule needs to small files that survive that pruning:

    tr|venue|symbol  every public trade: time, price, signed quantity (+ = buyer aggressor)
    lq|venue|symbol  liquidations: time, signed notional (+ = shorts liquidated, - = longs)
    oi|symbol        Binance open interest as polled: time, contracts
    fr|venue|symbol  order-book frames: time, mid, resting notional within 5/10/25 bps per side

It never writes to the research volume. It is incremental: `state.json` holds the
last segment already digested, and each run writes new part files only.

    docker run --rm -v bybitflow_research-data:/app/data:ro \
        -v <repo>/analysis:/work --entrypoint python bybitflow-desk \
        /work/insilico/tick_digest.py /work/ticks
"""

import array
import collections
import json
import os
import sys
import zlib

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

SEGMENTS = os.environ.get("FLOW_SEGMENTS", "/app/data/segments")
PART_FILES = 1500  # segments per part file; bounds memory.
SKIP_NEWEST = 3  # the recorder may still be writing these.
COLUMNS = [
    "source",
    "exchange",
    "kind",
    "symbol",
    "event_ms",
    "trade_id",
    "side",
    "price",
    "quantity",
    "payload",
]
FRAME_SOURCES = {"liquidity/frame": "bybit", "native/binance/liquidity/frame": "binance"}
BINANCE_LIQUIDATION = "native/binance/liquidation"
BINANCE_OI = "raw/binance/rest/fapi/v1/openInterest"


class Part:
    def __init__(self):
        self.trades = collections.defaultdict(
            lambda: (array.array("q"), array.array("d"), array.array("d"), array.array("q"))
        )
        self.liquidations = collections.defaultdict(lambda: (array.array("q"), array.array("d")))
        self.oi = collections.defaultdict(lambda: (array.array("q"), array.array("d")))
        self.frames = collections.defaultdict(lambda: (array.array("q"), array.array("d")))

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
        wanted = pc.is_in(source, value_set=_SOURCES)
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

    def save(self, path):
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
        np.savez_compressed(path + ".tmp.npz", **out)
        os.replace(path + ".tmp.npz", path)
        return sum(len(v[0]) for v in self.trades.values())


_SOURCES = None


def main():
    global _SOURCES
    import pyarrow as pa

    _SOURCES = pa.array(list(FRAME_SOURCES) + [BINANCE_LIQUIDATION, BINANCE_OI])
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    state_file = os.path.join(out, "state.json")
    state = json.load(open(state_file)) if os.path.exists(state_file) else {"last": ""}
    names = sorted(f[: -len(".parquet")] for f in os.listdir(SEGMENTS) if f.endswith(".parquet"))
    names = [n for n in names[:-SKIP_NEWEST] if n > state["last"]]
    names = [n for n in names if os.path.exists(os.path.join(SEGMENTS, n + ".manifest.json"))]
    print(len(names), "new segments", flush=True)
    for start in range(0, len(names), PART_FILES):
        chunk = names[start : start + PART_FILES]
        part, unreadable = Part(), 0
        for n in chunk:
            try:
                part.add(pq.read_table(os.path.join(SEGMENTS, n + ".parquet"), columns=COLUMNS))
            except Exception as exc:  # A segment pruned or damaged mid-read is a gap, not a failure.
                unreadable += 1
                print("skipped", n, type(exc).__name__, flush=True)
        path = os.path.join(out, f"part-{chunk[0].split('-')[0]}-{chunk[-1].split('-')[0]}.npz")
        trades = part.save(path)
        state = {"last": chunk[-1]}
        json.dump(state, open(state_file + ".tmp", "w"))
        os.replace(state_file + ".tmp", state_file)
        print(
            os.path.basename(path),
            len(chunk),
            "segments,",
            trades,
            "trades,",
            unreadable,
            "unreadable",
            flush=True,
        )


if __name__ == "__main__":
    main()
