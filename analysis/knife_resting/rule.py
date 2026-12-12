"""The one-hour knife catch traded with resting orders, declared before it was run.

Where this comes from. The core intraday `knife_catch` reached +1R before -1R in 56.2% of
1,568 setups on symbols that played no part in finding it (docs/ACCEPTANCE.md). That
direction is worth about 0.12R per trade at a 1:1 exit, and a market order in and out
costs most of it. Tabulating the two spent samples showed that a wider stop does not
help here (the hit rate falls as the stop widens), so the only honest way to keep the
lean and pay less is the way the orders are placed.

Declared rule, one, on CORE_INTRADAY `knife_catch` exactly as the scanner builds it:

    resting_1r -- enter with a resting order at the setup bar's close (as the existing
                  `maker_close` variant: price must trade through it within one setup
                  bar, or there is no trade). Leave a resting order at +1R and the
                  published stop at -1R. No time limit. The target counts only when
                  price trades through it; a bar touching both counts as the stop.
                  Costs: 2 bps maker on entry, 2 bps maker on a target exit, 7.5 bps
                  (taker fee plus slippage) on a stop exit.

Data never used for this family at this horizon: the core intraday replay only ever
reads the most recent 365 days of a symbol's candles. The 12 primary and 48 replication
symbols have three years on disk, so the two years before that are unseen. Each is
replayed as its own 365-day window by cutting the candle files at the window's end.
No download. The test sample and the hold-out are the first 75% and the last 25% of
those two years, by time.

Protocol: `bybit_flow.acceptance` unchanged. ACCEPTED only by `acceptance.verdict`. The
significance bar counts every rule tried so far, 152, plus this one.

Power, stated in advance: on the spent replication sample this rule would have netted
about +0.06R with a day-clustered lower bound of -0.06R on 1,500 setups; about 6,400
test setups are needed for a lower bound above zero at that mean. Two years on 60
symbols should give roughly 5,000. A real edge of that size may therefore still be
rejected; an ACCEPTED verdict needs it to be larger or steadier than it looked.

Run once (about an hour on three worker processes):

    python analysis/knife_resting/rule.py

`--dry SYMBOL` builds the windows for one symbol and prints counts only.
"""

import argparse
import json
import sys
from multiprocessing import Pool
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bybit_flow import acceptance  # noqa: E402

HORIZON, FAMILY, RULE = "CORE_INTRADAY", "knife_catch", "resting_1r"
MAKER_BPS, STOP_EXIT_BPS = 2.0, 7.5
PRIOR_RULES, NEW_RULES = 152, 1
YEAR_MS = 365 * acceptance.DAY_MS
BACKTEST = ROOT / "analysis" / "backtest"
SOURCES = (BACKTEST / "candles", BACKTEST / "candles-replication")
WINDOWS = {"year-1": 2, "year-2": 1}  # Years cut from the end of each candle file.
ROWS = BACKTEST / "rows-knife-resting.json"
_maker_entry = acceptance.maker_entry


def resting(rows, start, signal, sign, offset, wait_bars, hold_ms, taker_side=None):
    """`maker_entry`, plus the 1R outcome of the same fill with a resting target."""
    filled = _maker_entry(rows, start, signal, sign, offset, wait_bars, hold_ms, taker_side)
    if filled is None or offset != 0.0:
        return filled
    limit = signal.entry
    risk = sign * (limit - signal.stop)
    for j in range(start, min(start + wait_bars, len(rows) - 2)):
        _t, _o, high, low = rows[j][:4]
        if not ((low < limit) if sign > 0 else (high > limit)):
            continue
        stopped = (low <= signal.stop) if sign > 0 else (high >= signal.stop)
        filled["strict_1r"] = (
            ("DN", -1)
            if stopped
            else acceptance.first_touch(rows, j + 1, limit, sign, 1, 1, risk, strict_target=True)
        )
        break
    return filled


def patch():
    acceptance.maker_entry = resting


def symbols():
    wanted = acceptance.DEFAULT_SYMBOLS.split(",") + acceptance.REPLICATION_SYMBOLS.split(",")
    found = {}
    for source in SOURCES:
        meta = json.loads((source / "_meta.json").read_text())
        for symbol in wanted:
            if symbol in meta and (source / (symbol + ".json")).exists():
                found.setdefault(symbol, (source, meta[symbol]))
    return found


def window(name, years, chosen):
    """A candle directory holding each symbol's history up to `years` before its end."""
    directory = BACKTEST / ("candles-knife-" + name)
    directory.mkdir(parents=True, exist_ok=True)
    meta = {}
    for symbol, (source, info) in chosen.items():
        rows = json.loads((source / (symbol + ".json")).read_text())
        rows = [r for r in rows if r[0] < rows[-1][0] - years * YEAR_MS]
        if len(rows) < 60 * 288:
            continue
        (directory / (symbol + ".json")).write_text(json.dumps(rows))
        meta[symbol] = info
    (directory / "_meta.json").write_text(json.dumps(meta))
    return directory, sorted(meta)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry")
    args = parser.parse_args()
    chosen = symbols()
    if args.dry:
        chosen = {args.dry: chosen[args.dry]}
    rows, errors = [], 0
    with Pool(1 if args.dry else 3, initializer=patch) as pool:
        for name, years in WINDOWS.items():
            directory, names = window(name, years, chosen)
            jobs = [(s, str(directory), (HORIZON,), None, (FAMILY,)) for s in names]
            for symbol, out, failed in pool.imap_unordered(acceptance.replay_symbol, jobs):
                rows += [r for r in out if r["horizon"] == HORIZON and r["family"] == FAMILY]
                errors += failed
                print(f"{name} {symbol}: {len(out)} candidates, {failed} errors", flush=True)
    for row in rows:
        filled = row.get("maker_close")
        if filled and "strict_1r" in filled:
            label = filled["strict_1r"][0]
            row[RULE] = dict(
                even=filled["strict_1r"],
                plan=[label, 1.0 if label == "UP" else -1.0 if label == "DN" else 0.0],
                stop_bps=filled["stop_bps"],
                cost_bps=MAKER_BPS + (MAKER_BPS if label == "UP" else STOP_EXIT_BPS),
            )
    filled = [r for r in rows if RULE in r]
    if args.dry:
        print(f"setups {len(rows)}, filled by the resting order {len(filled)}, errors {errors}")
        return
    ROWS.write_text(json.dumps(rows))
    report = acceptance.evaluate(
        [{k: v for k, v in r.items() if k == RULE or not isinstance(v, dict)} for r in filled],
        15.0,
        errors,
        tried=PRIOR_RULES + NEW_RULES,
    )
    print(f"symbols {len(report['symbols'])}, setups {len(rows)}, filled {len(filled)}, errors {errors}")
    print(f"required z after {report['rules_tried']} rules: {report['z_required']}")
    for name, segment in sorted(report["segments"].items()):
        print(f"\n{name}: {segment['verdict']}")
        for label in ("test", "holdout"):
            s = segment[label]
            print(
                f"  {label:8} n {s['n']:5}  hit {s['hit_rate']:.4f}  z {s['z']:6.2f}"
                f"  net R {s['plan_net_r']:+.4f}  lower {s['plan_net_r_lower']}  days {s['days']}"
            )


if __name__ == "__main__":
    main()
