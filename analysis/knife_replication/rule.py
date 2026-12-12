"""Replication of the one-hour knife catch on fresh symbols, declared before it was run.

Why this rule: on the twelve primary symbols the core intraday `knife_catch` was the only
scanner family above a coin flip at every target size (54.9% reaching +1R before -1R in
the test sample, 468 setups), and still not accepted: its net result after costs was
-0.03R and its hit rate was short of the bar. It was singled out after the results were
seen, so that record proves nothing. This run asks whether it holds on symbols that
played no part in noticing it.

Declared rules, both on CORE_INTRADAY `knife_catch`, exactly as the scanner builds it:

    as_published -- market entry at the next bar, the published stop and target.
    maker_close  -- a resting order at the setup bar's close, maker fee on entry.

Nothing else is a candidate. The replay also produces the mirrored and pullback-entry
variants; they are printed and cannot be accepted here.

Symbols: `acceptance.REPLICATION_SYMBOLS`, the 48 perpetuals fixed on 2026-11-27 as the
fresh set. They were replayed once before, for the swing horizon only; no knife catch
result has been computed on them. Data: their stored five-minute candles, the most
recent 365 days, which is the span the core intraday horizon always replays.

Protocol: identical to `bybit_flow.acceptance`. Next-bar entry, R is the stop distance,
a bar touching both barriers counts as the stop, 15 bps round-trip cost, first 75% of
the period as the test sample and the last 25% held out. ACCEPTED only by
`acceptance.verdict`. The significance bar counts every rule tried so far, 150, plus
these two.

Run once (about half an hour on three worker processes):

    python analysis/knife_replication/rule.py
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

HORIZON, FAMILY = "CORE_INTRADAY", "knife_catch"
DECLARED = ("as_published", "maker_close")
COST_BPS = 15.0
PRIOR_RULES, NEW_RULES = 150, len(DECLARED)
CANDLES = ROOT / "analysis" / "backtest" / "candles-replication"
ROWS = ROOT / "analysis" / "backtest" / "rows-knife-replication.json"


def main():
    from bybit_flow import acceptance

    rows, errors = acceptance.run(
        acceptance.REPLICATION_SYMBOLS.split(","), CANDLES, 3, (HORIZON,), families=(FAMILY,)
    )
    rows = [r for r in rows if r["horizon"] == HORIZON and r["family"] == FAMILY]
    ROWS.write_text(json.dumps(rows))
    report = acceptance.evaluate(rows, COST_BPS, errors, tried=PRIOR_RULES + NEW_RULES)
    print(f"symbols {len(report['symbols'])}, setups {report['candidates']}, replay errors {errors}")
    print(f"required z after {report['rules_tried']} rules: {report['z_required']}")
    for name, segment in sorted(report["segments"].items()):
        declared = segment["variant"] in DECLARED
        print(f"\n{name}: {segment['verdict'] if declared else 'not a candidate'}")
        for label in ("test", "holdout"):
            s = segment[label]
            print(
                f"  {label:8} n {s['n']:5}  hit {s['hit_rate']:.4f}  z {s['z']:6.2f}"
                f"  net R {s['plan_net_r']:+.4f}  lower {s['plan_net_r_lower']}  days {s['days']}"
            )


if __name__ == "__main__":
    main()
