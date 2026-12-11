"""A cap on cost relative to risk, declared before it was run.

Idea: the scanner's setups pay a fixed round-trip cost of 15 bps whatever the stop
distance, so a tight stop pays a large share of its risk in costs (0.5R at a 30 bps
stop, 0.1R at 150 bps). The rule keeps only setups whose cost is at most 0.10R.

Declared rule, one per scanner horizon, all setup families pooled, entries and plans
exactly as published:

    cost_cap_010 -- keep a setup only if its planned stop distance is at least
                    150 bps of the entry price (15 bps cost / 150 bps = 0.10R).

The threshold comes from that arithmetic and is the only one tried. Three rules:
SHORT_INTRADAY, CORE_INTRADAY and SWING.

Protocol: identical to `bybit_flow.acceptance`. Same replay rows, same next-bar entry,
same plan outcomes, 15 bps cost, a bar touching both barriers counts as the stop.
The test sample and the hold-out are the ones the scanner's own rules were split
into (first 75% and last 25% of each horizon, cut on all setups, not on the kept
ones), so the hold-out is the same unseen period. A rule is ACCEPTED only by
`acceptance.verdict`: test hit rate above 50% by the required z, test net R with a
day-clustered lower bound above zero, and a hold-out that agrees.

The significance bar counts every rule tried so far: 101 in the shipped report, 26
candle rules and 20 tick rules in `analysis/insilico`, plus the three here.

What was seen before this declaration: the test sample had been tabulated by stop
width (hit rate about 50% in every stop quintile; cost falling from 0.55R to 0.08R).
That table is why the rule exists. The hold-out had not been looked at. Because the
acceptance criteria require a directional edge, a rule that only lowers cost is
expected to fail them; the run states by how much.

Run once:

    python analysis/cost_cap/rule.py --rows analysis/backtest/rows-insilico.json

`--rows` is a saved list of replay rows. Without it the replay is run first from the
candle store (`bybit-flow acceptance run` describes the download), which takes about
ninety minutes.
"""

import argparse
import json
import statistics as st
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

RULE = "cost_cap_010"
MIN_STOP_BPS = 150.0
COST_BPS = 15.0
PRIOR_RULES, NEW_RULES = 147, 3


def kept(row):
    return row["stop_bps"] >= MIN_STOP_BPS


def main():
    from bybit_flow import acceptance

    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=Path)
    parser.add_argument("--candles", type=Path, default=ROOT / "analysis" / "backtest" / "candles")
    args = parser.parse_args()
    if args.rows:
        rows = json.loads(args.rows.read_text())
    else:
        rows, _ = acceptance.run(acceptance.DEFAULT_SYMBOLS.split(","), args.candles)
    rows = [r for r in rows if r["horizon"] in acceptance.HORIZONS]
    test, holdout = acceptance.split(rows)
    z_required = round(st.NormalDist().inv_cdf(1 - 0.05 / (PRIOR_RULES + NEW_RULES)), 2)
    print(f"{RULE}: stop distance >= {MIN_STOP_BPS:g} bps, cost {COST_BPS:g} bps")
    print(f"required z after {PRIOR_RULES + NEW_RULES} rules: {z_required}")
    for horizon in acceptance.HORIZONS:
        part = [
            [r for r in sample if r["horizon"] == horizon and (cap is None or kept(r))]
            for sample in (test, holdout)
            for cap in (None, True)
        ]
        everything, capped, held_all, held_capped = (
            acceptance.summarize(p, "as_published", COST_BPS) for p in part
        )
        print(f"\n{horizon}: {acceptance.verdict(capped, held_capped, z_required)}")
        for label, s in (
            ("test, all setups", everything),
            ("test, capped", capped),
            ("hold-out, all setups", held_all),
            ("hold-out, capped", held_capped),
        ):
            print(
                f"  {label:22} n {s['n']:6}  hit {s['hit_rate']:.4f}  z {s['z']:6.2f}"
                f"  net R {s['plan_net_r']:+.4f}  lower {s['plan_net_r_lower']}  days {s['days']}"
            )


if __name__ == "__main__":
    main()
