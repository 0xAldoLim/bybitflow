# Setup Score and qualification

Quality is a deterministic evidence score, not a calibrated win probability or
a daily percentile rank. The implemented `scoring.tier` bands are:

| Grade | Score |
|---|---|
| SSS | 95–100 |
| SS | 90 to below 95 |
| S | 85 to below 90 |
| A | 75 to below 85 |
| B | 65 to below 75 |
| C | 50 to below 65 |
| D | 35 to below 50 |
| E | 20 to below 35 |
| F | Below 20 |

With `FLOW_RESEARCH_ALERTS=true`, confirmed research setups across these bands
can be delivered. `FLOW_SSS_RESEARCH=true` alone is the narrower SSS-only opt-in.
Mandatory structure, liquidity, coverage, freshness, entry, risk, and applicable
production gates still apply. A rejected setup is not made eligible by its score;
the scorer marks its raw tier F and final qualification REJECTED.

## Current v2.2 rubric

New opportunities use `trade-validity-v22` and `bybitflow-v22-setup-1`.
The public headline is **Setup Score**, a deterministic quality assessment.
Evidence and Tradeability are internal supporting diagnostics:

```text
E = .30 Location + .25 Structure + .30 Mechanism + .15 Context
T = .30 FollowThrough + .30 TargetReachability + .20 StopGeometry + .20 Execution
base = .55 E + .45 T
raw = .75 base + .25 min(E, T)
SetupScore = round(min(raw, EvidenceConfidenceCap), 1)
```

Unknown components remain explicitly unknown and earn no invented favorable
credit. Gates remain separate from scores. Final delivery uses the current
executable quote and a frozen delivery snapshot. Existing grade bands and alert
options are unchanged; ranking never imposes a daily quota or top-N cap.

These are **RESEARCH-GROUNDED ASSUMPTIONS**, not fitted or proven alpha.
See [the full v2.2 definitions](V22_SETUP_QUALITY.md) for OFI, response,
capacity quantiles, target selection, stop viability, confidence and limitations.
Older setups retain their original score profile and lifecycle.

### Cost ceiling

A setup's estimated execution cost is measured against its risk: the current
cost per unit divided by the distance from the executable price to the stop.
When that fraction is above `FLOW_MAX_COST_RISK_FRACTION` (default `0.20`, so
costs above 0.20R), the Setup Score is capped at 49.9, the top of grade D, one
tier below C:

```text
SetupScore = min(SetupScore, 49.9)   when cost / risk > FLOW_MAX_COST_RISK_FRACTION
```

- The cap is defined against grade C, the default `FLOW_MIN_ALERT_TIER`. With a
  different minimum grade the cap stays at 49.9: under a minimum of D or lower,
  capped setups can still be delivered, graded D, and next to a delivered twin
  of the same plan they are labelled a setup confirmation.
- A cost exactly at the limit is not capped. A setup that already scores below
  49.9 is unchanged. Evidence and Tradeability are reported as computed.
- When the cost or the stop distance is unknown, no cap is applied and the
  setup records the ceiling state as `UNKNOWN`.
- `FLOW_MAX_COST_RISK_FRACTION=0` turns the ceiling off. Values from 0 to 1
  are accepted.
- A setup capped when it is confirmed keeps that grade and stays held, even if
  its cost later falls. A setup confirmed within the limit is checked again at
  the live check before delivery, and is held while its cost is above the
  limit. An alert that has already been delivered keeps its grade; its
  follow-up messages are unaffected.
- It compares the Setup Score only. With `FLOW_GRADE_SOURCE=outcome` the
  minimum grade is checked against the outcome grade, which the ceiling does
  not change.

A setup's `quality`, `raw_tier`, `v22.setup_score` and `v22.grade` are after
the ceiling. Each scored setup also carries its own `cost_ceiling` evidence
object (policy `setup-cost-ceiling-v1`) with the limit, the measured fraction,
the state (`APPLIED`, `WITHIN_LIMIT`, `UNKNOWN` or `DISABLED`) and
`score_before_ceiling`, the score before the cap. Forward-research records
(policy variants, score ablations, path jobs and the stored score used in the
score/outcome correlation) all use the score before the ceiling; when the cap
applied, the records say so next to the variants. When the cap applies,
the setup's limiting factors say so, and a setup held back only because of it
is counted in the daily status as "cost too high for the stop distance".

The ceiling limits cost drag. It is not evidence that any rule is profitable;
see [the acceptance test](ACCEPTANCE.md) for each rule's current verdict. The
reason for it is the replay finding that these entries are close to a coin
flip at every stop width, so the expected loss of an alert is roughly its cost
relative to its risk (see
[the cost cap section of the acceptance test](ACCEPTANCE.md#a-cap-on-cost-relative-to-risk-rejected-but-it-shows-where-the-loss-is)).
That section tested a different rule, a fixed minimum stop of 150 bps, and
rejected it as a profitable rule. This ceiling has not been through
`bybit-flow acceptance run`; it limits cost drag only.

### Delivery: minimum grade and minimum outcome grade

A new setup reaches Discord only when it passes two checks:

1. `FLOW_MIN_ALERT_TIER` (default `C`), against the Setup Score grade, or
   against the outcome grade when `FLOW_GRADE_SOURCE=outcome`. This check is
   unchanged, including the cost ceiling above.
2. `FLOW_MIN_OUTCOME_GRADE` (default `D`), against the setup's
   [outcome grade](ACCEPTANCE.md#outcome-grades): the average result after
   costs of comparable setups in the replay. `F` turns it off.

Both are checked when the setup is first considered, again after the live check
before delivery (before the alert claims an identity or records a delivery
attempt), and once more just before the card is posted. The outcome grade is
stored on the setup before its card is built, and later checks use that stored
grade, so the card shows the grade that decided. If no measured grade exists (no
model file, an unreadable one, a rule the model has not evaluated, or a model
error), the setup is held and a warning is logged once per cause.

A held setup is recorded once in the daily status. Gates and the first check
keep their reasons; a setup that fails only the outcome requirement is counted
as "measured outcome grade below the minimum", or as "outcome grade could not
be measured" when no measured grade exists. Related setups are checked one by
one: a held setup never joins another alert's group. An alert already delivered
is never re-checked; its updates and follow-up messages are unaffected.

The outcome grade is a replay measurement, not an accepted rule. The requirement
removes the setups measured as worst; it does not make any setup profitable.
With the current model no setup grades above D, so the default `D` delivers only
the best-measured group and any stricter value delivers nothing.

### Execution target and time exit

New setups choose TP1 under `execution-target-v2`: among the viable candidates
(minimum net RR, before TP2, not beyond the q90 movement capacity), the nearest
one in the best measured reach class, REACHABLE before STRETCH. With no measured
capacity the structural objective is kept. Setups recorded under
`execution-target-v1` keep their frozen target. The rule places the target; it
is not an accepted rule.

No score weight or gate rule changes, but the results do. The nearest viable
target has the least reward:risk margin above the minimum, so the unchanged
minimum net RR check at the current executable price fails sooner
(`RR_DEGRADED`) when price has moved from the planned entry towards the target:
fewer setups pass at chased prices. The Target Reachability component scores the
chosen, nearer TP1, which can change Setup Scores and grades. Neither effect is a
reason to loosen the minimum RR.

The card states how often a move of TP1's distance from the scored price
happened in comparable past holding windows, from the stored capacity quantiles.
That is a description of past price movement, not a win rate. The holding
deadline is the plan's time exit: when neither the stop nor TP1 is reached by
then, the plan ends at that price, and the follow-up message is titled "TIME
EXIT". The message says neither level was reached only when monitoring recorded a
price at the deadline and no TP1 touch; otherwise it says that is unknown. Any
price result at the time exit is an estimate from public prices, not an account
result.

When an entered setup is inside the last `FLOW_TIME_EXIT_WARNING_MINUTES` (default 15) of
its holding period, with neither the stop nor TP1 reached, a fresh monitored price and a
holding period after entry of at least twice that window, one "TIME EXIT SOON" follow-up
states the time exit and the last observed price against the planned entry as gross and
estimated net R. It is not an account result.

## Historical v2 / v2.1 rubric

Existing v2 `candidate-v20` plans use `bybitflow-v2-evidence-1`. The v2.1
plans use `bybitflow-v21-evidence-1` with the same weights, weakest-dimension
penalty and confidence cap. The versioned path component uses observed volume
concentration and obstacle strength instead of counting barrier references.

| Dimension | Weighted contribution | Evidence |
|---|---:|---|
| Location | 30% | Original structural reference, family-specific range geometry, covered volume-value location |
| Mechanism | 45% | Trusted executed aggression and actual price response, or defended absorption for reversal families; explicit independent-venue substitution |
| Trade offer | 25% | Accepted after-cost RR, costs relative to stop distance, stop/noise geometry, and distinct POC/HVN/AVWAP barriers to original TP1 |

```text
weighted = .30 × location + .45 × mechanism + .25 × trade_offer
raw = .80 × weighted + .20 × min(location, mechanism, trade_offer)
quality = min(raw, evidence_confidence)
```

Dimensions and confidence are on a 0–100 scale. The weakest dimension limits
quality; favorable context cannot erase an unsupported mechanism. Confidence
requires original-venue coverage, valid causal structure, accepted risk, and flow
confirmation. Optional profile and closed-event readiness can support confidence;
missing evidence cannot add points or redistribute weights. Size and event
direction share one modifier because both describe the same prints. Unknown or
opposing observations receive no favorable modifier.

The existing scanner families, beta/residual context, assessed asset facts,
funding/OI observations, execution costs, and V7/V8 gates remain in use. Their
old flat category points are not a second v2 score. Large prints do not identify
participants, and sampled liquidation acceleration alone never establishes a fade.
All coefficients are implementation inferences; predictive advantage is unvalidated.
See the [research ledger](v2/INSILICO_RESEARCH_LEDGER.md).

### Why v2 scores can be lower

V1 added seven category contributions. V2 weights three evidence dimensions and
then applies a weakest-dimension adjustment. Strong flow and reward/risk therefore
cannot fully compensate for weak location. The grade cutoffs are unchanged, but
a historical B and a v2 D are scores under different rubrics, not evidence that
win probability fell by the difference between them.

Unavailable volume profiles earn no value-location or clear-path credit. The
intraday profile needs 30 minutes of continuously retained native executions;
the swing profile needs four hours. Restarting or losing continuity can restart
warm-up. Window completeness and the bounded profile-worker capacity also apply,
so elapsed runtime alone does not guarantee a usable profile. A one-minute flow
window can be complete while a longer profile is still unavailable.

New v20 candidates read the latest causal profile from their native venue and
applicable horizon immediately before the first scored confirmation decision.
This prevents a missing or stale generation-time profile from masking evidence
that became available during confirmation. Future, stale, wrong-source, or
incomplete profiles receive no credit. Once scored, the decision and published
plan remain frozen; later profile maturity does not rewrite their score or ML
snapshot. Older active plans keep their original policy.

Pre-cutover active plans retain every original price level, score, tier, deadline,
and stored rubric through their original lifecycle. Historical scores remain
comparable only within their stored score profile.

## Historical native evidence rubric

The v1 seven category weights total 100. Each fraction is clipped
to its category bounds; missing evidence earns no invented points or redistribution.

| Category | Maximum | Implemented evidence |
|---|---:|---|
| Regime | 15 | Closed context-bar directional efficiency relative to 0.5 |
| Structure | 20 | Family structure and stop distance relative to setup ATR, refined by range location and available auction evidence |
| Executed flow | 25 | Family-specific continuation or reversal evidence, with versioned flow trust, persistence, and short-intraday book refinements |
| Derivatives | 10 | Available OI/funding, directional crowding, and versioned freshness, basis, and longer-horizon funding adjustments |
| Execution/risk | 15 | Accepted cost-adjusted reward/risk relative to 2.5R, refined by measured stop/noise geometry |
| Fundamentals | 10 | Current sourced quality/risk assessments for new hardened plans; coverage remains separate |
| Cross-market | 5 | Directional beta-adjusted residual evidence and factor stability for hardened plans, with capped fallback when unavailable |

Continuation flow starts from the weaker of directional stacked imbalance and
delta strength. Reversal flow can use defended opposing notional and observed
absorption. Plans with `flow-score-v2` can instead use a passed, supportive
directional executed-flow pathway. These are alternative evidence paths, not
additive duplicate conviction. Flow-quality versions reduce untrusted local
credit; configured cross-venue substitution uses independent trusted flow and
price response rather than adding another category.

Short intraday places more weight within the flow category on sustained book/flow
timing; longer horizons account for accumulated funding. Sweep, BOS, wick, FVG,
and trapped-participant descriptions from the same event are not independent
votes. A negative funding rate is not evidence of a profitable long.

Current fundamental scoring separates source coverage from an explicit point-in-time
quality/risk assessment. Unassessed facts supply no favorable quality, and severe
adverse evidence reduces credit. Known major events can reject a setup independently
of score. Historical `native-evidence-2` plans retain their coverage-based rubric;
`native-evidence-3` introduced assessed fundamentals/residual factors, and
`native-evidence-4` adds the alternative confirmed directional flow basis. The
stored plan version and `score_profile` identify which rules were used. Existing
plans and historical scores are not rewritten.

## Separate scores and model authority

Version 2.1.1 retains the v21 score profile, weights, bottleneck, confidence cap,
and grade boundaries. `trade-validity-v21.1` versions execution/structure
qualification separately from scoring. `entry-quality-v2` records zone, time,
geometry, cost, current gross/net RR and quote provenance independently.
`entry_not_chased` now means only that price is not on the directional chase side;
`acceptable` is the overall execution result. Production and V8 entry checks use
the latter for new policies. Old v21 plans retain their original interpretation.

Current executable entry uses best ask for LONG and best bid for SHORT. The
round-trip reserve is:
`fee_bps/10000 × (entry + max(stop, TP1)) + entry × (2 × slippage_bps + funding_bps)/10000`.
Funding reserves cover the horizon's possible settlements. No spread term is
subtracted: the executable quote already embeds it. When known notional and
current depth support a VWAP estimate, only impact beyond the best quote can
replace the entry slippage reserve if larger. The exit reserve remains modeled;
unknown size/depth means unknown impact. Frozen original costs remain separate
from current execution estimates. Candle-proxy outcomes subtract the frozen
reserve once; prints outcomes use their existing simulated fills/fees/funding.
Neither constitutes verified account costs.

No reclaim-delay, pullback-ordinal, compression, relative-volume, markout or
liquidity-subtype score points are added. There is no automated strategy
retuning or promotion.

Opportunity priority ranks discovery candidates and is separate from quality.
V8 production-gate readiness/rejections are also separate from the quality score;
a supportive feature cannot override a mandatory rejection.

ML can rank compatible research candidates and explain its output. Its ranking
does not replace quality, grade, entry, stop, or targets. With
`FLOW_ML_FILTER_RESEARCH=false`, abstention does not block otherwise eligible
alerts. Bootstrap OHLC-proxy models can never filter delivery or become champions.
Validated probability requires registry admission and independent cohort evidence;
current assumed-cost labels cannot satisfy verified-cost promotion checks.
There is no automatic strategy, score-weight, or model promotion.

Historical `tv-evidence-1` chart attestations remain audit records under their own
rubric. TradingView ingestion and new chart labels are retired; those scores are
not interchangeable with native scores or pooled into current calibration.

Inspect a setup's `score_components`, `score_reasons`, and `score_profile` to see
the earned evidence. High-quality claims and empirical calibration need independent
real outcomes; software tests do not establish predictive edge. See
[ML research](ML_RESEARCH.md) and the [operator guide](USER_RUNBOOK.md).
