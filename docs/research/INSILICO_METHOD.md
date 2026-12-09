# Insilico's method, and how BybitFlow compares

Read on 2026-12-02 from three places:

- his Telegram channel `t.me/insilicobunker`, all 196 posts (March 2021 to
  October 2025), which he repeatedly calls the place to "read from the start";
- his four Medium articles as "Viscosity Solutions";
- his X account `@insiliconot` (protected; read while signed in by the owner):
  the pinned thread and his posts on volume profile, absorption, trade size,
  breakouts and knife-catching.

His X account has about 135,700 posts, almost all banter and commentary. This is
a reading of the teaching material and topic searches, not of every post. The
reference library he links (Dalton, MarketDelta, the microstructure texts) is
the same archive already indexed in `docs/v2/INSILICO_RESEARCH_LEDGER.md`.

Everything below is paraphrase. He publishes no signals and no thresholds, and
says so: the channel is for learning to read tape and volume charts.

## What he actually teaches

### 1. Volume at price is the map
- Volume clusters and has long memory. High-volume pockets are where price
  sticks; thin stretches are where it travels fast and later returns.
- "See gap, fill gap": single prints (a stretch crossed once, in a hurry) get
  revisited. Session single prints are more reliable than daily ones.
- A consolidation's point of control produces a mechanical reaction when price
  comes back to it.
- Time profile and volume profile normally agree. When they disagree (a lot of
  time and little volume, or the reverse), something is off and worth attention.
- Where volume and time sink matters: heavy at the highs means supply being
  worked; heavy at the lows the opposite.

### 2. Read flow for anomalies, not for every number
His four-way vocabulary, which he reposted over several years:

| Term | What the tape shows |
|---|---|
| Conviction | Frequent large market orders, mostly one side |
| Momentum | Market orders consistently overwhelming limit orders |
| Absorption | Frequent large market orders failing to overwhelm limit orders |
| Exhaustion | Market orders getting smaller and rarer as price moves |

- Absorption on the tape is large market orders sinking into limits, then price
  rotating the other way.
- Trapped traders: buyers at the top and sellers at the bottom, mostly stops.
- "Mousetrap": at a public support or resistance level or a profile level, watch
  for absorption and a delta shift, and enter at market the moment the other
  side is visibly trapped.
- You do not fade momentum until it is fadable, meaning it has exhausted into
  absorption or into itself. Wait for the reversal; do not predict it.
- Several reversal signals in a row that all fail is itself a signal: price is
  being absorbed and the original direction continues.
- Trade size groups traders by behaviour. "Salad gives place, trade size gives
  timing."
- Reading open interest at 15-minute or hourly resolution he calls a cardinal
  error; it only means something at high resolution, next to the tape.

### 3. Time is noise
- His preferred charts are range or rotation bars: a new bar forms after a fixed
  distance, volume or delta, not after a fixed time. He calls this the real
  noise filter and the real edge, and says most crypto traders have never used
  it.
- He trades intraday rotations on Bitcoin and explicitly does not trade
  altcoins on their own charts.

### 4. The highest-value trade, in his words
From the "expected value" article, which is his clearest statement of a
strategy:

1. **Scalp.** High frequency gives tighter risk and better timing than swing or
   trend following.
2. **Be contrarian.** The bounce after a selloff carries more expected value
   than joining a trend.
3. **Chart Bitcoin, execute on the highest-beta altcoin.** Altcoins are leverage
   on Bitcoin's direction and their own charts are noise.

The bounce is found by "knife catching", which he describes as mechanical:
high volume and a liquidation cascade, then a relatively large candle against
the move on low volume. That candle means the order book has emptied and the
cascade is over. Take the round quickly, unless the cascade was enormous. He
says one-minute candles and volume are enough to see it.

### 5. Breakouts and levels
- No breakout without volume. Strong levels need volume to break.
- Breakout trading is the riskiest style. If you do it, wait for the retest,
  which "always happens": break, then a retest that fills the gaps the fast move
  left. Absorption at the break point on the retest means continuation.
- The first reaction at a prior range boundary is close to mechanical. Resting
  an order there and taking one average candle is a small, repeatable trade,
  and works best on range bars and profile levels.
- An impulse is the transition from one range to the next.
- Do not long resistance or sell support.

### 6. Sessions and calendar
- "Kill zones" (Asia, London and New York opens) are liquidity events. Trends
  that come out of one often persist until the next. Avoid opening a position
  just before one.
- Weekend moves tend to return toward the Friday reference early in the week.

### 7. People
- Counter-trading the crowd's mood is, for him, a core intraday edge:
  celebration after a move and despair after a drop both mark overextension.
- Tools are not strategies. They shorten analysis; discretion and risk control
  do the trading.

## How BybitFlow compares

| His method | BybitFlow today |
|---|---|
| Bitcoin is the chart; altcoins are the vehicle | Scans each of 150+ symbols on its own structure |
| Scalps, minutes to an hour | Holds 1 to 48 hours, targets around 3R |
| Contrarian bounce after a flush is the main trade | Four structure families; no flush or cascade trigger |
| Range or rotation bars | 4h, 1h and 15m time candles throughout |
| Absorption (flow fails to move price) is the entry tell | Rewards flow *with* the trade, which measured as a negative |
| Wait for the retest after a break; take a small target | Breakout retest exists, with a 3R target |
| Volume profile gaps and single prints as targets | Profile used for location score; no gap-fill logic |
| Anomalies only | Scores every candidate on eleven components |
| No signals; discretion is the edge | Fully mechanical alerts |

A study of BybitFlow's own recorded readings measured the consequence of that
gap: the flow reading it rewards leans the wrong way, and the one that matches
his definition of absorption leans the right way.

## What runs live (an experiment, not a validated edge)

From 2.6.0, by the owner's decision to try the ideas without waiting for proof:

- **`knife_catch`**, a fifth setup family on every horizon. A flush (the three
  bars before the last move at least 2.5 ATR from open to extreme, one of them
  on at least 2.5 times normal volume), then a candle against it of at least
  0.5 ATR on no more than half the flush's busiest volume. It is a reversal
  family: it needs the same absorption-and-turn confirmation on the tape as a
  liquidity sweep, has its stop beyond the flush extreme, and is graded by the
  Setup Score like every other setup. It needs no trend or range backdrop,
  which is the contrarian part.
- **A quiet window before session opens.** No new setup is sent in the 60
  minutes before the Asia open (00:00 UTC), the London open (08:00 London
  time) or the New York open (09:30 New York time), following daylight
  saving (`FLOW_KILL_ZONE_QUIET_MINUTES`). A setup found then is not sent
  later either; it is still tracked and counted in the daily status.

From 2.7.0 the rest of the method that can be written down runs too. Each is
a setup family in `src/bybit_flow/insilico.py`, confirmed on the tape, graded
by the Setup Score and delivered like every other setup:

| Family | His idea | Trigger |
|---|---|---|
| `beta_knife` | Chart Bitcoin, execute on the high-beta altcoin | Bitcoin prints a knife catch; the symbol's beta to Bitcoin over the last 100 bars is at least 1.3 and its own bar closed with the trade |
| `range_bar_momentum` | Time is noise; momentum | Three range bars the same way on rising volume, the last one just completed: join |
| `range_bar_exhaustion` | Time is noise; exhaustion | Four range bars the same way on falling volume: fade |
| `size_conviction` | Trade size gives timing; conviction | In 60 seconds, at least 8 large trades, 80% one side, and price moved a normal minute's range with them: join |
| `size_absorption` | Absorption | The same large one-sided flow and price refused to move: trade against it |
| `gap_fill` | You see gap, you fill gap | Price is outside yesterday's single-print zone and 0.3% to 3% from its far edge: trade to the far edge, which is the first target |

How they read the market:

- Range bars close when price has travelled twice the average range of the
  last 100 execution-timeframe candles. They are built from candle closes, not
  from ticks.
- A large trade is in the top 1% of that symbol's trade sizes over the previous
  hour, on the live tape of the scanner's own venue. These two families exist
  only live: candles cannot replay them, so their alerts say the rule has not
  been through the acceptance test. The tick test of the same idea was flat.
- `gap_fill` runs on the core intraday horizon during the first hours of the
  UTC day, while the whole of yesterday is still in the 15-minute candle cache.
- Reversal families (`knife_catch`, `beta_knife`, `range_bar_exhaustion`,
  `size_absorption`, `gap_fill`) need absorption and a turn on the tape, like a
  liquidity sweep. The two join families need initiative flow, like a trend
  pullback.

From 2.8.0 the universe itself can follow his rule that altcoins are leverage
on Bitcoin. With `FLOW_UNIVERSE=btc_beta` the scanner admits Bitcoin and only
the symbols whose hourly returns over the last week have a beta to Bitcoin of
at least 1.0 and a correlation of at least 0.6
(`FLOW_UNIVERSE_MIN_BETA`, `FLOW_UNIVERSE_MIN_CORRELATION`). Each admitted
symbol's two numbers are stored with the watchlist. A symbol with an active
setup stays monitored until that setup ends. Thinly traded symbols are removed
by the existing turnover floor, `FLOW_MIN_DAILY_TURNOVER`.

Not built: crowd sentiment. There is no feed of it, and inventing a proxy
would not be his idea.

## What can and cannot be tested

Tested from three years of one-minute candles with real aggressor delta, as
rules declared in `analysis/insilico/rules.py` before any result was computed:
knife-catching (on the symbol and on the highest-beta symbol from a Bitcoin
signal), absorption, the two-touch retest with a small target, single-print
fill, weekend reversion and kill-zone persistence. Results are in
`docs/ACCEPTANCE.md`.

Not testable from public history: trade-size clustering, absorption at a level,
order-book absorption, range bars, the liquidation feed and high-resolution
open interest. These were declared on BybitFlow's own recorded ticks in
`analysis/insilico/tick_rules.py` and run on the 312 symbol-hours available.
The three with enough setups are flat; the rest wait for the tick digest to
accumulate. Results and the fixed re-run point are in `docs/ACCEPTANCE.md`.

Still untested: crowd sentiment.

One caution that is his own: he says the tools are not the strategy and that
the edge is discretion applied to anomalies. A mechanical translation can only
test the part of his method that can be written down.
