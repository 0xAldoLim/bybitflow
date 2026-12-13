# Release notes

## 2.15.1 — Exit research closes paths that ran out of time

- **Paths end at the last full 1-minute bar before their deadline.** A forward exit-research
  job closed at its deadline only when the deadline fell exactly on a minute boundary, so a
  setup that ran out of time stayed pending indefinitely and was fetched again every
  minute, delaying newer research. Exits still open at the last full bar now close as time
  exits (expired, for the swing stop grid), at that bar's close. A path whose final bars
  are missing ends as incomplete, without a price. Completed labels are not rewritten.
- **Earlier labels are a different population.** Labels written before this release hold a
  time exit only where the deadline happened to fall on a minute boundary, which is rare.
  Their per-policy averages cover paths that reached a stop, a target or edge decay and are
  not comparable with later ones. Labels closed under the new rule carry `end_rule`.
- **A job that cannot advance backs off,** up to an hour between attempts, and a market
  whose candles cannot be fetched no longer stops research on other markets in that pass.
- **Tick data integrity is reported.** The weekly digest states recorded segments and
  dataset parts that failed their hash, only when there are any. The dashboard tick panel
  shows matched, unverified and failed counts. The tick rule analysis stops on a dataset
  part that fails its recorded hash.

## 2.15.0 — A reminder before the time exit; recorded files are checked before use

- **TIME EXIT SOON.** A delivered setup that has reached its entry zone gets one follow-up
  shortly before its holding deadline (`FLOW_TIME_EXIT_WARNING_MINUTES`, default 15, 0 turns
  it off). It states the time exit and the last observed public price against the planned
  entry in R and percent, gross and after the plan's assumed costs. It is sent only with
  fresh monitored prices, only when the holding period after entry is at least twice the
  window, at most once per setup and never after the setup's result message. The figures
  are an estimate from public prices, not an account result.
- **New recordings state a hash of the file the tick digest reads.** Each segment manifest
  gains `parquet_sha256`. The tick digest uses a segment only when its bytes match; a
  mismatch is skipped at once, counted and left as a hole. Segments recorded before this
  release carry no such hash: they are digested as before and counted as unverified.
- **Tick dataset parts are hashed when written and checked when read.** `ticks status` and
  the progress measure skip and count any part whose bytes no longer match its recorded
  hash. Parts written before this release are read as before and counted as unverified.
- **Dashboard.** The Delivered alerts page has a table by outcome grade.

## 2.14.2 — The weekly digest reports results by outcome grade

- **Delivered results by outcome grade.** The weekly digest adds a line for the last 30
  days: for each outcome grade stored on an alert when it was sent, how many were
  delivered and their average estimated net R. A better grade is meant to show a better
  average, so the line lets a reader see whether that order holds on delivered alerts.
  It reports the stored grades and results only; nothing is recomputed, and small counts
  can break the order. The line is left out when no alert in the window stored a grade.

## 2.14.1 — A missing outcome model reads as missing; horizons listed in the example settings

- **A missing outcome model or acceptance report is reported as missing.** The loader
  raised an error for a file that was not there, so the documented "no outcome model"
  result never occurred. A missing file now loads as absent and is read again when it
  appears: the outcome grade is F with the basis `NO_OUTCOME_MODEL`, and a rule with no
  report is `NOT_EVALUATED`. An unreadable file is still an error.
- **`FLOW_HORIZON_PROFILES` is in `.env.example`.** The setting already existed: it lists
  the horizons the scanner builds setups for. Removing one stops new setups on it; setups
  already open on it are monitored to their end.

## 2.14.0 — A minimum outcome grade for new alerts

- **New alerts need a minimum outcome grade as well.** The outcome grade, measured from
  replayed outcomes of setups like this one, ranks results out of sample; the Setup Score
  grade does not. A new setup is now delivered only when it passes the existing minimum
  grade check exactly as before (`FLOW_MIN_ALERT_TIER`, with either `FLOW_GRADE_SOURCE`)
  and its outcome grade is at least `FLOW_MIN_OUTCOME_GRADE` (default `D`). `F` turns the
  requirement off. Nothing existing is loosened or bypassed.
- **What it is and is not.** The outcome grade is a replay measurement, not an accepted
  rule. The requirement removes the setups measured as worst; it does not make any setup
  profitable. With the current model no setup grades above D, so the default delivers
  only the best-measured group and a stricter value delivers nothing.
- **Held like a low grade.** The requirement is checked at the same points as the minimum
  grade: when the setup is first considered, after the live check before it claims an
  alert identity, and just before the card is posted. A held setup is recorded once, as
  "measured outcome grade below the minimum" (`BELOW_MIN_OUTCOME_GRADE`) in the daily
  status, and writes nothing on later passes. Gates, the minimum grade and the cost
  ceiling keep their reasons when they also apply. A setup with no measured grade (no
  model, a rule the model has not evaluated, or a model error) is also held, recorded as
  "outcome grade could not be measured" (`OUTCOME_GRADE_UNAVAILABLE`), and a warning is
  logged once per cause. With `FLOW_MIN_OUTCOME_GRADE=F` the acceptance gate and grade
  source handle the model exactly as in 2.13.0.
- **The card shows the outcome grade.** Under the Setup Score headline, a line gives the
  stored outcome grade and the average result after costs of comparable replayed setups,
  or says the grade was not measured (or not recorded, when the setup carries none). The
  rule record on the card no longer repeats the grade. The dashboard's Setup Score panel
  shows the same line.
- **Nothing already delivered changes.** Delivered alerts are never re-checked; their
  updates, follow-up messages and terminal messages are sent as before.

## 2.13.0 — Nearest reachable target, a stated reach band and a time exit

- **The execution target is the nearest one in its reach class.** Target selection
  (`execution-target-v2`) keeps the same viable candidates and the same minimum net RR,
  ordering and q90 limit. Among them it takes the best measured reach class (REACHABLE,
  then STRETCH) and, within it, the candidate nearest to entry. Previously path score and
  then the higher reward decided within a class, which favoured the farthest point still in
  the class. When no movement capacity is measured, the structural objective is kept as
  before. Each selection records the rule that chose it (`selection`).
- **What it is and is not.** It places the target; it is not an accepted rule and has not
  been through `bybit-flow acceptance run`. Setups recorded under `execution-target-v1` keep
  their frozen target; nothing re-selects an existing plan.
- **Grades and gates: the rules are unchanged, the results are not.** The nearest viable
  target has the least reward:risk margin above the minimum. The existing minimum net RR
  check at the current executable price therefore fails sooner (`RR_DEGRADED`) once price
  has moved from the planned entry towards the target, so fewer setups pass at chased
  prices. The Target Reachability component also scores a different, nearer TP1, which
  can change Setup Scores and grades. Neither effect is a reason to loosen the minimum RR.
- **The card says how often a move of TP1's distance happened.** For a REACHABLE or
  STRETCH target with measured capacity, a line on the target gives the share of
  comparable past holding windows whose favourable move reached TP1's distance from the
  price at which the setup was scored, from the stored capacity quantiles. It describes past
  price movement, not a win rate.
- **The holding deadline is the plan's time exit.** The card states that the plan ends at
  the deadline if neither the stop nor TP1 is reached. For a setup whose entry was reached,
  the follow-up message and the edited card say "TIME EXIT" instead of "TRACKING ENDED".
  They say neither the stop nor TP1 was reached only when the record shows it: a price at
  the deadline from fresh monitoring, a lifecycle that resolves on TP1 and no recorded TP1
  touch. Otherwise they say the plan ends there and that whether the stop or TP1 was
  reached while price was not observed is unknown. Price results remain estimates from
  public prices, not account results. Lifecycle states, stored reasons and when messages
  are sent are unchanged.
- **Research rows name the target policy.** Setup exit-research rows carry `target_policy`,
  so outcomes for targets chosen under v1 and v2 can be told apart.

## 2.12.0 — The Setup Score has a cost ceiling

- **Cost relative to risk now limits the grade.** Trading cost entered the Setup Score
  only through the execution component, where it could move the score by about three
  points of 100, and the existing cost check compares cost with the reward to a target
  that is usually several times the stop distance. A setup with a tight stop could
  therefore pay a large share of its risk in costs and still grade well. A setup whose
  live execution cost is more than `FLOW_MAX_COST_RISK_FRACTION` (default 0.20) of the
  distance from the executable price to its stop is now capped one grade below C, so
  with the default minimum grade it is not delivered. `0` turns the ceiling off.
  `docs/SCORING.md` describes it.
- **What it is and is not.** The replay finds entries close to a coin flip at every stop
  width, so cost relative to risk is the expected loss of a setup; the ceiling limits
  that drag. It is not a rule with an acceptance verdict and has not been through
  `bybit-flow acceptance run`.
- **Held setups say why.** A setup held only because of the ceiling is recorded as
  `COST_ABOVE_RISK_LIMIT` in the daily status, separate from a low grade, and its
  limiting factors lead with the cost line. Each scored setup carries a `cost_ceiling`
  record with the limit, the measured fraction and the score before the ceiling.
- **Nothing already delivered changes.** Delivered alerts keep their grade, card and
  follow-up messages. A setup confirmed within the limit is checked again at delivery
  and held while its cost is above the limit; one capped when it is confirmed stays
  held.
- **A held setup no longer writes on every pass.** A setup whose fresh score falls below
  the minimum grade at delivery is held before it claims an alert identity or records a
  delivery attempt, instead of repeating those writes every ten seconds until it
  expires.
- **Forward research is unchanged.** Research variants, ablations, path jobs and the
  score used in the score and outcome comparison stay on the score before the ceiling,
  with a note where the delivered grade was capped.

## 2.11.0 — Discovery no longer holds the event loop; tick dataset progress on the dashboard

- **The discovery pass stopped stalling the event loop.** On a quiet machine the stall
  tracer showed the loop held for about 1.25 seconds per discovery pass. No single
  query was slow (the slowest read was 20 ms): for every market and horizon the pass
  re-read and re-parsed a 200 KB research value, rewrote it even when nothing had been
  added, and did the same with the relative-volume history, all without yielding. Both
  values are now kept in memory and written only when they change, and the pass yields
  between horizons. Every stored value and every return value is identical to before,
  which the tests check against the previous code over randomized call sequences.
  These are research records; which setups are generated, scored and delivered is
  unchanged.
- **Tick dataset progress is visible.** The dashboard has a "Tick dataset" panel and
  the weekly digest a line showing recorded symbol-hours against 3,000 and recorded
  days against 20, the fixed point at which the tick rules are re-run once
  (`docs/ACCEPTANCE.md`). The maintenance process measures it after each digest from a
  small per-file cache, so the number equals `bybit-flow ticks status` without
  re-reading the whole digest. A missing value shows as not measured, a partial or
  failed measurement is labelled as such, and figures are rounded down. `/api/ticks`
  serves the same value. It is a display only: nothing reads it for scoring, gating,
  alerts or acceptance.
- **A day has to hold data to count.** A calendar day in that re-run point is a UTC day
  holding at least one symbol-hour of continuous recording, so a few stray trades do
  not make a day count. This can only make the condition harder to meet.

## 2.10.0 — Recorded ticks are kept automatically; liquidation and order-book features

Research inputs only. Nothing here is a score, a gate or an alert input.

- **The tick digest runs by itself.** The compact copy of recorded ticks (trades,
  liquidations, open interest, order-book depth) used to be made by a script someone
  had to start; raw recordings are pruned after about a day and a half, so anything not
  digested by then was gone. The maintenance process now digests new recordings every
  30 minutes into `data/ticks` (`FLOW_TICK_DIGEST`, `FLOW_TICK_DIGEST_MINUTES`). A
  failure there never affects storage maintenance, scanning or alerts. The existing
  file format is unchanged, so `analysis/insilico/tick_rules.py` reads old and new
  files together.
- **The digest says what it does not have.** Each new file records which stretches of
  time were actually recorded, the recorder's own gap markers with the window each one
  covers, and order-book gaps. Unreadable recordings are counted and skipped; a
  recording that keeps failing is given up on the third attempt instead of holding up
  everything after it. `tick_digest_health` reports how far behind the digest is, the
  largest gap seen and whether the recorder has stopped.
- **It stops at a size limit.** `FLOW_TICK_DIGEST_MAX_GB` (default 4) caps the digest;
  at the cap it reports `CAPPED` and deletes nothing.
- **A feature table for research.** `bybit-flow ticks features --symbol SYMBOL --out
  FILE` writes one row per minute of continuous recording: price and trade flow,
  liquidations by side with 5, 15 and 60 minute sums, intensity against the trailing
  day and time since the last burst; order-book depth and imbalance within 5, 10 and
  25 bps, depth against its trailing hour, pull and refill, and how much of the resting
  side aggressive flow consumed; open-interest changes; and columns saying which inputs
  were present. Every value uses only what had happened by the end of its minute. A
  minute that was not fully recorded has no row, and a stale book or a silent feed is
  blank, not zero. `bybit-flow ticks status` shows what the digest holds.

## 2.9.5 — The lifecycle write change from 2.9.2 is withdrawn

- 2.9.2 wrote an active setup at most every five seconds unless something happened to
  it. It was made to cure event-loop stalls that turned out to come from other work on
  the same machine, and the stalls did not change. The lifecycle check writes every
  active setup each second again, as it did before.

## 2.9.4 — Two stalls named by the loop profile are removed

- Quote recording read one stored spread history per market every minute and wrote
  every one back, changed or not. The histories now stay in memory and a history is
  written when it gains an observation, about once every five minutes. What is stored
  is unchanged, including after a failed write: the sample is forgotten and the history
  is read from the store again.
- The research loop decoded up to a thousand stored observations in one stretch. It now
  lets other work run in between.

## 2.9.3 — The loop profile names what stalled the loop

- The loop profile showed where time went on average, which does not say what held
  the loop during its longest stall. It now also reports the longest stalls of each
  minute (`operational_health.loop_profile.stalls`): how long, the function and line,
  the task, the stack, and any busy background thread at the time.

## 2.9.2 — Active setups are no longer rewritten every second

- The lifecycle check wrote every active setup's full record, about 110 KB, once a
  second, although usually only the position reached in the trade tape had changed.
  With eight setups open that stalled everything else for a second or more. A setup
  is now written at once when something happens to it (entry, target, stop, expiry or
  a change of monitoring status) and otherwise at most every five seconds.
- Nothing is lost by the wait: each check starts from the stored position and reads
  the tape again from there. When the tape keeps less than a minute behind that
  position, progress is written every second as before.

## 2.9.1 — Unused code removed

- Removed six functions that nothing called any more (a one-off funnel bridge, two
  retention helpers, a connection-test sender, a thesis comparison and a walk-forward
  calibration helper), the unused `FLOW_DISCORD_WEBHOOK` setting and one unused style
  rule, with the tests that covered only them. No behaviour changes. A leftover
  `FLOW_DISCORD_WEBHOOK` line in an `.env` file is ignored, as it already was.

## 2.9.0 — Risk on the card, follow-up messages, weekly digest, health alert

Alerts:

- Each new setup shows the stop and target distance from entry in percent. With
  `FLOW_ALERT_RISK_USD` set, it also shows the position size that loses that amount
  at the stop. This is arithmetic on the published plan, before fees and slippage.
- A delivered setup gets two short follow-up messages: one when a public trade first
  prints in the entry zone, and one saying how it ended. Edits to the original card do
  not notify in Discord; these do. A setup whose entry was never reached is reported
  as such, not as a loss. `FLOW_ALERT_FOLLOWUPS=false` turns them off.
- Follow-ups are sent only for setups whose first alert was delivered, once each, to
  the same channel, without a ping.
- Every reason a confirmed setup was not sent is now recorded and counted in the daily
  status, with the grade taking precedence over the quiet window.

Operations:

- `bybit-flow scorecard` counts delivered alerts only and adds an estimated net R
  after assumed costs, a breakdown by symbol, and each rule's live record next to its
  acceptance replay figure. The two use different definitions and are labelled so.
- The dashboard has a Delivered alerts panel, served by `/api/scorecard`.
- A weekly digest of delivered alerts goes to the monitoring channel
  (`FLOW_WEEKLY_DIGEST`, `FLOW_WEEKLY_DIGEST_WEEKDAY_UTC`).
- A health message goes to the monitoring channel when no scan has succeeded for 20
  minutes, required feeds have been stale for 5 minutes, or a background task keeps
  failing for 5 minutes, and another when it has been clear for 5 minutes. One
  message per episode (`FLOW_HEALTH_ALERTS`).

All figures are from public prices with assumed costs. They are not fills and not a
validation of any rule.

## 2.8.4 — Session opens follow local time; gap fill sees the whole of yesterday

- The quiet window before a session open used fixed UTC times, which are the summer
  ones. In winter London and New York open an hour later, so the window covered the
  wrong hour. The opens are now 00:00 UTC for Asia, 08:00 London time and 09:30 New
  York time, with daylight saving followed.
- Alerts carry a new tag, `clear_of_session_open`, measured against those opens. The
  earlier `clear_of_kill_zone` tag keeps its fixed-UTC definition, so the record
  collected under it stays comparable.
- `gap_fill` reads yesterday's full set of 15-minute bars, as the acceptance replay
  does. The scanner's own 30-hour history stopped covering yesterday at 06:00 UTC,
  which switched the rule off for the rest of each day. The bars are fetched once
  per symbol per day.

## 2.8.3 — Alert delivery and recovery fixes

Alerts:

- The card that is sent now carries the rule's acceptance verdict and the configured
  mention. Both were added to a draft that was replaced before sending.
- A setup found in the quiet window before a session open stays unsent. It used to be
  retried and sent at the minute of the open.
- The minimum grade is checked again after the last re-score before sending, so a
  setup that drops below it at that point is not sent.
- A rate-limit answer from Discord no longer loses the alert: it is sent on a later
  pass, after the wait Discord asked for. Server errors and timeouts stay final,
  because delivery is then uncertain.
- A blocked setup that is retried is suppressed when a twin of the same execution
  event has been sent in the meantime, and that is recorded once.
- The record written after a successful send is retried when the database is busy.

Recovery:

- A background task that ran for five minutes before failing restarts after a short
  delay. Earlier failures used to add up, so every later one waited a minute.
- Lifecycle bookkeeping and peer-venue stream status are written through the
  non-critical writer. A busy database no longer stops lifecycle monitoring or
  drops a socket.
- Peer-venue streams reconnect quickly again after a connection that lasted at
  least a minute.

## 2.8.2 — Storage status stops stalling the scanner; memory pressure measured correctly

- The five-minute storage status compared every raw recording with every finalized
  outcome, about fifteen seconds of interpreter time per pass on a full archive.
  While it ran, the event loop stalled for one to three seconds. Outcomes are now
  looked up through an index and each managed directory is resolved once per pass.
  The plan and its classifications are unchanged.
- Memory pressure counted the page cache, which fills to the container limit on any
  long-running process. A healthy container therefore reported itself as out of
  memory and deferred recovery work indefinitely. Cached file pages are now left
  out of the measure.

## 2.8.1 — Storage status no longer re-reads the whole archive

- Every five minutes the storage status rebuilt the cleanup plan, which read and
  checksummed every raw recording to produce size estimates. That kept a second
  thread at about half a core. The status now checks that the files exist and
  reads none of them. Cleanups still verify every hash and manifest before they
  delete anything.
- The loop profile also names busy background threads.
- Audit reports, verification write-ups and one-off analysis scripts are removed
  from the repository.

## 2.8.0 — Optional universe: Bitcoin and the symbols that move with it

The owner's experiment from the Insilico material; not validated.

- `FLOW_UNIVERSE=btc_beta` admits Bitcoin plus the symbols whose hourly returns
  over the last week have a beta to Bitcoin of at least 1.0 and a correlation of
  at least 0.6. Everything else is left out of the scan, including symbols on
  the core watchlist. The default, `all`, is unchanged.
- The two numbers are stored with each watchlist entry (`btc_beta`,
  `btc_correlation`).
- Symbols with an active setup stay monitored until it ends.

## 2.7.5 — Reading the active setups costs a fraction of what it did

With a dozen setups active the loop profile showed the scanner 92% to 96% busy,
a fifth of it decoding the same setups from JSON several times a second.

- The list of active setups is still read from the table on every call, but a
  payload whose text has not changed is rebuilt from a compact copy instead of
  being parsed again. Callers get equal, independent objects.
- The Discord outbox gains an index on the setup id (migration 014). Saving a
  setup looked its first alert up by scanning the whole outbox.

## 2.7.4 — A research query no longer freezes the scanner for half a minute

The loop profile showed one statement holding the event loop for about 30
seconds each time the research loop reached it: the recorded-label ingestion
joined in an order that scanned every decision snapshot and re-parsed every
opportunity for each one. With the join order fixed it returns the same rows in
the same order in about a tenth of a second.

## 2.7.3 — Order-book features cost a third of what they did

Measured with the loop profile: about a fifth of the scanner's busy time went
to walking each order book several times for one set of numbers.

- The once-a-second depth sample walks the book once, not three times.
- The liquidity frame multiplies each level and each change once, not six and
  five times. Both give the same numbers as before; tests compare them with the
  previous formulas on random books.
- The loop profile also names who called the shared database and storage code.

## 2.7.2 — The scanner reports where its event loop is busy

- `operational_health.loop_profile` now carries, once a minute, the share of
  time the main loop was busy and the functions and background tasks it was
  busy in. A side thread reads the main thread's stack four times a second; it
  installs no tracing hook and does no I/O. `FLOW_LOOP_PROFILE=false` turns it off.

## 2.7.1 — Candidate generation no longer starves the scan loop

2.7.0 pushed an already full event loop over the edge: scans timed out and the
loop lagged by about 19 seconds. Measured cause: candidate generation spent
three quarters of its time recomputing a trend check that only changes when a
context bar closes, for every symbol, horizon and refresh; the new families
added more calls on top.

- The trend check is remembered per exact sequence of closed bars. Same
  answers, about a quarter of the work.
- The large-trade rule reads its hour of tape once per five minutes per symbol
  and only the last minute on each call.

## 2.7.0 — The rest of the Insilico method runs live, as the owner's experiment

None of it is validated. Six more setup families, each confirmed on the tape,
graded by the Setup Score and delivered like every other setup
([method and triggers](research/INSILICO_METHOD.md)):

- `beta_knife`: Bitcoin's knife catch, traded on a symbol with beta of 1.3 or more.
- `range_bar_momentum` and `range_bar_exhaustion`: range bars instead of time candles.
- `size_conviction` and `size_absorption`: the large trades of the last minute
  on the live tape.
- `gap_fill`: trade to the far edge of yesterday's single-print zone.

The rules live in `insilico.py`. They read only what the scanner already holds
(candle cache and live tape); nothing new is fetched or subscribed.

Acceptance replay, regenerated (101 rules, none ACCEPTED): `gap_fill` is
REJECTED on 9,310 setups (49.6%); `beta_knife` and the range-bar families have
too few setups to judge; the two trade-size families cannot be replayed from
candles. See [acceptance](ACCEPTANCE.md). Crowd sentiment is not built: there
is no feed for it.

## 2.6.0 — Two Insilico ideas run live, as the owner's experiment

Neither is validated. The owner chose to try them without waiting for proof,
and the engineering contract records that decision.

- **`knife_catch`**, a fifth setup family on every horizon: a flush on volume,
  then a counter candle on low volume. It is a reversal family, needs the same
  tape confirmation as a liquidity sweep, and is graded and delivered by the
  Setup Score like every other setup. In the acceptance replay it is REJECTED
  on all three horizons; the one-hour version wins 55.4% of 675 setups but nets
  −0.05R after costs. See [acceptance](ACCEPTANCE.md).
- **Quiet window before session opens.** No new setup is sent in the 60 minutes
  before 00:00, 07:00 or 13:30 UTC (`FLOW_KILL_ZONE_QUIET_MINUTES`, 0 turns it
  off). Setups found then are tracked and counted in the daily status.
- `acceptance_report.json` and `outcome_model.json` regenerated: 69 rules, none
  ACCEPTED.
- A database timing test that failed under load has a wider margin.

## 2.5.8 — Bybit tick stream no longer drops out about once an hour

- With best-effort recording, a single event the recorder shed under load reset
  the live Bybit book and tape. The next book update then failed its continuity
  check and the whole Bybit connection, every symbol, was torn down and rebuilt.
  A shed event is now only a recorded coverage gap; the required-recording mode
  keeps the old fail-closed behavior.
- The Bybit peer keeps following the symbols it already follows while they stay
  in scope, instead of cutting an alphabetical list at eight. A new symbol
  entering the scope no longer pushes BTC or another one out for minutes.
- `stream_reconnect` log lines carry the reason.

## 2.5.7 — Insilico's method read, declared and tested

- [Insilico's method](research/INSILICO_METHOD.md): a paraphrased reading of his
  Telegram channel, Medium articles and X posts, and where BybitFlow differs.
- Twenty-six rules translated from it were declared, then tested on three years
  of one-minute candles with real aggressor delta (90,730 setups). None is
  ACCEPTED. Gross edges are within 0.05R of zero; the tight stops his style uses
  make the round-trip cost a third of the risk. See [acceptance](ACCEPTANCE.md).
- A fourth pre-registered tag, `clear_of_kill_zone`, is recorded on each alert:
  whether it went out more than an hour before a session open. It never affects
  delivery.

## 2.5.6 — start on battery, and say when the system was down

Found by audit after a 10.5 hour gap: the laptop had been shut down overnight,
and after boot the stack waited ten more minutes for mains power.

- The login task now starts on battery and keeps running on battery. Task
  Scheduler's default held it until the charger was connected. Re-run
  `scripts/start.ps1 -InstallLoginTask` to apply it to an existing install.
- `scripts/start.ps1` no longer fails when Docker recreates a socket folder
  between the rename and the recreate.
- The daily status message reports the longest stretch in the last 24 hours
  with no recorded market data, so downtime is stated instead of inferred.

## 2.5.5 — a slow exchange reply is not clock skew

- The scan compared exchange time with the moment the reply arrived, so a reply
  that took over two seconds was rejected as "clock skew exceeds two seconds"
  on a correct clock. Two scans failed that way in one afternoon. The check now
  subtracts the request's travel-time uncertainty and fails only on a clock
  difference the delay cannot explain.

## 2.5.4 — stop losing refreshes to a 25 ms lock wait

- The scanner waited 25 ms for the database write lock. The recorder's segment
  commit holds it for 33 to 50 ms every 15 seconds, so each coincidence failed a
  symbol refresh or an evaluation with "database is locked" (about 35 in four
  hours at worst). The wait is now 150 ms.

## 2.5.3 — clock correction no longer overshoots

- The correction introduced in 2.5.1 acted on measurements taken while an
  earlier correction was still being applied, and overshot by up to 1.2 s after
  a restart before settling. Those measurements are now skipped.

## 2.5.2 — maintenance prunes directly when ML is off

- Under storage pressure the maintenance worker replayed old recordings to
  produce ML labels before pruning, 16 segments a step, holding the cleanup lock
  for hours. With ML off it now prunes straight to 65% of the budget.

## 2.5.1 — survive a drifting host clock; stop dead outcomes pinning storage

- Application time is steered toward exchange time when the host clock drifts
  (`clock.py`). The production host's time service was stopped and its clock was
  1.7 s ahead; the scanner rejects scans beyond 2 s, so alerts would have
  stopped within days. The correction is slewed at 20 ms per second, never jumps
  and never runs backwards. A clock more than 30 s out is not masked.
- With ML switched off, unresolved ML outcomes no longer protect raw recordings.
  Nothing would ever label them, and swing decisions were pinning days of
  recordings (17.8 GB) until the budget filled. Active setups stay protected.
- The daily status message says when the host clock is being corrected.

## 2.5.0 — alerts that notify, and a daily sign of life

Diagnosed from a report of "no signals": Discord held every message the system
had sent, including six new setups in 28 hours. Nothing was disconnected. The
alerts carried no mention, so Discord did not notify, and nothing distinguished
a quiet day from an outage.

- `FLOW_ALERT_MENTION` pings on each new setup (`everyone`, `here`, `user:<id>`
  or `role:<id>`). Follow-up messages never ping. Default is no ping.
- A daily status message goes to the monitoring channel: alerts sent, candidates
  evaluated and confirmed, what was held back and why, scanner, recorder and
  storage state. If it stops arriving, the system is down.
  `FLOW_DAILY_STATUS=false` turns it off.
- Confirmed setups that are held back by the grade or a blocked rule are now
  counted, so the status message can say why a day was quiet.

## 2.4.4 — storage cleanup that keeps up with recording

- Cleanup rebuilt its protection list for every segment, re-reading every
  unresolved decision each time. Measured on production it removed about four
  segments a minute, the same rate new ones are recorded, so the budget filled
  regardless. The list is now rebuilt at most every 30 seconds. Each segment is
  still re-classified and exclusively leased before removal.

## 2.4.3 — recorded-readings study, hypothesis tags, readable failures

- A study of every stored decision found no recorded order-flow, book or
  derivatives reading that predicts outcomes under a held-out test. See
  recorded readings.
- Three readings that lean consistently are recorded on each delivered alert as
  pre-registered tags and reported by `bybit-flow scorecard`. They never affect
  delivery.
- Scanner failure logs now carry the failure message, bounded to one line with
  credential-bearing URLs removed. Previously only the exception type was
  logged, which made outages undiagnosable from logs.

## 2.4.2 — stop delivering the wrong-sided rule

- Core intraday trend pullbacks are no longer sent to Discord
  (`FLOW_ALERT_BLOCKED_RULES`, default `["CORE_INTRADAY|trend_pullback"]`). The
  published rule reached +1R before −1R in 47.4%, 46.0% and 45.9% of setups on
  three independent symbol sets. Setups are still generated, tracked and shown
  on the dashboard; follow-ups for alerts already delivered are unaffected.
- Three further acceptance results are recorded: the swing trend pullback did
  not replicate on 48 fresh symbols, nothing was accepted on 40 mid-caps, and
  fading the intraday trend pullback with resting orders was rejected. 59 rules
  tried, none accepted. See [acceptance](ACCEPTANCE.md).
- The candle downloader backs off on exchange rate limits, since the live
  scanner shares the same address.

## 2.4.1 — second acceptance round

- Twenty-eight further rules, declared in code before they were run: four exits
  on swing continuation setups, resting-order entries for core intraday and
  swing, funding extremes, and cross-sectional 7-day momentum.
- 58 rules tried in total on 92,174 replayed setups. None is ACCEPTED. One
  passed the corrected significance threshold in the test period and reversed
  in the held-out quarter. See [acceptance](ACCEPTANCE.md).
- Acceptance variants may carry their own stop distance and cost, so entry and
  fee models are compared under one protocol.

## 2.4.0 — acceptance test and outcome-based grades

- `bybit-flow acceptance run` replays the production entry rules on public
  candles and writes a verdict per rule: ACCEPTED only with a significant
  directional edge and a positive, cost-adjusted plan in the test period, both
  confirmed on a held-out final quarter. `bybit-flow acceptance status` prints
  the current verdicts. See [acceptance](ACCEPTANCE.md).
- Every new alert states its rule's proven record and an outcome grade measured
  from replayed setups like it. Both are stored with the alert, and
  `bybit-flow scorecard` reports delivered results by outcome grade.
- `FLOW_ACCEPTANCE_GATE` is `report` by default: alerts are annotated, not
  blocked. `enforce` delivers only ACCEPTED rules. `FLOW_GRADE_SOURCE=outcome`
  makes `FLOW_MIN_ALERT_TIER` use the outcome grade instead of the Setup Score.
- No rule is ACCEPTED at this release. Enforcing the gate today would deliver
  nothing; that is the measured state, not a malfunction.

## 2.3.1 — database slimming and the scoring review

- `bybit-flow storage slim` removes permanent rows that nothing reads:
  generation-stage ML snapshots and origin copies of never-delivered, finished
  candidates. Decision snapshots, labels, models, signals and Discord receipts
  are untouched. `--dry-run` reports what would go.
- `bybit-flow storage rebuild --output PATH` writes a compact, verified copy of
  the database. Swapping it in is a manual step with the application stopped.
- Generation-stage snapshots are no longer written
  (`FLOW_ML_GENERATION_SNAPSHOTS=false`). They were about 80 KB per candidate
  and had no reader.
- A replay harness runs the production entry rules over a year of public
  candles. The scoring review reports the
  result and what to change.

## 2.3.0 — alerts no longer depend on recording; delivery follows the grade

Based on the independent audit of 2026-11-27.

- **Raw recording is best effort.** A full storage budget, queue overflow or
  writer error drops the affected raw rows as explicit coverage gaps. Scanning,
  lifecycle tracking and Discord delivery continue. `FLOW_RECORDING_REQUIRED=true`
  restores the previous behaviour, where a recording failure stops the scanner.
- **An interrupted cleanup no longer blocks storage forever.** A run that lost
  its claim and has no usable pre-run audit is replaced by a fresh, fully audited
  run. A readable audit that shows changed frozen evidence still blocks.
- **Delivery follows the Setup Score grade.** `FLOW_MIN_ALERT_TIER` (default `C`)
  is the lowest grade sent to Discord. Previously every gate-passing setup was
  sent, including grades D, E and F. Follow-ups for already delivered setups are
  unaffected. Set `F` for the previous behaviour.
- **`bybit-flow scorecard`** reports targets, stops and expiries of delivered
  alerts by grade, family and horizon, with a break-even comparison.
- **`scripts/start.ps1` repairs the Docker Desktop stale-socket crash** that
  kept the stack offline after unclean shutdowns.
- Score weights, gates, stops, targets and model authority are unchanged. The
  audit found no measurable edge in delivered alerts; see its recommendations.

## 2.2.6 — verified raw recording retirement

- Bounded maintenance can retire raw recordings for finalized non-trainable
  outcomes or intervals with no committed consumer. Durable outcomes, active
  plans, and complete-label recordings remain protected.
- Retirement has its own pre- and post-run verification, tombstones, and failure
  state. Historical broad cleanup failures remain in the original audit.

## 2.2.5 — storage outlook

- The dashboard and doctor show cached permanent and raw storage categories,
  retention eligibility, and estimated time to budget thresholds.
- Permanent-data pressure warns before recording stalls. A failed cleanup audit
  remains visible when the recorder has space and continues normally.

## 2.2.4 — storage reliability

- A failed retention run can be retried after its frozen SQLite rows, eligible
  identities and immutable ML artifacts have been verified. The failed run stays
  in the audit history. Legacy audits without frozen row fingerprints require
  independent evidence before cleanup can resume.
- The dashboard groups the effects of recording storage pressure into one
  incident. Discovery waits for recording capacity and retries automatically.
- The application continues to observe the configured storage budget and existing
  evidence protections. Trading and model authority policies are unchanged.

## Operational readiness repair

- Capacity upkeep can audit checksum-damaged recordings as explicit gaps so one
  bad segment cannot indefinitely block later evidence processing. Strict replay
  still rejects checksum failures; affected evidence is never treated as complete.
- ML readiness stages distinguish collection, training, compatibility and
  production validation. Setup details show evidence coverage without rescoring.
- Maintenance failures surface directly on the dashboard.
- Optional existing-container login startup, isolated fill-journal review and
  SQLite backup-copy integrity verification. No additional collection pipeline.

See operating readiness. Strategy, scoring, Discord
qualification and model promotion rules remain unchanged.

## 2.2.3 — evidence power (research only)

- Delayed-entry stages `delay60`, `delay180` and `delay600` after the durable
  sent-initial timestamp, paired with the delivery stage on every exit variant.
  Missed entries (`MISSED_INVALIDATED`, `MISSED_TARGET_PASSED`, `MISSED_EXPIRED`)
  are kept as explicit zero exposure.
- A `structure_only_control` for v2.2 candidates that failed only flow
  confirmation, enrolled once per identity at its structural decision time.
  Confirmed opportunities record structural time, planned price and entry cost.
- `forward_stats`: whole-UTC-day resampling with a recorded seed, clustered
  effective N, Holm-adjusted paired differences with a printed comparison
  count, Score/net-R Spearman, conservative and optimistic ambiguity bounds,
  1.5×/2× cost stress from stored gross R, and minimum detectable differences.
- A trade-through conservative fill bound alongside touch. Stop-exit slippage
  is labeled a fixed assumption, and a decision-time depth diagnostic is research only.
- Causal `attempt_ordinal`/`pullback_ordinal` as forward-report cohorts, and a
  `first_attempt_only` shadow variant.
- `bybit-flow policy-preregister` stores immutable, hashed pre-registrations.
  `policy-review` flags reviews `NOT_PREREGISTERED`.

Research only, with no profitability claim and no production change: score,
gates, delivery, Discord content, lifecycle, risk/costs, ML schema
`candidate-v20`, 500/500 minimums and authority are unchanged. A fixed fixture is
byte-identical to 2.2.2. Append-only migration 012 is bounded by hourly caps and
row limits under forward-research admission. See [evidence power](EVIDENCE_POWER.md).

## 2.2.2 — staged exhaustion and reclaim timing

- New intraday and swing range-rejection/liquidity-sweep candidates can confirm
  through a non-overlapping pressure/decay/trigger sequence. The existing
  confirmation route remains available in the same scanner.
- Reuses retained tape, defended footprint calculations and bounded quote-event
  OFI. Resets, incomplete observations, untrusted churn and continuing adverse
  liquidation cascades cannot establish the new sequence.
- Mechanism scoring uses the actual confirmed trigger without adding duplicate
  delta/CVD votes. Raw context, baseline results and policy version are retained.
- Deferred initial delivery rechecks the sequence without changing the original
  decision snapshot. Existing active plans and lifecycle monitoring are preserved.

No new service, ML training, compatibility relaxation, migration or data rewrite
is introduced. Execution costs, risk, liquidity, macro/factor and V8 gates remain
in force. See [definitions and validation limits](REVERSAL_TIMING.md).

## 2.2.1 — Reliability & Evidence Loop

- Prospective, source/provenance-separated policy observations, fixed ablations,
  guarded score/cohort reports and manual research review records.
- Six scanner responsibility services with compatibility delegates and algorithm
  equivalence checks; production policy formulas and lifecycle remain unchanged.
- Ordered migration receipts, SQLite/loop pressure measurements, bounded local
  time series, passive WAL checkpoint diagnostics and storage growth forecasts.
- Background-only workload admission, common recovery status and a decision-first
  dashboard with immutable plans separated from current health.
- Deployment separated from ML maintenance; current-volume image rollback,
  redacted provenance, isolated Docker backup/restore CI and security checks.

Source release only; deployment is a separate operator action. No profitability,
new trading authority, ML maturity reduction, signal quota or deletion policy is
introduced. See [operating details](RELIABILITY_EVIDENCE_LOOP.md).


Implementation notes by release. These describe source behavior,
not the health or deployed version of any particular installation. Use
`docker compose exec desk bybit-flow version` for version metadata and
runtime diagnostics for current health.

## 2.2.0 — setup quality and trade construction

New opportunities use `trade-validity-v22` and `bybitflow-v22-setup-1`.
One Setup Score combines Evidence and Tradeability, with a bottleneck and
confidence cap. Bounded quote-event OFI, price-response assessment, historical
horizon movement capacity, execution targets and stop viability expose why a
trade may work and what limits it. Mandatory validity and configured grade
options remain separate; no daily quota or top-N delivery restriction is added.

Initial Discord delivery rechecks the executable quote and freezes the exact
assessment. Current deterioration is separate from the published score.
Old v21/v21.1 setups continue under their original semantics and lifecycle.
ML stays `candidate-v20` with unchanged source-specific 500-outcome/sequence
minimums and authority. Fixed forward exit research remains outside primary ML.
These are research-grounded assumptions, not validated profitability.
See [v2.2 definitions and limitations](V22_SETUP_QUALITY.md).
The verification record reports an unfavorable partial
selection replay and missing historical inputs; this release makes no measured
profitability claim.

## 2.1.x — evidence, entry quality and research measurements

New setups use `candidate-v20` and the `bybitflow-v21-evidence-1` score profile:
location, confirmed mechanism, after-cost trade offer, and an evidence-confidence
cap. This is a versioned research rubric, not a measured improvement in returns.
Existing setups keep their original plans, scores, deadlines, source, and lifecycle.
Historical learning records and models remain available under their stored schema.
See the [score guide](SCORING.md) and v1 comparison.

Version 2.1 introduced frozen pre-trigger references, two-close breakout acceptance,
range reclaim checks, persistent context for pullbacks, executable entry-quality
checks and relative liquidity stress with recovery hysteresis. Target-path
friction uses observed volume concentration instead of simply counting levels.
The score weights remain 30% location, 45% mechanism and 25% trade offer.
Existing v2 plans retain their original `bybitflow-v2-evidence-1` interpretation.
Rejected new-policy candidates remain in research storage for hypothetical
outcome comparisons; they do not produce Discord setup cards.

Version 2.1.1 assigns `trade-validity-v21.1` only to new opportunities. Entry
checks distinguish chasing, adverse zone breaks, crossed stops/targets, expired
windows, stale quotes, unknown/invalid costs and deteriorated net reward:risk.
References freeze before the event; range reclaims may complete within three
setup bars, and accepted breakouts may retest within four. These are predeclared
research hypotheses whose forward effectiveness is unknown. Existing v21 plans
keep their original validity semantics and lifecycle.

Version 2.1.2 adds prospective research measurements: the first fresh executable
ask for a LONG or bid for a SHORT is frozen once, then compared with later
execution estimates under the existing cost model. Relative volume compares
completed bars with previous comparable UTC sessions, including 15-minute
setups. A bounded journal observes duplicate and potentially distinct later
structural events without generating another plan or Discord card. Scores,
strategy thresholds and `trade-validity-v21.1` production rules remain unchanged.
These measurements are **UNPROVEN / FORWARD TESTING**.

Recording cleanup verifies archive health, protects actual active/unresolved
consumers and leases, and can replace mixed packs with verified retained members.
Permanent snapshots, labels, exported datasets, models and Discord receipts are
preserved. Canonical per-source training counts, sequence counts and eligible
identity digests are checked before and after cleanup. Safely releasing raw tape
after a final label does not remove the derived training candidate.
Cleanup freezes both causal time and the existing snapshot/label insertion
boundaries, so historical labels arriving during cleanup do not trigger a false
data-loss alarm. Missing original records still stop cleanup. The recorder waits
for independent maintenance at the storage limit and retries its pending batch;
archive verification does not run inside its bounded writer process.

Inspect or plan cleanup from the repository directory:

```bat
docker compose exec desk bybit-flow storage status
docker compose exec desk bybit-flow storage cleanup --dry-run --force
```

`storage cleanup --force` executes that eligibility policy even below the usual
85% pressure trigger; it never overrides active, unresolved, leased or unknown
protection. Automatic cleanup retains the existing recent-data floor and targets
65% usage when sufficient eligible raw data exists. Permanent records may keep
usage above that target. Archive health and compact tombstones explain deletions;
`ml/maintenance` contains pre/post eligibility and artifact verification reports.

Pullback ordinal, completed-bar trigger, ID/NR4 compression, comparable-session
volume and spread/depth stress variants are diagnostics, not additional score
weights. The joint liquidity production rule remains unchanged. Rejected
opportunities are counted uniquely in the audit, with separate sole/shared reason
groups and leave-one-filter-out diagnostics. Shared groups must not be added as
independent avoided losses. Cost stress and candle-close markouts are hypothetical
research measurements; unsupported execution or extrema remain unknown. See the
hypothesis ledger.

Inspect delivered outcomes and filter counterfactuals with:

```bat
docker compose exec desk bybit-flow research trade-quality --days 30
docker compose exec desk bybit-flow research trade-quality --days 30 --source binance --horizon CORE_INTRADAY --json
```

The bounded audit separates prints and monitored OHLC outcomes, reports missing
measurements as unknown, and does not treat candle touches as verified account
fills. The v2.1 audit describes evidence, limits,
policy definitions and changes. These rules have no demonstrated post-change edge.

## Primary outcome recovery

Binance aggregate-trade recovery can reconstruct incomplete current-schema
primary outcomes under the original fill, participation and cost rules. It
preserves original decisions and labels, saves replay progress, and uses a
bounded official-archive cache. Recovered outcomes join the primary pool with
explicit provenance only after the complete trade sequence is verified.
See [ML recovery](ML_RESEARCH.md#primary-trade-history-recovery).
