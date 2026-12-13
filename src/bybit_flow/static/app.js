"use strict";
const $ = (s) => document.querySelector(s);
const escape = (value) =>
  String(value ?? "Unavailable").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
  );
const number = (n, digits = 2) =>
  n == null || !Number.isFinite(Number(n)) ? "—" : Number(n).toLocaleString("en-US", { maximumFractionDigits: digits });
const utc = (n) => (n ? new Date(n).toISOString().replace("T", " ").slice(0, 19) + " UTC" : "—");
const money = (n) =>
  n >= 1e9 ? "$" + number(n / 1e9) + "B" : n >= 1e6 ? "$" + number(n / 1e6) + "M" : "$" + number(n);
const empty = (heading, text) =>
  `<div class="empty"><strong>${escape(heading)}</strong><p>${escape(text)}</p></div>`;
const panel = (heading, body, caption = "") =>
  `<article class="panel"><div class="panel-head"><h2>${escape(heading)}</h2><span>${escape(caption)}</span></div>${body}</article>`;
const json = (x) => `<pre>${escape(JSON.stringify(x, null, 2))}</pre>`;
function factForm() {
  return `<form id="asset-fact"><p>Source-attributed research context. Review supporting material before recording an observation; missing categories receive no coverage points.</p><div class="grid2"><label>Asset (e.g. BTC)<input name="asset" required pattern="[A-Z0-9]+(?:_[A-Z0-9]+)*" maxlength="30"></label><label>Category<select name="category">${["economic_purpose", "value_accrual", "dilution", "security", "governance", "catalyst"].map((x) => `<option>${x}</option>`).join("")}</select></label></div><label>Observation definition<textarea name="definition" required minlength="10" maxlength="1000"></textarea></label><label>Observed fact and limitations<textarea name="value" required maxlength="2000"></textarea></label><label>Source URL<input name="source" type="url" required maxlength="2000"></label><div class="grid2">${[
    ["known", "Source became known"],
    ["effective", "Fact/event effective"],
    ["expires", "Review expires"],
  ]
    .map(
      ([key, title]) => `<label>${title} (UTC)<input name="${key}" type="datetime-local" required></label>`,
    )
    .join(
      "",
    )}</div><label><input name="major_event" type="checkbox"> Major event invalidates current strategy assumptions (blocks affected setups)</label><label><input name="reviewed" type="checkbox" required> Source reviewed; observation and limitations recorded accurately.</label><button type="submit">Save source-attributed fact</button><p id="fact-saved" role="status"></p></form>`;
}
async function api(path, data) {
  let r;
  try {
    r = await fetch("/api/" + path, {
      ...(data ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) } : {}),
      signal: AbortSignal.timeout(25000),
    });
  } catch (e) {
    throw Error(e.name === "TimeoutError" || e.name === "AbortError"
      ? "The dashboard request timed out. Collection may still be running; retry the view."
      : "Cannot reach the dashboard service. Check Docker and retry.");
  }
  const body = await r.text();
  let value;
  try { value = JSON.parse(body); }
  catch { throw Error(`The dashboard service returned an invalid response (HTTP ${r.status}). Retry the view.`); }
  if (!r.ok) throw Error(typeof value.detail === "string" ? value.detail : `Dashboard request failed (HTTP ${r.status}).`);
  return value;
}
function table(columns, rows) {
  return `<div class="table-scroll"><table><thead><tr>${columns.map((c) => `<th>${escape(c)}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}
function collectionSummary(data) {
  const h = data.health || {}, m = h.recorder_metrics || {}, scanner = data.scanner || {};
  const used = data.storage?.used_bytes, budget = data.storage?.budget_bytes;
  const pressure = m.state && m.state !== "NORMAL";
  const items = [
    ["Recorded events", number(h.records_written, 0), "This collector run · resets on restart"],
    ["Recorder", h.recorder ? (pressure ? "Under load" : "Recording") : "Paused", `${number(h.queued ?? m.queue_depth, 0)} queued · ${number(m.events_dropped, 0)} dropped`],
    ["Selected markets", number(scanner.deep_selected ?? scanner.deep_symbols?.length, 0), `${data.exchange || scanner.exchange || "Source pending"} · ${number(scanner.eligible, 0)} eligible`],
    ["Research storage", budget > 0 ? `${number(100 * used / budget, 1)}%` : "—", `${number(used / 1e9)} / ${number(budget / 1e9)} GB`],
  ];
  return `<div class="metrics">${items.map(([label, value, detail]) => `<div class="metric"><label>${escape(label)}</label><b>${escape(value)}</b><small>${escape(detail)}</small></div>`).join("")}</div>`;
}
function warningSummary(warnings, expanded = false) {
  const card = w => `<article class="runtime-warning ${w.severity === "error" ? "runtime-error" : ""}"><strong>${escape(w.title)}</strong><p>${escape(w.message)}</p><p class="warning-action">${escape(w.action)}</p></article>`;
  const errors = warnings.filter(w => w.severity === "error"), advisory = warnings.filter(w => w.severity !== "error");
  return errors.map(card).join("") + (advisory.length ? `<details class="warning-summary"${expanded ? " open" : ""}><summary>${advisory.length} operational ${advisory.length === 1 ? "advisory" : "advisories"} · ${advisory.map(w => escape(w.title)).join(" · ")}</summary><div>${advisory.map(card).join("")}</div></details>` : "");
}
function priceResult(s) {
  const e = s.evidence || {}, event = e.terminal_event || {};
  if (event.ambiguous || !["LIVE_EXECUTED_TRADE", "CLOSED_1M_OHLC"].includes(event.method)) return null;
  return s.state === "RESOLVED" && e.primary_outcome === "TARGET" ? "TP1 REACHED" :
    s.state === "INVALIDATED" && e.primary_outcome === "STOP" ? "STOP REACHED" : null;
}
const reportCache = new Map();
function reportPanel(title, path) {
  return panel(title, `<details data-report="${escape(path)}"><summary>Load ${escape(title.toLowerCase())}</summary><div class="report-content" role="status"></div></details>`, "On demand · keeps routine refreshes light");
}
function bindReports() {
  document.querySelectorAll("details[data-report]").forEach(detail => detail.addEventListener("toggle", async () => {
    if (!detail.open) return;
    const path = detail.dataset.report, content = detail.querySelector(".report-content");
    content.textContent = "Loading report… Live collection continues independently.";
    if (!reportCache.has(path)) reportCache.set(path, api(path).then(data => ({ data, loaded: Date.now() })));
    try {
      const { data, loaded } = await reportCache.get(path);
      content.innerHTML = `<p class="muted">Loaded ${escape(utc(loaded))} · cached for this page session</p>${json(data)}`;
    } catch (e) {
      content.textContent = e.message;
      const retry = document.createElement("button");
      retry.textContent = "Retry report";
      retry.addEventListener("click", () => { reportCache.delete(path); detail.open = false; detail.open = true; });
      content.append(retry);
    }
  }));
}
function funnelPanel(f) {
  const metrics = [
    ["recorded_events", "Recorded events"], ["candidates_generated", "Generated setups"],
    ["pending_confirmation", "Reached confirmation"], ["confirmation_attempts", "Flow checks"],
    ["flow_confirmed", "Flow confirmed"], ["confirmed", "All gates passed"],
    ["discord_http_attempts", "Discord attempts"], ["discord_sent", "Discord delivered"],
  ];
  const counts = table(["Stage", "Past 15 min", "Past hour", "Past 24 hours", "Recorded total"],
    metrics.map(([key, label]) => [escape(label), ...["15m", "1h", "24h"].map(w => number(f.windows[w]?.[key] || 0, 0)), number(f.cumulative[key] || 0, 0)]));
  const reasons = table(["Gate", "Checks in past hour", "Last seen"],
    f.top_rejections.map(r => [escape(r.reason.replaceAll("_", " ").toLowerCase()), number(r.count, 0), utc(r.last_seen_ms)]));
  return panel("Signal pipeline", `<p>${escape(f.message)}</p>${counts}<h3>Recent rejection reasons</h3>${reasons}<p>Events are not independent setups. Rejection checks may overlap. Historical counts begin where retained evidence is available.</p>`, "Live confirmation and delivery diagnostics");
}
function signalTable(rows) {
  const stateLabel = (s) => {
    if (s.state === "EXPIRED" && s.coverage?.tracking_end) {
      const net = s.evidence?.expiry_mark?.estimated_net_r;
      const ended = s.evidence?.observed_entry_ms != null ? "TIME EXIT" : "TRACKING ENDED";
      return net == null ? `${ended} · RESULT UNKNOWN` :
        `${ended} · EST. ${net > 0 ? "PROFIT" : net < 0 ? "LOSS" : "FLAT"} ${net >= 0 ? "+" : ""}${number(net, 3)}R`;
    }
    if (priceResult(s)) return priceResult(s);
    return s.state === "ALERTED" && s.coverage?.monitoring === "paused" ? "MONITORING PAUSED" : s.state;
  };
  return rows.length
    ? table(
        ["Market / direction", "Setup / horizon", "Quality", "State", "Created"],
        rows.map((s) => [
          `<a href="#signal/${encodeURIComponent(s.id)}">${escape(s.symbol)} <span class="${s.direction === "LONG" ? "green" : "red"}">${escape(s.direction)}</span></a>`,
          escape(s.family) + "<br>" + escape(s.horizon_profile || "LEGACY"),
          `${number(s.quality, 1)} <span class="tag">${escape(s.final_tier)}</span>`,
          escape(stateLabel(s)),
          utc(s.created_ms),
        ]),
      )
    : empty(
        "No qualifying signals",
        "No setup currently meets the data, confirmation, and risk requirements.",
      );
}
const WINDOWS = [7, 30, 90, 365];
const signedR = (n, digits = 2) =>
  n == null || !Number.isFinite(Number(n)) ? "—" :
    `<span${n < 0 ? ' class="red"' : ""}>${n > 0 ? "+" : ""}${Number(n).toFixed(digits)}R</span>`;
const percent = (n, digits = 0) =>
  n == null || !Number.isFinite(Number(n)) ? "—" : `${(100 * n).toFixed(digits)}%`;
function scoreTable(heading, rows, total) {
  const columns = ["Delivered", "Entered", "Target", "Stop", "Expired", "Net R est.", "Average net R est."];
  const line = (label, r, cls = "") =>
    `<tr${cls ? ` class="${cls}"` : ""}><td>${escape(label)}</td>${[r.delivered, r.entered, r.target, r.stop, r.expired]
      .map((v) => `<td class="num">${number(v, 0)}</td>`).join("")}<td class="num">${signedR(r.net_r_estimate_total)}</td><td class="num">${signedR(r.net_r_estimate_average, 3)}</td></tr>`;
  return `<div class="table-scroll"><table class="scorecard"><thead><tr><th>${escape(heading)}</th>${columns.map((c) => `<th class="num">${escape(c)}</th>`).join("")}</tr></thead><tbody>${total ? line("All delivered", total, "total") : ""}${rows.map(([label, r]) => line(label, r)).join("")}</tbody></table></div>`;
}
function ruleTable(comparison) {
  const columns = ["Live delivered", "Target", "Stop", "Expired", "Live target rate", "Replay n", "Replay +1R before -1R", "Replay verdict"];
  return `<div class="table-scroll"><table class="scorecard"><thead><tr><th>Rule</th>${columns.map((c) => `<th class="num">${escape(c)}</th>`).join("")}</tr></thead><tbody>${Object.entries(comparison).map(([rule, { live, replay }]) =>
    `<tr><td>${escape(rule)}</td>${[live.delivered, live.target, live.stop, live.expired].map((v) => `<td class="num">${number(v, 0)}</td>`).join("")}<td class="num">${percent(live.target_rate_of_resolved)}</td><td class="num">${replay.n == null ? "—" : number(replay.n, 0)}</td><td class="num">${percent(replay.hit_rate, 1)}</td><td class="num">${escape(replay.verdict || "NOT_EVALUATED")}</td></tr>`).join("")}</tbody></table></div>`;
}
function deliveredView(card, days) {
  const picker = `<p class="window-select">${WINDOWS.map((d) => d === days ? `<strong>${d} days</strong>` : `<a href="#delivered/${d}">${d} days</a>`).join("")}</p>`;
  const head = `<p class="basis">${escape(card.basis)}</p>${picker}`;
  const accepted = card.acceptance?.available
    ? card.acceptance.accepted.length
      ? `Accepted by the acceptance test: ${card.acceptance.accepted.join(", ")}. The figures below remain descriptive only.`
      : "No rule is accepted by the acceptance test; these figures are descriptive only."
    : "Acceptance report unavailable; no rule can be described as accepted.";
  if (!card.all.delivered)
    return panel("Delivered alerts", head + empty("No delivered alerts in this window", "Only setups whose initial Discord alert has a sent receipt are counted."), `Last ${days} days`);
  const rows = (group) => Object.entries(card[group] || {});
  return panel("Delivered alerts", head + `<p>${escape(accepted)}</p>` + scoreTable("Totals", [], card.all) + `<p class="muted">${escape(card.net_r_note)}</p>`, `Last ${days} days`) +
    panel("By family", scoreTable("Family", rows("by_family"))) +
    panel("By grade", scoreTable("Grade", rows("by_tier")), "Setup Score") +
    (rows("by_outcome_grade").length
      ? panel("By outcome grade", scoreTable("Outcome grade", rows("by_outcome_grade")) +
          `<p class="muted">The grade each alert stored when it was sent. A better grade should show a better average; small counts can break the order.</p>`, "Measured in replay")
      : "") +
    panel("By symbol", scoreTable("Symbol", rows("by_symbol"))) +
    panel("Live record beside the acceptance replay", `<p class="muted">${escape(card.rule_comparison_note)}</p>` + ruleTable(card.rule_comparison || {}), "Different definitions · not comparable rates");
}
function setupAssessment(s, research) {
  const e = s.evidence || {}, v = e.v22;
  if (!v) return "";
  const snap = e.delivery_execution_snapshot || {}, target = e.target_reachability || {};
  const stop = e.stop_viability || {}, flow = e.impact_efficiency || {};
  const current = s.coverage?.v22_current;
  const grade = e.outcome_grade || {};
  const outcome = ["CALIBRATED_MODEL", "RULE_EXPECTANCY"].includes(grade.basis) && grade.grade && grade.expected_r != null && Number.isFinite(Number(grade.expected_r))
    ? `Outcome grade ${escape(grade.grade)}: setups like this averaged ${signedR(grade.expected_r)} after costs in replay${grade.n == null ? "" : ` (n ${number(grade.n, 0)})`}. A replay measurement, not a win probability.`
    : e.outcome_grade ? "Outcome grade not measured." : "Outcome grade not recorded.";
  const components = [
    ...Object.entries(v.evidence?.components || {}),
    ...Object.entries(v.tradeability?.components || {}),
  ];
  return panel("Setup Score · v2.2",
    `<p><strong>${number(v.setup_score, 1)} / 100 · ${escape(s.raw_tier)}</strong> · Deterministic setup quality, not a win probability.</p>` +
    `<p>${outcome}</p>` +
    `<p>Evidence coverage: ${number(v.evidence?.known_weight, 0)}% · tradeability coverage: ${number(v.tradeability?.known_weight, 0)}%. Missing evidence earns no supporting credit; coverage is not a win probability. The published score is unchanged.</p>` +
    `<p>Target ${number(s.tp1, 8)} · structural objective ${number(e.structural_tp1, 8)} · reachability ${escape(target.state || "UNKNOWN")} · stop ${escape(stop.state || "UNKNOWN")}</p>` +
    `<p>Flow response ${escape(flow.state || "UNKNOWN")} · OFI ${escape(e.event_ofi?.state || "UNAVAILABLE")}</p>` +
    table(["Supporting component", "Score", "Evidence state"], components.map(([name, r]) => [
      escape(name.replaceAll("_", " ")), r.score == null ? "Unknown" : number(r.score, 1),
      escape(r.state || "UNKNOWN"),
    ])) +
    `<p><strong>Strengths:</strong> ${escape((v.strengths || []).join("; ") || "No strong component recorded")}</p>` +
    `<p><strong>Limiting factors:</strong> ${escape((v.weaknesses || []).join("; ") || "Market conditions can change")}</p>` +
    (current ? `<p><strong>Current monitoring:</strong> ${escape(current.state)} · ${escape(current.reason || "")}. The published score and plan remain frozen.</p>` : "") +
    `<details><summary>Frozen delivery quote and assessment</summary>${json(snap)}</details>` +
    `<details><summary>Fixed exit research · no production authority</summary>${json(research || {state: "PENDING"})}</details>`);
}

const ago = (then, now) => {
  if (!then || !now) return "time unknown";
  const minutes = Math.max(0, Math.round((now - then) / 60000));
  return minutes < 1 ? "just now" : minutes < 120 ? `${minutes} min ago` : minutes < 2880 ? `${Math.round(minutes / 60)} h ago` : `${Math.round(minutes / 1440)} days ago`;
};
function tickDataset(t) {
  const caption = "Research recording · display only";
  if (t.unavailable) return panel("Tick dataset", empty("Progress temporarily unavailable", t.unavailable), caption);
  const p = t.progress || {}, d = t.digest || {};
  const measured = (key) => p[key] != null && Number.isFinite(Number(p[key]));
  const bar = (label, key, target, digits) => {
    const known = measured(key);
    // Rounded down for display, so a figure just short of its target never reads as reaching it.
    const shown = known ? Math.floor(Math.round(Number(p[key]) * 10 ** digits * 1e6) / 1e6) / 10 ** digits : null;
    const value = known ? `${number(shown, digits)} / ${number(target, 0)}` : "not measured yet";
    const fill = known ? `<progress max="${escape(target)}" value="${escape(Math.min(Number(p[key]), target))}"></progress>` : `<i class="unmeasured" aria-hidden="true"></i>`;
    return `<div class="tick-progress${known && Number(p[key]) >= target ? " met" : ""}"><div><span>${escape(label)}</span><b>${escape(value)}</b></div>${fill}</div>`;
  };
  const partial = p.state === "MEASURING" ? ` · ${number(p.parts_pending, 0)} parts still to read; figures so far` : "";
  const failed = p.state === "ERROR" ? ` · last measurement failed (${escape(p.error_type)})${measured("symbol_hours") ? "; showing the previous figures" : ""}` : "";
  const unreadable = Number(p.unreadable_parts) > 0 ? ` · ${number(p.unreadable_parts, 0)} unreadable ${Number(p.unreadable_parts) === 1 ? "part" : "parts"} not counted` : "";
  const digest = d.state ? `Digest ${escape(d.state.replaceAll("_", " ").toLowerCase())} · last ran ${escape(ago(d.at_ms, t.at_ms))}` : "Digest not run yet";
  const whole = (v) => v != null && Number.isFinite(Number(v)) ? Number(v) : null;
  const checks = [
    whole(d.verified_total) == null ? "" : `${number(d.verified_total, 0)} recorded segments matched their hash`,
    whole(d.unverified_total) ? `${number(d.unverified_total, 0)} had no hash (recorded before hashes; unverified)` : "",
    whole(d.checksum_mismatch_total) ? `<span class="red">${number(d.checksum_mismatch_total, 0)} failed the checksum and were left as gaps</span>` : "",
    whole(p.parts_checksum_mismatch) ? `<span class="red">${number(p.parts_checksum_mismatch, 0)} dataset ${Number(p.parts_checksum_mismatch) === 1 ? "part" : "parts"} failed the recorded hash</span>` : "",
    whole(p.parts_unverified) ? `${number(p.parts_unverified, 0)} dataset parts have no recorded hash (unverified)` : "",
  ].filter(Boolean);
  return panel("Tick dataset",
    bar("Symbol-hours of continuous recording", "symbol_hours", t.targets.symbol_hours, 1) +
    bar("UTC days with at least one symbol-hour", "days", t.targets.days, 0) +
    `<p class="muted">${digest}${measured("symbol_hours") ? ` · measured ${escape(ago(p.at_ms, t.at_ms))}` : ""}${partial}${unreadable}${failed}</p>` +
    (checks.length ? `<p class="muted">Integrity: ${checks.join(" · ")}.</p>` : "") +
    `<p class="muted">The tick rules are re-run once, unchanged, when both are met${p.rerun_point_reached ? ": the fixed re-run point is reached" : ""}.</p>`,
    caption);
}
function storageOutlook(data) {
  const s = data.storage_outlook || {};
  const gb = (bytes) => bytes == null ? "Unknown" : `${number(bytes / 1e9, 2)} GB`;
  const categories = [
    ["Permanent data", s.permanent_bytes], ["SQLite database", s.database_bytes], ["SQLite WAL", s.wal_bytes],
    ["ML datasets", s.datasets_bytes], ["ML models", s.models_bytes], ["Research exports", s.research_exports_bytes],
    ["Maintenance audits", s.maintenance_audit_bytes], ["Other permanent data", s.other_permanent_bytes],
    ["Raw recordings", s.raw_bytes], ["Raw protected by retention", s.raw_protected_bytes],
    ["Raw eligible under retention rules", s.raw_reclaimable_bytes],
  ];
  const runway = [80, 85, 95, 100].map(p => {
    const days = s.runway_days?.[p];
    return [p + "%", typeof days === "number" ? (days === 0 ? "Reached" : `${number(days, 1)} days`) : "Unknown"];
  });
  return panel("Storage outlook",
    `<p>${gb(s.used_bytes ?? data.storage?.used_bytes)} used / ${gb(s.budget_bytes ?? data.storage?.budget_bytes)} budget</p>` +
    (s.cleanup_blocked ? "<p>Cleanup is blocked pending verification of the failed audit.</p>" : "") +
    table(["Category", "Size"], categories.map(([label, bytes]) => [label, gb(bytes)])) +
    table(["Budget threshold", "Estimated runway"], runway) +
    `<p>Storage measured ${escape(utc(s.at_ms))} · raw eligibility measured ${escape(utc(s.retention_at_ms))}</p>` +
    `<details><summary>Observed growth</summary>${json({permanent_per_day: s.permanent_growth_per_day, trend: data.storage_growth})}</details>`);
}
function watchTable(rows) {
  return rows.length
    ? table(
        [
          "Market",
          "Best horizon",
          "Short / core / swing priority",
          "7D median turnover",
          "Current / normal spread",
          "Eligibility",
          "Scanner priority",
        ],
        rows.map((r) => [
          `<a href="#market/${encodeURIComponent(r.symbol)}">${escape(r.symbol)}</a>`,
          escape(r.best_pre_rank_horizon || "CORE_INTRADAY"),
          [r.pre_rank_short_intraday, r.pre_rank_core_intraday, r.pre_rank_swing].map(v => number(v)).join(" / "),
          money(r.turnover_7d),
          number(r.spread_bps) + " / " + number(r.normal_spread?.median_bps) + " bps",
          r.eligible
            ? '<span class="pill">Eligible</span>'
            : `<span class="tag">Warmup / gated</span><br>${escape(r.normal_spread?.samples || 0)} quote samples`,
          number(r.rank_score),
        ]),
      )
    : empty(
        "Waiting for market observations",
        "Market discovery requires an enabled scanner and an available exchange connection.",
      );
}
function lineChart(points, levels = []) {
  if (points.length < 2) return empty("No chart data", "Charts display collected observations only.");
  const vals = points.map((p) => Number(p[1])),
    lo = Math.min(...vals, ...levels.map((l) => l.price)),
    hi = Math.max(...vals, ...levels.map((l) => l.price));
  const y = (v) => 200 - ((v - lo) / Math.max(hi - lo, 1e-10)) * 175,
    x = (i) => 45 + (i / (points.length - 1)) * 810;
  return `<svg viewBox="0 0 900 230" role="img" aria-label="Observed data chart">${[0, 0.25, 0.5, 0.75, 1].map((t) => `<line x1="45" x2="855" y1="${y(lo + t * (hi - lo))}" y2="${y(lo + t * (hi - lo))}" stroke="#252d39"/><text x="860" y="${y(lo + t * (hi - lo))}">${number(lo + t * (hi - lo))}</text>`).join("")}<polyline fill="none" stroke="#65d2b4" stroke-width="1.8" points="${points.map((p, i) => `${x(i)},${y(Number(p[1]))}`).join(" ")}"/>${levels.map((l) => `<line x1="45" x2="855" y1="${y(l.price)}" y2="${y(l.price)}" stroke="#dabc7e" stroke-dasharray="4 5"/><text x="50" y="${y(l.price) - 4}">${escape(l.name)}</text>`).join("")}<text x="45" y="225">${escape(utc(points[0][0]))}</text><text x="650" y="225">${escape(utc(points.at(-1)[0]))}</text></svg>`;
}
function profile(rows) {
  if (!rows?.length) return empty("Footprint unavailable", "A complete executed-trade window is required.");
  const max = Math.max(...rows.map((r) => r.buy + r.sell));
  return table(
    ["Price bucket", "Aggressive buy / sell", "Delta"],
    rows
      .slice(0, 100)
      .map((r) => [
        number(r.price, 8),
        `<svg class="profile-bar" viewBox="0 0 220 15"><rect width="${(200 * r.buy) / max}" height="12" fill="#65d2b4"/><rect x="${(200 * r.buy) / max}" width="${(200 * r.sell) / max}" height="12" fill="#ef929c"/></svg>`,
        number(r.buy - r.sell, 4),
      ]),
  );
}
function depthChart(book) {
  if (!book?.available) return empty("Depth unavailable", "Only subscribed, reconstructed books appear.");
  const series = (side) => {
    let cumulative = 0;
    return book[side].map(([p, q]) => [Number(p), (cumulative += Number(p) * Number(q))]);
  };
  const bids = series("bids"),
    asks = series("asks"),
    all = [...bids, ...asks];
  const low = Math.min(...all.map((p) => p[0])),
    high = Math.max(...all.map((p) => p[0])),
    max = Math.max(...all.map((p) => p[1]));
  const points = (rows) =>
    rows
      .map(
        ([p, n]) =>
          `${45 + ((p - low) / Math.max(high - low, 1e-10)) * 810},${195 - (n / Math.max(max, 1)) * 165}`,
      )
      .join(" ");
  return `<svg viewBox="0 0 900 230" role="img" aria-label="Cumulative visible bid and ask notional by price"><line x1="45" x2="855" y1="195" y2="195" stroke="#252d39"/><polyline fill="none" stroke="#65d2b4" stroke-width="2" points="${points(bids)}"/><polyline fill="none" stroke="#ef929c" stroke-width="2" points="${points(asks)}"/><text x="45" y="220">Price ${number(low, 8)}</text><text x="750" y="220">${number(high, 8)}</text><text x="45" y="20">Cumulative visible notional · max ${money(max)}</text></svg>`;
}
let generation = 0;
let lastView = null;
async function render(background = false) {
  const gen = ++generation;
  $("#error").textContent = "";
  $("#refresh-state").textContent = "Refreshing…";
  $("#view").setAttribute("aria-busy", "true");
  try {
    const route = location.hash.slice(1) || "overview",
      [page, id] = route.split("/");
    const data = await api("overview");
    if (gen !== generation) return;
    $("#status").textContent = data.scanner.state;
    $("#status").className = "pill";
    $("#system-summary").innerHTML = collectionSummary(data);
    $("#clock").textContent = utc(data.at_ms);
    const warnings = data.warnings || [];
    $("#runtime-warnings").hidden = !warnings.length;
    $("#runtime-warnings").innerHTML = warningSummary(warnings, Boolean(document.querySelector("#runtime-warnings details[open]")));
    if (background && document.querySelector("#view details[open]")) return;
    document.querySelectorAll("nav a").forEach((a) => a.classList.toggle("active", a.hash === "#" + page));
    const titles = {
      overview: "Market overview",
      watchlist: "Market scanner",
      signals: "Signal journal",
      research: "Research & experiments",
      journal: "Paper journal",
      health: "Data health",
      settings: "Desk settings",
      signal: "Signal detail",
      market: "Market detail",
    };
    titles.ml = "ML Research";
    titles.exchanges = "Public exchange health";
    titles.flow = "Native order flow / DOM";
    titles.delivered = "Delivered alerts";
    $("#title").textContent = titles[page] || "Market overview";
    let body = "";
    if (page === "overview") {
      const d = data.decisions || { opportunities: [], active: [], blocked: [] };
      let f, ticks;
      try { f = await api("forward"); } catch (e) { f = { unavailable: e.message }; }
      try { ticks = await api("ticks"); } catch (e) { ticks = { unavailable: e.message }; }
      const critical = warnings.filter(w => w.severity === "error").length;
      const notice = `${critical} critical · ${warnings.length - critical} warnings`;
      body = panel("Operator priorities", `<p>${escape(notice)}</p><p>${warnings.length ? "Review the measured warnings above before relying on current alerts." : "No current operator warnings. UNKNOWN evidence remains unqualified."}</p>`) +
        panel("Current valid opportunities", d.opportunities.length ? table(
          ["Rank", "Market / horizon", "Setup", "Published score / E / T", "Net RR", "Reach / stop", "Impact / OFI", "Shared direction", "Entry deadline"],
          d.opportunities.map(r => [number(r.rank, 0), `<a href="#signal/${encodeURIComponent(r.id)}">${escape(r.symbol)} ${escape(r.direction)}</a><br>${escape(r.horizon)}`, escape(r.family),
            `${number(r.published_score)} / ${number(r.evidence_score)} / ${number(r.tradeability_score)}`, number(r.net_rr), `${escape(r.reachability)} / ${escape(r.stop_viability)}`,
            `${escape(r.impact)} / ${escape(r.ofi)}`, `${number(r.shared_exposure, 0)} · same venue`, utc(r.entry_deadline)])) : empty("No currently valid entry", "See blocked setups and live data health below. No signal quota is applied."), "Informational rank · all valid setups") +
        panel("Active plans and current health", d.active.length ? table(
          ["Market", "Immutable entry / stop / targets", "Published score", "Current health", "Current price / R", "Monitoring / evidence"],
          d.active.map(r => [escape(`${r.symbol} ${r.direction}`), Object.entries(r.original_plan).map(([k,v]) => `${escape(k)} ${number(v, 8)}`).join(" · "), number(r.published_score),
            escape(r.current_health.state || "UNKNOWN"), `${number(r.current_price, 8)} / ${number(r.progress_r)}R`, `${escape(r.monitoring)} · ${escape(r.impact)} / ${escape(r.ofi)}`])) : empty("No active plans", "Setups appear after causal generation and confirmation."), "Current health never rewrites the published score") +
        panel("Blocked setups", d.blocked.length ? table(["Market", "Reasons"], d.blocked.map(r => [escape(r.symbol), escape(r.blocked_reasons.join("; "))])) : empty("No blocked setup in the active set", "Deep diagnostics remain available in the signal journal.")) +
        (f.unavailable ? panel("Forward policy observations", empty("Report temporarily unavailable", f.unavailable)) : panel("Forward policy observations", `<p>${escape(f.label)}</p><p>${number(f.opportunities, 0)} prospective opportunities · ${escape(f.epoch ? utc(f.epoch.start_ms) : "Begins after this release is deployed")}</p>` +
          table(["Policy / provenance / source", "Complete / observed", "Mean / median net R", "MFE / MAE", "Evidence"], Object.entries(f.policies || {}).map(([key,v]) => [escape(key), `${v.accepted.complete_samples} / ${v.all_observed}`, `${number(v.accepted.mean_net_r)} / ${number(v.accepted.median_net_r)}`, `${number(v.accepted.mean_mfe)} / ${number(v.accepted.mean_mae)}`, escape(v.accepted.status)])) +
          `<details><summary>Score bands and cohorts</summary>${json({score_bands: f.score_bands, cohorts: f.cohorts, limitation: f.limitation})}</details>`, "Descriptive observations · no auto promotion")) +
        tickDataset(ticks) +
        storageOutlook(data);
    } else if (page === "watchlist")
      body = panel(
        "Eligible markets",
        `<input id="filter" aria-label="Filter symbols" placeholder="Filter symbol…"><div id="watch-table">${watchTable(data.watchlist)}</div>`,
        "All paginated eligible contracts",
      );
    else if (page === "signals") {
      const delivery = await api("delivery");
      const funnel = await api("funnel");
      const { transport_health, ...initialDelivery } = delivery;
      body = funnelPanel(funnel) + panel("Real signal delivery", table(["Initial cards sent", "Duplicate alerts suppressed", "Uncertain delivery", "Rejected / rate-limited"], [[number(initialDelivery.sent, 0), number(initialDelivery.duplicate_suppressed, 0), number(initialDelivery.uncertain, 0), number(initialDelivery.rejected, 0)]]) + `<details><summary>Delivery receipts and latest signal</summary>${json(initialDelivery)}</details>`, "Initial cards only; excludes tests and lifecycle updates") + panel("Discord transport history", `<details><summary>Inspect connectivity and delivery checks</summary>${json(transport_health)}</details>`, "Latest writes and read-only connectivity checks; neither a successful edit nor a GET confirms an earlier uncertain card") + panel("Lifecycle journal", signalTable(data.signals), "Research alerts; no order execution");
    }
    else if (page === "delivered") {
      const days = WINDOWS.includes(Number(id)) ? Number(id) : 30;
      body = deliveredView(await api("scorecard?days=" + days), days);
    }
    else if (page === "ml") {
      const ml = await api("ml"),
        latest = ml.models[0];
      const stale = ml.status === "STALE";
      const modelReport = latest?.report || {};
      body = panel("ML readiness", table(["Stage", "State", "Explanation"],
        (ml.readiness_stages?.stages || []).map(r => [escape(r.stage), escape(r.state), escape(r.detail)])) +
        `<p>${escape(ml.readiness_stages?.note || "Awaiting readiness diagnostics")}</p>`) + panel(
        "Learning data",
        table(["Exchange", "Recorded-print outcomes", "Recovered setup outcomes", "Historical bootstrap"],
          ["binance", "bybit", "okx"].map(source => [escape(source),
            ml.ml_trainability?.by_source?.[source]?.baseline_trainable ?? "Awaiting worker",
            ml.monitored_trainability?.[source]?.trainable ?? "Awaiting worker",
            ml.bootstrap_trainability?.[source]?.trainable ?? "Awaiting worker"])),
        "500 complete independent outcomes per exchange and track; chronological checks still apply",
      ) + panel(
        "Champion and collection",
        `<p>${stale ? "ML summary is stale" : "Cached ML summary"} · last worker report ${escape(utc(ml.summary_at_ms))}</p><p>${escape(ml.learning_note || "Model status and counts come from the worker report.")}</p><details><summary>Collection and model diagnostics</summary>` + json({
          champion: ml.champion || "None — no validated model",
          model_status: ml.model_status,
          primary_model_id: ml.primary_model_id,
          bootstrap_model_id: ml.bootstrap_model_id,
          monitored_model_id: ml.monitored_model_id,
          monitored_trainability: ml.monitored_trainability,
          monitored_backfill: ml.monitored_backfill,
          primary_trainability: ml.ml_trainability,
          bootstrap_trainability: ml.bootstrap_trainability,
          bootstrap_backfill: ml.bootstrap_backfill,
          partition_feasibility: ml.partition_feasibility,
          model_fit_feasibility: ml.model_fit_feasibility,
          maturity_epoch: ml.ml_maturity_epoch,
          maturity: ml.maturity,
          snapshots: ml.snapshots,
          decision_snapshots: ml.decision_snapshots,
          labels: ml.labels,
          monitoring: ml.monitoring,
          replay_progress: ml.replay_progress,
          recording_audit: ml.recording_audit,
          learning_note: ml.learning_note,
          cycle: ml.cycle,
          horizon_model: ml.horizon_model,
          drift: ml.drift,
        }) + "</details>",
      );
      body += reportPanel("Horizon and timing research", "horizons");
      body += panel(
        "Model comparison",
        ml.models.length
          ? table(
              ["Model", "Holdout N / clusters", "Net R / interval", "Brier", "Approval blockers"],
              ml.models.map((m) => [
                escape(m.id.slice(0, 12)),
                `${number(m.report?.holdout?.n, 0)} / ${number(m.report?.holdout?.effective_samples, 0)}`,
                `${number(m.report?.holdout?.net_expectancy_r)} / ${escape(m.report?.holdout?.ev_interval)}`,
                number(m.report?.all_holdout?.brier, 4),
                escape((m.promotion_reasons || []).join("; ")),
              ]),
            )
          : empty(
              "No trained models",
              "Training requires resolved candidate outcomes and independent chronological evaluation data. The ML worker reports data readiness above.",
            ),
      );
      if (latest) {
        body += panel(
          "Holdout reliability",
          table(
            ["Probability bin", "Count", "Predicted", "Observed"],
            (modelReport.all_holdout?.reliability || []).map((r) => [
              number(r.lower, 1),
              r.count,
              number(r.predicted, 3),
              number(r.observed, 3),
            ]),
          ),
          "OUT OF SAMPLE — NOT PROOF OF EDGE",
        );
        body += panel(
          "Feature importance",
          table(
            ["Feature", "Magnitude"],
            Object.entries(latest.importance || {})
              .sort((a, b) => Math.abs(b[1]) - Math.abs(a[1]))
              .slice(0, 15)
              .map(([k, v]) => [escape(k), number(v, 4)]),
          ),
          "ASSOCIATION, NOT CAUSATION",
        );
        body += panel("Family / direction / regime / symbol / tier", `<details><summary>View cohort breakdown</summary>${json(modelReport.breakdown)}</details>`);
        body += panel(
          "Thresholds and validation trials",
          "<details><summary>View validation trials</summary>" + json({
            thresholds: latest.thresholds,
            trials: modelReport.experiments,
            walk_forward: modelReport.walk_forward,
          }) + "</details>",
          "VALIDATION-TUNED, NOT HOLDOUT-TUNED",
        );
      }
      body += panel("Promotion / rollback history", `<details><summary>View model history</summary>${json(ml.history)}</details>`);
    } else if (page === "exchanges")
      body =
        panel("Sources and transitions", json(await api("exchanges"))) +
        panel(
          "Connection checks",
          "<p>Source probes verify connectivity at the recorded time. Current stream coverage is reported under Data health. The test-market CLI command runs a new connectivity check.</p>",
        );
    else if (page === "flow") {
      const symbol = id || "BTCUSDT",
        flow = await api("orderflow/" + encodeURIComponent(symbol));
      body = panel(
        "Selected markets",
        data.scanner.deep_symbols
          ?.map((s) => `<a href="#flow/${encodeURIComponent(s)}">${escape(s)}</a>`)
          .join(" · ") || "No deep subscriptions",
      );
      if (flow.available === false) body += empty("Order flow unavailable", flow.reason);
      else {
        const f = flow.profiles["15m"];
        body +=
          panel(symbol + " · 15M footprint", profile(f.profile), flow.exchange) +
          panel("Window CVD", lineChart(f.cvd_path || []));
        body += panel(
          "Profile coverage",
          table(
            ["Period", "Complete", "PoC", "VAL / VAH"],
            Object.entries(flow.profiles).map(([k, v]) => [
              escape(k),
              String(v.complete),
              number(v.poc),
              `${number(v.val)} / ${number(v.vah)}`,
            ]),
          ),
        );
        body += panel(
          "Trade tape",
          table(
            ["UTC", "Side", "Price", "Base size"],
            flow.tape.map((t) => [utc(t.event_ms), escape(t.side), escape(t.price), escape(t.size)]),
          ),
        );
        const market = await api("markets/" + encodeURIComponent(symbol)),
          frames = await api("liquidity/" + encodeURIComponent(symbol));
        body += panel(
          "Visible DOM",
          depthChart(market.book),
          market.book_fresh ? "Fresh" : "Stale / unavailable",
        );
        body += panel(
          "Sampled liquidity history",
          table(
            ["UTC", "Mid", "Spread bps", "10bps bid / ask"],
            frames.frames
              .slice(-60)
              .map((f) => [
                utc(f.event_ms),
                number(f.mid),
                number(f.spread_bps),
                `${money(f.depth["10"].bid)} / ${money(f.depth["10"].ask)}`,
              ]),
          ),
          "5 SECOND SAMPLES — NOT HIDDEN LIQUIDITY",
        );
        body += panel("Derivatives", json(market.derivatives));
      }
    } else if (page === "health")
      body = panel("Collection health", json(data.health)) + panel("Scanner status", json(data.scanner)) + reportPanel("Extended operational diagnostics", "operations");
    else if (page === "settings")
      body =
        panel("Configuration", json(await api("settings"))) +
        panel(
          "Manual portfolio snapshot",
          `<p class="muted">All crypto positions share one conservative correlation group. Snapshot expires after 24 hours.</p><textarea id="portfolio" aria-label="Portfolio JSON">${escape(JSON.stringify((await api("portfolio")) || { positions: [], daily_loss_fraction: 0, weekly_loss_fraction: 0 }, null, 2))}</textarea><button id="save-portfolio">Save manual snapshot</button><p id="saved"></p>`,
        );
    else if (page === "journal")
      body =
        panel(
          "Record a paper outcome",
          `<div class="form-row"><input id="signal-id" value="${escape(id || "")}" placeholder="Signal ID (optional)" aria-label="Signal ID"><input id="net-r" type="number" step=".01" placeholder="Hypothetical net R" aria-label="Hypothetical net R"></div><textarea id="note" placeholder="Manual observations, assumptions, missed fills…" aria-label="Journal note"></textarea><label><input id="resolve" type="checkbox"> Resolve an alerted paper setup</label><br><button id="save-journal">Save journal entry</button>`,
        ) + panel("Entries", json(await api("journal")));
    else if (page === "research") {
      const r = await api("research");
      body =
        panel(
          "Experiments",
          r.experiments.length
            ? json(r.experiments)
            : empty(
                "No experiments recorded",
                "Use the CLI research and replay commands. Results retain data hashes, code version and all assumptions.",
              ),
        ) +
        panel(
          "Source-attributed asset facts",
          r.facts.length
            ? json(r.facts)
            : empty(
                "Fundamentals not populated",
                "Missing evidence earns no quality points. Source material can be reviewed and recorded using the form below.",
              ),
        ) +
        panel(
          "Record a reviewed asset fact",
          factForm(),
          "Optional manual context; no automatic verification",
        ) +
        panel("Recorded data segments", json(r.segments));
    } else if (page === "market") {
      const m = await api("markets/" + encodeURIComponent(id));
      body =
        panel(
          id + " · 1H closes",
          lineChart(
            m.candles.map((c) => [c.start, c.close]),
            [
              { name: "Known high", price: m.h1.high },
              { name: "Known low", price: m.h1.low },
            ],
          ),
          utc(m.asof),
        ) +
        `<div class="grid2">` +
        panel(
          "Visible order-book depth",
          depthChart(m.book),
          m.book_fresh ? "Fresh observation" : "STALE / UNAVAILABLE",
        ) +
        panel("Derivatives & funding", json(m.derivatives)) +
        `</div>` +
        panel("Structure and value levels", json(m.h1)) +
        panel("Fundamental context", json(m.fundamentals)) +
        panel("Depth observations", json({ fresh: m.book_fresh, ...m.book }));
    } else if (page === "signal") {
      const { signal: s, setup_exit_research: exitResearch } = await api("signals/" + encodeURIComponent(id));
      const observation = await api("observations/" + encodeURIComponent(id));
      const f = s.evidence.flow || {};
      const expiryMark = s.state === "EXPIRED" && s.coverage?.tracking_end ? s.evidence?.expiry_mark : null;
      body = (priceResult(s) ? panel(priceResult(s), `<p>${escape(s.symbol)} ${escape(s.direction)} · observed ${escape(utc(s.evidence.terminal_event.effective_ms))}</p><p>Original plan price-path result. Account fills and realized profit are not verified.</p>`) : "") +
        panel(
          `${s.symbol} · ${s.direction} · ${s.final_tier}`,
          `<p>${escape(s.horizon_profile || "LEGACY")} · ${escape(s.entry_session || "Legacy session not recorded")} · ${escape(s.version)}</p><p>${escape(s.reason)}</p>` +
            table(
              ["Entry zone", "Stop", "TP1 / TP2", s.evidence.v22 ? "Setup Score" : "Quality / probability"],
              [
                [
                  `${number(s.zone[0], 8)} – ${number(s.zone[1], 8)}`,
                  number(s.stop, 8),
                  `${number(s.tp1, 8)} / ${number(s.tp2, 8)}`,
                  s.evidence.v22 ? `${number(s.quality)} / 100` :
                    `${number(s.quality)} / ${s.validation_status === "validated" && s.calibrated_probability != null ? number(s.calibrated_probability * 100, 1) + "%" : "Uncalibrated"}`,
                ],
              ],
            ) +
            `<p class="muted">${escape(s.invalidation)}</p>`,
        ) +
        setupAssessment(s, exitResearch) +
        `<div class="grid2">` +
        panel("Executed footprint", profile(f.profile), "Window profile; not a full session") +
        panel("Cumulative volume delta", lineChart(f.cvd_path || []), "Base units · execution window") +
        `</div>` +
        (s.state === "EXPIRED" && s.coverage?.tracking_end ? panel(
          s.evidence?.observed_entry_ms != null ? "At time exit" : "At tracking end",
          (expiryMark
            ? `<p>Planned entry ${number(s.entry, 8)} → observed ${number(expiryMark.mark_price, 8)} · ${expiryMark.estimated_net_r == null ? `directional move ${number(expiryMark.gross_pct)}%; costs unavailable` : `estimated ${expiryMark.estimated_net_r > 0 ? "profit" : expiryMark.estimated_net_r < 0 ? "loss" : "flat"} ${number(expiryMark.estimated_net_r, 3)}R (${number(expiryMark.estimated_net_pct, 2)}%) after assumed costs`}</p><p class="muted">${escape(expiryMark.method)} · No account exit or fill verified.</p>`
            : `<p>No reliable price near the deadline or observed entry-zone touch; profit or loss is unknown.</p>`)
          + `<p><a href="#journal/${encodeURIComponent(s.id)}">Record your actual paper close</a></p>`,
          "Research only",
        ) : "") +
        panel("Operational status and later research", `<p>${escape(s.state)} · ${escape(observation.research_observation_status || "No late observation")}</p>` +
          (observation.primary_outcome ? `<p>Primary: ${escape(observation.primary_outcome)} · Extended same rules: ${escape(observation.extended_same_rules_outcome)} · Late target: ${escape(observation.late_target_hit)}</p><p>Later price movement does not rewrite the original result.</p>` : "")) +
        panel(
          "Evidence & risk",
          `<details open><summary>Risk and rejection gates</summary>${json({ risk: s.risk, gates: s.gates })}</details><details><summary>Complete reproducible evidence</summary>${json(s)}</details>`,
        );
    }
    if (gen !== generation) return;
    $("#view").innerHTML = body;
    lastView = { title: $("#title").textContent, at_ms: data.at_ms };
    bindReports();
    $("#filter")?.addEventListener("input", (e) => {
      $("#watch-table").innerHTML = watchTable(
        data.watchlist.filter((r) => r.symbol.includes(e.target.value.toUpperCase())),
      );
    });
    $("#save-portfolio")?.addEventListener("click", async () => {
      try {
        await api("portfolio", JSON.parse($("#portfolio").value));
        $("#saved").textContent = "Snapshot saved; expires after 24 hours.";
      } catch (e) {
        $("#error").textContent = e.message;
      }
    });
    $("#save-journal")?.addEventListener("click", async () => {
      try {
        await api("journal", {
          signal_id: $("#signal-id").value || null,
          note: $("#note").value,
          hypothetical_net_r: $("#net-r").value ? Number($("#net-r").value) : null,
          resolve: $("#resolve").checked,
        });
        render();
      } catch (e) {
        $("#error").textContent = e.message;
      }
    });
    $("#asset-fact")?.addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        const f = new FormData(e.target);
        await api("facts", {
          asset: f.get("asset"),
          category: f.get("category"),
          definition: f.get("definition"),
          value: f.get("value"),
          source: f.get("source"),
          known_ms: Date.parse(f.get("known") + "Z"),
          effective_ms: Date.parse(f.get("effective") + "Z"),
          expires_ms: Date.parse(f.get("expires") + "Z"),
          major_event: f.has("major_event"),
        });
        $("#fact-saved").textContent =
          "Observation saved with its collection timestamp. Historical candidate scores remain unchanged.";
        e.target.reset();
      } catch (error) {
        $("#error").textContent = error.message;
      }
    });
  } catch (e) {
    if (gen !== generation) return;
    $("#error").textContent = e.message + (lastView ? ` Showing the last loaded ${lastView.title.toLowerCase()} from ${utc(lastView.at_ms)}.` : " No dashboard data has loaded yet.");
    if (lastView) $("#title").textContent = lastView.title;
    $("#status").textContent = "Refresh failed";
    $("#status").className = "pill tag";
  } finally {
    if (gen === generation) {
      $("#refresh-state").textContent = "";
      $("#view").setAttribute("aria-busy", "false");
    }
  }
}
window.addEventListener("hashchange", () => render());
$("#refresh").addEventListener("click", () => render());
render();
setInterval(() => {
  if (!["TEXTAREA", "INPUT"].includes(document.activeElement.tagName)) render(true);
}, 30000);
