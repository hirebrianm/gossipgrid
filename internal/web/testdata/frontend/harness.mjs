#!/usr/bin/env node
// GossipGrid frontend BEHAVIORAL test harness (Milestone 6B Stage 1).
//
// This harness executes the REAL app.js inside a real headless Chrome
// browser (via the DevTools protocol) against a stub server that serves the
// production static assets from the Go embed FS and switchable fixture API
// responses. It replaces the former source-text (string-grep) frontend
// tests: every assertion here observes actual rendered behavior.
//
// Zero npm dependencies: Node >= 22 built-ins (global WebSocket) plus the
// browser's own CDP. Prerequisites: node, google-chrome/chromium.
//
// Usage: node harness.mjs --server-url URL --results OUT.json [--chrome PATH]

import { writeFileSync } from "node:fs";
import { CDP, findChrome, launchChrome, openPage, sleep } from "./cdp.mjs";
import {
  cvFixture, disabledTelView, healthy3, localReplica, remoteReplica,
  telEvent, telPage, telReplica, telView,
} from "./fixtures.mjs";

function arg(name, def) {
  const i = process.argv.indexOf("--" + name);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : def;
}
const serverUrl = arg("server-url", null);
const resultsPath = arg("results", null);
const chromeArg = arg("chrome", null);
if (!serverUrl || !resultsPath) {
  console.error("usage: harness.mjs --server-url URL --results OUT.json");
  process.exit(2);
}

// --- Page context helpers --------------------------------------------------

function makeCtx(page) {
  const ctx = {
    page,
    goto: (path) => page.navigate(serverUrl + path),
    eval: (js) => page.evalJs(js),
    async ctl(patch) {
      const body = JSON.stringify(patch);
      const ok = await page.evalJs(
        "fetch('/__ctl', {method:'POST', headers:{'Content-Type':'application/json'}, body: " +
        JSON.stringify(body) + "}).then(function(r){ return r.ok; })");
      if (!ok) throw new Error("control endpoint rejected the patch");
    },
    async counters() {
      return page.evalJs("fetch('/__ctl/counters').then(function(r){ return r.json(); })");
    },
    async waitFor(expr, timeoutMs = 8000, what) {
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        let v = false;
        try {
          v = await page.evalJs("(function(){ try { return !!(" + expr + "); } catch (e) { return false; } })()");
        } catch { /* page navigating; keep polling */ }
        if (v) return;
        if (Date.now() > deadline) throw new Error("timeout waiting for: " + (what || expr));
        await sleep(50);
      }
    },
    async isVisible(selector) {
      return page.evalJs(
        "(function(){ var el = document.querySelector(" + JSON.stringify(selector) + ");" +
        " if (!el) return false; var cs = getComputedStyle(el);" +
        " return cs.display !== 'none' && cs.visibility !== 'hidden'; })()");
    },
    nodeCount: () => page.evalJs("document.querySelectorAll('#cv-nodes .cv-node').length"),
    detailText: () => page.evalJs("(document.getElementById('cv-detail') || {}).textContent || ''"),
    viewBox: () => page.evalJs("document.getElementById('cv-topology').getAttribute('viewBox').split(/\\s+/).map(Number)"),
    async clickNode(identity) {
      const clicked = await page.evalJs(
        "(function(){ var id = " + JSON.stringify(identity) + ";" +
        " var el = document.querySelector('#cv-nodes [data-identity=\"' + CSS.escape(id) + '\"]');" +
        " if (!el) return false; el.dispatchEvent(new MouseEvent('click', {bubbles:true, cancelable:true})); return true; })()");
      if (!clicked) throw new Error("node not found for click: " + identity);
    },
    async submitLogin(password) {
      await page.evalJs(
        "(function(){ document.getElementById('password').value = " + JSON.stringify(password) + ";" +
        " document.getElementById('login-form').requestSubmit(); })()");
    },
    // positions: identity -> [cx, cy]
    nodePositions: () => page.evalJs(
      "(function(){ var m = {};" +
      " document.querySelectorAll('#cv-nodes .cv-node').forEach(function(g){" +
      "  var c = g.querySelector('circle');" +
      "  m[g.getAttribute('data-identity')] = [+c.getAttribute('cx'), +c.getAttribute('cy')];" +
      " }); return m; })()"),
    // nodeCenter returns the node circle's center in viewport (client)
    // coordinates — the actual screen position real mouse input targets.
    nodeCenter: async (identity) => {
      const pt = await page.evalJs(
        "(function(){ var id = " + JSON.stringify(identity) + ";" +
        " var el = document.querySelector('#cv-nodes [data-identity=\"' + CSS.escape(id) + '\"]');" +
        " if (!el) return null; var c = el.querySelector('circle');" +
        " var r = c.getBoundingClientRect();" +
        " return {x: r.x + r.width / 2, y: r.y + r.height / 2}; })()");
      if (!pt) throw new Error("node not found for real mouse input: " + identity);
      return pt;
    },
    // realClick performs a REAL CDP mouse click (mousePressed →
    // mouseReleased) at the node's screen position. The browser generates
    // the full trusted pointerdown/pointerup/click sequence with its own
    // hit-testing and pointer-capture behavior — synthetic dispatchEvent
    // cannot substitute for verifying this.
    realClick: async (identity) => {
      const pt = await ctx.nodeCenter(identity);
      await page.dispatchMouse("mousePressed", pt.x, pt.y);
      await sleep(40);
      await page.dispatchMouse("mouseReleased", pt.x, pt.y);
    },
    // realDrag performs a REAL CDP mouse drag from one viewport point to
    // another (pressed → stepped moves with the button held → released).
    realDrag: async (from, to, steps = 6) => {
      await page.dispatchMouse("mousePressed", from.x, from.y);
      for (let i = 1; i <= steps; i++) {
        const x = from.x + ((to.x - from.x) * i) / steps;
        const y = from.y + ((to.y - from.y) * i) / steps;
        await page.dispatchMouse("mouseMoved", x, y, { buttons: 1 });
        await sleep(15);
      }
      await page.dispatchMouse("mouseReleased", to.x, to.y);
    },
  };
  return ctx;
}

// --- Scenarios --------------------------------------------------------------

const scenarios = [];
const scenario = (name, fn) => scenarios.push({ name, fn });

// == Login page ==============================================================

scenario("login.invalid_password_shows_accessible_alert_and_retry_recovers", async (ctx) => {
  await ctx.ctl({ login: "401" });
  await ctx.goto("/login");

  const role = await ctx.eval("(document.getElementById('login-error') || {}).getAttribute && document.getElementById('login-error').getAttribute('role')");
  if (role !== "alert") throw new Error("login-error missing role=alert (got " + role + ")");
  if (await ctx.isVisible("#login-error")) throw new Error("login error is visible before any attempt");

  await ctx.submitLogin("definitely-wrong");
  await ctx.waitFor(
    "document.getElementById('login-error').classList.contains('show') && document.getElementById('login-error').textContent.indexOf('Invalid password') >= 0",
    8000, "invalid password error");

  const rendered = await ctx.eval(
    "(function(){ var el = document.getElementById('login-error'); var cs = getComputedStyle(el);" +
    " return {display: cs.display, visibility: cs.visibility, role: el.getAttribute('role')}; })()");
  if (rendered.display === "none" || rendered.visibility === "hidden") {
    throw new Error("error element is not actually rendered: " + JSON.stringify(rendered));
  }
  if (await ctx.eval("document.getElementById('login-submit').disabled")) {
    throw new Error("submit button still disabled after a failed attempt");
  }

  // Retry after failure: the previous error is cleared and replaced.
  await ctx.ctl({ login: "503" });
  await ctx.submitLogin("another-wrong");
  await ctx.waitFor("document.getElementById('login-error').textContent.indexOf('Service unavailable') >= 0", 8000, "503 error after retry");
  const text = await ctx.eval("document.getElementById('login-error').textContent");
  if (text.indexOf("Invalid password") >= 0) throw new Error("stale error text was not cleared: " + text);
});

scenario("login.network_error_feedback", async (ctx) => {
  await ctx.ctl({ login: "netfail" });
  await ctx.goto("/login");
  await ctx.submitLogin("whatever");
  await ctx.waitFor("document.getElementById('login-error').textContent.indexOf('Network error') >= 0", 8000, "network error feedback");
  if (!(await ctx.isVisible("#login-error"))) throw new Error("network error not visible");
});

scenario("login.duplicate_submission_is_guarded", async (ctx) => {
  await ctx.ctl({ login: "slow:1200:401", resetCounters: true });
  await ctx.goto("/login");
  // Two synchronous submits while the first request is in flight.
  await ctx.eval(
    "(function(){ document.getElementById('password').value = 'x';" +
    " var f = document.getElementById('login-form');" +
    " f.requestSubmit(); f.requestSubmit(); })()");
  await sleep(400); // well inside the 1200ms server delay
  const c = await ctx.counters();
  if (c.loginPosts !== 1) {
    throw new Error("loginPosts = " + c.loginPosts + ", want 1 (duplicate submission guard)");
  }
  await ctx.waitFor("document.getElementById('login-error').classList.contains('show')", 8000, "error after slow response");
  if (await ctx.eval("document.getElementById('login-submit').disabled")) {
    throw new Error("button not re-enabled after response");
  }
});

scenario("login.unavailable_credentials_503", async (ctx) => {
  await ctx.ctl({ login: "503" });
  await ctx.goto("/login");
  await ctx.submitLogin("whatever");
  await ctx.waitFor("document.getElementById('login-error').textContent.indexOf('Service unavailable') >= 0", 8000, "503 feedback");
});

scenario("login.success_redirects_to_dashboard", async (ctx) => {
  await ctx.ctl({ login: "ok", cluster: healthy3() });
  await ctx.goto("/login");
  await ctx.submitLogin("correct-password");
  await ctx.waitFor("location.pathname === '/'", 8000, "redirect to dashboard");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard cluster view");
});

// == Cluster view: rendering and layout ======================================

scenario("cv.healthy_three_replicas_render_with_dismissed_overlay", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  const overlayDisplay = await ctx.eval("getComputedStyle(document.getElementById('cv-topology-overlay')).display");
  if (overlayDisplay !== "none") {
    throw new Error("loading overlay display = " + overlayDisplay + ", want none (hidden overlay must actually be hidden)");
  }
  const caption = await ctx.eval("(document.querySelector('.cv-caption') || {}).textContent || ''");
  if (!/not gossip traffic/.test(caption)) {
    throw new Error("caption must label the dashed lines as NOT gossip traffic: " + JSON.stringify(caption));
  }
  const legendCount = await ctx.eval("document.querySelectorAll('#cv-legend .cv-legend-item').length");
  if (legendCount !== 9) throw new Error("legend items = " + legendCount + ", want 9");
  const observer = await ctx.eval("document.getElementById('cv-observer').textContent");
  if (!observer.includes("gossipgrid-0")) throw new Error("observer summary wrong: " + observer);
  const edgeCount = await ctx.eval("document.querySelectorAll('#cv-edges line').length");
  if (edgeCount !== 2) throw new Error("observation edges = " + edgeCount + ", want 2 (only observed peers)");
});

scenario("cv.node_counts_1_3_5_7_10_25_fit_and_adaptive_layout", async (ctx) => {
  const radii = {};
  for (const n of [1, 3, 5, 7, 10, 25]) {
    const reps = [localReplica()];
    for (let i = 1; i < n; i++) reps.push(remoteReplica("gossipgrid-" + i));
    await ctx.ctl({ cluster: cvFixture(reps) });
    await ctx.goto("/");
    await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === " + n, 8000, n + " nodes");

    const geom = await ctx.eval(
      "(function(){ var cs = Array.prototype.map.call(document.querySelectorAll('#cv-nodes circle'), function(c){" +
      " return {x: +c.getAttribute('cx'), y: +c.getAttribute('cy'), r: +c.getAttribute('r')}; });" +
      " var vb = document.getElementById('cv-topology').getAttribute('viewBox').split(/\\s+/).map(Number);" +
      " var minDist = Infinity;" +
      " for (var i = 0; i < cs.length; i++) for (var j = i + 1; j < cs.length; j++) {" +
      "  var d = Math.hypot(cs[i].x - cs[j].x, cs[i].y - cs[j].y); if (d < minDist) minDist = d; }" +
      " var maxR = 0; for (var k = 0; k < cs.length; k++) maxR = Math.max(maxR, Math.hypot(cs[k].x, cs[k].y));" +
      " return {n: cs.length, vb: vb, minDist: minDist, maxR: maxR," +
      "  minX: Math.min.apply(null, cs.map(function(c){return c.x - c.r;}))," +
      "  maxX: Math.max.apply(null, cs.map(function(c){return c.x + c.r;}))," +
      "  minY: Math.min.apply(null, cs.map(function(c){return c.y - c.r;}))," +
      "  maxY: Math.max.apply(null, cs.map(function(c){return c.y + c.r;}))}; })()");

    if (geom.n !== n) throw new Error("n=" + n + ": rendered " + geom.n + " nodes");
    // Fit-to-content: every node circle lies inside the viewBox.
    if (geom.minX < geom.vb[0] - 1 || geom.maxX > geom.vb[0] + geom.vb[2] + 1 ||
        geom.minY < geom.vb[1] - 1 || geom.maxY > geom.vb[1] + geom.vb[3] + 1) {
      throw new Error("n=" + n + ": content " + JSON.stringify([geom.minX, geom.maxX, geom.minY, geom.maxY]) +
        " not inside viewBox " + JSON.stringify(geom.vb));
    }
    // Minimum spacing between adjacent nodes is preserved well beyond 10.
    if (n >= 2 && geom.minDist < 70) {
      throw new Error("n=" + n + ": minimum node spacing " + geom.minDist.toFixed(1) + " < 70 (crowded)");
    }
    radii[n] = geom.maxR;
  }
  // Adaptive radius: 25 replicas spread far beyond the 5-replica layout —
  // there is no fixed radius cap.
  if (!(radii[25] > radii[5] * 2)) {
    throw new Error("layout did not adapt: radius(25)=" + radii[25].toFixed(0) + ", radius(5)=" + radii[5].toFixed(0));
  }
});

scenario("cv.stable_identity_based_positions_across_refreshes", async (ctx) => {
  const setA = [localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")];
  await ctx.ctl({ cluster: cvFixture(setA) });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");
  const posA = await ctx.nodePositions();

  // Same membership, different JSON order and timestamps (a different
  // observation completion order): positions must not change.
  const setB = [
    remoteReplica("gossipgrid-2", { observed_at: "2026-12-04T12:05:00Z" }),
    localReplica({ observed_at: "2026-12-04T12:05:00Z" }),
    remoteReplica("gossipgrid-1", { observed_at: "2026-12-04T12:05:00Z" }),
  ];
  await ctx.ctl({ cluster: cvFixture(setB, { aggregated_at: "2026-12-04T12:05:01Z" }) });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes after reorder");
  const posB = await ctx.nodePositions();

  for (const id of Object.keys(posA)) {
    const a = posA[id], b = posB[id];
    if (!b) throw new Error("identity " + id + " disappeared after reorder");
    if (Math.abs(a[0] - b[0]) > 0.01 || Math.abs(a[1] - b[1]) > 0.01) {
      throw new Error("identity " + id + " moved: " + JSON.stringify(a) + " -> " + JSON.stringify(b));
    }
  }
});

scenario("cv.expected_but_missing_replica_is_visible_and_labeled", async (ctx) => {
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(),
      remoteReplica("gossipgrid-1"),
      remoteReplica("gossipgrid-2", {
        discovery_state: "missing",
        observation_outcome: "missing_discovery",
        diagnostic_reason: "replica is expected but not discovered; no dial address available",
        lifecycle_state: "", metadata_present: false,
        cluster_id: "", epoch_id: "", generation: 0, version: "",
        observed_at: "", lifecycle_authorized: null, ready: null,
      }),
    ], { epoch_consistency: "unknown" }),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 rows incl. missing");

  const label = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"]');" +
    " if (!g) return null; var texts = g.querySelectorAll('text');" +
    " return texts[texts.length - 1].textContent; })()");
  if (label !== "MISSING") throw new Error("missing replica state label = " + JSON.stringify(label) + ", want MISSING");
  const stroke = await ctx.eval(
    "document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"] circle').getAttribute('stroke')");
  if (stroke !== "#cbd5e1") throw new Error("missing replica stroke = " + stroke + ", want notObserved #cbd5e1");
  const counts = await ctx.eval("document.getElementById('cv-counts').textContent");
  if (!counts.includes("1 missing")) throw new Error("summary counts wrong: " + counts);
  if (!(await ctx.isVisible("#cv-partial"))) throw new Error("partial indicator not visible");
});

scenario("cv.degraded_is_amber_not_green_and_legend_matches", async (ctx) => {
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(),
      remoteReplica("gossipgrid-1", { lifecycle_state: "DEGRADED", ready: false }),
    ], { ready_count: 1, epoch_consistency: "unknown", partial_aggregation: true }),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "2 nodes");

  const stroke = await ctx.eval(
    "document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"] circle').getAttribute('stroke')");
  if (stroke !== "#d97706") throw new Error("DEGRADED stroke = " + stroke + ", want amber #d97706");
  if (stroke === "#16a34a") throw new Error("DEGRADED must never render green like READY");

  const legendBg = await ctx.eval(
    "getComputedStyle(document.querySelector('#cv-legend .cv-dot.degraded')).backgroundColor");
  if (legendBg !== "rgb(217, 119, 6)") {
    throw new Error("legend degraded dot background = " + legendBg + ", want rgb(217, 119, 6) matching the node color");
  }
  const label = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " var texts = g.querySelectorAll('text'); return texts[texts.length - 1].textContent; })()");
  if (label !== "DEGRADED") throw new Error("state label = " + JSON.stringify(label) + ", want DEGRADED");
});

// == Cluster view: selection, keyboard, unknowns =============================

scenario("cv.selection_detail_removal_and_preservation", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  await ctx.clickNode("gossipgrid-1");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0", 5000, "detail for gossipgrid-1");
  let detail = await ctx.detailText();
  if (!detail.includes("READY")) throw new Error("detail missing lifecycle state: " + detail.slice(0, 200));

  // Selection is preserved across an ordinary refresh when the node exists.
  // The two detail waits are load-tolerant (15s): under `make qa` this suite
  // runs concurrently with the multi-minute cmd/gossipgrid suite, and a 5s
  // render wait was observed to time out once under that parallel load. The
  // assertion itself is unchanged — only the settle budget.
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")], { aggregated_at: "2026-12-04T12:06:00Z" }) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0", 15000, "detail preserved after refresh");

  // When the selected replica is genuinely removed, the detail safely
  // returns to the empty state (cvRenderDetail(null) must not throw).
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")], { aggregated_at: "2026-12-04T12:07:00Z" }) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('Select a node') >= 0", 15000, "empty detail after removal");
});

scenario("cv.keyboard_selection_and_focus_retention", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " g.focus();" +
    " g.dispatchEvent(new KeyboardEvent('keydown', {key:'Enter', bubbles:true, cancelable:true})); })()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0", 5000, "detail after Enter");
  const focused = await ctx.eval("(document.activeElement.getAttribute && document.activeElement.getAttribute('data-identity')) || ''");
  if (focused !== "gossipgrid-1") throw new Error("focus not retained on selected node, activeElement identity = " + JSON.stringify(focused));

  // Space also selects.
  await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"]');" +
    " g.dispatchEvent(new KeyboardEvent('keydown', {key:' ', bubbles:true, cancelable:true})); })()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-2') >= 0", 5000, "detail after Space");
});

scenario("cv.unknown_values_render_explicitly_never_guessed", async (ctx) => {
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(),
      remoteReplica("gossipgrid-1", {
        lifecycle_state: "", metadata_present: false, ready: null,
        lifecycle_authorized: null, generation: 0, version: "",
        cluster_id: "", epoch_id: "", observed_at: "",
      }),
    ], { epoch_consistency: "unknown", partial_aggregation: true, ready_count: 1 }),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "2 nodes");

  const label = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " var texts = g.querySelectorAll('text'); return texts[texts.length - 1].textContent; })()");
  if (label !== "UNKNOWN") throw new Error("observed-without-state label = " + JSON.stringify(label) + ", want UNKNOWN");

  await ctx.clickNode("gossipgrid-1");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('Generation') >= 0", 5000, "detail rows");
  const rows = await ctx.eval(
    "(function(){ var m = {};" +
    " document.querySelectorAll('#cv-detail .cv-detail-row').forEach(function(r){" +
    "  m[r.querySelector('.cv-detail-label').textContent] = r.querySelector('.cv-detail-value').textContent; });" +
    " return m; })()");
  for (const [key, want] of [["Generation", "unknown"], ["Ready (effective)", "unknown"],
    ["Lifecycle authorized", "unknown"], ["Metadata", "missing"], ["Cluster ID", "unknown"],
    ["Epoch ID", "unknown"], ["Bootstrap source", "unknown"]]) {
    if (rows[key] !== want) throw new Error("detail row " + key + " = " + JSON.stringify(rows[key]) + ", want " + JSON.stringify(want));
  }
  const epochSummary = await ctx.eval("document.getElementById('cv-epoch').textContent");
  if (!epochSummary.includes("unknown")) throw new Error("epoch summary should show unknown: " + epochSummary);
});

// == Cluster view: warnings, failures, network ===============================

scenario("cv.partial_and_stale_warnings_are_informative_not_obstructing", async (ctx) => {
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(),
      remoteReplica("gossipgrid-1"),
    ], {
      discovery_stale: true, discovery_last_updated: "", discovery_complete: false,
      partial_aggregation: true, epoch_consistency: "unknown",
    }),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "2 nodes");

  if (!(await ctx.isVisible("#cv-partial"))) throw new Error("partial indicator hidden");
  if (!(await ctx.isVisible("#cv-stale"))) throw new Error("stale indicator hidden");
  if (!(await ctx.isVisible("#cv-warning"))) throw new Error("warning strip hidden");
  const warning = await ctx.eval("document.getElementById('cv-warning').textContent");
  if (!/stale/i.test(warning) || !/Partial aggregation/i.test(warning)) {
    throw new Error("warning text lacks stale/partial information: " + JSON.stringify(warning));
  }
  const discovery = await ctx.eval("document.getElementById('cv-discovery').textContent");
  if (!discovery.includes("never updated")) throw new Error("discovery freshness missing: " + discovery);

  // The warning strip is in-flow, not an overlay covering the topology.
  const pos = await ctx.eval("getComputedStyle(document.getElementById('cv-warning')).position");
  if (pos !== "static") throw new Error("warning position = " + pos + ", want static (in-flow)");
  const overlayDisplay = await ctx.eval("getComputedStyle(document.getElementById('cv-topology-overlay')).display");
  if (overlayDisplay !== "none") throw new Error("overlay covers the diagram while warnings are shown");
  const topologyVisible = await ctx.isVisible("#cv-topology");
  if (!topologyVisible) throw new Error("topology not visible");
});

scenario("cv.refresh_failure_retains_last_snapshot", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");
  const countsBefore = await ctx.eval("document.getElementById('cv-counts').textContent");

  await ctx.ctl({ cluster: "error:500" });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("(document.getElementById('cv-warning').textContent || '').indexOf('refresh failed') >= 0", 5000, "refresh failure warning");

  const warningVisible = await ctx.isVisible("#cv-warning");
  if (!warningVisible) throw new Error("warning strip not visible after refresh failure");
  const after = await ctx.nodeCount();
  if (after !== 3) throw new Error("nodes after failed refresh = " + after + ", want 3 (last snapshot retained)");
  const countsAfter = await ctx.eval("document.getElementById('cv-counts').textContent");
  if (countsAfter !== countsBefore) throw new Error("summary changed after failed refresh");
  const overlayDisplay = await ctx.eval("getComputedStyle(document.getElementById('cv-topology-overlay')).display");
  if (overlayDisplay !== "none") throw new Error("overlay reappeared after failed refresh");
  if (await ctx.eval("document.getElementById('cv-refresh').disabled")) {
    throw new Error("refresh control became unusable after a failure");
  }
});

scenario("cv.network_failure_without_snapshot_shows_retry_overlay", async (ctx) => {
  await ctx.ctl({ cluster: "netfail" });
  await ctx.goto("/");
  await ctx.waitFor(
    "(function(){ var o = document.getElementById('cv-topology-overlay');" +
    " return !o.hidden && (document.getElementById('cv-overlay-text').textContent || '').indexOf('Network error') >= 0; })()",
    8000, "network error overlay");
  const overlayDisplay = await ctx.eval("getComputedStyle(document.getElementById('cv-topology-overlay')).display");
  if (overlayDisplay === "none") throw new Error("overlay not rendered");
  if (await ctx.eval("document.getElementById('cv-refresh').disabled")) {
    throw new Error("refresh control must remain reachable during network failure");
  }
});

scenario("cv.real_mouse_click_selects_node_through_full_pointer_sequence", async (ctx) => {
  // REAL CDP mouse input (Input.dispatchMouseEvent) produces trusted
  // pointer events with the browser's own hit-testing, pointer capture,
  // and click targeting. Synthetic dispatchEvent calls bypass the actual
  // pointerdown → pointerup → click-targeting sequence and cannot
  // substitute for this verification: a normal physical-style click on a
  // node must select it.
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  await ctx.realClick("gossipgrid-1");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0", 5000, "detail after real mouse click");
  const detail = await ctx.detailText();
  if (!detail.includes("READY")) throw new Error("real-click detail missing lifecycle state: " + detail.slice(0, 200));
  // Keyboard accessibility is retained: the real-clicked node keeps focus.
  const focused = await ctx.eval("(document.activeElement.getAttribute && document.activeElement.getAttribute('data-identity')) || ''");
  if (focused !== "gossipgrid-1") throw new Error("focus not on the real-clicked node, activeElement identity = " + JSON.stringify(focused));
});

scenario("cv.real_mouse_drag_pans_without_selecting_node", async (ctx) => {
  // A REAL mouse drag starting ON a node must pan the diagram and must
  // NOT select the node — the deferred pointer capture retargets the
  // gesture and the dragMoved suppression prevents selection.
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");
  const vb0 = await ctx.viewBox();
  const pt = await ctx.nodeCenter("gossipgrid-1");

  await ctx.realDrag(pt, { x: pt.x + 90, y: pt.y + 40 });
  const vb1 = await ctx.viewBox();
  if (vb1[0] === vb0[0] && vb1[1] === vb0[1]) {
    throw new Error("real drag did not pan the viewBox: " + JSON.stringify(vb1) + " vs " + JSON.stringify(vb0));
  }
  const detail = await ctx.detailText();
  if (detail.indexOf("Select a node") < 0) {
    throw new Error("real drag ended with a node selection (must be suppressed): " + detail.slice(0, 120));
  }

  // After the drag, a subsequent real click still selects normally (the
  // drag state fully resets).
  await ctx.realClick("gossipgrid-2");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-2') >= 0", 5000, "detail after post-drag real click");
});

scenario("cv.initial_http_error_never_claims_a_previous_snapshot", async (ctx) => {
  // BEFORE the first successful snapshot there is no previous snapshot:
  // the initial failure feedback must not claim one is being displayed.
  // The error state is visible, and retry remains possible.
  await ctx.ctl({ cluster: "error:500" });
  await ctx.goto("/");
  await ctx.waitFor(
    "(function(){ var o = document.getElementById('cv-topology-overlay');" +
    " return !o.hidden && (document.getElementById('cv-overlay-text').textContent || '').indexOf('failed to load') >= 0; })()",
    8000, "initial HTTP error state");

  const overlayText = await ctx.eval("document.getElementById('cv-overlay-text').textContent");
  if (/last snapshot/i.test(overlayText)) {
    throw new Error("initial failure must not claim a previous snapshot is displayed: " + overlayText);
  }
  if (!(await ctx.isVisible("#cv-topology-overlay"))) throw new Error("initial error overlay not visible");
  if (await ctx.eval("document.getElementById('cv-refresh').disabled")) {
    throw new Error("Refresh control unusable during the initial error state");
  }
  const warningText = await ctx.eval("(document.getElementById('cv-warning').textContent || '')");
  if (/last snapshot/i.test(warningText)) {
    throw new Error("initial failure warning must not claim a previous snapshot: " + warningText);
  }

  // Retry recovers: the successful load dismisses the overlay and renders.
  await ctx.ctl({ cluster: healthy3() });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "nodes after retry");
  if (!(await ctx.eval("document.getElementById('cv-topology-overlay').hidden"))) {
    throw new Error("overlay still visible after a successful retry");
  }
});

scenario("cv.initial_loading_state_is_visible_during_first_fetch", async (ctx) => {
  // The loading state is actually visible while the first fetch is in
  // flight (the overlay explains the empty state), and is dismissed as
  // soon as the first snapshot arrives.
  await ctx.ctl({ cluster: { mode: "slow", ms: 1500, fixture: healthy3() } });
  await ctx.goto("/");
  await ctx.waitFor(
    "(function(){ var o = document.getElementById('cv-topology-overlay');" +
    " return !o.hidden && (document.getElementById('cv-overlay-text').textContent || '').indexOf('Loading') >= 0; })()",
    3000, "loading overlay during the first fetch");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "nodes after first load");
  if (!(await ctx.eval("document.getElementById('cv-topology-overlay').hidden"))) {
    throw new Error("loading overlay not dismissed after the first snapshot");
  }
});

scenario("cv.no_overlapping_requests_on_rapid_refresh", async (ctx) => {
  await ctx.ctl({ cluster: { mode: "slow", ms: 1200, fixture: healthy3() } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 10000, "3 nodes after slow initial load");

  await ctx.ctl({ resetCounters: true });
  await ctx.eval(
    "(function(){ var b = document.getElementById('cv-refresh');" +
    " b.click(); b.click(); b.click(); })()");
  await sleep(400); // inside the 1200ms server delay
  const c = await ctx.counters();
  if (c.cvRequests !== 1) {
    throw new Error("clusterview requests during rapid triple-click = " + c.cvRequests + ", want 1 (no overlapping requests)");
  }
  if (c.cvMaxConcurrent > 1) {
    throw new Error("max concurrent clusterview requests = " + c.cvMaxConcurrent + ", want <= 1");
  }
});

// == Cluster view: pan / zoom / fit, untrusted data ==========================

scenario("cv.pan_zoom_fit_and_drag_suppresses_click", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");
  const vb0 = await ctx.viewBox();

  // Pan with pointer events.
  await ctx.eval(
    "(function(){ var svg = document.getElementById('cv-topology');" +
    " var down = new PointerEvent('pointerdown', {bubbles:true, cancelable:true, pointerId:1, clientX:600, clientY:400});" +
    " svg.dispatchEvent(down);" +
    " svg.dispatchEvent(new PointerEvent('pointermove', {bubbles:true, pointerId:1, clientX:660, clientY:430}));" +
    " svg.dispatchEvent(new PointerEvent('pointerup', {bubbles:true, pointerId:1})); })()");
  const vbPan = await ctx.viewBox();
  if (vbPan[0] === vb0[0] && vbPan[1] === vb0[1]) {
    throw new Error("pan did not change the viewBox: " + JSON.stringify(vbPan));
  }
  // A click right after a drag must NOT select (dragMoved suppression).
  await ctx.clickNode("gossipgrid-1");
  const detailAfterDrag = await ctx.detailText();
  if (detailAfterDrag.includes("gossipgrid-1") && detailAfterDrag.indexOf("Select a node") < 0) {
    throw new Error("drag ended with a node selection (must be suppressed)");
  }

  // Wheel zoom in shrinks the viewBox.
  await ctx.eval(
    "document.getElementById('cv-topology').dispatchEvent(new WheelEvent('wheel', {bubbles:true, cancelable:true, deltaY:-100}))");
  const vbWheel = await ctx.viewBox();
  if (!(vbWheel[2] < vbPan[2])) throw new Error("wheel zoom-in did not shrink viewBox width");

  // Zoom buttons.
  await ctx.eval("document.getElementById('cv-zoom-in').click()");
  const vbIn = await ctx.viewBox();
  if (!(vbIn[2] < vbWheel[2])) throw new Error("zoom-in button did not shrink viewBox width");
  await ctx.eval("document.getElementById('cv-zoom-out').click()");
  const vbOut = await ctx.viewBox();
  if (!(vbOut[2] > vbIn[2])) throw new Error("zoom-out button did not grow viewBox width");

  // Fit restores the fitted extents.
  await ctx.eval("document.getElementById('cv-fit').click()");
  const vbFit = await ctx.viewBox();
  if (Math.abs(vbFit[2] - vb0[2]) > 2 || Math.abs(vbFit[0] - vb0[0]) > 2) {
    throw new Error("fit did not restore the fitted viewBox: " + JSON.stringify(vbFit) + " vs " + JSON.stringify(vb0));
  }
});

scenario("cv.untrusted_strings_are_rendered_as_text", async (ctx) => {
  const evil = '<img src=x onerror="window.__pwned=1">';
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica(evil)]) });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "2 nodes");

  const imgCount = await ctx.eval("document.querySelectorAll('img').length");
  if (imgCount !== 0) throw new Error("an <img> element was injected: " + imgCount);
  const pwned = await ctx.eval("window.__pwned === undefined");
  if (!pwned) throw new Error("onerror handler executed");

  const title = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('#cv-nodes .cv-node title'), function(t){ return t.textContent; })");
  if (!title.includes(evil)) throw new Error("full identity not exposed via <title>: " + JSON.stringify(title));

  await ctx.clickNode(evil);
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').length > 0", 5000, "detail rendered");
  const detailTitle = await ctx.eval("(document.querySelector('#cv-detail .cv-detail-title') || {}).textContent || ''");
  if (detailTitle !== evil) throw new Error("detail title = " + JSON.stringify(detailTitle) + ", want the literal identity");
  const imgCount2 = await ctx.eval("document.querySelectorAll('img').length");
  if (imgCount2 !== 0) throw new Error("detail panel injected an <img> element");
});

// == Cluster view: polling lifecycle =========================================

scenario("cv.hidden_tab_stops_polling_and_visible_tab_resumes", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  await ctx.ctl({ resetCounters: true });
  await sleep(100);
  const before = await ctx.counters();

  // Simulate the tab becoming hidden.
  await ctx.eval(
    "(function(){ Object.defineProperty(document, 'hidden', {configurable:true, get:function(){ return true; }});" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  await sleep(16500); // longer than the 15s poll interval
  const hiddenCount = await ctx.counters();
  const deltaHidden = hiddenCount.cvRequests - before.cvRequests;
  if (deltaHidden !== 0) {
    throw new Error("polled " + deltaHidden + " time(s) while the tab was hidden (uncontrolled background polling)");
  }

  // Becoming visible again resumes polling immediately.
  await ctx.eval(
    "(function(){ delete document.hidden; document.dispatchEvent(new Event('visibilitychange')); })()");
  const resumed = await (async () => {
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      const c = await ctx.counters();
      if (c.cvRequests - before.cvRequests >= 1) return true;
      await sleep(100);
    }
    return false;
  })();
  if (!resumed) throw new Error("no cluster view request after the tab became visible again");
});

// == Messages: confirmed display, dedup, submission behavior ==================

// Canonical message IDs: the browser validates 201 acknowledgments against
// the API contract (canonical UUIDv7 — lowercase hyphenated 8-4-4-4-12,
// version nibble 7, variant nibble 8-9-a-b), so every synthetic message ID
// in this suite must be canonical.
const MSG_ID_CONFIRM = "019c0f1e-6c0a-7c00-8000-000000000001";
const MSG_ID_DEDUP = "019c0f1e-6c0a-7c00-8000-000000000002";
const MSG_ID_SLOW = "019c0f1e-6c0a-7c00-8000-000000000003";
const MSG_ID_NOLIST = "019c0f1e-6c0a-7c00-8000-000000000004";
const MSG_ID_DELAY = "019c0f1e-6c0a-7c00-8000-000000000005";
const MSG_ID_TTL = "019c0f1e-6c0a-7c00-8000-000000000006";
// msgID builds a canonical ID for generated probes.
const msgID = (n) => "019c0f1e-6c0a-7c00-8000-" + String(n).padStart(12, "0");

scenario("msg.submit_shows_confirmed_message_and_focuses_telemetry_filter", async (ctx) => {
  await ctx.ctl({
    msgPost: { mode: "ok", id: MSG_ID_CONFIRM },
    messages: { total: 0, messages: [] },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.getElementById('msg-empty') && !document.getElementById('msg-empty').hidden", 8000, "empty message list");

  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'hello telemetry';" +
    " document.getElementById('msg-form').requestSubmit(); })()");

  await ctx.waitFor(
    "(function(){ var p = document.querySelector('#msg-list .msg-pill');" +
    " return p && p.textContent.indexOf('server-confirmed') >= 0; })()",
    8000, "server-confirmed pill");

  const row = await ctx.eval(
    "(function(){ var li = document.querySelector('#msg-list .msg-confirmed-row');" +
    " if (!li) return null;" +
    " return {id: li.querySelector('.msg-id').textContent," +
    "  body: li.querySelector('.msg-body').textContent," +
    "  meta: li.querySelector('.msg-meta').textContent}; })()");
  if (!row || row.id !== MSG_ID_CONFIRM) throw new Error("confirmed row id wrong: " + JSON.stringify(row));
  if (row.body !== "hello telemetry") throw new Error("confirmed row body wrong: " + JSON.stringify(row));
  if (!/from gossipgrid-0/.test(row.meta)) throw new Error("confirmed row missing origin: " + row.meta);

  if (await ctx.eval("document.getElementById('msg-body').value") !== "") {
    throw new Error("input not cleared after a confirmed 201 submission");
  }
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button not re-enabled after success");
  }
  // Cross-panel convenience: the telemetry filter focuses the new message.
  const filterVal = await ctx.eval("document.getElementById('tel-filter').value");
  if (filterVal !== MSG_ID_CONFIRM) {
    throw new Error("telemetry filter not focused on the new message: " + JSON.stringify(filterVal));
  }
  const c = await ctx.counters();
  if (c.msgPosts !== 1) throw new Error("msgPosts = " + c.msgPosts + ", want 1");
});

scenario("msg.confirmed_row_survives_refresh_and_merges_dedup_by_id", async (ctx) => {
  await ctx.ctl({
    msgPost: { mode: "ok", id: MSG_ID_DEDUP },
    messages: { total: 0, messages: [] },
  });
  await ctx.goto("/");
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'persist me';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("document.querySelector('#msg-list .msg-pill') !== null", 8000, "confirmed pill");

  // (1) A server list that does NOT contain the confirmed message yet must
  // not remove it — propagation to this view is asynchronous.
  await ctx.ctl({
    messages: {
      total: 1,
      messages: [{ id: "server-1", body: "server message", origin: "gossipgrid-1", created_at: "2026-12-04T11:59:00Z" }],
    },
  });
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await ctx.waitFor("document.getElementById('msg-list').textContent.indexOf('server message') >= 0", 8000, "server message rendered");
  let ids = await ctx.eval("Array.prototype.map.call(document.querySelectorAll('#msg-list .msg-id'), function(e){ return e.textContent; })");
  if (ids.indexOf(MSG_ID_DEDUP) < 0) {
    throw new Error("confirmed message vanished when the server list lacked it: " + JSON.stringify(ids));
  }
  if (ids.indexOf("server-1") < 0) throw new Error("server message not merged: " + JSON.stringify(ids));
  if (ids.length !== 2) throw new Error("row count = " + ids.length + ", want 2 (server + confirmed): " + JSON.stringify(ids));

  // (2) Once the server list contains the confirmed ID (twice), the row is
  // rendered ONCE with the "recently confirmed" pill.
  await ctx.ctl({
    messages: {
      total: 3,
      messages: [
        { id: MSG_ID_DEDUP, body: "persist me", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
        { id: MSG_ID_DEDUP, body: "persist me", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
        { id: "server-1", body: "server message", origin: "gossipgrid-1", created_at: "2026-12-04T11:59:00Z" },
      ],
    },
  });
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await sleep(600);
  ids = await ctx.eval("Array.prototype.map.call(document.querySelectorAll('#msg-list .msg-id'), function(e){ return e.textContent; })");
  const dedupCount = ids.filter((x) => x === MSG_ID_DEDUP).length;
  if (dedupCount !== 1) throw new Error("duplicate IDs rendered " + dedupCount + " time(s), want 1: " + JSON.stringify(ids));
  if (ids.length !== 2) throw new Error("row count = " + ids.length + ", want 2 after dedup: " + JSON.stringify(ids));
  const pill = await ctx.eval(
    "(function(){ var li = Array.prototype.find.call(document.querySelectorAll('#msg-list li'), function(x){" +
    " return x.querySelector('.msg-id').textContent === '" + MSG_ID_DEDUP + "'; });" +
    " var p = li && li.querySelector('.msg-pill'); return p ? p.textContent : null; })()");
  if (pill !== "recently confirmed") {
    throw new Error("pill for a server-listed confirmed message = " + JSON.stringify(pill) + ", want \"recently confirmed\"");
  }
});

scenario("msg.pending_guard_blocks_duplicate_submission_while_slow", async (ctx) => {
  await ctx.ctl({
    msgPost: { mode: "slow", ms: 1200, id: MSG_ID_SLOW },
    messages: { total: 0, messages: [] },
  });
  await ctx.goto("/");
  await ctx.ctl({ resetCounters: true });
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'once only';" +
    " var f = document.getElementById('msg-form');" +
    " f.requestSubmit(); f.requestSubmit(); })()");
  await sleep(400); // well inside the 1200ms server delay
  const mid = await ctx.counters();
  if (mid.msgPosts !== 1) {
    throw new Error("msgPosts = " + mid.msgPosts + " during a slow in-flight POST, want 1 (pending guard)");
  }
  if (!(await ctx.eval("document.getElementById('msg-submit').disabled"))) {
    throw new Error("submit button not disabled while a submission is in flight");
  }
  await ctx.waitFor("document.querySelector('#msg-list .msg-pill') !== null", 8000, "confirmed pill after slow response");
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button not re-enabled after the response");
  }
  const c = await ctx.counters();
  if (c.msgPosts !== 1) throw new Error("msgPosts = " + c.msgPosts + ", want 1 (no duplicate POST)");
});

scenario("msg.ambiguous_network_failure_preserves_input_and_never_retries", async (ctx) => {
  await ctx.ctl({ msgPost: "netfail", messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  await ctx.ctl({ resetCounters: true });
  // Spy on window.fetch to distinguish APP-level retries from any
  // network-level resends of a single fetch call.
  await ctx.eval(
    "(function(){ window.__fetchLog = [];" +
    " var of = window.fetch;" +
    " window.fetch = function(u, o){" +
    "  window.__fetchLog.push(String(u) + ' ' + ((o && o.method) || 'GET'));" +
    "  return of.apply(this, arguments); }; })()");
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'check me later';" +
    " document.getElementById('msg-form').requestSubmit(); })()");

  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('may or may not have succeeded') >= 0",
    8000, "ambiguous submission banner");
  const bannerCls = await ctx.eval("document.getElementById('banner').className");
  if (!/\bwarn\b/.test(bannerCls)) throw new Error("banner class = " + JSON.stringify(bannerCls) + ", want warn kind");

  const kept = await ctx.eval("document.getElementById('msg-body').value");
  if (kept !== "check me later") {
    throw new Error("input was cleared on an AMBIGUOUS failure: " + JSON.stringify(kept));
  }
  if (!(await ctx.isVisible("#banner"))) throw new Error("ambiguous banner not visible");

  await sleep(1300); // a blind auto-retry would show up here
  const fetchLog = await ctx.eval("window.__fetchLog || []");
  const postCalls = fetchLog.filter((x) => x.indexOf("POST") >= 0).length;
  if (postCalls !== 1) {
    throw new Error("app issued " + postCalls + " fetch POST call(s), want exactly 1 (no app-level auto-retry); fetchLog=" +
      JSON.stringify(fetchLog));
  }
  const c = await ctx.counters();
  if (c.msgPosts !== 1) {
    throw new Error("msgPosts = " + c.msgPosts + " after an ambiguous failure, want 1 (never auto-retry)");
  }
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button stuck disabled after an ambiguous failure");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an unconfirmed submission must not render a confirmed pill");
  }
});

scenario("msg.definitive_rejections_keep_input_and_report_honestly", async (ctx) => {
  await ctx.ctl({ msgPost: "error:400", messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'keep me';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('message body is invalid') >= 0",
    8000, "server error banner");
  if (await ctx.eval("document.getElementById('msg-body').value") !== "keep me") {
    throw new Error("input not preserved on a definitive 400 rejection");
  }
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button stuck disabled after a 400");
  }

  // 503: NOT claimed as the replica's own definitive pre-admission
  // refusal — an intermediary produces the same status when the request
  // never reached the replica, so the outcome is AMBIGUOUS. Same
  // preservation rule; the banner must be honest about the uncertainty.
  await ctx.ctl({ msgPost: "503" });
  await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
  const c503 = (await ctx.counters()).msgPosts;
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'keep me';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('may or may not have been stored') >= 0",
    8000, "ambiguous 503 banner");
  await sleep(300); // an automatic retry would show up here
  if ((await ctx.counters()).msgPosts !== c503 + 1) {
    throw new Error("the ambiguous 503 submission was retried automatically");
  }
  if (await ctx.eval("document.getElementById('msg-body').value") !== "keep me") {
    throw new Error("input not preserved on an ambiguous 503 outcome");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an ambiguous 503 submission must never render a confirmed pill");
  }
});

scenario("msg.failure_before_first_list_displays_confirmed_message_immediately", async (ctx) => {
  // A valid server-confirmed message is displayed IMMEDIATELY even when
  // the initial message-list request has never succeeded — and nothing is
  // fabricated: with no list data at all, the label makes no claim about
  // list pages or propagation.
  await ctx.ctl({
    messages: { mode: "error", code: 500 },
    msgPost: { mode: "ok", id: MSG_ID_NOLIST },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('Failed to load messages') >= 0",
    8000, "initial list failure");

  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'confirmed without a list';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(function(){ var li = document.querySelector('#msg-list .msg-confirmed-row');" +
    " return li !== null && li.querySelector('.msg-id').textContent === '" + MSG_ID_NOLIST + "'; })()",
    8000, "confirmed row without a prior successful list");

  const pill = await ctx.eval("(document.querySelector('#msg-list .msg-pill') || {}).textContent || ''");
  if (pill !== "server-confirmed") {
    throw new Error("pill with no successful list = " + JSON.stringify(pill) + ", want \"server-confirmed\"");
  }
  if (/propagation/i.test(pill)) {
    throw new Error("pill makes a propagation claim it cannot support: " + pill);
  }
  const c = await ctx.counters();
  if (c.msgPosts !== 1) throw new Error("msgPosts = " + c.msgPosts + ", want 1");

  // The failed list is not fabricated into server data: a later refresh
  // still fails honestly and the confirmed message survives.
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await sleep(400);
  const ids = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('#msg-list .msg-id'), function(e){ return e.textContent; })");
  if (ids.indexOf(MSG_ID_NOLIST) < 0) {
    throw new Error("confirmed message lost after a failed refresh: " + JSON.stringify(ids));
  }
});

scenario("msg.delayed_list_response_never_overwrites_newer_observations", async (ctx) => {
  // The initial list request is SLOW (list A). While it is in flight, a
  // newer, faster request (list B) completes. The delayed A response must
  // be DROPPED — a delayed response never overwrites newer observations,
  // and a confirmation made during the delay survives it too.
  const listA = {
    total: 1,
    messages: [{ id: "stale-A", body: "slow list A", origin: "gossipgrid-1", created_at: "2026-12-04T11:00:00Z" }],
  };
  const listB = {
    total: 2,
    messages: [
      { id: "new-B1", body: "list B first", origin: "gossipgrid-1", created_at: "2026-12-04T12:00:00Z" },
      { id: "new-B2", body: "list B second", origin: "gossipgrid-2", created_at: "2026-12-04T12:00:01Z" },
    ],
  };
  await ctx.ctl({
    messages: { mode: "slow", ms: 1600, fixture: listA },
    msgPost: { mode: "ok", id: MSG_ID_DELAY },
  });
  await ctx.goto("/");
  await sleep(250); // the slow initial request is in flight
  await ctx.ctl({ messages: listB }); // newer, fast fixture
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await ctx.waitFor("document.getElementById('msg-list').textContent.indexOf('list B first') >= 0", 5000, "newer list rendered");

  // A confirmation submitted while the delayed response is still pending.
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'during delay';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("document.querySelector('#msg-list .msg-pill') !== null", 5000, "confirmed pill during delay");

  // Wait past the slow response's arrival: it must be dropped.
  await sleep(1800);
  const text = await ctx.eval("document.getElementById('msg-list').textContent");
  if (text.indexOf("slow list A") >= 0) {
    throw new Error("a delayed list response overwrote newer observations");
  }
  if (text.indexOf("list B first") < 0) throw new Error("newer observation was lost");
  if (text.indexOf(MSG_ID_DELAY) < 0) {
    throw new Error("confirmed message lost after the delayed-response window");
  }
});

scenario("msg.malformed_success_ack_and_unexpected_status_are_honest", async (ctx) => {
  // (1) A 201 with a MALFORMED confirmation (missing the required id
  // field): the server REPORTED storage, but the acknowledgment is not
  // validated, so nothing is fabricated as confirmed and the input is
  // PRESERVED — the browser says exactly that.
  await ctx.ctl({ msgPost: { mode: "badack" }, messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  await ctx.waitFor("document.getElementById('msg-empty') && !document.getElementById('msg-empty').hidden", 8000, "empty list");
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'unverifiable ack';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('malformed') >= 0",
    8000, "malformed-ack banner");
  if (await ctx.eval("document.querySelector('#msg-list .msg-confirmed-row') !== null")) {
    throw new Error("a malformed ack fabricated a confirmed message row");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("a malformed ack fabricated a confirmed pill");
  }
  // A malformed ack is NOT a validated confirmation: the input is
  // PRESERVED (with any intervening edits) so the user can check the
  // list before deciding whether to resubmit.
  if (await ctx.eval("document.getElementById('msg-body').value") !== "unverifiable ack") {
    throw new Error("input not preserved after a 201 with a malformed ack");
  }
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button stuck disabled after a malformed ack");
  }

  // (2) An unexpected success-family status (200 instead of the
  // documented 201) is NOT a validated confirmation: ambiguous handling —
  // preserve the input, fabricate nothing, keep the warning visible.
  await ctx.ctl({ msgPost: { mode: "error", code: 200 } });
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'unexpected 200';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('Unexpected success status') >= 0",
    8000, "unexpected-status banner");
  if (await ctx.eval("document.getElementById('msg-body').value") !== "unexpected 200") {
    throw new Error("input not preserved on an unexpected success status");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an unexpected success status fabricated a confirmed message");
  }

  // (3) A 201 whose body is UNREADABLE (not valid JSON): the confirmation
  // cannot be parsed at all, so the outcome is NOT confirmed. The input is
  // PRESERVED (nothing to display, nothing to resubmit blindly), no
  // confirmed message is fabricated, and the warning tells the user the
  // server reported success and to check the list before resubmitting.
  await ctx.ctl({ msgPost: { mode: "unreadable" }, messages: { total: 0, messages: [] } });
  await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
  const c3 = (await ctx.counters()).msgPosts;
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'unreadable ack';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('could not be read') >= 0",
    8000, "unreadable-ack banner");
  await sleep(300); // an automatic retry would show up here
  if ((await ctx.counters()).msgPosts !== c3 + 1) {
    throw new Error("the unreadable-ack submission was retried automatically");
  }
  if (await ctx.eval("document.getElementById('msg-body').value") !== "unreadable ack") {
    throw new Error("input not preserved after a 201 with an unreadable body");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-confirmed-row') !== null")) {
    throw new Error("an unreadable ack fabricated a confirmed message row");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an unreadable ack fabricated a confirmed pill");
  }
  if (await ctx.eval("document.getElementById('msg-submit').disabled")) {
    throw new Error("submit button stuck disabled after an unreadable ack");
  }
});

scenario("msg.ack_field_validation_rejects_noncanonical_and_incomplete", async (ctx) => {
  // Milestone 6B Stage 2 corrections, section 5: the 201 acknowledgment is
  // validated against the FULL API contract — canonical message ID, body,
  // origin, creation timestamp. Every violation class is rejected honestly:
  // nothing is displayed as confirmed and the input is PRESERVED (the server
  // REPORTED a 201, but the ack content is untrustworthy, so the outcome is
  // not a validated confirmation and the user must check the list before
  // resubmitting).
  // Each payload is a 201 acknowledgment violating ONE required field of
  // the API contract (the stub serves it verbatim).
  const badAcks = [
    { name: "uppercase (non-canonical) ID", body: { id: "019C0F1E-6C0A-7C00-8000-0000000000AA", body: "x", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" } },
    { name: "non-v7 ID", body: { id: "019c0f1e-6c0a-4c00-8000-0000000000a4", body: "x", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" } },
    { name: "hyphenless ID", body: { id: "019c0f1e6c0a7c0080000000000a5", body: "x", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" } },
    { name: "missing body", body: { id: MSG_ID_CONFIRM, origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" } },
    { name: "empty body", body: { id: MSG_ID_CONFIRM, body: "", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" } },
    { name: "missing origin", body: { id: MSG_ID_CONFIRM, body: "x", created_at: "2026-12-04T12:00:00Z" } },
    { name: "malformed created_at", body: { id: MSG_ID_CONFIRM, body: "x", origin: "gossipgrid-0", created_at: "not-a-timestamp" } },
    { name: "missing created_at", body: { id: MSG_ID_CONFIRM, body: "x", origin: "gossipgrid-0" } },
  ];
  await ctx.ctl({ messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  await ctx.waitFor("document.getElementById('msg-empty') && !document.getElementById('msg-empty').hidden", 8000, "empty list");

  for (let i = 0; i < badAcks.length; i++) {
    const bad = badAcks[i];
    await ctx.ctl({ msgPost: { mode: "badack", body: bad.body } });
    const c0 = (await ctx.counters()).msgPosts;
    // Reset the banner so the per-iteration signal is specific.
    await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
    await ctx.eval(
      "(function(){ document.getElementById('msg-body').value = 'ack probe " + i + "';" +
      " document.getElementById('msg-form').requestSubmit(); })()");
    // The submit disables the button synchronously; the response handling
    // re-enables it in the finally pattern. Observing it enabled again
    // means the whole chain (banner included) completed.
    await ctx.waitFor(
      "document.getElementById('msg-submit').disabled === false",
      8000, "response handled for " + bad.name);
    await sleep(150); // let any (wrong) follow-up state settle
    if ((await ctx.counters()).msgPosts !== c0 + 1) {
      throw new Error("msgPosts delta wrong for " + bad.name + " (automatic retry?)");
    }
    await ctx.waitFor(
      "(document.getElementById('banner').textContent || '').indexOf('malformed') >= 0",
      5000, "malformed-ack banner for " + bad.name);
    if (await ctx.eval("document.querySelector('#msg-list .msg-confirmed-row') !== null")) {
      throw new Error("a malformed ack fabricated a confirmed row (" + bad.name + ")");
    }
    if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
      throw new Error("a malformed ack fabricated a confirmed pill (" + bad.name + ")");
    }
    // A malformed ack is NOT a validated confirmation: the input is
    // PRESERVED even though the 201 reported storage, so the user can
    // check the list before resubmitting.
    if (await ctx.eval("document.getElementById('msg-body').value") !== "ack probe " + i) {
      throw new Error("input not preserved after a 201 with a malformed ack (" + bad.name + ")");
    }
  }
});

scenario("msg.intermediary_5xx_is_ambiguous_while_4xx_is_definitive", async (ctx) => {
  // Milestone 6B Stage 2 corrections, section 5: outcome classification.
  // An intermediary-generated 5xx does NOT establish that no commit
  // occurred (ambiguous); a 4xx is a definitive rejection. A 503 is
  // treated as AMBIGUOUS too: the app cannot establish that it is the
  // replica's own definitive pre-admission refusal rather than an
  // intermediary's "no ready backend" response, so it must not claim a
  // definitive rejection. No automatic retry in any case; the input is
  // preserved.
  await ctx.ctl({ msgPost: { mode: "error", code: 502 }, messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  await ctx.waitFor("document.getElementById('msg-empty') && !document.getElementById('msg-empty').hidden", 8000, "empty list");

  // (1) 502: AMBIGUOUS — never claimed as a definitive rejection.
  await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
  const c0 = (await ctx.counters()).msgPosts;
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'ambiguous 502';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('may or may not have been stored') >= 0",
    8000, "ambiguous-outcome banner");
  await sleep(400); // an automatic retry would show up here
  if ((await ctx.counters()).msgPosts !== c0 + 1) {
    throw new Error("the ambiguous submission was retried automatically");
  }
  if (await ctx.eval("document.getElementById('msg-body').value") !== "ambiguous 502") {
    throw new Error("input not preserved for an ambiguous 5xx outcome");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an ambiguous 5xx fabricated a confirmed message");
  }

  // (2) 400: DEFINITIVE rejection — the replica validated and refused.
  await ctx.ctl({ msgPost: { mode: "error", code: 400 } });
  await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
  const c1 = (await ctx.counters()).msgPosts;
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'definitive 400';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('message body is invalid') >= 0",
    8000, "definitive-rejection banner");
  await sleep(300);
  if ((await ctx.counters()).msgPosts !== c1 + 1) {
    throw new Error("the definitive rejection was retried automatically");
  }
  const banner2 = await ctx.eval("document.getElementById('banner').textContent");
  if (banner2.indexOf("may or may not") >= 0) {
    throw new Error("a definitive 4xx rejection was labeled ambiguous: " + banner2);
  }
  if (await ctx.eval("document.getElementById('msg-body').value") !== "definitive 400") {
    throw new Error("input not preserved for a definitive 4xx rejection");
  }

  // (3) 503: AMBIGUOUS like every other 5xx — the app cannot establish
  // that it is the replica's own definitive pre-admission refusal rather
  // than an intermediary's "no ready backend" response, so it must not
  // claim a definitive rejection. Keep the input; never retry.
  await ctx.ctl({ msgPost: "unavailable" });
  await ctx.eval("(function(){ var b = document.getElementById('banner'); b.className = 'banner'; b.textContent = ''; })()");
  const c2 = (await ctx.counters()).msgPosts;
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'unavailable 503';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor(
    "(document.getElementById('banner').textContent || '').indexOf('may or may not have been stored') >= 0",
    8000, "ambiguous 503 banner");
  await sleep(300);
  if ((await ctx.counters()).msgPosts !== c2 + 1) {
    throw new Error("the ambiguous 503 submission was retried automatically");
  }
  const banner3 = await ctx.eval("document.getElementById('banner').textContent");
  if (banner3.indexOf("not ready to accept messages") >= 0) {
    throw new Error("a 503 was claimed as a definitive pre-admission refusal: " + banner3);
  }
  if (await ctx.eval("document.getElementById('msg-body').value") !== "unavailable 503") {
    throw new Error("input not preserved for an ambiguous 503 outcome");
  }
  if (await ctx.eval("document.querySelector('#msg-list .msg-pill') !== null")) {
    throw new Error("an ambiguous 503 fabricated a confirmed message");
  }
});

scenario("msg.stale_error_banner_never_overwrites_newer_success", async (ctx) => {
  // Milestone 6B Stage 2 corrections, section 5: the stale-response guard
  // covers ERROR and banner updates, not only successful list data. A
  // delayed failing list request must never paint an error banner over a
  // newer successful observation.
  await ctx.ctl({ messages: { mode: "error", code: 500, ms: 1500 } });
  await ctx.goto("/"); // list request A starts (slow failure)
  await sleep(250);    // A is in flight

  // A newer, fast, SUCCESSFUL list request completes first.
  await ctx.ctl({
    messages: {
      total: 1,
      messages: [{ id: "fresh-C1", body: "fresh list C", origin: "gossipgrid-1", created_at: "2026-12-04T12:00:00Z" }],
    },
  });
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await ctx.waitFor("document.getElementById('msg-list').textContent.indexOf('fresh list C') >= 0", 5000, "newer list rendered");

  // Wait past the delayed failure's arrival: it must be DROPPED.
  await sleep(1800);
  const banner = await ctx.eval("(function(){ var b = document.getElementById('banner'); return {cls: b.className, text: b.textContent}; })()");
  if (banner.cls.indexOf("show") >= 0) {
    throw new Error("an obsolete failing request painted a banner over a newer success: " + JSON.stringify(banner));
  }
  const text = await ctx.eval("document.getElementById('msg-list').textContent");
  if (text.indexOf("fresh list C") < 0) throw new Error("the newer successful observation was lost");
});

scenario("msg.confirmed_retention_is_bounded_in_count_and_lifetime", async (ctx) => {
  await ctx.ctl({ msgPost: { mode: "ok", id: MSG_ID_TTL }, messages: { total: 0, messages: [] } });
  await ctx.goto("/");
  // Shorten the display-retention window through the documented test seam
  // (it affects only the browser-side display-merge window).
  await ctx.eval("window.GossipGridTestHooks = { msgRecentConfirmedTTLms: 400 };");
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'ttl probe';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("document.querySelector('#msg-list .msg-pill') !== null", 8000, "confirmed pill");
  const s1 = await ctx.eval("window.GossipGridMessages.stats()");
  if (s1.ttlMs !== 400) throw new Error("lifetime test seam not applied: " + JSON.stringify(s1));
  if (s1.recentConfirmed !== 1) throw new Error("recentConfirmed = " + s1.recentConfirmed + ", want 1");

  // LIFETIME: after the window expires the confirmation is pruned and no
  // longer merged into the view — the server list is the only source.
  await sleep(600);
  await ctx.eval("document.getElementById('msg-refresh').click()");
  await sleep(400);
  const ids = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('#msg-list .msg-id'), function(e){ return e.textContent; })");
  if (ids.indexOf(MSG_ID_TTL) >= 0) {
    throw new Error("an expired confirmation is still merged into the view: " + JSON.stringify(ids));
  }
  const s2 = await ctx.eval("window.GossipGridMessages.stats()");
  if (s2.recentConfirmed !== 0) throw new Error("expired entry not pruned: " + JSON.stringify(s2));

  // COUNT: the bounded FIFO retains at most 10 confirmations.
  await ctx.eval("delete window.GossipGridTestHooks;");
  for (let i = 0; i < 12; i++) {
    await ctx.ctl({ msgPost: { mode: "ok", id: msgID(900 + i) } });
    await ctx.eval(
      "(function(){ document.getElementById('msg-body').value = 'count probe " + i + "';" +
      " document.getElementById('msg-form').requestSubmit(); })()");
    await ctx.waitFor(
      "(function(){ var found = Array.prototype.some.call(document.querySelectorAll('#msg-list .msg-id'), function(e){" +
      " return e.textContent === '" + msgID(900 + i) + "'; });" +
      " return found && document.getElementById('msg-submit').disabled === false; })()",
      8000, "confirmation " + i);
  }
  const s3 = await ctx.eval("window.GossipGridMessages.stats()");
  if (s3.recentConfirmed !== 10) {
    throw new Error("recentConfirmed = " + s3.recentConfirmed + ", want 10 (bounded count)");
  }
  const rows = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('#msg-list .msg-id'), function(e){ return e.textContent; })");
  if (rows.indexOf(msgID(900)) >= 0) throw new Error("FIFO eviction did not drop the oldest confirmations");
  if (rows.indexOf(msgID(911)) < 0) throw new Error("newest confirmation missing: " + JSON.stringify(rows));
});

// == Telemetry panel: rendering, filter, dedup, restart, piggyback ===========

const twoReplicaTelFixture = () => telView([
  telReplica("gossipgrid-0", telPage("0123456789abcdef0123456789abcdef", [
    telEvent({ stream_id: "0123456789abcdef0123456789abcdef", seq: 1, timestamp: "2026-12-04T12:00:00Z", kind: "message_local", outcome: "stored", message_id: "evt-alpha-1" }),
    telEvent({ stream_id: "0123456789abcdef0123456789abcdef", seq: 2, timestamp: "2026-12-04T12:00:05Z", kind: "gossip_inbound", outcome: "inserted", peer: "gossipgrid-1", message_id: "evt-beta-2" }),
  ]), { is_local: true, discovery_state: "local" }),
  telReplica("gossipgrid-1", telPage("fedcba9876543210fedcba9876543210", [
    telEvent({ stream_id: "fedcba9876543210fedcba9876543210", seq: 1, timestamp: "2026-12-04T12:00:10Z", kind: "lifecycle_transition", outcome: "committed", prev_state: "STARTING", new_state: "READY" }),
    telEvent({ stream_id: "fedcba9876543210fedcba9876543210", seq: 2, timestamp: "2026-12-04T12:00:15Z", kind: "gossip_inbound", outcome: "duplicate", message_id: "evt-beta-2", peer: "gossipgrid-0" }),
  ])),
]);

scenario("tel.panel_renders_events_newest_first_and_filters_by_message_id", async (ctx) => {
  await ctx.ctl({ cluster: healthy3(), telemetry: twoReplicaTelFixture() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 4", 8000, "4 telemetry rows");

  // Newest first: the 12:00:15 gossip_inbound/duplicate event leads.
  const first = await ctx.eval(
    "(function(){ var tr = document.querySelector('#tel-events tr');" +
    " return {kind: tr.querySelector('.tel-kind').textContent," +
    "  outcome: tr.querySelector('.tel-outcome').textContent," +
    "  mid: tr.querySelector('.tel-msgid').getAttribute('title')}; })()");
  if (first.kind !== "gossip_inbound" || first.outcome !== "duplicate" || first.mid !== "evt-beta-2") {
    throw new Error("newest row wrong (ordering broken): " + JSON.stringify(first));
  }
  const last = await ctx.eval(
    "(function(){ var rows = document.querySelectorAll('#tel-events tr');" +
    " var tr = rows[rows.length - 1];" +
    " return {kind: tr.querySelector('.tel-kind').textContent, mid: tr.querySelector('.tel-msgid').getAttribute('title')}; })()");
  if (last.kind !== "message_local" || last.mid !== "evt-alpha-1") {
    throw new Error("oldest row wrong: " + JSON.stringify(last));
  }

  const availability = await ctx.eval("document.getElementById('tel-availability').textContent");
  if (!availability.includes("2 observed")) throw new Error("summary availability wrong: " + availability);
  const retained = await ctx.eval("document.getElementById('tel-retained').textContent");
  if (!retained.includes("Retained events: 4")) throw new Error("summary retained wrong: " + retained);
  if (!(await ctx.isVisible("#tel-warning"))) { /* hidden expected */ }
  if (await ctx.eval("!document.getElementById('tel-warning').hidden")) {
    throw new Error("healthy telemetry must not show a warning strip");
  }

  // Filter by message ID substring.
  await ctx.eval(
    "(function(){ var i = document.getElementById('tel-filter'); i.value = 'evt-beta';" +
    " i.dispatchEvent(new Event('input', {bubbles:true})); })()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 5000, "filtered rows");
  const countText = await ctx.eval("document.getElementById('tel-event-count').textContent");
  if (!countText.includes("filtered by message ID")) throw new Error("count text missing filter note: " + countText);

  // A filter matching nothing explains itself instead of showing an empty table.
  await ctx.eval(
    "(function(){ var i = document.getElementById('tel-filter'); i.value = 'zzz-no-match';" +
    " i.dispatchEvent(new Event('input', {bubbles:true})); })()");
  await ctx.waitFor("!document.getElementById('tel-empty').hidden", 5000, "no-match empty state");
  const emptyText = await ctx.eval("document.getElementById('tel-empty').textContent");
  if (!/No events match the current message ID filter/.test(emptyText)) {
    throw new Error("empty state text wrong: " + JSON.stringify(emptyText));
  }

  // Clearing the filter restores the full bounded list.
  await ctx.eval(
    "(function(){ var i = document.getElementById('tel-filter'); i.value = '';" +
    " i.dispatchEvent(new Event('input', {bubbles:true})); })()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 4", 5000, "rows after clearing filter");
});

scenario("tel.authority_classification_distinguishes_current_historical_unknown_disabled", async (ctx) => {
  // Lifecycle enabled with an established context; events recorded under
  // the current epoch, under a historical epoch, and with no authority at
  // all (Milestone 6B Stage 2, section 3).
  const view = telView([
    telReplica("gossipgrid-0", telPage("stream-auth-aaaa", [
      telEvent({ stream_id: "stream-auth-aaaa", seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-cur",
        cluster_id: "cluster-a", epoch_id: "epoch-cur" }),
      telEvent({ stream_id: "stream-auth-aaaa", seq: 2, timestamp: "2026-12-04T12:00:01Z", message_id: "m-hist",
        cluster_id: "cluster-a", epoch_id: "epoch-old" }),
      telEvent({ stream_id: "stream-auth-aaaa", seq: 3, timestamp: "2026-12-04T12:00:02Z", message_id: "m-unk" }),
    ])),
  ], {
    authority: { lifecycle_enabled: true, cluster_id: "cluster-a", epoch_id: "epoch-cur" },
  });
  await ctx.ctl({ cluster: healthy3(), telemetry: view });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 3", 8000, "3 authority rows");

  // The summary reports the established authority context (never a guess).
  const authSummary = await ctx.eval("document.getElementById('tel-authority').textContent");
  if (!authSummary.includes("Authority: cluster-a") || !authSummary.includes("epoch-cur")) {
    throw new Error("authority summary wrong: " + authSummary);
  }

  // Per-row classification (newest first: m-unk, m-hist, m-cur).
  const rows = await ctx.eval(
    "(function(){ var out = []; document.querySelectorAll('#tel-events tr').forEach(function(tr){" +
    " out.push({ mid: tr.querySelector('.tel-msgid').getAttribute('title')," +
    "  auth: tr.querySelector('.tel-authority').textContent.trim()," +
    "  cls: tr.querySelector('.tel-authority').className }); }); return out; })()");
  const want = [
    { mid: "m-unk", auth: "unknown", cls: "tel-auth-unknown" },
    { mid: "m-hist", auth: "historical", cls: "tel-auth-historical" },
    { mid: "m-cur", auth: "current", cls: "tel-auth-current" },
  ];
  if (rows.length !== 3) throw new Error("expected 3 rows, got " + JSON.stringify(rows));
  for (let i = 0; i < 3; i++) {
    if (rows[i].mid !== want[i].mid || rows[i].auth !== want[i].auth ||
      rows[i].cls.indexOf(want[i].cls) === -1) {
      throw new Error("authority classification wrong at row " + i + ": " + JSON.stringify(rows[i]) + " want " + JSON.stringify(want[i]));
    }
  }

  // The Stage 3 history interface exposes the same conservative
  // classification (snapshot context, never a guess).
  const iface = await ctx.eval(
    "(function(){ return {" +
    " ctx: window.GossipGridTelemetry.authority()," +
    " cur: window.GossipGridTelemetry.authorityClass({cluster_id: 'cluster-a', epoch_id: 'epoch-cur'})," +
    " hist: window.GossipGridTelemetry.authorityClass({cluster_id: 'cluster-a', epoch_id: 'epoch-old'})," +
    " unk: window.GossipGridTelemetry.authorityClass({}) }; })()");
  if (iface.ctx.lifecycleEnabled !== true || iface.ctx.clusterId !== "cluster-a" || iface.ctx.epochId !== "epoch-cur") {
    throw new Error("interface authority context wrong: " + JSON.stringify(iface.ctx));
  }
  if (iface.cur !== "current" || iface.hist !== "historical" || iface.unk !== "unknown") {
    throw new Error("interface authorityClass wrong: " + JSON.stringify(iface));
  }

  // Lifecycle-disabled operation: unknown authority stays unknown and is
  // labeled as such — never fabricated as a context.
  const disabledView = telView([
    telReplica("gossipgrid-0", telPage("stream-auth-bbbb", [
      telEvent({ stream_id: "stream-auth-bbbb", seq: 1, timestamp: "2026-12-04T12:00:03Z", message_id: "m-dis" }),
    ])),
  ]);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledView });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 1", 8000, "1 disabled row");
  const disRow = await ctx.eval(
    "(function(){ var tr = document.querySelector('#tel-events tr');" +
    " return { auth: tr.querySelector('.tel-authority').textContent.trim()," +
    "  cls: tr.querySelector('.tel-authority').className }; })()");
  if (disRow.auth !== "no lifecycle" || disRow.cls.indexOf("tel-auth-disabled") === -1) {
    throw new Error("lifecycle-disabled classification wrong: " + JSON.stringify(disRow));
  }
  const disSummary = await ctx.eval("document.getElementById('tel-authority').textContent");
  if (!disSummary.includes("lifecycle protection disabled")) {
    throw new Error("disabled authority summary wrong: " + disSummary);
  }
  const disIface = await ctx.eval("window.GossipGridTelemetry.authorityClass({})");
  if (disIface !== "lifecycle-disabled") {
    throw new Error("interface disabled classification wrong: " + disIface);
  }
});

scenario("tel.dedup_across_polls_and_client_stream_restart_detection", async (ctx) => {
  const pageA = () => telView([
    telReplica("gossipgrid-0", telPage("stream-one-aaaa", [
      telEvent({ stream_id: "stream-one-aaaa", seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-1" }),
      telEvent({ stream_id: "stream-one-aaaa", seq: 2, timestamp: "2026-12-04T12:00:01Z", message_id: "m-1" }),
    ])),
  ]);
  await ctx.ctl({ cluster: healthy3(), telemetry: pageA() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 8000, "2 rows from stream one");

  // Re-serving the identical page must not duplicate history rows.
  await ctx.eval("document.getElementById('tel-refresh').click()");
  await sleep(600);
  let rows = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (rows !== 2) throw new Error("history duplicated across polls: " + rows + " rows, want 2");
  if (await ctx.eval("!document.getElementById('tel-warning').hidden")) {
    throw new Error("a same-stream refresh must not raise a restart warning");
  }

  // A NEW stream identity for the same replica is a peer process restart:
  // it must be reported explicitly, and the new stream's events merge in.
  const pageB = telView([
    telReplica("gossipgrid-0", telPage("stream-two-bbbb", [
      telEvent({ stream_id: "stream-two-bbbb", seq: 3, timestamp: "2026-12-04T12:00:02Z", message_id: "m-2" }),
    ])),
  ]);
  await ctx.ctl({ telemetry: pageB });
  await ctx.eval("document.getElementById('tel-refresh').click()");
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('identity changed') >= 0; })()",
    8000, "stream restart warning");
  const warning = await ctx.eval("document.getElementById('tel-warning').textContent");
  if (!warning.includes("gossipgrid-0")) throw new Error("restart warning does not name the replica: " + warning);
  rows = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (rows !== 3) throw new Error("events from both streams not merged: " + rows + " rows, want 3");
});

scenario("tel.disabled_state_is_honest_and_refresh_piggybacks_on_cluster_view", async (ctx) => {
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('disabled') >= 0; })()",
    8000, "disabled warning");
  const retained = await ctx.eval("document.getElementById('tel-retained').textContent");
  if (!retained.includes("Retained events: 0")) throw new Error("disabled summary wrong: " + retained);
  const emptyText = await ctx.eval("document.getElementById('tel-empty').textContent");
  if (!/No telemetry events collected yet/.test(emptyText)) {
    throw new Error("disabled empty state wrong: " + JSON.stringify(emptyText));
  }

  // Piggyback: one cluster-view refresh drives exactly one telemetry fetch
  // (no second timer, one request per cv load).
  await ctx.ctl({ resetCounters: true });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  const piggyback = await (async () => {
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const c = await ctx.counters();
      if (c.telRequests >= 1) return c;
      await sleep(100);
    }
    return null;
  })();
  if (!piggyback) throw new Error("cluster-view refresh did not trigger a telemetry fetch");
  if (piggyback.cvRequests !== 1 || piggyback.telRequests !== 1) {
    throw new Error("piggyback mismatch: cvRequests=" + piggyback.cvRequests + ", telRequests=" + piggyback.telRequests + ", want 1 each");
  }

  // Overlap guard: a slow telemetry response + rapid triple-click still
  // produces exactly one in-flight request.
  await ctx.ctl({ telemetry: { mode: "slow", ms: 1200, fixture: disabledTelView() }, resetCounters: true });
  await ctx.eval(
    "(function(){ var b = document.getElementById('tel-refresh'); b.click(); b.click(); b.click(); })()");
  await sleep(400);
  const slow = await ctx.counters();
  if (slow.telRequests !== 1) {
    throw new Error("telRequests during rapid triple-click on a slow response = " + slow.telRequests + ", want 1");
  }
});

scenario("tel.incremental_collection_follows_per_source_cursors", async (ctx) => {
  // The section-4 incremental mechanism: the first page is truncated
  // (has_more + next_seq), so ONE coordinated poll performs a bounded
  // catch-up continuation carrying the per-SOURCE cursor
  // <identity>:<stream_id>:<after_seq>. The second view is served with a
  // DIFFERENT observer_id — the cursor is keyed by source identity, never
  // by the serving web replica (Kubernetes load balancing).
  const sid = "incr-stream-0001";
  const ev = (seq, mid) => telEvent({
    stream_id: sid, seq,
    timestamp: "2026-12-04T12:00:0" + seq + "Z",
    message_id: mid,
  });
  const page1 = telPage(sid, [ev(1, "m-incr-1"), ev(2, "m-incr-2")], { has_more: true, next_seq: 2 });
  const page2 = telPage(sid, [ev(3, "m-incr-3")], {});
  const view1 = telView([telReplica("gossipgrid-0", page1)], { observer_id: "gossipgrid-0" });
  const view2 = telView([telReplica("gossipgrid-0", page2)], { observer_id: "gossipgrid-1" });
  // The cluster view fails so no piggybacked poll can consume a scripted
  // view out of order: the telemetry request sequence is deterministic.
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [view1, view2] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 3", 8000, "all events via bounded catch-up");

  const c = await ctx.counters();
  if (c.telRequests !== 2) {
    throw new Error("telRequests = " + c.telRequests + ", want 2 (initial + one bounded continuation)");
  }
  if (c.telAfterCount < 1) {
    throw new Error("the browser never sent an incremental cursor parameter");
  }
  // The continuation round carried the source identity, the expected
  // stream identity, and the exact cursor.
  if (c.telLastAfter !== "gossipgrid-0:" + sid + ":2") {
    throw new Error("continuation cursor wrong: " + JSON.stringify(c.telLastAfter));
  }
  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.catchupPending) {
    throw new Error("catchupPending set although the stream was fully collected");
  }
  const cursors = await ctx.eval("window.GossipGridTelemetry.cursors()");
  const cur = cursors["gossipgrid-0"];
  if (!cur || cur.streamId !== sid || cur.afterSeq !== 3) {
    throw new Error("cursor did not advance to the last collected sequence: " + JSON.stringify(cur));
  }
  // Each collected event appears exactly once (no snapshot re-fetch churn).
  const mids = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('#tel-events .tel-msgid'), function(e){ return e.getAttribute('title'); })");
  const sorted = mids.slice().sort();
  if (sorted.join(",") !== "m-incr-1,m-incr-2,m-incr-3") {
    throw new Error("collected message IDs wrong or duplicated: " + JSON.stringify(sorted));
  }
});

scenario("tel.bounded_catchup_budget_exposes_incomplete_history", async (ctx) => {
  // A stream that perpetually reports a forward continuation: the bounded
  // catch-up budget (initial + a fixed number of rounds) must stop the
  // loop and EXPOSE the incomplete history — never loop unbounded, never
  // imply the shown history is complete.
  const sid = "endless-stream-0001";
  const endless = telView([telReplica("gossipgrid-0", telPage(sid, [
    telEvent({ stream_id: sid, seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-endless" }),
  ], { has_more: true, next_seq: 50 }))]);
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [endless] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("window.GossipGridTelemetry.stats().catchupPending === true", 8000, "catch-up budget exhausted");
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('Incomplete history') >= 0; })()",
    5000, "incomplete-history warning");

  const c = await ctx.counters();
  if (c.telRequests !== 3) {
    throw new Error("telRequests = " + c.telRequests + ", want 3 (initial + 2 bounded catch-up rounds)");
  }
  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.historyCount !== 1) throw new Error("historyCount = " + stats.historyCount + ", want 1");
  // The cursor advanced to the server's continuation point: the next poll
  // continues from there instead of re-snapshotting.
  const cursors = await ctx.eval("window.GossipGridTelemetry.cursors()");
  if (!cursors["gossipgrid-0"] || cursors["gossipgrid-0"].afterSeq !== 50) {
    throw new Error("cursor did not advance to next_seq: " + JSON.stringify(cursors));
  }
});

scenario("tel.history_loss_evidence_persists_across_catchup_rounds", async (ctx) => {
  // Milestone 6B Stage 2 corrections, section 4: a later SUCCESSFUL
  // continuation page must not erase the evidence that an EARLIER page
  // reported a gap. Round 1 reports gap_before_cursor; round 2 is a clean
  // same-stream continuation — the gap evidence persists.
  const sid = "gap-persist-stream-001";
  const view1 = telView([telReplica("gossipgrid-0", telPage(sid, [
    telEvent({ stream_id: sid, seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-gap-1" }),
    telEvent({ stream_id: sid, seq: 2, timestamp: "2026-12-04T12:00:01Z", message_id: "m-gap-2" }),
  ], { gap_before_cursor: true }))]);
  const view2 = telView([telReplica("gossipgrid-0", telPage(sid, [
    telEvent({ stream_id: sid, seq: 3, timestamp: "2026-12-04T12:00:02Z", message_id: "m-gap-3" }),
    telEvent({ stream_id: sid, seq: 4, timestamp: "2026-12-04T12:00:03Z", message_id: "m-gap-4" }),
  ]))]);
  // The cluster view fails so no piggybacked poll can consume a scripted
  // view out of order.
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [view1, view2] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 8000, "round-1 events");
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('History gap reported for gossipgrid-0') >= 0; })()",
    5000, "round-1 gap warning");

  // Round 2: a clean same-stream continuation page.
  await ctx.eval("document.getElementById('tel-refresh').click()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 4", 8000, "round-2 events merged");

  // The clean page does NOT erase the earlier gap evidence.
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return w.textContent.indexOf('earlier collection round') >= 0; })()",
    5000, "persistent gap evidence");
  const warning = await ctx.eval("document.getElementById('tel-warning').textContent");
  if (warning.indexOf("does not erase that evidence") === -1) {
    throw new Error("persistent gap warning text wrong: " + warning);
  }
  const gapsSummary = await ctx.eval("document.getElementById('tel-gaps').textContent");
  if (gapsSummary.indexOf("Streams with reported gaps/restarts: 1") === -1) {
    throw new Error("persistent gap summary wrong: " + gapsSummary);
  }
  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.gapReportedCount !== 1) {
    throw new Error("stats.gapReportedCount = " + stats.gapReportedCount + ", want 1");
  }
});

scenario("tel.history_interface_returns_independent_deep_copies", async (ctx) => {
  // history() promises independent snapshot copies INCLUDING nested event
  // detail fields: mutating a returned event (or its nested counts) must
  // never reach the collected browser state.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([telReplica("gossipgrid-0", telPage("copy-stream-0001", [
      telEvent({
        stream_id: "copy-stream-0001", seq: 1, timestamp: "2026-12-04T12:00:00Z",
        message_id: "m-deep-1",
        counts: { inventoried: 5, inserted: 2, nested: { deep: [1, 2] } },
      }),
    ]))]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 1", 8000, "1 collected event");

  const res = await ctx.eval(
    "(function(){ var h = window.GossipGridTelemetry.history();" +
    " var h2 = window.GossipGridTelemetry.history();" +
    " if (h.length !== 1) return {err: 'history length ' + h.length};" +
    " if (h[0].event === h2[0].event) return {err: 'history() returned the same event reference twice'};" +
    " if (h[0].event.counts === h2[0].event.counts) return {err: 'nested counts object shared by reference'};" +
    " h[0].event.message_id = 'mutated';" +
    " h[0].event.counts.inserted = 999;" +
    " h[0].event.counts.nested.deep.push(3);" +
    " h[0].event.counts.extra = 1;" +
    " var h3 = window.GossipGridTelemetry.history();" +
    " return {" +
    "  mid: h3[0].event.message_id," +
    "  inserted: h3[0].event.counts.inserted," +
    "  deep: JSON.stringify(h3[0].event.counts.nested.deep)," +
    "  extraGone: h3[0].event.counts.extra === undefined," +
    "  mutatedCopy: h[0].event.message_id }; })()");
  if (res.err) throw new Error("history() sharing defect: " + res.err);
  if (res.mid !== "m-deep-1") throw new Error("state mutated through history(): message_id = " + res.mid);
  if (res.inserted !== 2) throw new Error("nested counts mutated through history(): inserted = " + res.inserted);
  if (res.deep !== "[1,2]") throw new Error("nested array mutated through history(): deep = " + res.deep);
  if (!res.extraGone) throw new Error("added field leaked into collected state");
  if (res.mutatedCopy !== "mutated") throw new Error("returned copy was not applied to the returned object");
});

scenario("tel.omitted_older_snapshot_history_is_reported_explicitly", async (ctx) => {
  // A fresh snapshot that intentionally trimmed older retained history
  // carries has_more WITHOUT a forward continuation cursor: the omission
  // is reported explicitly and never claimed to be collected.
  const sid = "snap-trim-stream-001";
  const view = telView([telReplica("gossipgrid-0", telPage(sid, [
    telEvent({ stream_id: sid, seq: 9, timestamp: "2026-12-04T12:00:08Z", message_id: "m-snap-9" }),
    telEvent({ stream_id: sid, seq: 10, timestamp: "2026-12-04T12:00:09Z", message_id: "m-snap-10" }),
  ], { count: 10, has_more: true }))]);
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [view] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('intentionally omitted 8 older retained event(s)') >= 0; })()",
    8000, "omitted-snapshot warning");

  // has_more WITHOUT next_seq must NOT trigger a continuation round: the
  // omitted history is not reachable forward, and the browser says so.
  const c = await ctx.counters();
  if (c.telRequests !== 1) {
    throw new Error("telRequests = " + c.telRequests + ", want 1 (no forward continuation for a trimmed snapshot)");
  }
  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.omittedOlderCount !== 1) {
    throw new Error("stats.omittedOlderCount = " + stats.omittedOlderCount + ", want 1");
  }
  const warning = await ctx.eval("document.getElementById('tel-warning').textContent");
  if (warning.indexOf("forward cursors never collect that history") === -1) {
    throw new Error("omitted-snapshot warning does not state unreachability: " + warning);
  }
});

scenario("tel.partial_membership_is_reported_distinctly_from_history_gaps", async (ctx) => {
  // An incomplete MEMBERSHIP observation (a replica missing from discovery
  // + capped member rows) is reported distinctly from incomplete event
  // history: the membership warning never masquerades as an event gap.
  const view = telView([
    telReplica("gossipgrid-0", telPage("member-stream-001", [
      telEvent({ stream_id: "member-stream-001", seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-mem-1" }),
    ])),
    telReplica("gossipgrid-1", telPage("member-stream-002", [
      telEvent({ stream_id: "member-stream-002", seq: 1, timestamp: "2026-12-04T12:00:01Z", message_id: "m-mem-2" }),
    ])),
    telReplica("gossipgrid-2", null, {
      discovery_state: "missing", observation_outcome: "missing_discovery",
      observed_at: "", telemetry: undefined,
    }),
  ], { omitted_member_count: 2 });
  await ctx.ctl({ cluster: healthy3(), telemetry: view });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 8000, "2 observed events");
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('Incomplete membership observation') >= 0; })()",
    5000, "membership warning");

  const warning = await ctx.eval("document.getElementById('tel-warning').textContent");
  if (warning.indexOf("1 missing from discovery") === -1) {
    throw new Error("membership warning does not account for the missing replica: " + warning);
  }
  if (warning.indexOf("2 member row(s) omitted by the cap") === -1) {
    throw new Error("membership warning does not account for capped member rows: " + warning);
  }
  if (warning.indexOf("Event-history completeness is reported separately") === -1) {
    throw new Error("membership warning does not distinguish itself from event-history gaps: " + warning);
  }
  // The distinction holds in BOTH directions: a membership gap is not an
  // event-history gap (no per-source gap warning, gap summary stays 0).
  if (warning.indexOf("History gap reported for gossipgrid-2") !== -1) {
    throw new Error("membership gap leaked into event-history gap reporting: " + warning);
  }
  const availability = await ctx.eval("document.getElementById('tel-availability').textContent");
  if (availability.indexOf("1 missing") === -1 || availability.indexOf("(partial)") === -1) {
    throw new Error("availability summary wrong: " + availability);
  }
  const gapsSummary = await ctx.eval("document.getElementById('tel-gaps').textContent");
  if (gapsSummary.indexOf("Streams with reported gaps/restarts: 0") === -1) {
    throw new Error("gap summary must stay 0 for a membership-only gap: " + gapsSummary);
  }
});

scenario("tel.forgotten_collection_state_is_accounted_for_not_claimed_safe", async (ctx) => {
  // Cursor eviction watermarks are BOUNDED: beyond the watermark cap, a
  // forgotten identity's collection state (and its loss evidence) is gone.
  // The UI accounts for the forgetting explicitly instead of claiming
  // previously discarded events can never be reintroduced under arbitrary
  // membership churn. 130 distinct identities exceed both caps (64 live +
  // 64 watermarks), so exactly 2 identities are fully forgotten.
  const replicas = [];
  for (let i = 0; i < 130; i++) {
    const sid = "churn-forgotten-" + i;
    replicas.push(telReplica("gossipgrid-" + i, telPage(sid, [
      telEvent({ stream_id: sid, seq: 1, timestamp: "2026-12-04T12:00:00Z", message_id: "m-f-" + i }),
    ])));
  }
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [telView(replicas)] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("window.GossipGridTelemetry.stats().historyCount === 130", 15000, "130 collected events");

  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.forgottenIdentities !== 2) {
    throw new Error("stats.forgottenIdentities = " + stats.forgottenIdentities + ", want 2 (130 identities - 64 live - 64 watermarks)");
  }
  if (stats.cursorCount !== 64) {
    throw new Error("stats.cursorCount = " + stats.cursorCount + ", want 64 (bounded live cursors)");
  }
  await ctx.waitFor(
    "(function(){ var w = document.getElementById('tel-warning');" +
    " return !w.hidden && w.textContent.indexOf('collection-state entry/entries were forgotten') >= 0; })()",
    5000, "forgotten-state warning");
  const warning = await ctx.eval("document.getElementById('tel-warning').textContent");
  if (warning.indexOf("MAY reappear") === -1) {
    throw new Error("forgotten-state warning must not claim evicted events can never return: " + warning);
  }
});

scenario("tel.bounded_membership_churn_keeps_state_bounded_and_cursors_per_source", async (ctx) => {
  // 70+ distinct source identities churn across three polls (members
  // appear, disappear, and reappear; a reappearing identity is served a
  // REDIVERED old event next to its new one). Every browser-side map must
  // stay bounded, redelivered/stale events must never duplicate history,
  // and cursors stay keyed per SOURCE identity across observer changes.
  const sidFor = (n) => "churn-stream-" + n;
  const evFor = (n, seq) => telEvent({
    stream_id: sidFor(n), seq,
    timestamp: "2026-12-04T12:00:00Z",
    message_id: "churn-" + n + "-" + seq,
  });
  const viewFor = (names, seqsFor, observer) => telView(
    names.map((n) => telReplica(n, telPage(sidFor(n), seqsFor(n).map((s) => evFor(n, s))))),
    { observer_id: observer });

  const churn1 = []; for (let i = 1; i <= 20; i++) churn1.push("churn-" + i);
  const churn2 = []; for (let i = 21; i <= 64; i++) churn2.push("churn-" + i);
  const churn3 = []; for (let i = 65; i <= 70; i++) churn3.push("churn-" + i);

  const view1 = viewFor(["stable-1"].concat(churn1), () => [1], "gossipgrid-0");
  const view2 = viewFor(churn2, () => [1], "gossipgrid-1"); // membership churn + different observer
  // Reappearance: stable-1 and churn-1..20 return with their NEW events;
  // churn-1..20 pages ALSO redeliver the old seq-1 event (stale).
  const view3 = viewFor(["stable-1"].concat(churn1).concat(churn3),
    (n) => (churn1.indexOf(n) >= 0 ? [1, 2] : n === "stable-1" ? [2] : [1]),
    "gossipgrid-0");

  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: [view1, view2, view3] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("window.GossipGridTelemetry.stats().historyCount === 21", 8000, "view1 collected");

  await ctx.eval("document.getElementById('tel-refresh').click()");
  await ctx.waitFor("window.GossipGridTelemetry.stats().historyCount === 65", 8000, "view2 collected");

  await ctx.eval("document.getElementById('tel-refresh').click()");
  await ctx.waitFor("window.GossipGridTelemetry.stats().historyCount === 92", 8000, "view3 collected");
  await sleep(300);

  const stats = await ctx.eval("window.GossipGridTelemetry.stats()");
  if (stats.cursorCount > 64) {
    throw new Error("cursor bookkeeping unbounded under churn: cursorCount = " + stats.cursorCount);
  }
  if (stats.restartedCount > 64) {
    throw new Error("restart bookkeeping unbounded under churn: restartedCount = " + stats.restartedCount);
  }
  if (stats.historyCount > 200) {
    throw new Error("history unbounded: " + stats.historyCount);
  }

  // No duplicate (identity, seq) pairs: redelivered/stale events never
  // re-enter the history.
  const dups = await ctx.eval(
    "(function(){ var seen = {}; var d = [];" +
    " window.GossipGridTelemetry.history().forEach(function(r){" +
    "  var k = r.identity + '|' + r.event.seq; if (seen[k]) d.push(k); seen[k] = true; });" +
    " return d; })()");
  if (dups.length > 0) throw new Error("duplicate history entries under churn: " + JSON.stringify(dups));

  // Per-source cursors: reappearance continued incrementally (stable-1's
  // seq-2 event was collected on top of its seq-1 event), and cursors are
  // keyed by source identity — never by the serving observer.
  const cursors = await ctx.eval("window.GossipGridTelemetry.cursors()");
  if (!cursors["stable-1"] || cursors["stable-1"].afterSeq !== 2) {
    throw new Error("stable-1 cursor wrong after churn: " + JSON.stringify(cursors["stable-1"]));
  }
  const stableEvents = await ctx.eval(
    "window.GossipGridTelemetry.history().filter(function(r){ return r.identity === 'stable-1'; }).map(function(r){ return r.event.seq; }).sort()");
  if (stableEvents.join(",") !== "1,2") {
    throw new Error("stable-1 events wrong: " + JSON.stringify(stableEvents));
  }
  const churn5 = await ctx.eval(
    "window.GossipGridTelemetry.history().filter(function(r){ return r.identity === 'churn-5'; }).map(function(r){ return r.event.seq; }).sort()");
  if (churn5.join(",") !== "1,2") {
    throw new Error("churn-5 events wrong (redelivery must not duplicate): " + JSON.stringify(churn5));
  }
});

scenario("tel.polling_respects_visibility_and_cancels_in_flight_work", async (ctx) => {
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: { mode: "slow", ms: 900, fixture: twoReplicaTelFixture() },
    resetCounters: true,
  });
  await ctx.goto("/");
  await sleep(250); // the initial slow telemetry fetch is in flight
  const c1 = await ctx.counters();
  if (c1.telRequests < 1) throw new Error("initial telemetry fetch did not start");

  // Hiding the tab cancels in-flight telemetry work and stops polling.
  await ctx.eval(
    "(function(){ Object.defineProperty(document, 'hidden', {configurable:true, get:function(){ return true; }});" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  await sleep(1300); // longer than the slow response delay
  const c2 = await ctx.counters();
  if (c2.telRequests !== c1.telRequests) {
    throw new Error("telemetry polled while the tab was hidden: " + c1.telRequests + " -> " + c2.telRequests);
  }

  // A manual cluster-view refresh WHILE HIDDEN must not trigger the
  // piggybacked telemetry poll (visibility is respected independently).
  await ctx.ctl({ telemetry: { mode: "json", fixture: twoReplicaTelFixture() } });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await sleep(600);
  const c3 = await ctx.counters();
  if (c3.telRequests !== c1.telRequests) {
    throw new Error("piggybacked telemetry ran while the tab was hidden: " + JSON.stringify(c3));
  }

  // Becoming visible again resumes collection immediately, and the
  // aborted poll left no stuck state (the guard was released).
  await ctx.eval(
    "(function(){ delete document.hidden; document.dispatchEvent(new Event('visibilitychange')); })()");
  const resumed = await (async () => {
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const c = await ctx.counters();
      if (c.telRequests > c1.telRequests) return true;
      await sleep(100);
    }
    return false;
  })();
  if (!resumed) throw new Error("no telemetry collection after the tab became visible again");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 4", 5000, "events rendered after resume");
});

// == Unified button system ====================================================

// == Selected-Message History (Milestone 6B Stage 3A) =========================

// Shared Stage 3A fixture helpers.
//
// Stream identities are CANONICAL 32-hex-digit strings — the exact form the
// telemetry recorder produces (16 bytes, lowercase hex) — so the fixtures
// match the real GET /api/telemetry contract. Every scripted page honours the
// browser's requested page limit (limit=50): no fixture page returns more
// than 50 events, and page sequences are contiguous (page N+1 starts at the
// previous page's last sequence + 1), exactly as the server's incremental
// cursor contract produces. First/last/count describe the RETAINED range,
// as the recorder reports it.
const SEL_STREAM = "0123456789abcdef0123456789abcdef";
const SEL_STREAM_REPLACEMENT = "fedcba9876543210fedcba9876543210";
const SEL_MSG_A = "01a24d12-2127-76aa-a29c-ca3787a13629";
const SEL_MSG_B = "01a24d12-2127-76aa-a29c-ca3787a13630";

// selEv builds one event of the selected-message fixture stream.
function selEv(seq, messageId, extra) {
  return telEvent(Object.assign({
    stream_id: SEL_STREAM,
    seq: seq,
    timestamp: "2026-12-04T12:00:00Z",
    kind: "gossip_inbound",
    outcome: "inserted",
    message_id: messageId || "",
  }, extra || {}));
}

// selPage builds one contract-honouring page on SEL_STREAM: `retained`
// describes the retained range {first, last, count} as the server reports it.
function selPage(events, retained, extra) {
  return telPage(SEL_STREAM, events, Object.assign({
    first_seq: retained.first,
    last_seq: retained.last,
    count: retained.count,
  }, extra || {}));
}

// selBuildStream builds the contract-honouring view sequence for a stream
// that retains `total` events and where matchAt maps absolute sequence ->
// messageId for the selected-message events:
//   - view 1: the FRESH SNAPSHOT the first cursor-less request receives —
//     the newest min(total, 50) retained events (has_more reports the
//     uncollected older history; a snapshot carries no continuation cursor),
//   - following views: the incremental retrieval pages — contiguous,
//     oldest-first, at most 50 events each, with has_more + next_seq while
//     the page is truncated by the limit.
function selBuildStream(total, matchAt) {
  const evFor = (s) => selEv(s, matchAt[s] || "unrelated-" + s);
  const range = (from, to) => {
    const out = [];
    for (let s = from; s <= to; s++) out.push(evFor(s));
    return out;
  };
  const snapCount = Math.min(total, 50);
  const snapshot = telView([telReplica("gossipgrid-0", selPage(
    range(total - snapCount + 1, total),
    { first: 1, last: total, count: total },
    total > 50 ? { has_more: true } : {}),
    { is_local: true, discovery_state: "local" })]);
  const views = [snapshot];
  for (let from = 1; from <= total; from += 50) {
    const to = Math.min(from + 49, total);
    views.push(telView([telReplica("gossipgrid-0", selPage(
      range(from, to),
      { first: 1, last: total, count: total },
      to === total ? {} : { has_more: true, next_seq: to })) ]));
  }
  return views;
}

// selWaitTelReady waits until the telemetry panel has rendered its first
// response (the deterministic readiness signal for scenarios that select a
// message before loading events).
function selWaitTelReady(ctx) {
  return ctx.waitFor(
    "(function(){ var el = document.getElementById('tel-availability');" +
    " return el && el.textContent.indexOf('Replicas:') === 0; })()",
    8000, "telemetry panel ready");
}

// selWaitCounter polls the stub counters until the predicate holds.
async function selWaitCounter(ctx, pred, timeoutMs, what) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const c = await ctx.counters();
    if (pred(c)) return c;
    if (Date.now() > deadline) throw new Error("timeout waiting for counters: " + what);
    await sleep(50);
  }
}

scenario("selmsg.submission_auto_selects_message_and_shows_dedicated_history", async (ctx) => {
  // A successful submission auto-selects the message for dedicated history.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", selPage(
        [selEv(1, msgId, { kind: "message_local", outcome: "stored" })],
        { first: 1, last: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
    msgPost: { mode: "ok", id: msgId, body: "test message", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    messages: { messages: [{ id: msgId, body: "test message", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" }], total: 1 },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length >= 1", 8000, "telemetry row");

  // Submit a message.
  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'test message';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("document.getElementById('selmsg-container') && !document.getElementById('selmsg-container').hidden", 8000, "selmsg container visible");

  // Verify the selected message ID is displayed.
  const selId = await ctx.eval("document.getElementById('selmsg-id').textContent");
  if (!selId.includes(msgId)) throw new Error("selected message ID not shown: " + selId);

  // Verify the public interface reports the selection.
  const stats = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const s = JSON.parse(stats);
  if (s.messageId !== msgId) throw new Error("stats.messageId wrong: " + JSON.stringify(s));
  if (s.historyCount < 1) throw new Error("stats.historyCount should be >= 1 after seeding: " + JSON.stringify(s));
});

scenario("selmsg.matching_events_survive_200_unrelated_events", async (ctx) => {
  // Selected-message events are preserved even when >200 unrelated events
  // would displace them from the general 200-event history. The unrelated
  // flood is delivered in CONTRACT-HONOURING pages — 4x50 + 6 = 206 events
  // in contiguous 50-event pages, exactly what incremental collection with
  // limit=50 produces — never one impossible 206-event page.
  // Two-phase: select first, then load events so capture happens before eviction.
  const msgId = SEL_MSG_A;
  await ctx.ctl({ cluster: "error:500", telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);

  // Select the message BEFORE loading events.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Five contiguous pages (seq 1..206); seq 1 matches the selected message.
  const views = [];
  let seq = 0;
  for (let p = 0; p < 5; p++) {
    const pageSize = p < 4 ? 50 : 6;
    const events = [];
    for (let i = 0; i < pageSize; i++) {
      seq++;
      events.push(seq === 1
        ? selEv(1, msgId, { kind: "message_local", outcome: "stored" })
        : selEv(seq, "unrelated-" + seq));
    }
    views.push(telView([telReplica("gossipgrid-0",
      selPage(events, { first: 1, last: seq, count: seq }),
      { is_local: true, discovery_state: "local" })]));
  }
  await ctx.ctl({ telemetry: { mode: "script", views: views } });
  for (let k = 1; k <= 5; k++) {
    await ctx.eval("window.GossipGridTelemetry.reload()");
    // The general history caps at 200: pages 1-4 fill it, page 5 evicts.
    await ctx.waitFor(
      "window.GossipGridTelemetry.stats().historyCount === " + Math.min(50 * k, 200),
      8000, "page " + k + " merged");
  }
  // The final page pushes the general history over its 200-event cap: the
  // 6 excess events are explicitly accounted for as browser evictions.
  await ctx.waitFor("window.GossipGridTelemetry.stats().browserEvicted === 6", 8000, "general eviction");

  // The selected history should have the 1 matching event.
  const selHist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const hist = JSON.parse(selHist);
  if (hist.length !== 1) throw new Error("expected 1 selected event, got " + hist.length);
  if (hist[0].event.message_id !== msgId) throw new Error("wrong event in selected history");

  // General history should have evicted some events (>200 total, cap 200).
  const telStats = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.stats())");
  const ts = JSON.parse(telStats);
  if (ts.historyCount !== 200) throw new Error("general history should be capped at 200, got " + ts.historyCount);
  if (ts.browserEvicted !== 6) throw new Error("general history should report 6 evictions: " + JSON.stringify(ts));

  // The selected history still has the event (preserved despite eviction),
  // with NO evictions of its own.
  const selHistAfter = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const histAfter = JSON.parse(selHistAfter);
  if (histAfter.length !== 1) throw new Error("selected event was lost after general eviction");
  const selStats = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (selStats.browserEvicted !== 0) throw new Error("selected history should have no evictions: " + JSON.stringify(selStats));
});

scenario("selmsg.historical_retrieval_recovers_omitted_events", async (ctx) => {
  // Historical retrieval recovers matching events that the initial snapshot
  // never collected. Contract model: the stream retains 60 events; the
  // first (cursor-less) request is a FRESH SNAPSHOT returning the newest 50
  // (seq 11..60, has_more=true, no continuation cursor — the older history
  // is reachable only by incremental reads). Retrieval then drains the
  // full retained range in contiguous 50-event pages with the explicit
  // zero cursor.
  const msgId = SEL_MSG_A;
  // seq 55 is inside the snapshot; seq 5 was omitted from it.
  const views = selBuildStream(60, { 5: msgId, 55: msgId });

  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "script", views: views },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot");

  // Select the message: the snapshot's matching event (seq 55) seeds the
  // dedicated history; seq 5 was never collected by the snapshot.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Initial selected history has 1 event (seeded from general).
  let selHist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  if (JSON.parse(selHist).length !== 1) throw new Error("expected 1 seeded event");

  // Trigger historical retrieval (both pages fit one action's budget).
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("window.GossipGridSelectedHistory.stats().retrievePagesDone >= 1", 8000, "retrieval page done");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval complete");

  // Now should have 2 events (seq 55 seeded + seq 5 recovered).
  selHist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const hist = JSON.parse(selHist);
  if (hist.length !== 2) throw new Error("expected 2 events after retrieval, got " + hist.length);
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs[0] !== 5 || seqs[1] !== 55) throw new Error("wrong event sequences: " + JSON.stringify(seqs));

  // Verify the retrieval is honestly complete and the source reached its
  // finite target (the live cursor the session captured at creation).
  const stats = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const s = JSON.parse(stats);
  if (!s.retrieveComplete) throw new Error("retrieval should be complete: " + JSON.stringify(s));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "complete") {
    throw new Error("source status wrong: " + JSON.stringify(s.retrieveSourceStatus));
  }
});

scenario("selmsg.retrieval_does_not_disturb_live_cursors", async (ctx) => {
  // Historical retrieval uses separate cursors and does not overwrite the
  // live collection cursors or the general history. Contract model: a
  // 60-event stream, fresh snapshot 11..60, retrieval drains 1..50 then
  // 51..60 in contiguous pages.
  const msgId = SEL_MSG_A;
  const views = selBuildStream(60, { 5: msgId, 55: msgId });
  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: views } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot");

  // Record live cursors and general history before retrieval.
  const cursorsBefore = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  const cb = JSON.parse(cursorsBefore);
  if (!cb["gossipgrid-0"] || cb["gossipgrid-0"].afterSeq !== 60) {
    throw new Error("snapshot cursor did not reach the retained last sequence: " + cursorsBefore);
  }
  const generalBefore = await ctx.eval("window.GossipGridTelemetry.stats().historyCount");

  // Select and retrieve.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("window.GossipGridSelectedHistory.stats().retrievePagesDone >= 2", 8000, "retrieval pages");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  // Live cursors must be unchanged.
  const cursorsAfter = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  if (cursorsBefore !== cursorsAfter) {
    throw new Error("live cursors changed after retrieval: before=" + cursorsBefore + " after=" + cursorsAfter);
  }
  // The general history must be unchanged too (retrieval never merges into
  // it — only the bounded selected-message history grows).
  const generalAfter = await ctx.eval("window.GossipGridTelemetry.stats().historyCount");
  if (generalAfter !== generalBefore) {
    throw new Error("general history changed after retrieval: " + generalBefore + " -> " + generalAfter);
  }
  // The retrieval session tracked its own separate progress to completion.
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.retrieveComplete || s.retrieveSourceStatus["gossipgrid-0"] !== "complete") {
    throw new Error("retrieval session did not complete cleanly: " + JSON.stringify(s));
  }
});

scenario("selmsg.selection_change_clears_previous_history", async (ctx) => {
  // Changing the selection clears the previous message's history coherently.
  const msgA = SEL_MSG_A;
  const msgB = SEL_MSG_B;
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", selPage([
        selEv(1, msgA, { kind: "message_local", outcome: "stored" }),
        selEv(2, msgB, { kind: "message_local", outcome: "stored" }),
      ], { first: 1, last: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length >= 2", 8000, "telemetry");

  // Select message A.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgA) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");
  let hist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  if (JSON.parse(hist).length !== 1) throw new Error("expected 1 event for msgA");

  // Switch to message B.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgB) + ")");
  await ctx.waitFor("true", 2000, "settle");
  hist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const h = JSON.parse(hist);
  if (h.length !== 1) throw new Error("expected 1 event for msgB, got " + h.length);
  if (h[0].event.message_id !== msgB) throw new Error("wrong message in history after selection change");

  const selId = await ctx.eval("document.getElementById('selmsg-id').textContent");
  if (!selId.includes(msgB)) throw new Error("selected ID not updated: " + selId);

  // Re-selecting the ALREADY-selected message preserves its history exactly
  // (a deliberate re-click must not discard retrieved/seeded history).
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgB) + ")");
  hist = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const h2 = JSON.parse(hist);
  if (h2.length !== 1 || h2[0].event.message_id !== msgB) {
    throw new Error("re-selecting the same message changed its history: " + JSON.stringify(h2));
  }
});

scenario("selmsg.deselection_returns_to_general_view", async (ctx) => {
  // Deselecting clears the selected-message state and hides the container,
  // and "Back to general" must NOT retain the exact-message filter that a
  // confirmed submission sets automatically: the general activity view is
  // restored unfiltered.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", selPage([
        selEv(1, msgId, { kind: "message_local", outcome: "stored" }),
        selEv(2, "unrelated-2"),
      ], { first: 1, last: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 8000, "telemetry");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Reproduce the submission-time automatic exact-message filter.
  await ctx.eval("window.GossipGridTelemetry.filter(" + JSON.stringify(msgId) + ")");
  const filteredRows = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (filteredRows !== 1) throw new Error("filter should narrow to the one matching event, got " + filteredRows);

  // Click "Back to general".
  await ctx.eval("document.getElementById('selmsg-deselect').click()");
  await ctx.waitFor("document.getElementById('selmsg-container').hidden", 5000, "selmsg hidden");

  const filterAfter = await ctx.eval("document.getElementById('tel-filter').value");
  if (filterAfter !== "") throw new Error("Back to general retained the exact-message filter: " + JSON.stringify(filterAfter));
  const rowsAfter = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (rowsAfter !== 2) throw new Error("general view should be unfiltered after deselect, got " + rowsAfter + " rows");

  const stats = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const s = JSON.parse(stats);
  if (s.messageId !== "") throw new Error("messageId should be empty after deselect");
  if (s.historyCount !== 0) throw new Error("history should be empty after deselect");
});

scenario("selmsg.bounded_history_accounts_for_discarded_events", async (ctx) => {
  // The selected-message history is bounded and accounts for discards.
  // The 510-event flood is delivered in CONTRACT-HONOURING pages — 10x50 +
  // 10 contiguous events, exactly what incremental collection with
  // limit=50 produces — never one impossible 510-event page.
  // Two-phase: select first, then load events so capture happens before eviction.
  const msgId = SEL_MSG_A;
  await ctx.ctl({ cluster: "error:500", telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);

  // Select the message BEFORE loading events.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // 11 contiguous pages covering seq 1..510 (exceeds the 500 cap).
  const views = [];
  for (let from = 1; from <= 501; from += 50) {
    const to = Math.min(from + 49, 510);
    const events = [];
    for (let s = from; s <= to; s++) events.push(selEv(s, msgId));
    views.push(telView([telReplica("gossipgrid-0",
      selPage(events, { first: 1, last: 510, count: 510 }),
      { is_local: true, discovery_state: "local" })]));
  }
  await ctx.ctl({ telemetry: { mode: "script", views: views } });
  for (let k = 1; k <= 10; k++) {
    await ctx.eval("window.GossipGridTelemetry.reload()");
    await ctx.waitFor(
      "window.GossipGridSelectedHistory.stats().historyCount === " + (50 * k),
      8000, "selected page " + k + " captured");
  }
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.stats().browserEvicted === 10", 8000, "bounded eviction");

  const stats = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const s = JSON.parse(stats);
  if (s.historyCount !== 500) throw new Error("history should be capped at 500, got " + s.historyCount);
  if (s.browserEvicted !== 10) throw new Error("expected 10 evictions, got " + s.browserEvicted);
  if (s.maxHistory !== 500) throw new Error("maxHistory should be 500: " + JSON.stringify(s));
});

scenario("selmsg.hidden_document_cancels_retrieval", async (ctx) => {
  // Hiding the document cancels in-flight historical retrieval AND releases
  // the shared request-ownership slot, so live collection can resume the
  // moment the tab becomes visible again.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: { mode: "slow", ms: 2000, fixture: telView([
      telReplica("gossipgrid-0", selPage(
        [selEv(1, msgId, { kind: "message_local", outcome: "stored" })],
        { first: 1, last: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]) },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length >= 1", 8000, "telemetry");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Start retrieval (will be slow).
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await sleep(100); // let the request start

  // Simulate document hidden.
  await ctx.eval(
    "(function(){ Object.defineProperty(document, 'hidden', {value:true, writable:true, configurable:true});" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  await sleep(200);

  // Retrieval should be cancelled.
  const stats = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const s = JSON.parse(stats);
  if (s.retrieving) throw new Error("retrieval should be cancelled on hide: " + JSON.stringify(s));

  // Restore document.hidden. Collection resumes immediately (the cancelled
  // retrieval released its ownership slot — a stuck owner would block this).
  await ctx.eval(
    "(function(){ delete document.hidden;" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  await ctx.waitFor("!window.GossipGridTelemetry.stats().requesting", 10000, "resumed poll settled");
});

scenario("selmsg.message_id_click_selects_for_history", async (ctx) => {
  // Clicking a message ID in the message list selects it for history.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", selPage(
        [selEv(1, msgId, { kind: "message_local", outcome: "stored" })],
        { first: 1, last: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
    messages: { messages: [{ id: msgId, body: "click test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" }], total: 1 },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#msg-list li').length >= 1", 8000, "message list");

  // Click the message ID element.
  await ctx.eval(
    "(function(){ var el = document.querySelector('#msg-list .msg-id');" +
    " if (el) el.click(); })()");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible after click");

  const selId = await ctx.eval("document.getElementById('selmsg-id').textContent");
  if (!selId.includes(msgId)) throw new Error("clicked message not selected: " + selId);
});

scenario("selmsg.empty_result_does_not_imply_non_propagation", async (ctx) => {
  // An empty selected-message history shows an honest indicator that does
  // NOT imply the message was never propagated.
  const msgId = SEL_MSG_A;
  // Telemetry with NO events for this message.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", selPage(
        [selEv(1, "other-msg")],
        { first: 1, last: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length >= 1", 8000, "telemetry");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // The empty state should be visible and honest.
  const emptyVisible = await ctx.eval("!document.getElementById('selmsg-empty').hidden");
  if (!emptyVisible) throw new Error("empty state should be visible");
  const emptyText = await ctx.eval("document.getElementById('selmsg-empty').textContent");
  if (!/does NOT mean/.test(emptyText)) {
    throw new Error("empty state must not imply non-propagation: " + JSON.stringify(emptyText));
  }
  if (!/Retrieve history/.test(emptyText)) {
    throw new Error("empty state should suggest Retrieve history: " + JSON.stringify(emptyText));
  }
});

// == Stage 3A Historical Retrieval Correctness regressions ====================
//
// The scenarios below demonstrate the corrected retrieval semantics with
// fixtures that honour the real GET /api/telemetry contract (canonical
// 32-hex stream identities, contiguous page sequences, at most the
// requested 50 events per page).

scenario("selmsg.multi_page_retrieval_continues_across_actions", async (ctx) => {
  // A 300-event stream: ONE retrieval action is budgeted at 5 pages (250
  // events), so the first Retrieve cannot reach the target — and "Continue"
  // resumes the SAME session (targets and cursors are not reset) to finish
  // the remaining page. The retrieval cursors carried by the requests prove
  // the persistent progress: the action-1 requests end at cursor 200 and
  // the continuation's request carries cursor 250 — never zero again.
  const msgId = SEL_MSG_A;
  const views = selBuildStream(300, { 3: msgId, 57: msgId, 120: msgId, 203: msgId, 260: msgId, 299: msgId });
  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: views } });
  await ctx.goto("/");
  // The fresh snapshot delivers the newest 50 events (seq 251..300).
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");
  // Seeded from the snapshot: the matches at seq 260 and 299.
  let s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("expected 2 seeded events, got " + s.historyCount);

  // Action 1: Retrieve — 5 pages (seq 1..250), then the per-action budget
  // stops with the source still pending.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "action 1 done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrievePagesDone !== 5) throw new Error("action 1 should fetch exactly 5 pages, got " + s.retrievePagesDone);
  if (!s.retrieveBudgetExhausted) throw new Error("action 1 should report the budget exhausted: " + JSON.stringify(s));
  if (s.retrieveComplete) throw new Error("action 1 must NOT claim completion (target 300 not reached)");
  if (!s.hasPendingSources) throw new Error("the source should still be pending: " + JSON.stringify(s));
  if (s.historyCount !== 6) throw new Error("expected 6 events after action 1 (2 seeded + 4 merged), got " + s.historyCount);
  // The Continue control is offered exactly while a session has pending work.
  const contVisible = await ctx.eval("!document.getElementById('selmsg-continue').hidden");
  if (!contVisible) throw new Error("Continue should be visible after an exhausted action");
  // GENUINELY rendered, not merely property-visible: an author CSS display
  // rule can override the hidden attribute, so assert computed display too.
  const contDispOn = await ctx.eval("getComputedStyle(document.getElementById('selmsg-continue')).display");
  if (contDispOn === "none") throw new Error("Continue should be genuinely rendered after an exhausted action");
  // The persistent progress: the last action-1 request carried cursor 200.
  let c = await ctx.counters();
  if (c.telLastAfter !== "gossipgrid-0:" + SEL_STREAM + ":200") {
    throw new Error("action-1 last cursor wrong: " + JSON.stringify(c.telLastAfter));
  }

  // Action 2: Continue — resumes the SAME session and fetches the final
  // page (seq 251..300) from cursor 250. The matches at 260/299 were
  // already seen (delivered by the snapshot), so dedup keeps the count.
  await ctx.eval("document.getElementById('selmsg-continue').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "action 2 done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrievePagesDone !== 6) throw new Error("continuation should add exactly 1 page, got " + s.retrievePagesDone);
  if (!s.retrieveComplete) throw new Error("session should be complete after continuation: " + JSON.stringify(s));
  if (s.hasPendingSources) throw new Error("no sources should be pending after completion");
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "complete") {
    throw new Error("source status wrong: " + JSON.stringify(s.retrieveSourceStatus));
  }
  if (s.historyCount !== 6) throw new Error("dedup failed: expected 6 unique events, got " + s.historyCount);
  // The continuation's request carried the PERSISTED cursor (250), proving
  // targets/cursors were not reset by the resume.
  c = await ctx.counters();
  if (c.telLastAfter !== "gossipgrid-0:" + SEL_STREAM + ":250") {
    throw new Error("continuation cursor wrong (must resume from 250, not 0): " + JSON.stringify(c.telLastAfter));
  }
  // Continue is hidden once no source has pending work — and GENUINELY
  // hidden: the .btn display rule must not keep it visibly rendered
  // (regression: the hidden property was true while the button still
  // painted, because author CSS overrode the UA [hidden] style).
  const contHidden = await ctx.eval("document.getElementById('selmsg-continue').hidden");
  if (!contHidden) throw new Error("Continue should be hidden after completion");
  const contDispOff = await ctx.eval("getComputedStyle(document.getElementById('selmsg-continue')).display");
  if (contDispOff !== "none") throw new Error("Continue must be genuinely hidden after completion, computed display: " + contDispOff);
  // The budget-exhausted notice must not linger as stale, contradictory
  // feedback after the session completed (Continue hidden, status complete):
  // it is actionable only while a source still has pending work.
  const incHiddenMp = await ctx.eval("document.getElementById('selmsg-incomplete').hidden");
  if (!incHiddenMp) throw new Error("stale budget-exhausted notice after a completed session");
});

scenario("selmsg.retrieval_window_excludes_events_beyond_target", async (ctx) => {
  // The per-source target is FINITE and captured once: the session target is
  // the live cursor at creation (60). The stream then grows, so the server
  // legitimately delivers seq 51..100 in the second page — the browser must
  // merge ONLY the events within the pinned window (seq <= 60) and never
  // chase the newly generated activity.
  const msgId = SEL_MSG_A;
  const snapEvents = [];
  for (let s = 11; s <= 60; s++) snapEvents.push(selEv(s, "unrelated-" + s));
  const snapshot = telView([telReplica("gossipgrid-0",
    selPage(snapEvents, { first: 1, last: 60, count: 60 }, { has_more: true }),
    { is_local: true, discovery_state: "local" })]);
  const p1Events = [];
  for (let s = 1; s <= 50; s++) p1Events.push(selEv(s, s === 5 || s === 33 ? msgId : "unrelated-" + s));
  const page1 = telView([telReplica("gossipgrid-0",
    selPage(p1Events, { first: 1, last: 100, count: 100 }, { has_more: true, next_seq: 50 }))]);
  const p2Events = [];
  for (let s = 51; s <= 100; s++) p2Events.push(selEv(s, s === 55 || s === 70 || s === 88 ? msgId : "unrelated-" + s));
  const page2 = telView([telReplica("gossipgrid-0",
    selPage(p2Events, { first: 1, last: 100, count: 100 }))]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [snapshot, page1, page2] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.retrieveComplete) throw new Error("retrieval should complete at the target: " + JSON.stringify(s));
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  // Only seq 5, 33 (page 1) and 55 (page 2, within the window) are merged.
  // seq 70 and 88 were delivered by the server but lie BEYOND the finite
  // target captured at session creation — they must not be merged.
  if (seqs.join(",") !== "5,33,55") throw new Error("window enforcement failed, merged seqs: " + JSON.stringify(seqs));
  // The live cursor is untouched by the retrieval (still 60).
  const cursors = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  if (JSON.parse(cursors)["gossipgrid-0"].afterSeq !== 60) {
    throw new Error("live cursor changed: " + cursors);
  }
});

scenario("selmsg.gap_during_retrieval_is_reported_not_complete", async (ctx) => {
  // A retrieval page reporting gap_before_cursor=true (the cursor predates
  // the oldest RETAINED event — earlier history was lost) must never be
  // accepted as a clean completion: the source's terminal status is "gap",
  // the session is NOT complete, and the panel explains the loss.
  const msgId = SEL_MSG_A;
  // Retained range 21..50 (seq 1..20 expired before collection began).
  const snapEvents = [];
  for (let s = 21; s <= 50; s++) snapEvents.push(selEv(s, s === 25 ? msgId : "unrelated-" + s));
  const snapshot = telView([telReplica("gossipgrid-0",
    selPage(snapEvents, { first: 21, last: 50, count: 30 }),
    { is_local: true, discovery_state: "local" })]);
  const retEvents = [];
  for (let s = 21; s <= 50; s++) retEvents.push(selEv(s, s === 25 ? msgId : "unrelated-" + s));
  const gapPage = telView([telReplica("gossipgrid-0",
    selPage(retEvents, { first: 21, last: 50, count: 30 }, { gap_before_cursor: true }))]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [snapshot, gapPage] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 30", 8000, "initial snapshot");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveComplete) throw new Error("a gap must NOT be accepted as complete: " + JSON.stringify(s));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "gap") {
    throw new Error("source status should be 'gap', got: " + JSON.stringify(s.retrieveSourceStatus));
  }
  // The retained matching event is merged (deduped against the seeded copy).
  if (s.historyCount !== 1) throw new Error("expected 1 deduped event, got " + s.historyCount);
  // The incomplete-history indicator explains the loss honestly.
  const incHidden = await ctx.eval("document.getElementById('selmsg-incomplete').hidden");
  if (incHidden) throw new Error("incomplete indicator should be visible for a gap");
  const incText = await ctx.eval("document.getElementById('selmsg-incomplete').textContent");
  if (incText.indexOf("reported a history gap") === -1) {
    throw new Error("incomplete text should explain the gap: " + JSON.stringify(incText));
  }
});

scenario("selmsg.stream_restart_during_retrieval_is_not_silently_continued", async (ctx) => {
  // The source restarted its event stream since the session was created:
  // the retrieval request pinned the PREDECESSOR stream identity, and the
  // server reports stream_restarted=true. The session must terminate that
  // source as "stream_restarted" — never silently switch to the replacement
  // stream and never present the result as complete.
  const msgId = SEL_MSG_A;
  const snapEvents = [];
  for (let s = 1; s <= 10; s++) snapEvents.push(selEv(s, s === 3 ? msgId : "unrelated-" + s));
  const snapshot = telView([telReplica("gossipgrid-0",
    selPage(snapEvents, { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  // The restart response: the replacement stream identity, no events.
  const restartView = telView([telReplica("gossipgrid-0",
    telPage(SEL_STREAM_REPLACEMENT, [], { stream_restarted: true }))]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [snapshot, restartView] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveComplete) throw new Error("a stream restart must NOT be accepted as complete: " + JSON.stringify(s));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "stream_restarted") {
    throw new Error("source status should be 'stream_restarted', got: " + JSON.stringify(s.retrieveSourceStatus));
  }
  if (s.retrieveErrors.length < 1 || s.retrieveErrors[0].indexOf("gossipgrid-0") === -1) {
    throw new Error("restart should be recorded as an explicit error: " + JSON.stringify(s.retrieveErrors));
  }
  // No events from the replacement stream were merged; the seeded history
  // is exactly the snapshot's matching event.
  if (s.historyCount !== 1) throw new Error("history changed unexpectedly: " + s.historyCount);
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist[0].event.stream_id !== SEL_STREAM) {
    throw new Error("history should only hold the pinned predecessor stream's event: " + JSON.stringify(hist[0].event.stream_id));
  }
  const incText = await ctx.eval("document.getElementById('selmsg-incomplete').textContent");
  if (incText.indexOf("restarted its event stream") === -1) {
    throw new Error("incomplete text should explain the restart: " + JSON.stringify(incText));
  }
});

scenario("selmsg.retrieval_source_outcomes_are_distinct", async (ctx) => {
  // Every per-source outcome is tracked and reported DISTINCTLY — a session
  // is never claimed complete when sources stopped for different reasons:
  //   gossipgrid-0: retrieved normally      -> "complete"
  //   gossipgrid-1: observation failed      -> "unavailable" (telemetry null)
  //   gossipgrid-2: collection disabled     -> "disabled"
  //   gossipgrid-3: absent from membership  -> "missing"
  //   gossipgrid-4: initially unavailable (first observation failed, so it
  //                has NO live cursor) — it IS part of the membership
  //                observation, so it joins the session's fixed set as a
  //                terminal, explicitly incomplete "unavailable" source;
  //                its later-delivered events must still be IGNORED (the
  //                session never retrieves from an unestablished stream).
  const msgId = SEL_MSG_A;
  const snapReplica = (id, local) => telReplica(id, selPage(
    Array.from({ length: 10 }, (_, i) => selEv(i + 1, "unrelated-" + (i + 1))),
    { first: 1, last: 10, count: 10 }),
    local ? { is_local: true, discovery_state: "local" } : {});
  const initial = telView([
    snapReplica("gossipgrid-0", true),
    snapReplica("gossipgrid-1", false),
    snapReplica("gossipgrid-2", false),
    snapReplica("gossipgrid-3", false),
    telReplica("gossipgrid-4", null, { observation_outcome: "peer_rejected" }),
  ]);
  // Retrieval response: g0 completes; g1 failed observation; g2 disabled;
  // g3 absent; g4 — terminal "unavailable" since session creation —
  // delivers a matching event that must be ignored.
  const g0Events = [];
  for (let s = 1; s <= 10; s++) g0Events.push(selEv(s, s === 7 ? msgId : "unrelated-" + s));
  const g4Events = [];
  for (let s = 1; s <= 10; s++) g4Events.push(selEv(s, s === 5 ? msgId : "unrelated-" + s));
  const retrieval = telView([
    telReplica("gossipgrid-0", selPage(g0Events, { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", null, { observation_outcome: "peer_rejected" }),
    telReplica("gossipgrid-2", selPage([], { first: 0, last: 0, count: 0 }, { enabled: false })),
    telReplica("gossipgrid-4", selPage(g4Events, { first: 1, last: 10, count: 10 })),
  ]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [initial, retrieval] } });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  const status = s.retrieveSourceStatus;
  const keys = Object.keys(status).sort();
  // The fixed set is the UNION of established cursors (g0..g3) and the
  // membership observation: g4 was initially unavailable (no cursor), but
  // it IS a reported member row, so it is accounted — never omitted.
  if (keys.join(",") !== "gossipgrid-0,gossipgrid-1,gossipgrid-2,gossipgrid-3,gossipgrid-4") {
    throw new Error("session fixed set wrong (g4 must be accounted via the membership observation): " + JSON.stringify(keys));
  }
  if (status["gossipgrid-0"] !== "complete") throw new Error("g0 should be complete: " + JSON.stringify(status));
  if (status["gossipgrid-1"] !== "unavailable") throw new Error("g1 should be unavailable: " + JSON.stringify(status));
  if (status["gossipgrid-2"] !== "disabled") throw new Error("g2 should be disabled: " + JSON.stringify(status));
  if (status["gossipgrid-3"] !== "missing") throw new Error("g3 should be missing: " + JSON.stringify(status));
  if (status["gossipgrid-4"] !== "unavailable") throw new Error("g4 (initially unavailable, no cursor) should be accounted as unavailable: " + JSON.stringify(status));
  if (s.retrieveComplete) throw new Error("session must NOT be complete with failed sources");
  // Only g0's matching event (seq 7) is merged; g4's seq 5 match is ignored
  // (terminal source since creation — its stream is never retrieved from).
  if (s.historyCount !== 1) throw new Error("expected exactly 1 merged event, got " + s.historyCount);
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist[0].event.seq !== 7 || hist[0].identity !== "gossipgrid-0") {
    throw new Error("wrong event merged: " + JSON.stringify(hist[0]));
  }
  // The incomplete indicator explains each distinct failure.
  const incText = await ctx.eval("document.getElementById('selmsg-incomplete').textContent");
  for (const needle of ["no longer part", "could not be observed", "disabled"]) {
    if (incText.indexOf(needle) === -1) throw new Error("incomplete text missing " + JSON.stringify(needle) + ": " + incText);
  }
  if (s.retrieveErrors.length < 1 || s.retrieveErrors[0].indexOf("gossipgrid-1") === -1) {
    throw new Error("unavailable source should be recorded as an error: " + JSON.stringify(s.retrieveErrors));
  }
});

scenario("selmsg.initially_unavailable_replica_blocks_complete_conclusion", async (ctx) => {
  // Final Acceptance Corrections regression (the architect's reproduction):
  // an aggregation with ONE fully observed replica and ONE initially
  // unavailable replica. The unavailable replica has NO live cursor, and
  // the historical code omitted it from the retrieval session entirely —
  // wrongly reporting retrieveComplete=true with source status
  // {"gossipgrid-0":"complete"}. Corrected behavior: the unavailable
  // replica joins the fixed source set from the membership observation
  // (terminal, explicitly incomplete), the observable source completes, and
  // the cluster-history conclusion can NEVER be "complete" while a member
  // lacks sufficient stream information.
  const msgId = SEL_MSG_A;
  const g0Replica = () => telReplica("gossipgrid-0", selPage(
    Array.from({ length: 10 }, (_, i) => selEv(i + 1, i + 1 === 7 ? msgId : "unrelated-" + (i + 1))),
    { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" });
  const g1Unavailable = (reason) => telReplica("gossipgrid-1", null,
    Object.assign({ observation_outcome: "unreachable" },
      reason ? { diagnostic_reason: reason } : {}));
  const initial = telView([g0Replica(), g1Unavailable("dial tcp 10.98.12.34:8443: connect: connection refused")]);
  // Retrieval response: the observable replica serves its full retained
  // range; the unavailable replica is STILL unobservable.
  const retrieval = telView([g0Replica(), g1Unavailable()]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [initial, retrieval] } });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  const status = s.retrieveSourceStatus;
  // The observable source completes…
  if (status["gossipgrid-0"] !== "complete") {
    throw new Error("the observable source should complete: " + JSON.stringify(status));
  }
  // …but the initially unavailable replica is explicitly accounted…
  if (status["gossipgrid-1"] !== "unavailable") {
    throw new Error("the initially unavailable replica must be accounted: " + JSON.stringify(status));
  }
  // …and it prevents a complete cluster-history conclusion.
  if (s.retrieveComplete) {
    throw new Error("an unavailable replica must prevent a complete cluster-history conclusion: " + JSON.stringify(s));
  }
  // The creation-time membership observation is accounted as partial.
  if (!s.retrieveMembership || s.retrieveMembership.observed !== true ||
    s.retrieveMembership.unavailable !== 1 || s.retrieveMembership.partial !== true ||
    s.retrieveMembership.missing !== 0 || s.retrieveMembership.omitted !== 0) {
    throw new Error("membership accounting wrong: " + JSON.stringify(s.retrieveMembership));
  }
  // The unavailable replica was never QUERIED: the only retrieval request
  // carried exactly one `after` cursor — the pinned established source.
  // (Never retrieve from an unestablished stream as though its history
  // were known.)
  const c = await ctx.counters();
  if (c.telLastAfter !== "gossipgrid-0:" + SEL_STREAM + ":0") {
    throw new Error("retrieval request must not query the unestablished source: " + JSON.stringify(c.telLastAfter));
  }
  // The rendered incomplete indicator names the source and the membership
  // coverage gap — never a silent "complete".
  const incHidden = await ctx.eval("document.getElementById('selmsg-incomplete').hidden");
  if (incHidden) throw new Error("the incomplete indicator must be visible");
  const incText = await ctx.eval("document.getElementById('selmsg-incomplete').textContent");
  if (incText.indexOf("gossipgrid-1") === -1) {
    throw new Error("incomplete text must name the unavailable source: " + incText);
  }
  if (incText.indexOf("Membership coverage") === -1) {
    throw new Error("incomplete text must report the membership coverage gap: " + incText);
  }
  // The history holds exactly the observable source's matching event
  // (seeded from the snapshot; the retrieval redelivery dedups).
  if (s.historyCount !== 1) throw new Error("expected 1 tracked event, got " + s.historyCount);
  // Continue is not offered: no source has pending work — the session's
  // incompleteness is structural (fixed membership; an unestablished
  // stream is never retrieved from), not resumable.
  const contHidden = await ctx.eval("document.getElementById('selmsg-continue').hidden");
  if (!contHidden) throw new Error("Continue should be hidden: no source has pending work");
});

scenario("selmsg.selection_change_cancels_retrieval_and_stale_response", async (ctx) => {
  // A delayed retrieval response must never modify a NEW selection:
  // switching messages cancels the in-flight retrieval (generation token +
  // abort), and the late response that still arrives is discarded. The
  // cancellation also releases the shared request-ownership slot, proven by
  // a live poll completing afterwards.
  const msgA = SEL_MSG_A;
  const msgB = SEL_MSG_B;
  const events = [];
  for (let s = 1; s <= 10; s++) {
    events.push(selEv(s, s === 5 ? msgA : s === 6 ? msgB : "unrelated-" + s));
  }
  const fixture = telView([telReplica("gossipgrid-0",
    selPage(events, { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "slow", ms: 1200, fixture: fixture },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial telemetry");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgA) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Start a (slow) retrieval, then switch selection while it is in flight.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await sleep(250);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgB) + ")");

  // Wait past the response delay: the stale response must be discarded.
  await sleep(1500);
  const sel = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (sel !== msgB) throw new Error("selection should be msgB: " + sel);
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieving) throw new Error("retrieval should be cancelled by the selection change");
  if (s.retrievePagesDone !== 0) throw new Error("the new selection must not inherit the old session: " + JSON.stringify(s));
  if (s.historyCount !== 1) throw new Error("msgB history should hold exactly its seeded event, got " + s.historyCount);
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist[0].event.message_id !== msgB) throw new Error("stale response modified the new selection: " + JSON.stringify(hist[0].event));

  // Ownership was released by the cancellation: a live poll runs now.
  await ctx.ctl({ resetCounters: true });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await selWaitCounter(ctx, (c) => c.telRequests >= 1, 5000, "live poll after cancelled retrieval");
});

scenario("selmsg.live_and_history_requests_never_overlap", async (ctx) => {
  // The shared request-ownership contract: while a live poll owns the
  // request slot, a historical retrieval is SKIPPED (not queued, not
  // overlapped), and vice versa. The stub's telemetry concurrency peak
  // proves the two request kinds never run simultaneously.
  const msgId = SEL_MSG_A;
  const events = [];
  for (let s = 1; s <= 10; s++) events.push(selEv(s, s === 3 ? msgId : "unrelated-" + s));
  const fixture = telView([telReplica("gossipgrid-0",
    selPage(events, { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  await ctx.ctl({
    cluster: "error:500",
    telemetry: { mode: "slow", ms: 800, fixture: fixture },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial telemetry");

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Start a slow live poll, then immediately request a retrieval while the
  // poll owns the slot.
  await ctx.ctl({ resetCounters: true });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await sleep(250); // well within the 800ms live poll
  let c = await ctx.counters();
  if (c.telRequests !== 1) {
    throw new Error("retrieval must be SKIPPED while the live poll owns the slot; telRequests=" + c.telRequests);
  }
  if (c.telMaxConcurrent !== 1) {
    throw new Error("concurrent telemetry requests detected: peak=" + c.telMaxConcurrent);
  }
  // The retrieval was skipped, not queued: once the live poll finishes, the
  // user can act again — a second Retrieve click now proceeds.
  await ctx.waitFor("!window.GossipGridTelemetry.stats().requesting", 8000, "live poll done");
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("window.GossipGridSelectedHistory.stats().retrievePagesDone === 1", 8000, "retrieval proceeded");
  c = await ctx.counters();
  if (c.telRequests !== 2) throw new Error("expected exactly 2 telemetry requests, got " + c.telRequests);
  if (c.telMaxConcurrent !== 1) {
    throw new Error("live and history requests overlapped: peak concurrency=" + c.telMaxConcurrent);
  }
  // After the retrieval completes it releases the slot: a live poll runs.
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await selWaitCounter(ctx, (cc) => cc.telRequests >= 3, 8000, "live poll after retrieval");
  c = await ctx.counters();
  if (c.telMaxConcurrent !== 1) {
    throw new Error("concurrency peak must stay 1 throughout: " + c.telMaxConcurrent);
  }
  // The retrieval redelivered the same events the live poll already
  // captured: dedup keeps the selected history at exactly 1.
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 1) throw new Error("dedup failed across live+retrieval: " + s.historyCount);
});

scenario("selmsg.live_events_update_selected_panel_and_authority", async (ctx) => {
  // Incoming LIVE events update the actual rendered selected-message panel
  // (not just the history() interface), and a changed authority
  // classification refreshes the panel's authority column.
  const msgId = SEL_MSG_A;
  const v1Events = [];
  for (let s = 1; s <= 10; s++) v1Events.push(selEv(s, s === 3 ? msgId : "unrelated-" + s));
  const v1 = telView([telReplica("gossipgrid-0",
    selPage(v1Events, { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  // A new matching event (seq 11) arrives via a later live poll.
  const v2Events = v1Events.concat([selEv(11, msgId)]);
  const v2 = telView([telReplica("gossipgrid-0",
    selPage(v2Events, { first: 1, last: 11, count: 11 }),
    { is_local: true, discovery_state: "local" })]);
  // Authority context becomes established; the newest event carries the
  // current cluster/epoch identities.
  const v3Events = v2Events.concat([selEv(12, msgId, { cluster_id: "cluster-1", epoch_id: "epoch-1" })]);
  const v3 = telView([telReplica("gossipgrid-0",
    selPage(v3Events, { first: 1, last: 12, count: 12 }),
    { is_local: true, discovery_state: "local" })],
    { authority: { lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-1" } });

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [v1, v2, v3] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial telemetry");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  const rows = () => ctx.eval("document.querySelectorAll('#selmsg-history tr').length");
  if (await rows() !== 1) throw new Error("expected 1 seeded panel row");

  // Live event seq 11: the RENDERED panel must update (this is the exact
  // defect: history() updated but the panel did not).
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("document.querySelectorAll('#selmsg-history tr').length === 2", 8000, "panel row for live event");
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist.length !== 2) throw new Error("history mismatch: " + hist.length);

  // Authority classification change: the panel's authority column refreshes
  // and the current-context event is classified "current" in the DOM.
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("document.querySelectorAll('#selmsg-history tr').length === 3", 8000, "panel row after authority change");
  const hasCurrent = await ctx.eval(
    "Array.prototype.some.call(document.querySelectorAll('#selmsg-history .tel-authority')," +
    " function(td){ return td.textContent === 'current'; })");
  if (!hasCurrent) throw new Error("authority column did not refresh to 'current' in the rendered panel");

  // Re-selecting the same message preserves the panel (no history loss).
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  if (await rows() !== 3) throw new Error("re-select lost panel history: " + (await rows()));

  // "Back to general" clears the automatic exact-message filter.
  await ctx.eval("window.GossipGridTelemetry.filter(" + JSON.stringify(msgId) + ")");
  await ctx.eval("document.getElementById('selmsg-deselect').click()");
  const filterAfter = await ctx.eval("document.getElementById('tel-filter').value");
  if (filterAfter !== "") throw new Error("filter retained after Back to general: " + JSON.stringify(filterAfter));
  const generalRows = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (generalRows !== 12) throw new Error("general view not restored unfiltered: " + generalRows + " rows");
});

scenario("selmsg.session_source_set_is_fixed_across_churn", async (ctx) => {
  // The session's source set is FIXED at creation: membership churn during
  // the session (a source disappears, a new source appears, an initially
  // unavailable source becomes observable) can neither add nor remove
  // session sources, and stale session maps never leak into a new selection.
  // An initially unavailable member (no live cursor) IS accounted at
  // creation from the membership observation — as a terminal, explicitly
  // incomplete source that is never retrieved from.
  const msgA = SEL_MSG_A;
  const msgB = SEL_MSG_B;
  const page10 = (id, matchAt, mid) => telReplica(id, selPage(
    Array.from({ length: 10 }, (_, i) => selEv(i + 1, i + 1 === matchAt ? mid : "unrelated-" + (i + 1))),
    { first: 1, last: 10, count: 10 }));
  // Initial: g0 and g1 have cursors; g3's first observation FAILED (null
  // telemetry) so it has no cursor — it joins the session via the
  // membership observation as a terminal "unavailable" source.
  const initial = telView([
    telReplica("gossipgrid-0", selPage(
      Array.from({ length: 10 }, (_, i) => selEv(i + 1, "unrelated-" + (i + 1))),
      { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" }),
    page10("gossipgrid-1", 0, ""),
    telReplica("gossipgrid-3", null, { observation_outcome: "peer_rejected" }),
  ]);
  // Retrieval response: g0 completes; g1 is GONE (missing); g3 — terminal
  // "unavailable" since session creation — delivers a matching event that
  // must be IGNORED (the session never retrieves from an unestablished
  // stream, even once the source becomes observable).
  const retrieval = telView([
    telReplica("gossipgrid-0", selPage(
      Array.from({ length: 10 }, (_, i) => selEv(i + 1, i + 1 === 7 ? msgA : "unrelated-" + (i + 1))),
      { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" }),
    page10("gossipgrid-3", 5, msgA),
  ]);
  // Live churn after the session: g1 gone, a NEW source g4 appears.
  const churn = telView([
    telReplica("gossipgrid-0", selPage(
      Array.from({ length: 10 }, (_, i) => selEv(i + 1, "unrelated-" + (i + 1))),
      { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" }),
    page10("gossipgrid-4", 0, ""),
  ]);
  // Second session (msgB): g0 and g4 complete; g1 (still holding a stale
  // live cursor) is absent from the response -> missing.
  const retrieval2 = telView([
    telReplica("gossipgrid-0", selPage(
      Array.from({ length: 10 }, (_, i) => selEv(i + 1, i + 1 === 7 ? msgB : "unrelated-" + (i + 1))),
      { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" }),
    page10("gossipgrid-4", 5, msgB),
  ]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [initial, retrieval, churn, retrieval2] } });
  await ctx.goto("/");
  await selWaitTelReady(ctx);

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgA) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");

  let s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  let keys = Object.keys(s.retrieveSourceStatus).sort();
  // The fixed set is {g0, g1, g3}: g3 had no cursor at creation but IS a
  // membership row, so it is accounted as terminal "unavailable" — and it
  // is NOT re-evaluated even though it responded in the retrieval.
  if (keys.join(",") !== "gossipgrid-0,gossipgrid-1,gossipgrid-3") {
    throw new Error("session source set not fixed: " + JSON.stringify(keys));
  }
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "complete" || s.retrieveSourceStatus["gossipgrid-1"] !== "missing" ||
    s.retrieveSourceStatus["gossipgrid-3"] !== "unavailable") {
    throw new Error("wrong statuses: " + JSON.stringify(s.retrieveSourceStatus));
  }
  if (s.historyCount !== 1) throw new Error("g3's matching event must be ignored (terminal source), got " + s.historyCount);

  // Live churn: the session's bookkeeping is untouched by the membership
  // change (g1 gone from the response, g4 newly observed).
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridTelemetry.stats().cursorCount === 3", 8000, "churn merged");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  keys = Object.keys(s.retrieveSourceStatus).sort();
  if (keys.join(",") !== "gossipgrid-0,gossipgrid-1,gossipgrid-3") {
    throw new Error("membership churn altered the session source set: " + JSON.stringify(keys));
  }

  // Selecting a DIFFERENT message discards the stale session entirely.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgB) + ")");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (Object.keys(s.retrieveSourceStatus).length !== 0) {
    throw new Error("stale session leaked into the new selection: " + JSON.stringify(s.retrieveSourceStatus));
  }

  // The new session captures the CURRENT fixed set {g0, g1, g4} — g1 still
  // holds a (stale) live cursor, g4 is newly observed.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval 2 done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  keys = Object.keys(s.retrieveSourceStatus).sort();
  if (keys.join(",") !== "gossipgrid-0,gossipgrid-1,gossipgrid-4") {
    throw new Error("new session source set wrong: " + JSON.stringify(keys));
  }
  if (s.historyCount !== 2) throw new Error("msgB should have merged 2 events (g0 seq7 + g4 seq5), got " + s.historyCount);
});

scenario("selmsg.retrieval_dedups_and_snapshots_are_independent", async (ctx) => {
  // Deduplication: an event delivered by BOTH the live poll and the
  // retrieval page is inserted exactly once. Snapshot independence: mutating
  // a history() return value (including nested event detail fields) can
  // never affect the internal bounded state.
  const msgId = SEL_MSG_A;
  const buildEvents = () => {
    const events = [];
    for (let s = 1; s <= 10; s++) {
      if (s === 5 || s === 6) {
        events.push(selEv(s, msgId, { counts: { x: 1, y: { z: 2 } } }));
      } else {
        events.push(selEv(s, "unrelated-" + s));
      }
    }
    return events;
  };
  const v1 = telView([telReplica("gossipgrid-0",
    selPage(buildEvents(), { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  // The retrieval page REDELIVERS the identical events (same stream:seq).
  const v2 = telView([telReplica("gossipgrid-0",
    selPage(buildEvents(), { first: 1, last: 10, count: 10 }))]);

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [v1, v2] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial telemetry");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");
  let s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("expected 2 seeded events, got " + s.historyCount);

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 8000, "retrieval done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("redelivered events must be deduped, got " + s.historyCount);

  // Mutate a snapshot — including nested detail fields — as a hostile
  // caller would; the internal state must be untouched.
  const h1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  h1[0].event.counts.x = 999;
  h1[0].event.counts.y.z = 888;
  h1[0].event.kind = "tampered";
  h1.length = 0;
  const h2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (h2.length !== 2) throw new Error("snapshot mutation leaked into internal state: length " + h2.length);
  const bySeq = {};
  h2.forEach((h) => { bySeq[h.event.seq] = h; });
  if (bySeq[5].event.counts.x !== 1 || bySeq[5].event.counts.y.z !== 2) {
    throw new Error("nested counts were mutated through the snapshot");
  }
  if (bySeq[5].event.kind === "tampered") throw new Error("event kind was mutated through the snapshot");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("internal historyCount changed: " + s.historyCount);
});

scenario("selmsg.retrieve_without_sources_releases_ownership", async (ctx) => {
  // Retrieval with NO established sources (telemetry disabled — no replica
  // ever produced a page, so no live cursors exist) is an honest EMPTY
  // outcome: it must not throw (the historical fetchPage-boolean defect),
  // must report the empty session distinctly, and must release the shared
  // request-ownership slot on every exit path.
  const msgId = SEL_MSG_A;
  await ctx.ctl({ cluster: "error:500", telemetry: disabledTelView(), resetCounters: true });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 5000, "selmsg visible");

  // Capture any uncaught page error (a throw would surface here).
  await ctx.eval(
    "window.__selErrs = [];" +
    " window.addEventListener('error', function(e){ window.__selErrs.push(String((e && e.message) || e)); });");

  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await sleep(300);
  let errs = await ctx.eval("JSON.stringify(window.__selErrs)");
  if (errs !== "[]") throw new Error("retrieval with no sources threw: " + errs);

  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieving) throw new Error("retrieving flag stuck after the empty outcome");
  if (s.retrievePagesDone !== 0 || s.retrieveComplete) throw new Error("empty session stats wrong: " + JSON.stringify(s));
  if (Object.keys(s.retrieveSourceStatus).length !== 0) {
    throw new Error("empty session should have no sources: " + JSON.stringify(s.retrieveSourceStatus));
  }
  // Continue is not offered: no source has pending work.
  const contHidden = await ctx.eval("document.getElementById('selmsg-continue').hidden");
  if (!contHidden) throw new Error("Continue should be hidden with no sources");
  // The incomplete indicator states honestly that nothing was retrieved.
  const incText = await ctx.eval("document.getElementById('selmsg-incomplete').textContent");
  if (incText.indexOf("has not been retrieved") === -1) {
    throw new Error("empty outcome should be reported honestly: " + JSON.stringify(incText));
  }
  // Ownership was released: a live poll runs afterwards.
  await ctx.ctl({ resetCounters: true });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await selWaitCounter(ctx, (c) => c.telRequests >= 1, 5000, "live poll after empty retrieval");
  // A second Retrieve click is equally harmless.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await sleep(200);
  errs = await ctx.eval("JSON.stringify(window.__selErrs)");
  if (errs !== "[]") throw new Error("repeat retrieval with no sources threw: " + errs);
});

scenario("ui.every_button_uses_the_unified_btn_class_system", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  const buttons = await ctx.eval(
    "Array.prototype.map.call(document.querySelectorAll('button'), function(b){" +
    " return {id: b.id, cls: b.className}; })");
  if (buttons.length === 0) throw new Error("no buttons found");
  for (const b of buttons) {
    if (!/\bbtn\b/.test(b.cls)) {
      throw new Error("button " + JSON.stringify(b.id) + " lacks the unified .btn class: " + JSON.stringify(b.cls));
    }
  }
  const byId = Object.fromEntries(buttons.map((b) => [b.id, b.cls]));
  if (!/btn-primary/.test(byId["msg-submit"] || "")) {
    throw new Error("msg-submit must use btn-primary: " + JSON.stringify(byId["msg-submit"]));
  }
  for (const id of ["cv-refresh", "cv-zoom-in", "cv-zoom-out", "cv-fit", "msg-refresh", "tel-refresh", "selmsg-retrieve", "selmsg-continue", "selmsg-deselect"]) {
    if (!/btn-secondary/.test(byId[id] || "")) {
      throw new Error("button " + id + " must use btn-secondary: " + JSON.stringify(byId[id]));
    }
  }
  // The .btn base actually styles BOTH variants identically: rendered
  // padding comes from the shared base rule, not per-button overrides.
  const pads = await ctx.eval(
    "(function(){ return {" +
    " primary: getComputedStyle(document.getElementById('msg-submit')).padding," +
    " secondary: getComputedStyle(document.getElementById('cv-refresh')).padding }; })()");
  if (pads.primary !== pads.secondary) {
    throw new Error("button padding differs between variants: " + JSON.stringify(pads));
  }
  if (!pads.primary.includes("8px")) throw new Error("base .btn padding not applied: " + JSON.stringify(pads));

  await ctx.goto("/login");
  const loginBtn = await ctx.eval(
    "(function(){ var b = document.getElementById('login-submit'); return b ? b.className : null; })()");
  if (!loginBtn || !/\bbtn\b/.test(loginBtn) || !/btn-primary/.test(loginBtn)) {
    throw new Error("login-submit must use the unified btn system: " + JSON.stringify(loginBtn));
  }
});

// --- Main -------------------------------------------------------------------

async function main() {
  const chromePath = chromeArg || findChrome();
  if (!chromePath) {
    throw new Error("no Chrome/Chromium binary found (set CHROME_PATH or GOSSIPGRID_CHROME, or install Google Chrome)");
  }
  const { wsUrl, cleanup } = await launchChrome(chromePath);
  const cdp = await CDP.connect(wsUrl);
  const page = await openPage(cdp);
  // Anchor the page on the server origin once, so the control endpoint
  // fetches use same-origin relative URLs from the very first scenario.
  await page.navigate(serverUrl + "/");
  const ctx = makeCtx(page);

  const results = [];
  try {
    for (const s of scenarios) {
      try {
        const detail = await s.fn(ctx);
        results.push({ name: s.name, pass: true, detail: typeof detail === "string" ? detail : "" });
        console.error("PASS " + s.name);
      } catch (e) {
        let dump = "";
        try {
          dump = await page.evalJs(
            "(function(){ function t(id){ var el = document.getElementById(id); return el ? (el.textContent || '').slice(0, 160) : null; }" +
            " return JSON.stringify({" +
            " path: location.pathname," +
            " telRows: document.querySelectorAll('#tel-events tr').length," +
            " telCount: t('tel-event-count'), telAvail: t('tel-availability')," +
            " telWarn: document.getElementById('tel-warning') ? !document.getElementById('tel-warning').hidden : null," +
            " telWarnText: t('tel-warning'), banner: t('banner'), msgCount: t('msg-count')," +
            " msgRows: document.querySelectorAll('#msg-list li').length }); })()");
        } catch { /* page may be mid-navigation */ }
        results.push({ name: s.name, pass: false, detail: String((e && e.message) || e) + " | dump: " + dump });
        console.error("FAIL " + s.name + ": " + ((e && e.message) || e));
      }
    }
  } finally {
    cdp.close();
    await cleanup();
  }

  writeFileSync(resultsPath, JSON.stringify(results, null, 2));
  const failed = results.filter((r) => !r.pass);
  console.error("harness: " + (results.length - failed.length) + "/" + results.length + " scenarios passed");
  process.exit(failed.length === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error("harness crashed: " + ((e && e.stack) || e));
  try {
    writeFileSync(resultsPath, JSON.stringify([{ name: "harness", pass: false, detail: String((e && e.message) || e) }], null, 2));
  } catch { /* best effort */ }
  process.exit(2);
});