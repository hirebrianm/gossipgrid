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
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")], { aggregated_at: "2026-12-04T12:06:00Z" }) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0", 5000, "detail preserved after refresh");

  // When the selected replica is genuinely removed, the detail safely
  // returns to the empty state (cvRenderDetail(null) must not throw).
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")], { aggregated_at: "2026-12-04T12:07:00Z" }) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("(document.getElementById('cv-detail').textContent || '').indexOf('Select a node') >= 0", 5000, "empty detail after removal");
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
  for (const id of ["cv-refresh", "cv-zoom-in", "cv-zoom-out", "cv-fit", "msg-refresh", "tel-refresh"]) {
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