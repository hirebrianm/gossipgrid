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
import { cvFixture, healthy3, localReplica, remoteReplica } from "./fixtures.mjs";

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
        results.push({ name: s.name, pass: false, detail: String((e && e.message) || e) });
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