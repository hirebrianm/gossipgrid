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
  CV_IDENTITY_SUFFIX, cvFixture, disabledTelView,
  healthy3, healthy5, localReplica, remoteReplica,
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
    // Pending propagation-arming config. A propagation scenario sets this
    // before its navigation; goto consumes it right after the fresh page
    // loads. A full navigation creates a new window, so the timing test seam
    // (window.GossipGridTestHooks) and the topology-baseline wait can only be
    // installed AFTER navigation — arming from within goto guarantees that
    // ordering instead of relying on call-site order. See propArm.
    propArmConfig: null,
    goto: async (path) => {
      await page.navigate(serverUrl + path);
      if (ctx.propArmConfig) {
        const cfg = ctx.propArmConfig;
        ctx.propArmConfig = null;
        await propArm(ctx, cfg.stepMs, cfg.animMs);
      }
    },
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

scenario("login.session_expired_reason_shows_notice_and_form_still_works", async (ctx) => {
  // The server redirects an expired session to /login?reason=expired; the
  // login page must EXPLAIN the expiration through the accessible alert
  // (role=alert), and the notice must never block authentication: a
  // submission clears it and proceeds normally.
  await ctx.goto("/login?reason=expired");
  await ctx.waitFor(
    "document.getElementById('login-error').classList.contains('show') && document.getElementById('login-error').textContent.indexOf('session has expired') >= 0",
    8000, "session-expired notice");
  if (!(await ctx.isVisible("#login-error"))) throw new Error("session-expired notice not visible");
  const role = await ctx.eval("document.getElementById('login-error').getAttribute('role')");
  if (role !== "alert") throw new Error("session-expired notice missing role=alert (got " + role + ")");
  await ctx.ctl({ login: "ok", cluster: healthy3() });
  await ctx.submitLogin("correct-password");
  await ctx.waitFor("location.pathname === '/'", 8000, "redirect to dashboard after expired-session notice");
});

scenario("dashboard.expired_session_401_during_polling_redirects_with_notice", async (ctx) => {
  // The REAL frontend expiration path: a CONFIRMED-EXPIRATION 401 (the exact
  // JSON body the production API returns for ConditionSessionExpired —
  // {"error":"session expired"}) arriving during dashboard API activity must
  // make the real app.js (apiFetch → redirectToLogin) navigate to
  // /login?reason=expired, and the login page must display the expiration
  // notice. This is NOT a direct navigation to the reason URL (the scenario
  // above): the redirect is performed by the running app during polling.
  await ctx.ctl({ cluster: healthy3(), diag: "ok" });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  try {
    // The session expires while the dashboard is open: the next diagnostics
    // poll (10s interval) receives the confirmed-expiration 401.
    await ctx.ctl({ diag: "expired" });
    await ctx.waitFor(
      "location.pathname === '/login' && location.search.indexOf('reason=expired') >= 0",
      20000, "redirect to /login?reason=expired after 401 during polling");
    await ctx.waitFor(
      "document.getElementById('login-error').classList.contains('show') && document.getElementById('login-error').textContent.indexOf('session has expired') >= 0",
      8000, "expiration notice after polling 401");
    if (!(await ctx.isVisible("#login-error"))) throw new Error("expiration notice not visible after polling 401");
    const role = await ctx.eval("document.getElementById('login-error').getAttribute('role')");
    if (role !== "alert") throw new Error("expiration notice missing role=alert (got " + role + ")");
  } finally {
    await ctx.ctl({ diag: "ok" });
  }
});

scenario("dashboard.non_expired_401_redirects_without_expired_notice", async (ctx) => {
  // Control: 401s that are NOT a confirmed expiration — a missing cookie
  // ("no session") and an invalid cookie ("session invalid"), with the exact
  // bodies the production API returns for those conditions — must redirect to
  // the PLAIN login page WITHOUT ?reason=expired and WITHOUT the expiration
  // notice. The frontend must not confuse missing or invalid cookies with a
  // confirmed session expiration.
  await ctx.ctl({ cluster: healthy3() });
  try {
    for (const mode of ["missing", "invalid"]) {
      await ctx.ctl({ diag: mode });
      await ctx.goto("/");
      await ctx.waitFor("location.pathname === '/login'", 20000, "redirect to /login for " + mode + " 401");
      const search = await ctx.eval("location.search");
      if (search.indexOf("reason=expired") >= 0) {
        throw new Error(mode + " 401 redirected with ?reason=expired: " + search);
      }
      await sleep(300); // give a stray notice time to render — it must not appear
      const shown = await ctx.eval(
        "(function(){ var el = document.getElementById('login-error');" +
        " return el ? el.className.indexOf('show') >= 0 && (el.textContent || '').indexOf('session has expired') >= 0 : false; })()");
      if (shown) throw new Error(mode + " 401 displayed the session-expired notice");
    }
  } finally {
    await ctx.ctl({ diag: "ok" });
  }
});

// == Tabbed interface (Stage 3C.1) ===========================================

scenario("tabs.live_is_default_authenticated_view", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Live tab must be the default active view after login.
  const activeTab = await ctx.eval(
    "(function(){ var active = document.querySelector('.tab.active');" +
    " return active ? active.id : null; })()");
  if (activeTab !== "tab-btn-live") {
    throw new Error("default active tab is " + activeTab + ", want tab-btn-live");
  }
  const livePanelVisible = await ctx.isVisible("#tab-live");
  if (!livePanelVisible) throw new Error("Live panel is not visible as the default view");
  // Other panels must be hidden.
  for (const tabId of ["tab-messages", "tab-telemetry", "tab-diagnostics"]) {
    const visible = await ctx.isVisible("#" + tabId);
    if (visible) throw new Error(tabId + " panel is visible but should be hidden");
  }
});

scenario("tabs.all_four_tabs_expose_intended_functionality", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Verify each tab button exists and has the correct ARIA attributes.
  const tabIds = ["tab-btn-live", "tab-btn-messages", "tab-btn-telemetry", "tab-btn-diagnostics"];
  for (const tabId of tabIds) {
    const exists = await ctx.eval("(function(){ var el = document.getElementById(" + JSON.stringify(tabId) + "); return !!el; })()");
    if (!exists) throw new Error("tab button " + tabId + " does not exist");
    const role = await ctx.eval("document.getElementById(" + JSON.stringify(tabId) + ").getAttribute('role')");
    if (role !== "tab") throw new Error(tabId + " has role=" + role + ", want 'tab'");
  }
  // Verify each panel exists and has the correct ARIA attributes.
  const panelIds = ["tab-live", "tab-messages", "tab-telemetry", "tab-diagnostics"];
  for (const panelId of panelIds) {
    const exists = await ctx.eval("(function(){ var el = document.getElementById(" + JSON.stringify(panelId) + "); return !!el; })()");
    if (!exists) throw new Error("panel " + panelId + " does not exist");
    const role = await ctx.eval("document.getElementById(" + JSON.stringify(panelId) + ").getAttribute('role')");
    if (role !== "tabpanel") throw new Error(panelId + " has role=" + role + ", want 'tabpanel'");
  }
  // Click each tab and verify its panel becomes visible.
  for (let i = 0; i < tabIds.length; i++) {
    await ctx.eval("document.getElementById(" + JSON.stringify(tabIds[i]) + ").click()");
    await sleep(100);
    const panelId = panelIds[i];
    const visible = await ctx.isVisible("#" + panelId);
    if (!visible) throw new Error(panelId + " is not visible after clicking its tab");
    const activeClass = await ctx.eval(
      "(function(){ var el = document.getElementById(" + JSON.stringify(panelId) + ");" +
      " return el.classList.contains('active'); })()");
    if (!activeClass) throw new Error(panelId + " does not have 'active' class after tab click");
  }
});

scenario("tabs.keyboard_navigation_works", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Focus the first tab and verify arrow key navigation.
  await ctx.eval("document.getElementById('tab-btn-live').focus()");
  await sleep(50);
  // Arrow right should move to Messages tab.
  await ctx.eval(
    "(function(){ var e = new KeyboardEvent('keydown', {key:'ArrowRight', bubbles:true});" +
    " document.getElementById('tab-btn-live').dispatchEvent(e); })()");
  await sleep(100);
  const activeAfterRight = await ctx.eval(
    "(function(){ var active = document.querySelector('.tab.active'); return active ? active.id : null; })()");
  if (activeAfterRight !== "tab-btn-messages") {
    throw new Error("ArrowRight from Live did not activate Messages tab, got " + activeAfterRight);
  }
  // Arrow left should move back to Live tab.
  await ctx.eval(
    "(function(){ var e = new KeyboardEvent('keydown', {key:'ArrowLeft', bubbles:true});" +
    " document.getElementById('tab-btn-messages').dispatchEvent(e); })()");
  await sleep(100);
  const activeAfterLeft = await ctx.eval(
    "(function(){ var active = document.querySelector('.tab.active'); return active ? active.id : null; })()");
  if (activeAfterLeft !== "tab-btn-live") {
    throw new Error("ArrowLeft from Messages did not activate Live tab, got " + activeAfterLeft);
  }
});

// Message IDs used by the Stage 3C.1 tab scenarios (clearly test data).
const TAB_ROW_MSG = "01a24d12-2127-76aa-a29c-ca3787a140f0";
const TAB_STATE_MSG = "01a24d12-2127-76aa-a29c-ca3787a140f1";
const TAB_HIDDEN_MSG = "01a24d12-2127-76aa-a29c-ca3787a140f2";
const TAB_TEL_MSG = "01a24d12-2127-76aa-a29c-ca3787a140f3";

// realClickSelector performs a REAL browser-level mouse click (CDP
// Input.dispatchMouseEvent) at the center of the first element matching
// selector — the actual physical pointer sequence with the browser's own
// hit-testing and click targeting, never a synthetic dispatchEvent.
async function realClickSelector(ctx, selector) {
  const pt = await ctx.eval(
    "(function(){ var el = document.querySelector(" + JSON.stringify(selector) + ");" +
    " if (!el) return null; var r = el.getBoundingClientRect();" +
    " return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()");
  if (!pt) throw new Error("no element for real click: " + selector);
  await ctx.page.dispatchMouse("mousePressed", pt.x, pt.y);
  await sleep(40);
  await ctx.page.dispatchMouse("mouseReleased", pt.x, pt.y);
}

// realClickSelects clicks a topology node with ONE real CDP pointer
// press/release pair and waits for its detail panel.
//
// Stage 3C.2: the former retry-with-further-real-input workaround is
// REMOVED. It existed because a coordinated cluster-view refresh could
// replace the pressed <g> between pointer press and release, so the browser
// fired no click (press and release share no target) — correct browser
// behavior, but an application defect in effect. The underlying behavior is
// now corrected: node elements are retained and updated in place when
// membership is unchanged, so a refresh between press and release can no
// longer swallow the click. The deterministic race regression
// (cv.single_press_release_selects_node_across_topology_refresh) and its
// negative control (cv.replaced_node_swallows_click_negative_control) pin
// both directions of that guarantee; a plain click that fails here now fails
// honestly instead of being retried away.
async function realClickSelects(ctx, identity, label, waitExpr) {
  const expr = waitExpr ||
    "(document.getElementById('cv-detail').textContent || '').indexOf(" + JSON.stringify(identity) + ") >= 0";
  await ctx.realClick(identity);
  await ctx.waitFor(expr, 3000, label);
}

scenario("tabs.composer_topology_playback_visible_at_1280x900", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Set the viewport to 1280x900 (representative desktop) on the REAL CDP
  // page session. The override is ALWAYS cleared in the finally block — even
  // when an assertion fails — so no emulated viewport can leak into later
  // scenarios sharing this page.
  await ctx.cdp.send("Emulation.setDeviceMetricsOverride", {
    width: 1280, height: 900, deviceScaleFactor: 1, mobile: false
  }, ctx.sessionId);
  try {
    // Verify the emulation actually applied: the real CDP session produced
    // the real 1280x900 viewport.
    const dims = await ctx.eval("({ w: window.innerWidth, h: window.innerHeight })");
    if (dims.w !== 1280 || dims.h !== 900) {
      throw new Error("viewport emulation not applied: " + JSON.stringify(dims));
    }
    // Verify ACTUAL rendered geometry (not DOM presence): the composer, the
    // topology, and the PRIMARY playback controls must all be simultaneously
    // fully visible without scrolling — before AND after selection. This
    // assertion is deliberately NOT weakened to omit playback controls.
    // Stage 3C.2: the primary playback controls moved OUT of the playback
    // panel into the compact controls bar directly under the topology header
    // (so mode/speed are configurable before any submission). The measured
    // playback surface is therefore the bar — every control group in it —
    // plus the playback panel's prepared (non-hidden) state.
    const measure = () => ctx.eval(
      "(function(){ var vh = window.innerHeight;" +
      " function box(id) {" +
      "  var el = document.getElementById(id); if (!el) return null;" +
      "  var r = el.getBoundingClientRect();" +
      "  return { top: Math.round(r.top), bottom: Math.round(r.bottom), height: Math.round(r.height)," +
      "   visible: r.top >= -0.5 && r.bottom <= vh + 0.5 && r.height > 0 && r.width > 0 };" +
      " }" +
      " return {" +
      "  viewportHeight: vh," +
      "  composer: box('msg-form')," +
      "  topology: box('cv-topology-container')," +
      "  playbackBar: box('prop-controls-bar')," +
      "  playbackPresentations: box('prop-presentation-propagation')," +
      "  playbackDetailed: box('prop-presentation-detailed')," +
      "  playbackModes: box('prop-mode-follow')," +
      "  playbackReplay: box('prop-mode-replay')," +
      "  playbackTransport: box('prop-play')," +
      "  playbackRestart: box('prop-restart')," +
      "  playbackSpeed: box('prop-speed')" +
      " }; })()");
    const KEYS = ["composer", "topology", "playbackBar", "playbackPresentations", "playbackDetailed",
      "playbackModes", "playbackReplay", "playbackTransport", "playbackRestart", "playbackSpeed"];
    const check = (g, when) => {
      for (const key of KEYS) {
        const b = g[key];
        if (!b) throw new Error(when + ": " + key + " not found");
        if (!b.visible) {
          throw new Error(when + ": " + key + " not fully visible at 1280x900: " + JSON.stringify(g));
        }
      }
    };
    // Before selection: the playback panel is visible (never hidden before a
    // message is selected) and all primary controls are on screen.
    if (await ctx.eval("document.getElementById('prop-panel').hidden")) {
      throw new Error("playback panel hidden before selection — playback controls must remain visible");
    }
    check(await measure(), "before selection");
    // After selection: submit a real message from the composer (the actual
    // user flow) and re-verify the same geometry.
    await ctx.eval(
      "(function(){ var ta = document.getElementById('msg-body');" +
      " ta.value = 'geometry check message';" +
      " document.getElementById('msg-form').requestSubmit(); })()");
    await ctx.waitFor("window.GossipGridSelectedHistory.selected() !== ''", 8000, "message selected after submission");
    check(await measure(), "after selection");
  } finally {
    await ctx.cdp.send("Emulation.clearDeviceMetricsOverride", {}, ctx.sessionId);
  }
});

scenario("tabs.playback_speed_configurable_before_selection", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Playback controls must be VISIBLE and rendered even when no message is
  // selected — the panel is never hidden before selection (Stage 3C.1
  // correction), and the speed control stays configurable through the actual
  // visible user-interaction surface.
  if (await ctx.eval("document.getElementById('prop-panel').hidden")) {
    throw new Error("playback panel hidden before selection — controls must remain visible");
  }
  // Assert from the ACTUAL rendered controls: visibility, disabled state.
  const rendered = await ctx.eval(
    "(function(){ function r(id){ var el = document.getElementById(id);" +
    " if (!el) return null; var b = el.getBoundingClientRect(); var cs = getComputedStyle(el);" +
    " return { visible: b.width > 0 && b.height > 0 && cs.display !== 'none' && cs.visibility !== 'hidden'," +
    " disabled: !!el.disabled }; }" +
    " return { speed: r('prop-speed'), play: r('prop-play'), restart: r('prop-restart')," +
    "  follow: r('prop-mode-follow'), replay: r('prop-mode-replay') }; })()");
  if (!rendered.speed || !rendered.speed.visible) {
    throw new Error("speed control not visibly rendered before selection: " + JSON.stringify(rendered));
  }
  if (rendered.speed.disabled) throw new Error("speed control must remain configurable before selection");
  // Controls requiring a selected message are disabled — not hidden.
  if (!rendered.play || !rendered.play.visible || !rendered.play.disabled) {
    throw new Error("play control must be visible but disabled before selection: " + JSON.stringify(rendered));
  }
  if (!rendered.restart || !rendered.restart.disabled) {
    throw new Error("restart control must be disabled before selection: " + JSON.stringify(rendered));
  }
  if (!rendered.follow || !rendered.follow.disabled) {
    throw new Error("follow mode control must be disabled before selection: " + JSON.stringify(rendered));
  }
  if (!rendered.replay || !rendered.replay.disabled) {
    throw new Error("replay mode control must be disabled before selection: " + JSON.stringify(rendered));
  }
  // Change speed through the real select control BEFORE any message is
  // selected (the pre-submission configuration the assignment requires).
  await ctx.eval(
    "(function(){ var sel = document.getElementById('prop-speed');" +
    " sel.value = '2'; sel.dispatchEvent(new Event('change', {bubbles:true})); })()");
  await sleep(100);
  const speed = await ctx.eval("window.GossipGridPropagation.state().speed");
  if (speed !== 2) throw new Error("speed not set to 2 before selection, got " + speed);
  // The rendered control agrees with the playback state it reports.
  const selValue = await ctx.eval("document.getElementById('prop-speed').value");
  if (selValue !== "2") throw new Error("speed select does not reflect the configured speed: " + selValue);
});

scenario("tabs.submitting_from_live_selects_message_and_prepares_propagation", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Submit a message from the Live tab composer.
  await ctx.eval(
    "(function(){ var ta = document.getElementById('msg-body');" +
    " ta.value = 'test message from live tab';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() !== ''", 8000, "message selected after submission");
  const selectedId = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (!selectedId) throw new Error("no message selected after submission");
  // Propagation must be prepared (active mode).
  const propState = await ctx.eval("JSON.stringify(window.GossipGridPropagation.state())");
  const state = JSON.parse(propState);
  if (!state.active) throw new Error("propagation not prepared after submission: " + propState);
  if (state.messageId !== selectedId) {
    throw new Error("propagation messageId does not match selected message: " + state.messageId + " vs " + selectedId);
  }
  // Live selected panel must be visible.
  const liveSelectedVisible = await ctx.isVisible("#live-selected-panel");
  if (!liveSelectedVisible) throw new Error("Live selected-message panel not visible after selection");
});

scenario("tabs.selecting_existing_message_allows_viewing_propagation_in_live", async (ctx) => {
  // Selection goes through an ACTUAL message row with REAL pointer input —
  // never a fabricated ID passed directly to the public JavaScript
  // interface. The row gives visible feedback, and an explicit navigation
  // control takes the user to the Live view's propagation playback.
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: TAB_ROW_MSG, body: "existing message for row selection", origin: "gossipgrid-1", created_at: "2026-12-04T12:00:00Z" },
    ] },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#msg-list li .msg-id').length === 1", 8000, "message row rendered");
  // Switch to the Messages tab with a real click.
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-messages'; })()", 5000, "Messages tab active");
  // Select via a REAL mouse click on the actual message row.
  await realClickSelector(ctx, "#msg-list li .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(TAB_ROW_MSG), 5000, "row click selects message");
  // VISIBLE feedback in the Messages tab: the row is highlighted and marked,
  // and an explicit navigation button appears on the selected row.
  const feedback = await ctx.eval(
    "(function(){ var li = document.querySelector('#msg-list li.msg-selected-row');" +
    " if (!li) return { highlighted: false };" +
    " var cs = getComputedStyle(li);" +
    " var id = li.querySelector('.msg-id');" +
    " var btn = li.querySelector('.msg-view-live');" +
    " var b = btn ? btn.getBoundingClientRect() : null;" +
    " return { highlighted: true, background: cs.backgroundColor," +
    "  ariaCurrent: id ? id.getAttribute('aria-current') : null," +
    "  buttonText: btn ? btn.textContent : null," +
    "  buttonVisible: !!(b && b.width > 0 && b.height > 0) }; })()");
  if (!feedback.highlighted) throw new Error("selected message row is not visibly highlighted");
  if (feedback.ariaCurrent !== "true") throw new Error("selected row missing aria-current marking: " + JSON.stringify(feedback));
  if (!feedback.buttonVisible) throw new Error("no visible navigation button on the selected row: " + JSON.stringify(feedback));
  // Navigate to Live through the actual button (real pointer click).
  await realClickSelector(ctx, "#msg-list .msg-view-live");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-live'; })()", 5000, "Live tab activated");
  // Propagation is prepared for the selected message.
  const st = await propState(ctx);
  if (!st.active) throw new Error("propagation not active after selecting message in Messages tab: " + JSON.stringify(st));
  if (st.messageId !== TAB_ROW_MSG) throw new Error("propagation messageId does not match: " + st.messageId);
  // The Live selected-message panel visibly shows the selected message.
  if (!(await ctx.isVisible("#live-selected-panel"))) throw new Error("Live selected-message panel not visible");
  const liveSelectedText = await ctx.eval("document.getElementById('live-selected-id').textContent");
  if (liveSelectedText.indexOf(TAB_ROW_MSG) < 0) {
    throw new Error("Live selected panel does not show the selected message ID: " + liveSelectedText);
  }
  // Stage 3C.1 (checklist: navigation from the selected-message summary to
  // detailed telemetry): the Live summary's real navigation control activates
  // the Telemetry tab and focuses the message-ID filter on the selection —
  // exercised through the actual visible button, not the public JS interface.
  await realClickSelector(ctx, "#live-view-telemetry");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-telemetry'; })()", 5000, "Telemetry tab activated from the summary");
  const telFilterAfterNav = await ctx.eval("document.getElementById('tel-filter').value");
  if (telFilterAfterNav !== TAB_ROW_MSG) {
    throw new Error("telemetry filter not focused on the selected message after summary navigation: " +
      JSON.stringify(telFilterAfterNav));
  }
});

// --- Live "View propagation": automatic retained-history retrieval ---------
//
// These scenarios exercise the Messages-row "View propagation" entry point
// through the ACTUAL rendered button with REAL pointer input — never a
// fabricated ID passed to the public interface. Each one observes what the
// user actually gets: the message selected, the Live view opened, its
// retained history retrieved AUTOMATICALLY within explicit bounds, compact
// progress/outcome feedback visible in Live itself (never requiring a
// Telemetry visit), replay prepared, and the live collection cursors and
// session machinery preserved.

const liveTabActiveExpr =
  "(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-live'; })()";
const msgsTabActiveExpr =
  "(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-messages'; })()";

// liveViewPropagationClick opens the Messages tab with a real click and
// clicks the nth message row's (1-based) ACTUAL "View propagation in Live"
// button with real pointer input — the real user entry point.
async function liveViewPropagationClick(ctx, nth) {
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(" + nth + ") .msg-view-live");
}

scenario("live.view_propagation_selects_navigates_and_retrieves", async (ctx) => {
  // ONE click on the row's "View propagation" button must select the
  // message, open the Live view, and retrieve its retained history
  // automatically — with the compact outcome feedback visible in Live
  // ITSELF. The Telemetry tab is never visited, and the live collection
  // cursors must be untouched by the historical retrieval.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "retained history for the view-propagation entry", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: selBuildStream(10, { 3: msgId, 7: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  // The click lands on the Live tab and selects the message.
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated by View propagation");
  const selected = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (selected !== msgId) throw new Error("View propagation must select the message: " + JSON.stringify(selected));
  // The automatic retrieval finishes WITHOUT any Telemetry visit.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 15000, "automatic retrieval completed");
  // Compact retrieval feedback is visible in Live: the outcome line renders
  // inside the selected-message panel.
  if (!await ctx.isVisible("#live-retrieval")) {
    throw new Error("the Live retrieval disclosure must be visible in Live");
  }
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("Retrieved the retained history") < 0) {
    throw new Error("the completed outcome must be rendered in Live: " + JSON.stringify(statusText));
  }
  // The retained matching events were merged (deduplicated against the
  // copies seeded from live collection).
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "3,7") throw new Error("automatic retrieval merge failed: " + JSON.stringify(seqs));
  // Replay of the available history is prepared automatically.
  const st = await propState(ctx);
  if (!st.active || st.messageId !== msgId) {
    throw new Error("propagation must be prepared for the selected message: " + JSON.stringify(st));
  }
  if (st.mode !== "replay") throw new Error("completed retrieval must prepare replay: " + JSON.stringify(st));
  if (st.snapshotCount !== 2) throw new Error("replay snapshot must cover the retrieved history: " + JSON.stringify(st));
  // The LIVE collection cursors are untouched by historical retrieval.
  const cursors = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())"));
  if (cursors["gossipgrid-0"].afterSeq !== 10) throw new Error("live collection cursor changed: " + JSON.stringify(cursors));
  // Exactly two telemetry requests: the initial snapshot + ONE automatic
  // retrieval action (one page covers the whole 10-event stream).
  const c = await ctx.counters();
  if (c.telRequests !== 2 || c.telAfterCount !== 1) {
    throw new Error("expected 1 initial + 1 retrieval request, got: " + JSON.stringify(c));
  }
  // A completed session offers Retry (never a meaningless Continue).
  if (!await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be hidden for a completed session");
  }
  if (await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("Retry must be offered in Live");
  }
  const retrText = await ctx.eval("document.getElementById('live-retrieve').textContent");
  if (retrText !== "Retry") throw new Error("expected the Retry label, got: " + JSON.stringify(retrText));
});

scenario("live.auto_retrieval_completes_multi_page_and_prepares_replay", async (ctx) => {
  // A 300-event retained stream spans SIX pages — beyond the per-action
  // page budget (5). ONE View-propagation click must AUTOMATICALLY continue
  // across bounded actions (no Telemetry visit, no manual Continue), finish,
  // prepare replay from the full merged history, and leave the live
  // collection cursors untouched. The run stays within the explicit default
  // bounds (action budget + elapsed-time budget).
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "multi-page retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: selBuildStream(300, { 5: msgId, 55: msgId, 120: msgId, 260: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "automatic multi-page retrieval completed");
  const st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 4) {
    throw new Error("replay must be prepared from the full merged history: " + JSON.stringify(st));
  }
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "5,55,120,260") throw new Error("multi-page merge failed: " + JSON.stringify(seqs));
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.retrieveComplete) throw new Error("the session must complete across automatic actions: " + JSON.stringify(s));
  if (s.retrievePagesDone !== 6 || s.retrieveRequestsDone !== 6) {
    throw new Error("all six pages must be retrieved automatically: " + JSON.stringify(s));
  }
  // The live collection cursors are untouched (still the snapshot watermark).
  const cursors = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())"));
  if (cursors["gossipgrid-0"].afterSeq !== 300) throw new Error("live collection cursor changed: " + JSON.stringify(cursors));
  // Requests: 1 initial snapshot + 5 pages (action 1, per-action budget)
  // + 1 page (the AUTOMATIC continuation action) = 7.
  const c = await ctx.counters();
  if (c.telRequests !== 7 || c.telAfterCount !== 6) {
    throw new Error("expected 1 + 5 + 1 requests, got: " + JSON.stringify(c));
  }
  // The automatic run is explicitly bounded (defaults pinned here).
  const bounds = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.autoRetrievalBounds())"));
  if (bounds.maxActions !== 4 || bounds.budgetMs !== 20000) {
    throw new Error("automatic bounds must be explicit: " + JSON.stringify(bounds));
  }
});

scenario("live.auto_retrieval_respects_action_budget", async (ctx) => {
  // The automatic run is bounded by an explicit ACTION budget. Pinning the
  // budget to ONE action (documented GossipGridTestHooks seam) on a
  // six-page stream: the run must stop after the first action with pending
  // work — an honest budget_exhausted outcome — and offer Continue DIRECTLY
  // in Live. Continue must RESUME the SAME session (cumulative accounting
  // keeps growing; no fresh restart) and finish the retrieval.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "budget-bounded retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: selBuildStream(300, { 5: msgId, 120: msgId, 260: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot loaded");
  await ctx.eval("window.GossipGridTestHooks = { selMsgAutoMaxActions: 1 };");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'budget_exhausted'", 20000, "automatic run stopped at the action budget");
  // Pending work genuinely remains: the source stopped before its target.
  const s1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s1.hasPendingSources || s1.retrieveComplete) {
    throw new Error("the budget stop must leave genuine pending work: " + JSON.stringify(s1));
  }
  if (s1.historyCount !== 3) throw new Error("action 1 must merge the first pages' matches: " + JSON.stringify(s1));
  const c1 = await ctx.counters();
  if (c1.telRequests !== 6) throw new Error("exactly one action (1 + 5 pages) must run: " + JSON.stringify(c1));
  const bounds = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.autoRetrievalBounds())"));
  if (bounds.maxActions !== 1) throw new Error("the test hook must pin the action budget: " + JSON.stringify(bounds));
  // Continue is offered directly in Live; a fresh Retry is suppressed while
  // pending work remains (Continue is the pending action).
  if (await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be offered in Live after a budget stop");
  }
  if (!await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("a fresh Retry must not compete with Continue while pending work remains");
  }
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("budget") < 0) {
    throw new Error("the outcome must disclose the exhausted budget: " + JSON.stringify(statusText));
  }
  // Continue RESUMES the same session (real click on the Live control).
  await realClickSelector(ctx, "#live-continue");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "continued retrieval completed");
  const s2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s2.retrieveComplete || s2.hasPendingSources) {
    throw new Error("the resumed session must finish: " + JSON.stringify(s2));
  }
  if (s2.retrievePagesDone !== 6 || s2.retrieveRequestsDone !== 6) {
    throw new Error("the resumed session must keep its cumulative accounting: " + JSON.stringify(s2));
  }
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "5,120,260") throw new Error("continued retrieval merge failed: " + JSON.stringify(seqs));
  const st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 3) {
    throw new Error("replay must be prepared after the continued completion: " + JSON.stringify(st));
  }
  const c2 = await ctx.counters();
  if (c2.telRequests !== 7) throw new Error("the continuation must add exactly one page request: " + JSON.stringify(c2));
  if (!await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be hidden once the session is complete");
  }
});

scenario("live.auto_retrieval_respects_elapsed_time_budget", async (ctx) => {
  // The automatic run is ALSO bounded by an elapsed-TIME budget — enforced
  // BEFORE EVERY page request (monotonic clock), not only between actions
  // (Final Acceptance Corrections, 2026-12-09). Pinning the budget to 50 ms
  // while each scripted page takes 300 ms (stub script delay): the FIRST
  // page request is issued inside the budget, but the deadline passes while
  // it is in flight (the run's one-shot timer cancels it through the existing
  // abort mechanism) and the deadline is re-checked BEFORE the next page —
  // so exactly ONE retrieval page may be requested, never the ~1.5 s /
  // five-request overrun the previous between-actions-only check permitted.
  // The run stops with pending work and reports budget_exhausted with
  // Continue in Live.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "time-budget-bounded retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", ms: 300, views: selBuildStream(300, { 5: msgId, 120: msgId, 260: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 15000, "initial snapshot loaded");
  await ctx.eval("window.GossipGridTestHooks = { selMsgAutoBudgetMs: 50 };");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'budget_exhausted'", 20000, "automatic run stopped at the elapsed-time budget");
  // EXACTLY ONE retrieval page request (1 initial snapshot + 1 page): the
  // deadline is checked before each page, so the second page of the same
  // action (t ≈ 300 ms >> 50 ms) must never be requested. No further
  // automatic action may start past the budget.
  const c1 = await ctx.counters();
  if (c1.telRequests !== 2) throw new Error("the per-request deadline must bound the action to ONE page: " + JSON.stringify(c1));
  await sleep(1500);
  const c2 = await ctx.counters();
  if (c2.telRequests !== 2) throw new Error("no further automatic request may start past the time budget: " + JSON.stringify(c2));
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.hasPendingSources) throw new Error("the time-budget stop must leave genuine pending work: " + JSON.stringify(s));
  if (!s.retrieveBudgetExhausted) throw new Error("the time-budget stop must be accounted as budget exhaustion: " + JSON.stringify(s));
  if (await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be offered in Live after a time-budget stop");
  }
});

scenario("live.retrieval_outcome_empty_never_claims_non_propagation", async (ctx) => {
  // No retained event matches the selected message: the automatic retrieval
  // scans the whole retained stream and finishes with an honest EMPTY
  // outcome that NEVER implies the message was not propagated — and no
  // replay is prepared from nothing.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "a message without retained matches", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: selBuildStream(10, {}) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'empty'", 15000, "empty outcome rendered");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  for (const needle of ["No retained events match", "does NOT mean the message was never propagated"]) {
    if (statusText.indexOf(needle) < 0) {
      throw new Error("the empty outcome must be honest and must never claim non-propagation: " + JSON.stringify(statusText));
    }
  }
  const histLen = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histLen !== 0) throw new Error("no event may be merged: " + histLen);
  // No replay is prepared from nothing — playback stays in follow mode.
  const st = await propState(ctx);
  if (st.mode === "replay" || st.snapshotCount !== 0) {
    throw new Error("an empty result must not prepare replay: " + JSON.stringify(st));
  }
  // The stream WAS scanned to completion: this is an empty result, not a
  // failed retrieval (Retry is offered, Continue is not).
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.retrieveComplete) throw new Error("the empty result must still be a completed scan: " + JSON.stringify(s));
  if (!await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be hidden for an empty completed scan");
  }
  const c = await ctx.counters();
  if (c.telRequests !== 2) throw new Error("expected 1 + 1 requests, got: " + JSON.stringify(c));
});

scenario("live.retrieval_outcome_partial_history", async (ctx) => {
  // The retained stream reports a history gap (older events expired before
  // collection began): the automatic retrieval must finish with an honest
  // PARTIAL outcome — never complete, never silently narrowed — rendered in
  // Live, with the session's gap accounting intact.
  const msgId = SEL_MSG_A;
  // Retained range 21..50: seq 1..20 expired before collection began.
  const rangeEvents = [];
  for (let s = 21; s <= 50; s++) rangeEvents.push(selEv(s, s === 25 ? msgId : "unrelated-" + s));
  const snapshot = telView([telReplica("gossipgrid-0",
    selPage(rangeEvents.slice(), { first: 21, last: 50, count: 30 }),
    { is_local: true, discovery_state: "local" })]);
  const gapPage = telView([telReplica("gossipgrid-0",
    selPage(rangeEvents.slice(), { first: 21, last: 50, count: 30 }, { gap_before_cursor: true }))]);
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "gapped retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [snapshot, gapPage] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 30", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'partial'", 15000, "partial outcome rendered");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("partial history") < 0) {
    throw new Error("the partial outcome must say so in Live: " + JSON.stringify(statusText));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveComplete) throw new Error("a gap must never be reported complete: " + JSON.stringify(s));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "gap") {
    throw new Error("the source status must stay 'gap': " + JSON.stringify(s.retrieveSourceStatus));
  }
  // The one matching retained event is merged (deduplicated against the
  // copy seeded from live collection) — the partial result is not empty.
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq);
  if (seqs.join(",") !== "25") throw new Error("the retained match must merge once: " + JSON.stringify(seqs));
  // A terminal gap has nothing to resume: Continue is hidden, Retry offered.
  if (!await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be hidden for a terminal partial session");
  }
  if (await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("Retry must be offered in Live for a terminal partial session");
  }
  const cursors = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())"));
  if (cursors["gossipgrid-0"].afterSeq !== 50) throw new Error("live collection cursor changed: " + JSON.stringify(cursors));
});

scenario("live.retrieval_outcome_unavailable_sources", async (ctx) => {
  // One membership source cannot be observed at all (its telemetry
  // observation failed): the automatic retrieval must finish with the
  // DISTINCT "unavailable sources" outcome — some retained events may not
  // be covered — never a complete or plain-partial claim, while the
  // observed source's history is still retrieved, merged, and replayable.
  const msgId = SEL_MSG_A;
  const g0Events = [];
  for (let s = 1; s <= 10; s++) g0Events.push(selEv(s, s === 3 ? msgId : "unrelated-" + s));
  const snapshot = telView([
    telReplica("gossipgrid-0", selPage(g0Events, { first: 1, last: 10, count: 10 }),
      { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-2", null,
      Object.assign({ observation_outcome: "unreachable" },
        { diagnostic_reason: "dial tcp 10.98.12.34:8443: connect: connection refused" })),
  ]);
  const retrieval = telView([
    telReplica("gossipgrid-0", selPage(g0Events, { first: 1, last: 10, count: 10 }),
      { is_local: true, discovery_state: "local" }),
  ]);
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "history with an unavailable source", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [snapshot, retrieval] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'unavailable'", 15000, "unavailable outcome rendered");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("unavailable or missing") < 0) {
    throw new Error("the outcome must disclose the uncovered source(s): " + JSON.stringify(statusText));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  const status = s.retrieveSourceStatus;
  if (status["gossipgrid-0"] !== "complete" || status["gossipgrid-2"] !== "unavailable") {
    throw new Error("source outcomes must be distinct: " + JSON.stringify(status));
  }
  if (s.retrieveComplete) throw new Error("an unavailable source must never be reported complete: " + JSON.stringify(s));
  // The observed source's matching event is still retrieved and merged.
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq);
  if (seqs.join(",") !== "3") throw new Error("the observed source's history must merge: " + JSON.stringify(seqs));
  // Replay IS prepared — there IS available history, with the honest caveat.
  const st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 1) {
    throw new Error("available history must prepare replay: " + JSON.stringify(st));
  }
  const c = await ctx.counters();
  if (c.telRequests !== 2) throw new Error("expected 1 + 1 requests, got: " + JSON.stringify(c));
});

scenario("live.selection_change_during_retrieval_is_isolated", async (ctx) => {
  // Changing the selection while an automatic retrieval is IN FLIGHT must
  // cancel the obsolete run — and the delayed response must NEVER affect
  // the new message. Live shows the in-flight progress immediately, then
  // the new message's honest un-retrieved state, with no request fallout.
  const msgA = SEL_MSG_A, msgB = SEL_MSG_B;
  // One slow fixture serves EVERY request (initial load + retrieval):
  // seq 3,7 belong to A; seq 5 belongs to B.
  const fixture = telView([telReplica("gossipgrid-0", selPage([
    selEv(1, "unrelated-1"), selEv(2, "unrelated-2"), selEv(3, msgA), selEv(4, "unrelated-4"),
    selEv(5, msgB), selEv(6, "unrelated-6"), selEv(7, msgA), selEv(8, "unrelated-8"),
    selEv(9, "unrelated-9"), selEv(10, "unrelated-10"),
  ], { first: 1, last: 10, count: 10 }), { is_local: true, discovery_state: "local" })]);
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 2, messages: [
      { id: msgA, body: "first message", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
      { id: msgB, body: "second message", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:01Z" },
    ] },
    telemetry: { mode: "slow", ms: 2000, fixture: fixture },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 15000, "initial snapshot loaded");
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(1) .msg-view-live");
  // The in-flight automatic retrieval is visible in Live IMMEDIATELY.
  await ctx.waitFor(
    "document.getElementById('live-retrieval-status').textContent.indexOf('Retrieving retained history') === 0",
    5000, "in-flight progress visible in Live");
  if (!await ctx.eval("window.GossipGridSelectedHistory.stats().retrieving")) {
    throw new Error("the retrieval must be in flight when the progress renders");
  }
  // Selecting a DIFFERENT message cancels the obsolete run (real row click).
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(2) .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(msgB), 5000, "second message selected");
  await realClickSelector(ctx, "#tab-btn-live");
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab re-activated");
  // Give the delayed (aborted) response ample time to arrive and be discarded.
  await sleep(3000);
  // The new message is NOT contaminated by the obsolete run.
  const selected = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (selected !== msgB) throw new Error("selection must remain the new message: " + JSON.stringify(selected));
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state !== "not_retrieved") {
    throw new Error("the new message must not inherit the obsolete retrieval: " + JSON.stringify(outcome));
  }
  const histB = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqsB = histB.map((h) => h.event.seq);
  if (seqsB.join(",") !== "5") throw new Error("the new message must hold ONLY its own event: " + JSON.stringify(seqsB));
  for (const h of histB) {
    if (h.event.message_id !== msgB) throw new Error("a foreign event leaked into the new message: " + JSON.stringify(h));
  }
  // Live renders the new message's honest state.
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("has not been retrieved yet") < 0) {
    throw new Error("Live must show the new message's honest state: " + JSON.stringify(statusText));
  }
  const retrText = await ctx.eval("document.getElementById('live-retrieve').textContent");
  if (retrText !== "Retrieve history") throw new Error("expected the fresh Retrieve label: " + JSON.stringify(retrText));
  if (!await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be hidden without a session to resume");
  }
  // No request fallout: exactly the initial load + the cancelled retrieval
  // request. The obsolete run must not issue further actions.
  const c = await ctx.counters();
  if (c.telRequests !== 2) throw new Error("the cancelled run must leave no request fallout: " + JSON.stringify(c));
  const cursors = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())"));
  if (cursors["gossipgrid-0"].afterSeq !== 10) throw new Error("live collection cursor changed: " + JSON.stringify(cursors));
});

scenario("live.view_propagation_reuses_completed_session", async (ctx) => {
  // Re-opening the propagation of an ALREADY-SELECTED message whose session
  // is complete and usable must NOT re-retrieve: the automatic driver
  // reuses the session (re-preparing replay) and issues no redundant
  // requests. (Selecting a DIFFERENT message starts a fresh session — the
  // reuse guarantee is for the same selection's usable session.)
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "reusable completed session", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: selBuildStream(10, { 3: msgId, 7: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 15000, "first automatic retrieval completed");
  const c1 = await ctx.counters();
  if (c1.telRequests !== 2) throw new Error("expected 1 + 1 requests after the first run: " + JSON.stringify(c1));
  // Re-open through the ACTUAL button again: the message is still selected,
  // so the usable completed session must be reused.
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(1) .msg-view-live");
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated again");
  await sleep(750); // ample time for any redundant automatic request to fire
  const c2 = await ctx.counters();
  if (c2.telRequests !== 2) {
    throw new Error("a usable completed session must be reused without redundant retrieval: " + JSON.stringify(c2));
  }
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state !== "complete") throw new Error("the reused session must still report complete: " + JSON.stringify(outcome));
  const st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 2) {
    throw new Error("replay must remain prepared from the reused session: " + JSON.stringify(st));
  }
});

// --- Final Acceptance Corrections (2026-12-09): reproduced-defect
// regressions ----------------------------------------
//
// Each scenario below reproduces one of the architect's independently
// reproduced defects against the REAL rendered UI, with negative controls
// where practical.

// disableAutoRefresh takes control of the polling lifecycle: with auto-refresh
// off, neither the poll timer nor the topology observer issues an unscripted
// telemetry fetch, so scripted views are consumed strictly by the explicit
// calls the scenario makes.
async function disableAutoRefresh(ctx) {
  await ctx.eval(
    "(function(){ var a = document.getElementById('cv-auto'); a.checked = false;" +
    " a.dispatchEvent(new Event('change', {bubbles: true})); })()");
}

scenario("live.auto_retrieval_waits_for_live_poll_and_retrieves", async (ctx) => {
  // Defect 1 regression: clicking View propagation while a LIVE telemetry
  // request owns the shared request slot must NOT silently skip retrieval.
  // The automatic run WAITS for the slot to free (event-driven handoff — no
  // polling loop, no overlapping requests), shows honest waiting feedback in
  // Live, and then retrieves within the same bounded budget.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "slot-coordinated retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "slow", ms: 3000, fixture: selBuildStream(10, { 3: msgId, 7: msgId })[0] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 20000, "initial snapshot loaded");
  // Start a LIVE poll that owns the shared slot for ~3 s. The ownership is
  // acquired synchronously by telLoadTelemetry, so the poll is guaranteed
  // in flight before the click below.
  await ctx.eval("window.GossipGridTelemetry.reload();");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // Honest waiting feedback — NOT a silent skip.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'waiting'", 5000, "waiting feedback visible");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("Waiting") < 0) {
    throw new Error("the waiting state must be honestly disclosed: " + JSON.stringify(statusText));
  }
  // While waiting: NO retrieval request has been issued yet (the initial
  // load + the live poll only), and nothing overlaps the poll.
  const cw = await ctx.counters();
  if (cw.telRequests !== 2 || cw.telMaxConcurrent !== 1) {
    throw new Error("the waiting run must not issue or overlap requests: " + JSON.stringify(cw));
  }
  // The poll releases the slot -> the event-driven handoff wakes the run,
  // which retrieves and completes automatically (no user action).
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "retrieval after the slot handoff");
  const c = await ctx.counters();
  if (c.telRequests !== 3 || c.telMaxConcurrent !== 1) {
    throw new Error("expected initial + poll + retrieval, never overlapping: " + JSON.stringify(c));
  }
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "3,7") throw new Error("post-handoff retrieval merge failed: " + JSON.stringify(seqs));
});

scenario("live.retrieval_outcome_request_failed_is_not_budget_exhausted", async (ctx) => {
  // Defect 3a regression: HTTP 503 retrieval responses must be reported as
  // an actual REQUEST FAILURE — never retried blindly within the run and
  // never misreported as budget exhaustion. The sources stay pending and
  // retriable, Continue resumes the same session, and the recovery completes.
  const msgId = SEL_MSG_A;
  const story = selBuildStream(10, { 3: msgId, 7: msgId });
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "request-failure retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: story },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  // Fail EVERY retrieval request with HTTP 503.
  await ctx.ctl({ telemetry: "error:503" });
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'request_failed'", 15000, "request-failure outcome rendered");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("request failed") < 0) {
    throw new Error("the outcome must disclose the request failure: " + JSON.stringify(statusText));
  }
  if (statusText.indexOf("budget") >= 0) {
    throw new Error("a request failure must NEVER be reported as budget exhaustion: " + JSON.stringify(statusText));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (!s.hasPendingSources) throw new Error("a request failure says nothing about the sources: they stay pending: " + JSON.stringify(s));
  if (s.retrieveBudgetExhausted) throw new Error("a request failure must not be accounted as budget exhaustion: " + JSON.stringify(s));
  if (!s.retrieveErrors.some((e) => e.indexOf("HTTP 503") >= 0)) {
    throw new Error("the HTTP 503 must be accounted explicitly: " + JSON.stringify(s.retrieveErrors));
  }
  // The automatic run does NOT hammer the failing endpoint: exactly ONE
  // retrieval request ran (initial + the single failed request).
  const c1 = await ctx.counters();
  if (c1.telRequests !== 2) throw new Error("the run must not retry a failing request within one click: " + JSON.stringify(c1));
  // Continue is offered and RESUMES the same session — with the failure
  // cleared, the recovery completes the retrieval.
  if (await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be offered after a request failure");
  }
  await ctx.ctl({ telemetry: { mode: "script", views: story } });
  await realClickSelector(ctx, "#live-continue");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 15000, "recovered retrieval completed");
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "3,7") throw new Error("recovered retrieval merge failed: " + JSON.stringify(seqs));
  const c2 = await ctx.counters();
  if (c2.telRequests !== 3) throw new Error("expected initial + failed + resumed requests, got: " + JSON.stringify(c2));
});

scenario("live.retrieval_outcome_all_sources_unavailable_never_not_retrieved", async (ctx) => {
  // Defect 3b regression: a session whose EVERY source is unavailable must
  // report the distinct "unavailable" outcome — never "not_retrieved" — and
  // an empty matching-event history must never conceal it (the honest
  // never-implies-non-propagation caveat stays).
  const msgId = SEL_MSG_A;
  const unavailableView = telView([
    telReplica("gossipgrid-0", null,
      { is_local: true, discovery_state: "local", observation_outcome: "unreachable" }),
    telReplica("gossipgrid-1", null,
      Object.assign({ observation_outcome: "unreachable" },
        { diagnostic_reason: "dial tcp 10.98.12.33:8443: connect: connection refused" })),
  ]);
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "history with only unavailable sources", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [unavailableView] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("window.GossipGridTelemetry.stats().requesting === false", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'unavailable'", 15000, "unavailable outcome rendered");
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state === "not_retrieved") {
    throw new Error("an all-unavailable session must NEVER be reported as not_retrieved");
  }
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("unavailable or missing") < 0) {
    throw new Error("the outcome must disclose the uncovered sources: " + JSON.stringify(statusText));
  }
  if (statusText.indexOf("does NOT mean the message was never propagated") < 0) {
    throw new Error("the empty history must never imply non-propagation: " + JSON.stringify(statusText));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "unavailable" || s.retrieveSourceStatus["gossipgrid-1"] !== "unavailable") {
    throw new Error("source statuses must be accounted as unavailable: " + JSON.stringify(s.retrieveSourceStatus));
  }
  if (s.retrieveComplete) throw new Error("an all-unavailable session must never be complete: " + JSON.stringify(s));
  // No retrieval request is even issued (nothing is retrievable) — Retry is
  // offered for when a source becomes observable; Continue is not (nothing
  // pending to resume).
  const c = await ctx.counters();
  if (c.telRequests !== 1) throw new Error("no retrieval request may be issued for an all-unavailable session: " + JSON.stringify(c));
  if (await ctx.eval("document.getElementById('live-continue').hidden") !== true) {
    throw new Error("Continue must be hidden when nothing is pending");
  }
  if (await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("Retry must be offered in Live");
  }
});

scenario("live.retrieval_outcome_empty_never_conceals_membership_gaps", async (ctx) => {
  // Defect 3b negative control: an EMPTY matching-event history must not
  // conceal incomplete membership. One source is fully observed and scanned,
  // but the aggregation cap omitted member rows — the outcome must be the
  // honest incomplete-coverage disclosure, never a plain "empty" claim.
  const msgId = SEL_MSG_A;
  const evs = [];
  for (let s = 1; s <= 10; s++) evs.push(selEv(s, "unrelated-" + s));
  const view = telView([
    telReplica("gossipgrid-0", selPage(evs, { first: 1, last: 10, count: 10 }),
      { is_local: true, discovery_state: "local" }),
  ], { omitted_member_count: 2 });
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "no matches but omitted members", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [view] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state !== 'retrieving'", 15000, "automatic run settled");
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state === "empty") {
    throw new Error("an empty history must NEVER conceal incomplete membership: " + JSON.stringify(outcome));
  }
  if (outcome.state !== "partial") {
    throw new Error("incomplete membership with no matches must report partial coverage: " + JSON.stringify(outcome));
  }
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("membership coverage was incomplete") < 0) {
    throw new Error("the outcome must disclose the membership gap: " + JSON.stringify(statusText));
  }
  if (statusText.indexOf("does NOT mean the message was never propagated") < 0) {
    throw new Error("the empty history must never imply non-propagation: " + JSON.stringify(statusText));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveMembership.omitted !== 2) {
    throw new Error("the omitted members must stay accounted: " + JSON.stringify(s.retrieveMembership));
  }
});

scenario("live.retrieval_hidden_cancel_refreshes_feedback_and_restart_is_isolated", async (ctx) => {
  // Defects 3c/3d regression: hiding the document cancels the in-flight
  // automatic retrieval — the Live feedback must refresh IMMEDIATELY to the
  // honest cancelled state (never a stale "Retrieving…" line). Restarting
  // the SAME message afterwards starts a NEW run whose generation guards the
  // obsolete continuation: the cancelled run's delayed response can never
  // stop or advance the newer run, and it leaves no request fallout.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "cancellation-isolated retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", ms: 1200, views: selBuildStream(10, { 3: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 15000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor(
    "document.getElementById('live-retrieval-status').textContent.indexOf('Retrieving retained history') === 0",
    5000, "in-flight progress visible in Live");
  // Hide the document: the existing cancellation path fires.
  await ctx.eval(
    "(function(){ Object.defineProperty(document, 'hidden', {value:true, writable:true, configurable:true});" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  // The Live feedback refreshes IMMEDIATELY to the honest cancelled state.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'cancelled'", 5000, "cancelled outcome rendered");
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("cancelled") < 0) {
    throw new Error("the cancelled outcome must be disclosed in Live: " + JSON.stringify(statusText));
  }
  if (await ctx.eval("window.GossipGridSelectedHistory.stats().retrieving")) {
    throw new Error("the cancelled retrieval must not stay in flight");
  }
  if (await ctx.eval("document.getElementById('live-continue').hidden")) {
    throw new Error("Continue must be offered to resume the cancelled session");
  }
  const c1 = await ctx.counters();
  if (c1.telRequests !== 2) throw new Error("expected initial + the cancelled retrieval request: " + JSON.stringify(c1));
  // Restore visibility: the normal polling resumes (and owns the slot).
  await ctx.eval(
    "(function(){ delete document.hidden; document.dispatchEvent(new Event('visibilitychange')); })()");
  // Restart the SAME message through the real entry point: a NEW automatic
  // run must take over cleanly (the obsolete run is generation-inert).
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // The resumed run coordinates with the restored live poll through the
  // SAME bounded slot handoff, then completes the session.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "restarted retrieval completed");
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq);
  if (seqs.join(",") !== "3") throw new Error("the restarted run must merge the retained match: " + JSON.stringify(seqs));
  // No request fallout: initial + cancelled retrieval + restored poll +
  // restarted retrieval — exactly four. The obsolete continuation issued
  // nothing extra and never advanced the newer run early.
  //
  // telMaxConcurrent is deliberately NOT asserted here: the aborted
  // retrieval's stub handler keeps serving its scripted delay AFTER the
  // browser cancelled the request, so the stub still counts it as in
  // flight while the restored poll runs — a stub-side artifact, not an
  // app-side overlap. The app never issues a second request while one is
  // live; the strict peak-of-one proof lives in
  // live.auto_retrieval_waits_for_live_poll_and_retrieves, where no abort
  // occurs and the handler overlap cannot be an artifact.
  const c2 = await ctx.counters();
  if (c2.telRequests !== 4) {
    throw new Error("the obsolete run must leave no request fallout: " + JSON.stringify(c2));
  }
});

scenario("live.retrieval_refreshes_stale_replay_snapshot", async (ctx) => {
  // Defect 4a regression: an explicit View propagation / Retry action must
  // make newly retrieved history available in the PREPARED replay — even
  // when playback is already in Replay mode carrying a stale snapshot from
  // before the retrieval. Speed and presentation preferences persist.
  const msgId = SEL_MSG_A;
  propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: msgId, body: "stale-replay retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    // ms:1500 per-request delay (same pattern as the never_mutates scenario):
    // the initial telemetry fetch stays in flight long enough that the
    // healthy-cluster piggyback — and any poll fired before disableAutoRefresh
    // takes effect — is deduplicated by telLoadTelemetry's overlap guard. The
    // load phase is then DETERMINISTICALLY exactly ONE script view (the
    // snapshot), so the retrieval that follows always maps to the seq-5 page.
    // Without the delay the fast initial fetch races the piggyback and
    // intermittently consumes the retrieval's page (the app itself is correct;
    // this only stabilizes the sequential-script fixture).
    telemetry: { mode: "script", ms: 1500, views: selBuildStream(60, { 5: msgId, 55: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 15000, "initial snapshot loaded");
  // Select the message through the ACTUAL row (seeds the visible seq-55
  // event), then enter Replay through the actual control: the snapshot is
  // built from the CURRENT (single-event) history.
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(1) .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(msgId), 5000, "message selected");
  // Precondition: the selection seeded EXACTLY the visible match (seq 55)
  // from the loaded snapshot window (seq 11..60); the older seq-5 match is
  // reachable ONLY through retrieval. If a stray telemetry fetch had
  // consumed the older scripted page before the selection, the seed would
  // be the wrong event — fail here with the actual seed instead of a
  // confusing timeout further downstream.
  const seedSeqs = JSON.parse(await ctx.eval(
    "JSON.stringify(window.GossipGridSelectedHistory.history().map(function(h){ return h.event.seq; }))"));
  if (seedSeqs.join(",") !== "55") {
    throw new Error("the selection must seed exactly the visible seq-55 match (scripted view misalignment?): " + JSON.stringify(seedSeqs));
  }
  await realClickSelector(ctx, "#tab-btn-live");
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'", 8000, "stale single-event replay settles");
  let st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 1) {
    throw new Error("the stale replay snapshot must hold the single pre-retrieval event: " + JSON.stringify(st));
  }
  // User preferences: a non-default speed and the Detailed presentation.
  await ctx.eval(
    "(function(){ var sel = document.getElementById('prop-speed');" +
    " sel.value = '0.5'; sel.dispatchEvent(new Event('change', {bubbles: true})); })()");
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed presentation active");
  // Explicit View propagation on the still-selected message: the automatic
  // run retrieves the OLDER matching event (seq 5) and must REFRESH the
  // stale replay snapshot so the new history is available in the prepared
  // replay.
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 15000, "retrieval completed");
  try {
    await ctx.waitFor("window.GossipGridPropagation.state().snapshotCount === 2", 8000, "stale replay snapshot refreshed from the retrieved history");
  } catch (e) {
    // Rich failure diagnostics: the full playback + session + outcome state
    // at the timeout, so a failure pinpoints WHICH precondition of the
    // refresh broke (an actively-playing guard, a missing merge, a stale
    // session) instead of only reporting the timeout.
    const diag = JSON.parse(await ctx.eval(
      "(function(){ var H = window.GossipGridSelectedHistory; var P = window.GossipGridPropagation;" +
      " var ps = P.state(); var st = H.stats(); var o = H.retrievalOutcome();" +
      " return JSON.stringify({" +
      " prop: {active: ps.active, mode: ps.mode, playing: ps.playing, snapshotCount: ps.snapshotCount," +
      "  cursor: ps.cursor, pauseReason: ps.pauseReason, presentedCount: ps.presentedCount," +
      "  presentation: ps.presentation, speed: ps.speed}," +
      " session: {historyCount: st.historyCount, retrieving: st.retrieving, pages: st.retrievePagesDone," +
      "  reqs: st.retrieveRequestsDone, budget: st.retrieveBudgetExhausted, complete: st.retrieveComplete," +
      "  pending: st.hasPendingSources, srcStatus: st.retrieveSourceStatus, membership: st.retrieveMembership," +
      "  errors: st.retrieveErrors}," +
      " outcome: {state: o.state, text: o.text, canContinue: o.canContinue}," +
      " histSeqs: H.history().map(function(h){ return h.event.seq; }), selected: H.selected() }); })()"));
    const c = await ctx.counters();
    throw new Error(e.message + " | diag: " + JSON.stringify(diag) + " | counters: " + JSON.stringify(c));
  }
  st = await propState(ctx);
  if (st.mode !== "replay" || st.snapshotCount !== 2) {
    throw new Error("the refreshed replay must cover the newly retrieved history: " + JSON.stringify(st));
  }
  if (st.speed !== 0.5) throw new Error("the speed preference must persist across the refresh: " + JSON.stringify(st));
  if (st.presentation !== "detailed") throw new Error("the presentation preference must persist across the refresh: " + JSON.stringify(st));
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "5,55") throw new Error("retrieval merge failed: " + JSON.stringify(seqs));
  const c = await ctx.counters();
  if (c.telRequests !== 3) throw new Error("expected initial + 2 retrieval pages, got: " + JSON.stringify(c));
});

scenario("live.retrieval_never_mutates_active_replay", async (ctx) => {
  // Defect 4b negative control: an ACTIVE (playing) replay snapshot must
  // NEVER be mutated by retrieval completion — the bounded-snapshot
  // semantics stay intact even though the retrieval grew the underlying
  // history. The NEXT replay picks up the newer events.
  //
  // Entry point: the in-Live "Retrieve history" action (the Retrieve/Retry
  // control) — NOT the Messages-row View-propagation button. That button
  // navigates through the Messages tab, and LEAVING the Live view SUSPENDS
  // playback by the established rule (playback never runs where the user
  // cannot see it, and it never silently auto-resumes) — so a retrieval
  // started from the Messages row can never overlap an ACTIVELY PLAYING
  // snapshot. Only an in-Live action keeps the user on the Live view and
  // the replay genuinely playing while the retrieval runs.
  //
  // The active window is made genuinely observable with THREE visible
  // matching events (a MULTI-event snapshot) and a LONG per-event dwell:
  // playback stays actively playing across the whole retrieval, which
  // completes well inside the first event's dwell. A single-event snapshot
  // would settle to replay-complete within one animation frame — the dwell
  // only paces events WITHIN a snapshot — so it cannot demonstrate an
  // active window at all.
  const msgId = SEL_MSG_A;
  propHooks(ctx, 8000, 50); // a LONG dwell keeps the replay actively playing
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: msgId, body: "active-replay retained history", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", ms: 1500, views: selBuildStream(60, { 5: msgId, 55: msgId, 58: msgId, 59: msgId }) },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 15000, "initial snapshot loaded");
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor(msgsTabActiveExpr, 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li:nth-child(1) .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(msgId), 5000, "message selected");
  // Precondition: the selection seeded the THREE visible matches (seq
  // 55/58/59 — the older seq-5 match is reachable ONLY through retrieval).
  const seedSeqs = JSON.parse(await ctx.eval(
    "JSON.stringify(window.GossipGridSelectedHistory.history().map(function(h){ return h.event.seq; }))"));
  if (seedSeqs.slice().sort((a, b) => a - b).join(",") !== "55,58,59") {
    throw new Error("the selection must seed the three visible matches (scripted view misalignment?): " + JSON.stringify(seedSeqs));
  }
  await realClickSelector(ctx, "#tab-btn-live");
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // Enter Replay: the three-event snapshot starts PLAYING (long dwell).
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay' && window.GossipGridPropagation.state().playing === true", 5000, "active replay playing");
  let st = await propState(ctx);
  if (st.snapshotCount !== 3) {
    throw new Error("the active replay must start from the three visible matches: " + JSON.stringify(st));
  }
  // Explicit retrieval action IN LIVE while the replay is actively playing
  // (the user never leaves the Live view, so playback is NOT suspended):
  // the retrieval grows the history (~3 s across its two scripted pages,
  // well inside the 8 s per-event dwell), but the ACTIVE snapshot must not
  // change.
  if (await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("the Retrieve action must be offered in Live before the first retrieval");
  }
  await realClickSelector(ctx, "#live-retrieve");
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "retrieval completed during active replay");
  st = await propState(ctx);
  if (st.snapshotCount !== 3) {
    throw new Error("an ACTIVELY PLAYING replay snapshot must never be mutated by retrieval: " + JSON.stringify(st));
  }
  if (st.mode !== "replay" || !st.playing) {
    throw new Error("the active replay must keep playing undisturbed: " + JSON.stringify(st));
  }
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 4) throw new Error("the history must have grown despite the untouched snapshot: " + JSON.stringify(s));
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "5,55,58,59") throw new Error("retrieval merge failed: " + JSON.stringify(seqs));
  // The NEXT replay picks up the newer history: switching out of replay and
  // back builds a FRESH bounded snapshot from the grown history — the other
  // half of the bounded-snapshot contract (the active snapshot itself was
  // never touched).
  await realClickSelector(ctx, "#prop-mode-follow");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'follow'", 5000, "switched to follow");
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().snapshotCount === 4", 5000, "the next replay covers the retrieved history");
});

scenario("live.view_propagation_healthy_end_to_end", async (ctx) => {
  // Defect 5: the COMPLETE intended user experience on a HEALTHY,
  // source-consistent cluster fixture — real click on an actual message
  // row's View-propagation button, automatic navigation to Live, retained
  // events retrieved, replay prepared, and the recorded insertion ANIMATED
  // between two valid rendered replicas (moving dot observed in flight,
  // final mark + ring geometry between the replicas' rendered positions).
  const msgId = PROP_MSG;
  const STREAM_C = "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e5f6";
  // The recorded propagation story across the healthy 3-replica topology:
  // gossipgrid-0 stores and sends; gossipgrid-1 confirms the insertion;
  // gossipgrid-2 is observed healthy with no matching events. Every source
  // is observed (source-consistent), so the retrieval can be complete.
  const storyView = telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", node_id: "gossipgrid-0", kind: "message_local", outcome: "stored", message_id: msgId }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", node_id: "gossipgrid-0", kind: "gossip_delivery", outcome: "attempted", message_id: msgId, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:04Z", node_id: "gossipgrid-0", kind: "gossip_delivery", outcome: "acknowledged", message_id: msgId, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: msgId, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:05Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: msgId, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
    telReplica("gossipgrid-2", telPage(STREAM_C, [], {})),
  ]);
  propHooks(ctx, 300, 500); // observable dwell + a dot animation in flight
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: msgId, body: "healthy end-to-end propagation message", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [storyView] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  // HEALTHY topology baseline: three rendered replicas, no error overlay.
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "healthy topology rendered");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 5", 8000, "initial snapshot loaded");
  // Every successful cluster-view load piggybacks ONE coordinated
  // telemetry refresh (established Milestone 6B behavior), and whether
  // that piggyback fires depends only on fetch-completion timing (the
  // overlap guard). Settle briefly so any in-flight piggyback completes
  // and is counted, then capture the baseline: the final assertion must
  // isolate the RETRIEVAL's own request accounting from the piggyback's
  // timing-dependent total. Polling stays disabled, so no further
  // cluster-view fetch (and therefore no further piggyback) can occur.
  await sleep(250);
  const telBaseline = (await ctx.counters()).telRequests;
  // THE entry point: a real click on the actual message row's button.
  await liveViewPropagationClick(ctx, 1);
  // Automatic navigation to Live.
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated automatically");
  const selected = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (selected !== msgId) throw new Error("View propagation must select the message: " + JSON.stringify(selected));
  // Retained events retrieved automatically to a COMPLETE outcome.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 15000, "retained events retrieved");
  if (!await ctx.isVisible("#live-retrieval")) {
    throw new Error("the retrieval disclosure must be visible in Live");
  }
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist.length !== 5) throw new Error("the full recorded story must be in the history: " + JSON.stringify(hist.map((h) => h.event.seq)));
  // Replay prepared from the retrieved history.
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay' && window.GossipGridPropagation.state().snapshotCount === 5", 8000, "replay prepared");
  // THE recorded insertion ANIMATES between two valid rendered replicas:
  // the moving dot is observed IN FLIGHT traveling toward the receiver.
  const p0 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-0'))"));
  const p1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots circle.cv-prop-dot').length === 1", 8000, "insertion dot animating");
  const dotAt = () => ctx.eval(
    "(function(){ var d = document.querySelector('#cv-prop-dots circle.cv-prop-dot');" +
    " return d ? {x: +d.getAttribute('cx'), y: +d.getAttribute('cy')} : null; })()");
  const d1 = await dotAt();
  await sleep(120);
  const d2 = await dotAt();
  if (!d1 || !d2) throw new Error("the moving dot must animate in flight");
  const distTo = (p, q) => Math.hypot(p.x - q.x, p.y - q.y);
  if (!(distTo(d2, p1) < distTo(d1, p1))) {
    throw new Error("the dot must travel toward the receiving replica: d1=" + JSON.stringify(d1) + " d2=" + JSON.stringify(d2) + " p1=" + JSON.stringify(p1));
  }
  if (!(distTo(d1, p0) < distTo(p0, p1) * 0.5)) {
    throw new Error("the dot must start near the sending replica: d1=" + JSON.stringify(d1) + " p0=" + JSON.stringify(p0));
  }
  // The replay settles with the full accounted story: the two non-routine
  // events stepped (stored + inserted), the three routine events summarized.
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'", 15000, "replay settled");
  const st = await propState(ctx);
  if (st.presentedCount !== 2 || st.summarizedCount !== 3 || st.cursor !== 5) {
    throw new Error("the replay must step the story events and summarize the routine ones: " + JSON.stringify(st));
  }
  // The FINAL rendered marks: the stored ring ON the origin and the
  // insertion path + ring BETWEEN the two valid rendered replicas.
  const dom = await propDomMarks(ctx);
  if (dom.length !== 2) throw new Error("expected the stored + inserted marks, got " + dom.length + ": " + JSON.stringify(dom));
  const near = (a, b) => Math.abs(a - b) < 0.5;
  const byRep = {};
  dom.forEach((m) => { byRep[m.rep] = m; });
  const stored = byRep.stored;
  if (!stored || !stored.ring || stored.line) throw new Error("stored must draw a ring and no path: " + JSON.stringify(stored));
  if (!near(stored.ring.cx, p0.x) || !near(stored.ring.cy, p0.y)) throw new Error("stored ring not on the origin: " + JSON.stringify(stored));
  const inserted = byRep.inserted;
  if (!inserted || !inserted.line || !inserted.ring) throw new Error("inserted must draw a path and a ring: " + JSON.stringify(inserted));
  if (!near(inserted.line.x1, p0.x) || !near(inserted.line.y1, p0.y) ||
      !near(inserted.line.x2, p1.x) || !near(inserted.line.y2, p1.y)) {
    throw new Error("the insertion must animate between the two valid rendered replicas (sender -> receiver): " + JSON.stringify(inserted));
  }
  if (!near(inserted.ring.cx, p1.x) || !near(inserted.ring.cy, p1.y)) throw new Error("the insertion ring must be on the receiver: " + JSON.stringify(inserted));
  // The retrieval adds EXACTLY ONE telemetry request on top of the
  // pre-click baseline: no duplicate, no overrun, and no extra retrieval
  // action. (The absolute total is intentionally not asserted — the
  // piggybacked cluster-view telemetry refresh is timing-dependent and
  // unrelated to the retrieval's own accounting.)
  const c = await ctx.counters();
  if (c.telRequests !== telBaseline + 1) {
    throw new Error("the retrieval must add exactly one request (baseline " + telBaseline + "): " + JSON.stringify(c));
  }
});

scenario("tabs.draft_text_selections_filters_survive_tab_changes", async (ctx) => {
  // Strengthened (architect review): the scenario now ACTUALLY verifies
  // draft text, selections (message + replica), telemetry filters (message
  // ID + categories), histories, cursors, retrieval-session state, playback
  // mode, playback speed, and topology zoom/pan across tab changes — each
  // established through real interactions and each re-verified after a full
  // cycle through every tab.
  const msgId = TAB_STATE_MSG;
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: msgId, body: "state preservation fixture", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: msgId }),
        telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: msgId, peer: "gossipgrid-1" }),
        telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_receipt", outcome: "inserted", message_id: "01a24d12-2127-76aa-a29c-ca3787a19999", peer: "gossipgrid-2" }),
      ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  await selWaitTelReady(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 3", 8000, "telemetry rows");

  // --- Establish every preservable state through real interactions ---
  // Draft text in the composer's actual input element.
  const draftText = "draft message that should survive tab changes";
  await ctx.eval("document.getElementById('msg-body').value = " + JSON.stringify(draftText));
  // Select the message by clicking an ACTUAL message row (real pointer input).
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-messages'; })()", 5000, "Messages tab");
  await realClickSelector(ctx, "#msg-list li .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(msgId), 5000, "row selects message");
  // Back in Live: select a replica with a REAL mouse click, then set the
  // playback mode and speed through the actual controls.
  await realClickSelector(ctx, "#tab-btn-live");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-live'; })()", 5000, "Live tab");
  // Real mouse click on the replica node — ONE press/release pair. Stage
  // 3C.2: re-entering Live re-arms the coordinated polling loop, whose
  // cluster-view refresh re-renders the topology once; that refresh can land
  // between a pointer press and release. The former retry workaround masked
  // this, but the application defect is fixed: node elements are now retained
  // and updated in place when membership is unchanged, so the refresh can no
  // longer replace the pressed element and swallow the click. The
  // deterministic race regression
  // (cv.single_press_release_selects_node_across_topology_refresh) pins the
  // guarantee directly; a failure here now fails honestly.
  await ctx.realClick("gossipgrid-1");
  await ctx.waitFor(
    "(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0",
    3000, "replica selected");
  await ctx.eval("document.getElementById('prop-mode-replay').click()");
  await sleep(100);
  await ctx.eval(
    "(function(){ var sel = document.getElementById('prop-speed');" +
    " sel.value = '2'; sel.dispatchEvent(new Event('change', {bubbles:true})); })()");
  await sleep(100);
  // Zoom with the actual control, then PAN with a real pointer drag.
  await ctx.eval("document.getElementById('cv-zoom-in').click()");
  await sleep(100);
  const pt = await ctx.nodeCenter("gossipgrid-2");
  await ctx.realDrag(pt, { x: pt.x + 70, y: pt.y + 35 });
  await sleep(150);
  const vbZoomed = await ctx.viewBox();
  // Telemetry filters through the actual controls (Telemetry tab): the
  // message-ID filter narrows the rendered rows; the category filter is
  // exercised in both directions.
  await realClickSelector(ctx, "#tab-btn-telemetry");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-telemetry'; })()", 5000, "Telemetry tab");
  await ctx.eval(
    "(function(){ var inp = document.getElementById('tel-filter');" +
    " inp.value = " + JSON.stringify(msgId) + ";" +
    " inp.dispatchEvent(new Event('input', {bubbles:true})); })()");
  await sleep(150);
  const filteredRows = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (filteredRows !== 2) throw new Error("message-ID filter should show the 2 matching rows, got " + filteredRows);
  await ctx.eval("document.getElementById('tel-cats-none').click()");
  await sleep(150);
  if (await ctx.eval("document.querySelectorAll('#tel-events tr').length") !== 0) {
    throw new Error("category filter None should render 0 general rows");
  }
  await ctx.eval("document.getElementById('tel-cats-all').click()");
  await sleep(150);
  if (await ctx.eval("document.querySelectorAll('#tel-events tr').length") !== 2) {
    throw new Error("category filter All should restore the 2 filtered rows");
  }
  // Selected-message history (seeded from the general history) and a real
  // retrieval session through the actual Retrieve button.
  const histBefore = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histBefore !== 2) throw new Error("selected-message history should hold the 2 seeded matching events, got " + histBefore);
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("(function(){ var s = window.GossipGridSelectedHistory.stats(); return s.retrieveRequestsDone > 0; })()", 10000, "retrieval starts");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 10000, "retrieval settled");
  const statsBefore = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const cursorsBefore = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  const detailBefore = await ctx.detailText();

  // --- Cycle through EVERY tab (real clicks) and back ---
  for (const tab of ["messages", "telemetry", "diagnostics", "live"]) {
    await realClickSelector(ctx, "#tab-btn-" + tab);
    await sleep(120);
  }
  await sleep(250);

  // --- Everything must have survived the tab changes ---
  const draftAfter = await ctx.eval("document.getElementById('msg-body').value");
  if (draftAfter !== draftText) {
    throw new Error("draft text did not survive tab changes: got " + JSON.stringify(draftAfter));
  }
  const selectedAfter = await ctx.eval("window.GossipGridSelectedHistory.selected()");
  if (selectedAfter !== msgId) throw new Error("selection did not survive tab changes: got " + selectedAfter);
  const st = await propState(ctx);
  if (st.mode !== "replay") throw new Error("playback mode did not survive tab changes: " + JSON.stringify(st));
  if (st.speed !== 2) throw new Error("playback speed did not survive tab changes: got " + st.speed);
  const vbAfter = await ctx.viewBox();
  if (JSON.stringify(vbAfter) !== JSON.stringify(vbZoomed)) {
    throw new Error("topology zoom/pan did not survive tab changes: " + JSON.stringify(vbAfter) + " vs " + JSON.stringify(vbZoomed));
  }
  const detailAfter = await ctx.detailText();
  if (detailAfter !== detailBefore || detailAfter.indexOf("gossipgrid-1") < 0) {
    throw new Error("selected replica did not survive tab changes: " + detailAfter.slice(0, 160));
  }
  const selNode = await ctx.eval(
    "(function(){ var n = window.GossipGridTopology.nodes().filter(function(x){ return x.selected; });" +
    " return n.length === 1 && n[0].identity === 'gossipgrid-1'; })()");
  if (!selNode) throw new Error("topology selection state did not survive tab changes");
  const filterAfter = await ctx.eval("document.getElementById('tel-filter').value");
  if (filterAfter !== msgId) throw new Error("telemetry message-ID filter did not survive: " + filterAfter);
  // Re-enter Telemetry and verify the rendered filtered view, histories,
  // cursors, and retrieval-session state are intact.
  await realClickSelector(ctx, "#tab-btn-telemetry");
  await sleep(200);
  const rowsAfter = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (rowsAfter !== 2) throw new Error("filtered telemetry rows did not survive tab changes: got " + rowsAfter);
  const histAfter = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histAfter !== histBefore) throw new Error("selected-message history did not survive: " + histAfter + " vs " + histBefore);
  const statsAfter = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())");
  const statsB = JSON.parse(statsBefore);
  const statsA = JSON.parse(statsAfter);
  if (statsA.retrieveRequestsDone !== statsB.retrieveRequestsDone ||
      statsA.retrievePagesDone !== statsB.retrievePagesDone ||
      statsA.historyCount !== statsB.historyCount ||
      statsA.messageId !== statsB.messageId) {
    throw new Error("retrieval-session state did not survive: " + statsAfter + " vs " + statsBefore);
  }
  const cursorsAfter = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  if (cursorsAfter !== cursorsBefore) {
    throw new Error("telemetry cursors did not survive: " + cursorsAfter + " vs " + cursorsBefore);
  }
});

scenario("tabs.tab_changes_do_not_create_duplicate_polling", async (ctx) => {
  // Stage 3C.1 correction: the tab lifecycle is verified with the REAL stub
  // request counters and REAL pending observations (architect review §2):
  //   1. tab cycling never multiplies the coordinated polling loops;
  //   2. telemetry keeps refreshing meaningfully while its tab is active and
  //      the topology is NOT visible — through the SAME single timer, at the
  //      single-loop cadence (no second polling loop, no cluster-view fetch);
  //   3. selecting a message while Live is hidden (via a REAL message-row
  //      click, never a fabricated ID) does not consume playback
  //      observations invisibly — they wait in the bounded queue;
  //   4. leaving Live suspends obsolete animation work with an honest visible
  //      reason, returning reconciles the preserved topology geometry, a
  //      suspended session never silently auto-resumes, and explicit Play
  //      resumes the deferred presentation.
  const msgId = TAB_ROW_MSG;
  await ctx.ctl({
    cluster: healthy3(),
    messages: { total: 1, messages: [
      { id: msgId, body: "lifecycle fixture", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: msgId }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  await selWaitTelReady(ctx);
  // Stage 3C.2: this scenario is about the TAB LIFECYCLE and the deferred
  // presentation of QUEUED observations. The default Propagation view
  // summarizes routine events (attempts/acks/duplicates) instead of
  // presenting them, which would make the deferred-work assertions vacuous —
  // so switch to Detailed traffic first, where every recorded event consumes
  // one presentation step. The click happens HERE, while Live is still
  // visible (a hidden tab's controls have no rendered box to click), and the
  // preference is a USER SETTING: it survives the tab cycles below and the
  // later selection (propSessionReset never resets the presentation).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");

  // --- (1) Full tab cycles stay bounded: no duplicate polling loops --------
  const c0 = await ctx.counters();
  for (let i = 0; i < 3; i++) {
    for (const tab of ["messages", "telemetry", "diagnostics", "live"]) {
      await realClickSelector(ctx, "#tab-btn-" + tab);
      await sleep(100);
    }
  }
  const c1 = await ctx.counters();
  // The REAL counter key is cvRequests (the former "clusterViews" key never
  // existed, which made this check vacuous — NaN comparisons are always
  // false). The cluster-view interval is 15s and every fetch is gated by
  // visibility + active tab: three full cycles must not multiply the polls.
  const cvPolls = c1.cvRequests - c0.cvRequests;
  if (cvPolls > 10) {
    throw new Error("too many cluster-view polls after tab switching: " + cvPolls +
      " (initial=" + c0.cvRequests + ", final=" + c1.cvRequests + ")");
  }
  // Telemetry rides the SAME single lifecycle: one fetch per Live-entry
  // piggyback plus one per Telemetry-tab entry. A second polling loop would
  // multiply this far beyond the bounded expectation.
  const telPolls = c1.telRequests - c0.telRequests;
  if (telPolls > 16) {
    throw new Error("too many telemetry requests after tab switching: " + telPolls +
      " (initial=" + c0.telRequests + ", final=" + c1.telRequests + ")");
  }

  // --- (2) Telemetry stays meaningfully refreshed while its tab is active,
  //         without the topology being visible and without a second loop.
  await realClickSelector(ctx, "#tab-btn-telemetry");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-telemetry'; })()", 5000, "Telemetry tab active");
  // Wait until ALL in-flight requests from the cycles above have landed
  // (telRequests stable across a 1.2s window) so the measurement window
  // starts from a truly quiescent baseline.
  let telBase = -1;
  {
    let last = -1;
    const settleDeadline = Date.now() + 10000;
    for (;;) {
      const c = await ctx.counters();
      if (c.telRequests === last && c.telRequests === telBase) break;
      telBase = c.telRequests;
      last = c.telRequests;
      if (Date.now() > settleDeadline) throw new Error("telemetry requests never settled after entering the Telemetry tab");
      await sleep(1200);
    }
  }
  const cvBase = (await ctx.counters()).cvRequests;
  // The single coordinated 15s timer must fire the NEXT telemetry refresh
  // even though the topology is not visible. A duplicated loop fires twice
  // within one interval window (delta >= 2 at the first catch); a missing
  // loop times out.
  const tickDeadline = Date.now() + 25000;
  let telAfter = null;
  for (;;) {
    const c = await ctx.counters();
    if (c.telRequests > telBase) { telAfter = c; break; }
    if (Date.now() > tickDeadline) {
      throw new Error("telemetry did not refresh while the Telemetry tab was active: no request within 25s (base=" + telBase + ")");
    }
    await sleep(250);
  }
  if (telAfter.telRequests - telBase !== 1) {
    throw new Error("telemetry refresh cadence indicates a duplicated polling loop: delta=" +
      (telAfter.telRequests - telBase) + " (want exactly 1 per interval)");
  }
  // The topology is NOT visible on the Telemetry tab: no cluster-view fetch
  // may run (bounded request coordination preserved).
  if (telAfter.cvRequests !== cvBase) {
    throw new Error("cluster-view fetches must not run while the topology is not visible: " +
      cvBase + " -> " + telAfter.cvRequests);
  }

  // --- (3) Selecting a message while Live is hidden must NOT start
  //         consuming playback observations invisibly. Selection happens
  //         through a REAL click on an ACTUAL message row.
  await realClickSelector(ctx, "#tab-btn-messages");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-messages'; })()", 5000, "Messages tab active");
  await realClickSelector(ctx, "#msg-list li .msg-id");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(msgId), 5000, "row click selects the message");
  let st = await propState(ctx);
  if (!st.active || !st.playing) {
    throw new Error("selection must prepare an active follow session even while Live is hidden: " + JSON.stringify(st));
  }
  if (st.presentedCount !== 0) throw new Error("a fresh session must start clean: " + JSON.stringify(st));
  // Deliver a REAL pending observation while Live stays hidden.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: msgId }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: msgId, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.history().length === 2", 10000, "observation collected into the selected history");
  // Ample time for any (incorrect) invisible presentation chain to run.
  await sleep(2500);
  st = await propState(ctx);
  if (st.presentedCount !== 0) {
    throw new Error("playback consumed observations while Live was hidden: presentedCount=" + st.presentedCount);
  }
  if (st.queueCount !== 1) {
    throw new Error("the pending observation must wait in the BOUNDED playback queue while hidden: queueCount=" + st.queueCount);
  }
  // Returning to Live resumes the DEFERRED presentation (the session was
  // never explicitly paused — this is the documented propResumeDeferred
  // contract, not a silent auto-resume).
  await realClickSelector(ctx, "#tab-btn-live");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "deferred observation presented after returning to Live");

  // --- (4) Leaving Live suspends obsolete animation work with an honest
  //         visible reason; geometry is reconciled on return; a suspended
  //         session never silently auto-resumes; explicit Play resumes.
  await realClickSelector(ctx, "#cv-zoom-in"); // preserve a non-fitted viewport
  await sleep(150);
  const vbBefore = await ctx.viewBox();
  await realClickSelector(ctx, "#tab-btn-telemetry");
  await ctx.waitFor("(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-telemetry'; })()", 5000, "Telemetry tab active");
  await sleep(250);
  st = await propState(ctx);
  if (st.playing) throw new Error("leaving Live must suspend playback: " + JSON.stringify(st));
  if (st.pauseReason !== "Live view hidden") {
    throw new Error("suspension must carry an honest visible reason: " + JSON.stringify(st.pauseReason));
  }
  if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 0) {
    throw new Error("leaving Live left an obsolete dot animation running");
  }
  const progressAway = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progressAway.indexOf("Live view hidden") < 0) {
    throw new Error("the suspension reason must stay visible in the progress line: " + progressAway);
  }
  // Deliver another observation while away: collected, but never presented.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: msgId }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: msgId, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "acknowledged", message_id: msgId, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.history().length === 3", 10000, "observation collected while away");
  await sleep(2500);
  st = await propState(ctx);
  if (st.presentedCount !== 1) {
    throw new Error("playback consumed an observation while Live was hidden: presentedCount=" + st.presentedCount);
  }
  if (st.queueCount !== 1) {
    throw new Error("the away observation must wait in the bounded queue: queueCount=" + st.queueCount);
  }
  // Return to Live: a SUSPENDED session must NOT silently auto-resume.
  await realClickSelector(ctx, "#tab-btn-live");
  await sleep(500);
  st = await propState(ctx);
  if (st.playing) {
    throw new Error("returning to Live must not silently auto-resume a suspended session: " + JSON.stringify(st));
  }
  if (st.presentedCount !== 1) {
    throw new Error("returning to Live presented obsolete work: presentedCount=" + st.presentedCount);
  }
  // The preserved topology geometry is reconciled against the now-visible
  // SVG (the user's zoom survives the tab round-trip).
  const vbAfter = await ctx.viewBox();
  if (JSON.stringify(vbAfter) !== JSON.stringify(vbBefore)) {
    throw new Error("topology geometry did not survive the tab round-trip: " +
      JSON.stringify(vbAfter) + " vs " + JSON.stringify(vbBefore));
  }
  // Explicit Play resumes the deferred presentation.
  await realClickSelector(ctx, "#prop-play");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 2", 15000, "explicit Play resumes the deferred presentation");
});

scenario("tabs.narrow_screen_layout_usable_without_horizontal_overflow", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  // Set viewport to narrow width (375px, typical mobile) using the correct
  // CDP session. The override is ALWAYS cleared in a finally block
  // (Stage 3C.1 correction): a leaked device-metrics override poisons every
  // later scenario in the shared browser session.
  await ctx.cdp.send("Emulation.setDeviceMetricsOverride", {
    width: 375, height: 812, deviceScaleFactor: 1, mobile: true
  }, ctx.sessionId);
  try {
    await sleep(200);
    // Verify no page-level horizontal overflow. When overflow occurs the
    // report names the ACTUAL offending elements — narrow-screen usability
    // is achieved by fixing those elements, never by concealing them with
    // overflow-x: hidden.
    const overflow = await ctx.eval(
      "(function(){ var de = document.documentElement;" +
      " var scrollW = Math.max(document.body.scrollWidth, de.scrollWidth);" +
      " var clientW = de.clientWidth;" +
      " var offenders = [];" +
      " if (scrollW > clientW) {" +
      "  var all = document.querySelectorAll('body *');" +
      "  for (var i = 0; i < all.length && offenders.length < 8; i++) {" +
      "   var r = all[i].getBoundingClientRect();" +
      "   if (r.width === 0 && r.height === 0) continue;" +
      "   if (r.right > clientW + 1) {" +
      "    offenders.push({tag: all[i].tagName.toLowerCase(), id: all[i].id || ''," +
      "     cls: all[i].getAttribute('class') || '', right: Math.round(r.right)});" +
      "   }" +
      "  }" +
      " }" +
      " return {scrollWidth: scrollW, clientWidth: clientW," +
      "  hasOverflow: scrollW > clientW, offenders: offenders}; })()");
    if (overflow.hasOverflow) {
      throw new Error("page has horizontal overflow at narrow viewport: " + JSON.stringify(overflow));
    }
    // Verify tabs are still accessible.
    const tabVisible = await ctx.isVisible("#tab-btn-live");
    if (!tabVisible) throw new Error("tab navigation not visible at narrow viewport");
    // The Live view's primary content (topology + playback controls) must
    // still render and be visible at the narrow width.
    const usable = await ctx.eval(
      "(function(){ var t = document.getElementById('cv-topology');" +
      " var p = document.getElementById('prop-panel');" +
      " if (!t || !p) return {ok: false, why: 'missing topology or playback panel'};" +
      " var tr = t.getBoundingClientRect(); var pr = p.getBoundingClientRect();" +
      " var tcs = getComputedStyle(t); var pcs = getComputedStyle(p);" +
      " if (tcs.display === 'none' || tr.width <= 0) return {ok: false, why: 'topology not rendered'};" +
      " if (p.hidden || pcs.display === 'none' || pr.width <= 0) return {ok: false, why: 'playback panel not rendered'};" +
      " return {ok: true}; })()");
    if (!usable.ok) throw new Error("Live view not usable at narrow viewport: " + usable.why);
  } finally {
    // Reset viewport no matter what the assertions above do.
    await ctx.cdp.send("Emulation.clearDeviceMetricsOverride", {}, ctx.sessionId);
  }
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

  await realClickSelects(ctx, "gossipgrid-1", "detail after real mouse click");
  const detail = await ctx.detailText();
  if (!detail.includes("READY")) throw new Error("real-click detail missing lifecycle state: " + detail.slice(0, 200));
  // Keyboard accessibility is retained: the real-clicked node keeps focus.
  const focused = await ctx.eval("(document.activeElement.getAttribute && document.activeElement.getAttribute('data-identity')) || ''");
  if (focused !== "gossipgrid-1") throw new Error("focus not on the real-clicked node, activeElement identity = " + JSON.stringify(focused));
});

scenario("cv.single_press_release_selects_node_across_topology_refresh", async (ctx) => {
  // Stage 3C.2 §4 deterministic click-race regression: ONE real CDP pointer
  // press/release pair must select the intended node even when a topology
  // refresh re-renders BETWEEN the press and the release. The Stage 3C.1
  // harness retried the click; the underlying defect had TWO parts, both
  // fixed: (1) every refresh replaced the whole node layer (innerHTML
  // rebuild), and (2) even with keyed element retention, the order-
  // enforcement appendChild loop removed and re-inserted every retained
  // node — and the browser fires NO click when the pressed element's
  // ancestor chain is detached between press and release (verified directly:
  // a remove+reinsert of the pressed group swallows the click; moving a
  // DIFFERENT node does not). The fix retains node elements AND moves only
  // genuinely reordered ones, so a normal refresh never detaches the pressed
  // element. This scenario reproduces the race DETERMINISTICALLY (the
  // refresh render is waited for while the button is still held) and asserts
  // retention directly: an expando marker on the pressed element must
  // survive. The completed selection is the end-to-end proof — a marker
  // survives a remove+reinsert too, so only the delivered click proves the
  // press target was never detached. No retry — a failure here is the race
  // being back.
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  // Mark the element about to be pressed: replaced -> marker gone;
  // retained (the fix) -> marker survives.
  const marked = await ctx.eval(
    "(function(){ var el = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " if (!el) return false; el.__raceMarker = 42; return true; })()");
  if (!marked) throw new Error("could not mark the gossipgrid-1 node element");

  // REAL pointer press on gossipgrid-1 — the button stays held.
  const pt = await ctx.nodeCenter("gossipgrid-1");
  await ctx.page.dispatchMouse("mousePressed", pt.x, pt.y);

  // The race: a coordinated refresh re-renders the topology WHILE the press
  // is held. Make the refresh observably land (gossipgrid-2 turns DEGRADED)
  // and wait until that render has actually happened before releasing.
  //
  // The fixture change is deliberately MINIMAL (lifecycle state only): a
  // partial-aggregation warning strip would appear in the summary above the
  // topology, shift it down, and move the node out from under the held press
  // — the release would then miss LEGITIMATELY (a layout change, not the
  // race defect). With the layout stable, the release position still hits
  // the pressed node, and only the retention fix can complete the click.
  await ctx.ctl({ cluster: cvFixture([
    localReplica(),
    remoteReplica("gossipgrid-1"),
    remoteReplica("gossipgrid-2", { lifecycle_state: "DEGRADED", ready: false }),
  ]) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"]');" +
    " if (!g) return false;" +
    " var texts = g.querySelectorAll('text');" +
    " return texts.length > 0 && texts[texts.length - 1].textContent === 'DEGRADED'; })()",
    8000, "refresh render landed while the press was held");

  // Element retention: membership unchanged -> the pressed element must
  // still be the marked one, never replaced.
  const markerSurvived = await ctx.eval(
    "(function(){ var el = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " return !!el && el.__raceMarker === 42; })()");
  if (!markerSurvived) {
    throw new Error("the pressed node element was replaced by the refresh — element retention regressed");
  }
  if (await ctx.eval("document.querySelectorAll('#cv-nodes .cv-node').length") !== 3) {
    throw new Error("membership changed unexpectedly during the race");
  }

  // REAL pointer release at the SAME position: the single press/release
  // pair completes as one click and selects gossipgrid-1.
  await ctx.page.dispatchMouse("mouseReleased", pt.x, pt.y);
  await ctx.waitFor(
    "(document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0",
    5000, "single press/release selected the node across the refresh");
});

scenario("cv.replaced_node_swallows_click_negative_control", async (ctx) => {
  // NEGATIVE CONTROL for the click-race fix (Stage 3C.2 §4): this scenario
  // reproduces the ORIGINAL defect mechanism to prove the positive
  // regression is meaningful. The node element is REPLACED between a real
  // pointer press and release — exactly what the pre-fix wholesale rebuild
  // did. The browser fires click on the nearest common ancestor of the
  // press and release targets; a replacement leaves that ancestor without a
  // node click handler, so NO selection happens. If this scenario ever
  // starts selecting, the harness pointer input stopped being real (or the
  // browser semantics changed) and the positive regression loses meaning;
  // if the positive scenario fails while this one passes, the race is back.
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "3 nodes");

  const pt = await ctx.nodeCenter("gossipgrid-1");
  await ctx.page.dispatchMouse("mousePressed", pt.x, pt.y);

  // Replace the pressed element between press and release. The point is the
  // TARGET REPLACEMENT, not listener loss: even a fully wired replacement
  // element is no longer the press target, so the click fires on the common
  // ancestor — which has no node handler.
  const replaced = await ctx.eval(
    "(function(){ var el = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " if (!el || !el.parentNode) return false;" +
    " el.parentNode.replaceChild(el.cloneNode(true), el); return true; })()");
  if (!replaced) throw new Error("could not replace the pressed node element");

  await ctx.page.dispatchMouse("mouseReleased", pt.x, pt.y);
  await sleep(250); // beyond any plausible click delivery

  const detail = await ctx.detailText();
  if (detail.indexOf("gossipgrid-1") >= 0) {
    throw new Error("negative control failed: a replaced element still selected the node — the harness " +
      "pointer input or the browser click semantics no longer reproduce the race");
  }
  if (detail.indexOf("Select a node") < 0) {
    throw new Error("negative control left an unexpected detail state: " + detail.slice(0, 160));
  }
  if (await ctx.eval("document.querySelectorAll('#cv-nodes .cv-node').length") !== 3) {
    throw new Error("the replacement changed the rendered membership");
  }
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
  await realClickSelects(ctx, "gossipgrid-2", "detail after post-drag real click");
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

// == Milestone 6B Stage 3B: topology, identity resolution, telemetry UI =====
//
// Every scenario below observes REAL browser behavior: rendered SVG geometry,
// computed styles and layout boxes, real mouse input, and the bounded public
// interfaces. None of them greps source text.
//
// Fixture assumptions are checked against the actual API contract:
//   - telemetry.Page field names come from internal/telemetry.Page
//     (gap_before_cursor, stream_restarted, has_more, next_seq, count,
//     capacity, counters.*); `omitempty` means a clean page simply omits
//     gap_before_cursor/stream_restarted, which the frontend reads as falsy.
//   - Cluster-view replicas come from internal/web cluster_view.go shapes.
//   - Event Kind values are the documented telemetry Kind wire strings.

// The established alias spelling for gossipgrid-1: exactly what the server
// reports in ClusterView.identity_aliases, built from the real chart-derived
// peer certificate identity suffix (peertls.ExpectedPeerDNSIdentity).
const S3B_ALIAS = "gossipgrid-1." + CV_IDENTITY_SUFFIX;

// Identities that are NOT evidence of gossipgrid-1 and must never resolve to
// it. The first two are the exact cases the architect reproduced against the
// previous prefix-matching implementation: a unique dot-boundary PREFIX is not
// identity equivalence.
const S3B_UNRELATED_NAMESPACE = "gossipgrid-1.other-namespace.svc.cluster.local";
const S3B_ARBITRARY_SUFFIX = "gossipgrid-1.unrelated.example";

// s3bWaitNodes waits for an exact rendered node count. The budget is the
// load-tolerant 15s used by the Stage 3A scenarios: under `make qa` this
// suite runs concurrently with the multi-minute cmd/gossipgrid suite.
const s3bWaitNodes = (ctx, n) => ctx.waitFor(
  "document.querySelectorAll('#cv-nodes .cv-node').length === " + n, 15000, n + " topology nodes");

// s3bWaitAgg waits until the cluster-view summary reports a specific
// aggregation timestamp — the deterministic "this snapshot was rendered"
// signal for a refresh that keeps the same node count.
const s3bWaitAgg = (ctx, at) => ctx.waitFor(
  "(document.getElementById('cv-aggregated-at').textContent || '').indexOf(" + JSON.stringify(at) + ") >= 0",
  15000, "cluster view snapshot " + at);

// s3bRingOwner returns the identity the observer ring currently marks.
const s3bRingOwner = (ctx) => ctx.eval(
  "(function(){ var r = document.querySelector('#cv-observer-marks .cv-observer-ring');" +
  " return r ? r.getAttribute('data-identity') : null; })()");

// s3bSamePositions compares two identity -> [x, y] maps exactly.
function s3bSamePositions(a, b) {
  const ka = Object.keys(a), kb = Object.keys(b);
  if (ka.length !== kb.length) return false;
  return ka.every((k) => b[k] &&
    Math.abs(a[k][0] - b[k][0]) <= 0.01 && Math.abs(a[k][1] - b[k][1]) <= 0.01);
}

scenario("topo.node_coordinates_do_not_depend_on_observer", async (ctx) => {
  // The observer must NOT take part in the ordering: a different replica
  // serving the page moves the ring and nothing else.
  const base = [localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")];
  await ctx.ctl({ cluster: cvFixture(base) });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  const posA = await ctx.nodePositions();
  const apiA = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.nodes())"));
  if (await s3bRingOwner(ctx) !== "gossipgrid-0") {
    throw new Error("initial ring owner wrong: " + JSON.stringify(await s3bRingOwner(ctx)));
  }

  // Identical membership AND identical response order; only the observing
  // replica changes (gossipgrid-2 now serves this page).
  const swapped = base.map((r) => r.identity === "gossipgrid-2"
    ? Object.assign({}, r, { is_local: true, discovery_state: "local" })
    : Object.assign({}, r, { is_local: false, discovery_state: "discovered" }));
  await ctx.ctl({
    cluster: cvFixture(swapped, { observer_id: "gossipgrid-2", observer_node_id: "gossipgrid-2" }),
  });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor(
    "(function(){ var r = document.querySelector('#cv-observer-marks .cv-observer-ring');" +
    " return !!r && r.getAttribute('data-identity') === 'gossipgrid-2'; })()",
    15000, "ring following the new observer");

  const posB = await ctx.nodePositions();
  const apiB = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.nodes())"));
  if (!s3bSamePositions(posA, posB)) {
    throw new Error("changing the observer repositioned nodes: " +
      JSON.stringify(posA) + " -> " + JSON.stringify(posB));
  }
  for (let i = 0; i < apiA.length; i++) {
    const a = apiA[i], b = apiB.find((n) => n.identity === a.identity);
    if (!b) throw new Error("node " + a.identity + " disappeared when the observer changed");
    if (Math.abs(a.x - b.x) > 0.01 || Math.abs(a.y - b.y) > 0.01) {
      throw new Error("exported coordinate for " + a.identity + " moved: " +
        JSON.stringify([a.x, a.y]) + " -> " + JSON.stringify([b.x, b.y]));
    }
  }
  if (await ctx.nodeCount() !== 3) throw new Error("observer change altered the node count");

  // The observer is identified by the server's flag, never by position: it is
  // the LAST identity-sorted node here, and the interface still reports it.
  const observer = await ctx.eval("window.GossipGridTopology.observer()");
  if (observer !== "gossipgrid-2") throw new Error("GossipGridTopology.observer() = " + JSON.stringify(observer));
  if (apiB[0].isObserver) throw new Error("the first rendered node must not be assumed to be the observer");
  const obsNode = apiB.find((n) => n.isObserver);
  if (!obsNode || obsNode.identity !== "gossipgrid-2") {
    throw new Error("isObserver flag wrong: " + JSON.stringify(apiB.map((n) => [n.identity, n.isObserver])));
  }
  const op = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.observerPosition())"));
  if (Math.abs(op.x - posB["gossipgrid-2"][0]) > 0.01 || Math.abs(op.y - posB["gossipgrid-2"][1]) > 0.01) {
    throw new Error("observerPosition() disagrees with the rendered node: " + JSON.stringify(op));
  }

  // The ring marks the viewpoint WITHOUT obscuring the node's own state.
  const observerState = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"]');" +
    " var texts = g.querySelectorAll('text');" +
    " return {state: g.getAttribute('data-state'), label: texts[texts.length - 1].textContent," +
    "  pressed: g.getAttribute('aria-pressed'), aria: g.getAttribute('aria-label')}; })()");
  if (observerState.state !== "ready") throw new Error("observer node lost its own state: " + JSON.stringify(observerState));
  if (observerState.label !== "READY") {
    throw new Error("observer node state label replaced by an observer caption: " + JSON.stringify(observerState.label));
  }
  if (observerState.aria.indexOf("observer serving this page") < 0) {
    throw new Error("observer not announced accessibly: " + JSON.stringify(observerState.aria));
  }
  // Observation edges now radiate from the NEW observer.
  const edges = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.edges())"));
  if (edges.length !== 2 || edges.some((e) => e.from !== "gossipgrid-2")) {
    throw new Error("edges did not follow the observer: " + JSON.stringify(edges));
  }
});

scenario("topo.node_coordinates_do_not_depend_on_response_order", async (ctx) => {
  // The same membership delivered in three different observation-completion
  // orders must produce byte-identical coordinates — in the SVG and through
  // the exported interface (one model, one source of truth).
  const set = [localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")];
  const orders = [set, [set[2], set[0], set[1]], [set[1], set[2], set[0]]];
  const stamps = ["2026-12-04T13:01:00Z", "2026-12-04T13:02:00Z", "2026-12-04T13:03:00Z"];
  let reference = null;
  for (let i = 0; i < orders.length; i++) {
    await ctx.ctl({ cluster: cvFixture(orders[i], { aggregated_at: stamps[i] }) });
    if (i === 0) {
      await ctx.goto("/");
      await s3bWaitNodes(ctx, 3);
    } else {
      await ctx.eval("document.getElementById('cv-refresh').click()");
      await s3bWaitAgg(ctx, stamps[i]);
    }
    const dom = await ctx.nodePositions();
    const api = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.nodes())"));
    if (reference === null) {
      reference = { dom, api };
    } else {
      if (!s3bSamePositions(reference.dom, dom)) {
        throw new Error("response order " + i + " moved nodes: " +
          JSON.stringify(reference.dom) + " -> " + JSON.stringify(dom));
      }
      for (let k = 0; k < api.length; k++) {
        const r = reference.api.find((n) => n.identity === api[k].identity);
        if (!r || Math.abs(r.x - api[k].x) > 0.01 || Math.abs(r.y - api[k].y) > 0.01) {
          throw new Error("exported coordinate for " + api[k].identity + " changed with response order " + i);
        }
      }
    }
    // The exported coordinates are exactly what the renderer drew.
    for (const n of api) {
      const drawn = dom[n.identity];
      if (!drawn || Math.abs(drawn[0] - n.x) > 0.01 || Math.abs(drawn[1] - n.y) > 0.01) {
        throw new Error("node " + n.identity + ": exported coordinate disagrees with the SVG");
      }
    }
  }
  // positionOf is canonical (trim + case-insensitive) and never invents a
  // position for a non-member.
  const p1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));
  const p1b = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('  GOSSIPGRID-1  '))"));
  if (Math.abs(p1.x - p1b.x) > 0.01 || Math.abs(p1.y - p1b.y) > 0.01) {
    throw new Error("positionOf is not canonical: " + JSON.stringify(p1) + " vs " + JSON.stringify(p1b));
  }
  const missing = await ctx.eval("window.GossipGridTopology.positionOf('gossipgrid-99')");
  if (missing !== null) throw new Error("positionOf invented a position: " + JSON.stringify(missing));
});

scenario("topo.observation_edges_and_observer_marking_are_accurate", async (ctx) => {
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(),
      remoteReplica("gossipgrid-1"),
      remoteReplica("gossipgrid-2", {
        observation_outcome: "unreachable", lifecycle_state: "", ready: null,
        metadata_present: false, cluster_id: "", epoch_id: "", generation: 0,
        version: "", observed_at: "",
      }),
    ], {
      ready_count: 2, unreachable_count: 1, partial_aggregation: true, epoch_consistency: "unknown",
    }),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);

  // Edges express ONLY successfully observed relationships from the
  // observer's perspective. The unreachable peer gets none.
  const domEdges = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#cv-edges line'), function(l){" +
    " return {from: l.getAttribute('data-from'), to: l.getAttribute('data-to')," +
    "  x1: +l.getAttribute('x1'), y1: +l.getAttribute('y1')," +
    "  x2: +l.getAttribute('x2'), y2: +l.getAttribute('y2')}; }))"));
  if (domEdges.length !== 1 || domEdges[0].from !== "gossipgrid-0" || domEdges[0].to !== "gossipgrid-1") {
    throw new Error("wrong observation edges: " + JSON.stringify(domEdges));
  }
  const apiEdges = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.edges())"));
  if (apiEdges.length !== 1 || apiEdges[0].to !== "gossipgrid-1") {
    throw new Error("exported edges disagree with the rendered edges: " + JSON.stringify(apiEdges));
  }
  // Endpoints are the real node centers, not an implied geometry.
  const p0 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-0'))"));
  const p1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));
  if (Math.abs(domEdges[0].x1 - p0.x) > 0.01 || Math.abs(domEdges[0].y1 - p0.y) > 0.01 ||
      Math.abs(domEdges[0].x2 - p1.x) > 0.01 || Math.abs(domEdges[0].y2 - p1.y) > 0.01) {
    throw new Error("edge endpoints do not match the node centers: " + JSON.stringify(domEdges[0]));
  }

  // The observer ring: exactly one, on the observing replica, concentric and
  // LARGER than the node so it surrounds rather than replaces it.
  const ring = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var rs = document.querySelectorAll('#cv-observer-marks .cv-observer-ring');" +
    " if (rs.length !== 1) return {count: rs.length};" +
    " var r = rs[0]; var c = document.querySelector('#cv-nodes [data-identity=\"' + r.getAttribute('data-identity') + '\"] circle');" +
    " return {count: 1, id: r.getAttribute('data-identity'), cx: +r.getAttribute('cx')," +
    "  cy: +r.getAttribute('cy'), r: +r.getAttribute('r'), nodeR: +c.getAttribute('r')," +
    "  pointerEvents: getComputedStyle(document.getElementById('cv-observer-marks')).pointerEvents}; })())"));
  if (ring.count !== 1) throw new Error("expected exactly one observer ring, got " + ring.count);
  if (ring.id !== "gossipgrid-0") throw new Error("ring on the wrong replica: " + ring.id);
  if (Math.abs(ring.cx - p0.x) > 0.01 || Math.abs(ring.cy - p0.y) > 0.01) {
    throw new Error("ring is not concentric with the observer node");
  }
  if (!(ring.r > ring.nodeR)) {
    throw new Error("observer ring does not surround the node: " + JSON.stringify(ring));
  }
  if (ring.pointerEvents !== "none") {
    throw new Error("the observer ring must never be a hit target: " + ring.pointerEvents);
  }

  // Layer order: edges, then the Stage 3C propagation layers, then the
  // observer marks, then nodes — every decoration paints UNDER the nodes and
  // stays visually subordinate; nodes paint last. The propagation mark and
  // dot layers sit ABOVE the observation edges (visually distinct from them)
  // but BELOW the observer marker and nodes (readiness and observer
  // indicators are never obscured by the animation).
  const layerOrder = await ctx.eval(
    "Array.prototype.map.call(document.getElementById('cv-topology').childNodes, function(n){" +
    " return n.id || null; }).filter(Boolean).join(',')");
  if (layerOrder !== "cv-edges,cv-propagation,cv-prop-dots,cv-observer-marks,cv-nodes") {
    throw new Error("SVG layer order wrong (nodes must paint last): " + layerOrder);
  }
  const weights = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var l = document.querySelector('#cv-edges line');" +
    " var c = document.querySelector('#cv-nodes circle');" +
    " return {edge: parseFloat(getComputedStyle(l).strokeWidth)," +
    "  edgeOpacity: parseFloat(getComputedStyle(l).opacity)," +
    "  node: parseFloat(c.getAttribute('stroke-width'))," +
    "  nodeOpacity: parseFloat(getComputedStyle(c).opacity) || 1}; })())"));
  if (!(weights.edge < weights.node)) {
    throw new Error("edges are not thinner than nodes: " + JSON.stringify(weights));
  }
  if (!(weights.edgeOpacity < 1)) {
    throw new Error("edges are not visually subordinate (opacity " + weights.edgeOpacity + ")");
  }

  // The observer's own state is never obscured by the ring, and the legend
  // names it as the viewpoint — never as a leader.
  const obsState = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-0\"]');" +
    " var texts = g.querySelectorAll('text');" +
    " return {state: g.getAttribute('data-state'), label: texts[texts.length - 1].textContent," +
    "  stroke: g.querySelector('circle').getAttribute('stroke')}; })()");
  if (obsState.state !== "ready" || obsState.label !== "READY") {
    throw new Error("observer state obscured: " + JSON.stringify(obsState));
  }
  if (obsState.stroke !== "#16a34a") {
    throw new Error("the ring must not repaint the observer's state color: " + obsState.stroke);
  }
  const unreachableLabel = await ctx.eval(
    "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-2\"]');" +
    " var texts = g.querySelectorAll('text'); return texts[texts.length - 1].textContent; })()");
  if (unreachableLabel !== "UNREACHABLE") throw new Error("unreachable label wrong: " + unreachableLabel);
  const legend = await ctx.eval("document.getElementById('cv-legend').textContent");
  if (legend.indexOf("serves this page") < 0) throw new Error("legend does not explain the ring: " + legend.slice(0, 200));
  if (/leader/i.test(legend)) throw new Error("legend must never imply leadership: " + legend.slice(0, 200));
});

scenario("topo.membership_change_preserves_selection_and_viewport", async (ctx) => {
  await ctx.ctl({ cluster: healthy3() });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  const pos3 = await ctx.nodePositions();
  const vbFit = await ctx.viewBox();

  await realClickSelects(ctx, "gossipgrid-1", "selection via real mouse input",
    "(document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]') || {getAttribute: function(){return null;}}).getAttribute('aria-pressed') === 'true'");
  if ((await ctx.detailText()).indexOf("gossipgrid-1") < 0) {
    throw new Error("detail panel does not show the selected replica");
  }

  // Zoom in, then perform an ORDINARY refresh (same membership): the user's
  // viewport, selection and keyboard focus all survive.
  await ctx.eval("document.getElementById('cv-zoom-in').click()");
  const vbZoom = await ctx.viewBox();
  if (vbZoom.join(",") === vbFit.join(",")) throw new Error("zoom-in did not change the viewBox");

  const at1 = "2026-12-04T13:11:00Z";
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2")], { aggregated_at: at1 }) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await s3bWaitAgg(ctx, at1);
  const vbAfterRefresh = await ctx.viewBox();
  if (vbAfterRefresh.join(",") !== vbZoom.join(",")) {
    throw new Error("an ordinary refresh reset the user's viewport: " +
      JSON.stringify(vbZoom) + " -> " + JSON.stringify(vbAfterRefresh));
  }
  if (!s3bSamePositions(pos3, await ctx.nodePositions())) {
    throw new Error("an ordinary refresh moved nodes: " + JSON.stringify(pos3) + " -> " + JSON.stringify(await ctx.nodePositions()));
  }
  const preserved = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " return {pressed: g.getAttribute('aria-pressed')," +
    "  focused: (document.activeElement.getAttribute && document.activeElement.getAttribute('data-identity')) || ''}; })())"));
  if (preserved.pressed !== "true") throw new Error("selection lost across an ordinary refresh");
  if (preserved.focused !== "gossipgrid-1") {
    throw new Error("keyboard focus not restored across refresh: " + JSON.stringify(preserved.focused));
  }

  // A membership change re-fits to the new content and keeps the selection.
  const at2 = "2026-12-04T13:12:00Z";
  await ctx.ctl({
    cluster: cvFixture([
      localReplica(), remoteReplica("gossipgrid-1"), remoteReplica("gossipgrid-2"),
      remoteReplica("gossipgrid-3"), remoteReplica("gossipgrid-4"),
    ], { aggregated_at: at2 }),
  });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await s3bWaitAgg(ctx, at2);
  await s3bWaitNodes(ctx, 5);
  const grown = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var g = document.querySelector('#cv-nodes [data-identity=\"gossipgrid-1\"]');" +
    " return {pressed: g.getAttribute('aria-pressed')," +
    "  detail: (document.getElementById('cv-detail').textContent || '').indexOf('gossipgrid-1') >= 0}; })())"));
  if (grown.pressed !== "true" || !grown.detail) {
    throw new Error("selection not preserved across a membership change: " + JSON.stringify(grown));
  }
  const vb5 = await ctx.viewBox();
  if (vb5.join(",") === vbZoom.join(",")) {
    throw new Error("membership-size change should re-fit the view to the new content");
  }
  const inside = await ctx.eval(
    "(function(){ var vb = document.getElementById('cv-topology').getAttribute('viewBox').split(/\\s+/).map(Number);" +
    " return Array.prototype.every.call(document.querySelectorAll('#cv-nodes circle'), function(c){" +
    "  var x = +c.getAttribute('cx'), y = +c.getAttribute('cy'), r = +c.getAttribute('r');" +
    "  return x - r >= vb[0] - 1 && x + r <= vb[0] + vb[2] + 1 &&" +
    "         y - r >= vb[1] - 1 && y + r <= vb[1] + vb[3] + 1; }); })()");
  if (!inside) throw new Error("nodes overflow the re-fitted viewBox");

  // Removing the selected replica clears the selection safely — it never
  // leaves a phantom selection or throws.
  const at3 = "2026-12-04T13:13:00Z";
  await ctx.ctl({
    cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")], { aggregated_at: at3 }),
  });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await s3bWaitAgg(ctx, at3);
  await s3bWaitNodes(ctx, 2);
  const pressedAny = await ctx.eval(
    "Array.prototype.some.call(document.querySelectorAll('#cv-nodes .cv-node'), function(g){" +
    " return g.getAttribute('aria-pressed') === 'true'; })");
  if (pressedAny) throw new Error("a removed replica is still marked selected");
  if ((await ctx.detailText()).indexOf("Select a node") < 0) {
    throw new Error("detail did not return to the empty state after removal: " + (await ctx.detailText()).slice(0, 160));
  }
});

scenario("ident.exact_membership_and_established_alias_resolve", async (ctx) => {
  // The ONLY two things that may resolve an identity are (1) an exact
  // membership identity and (2) an alias the server explicitly established in
  // ClusterView.identity_aliases. The alias fixture spelling is the real
  // chart-derived certificate identity for gossipgrid-1, not an invention.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_ALIAS, counts: { inserted: 1 } }),
        telEvent({ seq: 2, kind: "gossip_inbound", outcome: "inserted", peer: "gossipgrid-2" }),
      ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 15000, "telemetry rows");
  // The first telemetry response can be processed before the cluster view
  // supplies the membership vocabulary. Drive one more collection round so
  // the assertions observe the settled render, never a load-order race.
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var td = document.querySelector('#tel-events .tel-detail');" +
    " return !!td && td.textContent.indexOf('" + S3B_ALIAS + " → gossipgrid-1') >= 0; })()",
    15000, "established alias resolution rendered");

  // Rows are rendered newest-first, so locate the alias row by content rather
  // than assuming a position.
  const aliasRow = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var trs = document.querySelectorAll('#tel-events tr');" +
    " for (var i = 0; i < trs.length; i++) {" +
    "  var tds = trs[i].querySelectorAll('td'); var td = tds[tds.length - 1];" +
    "  if (td.textContent.indexOf('" + S3B_ALIAS + "') >= 0) {" +
    "   return {text: td.textContent, title: td.getAttribute('title') || ''}; } }" +
    " return null; })())"));
  if (!aliasRow) throw new Error("the recorded alias was not rendered at all");
  const detail = aliasRow.text;
  if (detail.indexOf(S3B_ALIAS + " → gossipgrid-1") < 0) {
    throw new Error("established alias not resolved for display: " + JSON.stringify(detail));
  }
  if (detail.indexOf(S3B_ALIAS) > detail.indexOf("gossipgrid-1")) {
    throw new Error("the recorded spelling must be shown first: " + JSON.stringify(detail));
  }
  // The explanation must state the evidence and must NOT claim an inference.
  if (aliasRow.title.indexOf("explicitly established") < 0) {
    throw new Error("resolution does not name the established evidence: " + JSON.stringify(aliasRow.title));
  }
  if (aliasRow.title.indexOf("NOT evidence") < 0) {
    throw new Error("resolution must distinguish correspondence from an observation: " +
      JSON.stringify(aliasRow.title));
  }

  // An exact membership identity is rendered verbatim, with no arrow.
  const exactRow = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var trs = document.querySelectorAll('#tel-events tr');" +
    " for (var i = 0; i < trs.length; i++) {" +
    "  var tds = trs[i].querySelectorAll('td'); var td = tds[tds.length - 1];" +
    "  if (td.textContent.indexOf('peer gossipgrid-2') >= 0) return td.textContent; }" +
    " return null; })())"));
  if (exactRow === null) throw new Error("the exact peer was not rendered at all");
  if (exactRow.indexOf("→") >= 0) {
    throw new Error("an exact identity must render verbatim: " + JSON.stringify(exactRow));
  }

  // The resolver contract, observed through the public interface.
  const r = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(S3B_ALIAS) + "))"));
  if (r.status !== "dns_alias" || r.canonical !== "gossipgrid-1") {
    throw new Error("wrong resolution: " + JSON.stringify(r));
  }
  if (r.input !== S3B_ALIAS) throw new Error("the resolver must not rewrite the recorded value: " + JSON.stringify(r));
  const exact = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('gossipgrid-2'))"));
  if (exact.status !== "exact" || exact.canonical !== "gossipgrid-2") {
    throw new Error("exact resolution wrong: " + JSON.stringify(exact));
  }
  // Canonical membership comparison is case-insensitive.
  const upper = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('  GOSSIPGRID-2  '))"));
  if (upper.status !== "exact" || upper.canonical !== "gossipgrid-2") {
    throw new Error("canonical membership lookup wrong: " + JSON.stringify(upper));
  }
  const empty = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('   '))"));
  if (empty.status !== "empty") throw new Error("blank identity wrong: " + JSON.stringify(empty));

  // Recorded events are preserved verbatim, and no topology node is invented
  // from an event identity: an alias is NOT a rendered member.
  const history = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.history())"));
  if (!history.some((h) => h.event.peer === S3B_ALIAS)) {
    throw new Error("the recorded peer identity was rewritten: " + JSON.stringify(history.map((h) => h.event.peer)));
  }
  if (await ctx.nodeCount() !== 3) throw new Error("an event identity invented a topology node");
  const invented = await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(S3B_ALIAS) + ")");
  if (invented !== null) throw new Error("positionOf invented a position for an alias");
  // The member itself does have a real coordinate.
  if (await ctx.eval("window.GossipGridTopology.positionOf('gossipgrid-1')") === null) {
    throw new Error("positionOf lost the coordinate of a real member");
  }
});

scenario("ident.unrelated_namespace_and_arbitrary_suffix_are_unresolved", async (ctx) => {
  // The exact identities the architect reproduced against the previous
  // implementation. A unique dot-boundary PREFIX is NOT evidence of identity
  // equivalence: when membership holds short Pod identities, matching on it is
  // the prohibited first-label matching under another name. Neither of these
  // may resolve to gossipgrid-1.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_UNRELATED_NAMESPACE }),
        telEvent({ seq: 2, kind: "gossip_inbound", outcome: "inserted", peer: S3B_ARBITRARY_SUFFIX }),
        telEvent({ seq: 3, kind: "bootstrap", outcome: "inserted", peer: "gossipgrid-9.prod.svc.cluster.local" }),
        telEvent({ seq: 4, kind: "lifecycle", outcome: "stored", peer: "gossipgrid-1" }),
      ], { first_seq: 1, last_seq: 4, count: 4 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var td = document.querySelector('#tel-events .tel-detail');" +
    " return !!td && td.textContent.indexOf('(unresolved)') >= 0; })()",
    15000, "unresolved identity rendered");

  for (const [identity, want] of [
    [S3B_UNRELATED_NAMESPACE, "an identical Pod name in an unrelated namespace"],
    [S3B_ARBITRARY_SUFFIX, "an identical Pod name under an arbitrary DNS suffix"],
    ["gossipgrid-9.prod.svc.cluster.local", "a shared first label with no established alias"],
  ]) {
    const r = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(identity) + "))"));
    if (r.status !== "unresolved") {
      throw new Error(want + " must not resolve: " + JSON.stringify(r));
    }
    if (r.canonical !== "") {
      throw new Error(want + " must not name a canonical member: " + JSON.stringify(r));
    }
    if (r.candidates && r.candidates.length) {
      throw new Error(want + " must not report candidates it never matched: " + JSON.stringify(r));
    }
    if (await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(identity) + ")") !== null) {
      throw new Error(want + " became a topology node");
    }
  }

  // The rendered rows keep the recorded spelling and say why.
  const rows = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#tel-events tr'), function(tr){" +
    " var tds = tr.querySelectorAll('td'); return tds[tds.length - 1].textContent; }))"));
  for (const identity of [S3B_UNRELATED_NAMESPACE, S3B_ARBITRARY_SUFFIX, "gossipgrid-9.prod.svc.cluster.local"]) {
    if (!rows.some((t) => t.indexOf(identity + " (unresolved)") >= 0)) {
      throw new Error(identity + " must be marked unresolved: " + JSON.stringify(rows));
    }
    // No arrow anywhere for these: nothing was merged.
    if (rows.some((t) => t.indexOf(identity + " →") >= 0)) {
      throw new Error(identity + " was merged into a member: " + JSON.stringify(rows));
    }
  }
  const unresolvedTitle = await ctx.eval(
    "(function(){ var trs = document.querySelectorAll('#tel-events tr');" +
    " for (var i = 0; i < trs.length; i++) {" +
    "  var tds = trs[i].querySelectorAll('td'); var t = tds[tds.length - 1].textContent;" +
    "  if (t.indexOf('" + S3B_UNRELATED_NAMESPACE + "') >= 0) return tds[tds.length - 1].getAttribute('title') || ''; }" +
    " return ''; })()");
  if (unresolvedTitle.indexOf("never merged into a peer") < 0) {
    throw new Error("unresolved identity must explain it is never merged: " + JSON.stringify(unresolvedTitle));
  }
  if (unresolvedTitle.indexOf("shared prefix or suffix") < 0) {
    throw new Error("unresolved identity must explain that no prefix/suffix matching is used: " +
      JSON.stringify(unresolvedTitle));
  }

  // A real membership identity in the same table still resolves exactly.
  const stillExact = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('gossipgrid-1'))"));
  if (stillExact.status !== "exact") throw new Error("exact resolution regressed: " + JSON.stringify(stillExact));

  // Recorded values are preserved and membership is not invented.
  const history = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.history())"));
  for (const peer of [S3B_UNRELATED_NAMESPACE, S3B_ARBITRARY_SUFFIX, "gossipgrid-9.prod.svc.cluster.local", "gossipgrid-1"]) {
    if (!history.some((h) => h.event.peer === peer)) {
      throw new Error("recorded peer " + peer + " was altered: " + JSON.stringify(history.map((h) => h.event.peer)));
    }
  }
  const identities = await ctx.eval(
    "JSON.stringify(window.GossipGridTopology.nodes().map(function(n){ return n.identity; }))");
  if (identities !== JSON.stringify(["gossipgrid-0", "gossipgrid-1", "gossipgrid-2"])) {
    throw new Error("topology membership was invented from event identities: " + identities);
  }
});

scenario("ident.missing_ambiguous_and_inherited_identities_are_not_guessed", async (ctx) => {
  // Phase 1 — no membership has EVER been observed: nothing may be resolved,
  // and no alias may be claimed.
  await ctx.ctl({
    cluster: "error:500",
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_ALIAS }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  const noBasis = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(S3B_ALIAS) + "))"));
  if (noBasis.status !== "no_basis" || noBasis.canonical !== "") {
    throw new Error("resolution without a membership basis must claim nothing: " + JSON.stringify(noBasis));
  }
  const verbatim = await ctx.eval("document.querySelector('#tel-events .tel-detail').textContent");
  if (verbatim.indexOf(S3B_ALIAS) < 0) throw new Error("recorded identity not shown: " + JSON.stringify(verbatim));
  if (verbatim.indexOf("→") >= 0) {
    throw new Error("an alias was claimed without any membership basis: " + JSON.stringify(verbatim));
  }
  if (verbatim.indexOf("unresolved") >= 0) {
    throw new Error("an identity must not be called unresolved before any basis exists: " + JSON.stringify(verbatim));
  }
  if (await ctx.nodeCount() !== 0) throw new Error("topology nodes rendered without membership");
  if (await ctx.eval("window.GossipGridTopology.positionOf('gossipgrid-1')") !== null) {
    throw new Error("positionOf invented a position without membership");
  }

  // Phase 2 — MEMBERSHIP EXISTS but the server established NO alias for it.
  // The correct full DNS spelling is then UNRESOLVED: the browser must not
  // reconstruct an alias the server never claimed.
  await ctx.ctl({
    cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1")], { identity_aliases: [] }),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_ALIAS }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 2);
  const missingAlias = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(S3B_ALIAS) + "))"));
  if (missingAlias.status !== "unresolved" || missingAlias.canonical !== "") {
    throw new Error("missing alias information must resolve to unresolved, never be reconstructed: " +
      JSON.stringify(missingAlias));
  }
  // The membership identity itself still resolves exactly.
  const memberStillExact = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('gossipgrid-1'))"));
  if (memberStillExact.status !== "exact") {
    throw new Error("exact membership resolution regressed: " + JSON.stringify(memberStillExact));
  }

  // Phase 3 — AMBIGUOUS alias information: the server reports the SAME alias
  // for two members. The ambiguity is reported with every claimant and never
  // resolved by picking one.
  const ambiguousAlias = "gossipgrid-1." + CV_IDENTITY_SUFFIX;
  await ctx.ctl({
    cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1")], {
      identity_aliases: [
        { identity: "gossipgrid-0", aliases: [ambiguousAlias] },
        { identity: "gossipgrid-1", aliases: [ambiguousAlias] },
      ],
    }),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: ambiguousAlias }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 2);
  const amb = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(ambiguousAlias) + "))"));
  if (amb.status !== "ambiguous" || amb.canonical !== "") {
    throw new Error("ambiguous alias information must not be resolved: " + JSON.stringify(amb));
  }
  if (JSON.stringify(amb.candidates) !== JSON.stringify(["gossipgrid-0", "gossipgrid-1"])) {
    throw new Error("ambiguous claimants wrong: " + JSON.stringify(amb.candidates));
  }
  // Neither claimant's coordinate may be returned for an ambiguous identity.
  if (await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(ambiguousAlias) + ")") !== null) {
    throw new Error("an ambiguous identity returned a misleading position");
  }
  // But each claimant still has its own real coordinate.
  for (const claimant of ["gossipgrid-0", "gossipgrid-1"]) {
    if (await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(claimant) + ")") === null) {
      throw new Error("claimant " + claimant + " lost its own coordinate");
    }
  }
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var td = document.querySelector('#tel-events .tel-detail');" +
    " return !!td && td.textContent.indexOf('(ambiguous:') >= 0; })()",
    15000, "ambiguous alias rendered");
  const ambRow = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var trs = document.querySelectorAll('#tel-events tr');" +
    " for (var i = 0; i < trs.length; i++) {" +
    "  var tds = trs[i].querySelectorAll('td'); var td = tds[tds.length - 1];" +
    "  if (td.textContent.indexOf('" + ambiguousAlias + "') >= 0) {" +
    "   return {text: td.textContent, title: td.getAttribute('title') || ''}; } }" +
    " return null; })())"));
  if (!ambRow) throw new Error("the ambiguous identity was not rendered at all");
  if (ambRow.text.indexOf("(ambiguous: gossipgrid-0, gossipgrid-1)") < 0) {
    throw new Error("every claimant must be reported: " + JSON.stringify(ambRow.text));
  }
  if (ambRow.title.indexOf("never resolved by guessing") < 0) {
    throw new Error("the ambiguity must be explained: " + JSON.stringify(ambRow.title));
  }

  // Phase 4 — INHERITED Object.prototype keys. With no corresponding member,
  // these are ordinary unresolved strings; they must never read as exact
  // membership identities through prototype inheritance.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: "constructor" }),
        telEvent({ seq: 2, kind: "gossip_inbound", outcome: "inserted", peer: "__proto__" }),
        telEvent({ seq: 3, kind: "bootstrap", outcome: "inserted", peer: "toString" }),
        telEvent({ seq: 4, kind: "lifecycle", outcome: "stored", peer: "hasOwnProperty" }),
      ], { first_seq: 1, last_seq: 4, count: 4 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  for (const key of ["constructor", "__proto__", "toString", "hasOwnProperty", "valueOf", "isPrototypeOf"]) {
    const r = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(key) + "))"));
    if (r.status === "exact" || r.status === "dns_alias" || r.canonical !== "") {
      throw new Error("inherited Object.prototype key \"" + key + "\" resolved as a membership identity: " +
        JSON.stringify(r));
    }
    if (r.status !== "unresolved") {
      throw new Error("inherited key \"" + key + "\" has the wrong status: " + JSON.stringify(r));
    }
    if (await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(key) + ")") !== null) {
      throw new Error("inherited key \"" + key + "\" returned a position");
    }
  }
  const protoRows = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#tel-events tr'), function(tr){" +
    " var tds = tr.querySelectorAll('td'); return tds[tds.length - 1].textContent; }))"));
  for (const key of ["constructor", "__proto__", "toString", "hasOwnProperty"]) {
    if (!protoRows.some((t) => t.indexOf(key + " (unresolved)") >= 0)) {
      throw new Error("inherited key \"" + key + "\" must render as unresolved: " + JSON.stringify(protoRows));
    }
  }
  // Membership and recorded evidence are untouched by all of the above.
  const identities = await ctx.eval(
    "JSON.stringify(window.GossipGridTopology.nodes().map(function(n){ return n.identity; }))");
  if (identities !== JSON.stringify(["gossipgrid-0", "gossipgrid-1", "gossipgrid-2"])) {
    throw new Error("topology membership was invented: " + identities);
  }
  const history = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.history())"));
  for (const key of ["constructor", "__proto__", "toString", "hasOwnProperty"]) {
    if (!history.some((h) => h.event.peer === key)) {
      throw new Error("recorded peer " + key + " was altered: " + JSON.stringify(history.map((h) => h.event.peer)));
    }
  }
});

scenario("ident.departed_membership_stops_resolving", async (ctx) => {
  // The alias vocabulary is whatever the CURRENT cluster view reports. A peer
  // that has LEFT the membership can only be unresolved: the browser must not
  // keep resolving a departed member's alias, and must not keep its recorded
  // events or invent a topology node for it.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_ALIAS }),
        telEvent({ seq: 2, kind: "gossip_inbound", outcome: "inserted", peer: "gossipgrid-2" }),
      ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 3);
  const before = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(S3B_ALIAS) + "))"));
  if (before.status !== "dns_alias" || before.canonical !== "gossipgrid-1") {
    throw new Error("the alias should resolve while the member is present: " + JSON.stringify(before));
  }

  // gossipgrid-1 departs: it is no longer a member and its alias is gone.
  await ctx.ctl({
    cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")]),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ seq: 1, kind: "antientropy", outcome: "inserted", peer: S3B_ALIAS }),
        telEvent({ seq: 2, kind: "gossip_inbound", outcome: "inserted", peer: "gossipgrid-2" }),
      ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await s3bWaitNodes(ctx, 2);
  const after = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(S3B_ALIAS) + "))"));
  if (after.status !== "unresolved" || after.canonical !== "") {
    throw new Error("a departed member's alias must become unresolved: " + JSON.stringify(after));
  }
  if (await ctx.eval("window.GossipGridTopology.positionOf(" + JSON.stringify(S3B_ALIAS) + ")") !== null) {
    throw new Error("a departed member's alias returned a position");
  }
  // The remaining member is unaffected.
  const survivor = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity('gossipgrid-2'))"));
  if (survivor.status !== "exact") throw new Error("the surviving member regressed: " + JSON.stringify(survivor));

  // The recorded history still carries the departed peer verbatim: departures
  // change what can be RESOLVED, never what was recorded.
  const history = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTelemetry.history())"));
  if (!history.some((h) => h.event.peer === S3B_ALIAS)) {
    throw new Error("a departed member's recorded event was altered: " + JSON.stringify(history.map((h) => h.event.peer)));
  }
  const identities = await ctx.eval(
    "JSON.stringify(window.GossipGridTopology.nodes().map(function(n){ return n.identity; }))");
  if (identities !== JSON.stringify(["gossipgrid-0", "gossipgrid-2"])) {
    throw new Error("the departed member is still rendered: " + identities);
  }
});

scenario("tel.category_filter_is_presentation_only", async (ctx) => {
  const kinds = ["message_local", "gossip_inbound", "gossip_inbound", "antientropy", "bootstrap", "future_kind"];
  const events = kinds.map((k, i) => telEvent({
    seq: i + 1, kind: k, outcome: "stored", message_id: "msg-" + (i + 1),
  }));
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, events, { first_seq: 1, last_seq: 6, count: 6 }),
        { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 6", 15000, "6 telemetry rows");

  // The chip vocabulary IS the documented Kind wire vocabulary — one set,
  // never a second vocabulary to drift. An undocumented kind is never
  // silently hidden: it is categorized "unknown" and gets its own chip.
  const cats = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.categories())"));
  if (cats.length !== 8 || cats.indexOf("unknown") < 0) {
    throw new Error("unexpected category vocabulary: " + JSON.stringify(cats));
  }
  const chips = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#tel-cats-chips input[data-category]'), function(i){" +
    " return {value: i.value, checked: i.checked, aria: i.getAttribute('aria-label')}; }))"));
  if (chips.length !== cats.length) {
    throw new Error("chip count " + chips.length + " != category count " + cats.length);
  }
  chips.forEach((c, i) => {
    if (c.value !== cats[i]) throw new Error("chip " + i + " = " + c.value + ", want wire category " + cats[i]);
    if (!c.checked) throw new Error("category " + c.value + " must default to VISIBLE");
    if (c.aria !== "Event category " + cats[i]) throw new Error("chip " + c.value + " lacks an accessible name: " + c.aria);
  });

  // Guard the column index: the Kind column must actually carry the recorded
  // wire strings, so the assertions below cannot pass on the wrong cell.
  const kindsBefore = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#tel-events tr'), function(tr){" +
    " return tr.querySelectorAll('td')[2].textContent; }).sort())"));
  const expectedKinds = kinds.slice().sort();
  if (JSON.stringify(kindsBefore) !== JSON.stringify(expectedKinds)) {
    throw new Error("Kind column mismatch: " + JSON.stringify(kindsBefore) + " vs " + JSON.stringify(expectedKinds));
  }

  const snapshot = () => ctx.eval(
    "JSON.stringify({stats: window.GossipGridTelemetry.stats()," +
    " cursors: window.GossipGridTelemetry.cursors()," +
    " kinds: window.GossipGridTelemetry.history().map(function(h){ return h.identity + ':' + h.event.seq + ':' + h.event.kind; })})");
  const before = JSON.parse(await snapshot());

  const toggle = (scope, cat) => ctx.eval(
    "(function(){ document.querySelector('#" + scope + " input[data-category=\"" + cat + "\"]').click(); })()");

  await toggle("tel-cats-chips", "gossip_inbound");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 4", 8000, "rows after filtering");
  const renderedKinds = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#tel-events tr'), function(tr){" +
    " return tr.querySelectorAll('td')[2].textContent; }))"));
  if (renderedKinds.indexOf("gossip_inbound") >= 0) {
    throw new Error("a disabled category still rendered: " + JSON.stringify(renderedKinds));
  }
  const after = JSON.parse(await snapshot());
  if (after.stats.historyCount !== before.stats.historyCount) {
    throw new Error("filtering changed the collected history count: " +
      before.stats.historyCount + " -> " + after.stats.historyCount);
  }
  if (JSON.stringify(after.cursors) !== JSON.stringify(before.cursors)) {
    throw new Error("filtering changed a collection cursor: " +
      JSON.stringify(before.cursors) + " -> " + JSON.stringify(after.cursors));
  }
  if (JSON.stringify(after.kinds) !== JSON.stringify(before.kinds)) {
    throw new Error("filtering changed collected events: " + JSON.stringify(after.kinds));
  }
  const count1 = await ctx.eval("document.getElementById('tel-event-count').textContent");
  if (count1.indexOf("4 shown, filtered by event category") < 0) {
    throw new Error("count line does not report the active filter: " + JSON.stringify(count1));
  }
  if (count1.indexOf("(collection and retained history unaffected)") < 0) {
    throw new Error("count line must state that collection is unaffected: " + JSON.stringify(count1));
  }
  // The disabled chip is genuinely unchecked in the rendered control.
  if (await ctx.eval("document.querySelector('#tel-cats-chips input[data-category=\"gossip_inbound\"]').checked")) {
    throw new Error("chip state did not update in the rendered control");
  }

  // Re-enabling restores every row.
  await toggle("tel-cats-chips", "gossip_inbound");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 6", 8000, "rows restored");

  // None / All.
  await ctx.eval("document.getElementById('tel-cats-none').click()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 0", 8000, "all categories off");
  if (await ctx.eval("document.getElementById('tel-empty').hidden")) throw new Error("empty state not shown");
  const emptyText = await ctx.eval("document.getElementById('tel-empty').textContent");
  if (emptyText.indexOf("No events match the current event category filter.") < 0) {
    throw new Error("empty state must name the active filter: " + JSON.stringify(emptyText));
  }
  const restored = JSON.parse(await snapshot());
  if (restored.stats.historyCount !== before.stats.historyCount) {
    throw new Error("hiding every category changed the collected history");
  }
  await ctx.eval("document.getElementById('tel-cats-all').click()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 6", 8000, "All restores rows");
  const count2 = await ctx.eval("document.getElementById('tel-event-count').textContent");
  if (count2.indexOf("filtered by") >= 0) {
    throw new Error("count line claims a filter after All: " + JSON.stringify(count2));
  }

  // The message-ID filter is preserved and composes with categories.
  await ctx.eval(
    "(function(){ var i = document.getElementById('tel-filter'); i.value = 'msg-1';" +
    " i.dispatchEvent(new Event('input', {bubbles: true})); })()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 1", 8000, "message-ID filter");
  await toggle("tel-cats-chips", "message_local");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 0", 8000, "combined filters");
  const emptyBoth = await ctx.eval("document.getElementById('tel-empty').textContent");
  if (emptyBoth.indexOf("the current message ID and event category filters") < 0) {
    throw new Error("empty state must name BOTH filters: " + JSON.stringify(emptyBoth));
  }
  const count3 = await ctx.eval("document.getElementById('tel-event-count').textContent");
  if (count3.indexOf("filtered by message ID and event category") < 0) {
    throw new Error("count line must name both filters: " + JSON.stringify(count3));
  }
  const filterKept = await ctx.eval("document.getElementById('tel-filter').value");
  if (filterKept !== "msg-1") throw new Error("the message-ID filter was lost: " + JSON.stringify(filterKept));
});

scenario("tel.issue_summary_is_compact_and_details_expand", async (ctx) => {
  // FAILURE class: a reported history gap.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [telEvent({ seq: 1 }), telEvent({ seq: 2 })],
        { first_seq: 1, last_seq: 2, count: 2, gap_before_cursor: true }),
        { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 2", 15000, "telemetry rows");
  // Switch to Telemetry tab to make the issue summary visible for measurement.
  await ctx.eval("document.getElementById('tab-btn-telemetry').click()");
  await sleep(100);
  await ctx.waitFor("!document.getElementById('tel-warning').hidden", 8000, "issue disclosure visible");

  const collapsed = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var d = document.getElementById('tel-warning');" +
    " var body = document.getElementById('tel-warning-body');" +
    " var sum = document.getElementById('tel-warning-summary');" +
    " return {tag: d.tagName, open: d.open, hidden: d.hidden, cls: d.className," +
    "  summaryText: document.getElementById('tel-warning-summary-text').textContent," +
    "  summaryDisplay: getComputedStyle(sum).display," +
    "  summaryHeight: sum.getBoundingClientRect().height," +
    "  bodyHeight: body.getBoundingClientRect().height," +
    "  bodyVisible: typeof body.checkVisibility === 'function'" +
    "    ? body.checkVisibility({contentVisibilityAuto: true, opacityProperty: true, visibilityProperty: true})" +
    "    : body.getBoundingClientRect().height > 0," +
    "  height: d.getBoundingClientRect().height}; })())"));
  if (collapsed.tag !== "DETAILS") throw new Error("the issue panel must be a native disclosure: " + collapsed.tag);
  if (collapsed.hidden || collapsed.open) throw new Error("unexpected disclosure state: " + JSON.stringify(collapsed));
  if (collapsed.summaryDisplay === "none" || !(collapsed.summaryHeight > 0)) {
    throw new Error("the summary line must be genuinely visible while collapsed: " + JSON.stringify(collapsed));
  }
  if (collapsed.summaryText.indexOf("collection failure") < 0 || collapsed.summaryText.indexOf("history gap") < 0) {
    throw new Error("a genuine failure must be named while collapsed: " + JSON.stringify(collapsed.summaryText));
  }
  // A closed <details> hides its content with content-visibility, so the
  // body can still report its intrinsic size. What matters is that it is not
  // rendered AND that the disclosure occupies only the summary line.
  if (collapsed.bodyVisible) {
    throw new Error("the detail body is rendered while collapsed: " + JSON.stringify(collapsed));
  }
  if (collapsed.height > collapsed.summaryHeight + 4) {
    throw new Error("the collapsed disclosure occupies more than its summary line: " + JSON.stringify(collapsed));
  }
  // Compactness is measured, not assumed: the former full-width orange
  // banner is replaced by a single collapsed line.
  if (!(collapsed.height > 0 && collapsed.height <= 60)) {
    throw new Error("collapsed issue summary is not compact: " + collapsed.height.toFixed(1) + "px");
  }
  if (collapsed.cls.indexOf("tel-issues-failure") < 0) {
    throw new Error("a genuine failure must carry the failure emphasis: " + collapsed.cls);
  }

  await ctx.eval("document.getElementById('tel-warning-summary').click()");
  await ctx.waitFor("document.getElementById('tel-warning').open", 5000, "disclosure expanded");
  const expanded = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var body = document.getElementById('tel-warning-body');" +
    " var d = document.getElementById('tel-warning');" +
    " return {detailsHeight: d.getBoundingClientRect().height," +
    "  summaryHeight: document.getElementById('tel-warning-summary').getBoundingClientRect().height," +
    "  bodyHeight: body.getBoundingClientRect().height," +
    "  bodyVisible: typeof body.checkVisibility === 'function'" +
    "    ? body.checkVisibility({contentVisibilityAuto: true, opacityProperty: true, visibilityProperty: true})" +
    "    : body.getBoundingClientRect().height > 0," +
    "  items: Array.prototype.map.call(body.querySelectorAll('li'), function(li){" +
    "   return {cls: li.className, tag: (li.querySelector('.tel-issue-tag') || {}).textContent," +
    "    text: li.textContent}; })}; })())"));
  if (!expanded.bodyVisible || !(expanded.bodyHeight > 0)) {
    throw new Error("the expanded body renders no visible content: " + JSON.stringify(expanded));
  }
  if (!(expanded.detailsHeight > collapsed.height + collapsed.summaryHeight)) {
    throw new Error("expanding did not add the detail body to the disclosure: " + JSON.stringify(expanded));
  }
  if (expanded.items.length !== 1) throw new Error("expected 1 issue, got " + expanded.items.length);
  if (expanded.items[0].cls.indexOf("tel-issue-failure") < 0) {
    throw new Error("issue severity class missing: " + expanded.items[0].cls);
  }
  if (expanded.items[0].tag !== "failure") throw new Error("issue tag wrong: " + expanded.items[0].tag);
  if (expanded.items[0].text.indexOf("History gap reported for gossipgrid-0") < 0) {
    throw new Error("expanded detail lost the specific evidence: " + JSON.stringify(expanded.items[0].text));
  }
  // Collapsing again genuinely removes the body from layout.
  await ctx.eval("document.getElementById('tel-warning-summary').click()");
  await ctx.waitFor("!document.getElementById('tel-warning').open", 5000, "disclosure collapsed");
  const recollapsed = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var b = document.getElementById('tel-warning-body');" +
    " return {visible: typeof b.checkVisibility === 'function'" +
    "   ? b.checkVisibility({contentVisibilityAuto: true, opacityProperty: true, visibilityProperty: true})" +
    "   : b.getBoundingClientRect().height > 0," +
    "  height: document.getElementById('tel-warning').getBoundingClientRect().height}; })())"));
  if (recollapsed.visible) throw new Error("the body is still rendered after collapsing: " + JSON.stringify(recollapsed));
  if (recollapsed.height > collapsed.summaryHeight + 4) {
    throw new Error("the disclosure still occupies the expanded body after collapsing: " + JSON.stringify(recollapsed));
  }

  // ACCOUNTING class: a fresh snapshot that intentionally omitted older
  // retained history. Routine bounded-history accounting must NOT be
  // presented with failure emphasis.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [telEvent({ seq: 1 })],
        { first_seq: 1, last_seq: 30, count: 30, has_more: true }),
        { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await ctx.waitFor("!document.getElementById('tel-warning').hidden", 15000, "accounting disclosure");
  const acct = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ return {cls: document.getElementById('tel-warning').className," +
    "  summaryText: document.getElementById('tel-warning-summary-text').textContent}; })())"));
  if (acct.cls.indexOf("tel-issues-failure") >= 0) {
    throw new Error("routine accounting must not carry failure emphasis: " + acct.cls);
  }
  if (acct.summaryText.indexOf("history accounting note") < 0) {
    throw new Error("accounting must still be summarized: " + JSON.stringify(acct.summaryText));
  }
  if (acct.summaryText.indexOf("collection failure") >= 0) {
    throw new Error("accounting must not be described as a collection failure: " + JSON.stringify(acct.summaryText));
  }
  await ctx.eval("document.getElementById('tel-warning-summary').click()");
  await ctx.waitFor("document.getElementById('tel-warning').open", 5000, "accounting expanded");
  const acctItem = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var li = document.querySelector('#tel-warning-body li');" +
    " return {cls: li.className, tag: li.querySelector('.tel-issue-tag').textContent, text: li.textContent}; })())"));
  if (acctItem.cls.indexOf("tel-issue-accounting") < 0 || acctItem.tag !== "accounting") {
    throw new Error("accounting issue misclassified: " + JSON.stringify(acctItem));
  }
  if (acctItem.text.indexOf("intentionally omitted") < 0) {
    throw new Error("the omission must be explained explicitly: " + JSON.stringify(acctItem.text));
  }

  // A clean observation shows NO warning at all.
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [telEvent({ seq: 1 })],
        { first_seq: 1, last_seq: 1, count: 1 }),
        { is_local: true, discovery_state: "local" }),
    ]),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  const clean = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ var d = document.getElementById('tel-warning');" +
    " return {hidden: d.hidden, open: d.open, text: document.getElementById('tel-warning-summary-text').textContent}; })())"));
  if (!clean.hidden) throw new Error("a clean observation must show no issue summary: " + JSON.stringify(clean));
  if (clean.open) throw new Error("the disclosure must not start expanded");
  if (clean.text !== "") throw new Error("a hidden summary must be cleared: " + JSON.stringify(clean.text));
});

scenario("tel.collection_failure_stays_visible_across_polls", async (ctx) => {
  const gapView = telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ seq: 1, kind: "gossip_inbound" }), telEvent({ seq: 2, kind: "gossip_inbound" }),
    ], { first_seq: 1, last_seq: 2, count: 2, gap_before_cursor: true }),
      { is_local: true, discovery_state: "local" }),
  ]);
  // A LATER clean page: no gap, no restart. The earlier evidence must
  // survive it — a successful continuation never erases loss evidence.
  const cleanView = telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ seq: 3, kind: "antientropy" }), telEvent({ seq: 4, kind: "antientropy" }),
    ], { first_seq: 1, last_seq: 4, count: 4 }),
      { is_local: true, discovery_state: "local" }),
  ]);

  await ctx.ctl({ cluster: healthy3(), telemetry: { mode: "script", views: [gapView, cleanView] } });
  await ctx.goto("/");
  // Take control of the polling lifecycle so every collection round below is
  // explicit rather than timer-driven.
  await ctx.eval(
    "(function(){ var a = document.getElementById('cv-auto'); a.checked = false;" +
    " a.dispatchEvent(new Event('change', {bubbles: true})); })()");
  await ctx.waitFor("!document.getElementById('tel-warning').hidden", 15000, "gap reported");
  const gapSummary = await ctx.eval("document.getElementById('tel-warning-summary-text').textContent");
  if (gapSummary.indexOf("history gap") < 0) {
    throw new Error("gap not reported: " + JSON.stringify(gapSummary));
  }

  // Drive collection rounds until the CLEAN page has been processed (its two
  // antientropy events join the bounded history).
  let sawClean = false;
  for (let i = 0; i < 8 && !sawClean; i++) {
    await ctx.eval("window.GossipGridTelemetry.reload()");
    await ctx.waitFor("!window.GossipGridTelemetry.stats().requesting", 8000, "collection round done");
    sawClean = await ctx.eval(
      "Array.prototype.some.call(document.querySelectorAll('#tel-events tr'), function(tr){" +
      " return tr.querySelectorAll('td')[2].textContent === 'antientropy'; })");
  }
  if (!sawClean) throw new Error("the clean page was never collected");

  const persistent = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ return {summary: document.getElementById('tel-warning-summary-text').textContent," +
    " cls: document.getElementById('tel-warning').className," +
    " gaps: document.getElementById('tel-gaps').textContent," +
    " gapReportedCount: window.GossipGridTelemetry.stats().gapReportedCount," +
    " historyCount: window.GossipGridTelemetry.stats().historyCount}; })())"));
  if (persistent.summary.indexOf("history gap") < 0) {
    throw new Error("a later clean page ERASED the gap evidence: " + JSON.stringify(persistent.summary));
  }
  if (persistent.cls.indexOf("tel-issues-failure") < 0) {
    throw new Error("persistent loss evidence lost its failure emphasis: " + persistent.cls);
  }
  if (persistent.gapReportedCount !== 1) {
    throw new Error("gap accounting wrong: " + JSON.stringify(persistent));
  }
  if (persistent.gaps.indexOf("Streams with reported gaps/restarts: 1") < 0) {
    throw new Error("gap summary line wrong: " + JSON.stringify(persistent.gaps));
  }
  if (persistent.historyCount !== 4) {
    throw new Error("collected history wrong after the clean page: " + persistent.historyCount);
  }

  // A genuine collection FAILURE is named in the always-visible summary.
  await ctx.ctl({ telemetry: "error:500" });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("!window.GossipGridTelemetry.stats().requesting", 8000, "failed round done");
  await ctx.waitFor(
    "(document.getElementById('tel-warning-summary-text').textContent || '').indexOf('collection error') >= 0",
    8000, "collection error named in the summary");
  const errState = JSON.parse(await ctx.eval(
    "JSON.stringify((function(){ return {summary: document.getElementById('tel-warning-summary-text').textContent," +
    " cls: document.getElementById('tel-warning').className," +
    " hidden: document.getElementById('tel-warning').hidden}; })())"));
  if (errState.hidden) throw new Error("a collection failure must never be hidden");
  if (errState.cls.indexOf("tel-issues-failure") < 0) {
    throw new Error("a collection failure must carry failure emphasis: " + errState.cls);
  }
  await ctx.eval("document.getElementById('tel-warning-summary').click()");
  await ctx.waitFor("document.getElementById('tel-warning').open", 5000, "error detail expanded");
  const errBody = await ctx.eval("document.getElementById('tel-warning-body').textContent");
  if (errBody.indexOf("500") < 0) {
    throw new Error("the expanded detail must state the actual failure: " + JSON.stringify(errBody));
  }
  if (errBody.indexOf("history gap") < 0) {
    throw new Error("the earlier gap evidence must survive a collection error: " + JSON.stringify(errBody));
  }
});

scenario("selmsg.category_filter_never_changes_retrieval", async (ctx) => {
  const msgId = SEL_MSG_A;
  const matchAt = { 3: msgId, 57: msgId, 120: msgId, 203: msgId, 260: msgId, 299: msgId };
  const views = selBuildStream(300, matchAt);
  // Vary the recorded Kind so the category filter has something to hide: the
  // matching events stay gossip_inbound, the rest alternate between two
  // other documented categories. This mutates the FIXTURE before it is
  // served, never a recorded event.
  views.forEach((v) => v.replicas.forEach((rv) => rv.telemetry.events.forEach((ev) => {
    if (!ev.message_id) ev.kind = (ev.seq % 3 === 0) ? "message_local" : "antientropy";
  })));

  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: views } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 15000, "initial snapshot");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 8000, "selmsg visible");
  await ctx.waitFor("document.querySelectorAll('#selmsg-history tr').length === 2", 8000, "2 seeded rows");
  const generalRows0 = await ctx.eval("document.querySelectorAll('#tel-events tr').length");

  // Filter the SELECTED-message panel only.
  await ctx.eval("(function(){ document.querySelector('#selmsg-cats-chips input[data-category=\"gossip_inbound\"]').click(); })()");
  await ctx.waitFor("document.querySelectorAll('#selmsg-history tr').length === 0", 8000, "panel filtered");
  const generalRows1 = await ctx.eval("document.querySelectorAll('#tel-events tr').length");
  if (generalRows1 !== generalRows0) {
    throw new Error("the selected-message filter leaked into the general panel: " +
      generalRows0 + " -> " + generalRows1);
  }
  const emptyText = await ctx.eval("document.getElementById('selmsg-empty').textContent");
  if (emptyText.indexOf("the current event category filter") < 0) {
    throw new Error("the filtered panel must name its filter: " + JSON.stringify(emptyText));
  }
  if (emptyText.indexOf("2 event(s) are still tracked") < 0) {
    throw new Error("the filtered panel must state that tracked history is unaffected: " + JSON.stringify(emptyText));
  }
  const prog = await ctx.eval("document.getElementById('selmsg-progress').textContent");
  if (prog.indexOf("display filtered by category (tracked history and retrieval unaffected)") < 0) {
    throw new Error("progress line must state the filter is display-only: " + JSON.stringify(prog));
  }
  let s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("filtering changed tracked history: " + s.historyCount);

  // Retrieve + Continue with the filter ACTIVE: the bounded session, its
  // cursors and its completeness conclusion are untouched by presentation.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 15000, "retrieval action 1 done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrievePagesDone !== 5) throw new Error("action 1 should fetch exactly 5 pages, got " + s.retrievePagesDone);
  if (!s.retrieveBudgetExhausted) throw new Error("action 1 should report the budget exhausted: " + JSON.stringify(s));
  if (s.retrieveComplete) throw new Error("action 1 must not claim completion");
  if (s.historyCount !== 6) throw new Error("filtering changed tracked history during retrieval: " + s.historyCount);
  if (await ctx.eval("document.querySelectorAll('#selmsg-history tr').length") !== 0) {
    throw new Error("retrieval silently cleared the display filter");
  }
  if (await ctx.eval("document.getElementById('selmsg-continue').hidden")) {
    throw new Error("Continue must be offered while a source is pending");
  }
  await ctx.eval("document.getElementById('selmsg-continue').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 15000, "retrieval action 2 done");
  s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrievePagesDone !== 6) throw new Error("continuation should add exactly 1 page, got " + s.retrievePagesDone);
  if (!s.retrieveComplete) throw new Error("session should be complete after continuation: " + JSON.stringify(s));
  if (s.historyCount !== 6) throw new Error("dedup or tracking broken under an active filter: " + s.historyCount);
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "complete") {
    throw new Error("source status wrong: " + JSON.stringify(s.retrieveSourceStatus));
  }
  if (await ctx.eval("document.querySelectorAll('#selmsg-history tr').length") !== 0) {
    throw new Error("the display filter was lost across retrieval");
  }

  // Restoring the category restores every tracked event.
  await ctx.eval("document.getElementById('selmsg-cats-all').click()");
  await ctx.waitFor("document.querySelectorAll('#selmsg-history tr').length === 6", 8000, "rows restored");

  // Independence, other direction: filtering the GENERAL panel must not hide
  // the selected message's events.
  await ctx.eval("(function(){ document.querySelector('#tel-cats-chips input[data-category=\"antientropy\"]').click(); })()");
  await ctx.waitFor(
    "(document.getElementById('tel-event-count').textContent || '').indexOf('filtered by event category') >= 0",
    8000, "general panel filter applied");
  if (await ctx.eval("document.querySelectorAll('#selmsg-history tr').length") !== 6) {
    throw new Error("the general filter leaked into the selected-message panel");
  }
});

// == Propagation playback (Milestone 6B Stage 3C) =============================
//
// Every scenario below observes REAL browser behavior: rendered SVG marks
// and rings, the bounded public playback interface, deterministic step()
// presentation, and real control interactions. Timing is deterministic via
// the documented GossipGridTestHooks seams (propStepMs/propAnimMs) — never
// fragile wall-clock sleeps tuned to the real 2400ms/900ms defaults. All
// fixture events are synthetic test data honouring the documented producer
// semantics: gossip_delivery events are recorded BY THE SENDING replica
// (peer = the intended authenticated destination), gossip_inbound events BY
// THE RECEIVING replica (peer = the authenticated immediate sender from the
// mTLS certificate, never the message origin field).

const PROP_MSG = "01a24d12-2127-76aa-a29c-ca3787a14001";
const PROP_MSG_B = "01a24d12-2127-76aa-a29c-ca3787a14002";
// A second canonical stream identity (32 lowercase hex digits) for the
// gossipgrid-1 recorded stream — the browser keys streams independently.
const PROP_STREAM_B = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6";
// A third canonical stream identity for the gossipgrid-2 recorded stream
// (the dense five-replica legibility fixture).
const PROP_STREAM_C = "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8";

// Propagation playback arming is a DECLARE-then-APPLY pair, forced by the fact
// that a full navigation (ctx.goto) creates a fresh window and wipes anything
// installed before it — including the window.GossipGridTestHooks timing seam.
//
// propHooks DECLARES the deterministic presentation timing a scenario wants (a
// short dwell and dot animation instead of the real 2400ms/900ms defaults). It
// only records the request on ctx; it must NOT install the seam here, because
// the scenario's upcoming goto would wipe it.
function propHooks(ctx, stepMs, animMs) {
  ctx.propArmConfig = { stepMs, animMs };
}

// propArm APPLYs a declared config, and is invoked by ctx.goto immediately
// after the fresh page loads. It (1) installs the documented timing test seam
// and (2) waits for the cluster topology baseline to render. Marks and dots
// need rendered node positions (and the identity model rebuilt from them); a
// mark or dot presented before the cluster view has rendered would draw
// nothing, so the baseline must exist before any event is delivered.
async function propArm(ctx, stepMs, animMs) {
  await ctx.eval("window.GossipGridTestHooks = " + JSON.stringify({ propStepMs: stepMs, propAnimMs: animMs }) + ";");
  await ctx.waitFor(
    "document.querySelectorAll('#cv-nodes .cv-node').length > 0",
    8000, "topology baseline rendered");
}

// propDomMarks reads the RENDERED mark layer: one record per drawn mark with
// its representation, recorded endpoints, stream/seq, authority, text label,
// ring geometry, and path geometry. Shared-edge marks render as quadratic
// arcs ('M x1 y1 Q cx cy x2 y2'); single-edge marks stay straight <line>
// elements. Both are normalized to endpoints plus a control point (the chord
// midpoint for straight marks), so lane fans stay inspectable here. This is
// what the user actually sees — never the internal record array.
async function propDomMarks(ctx) {
  return JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#cv-propagation .cv-prop-mark'), function(w){" +
    " var ring = w.querySelector('.cv-prop-ring');" +
    " var label = w.querySelector('.cv-prop-label');" +
    " var stroke = w.querySelector('line, path');" +
    " var geo = null;" +
    " if (stroke) {" +
    "  if (stroke.tagName === 'path') {" +
    "   var tok = (stroke.getAttribute('d') || '').split(' ');" +
    "   if (tok.length === 8 && tok[0] === 'M' && tok[3] === 'Q') {" +
    "    geo = {x1: +tok[1], y1: +tok[2], x2: +tok[6], y2: +tok[7], cx: +tok[3], cy: +tok[4]};" +
    "   }" +
    "  } else {" +
    "   geo = {x1: +stroke.getAttribute('x1'), y1: +stroke.getAttribute('y1')," +
    "    x2: +stroke.getAttribute('x2'), y2: +stroke.getAttribute('y2')};" +
    "  }" +
    " }" +
    " return {rep: w.getAttribute('data-prop-rep'), from: w.getAttribute('data-from')," +
    "  to: w.getAttribute('data-to'), seq: w.getAttribute('data-seq')," +
    "  auth: w.getAttribute('data-auth')," +
    "  label: label ? label.textContent : null," +
    "  ring: ring ? {cx: +ring.getAttribute('cx'), cy: +ring.getAttribute('cy')," +
    "   r: +ring.getAttribute('r'), dash: ring.getAttribute('stroke-dasharray') || ''," +
    "   width: +ring.getAttribute('stroke-width')} : null," +
    "  line: geo ? {dash: stroke.getAttribute('stroke-dasharray') || ''," +
    "   x1: geo.x1, y1: geo.y1, x2: geo.x2, y2: geo.y2," +
    "   cx: geo.cx == null ? (geo.x1 + geo.x2) / 2 : geo.cx," +
    "   cy: geo.cy == null ? (geo.y1 + geo.y2) / 2 : geo.cy} : null}; }))"));
}

// propState reads the public playback interface snapshot.
async function propState(ctx) {
  return JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.state())"));
}

// propControls reads the ACTUAL rendered transport controls — button text,
// disabled state, and accessible labels — plus the progress and current-event
// text the user reads. The control surface is asserted from what is really in
// the DOM, never from internal state, so a control that disagrees with the
// playback state it reports cannot pass.
async function propControls(ctx) {
  return JSON.parse(await ctx.eval(
    "JSON.stringify({" +
    " play: document.getElementById('prop-play').textContent," +
    " playDisabled: document.getElementById('prop-play').disabled," +
    " playAria: document.getElementById('prop-play').getAttribute('aria-label')," +
    " restartDisabled: document.getElementById('prop-restart').disabled," +
    " progress: document.getElementById('prop-progress').textContent," +
    " current: document.getElementById('prop-current').textContent" +
    " })"));
}

// propExpectControls fails unless the rendered controls agree with the
// expected playback state. `expect` is {playing, text, aria, progress,
// current}. Asserting the text AND the accessible label together is the
// point: a button whose label contradicts its own behavior is exactly the
// defect class this pins.
async function propExpectControls(ctx, what, expect) {
  const st = await propState(ctx);
  const c = await propControls(ctx);
  if (!!st.playing !== !!expect.playing) {
    throw new Error(what + ": playback state " + JSON.stringify(st.playing) + ", want " + expect.playing);
  }
  if (c.play !== expect.text) {
    throw new Error(what + ": button text " + JSON.stringify(c.play) + ", want " + JSON.stringify(expect.text));
  }
  if (c.playAria !== expect.aria) {
    throw new Error(what + ": accessible label " + JSON.stringify(c.playAria) + ", want " + JSON.stringify(expect.aria));
  }
  if (c.playDisabled !== !!expect.disabled) {
    throw new Error(what + ": button disabled " + JSON.stringify(c.playDisabled) + ", want " + expect.disabled);
  }
  if (c.restartDisabled !== !!expect.restartDisabled) {
    throw new Error(what + ": restart disabled " + JSON.stringify(c.restartDisabled) +
      ", want " + expect.restartDisabled);
  }
  for (const field of ["progress", "current"]) {
    if (expect[field] && c[field].indexOf(expect[field]) < 0) {
      throw new Error(what + ": " + field + " text " + JSON.stringify(c[field]) +
        " must contain " + JSON.stringify(expect[field]));
    }
  }
  return { st, c };
}

// propSixEventStory is the canonical recorded propagation story delivered as
// two contract-honouring replica pages: gossipgrid-0's stream carries the
// local storage, the delivery lifecycle, and the failure; gossipgrid-1's
// stream carries the reception outcomes (peer = the authenticated immediate
// sender gossipgrid-0). Timestamps fix the deterministic presentation order:
// stored(T1), attempt(T2), inserted(T3), acknowledged(T4), duplicate(T5),
// failed(T6) — per-stream sequence order is preserved on both streams.
function propStoryViews() {
  return telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", node_id: "gossipgrid-0", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", node_id: "gossipgrid-0", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 4, timestamp: "2026-12-04T12:00:04Z", node_id: "gossipgrid-0", kind: "gossip_delivery", outcome: "acknowledged", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 6, timestamp: "2026-12-04T12:00:06Z", node_id: "gossipgrid-0", kind: "gossip_delivery", outcome: "failed", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1, reason: "peer unreachable" }),
    ], { first_seq: 1, last_seq: 6, count: 6 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:05Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
  ]);
}

scenario("prop.follow_presents_recorded_events_with_correct_representations", async (ctx) => {
  // Selecting a message auto-prepares follow playback, and recorded events
  // drive the correct visual representations: every mark carries the right
  // representation, direction, ring semantics, and text label — color is
  // never the only distinction — and the panel explains observation-driven
  // playback honestly (polling delays, not a real-time trace).
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "propagation panel prepared");
  let st = await propState(ctx);
  if (!st.active || st.mode !== "follow" || !st.playing) {
    throw new Error("selection must auto-prepare follow playback: " + JSON.stringify(st));
  }
  const title = await ctx.eval("document.getElementById('prop-title').textContent");
  if (title.indexOf(PROP_MSG.substring(0, 13)) < 0) {
    throw new Error("panel title must name the selected message: " + JSON.stringify(title));
  }
  // The compact legend covers the full representation vocabulary.
  const legend = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('.prop-legend-item'), function(i){ return i.textContent; }))"));
  if (legend.length !== 8) throw new Error("legend must cover 8 representations, got " + legend.length);
  const caption = await ctx.eval("document.getElementById('prop-panel').textContent");
  if (caption.indexOf("not a real-time packet trace") < 0) {
    throw new Error("caption must explain follow is observation-driven, not a real-time trace");
  }
  if (caption.indexOf("polling interval") < 0) {
    throw new Error("caption must explain the existing polling delay honestly");
  }

  // Stage 3C.2: this scenario pins the representation of EVERY recorded
  // event (including the routine attempt/ack/duplicate), so it runs under
  // Detailed traffic — switched with a REAL click on the actual control.
  // The default Propagation view's summarization is pinned separately by
  // prop.propagation_is_the_default_view_and_detailed_traffic_is_available.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");

  // Deliver the recorded story.
  await ctx.ctl({ telemetry: propStoryViews() });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 6", 15000, "6 presentations");

  // The mark RECORDS keep the recorded identities verbatim (recorder first).
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const want = [
    ["stored", "gossipgrid-0", "", "1"],
    ["attempt", "gossipgrid-0", "gossipgrid-1", "2"],
    ["inserted", "gossipgrid-1", "gossipgrid-0", "1"],
    ["acknowledged", "gossipgrid-0", "gossipgrid-1", "4"],
    ["duplicate", "gossipgrid-1", "gossipgrid-0", "2"],
    ["failed", "gossipgrid-0", "gossipgrid-2", "6"],
  ];
  if (marks.length !== want.length) {
    throw new Error("expected " + want.length + " marks, got " + marks.length + ": " + JSON.stringify(marks));
  }
  for (let i = 0; i < want.length; i++) {
    const m = marks[i];
    const w = want[i];
    if (m.rep !== w[0] || m.from !== w[1] || m.to !== w[2] || String(m.seq) !== w[3]) {
      throw new Error("mark " + i + " wrong: " + JSON.stringify(m) + " want " + JSON.stringify(w));
    }
  }

  // The RENDERED layer: directions, dash patterns, rings, and labels.
  const p0 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-0'))"));
  const p1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));
  const p2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-2'))"));
  const near = (a, b) => Math.abs(a - b) < 0.5;
  const dom = await propDomMarks(ctx);
  if (dom.length !== 6) throw new Error("expected 6 drawn marks, got " + dom.length);
  const byRep = {};
  dom.forEach((m) => { byRep[m.rep] = m; });

  // stored: a ring ON the origin replica (never a path — nothing was transferred).
  const stored = byRep.stored;
  if (!stored || !stored.ring || stored.line) throw new Error("stored must draw a ring and no path: " + JSON.stringify(stored));
  if (!near(stored.ring.cx, p0.x) || !near(stored.ring.cy, p0.y)) throw new Error("stored ring not on the origin: " + JSON.stringify(stored));
  if (stored.label !== "stored") throw new Error("stored label wrong: " + JSON.stringify(stored));

  // attempt: an outbound dashed path 0 -> 1 with the attempt label — and NO
  // ring: an attempt alone must never suggest storage or insertion.
  const attempt = byRep.attempt;
  if (!attempt || !attempt.line || attempt.ring) throw new Error("attempt must draw a path and no ring: " + JSON.stringify(attempt));
  if (attempt.line.dash !== "6 4") throw new Error("attempt dash wrong: " + JSON.stringify(attempt));
  if (!near(attempt.line.x1, p0.x) || !near(attempt.line.y1, p0.y) || !near(attempt.line.x2, p1.x) || !near(attempt.line.y2, p1.y)) {
    throw new Error("attempt direction wrong (must point at the intended peer): " + JSON.stringify(attempt));
  }
  if (attempt.label !== "attempt") throw new Error("attempt label wrong: " + JSON.stringify(attempt));

  // inserted: a solid path from the authenticated immediate sender (peer,
  // gossipgrid-0) to the receiver (rec, gossipgrid-1) with a SOLID ring on
  // the receiver — a confirmed NEW insertion.
  const inserted = byRep.inserted;
  if (!inserted || !inserted.line || !inserted.ring) throw new Error("inserted must draw a path and a ring: " + JSON.stringify(inserted));
  if (inserted.line.dash !== "") throw new Error("inserted line must be solid: " + JSON.stringify(inserted));
  if (!near(inserted.line.x1, p0.x) || !near(inserted.line.y1, p0.y) || !near(inserted.line.x2, p1.x) || !near(inserted.line.y2, p1.y)) {
    throw new Error("inserted direction wrong (sender -> receiver): " + JSON.stringify(inserted));
  }
  if (inserted.ring.dash !== "" || inserted.ring.width !== 3) throw new Error("inserted ring must be solid and prominent: " + JSON.stringify(inserted));
  if (!near(inserted.ring.cx, p1.x) || !near(inserted.ring.cy, p1.y)) throw new Error("inserted ring must be on the receiver: " + JSON.stringify(inserted));
  if (inserted.label !== "inserted") throw new Error("inserted label wrong: " + JSON.stringify(inserted));

  // acknowledged: a solid outbound path with NO ring — an acknowledgment is
  // a validated remote response, never a new insertion on the receiver.
  const ack = byRep.acknowledged;
  if (!ack || !ack.line || ack.ring) throw new Error("acknowledged must draw a path and no ring: " + JSON.stringify(ack));
  if (!near(ack.line.x1, p0.x) || !near(ack.line.x2, p1.x)) throw new Error("acknowledged direction wrong: " + JSON.stringify(ack));
  if (ack.label !== "✓ ack") throw new Error("acknowledged label wrong: " + JSON.stringify(ack));

  // duplicate: a dashed path with a HOLLOW (dashed) ring — reception of an
  // ALREADY-PRESENT message, visibly distinct from the insertion's solid ring.
  const dup = byRep.duplicate;
  if (!dup || !dup.line || !dup.ring) throw new Error("duplicate must draw a path and a ring: " + JSON.stringify(dup));
  if (dup.line.dash !== "5 4") throw new Error("duplicate dash wrong: " + JSON.stringify(dup));
  if (dup.ring.dash !== "4 3") throw new Error("duplicate ring must be hollow (dashed), distinct from insertion: " + JSON.stringify(dup));
  if (dup.label !== "duplicate") throw new Error("duplicate label wrong: " + JSON.stringify(dup));

  // failed: a distinctly dashed outbound path toward the failed peer, no ring.
  const failed = byRep.failed;
  if (!failed || !failed.line || failed.ring) throw new Error("failed must draw a path and no ring: " + JSON.stringify(failed));
  if (failed.line.dash !== "2 4") throw new Error("failed dash wrong: " + JSON.stringify(failed));
  if (!near(failed.line.x1, p0.x) || !near(failed.line.x2, p2.x)) throw new Error("failed direction wrong: " + JSON.stringify(failed));
  if (failed.label !== "✕ failed") throw new Error("failed label wrong: " + JSON.stringify(failed));

  // The four events recorded on the gossipgrid-0-1 edge must fan into
  // DISTINCT arcs. Identical endpoints collapsing onto one indistinguishable
  // line (with stacked labels) is a legibility defect: every recorded event
  // on a shared edge has to keep its own visible path.
  const fanMid = (m) => ({
    x: (m.line.x1 + 2 * m.line.cx + m.line.x2) / 4,
    y: (m.line.y1 + 2 * m.line.cy + m.line.y2) / 4,
  });
  const fan = [byRep.attempt, byRep.inserted, byRep.duplicate, byRep.acknowledged];
  for (let i = 0; i < fan.length; i++) {
    for (let j = i + 1; j < fan.length; j++) {
      const mi = fanMid(fan[i]);
      const mj = fanMid(fan[j]);
      const d = Math.hypot(mi.x - mj.x, mi.y - mj.y);
      if (d < 4) {
        throw new Error("marks sharing an edge must fan into distinct lanes (" +
          fan[i].rep + " vs " + fan[j].rep + "): " + JSON.stringify([fan[i].line, fan[j].line]));
      }
    }
  }

  // The animation layers are decoration, never hit targets.
  const pe = JSON.parse(await ctx.eval(
    "JSON.stringify({p: getComputedStyle(document.getElementById('cv-propagation')).pointerEvents," +
    " d: getComputedStyle(document.getElementById('cv-prop-dots')).pointerEvents})"));
  if (pe.p !== "none" || pe.d !== "none") throw new Error("propagation layers must never be hit targets: " + JSON.stringify(pe));

  // The final description states the SENDER-OBSERVED failure honestly: the
  // producer contract (internal/gossip/gossip.go + peertls.SendMessage)
  // allows a transport error AFTER the receiver already inserted the
  // message, so the presentation may claim nothing about the receiver's
  // actual storage outcome.
  st = await propState(ctx);
  if (st.currentText.indexOf("FAILED") < 0 || st.currentText.indexOf("peer unreachable") < 0 ||
      st.currentText.indexOf("sender-observed failure") < 0 ||
      st.currentText.indexOf("may remain unknown") < 0) {
    throw new Error("final description must state the sender-observed failure and its bounded reason: " + JSON.stringify(st.currentText));
  }
  if (st.currentText.indexOf("delivered nothing") >= 0) {
    throw new Error("failed delivery must not claim the receiver stored nothing: " + JSON.stringify(st.currentText));
  }
  const progress = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progress.indexOf("observation-driven playback") < 0) {
    throw new Error("follow progress line must say observation-driven: " + JSON.stringify(progress));
  }
});

scenario("prop.descriptions_distinguish_attempt_ack_insertion_duplicate_failure", async (ctx) => {
  // The current-event description states, in words, what each recorded event
  // does and does NOT establish — so the distinctions never depend on color
  // or shape alone. Deterministic step() presentation, one event at a time.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: the description of EVERY recorded outcome is pinned here,
  // including the routine ones — run under Detailed traffic (REAL click on
  // the actual control); the default Propagation view summarizes routine
  // events instead of stepping them.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: propStoryViews() });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 6", 15000, "6 presentations");

  // Replay re-presents from the beginning of the bounded snapshot; the first
  // event presents synchronously, then pause and step deterministically.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  await ctx.eval("window.GossipGridPropagation.pause()");
  const first = await ctx.eval("window.GossipGridPropagation.state().currentText");
  if (first.indexOf("stored the original message") < 0) {
    throw new Error("replay must restart from the origin storage: " + JSON.stringify(first));
  }
  const expect = [
    ["outbound delivery attempt", "NOT a confirmed delivery"],
    ["confirmed a NEW insertion"],
    ["NOT a new insertion on the receiver"],
    ["ALREADY PRESENT", "no new insertion"],
    // The failed description claims ONLY the sender-observed failure: no
    // successful acknowledgment, receiver outcome possibly unknown — and
    // never the unsupported "delivered nothing" claim.
    ["delivery FAILED", "sender-observed failure", "may remain unknown"],
  ];
  for (let i = 0; i < expect.length; i++) {
    const text = await ctx.eval("window.GossipGridPropagation.step()");
    for (const phrase of expect[i]) {
      if (!text || text.indexOf(phrase) < 0) {
        throw new Error("step " + (i + 1) + " description missing " + JSON.stringify(phrase) + ": " + JSON.stringify(text));
      }
    }
    if (i === expect.length - 1 && text.indexOf("delivered nothing") >= 0) {
      throw new Error("failed description must not claim the receiver stored nothing: " + JSON.stringify(text));
    }
  }
  // Past the end of the snapshot, step() returns null — nothing is invented.
  const extra = await ctx.eval("window.GossipGridPropagation.step()");
  if (extra !== null) throw new Error("step past the snapshot end must return null: " + JSON.stringify(extra));
});

scenario("prop.other_inbound_outcomes_and_unanimated_kinds_are_accurate", async (ctx) => {
  // conflict and expired receptions are presented as rejections — never as
  // insertions, and never with a storage ring. Other event kinds that match
  // the selected message (here: anti-entropy) are presented as RECORDED
  // OBSERVATIONS with no propagation path: per-replica convergence and
  // lifecycle animations are deliberately not implemented at this stage.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_inbound", outcome: "conflict", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_inbound", outcome: "expired", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "antientropy", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-1", counts: { inventoried: 10, missing: 1, fetched: 1, inserted: 1 } }),
    ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 15000, "3 presentations");

  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks.length !== 2 || marks[0].rep !== "conflict" || marks[1].rep !== "expired") {
    throw new Error("only conflict+expired get marks; anti-entropy must stay an unanimated observation: " + JSON.stringify(marks));
  }
  const dom = await propDomMarks(ctx);
  if (dom.length !== 2) throw new Error("only 2 marks drawn, got " + dom.length);
  // Rejections never draw a storage ring.
  if (dom.some((m) => m.ring)) throw new Error("a rejection must not draw a storage ring: " + JSON.stringify(dom));

  // Per-event descriptions via deterministic replay stepping.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  await ctx.eval("window.GossipGridPropagation.pause()");
  const texts = [await ctx.eval("window.GossipGridPropagation.state().currentText")];
  texts.push(await ctx.eval("window.GossipGridPropagation.step()"));
  texts.push(await ctx.eval("window.GossipGridPropagation.step()"));
  const checks = [
    ["conflicting content", "NOT inserted"],
    ["expired under retention", "NOT inserted"],
    ["recorded observation", "no propagation path"],
  ];
  for (let i = 0; i < checks.length; i++) {
    for (const phrase of checks[i]) {
      if (!texts[i] || texts[i].indexOf(phrase) < 0) {
        throw new Error("description " + i + " missing " + JSON.stringify(phrase) + ": " + JSON.stringify(texts[i]));
      }
    }
  }
});

scenario("prop.unresolved_ambiguous_and_inherited_identities_draw_no_paths", async (ctx) => {
  // Animated transfers require BOTH endpoints to be valid rendered members.
  // An ambiguous alias, an unresolved peer, an inherited Object.prototype
  // lookalike, an empty peer, and an explicit alias whose OWNER is absent
  // from the reported membership (the defensive consumer boundary: the
  // mapping is rejected, never resolved through a member this snapshot does
  // not report) each keep the event fully visible in the history and the
  // description ("No animation is drawn: ...") but NEVER create a node or a
  // path — and the recorded spelling is never rewritten.
  const ambiguousAlias = "gossipgrid-1." + CV_IDENTITY_SUFFIX;
  const orphanAlias = "gossipgrid-9." + CV_IDENTITY_SUFFIX;
  await propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-1")], {
      identity_aliases: [
        { identity: "gossipgrid-0", aliases: [ambiguousAlias] },
        { identity: "gossipgrid-1", aliases: [ambiguousAlias] },
        { identity: "gossipgrid-9", aliases: [orphanAlias] },
      ],
    }),
    telemetry: disabledTelView(),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: three of the five events here are delivery ATTEMPTS — the
  // default Propagation view would summarize exactly the events this
  // scenario is about. Run under Detailed traffic (REAL click on the actual
  // control) so every unresolvable-endpoint event is presented and recorded.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: ambiguousAlias }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-99" }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "__proto__" }),
      telEvent({ stream_id: SEL_STREAM, seq: 4, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "" }),
      telEvent({ stream_id: SEL_STREAM, seq: 5, timestamp: "2026-12-04T12:00:05Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: orphanAlias }),
    ], { first_seq: 1, last_seq: 5, count: 5 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 5", 15000, "5 presentations");

  // The owner-absent alias is rejected at the consumer boundary: it resolves
  // as unresolved, never as an established alias of a member this snapshot
  // does not report.
  const orphan = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.resolveIdentity(" + JSON.stringify(orphanAlias) + "))"));
  if (orphan.status !== "unresolved" || orphan.canonical !== "") {
    throw new Error("an alias whose owner is absent from membership must be rejected, never resolved: " +
      JSON.stringify(orphan));
  }

  // NOT ONE mark is drawn for an endpoint that is not a rendered member.
  const drawn = await propDomMarks(ctx);
  if (drawn.length !== 0) throw new Error("unresolvable endpoints drew marks: " + JSON.stringify(drawn));
  // No node or path was invented for any of them.
  const nodeCount = await ctx.nodeCount();
  if (nodeCount !== 2) throw new Error("identity handling invented a node: " + nodeCount);

  // The events remain fully tracked with their recorded spellings verbatim.
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist.length !== 5) throw new Error("history must keep all 5 events, got " + hist.length);
  const peers = hist.map((h) => h.event.peer);
  if (peers.indexOf(ambiguousAlias) < 0) throw new Error("recorded alias spelling was altered: " + JSON.stringify(peers));
  if (peers.indexOf("gossipgrid-99") < 0) throw new Error("recorded unresolved peer was altered");
  if (peers.indexOf("__proto__") < 0) throw new Error("recorded lookalike peer was altered");
  if (peers.indexOf(orphanAlias) < 0) throw new Error("owner-absent alias spelling was altered: " + JSON.stringify(peers));

  // The description names the reason honestly (last event: the owner-absent
  // alias peer, rejected at the consumer boundary).
  const st = await propState(ctx);
  if (st.currentText.indexOf("No animation is drawn") < 0) {
    throw new Error("description must state that no animation is drawn: " + JSON.stringify(st.currentText));
  }
  // The mark RECORDS are kept for explicit accounting even though nothing is
  // drawn — the presentation history never silently loses an event.
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks.length !== 5) throw new Error("mark records must account for all 5 presented events: " + marks.length);
});

scenario("prop.authority_unknown_and_historical_remain_distinguishable", async (ctx) => {
  // Authority classification rides along with every presented event: an
  // event recorded under the established context is "current"; one recorded
  // under an earlier context is "historical" (never verified current-epoch
  // activity); an event with no authority context stays "unknown" — a
  // recorded observation, never upgraded to a current-epoch claim.
  const auth = { lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-1" };
  await propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [], {}), { is_local: true, discovery_state: "local" }),
    ], { authority: auth }),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: the third event (an attempt) is routine and would be
  // summarized by the default Propagation view — but it is the LAST event
  // this scenario inspects (its unknown-authority description is the
  // current one). Run under Detailed traffic (REAL click on the control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG, cluster_id: "cluster-1", epoch_id: "epoch-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-1", cluster_id: "cluster-1", epoch_id: "epoch-0" }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ], { authority: auth }) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 15000, "3 presentations");

  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const wantAuth = ["current", "historical", "unknown"];
  for (let i = 0; i < wantAuth.length; i++) {
    if (marks[i].auth !== wantAuth[i]) {
      throw new Error("mark " + i + " authority wrong: " + JSON.stringify(marks[i]) + " want " + wantAuth[i]);
    }
  }
  const dom = await propDomMarks(ctx);
  for (let i = 0; i < wantAuth.length; i++) {
    if (dom[i].auth !== wantAuth[i]) {
      throw new Error("drawn mark " + i + " authority wrong: " + JSON.stringify(dom[i]));
    }
  }
  // The unknown-authority event stays visibly a recorded observation — it is
  // the LAST presented event, so its description is the current one.
  const st = await propState(ctx);
  if (st.currentText.indexOf("Authority: unknown") < 0 || st.currentText.indexOf("recorded observation only") < 0) {
    throw new Error("unknown authority must stay visibly unknown, never a current-epoch claim: " + JSON.stringify(st.currentText));
  }
  // Historical playback never implies current storage presence: the
  // historical mark keeps its honest classification on every re-render.
  const reRendered = await propDomMarks(ctx);
  if (reRendered[1].auth !== "historical") {
    throw new Error("historical authority must survive re-renders: " + JSON.stringify(reRendered[1]));
  }
});

scenario("prop.submission_auto_selects_and_prepares_playback", async (ctx) => {
  // A successful submission auto-selects the new message (existing Stage 3A
  // behavior) AND prepares the propagation visualization with no extra user
  // action: follow mode, playing, panel visible, ready to present the first
  // newly collected observation.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: disabledTelView(),
    msgPost: { mode: "ok", id: PROP_MSG, body: "propagation test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    messages: { messages: [{ id: PROP_MSG, body: "propagation test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" }], total: 1 },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#msg-list li').length === 1", 8000, "message listed");

  await ctx.eval(
    "(function(){ document.getElementById('msg-body').value = 'propagation test';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 8000, "selmsg visible");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 8000, "propagation panel prepared");
  const st = await propState(ctx);
  if (!st.active || st.mode !== "follow" || !st.playing || st.messageId !== PROP_MSG) {
    throw new Error("submission must auto-prepare follow playback: " + JSON.stringify(st));
  }

  // The first newly collected observation presents immediately.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
    ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "stored presented");
  const dom = await propDomMarks(ctx);
  if (dom.length !== 1 || dom[0].rep !== "stored" || !dom[0].ring) {
    throw new Error("origin storage must be presented after submission: " + JSON.stringify(dom));
  }
});

scenario("prop.replay_pause_restart_and_speed_controls", async (ctx) => {
  // The full control set works: mode toggle (visually distinguished follow
  // vs replay), Play/Pause with an honest visible pause state, Restart
  // (the SAME bounded snapshot from the beginning), and speed — including
  // the sufficiently slow educational setting. Speed changes presentation
  // only: recorded observations and timestamps never change.
  await propHooks(ctx, 200, 20);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  // Stage 3C.2 default (Propagation): this scenario keeps the DEFAULT
  // presentation. The routine attempt does NOT consume a presentation step —
  // it is summarized — so follow presents the two story events (stored,
  // inserted) and summarizes exactly one routine event. The replay snapshot
  // below still covers ALL THREE retained events: summarization is
  // presentation-only, never a change to collection, retention, or the
  // bounded snapshot.
  await ctx.waitFor(
    "(function(){ var s = window.GossipGridPropagation.state();" +
    " return s.presentedCount === 2 && s.summarizedCount === 1; })()",
    15000, "2 presented + 1 summarized in follow");

  // The speed vocabulary includes the slow educational setting.
  const speeds = JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#prop-speed option'), function(o){ return o.value; }))"));
  if (speeds.indexOf("0.25") < 0) throw new Error("speed options must include the slow study setting: " + JSON.stringify(speeds));

  // Switch to REPLAY: the badge and progress line distinguish it from follow.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  const badge = await ctx.eval("document.getElementById('prop-mode-badge').textContent");
  if (badge.indexOf("REPLAY") < 0) throw new Error("replay badge wrong: " + JSON.stringify(badge));
  const badgeClass = await ctx.eval("document.getElementById('prop-mode-badge').className");
  if (badgeClass.indexOf("replay") < 0) throw new Error("replay badge class wrong: " + JSON.stringify(badgeClass));
  let st = await propState(ctx);
  if (st.snapshotCount !== 3) throw new Error("replay snapshot must cover the retained history: " + JSON.stringify(st));
  const progress0 = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progress0.indexOf("Replay") < 0 || progress0.indexOf("bounded snapshot") < 0) {
    throw new Error("replay progress line wrong: " + JSON.stringify(progress0));
  }

  // Pause: an honest, visible pause state that actually stops presentation.
  await ctx.eval("window.GossipGridPropagation.pause()");
  st = await propState(ctx);
  if (st.playing) throw new Error("pause must stop playback: " + JSON.stringify(st));
  const pausedLine = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (pausedLine.indexOf("paused") < 0) throw new Error("pause must be visibly reported: " + JSON.stringify(pausedLine));
  const pc = st.presentedCount;
  await sleep(600); // longer than the 200ms dwell: a running playback WOULD advance
  const pc2 = (await propState(ctx)).presentedCount;
  if (pc2 !== pc) throw new Error("paused playback advanced: " + pc + " -> " + pc2);

  // Restart: the SAME bounded snapshot from the beginning (a rebuild would
  // be an unpredictable change to the replay the user started).
  await ctx.eval("window.GossipGridPropagation.restart()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount > " + pc, 8000, "restart re-presents");
  st = await propState(ctx);
  if (st.snapshotCount !== 3) throw new Error("restart must reuse the same snapshot: " + JSON.stringify(st));
  if (!st.playing) throw new Error("restart must resume playback: " + JSON.stringify(st));

  // Speed: presentation pacing only — recorded observations never change.
  await ctx.eval("(function(){ var s = document.getElementById('prop-speed'); s.value = '4'; s.dispatchEvent(new Event('change')); })()");
  st = await propState(ctx);
  if (st.speed !== 4) throw new Error("speed change not applied: " + JSON.stringify(st));
  const progress1 = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progress1.indexOf("speed 4") < 0) throw new Error("speed must be reported: " + JSON.stringify(progress1));
  const ts = JSON.parse(await ctx.eval(
    "JSON.stringify(window.GossipGridSelectedHistory.history().map(function(h){ return h.event.timestamp; }))"));
  if (ts[0] !== "2026-12-04T12:00:01Z") throw new Error("speed changed recorded timestamps: " + JSON.stringify(ts));

  // Back to FOLLOW: the badge distinguishes the modes again; Play works.
  await ctx.eval("window.GossipGridPropagation.setMode('follow')");
  const badge2 = await ctx.eval("document.getElementById('prop-mode-badge').textContent");
  if (badge2.indexOf("FOLLOW") < 0) throw new Error("follow badge wrong: " + JSON.stringify(badge2));
  await ctx.eval("window.GossipGridPropagation.play()");
  st = await propState(ctx);
  if (!st.playing) throw new Error("explicit Play must resume: " + JSON.stringify(st));

  // --- NATURAL COMPLETION settles the CONTROLS, not just the progress text ---
  //
  // The reproduced defect: when the replay ran out of events, propScheduleNext
  // set playing=false and refreshed ONLY the progress text, so the button kept
  // offering "Pause" (with a "Pause playback" accessible label) for a replay
  // that was not playing and had nothing left to pause.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode for completion");
  // Playing: the button honestly offers Pause.
  await propExpectControls(ctx, "replay playing", {
    playing: true, text: "Pause", aria: "Pause playback", disabled: false,
    restartDisabled: false, progress: "Replay",
  });
  // Let the 3-event snapshot run to completion on its own (no step(), no
  // explicit end): the dwell chain consumes all three — presenting the two
  // story events and summarizing the routine one — then settles. Completion
  // requires the cursor to reach the END of the snapshot, so a routine event
  // can never stall replay settlement.
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'",
    15000, "natural replay completion");
  const done = await propExpectControls(ctx, "natural replay completion", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: false, progress: "replay complete",
  });
  if (done.st.cursor !== done.st.snapshotCount) {
    throw new Error("completion must mean the whole snapshot was presented: " + JSON.stringify(done.st));
  }
  // The accessible state stays consistent with what Play actually does now:
  // there is nothing left to pause, so it offers Play — which restarts the
  // same bounded snapshot from the beginning.
  if (done.c.playAria === "Pause playback") {
    throw new Error("a completed replay must not offer to pause: " + JSON.stringify(done.c));
  }
  await ctx.eval("document.getElementById('prop-play').click()");
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason !== 'replay-complete'",
    15000, "clicking the settled control actually restarts");
  st = await propState(ctx);
  if (!st.playing) throw new Error("Play after completion must restart the replay: " + JSON.stringify(st));
  if (st.cursor >= st.snapshotCount && st.presentedCount === done.st.presentedCount) {
    throw new Error("restart after completion must actually re-present: " + JSON.stringify(st));
  }
  await ctx.eval("window.GossipGridPropagation.pause()");

  // --- EMPTY REPLAY stays honestly non-playing -------------------------------
  //
  // The reproduced defect: Play on a replay with no events called
  // propRestart(), which set playing=true while scheduling no work — a
  // claimed playback with nothing behind it.
  await ctx.eval("window.GossipGridPropagation.setMode('follow')");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG_B) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared for empty replay");
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "empty replay mode");
  st = await propState(ctx);
  if (st.snapshotCount !== 0) throw new Error("this message must have no retained events: " + JSON.stringify(st));
  // Entering the empty replay already reports it honestly, and the
  // explanation stays visible.
  await propExpectControls(ctx, "empty replay entered", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: true,
    progress: "no retained events",
    current: "No tracked events to replay",
  });
  // Play must NOT invent a playback.
  await ctx.eval("window.GossipGridPropagation.play()");
  await sleep(600); // longer than the dwell: a real playback WOULD have scheduled work
  await propExpectControls(ctx, "Play on empty replay", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: true,
    progress: "no retained events",
    current: "No tracked events to replay",
  });
  st = await propState(ctx);
  if (st.presentedCount !== 0) throw new Error("an empty replay must present nothing: " + JSON.stringify(st));
  if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 0) {
    throw new Error("an empty replay must animate nothing");
  }
});

scenario("prop.retrieved_events_join_subsequent_replays_not_active_ones", async (ctx) => {
  // Replay uses a BOUNDED snapshot fixed at replay start: older history
  // recovered by retrieval is available to replay, events collected while a
  // replay is active do NOT change that active replay, a restart reuses the
  // same snapshot, and a SUBSEQUENT replay picks up the newer events.
  // This scenario asserts BOUNDED-SNAPSHOT bookkeeping only (synchronous
  // snapshotCount / historyCount) — it never presents a mark or a dot — so it
  // deliberately does NOT arm propagation timing or wait for the topology
  // baseline. That matters: a topology-baseline wait would let the
  // IntersectionObserver fire and resume polling, and the observer-driven
  // cvLoadClusterView piggyback would consume the scripted retrieval page (the
  // one carrying the older seq-5 event) BEFORE the explicit retrieve() below
  // runs, so retrieval would observe the wrong page.
  const views = selBuildStream(60, { 5: PROP_MSG, 55: PROP_MSG });
  await ctx.ctl({ cluster: healthy3(), telemetry: { mode: "script", views: views } });
  await ctx.goto("/");
  // Take control of the polling lifecycle (the same pattern the gap scenario
  // uses): with auto-refresh off, neither the poll timer nor the topology
  // observer issues an unscripted telemetry fetch, so the scripted pages are
  // consumed ONLY by the explicit initial load, retrieve(), and reload() calls
  // below — strictly in order.
  await ctx.eval(
    "(function(){ var a = document.getElementById('cv-auto'); a.checked = false;" +
    " a.dispatchEvent(new Event('change', {bubbles: true})); })()");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 50", 8000, "initial snapshot");

  // Select: the snapshot's matching event (seq 55) seeds the history.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('selmsg-container').hidden", 8000, "selmsg visible");
  // Retrieve: recovers the older matching event (seq 5) through the EXISTING
  // retrieval controls — historical retrieval remains available (Stage 3A).
  await ctx.eval("window.GossipGridSelectedHistory.retrieve()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 15000, "retrieval done");
  let s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.historyCount !== 2) throw new Error("history should hold seq 5 + 55, got " + s.historyCount);

  // Replay #1: the bounded snapshot covers exactly the retained history.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  let st = await propState(ctx);
  if (st.snapshotCount !== 2) throw new Error("replay snapshot wrong: " + JSON.stringify(st));
  await ctx.eval("window.GossipGridPropagation.pause()");

  // While the replay is active, a newer matching event is collected live:
  // the active replay's snapshot must NOT change unpredictably.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 61, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 61, count: 61 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.stats().historyCount === 3", 8000, "live capture during replay");
  st = await propState(ctx);
  if (st.snapshotCount !== 2) throw new Error("an active replay must not change with later collection: " + JSON.stringify(st));

  // Restart reuses the SAME snapshot (not a silent rebuild).
  await ctx.eval("window.GossipGridPropagation.restart()");
  st = await propState(ctx);
  if (st.snapshotCount !== 2) throw new Error("restart must reuse the same bounded snapshot: " + JSON.stringify(st));
  await ctx.eval("window.GossipGridPropagation.pause()");

  // A SUBSEQUENT replay picks up the newer event (a fresh bounded snapshot).
  await ctx.eval("window.GossipGridPropagation.setMode('follow')");
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay again");
  st = await propState(ctx);
  if (st.snapshotCount !== 3) throw new Error("a subsequent replay must include newly collected events: " + JSON.stringify(st));
});

scenario("prop.presentation_order_is_deterministic_and_arrival_independent", async (ctx) => {
  // Presentation order is deterministic — timestamp first, then source
  // identity, then per-stream sequence — so per-stream ordering is always
  // preserved and the order never depends on arrival order. Redelivering the
  // same stream/sequence never presents it twice during live follow.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");

  // Stage 3C.2: the deterministic order here includes a duplicate and an
  // attempt — routine events the default Propagation view would summarize
  // out of the picture. Run under Detailed traffic (REAL click on the
  // actual control) so every event participates in the ordering.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");

  // gossipgrid-1's page arrives FIRST, carrying the EARLIER timestamps: the
  // deterministic order must still interleave by timestamp, not arrival.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:01Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 2", 15000, "gossipgrid-1 events presented");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:02Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 4", 15000, "gossipgrid-0 events presented");

  // The replay snapshot order must be T1(g1:1), T2(g0:1), T3(g1:2), T4(g0:2)
  // — deterministic order, independent of the arrival order above.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().snapshotCount === 4", 5000, "snapshot built");
  await ctx.eval("window.GossipGridPropagation.pause()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const order = marks.map((m) => m.stream + ":" + m.seq);
  const wantOrder = [PROP_STREAM_B + ":1", SEL_STREAM + ":1", PROP_STREAM_B + ":2", SEL_STREAM + ":2"];
  if (JSON.stringify(order) !== JSON.stringify(wantOrder)) {
    throw new Error("presentation order wrong: " + JSON.stringify(order) + " want " + JSON.stringify(wantOrder));
  }

  // Dedup: redelivering the same page never presents twice during follow.
  await ctx.eval("window.GossipGridPropagation.setMode('follow')");
  const pc0 = (await propState(ctx)).presentedCount;
  await ctx.eval("window.GossipGridTelemetry.reload()"); // the same view redelivered
  await sleep(400); // longer than the dwell: any queued duplicate WOULD present
  const pc1 = (await propState(ctx)).presentedCount;
  if (pc1 !== pc0) throw new Error("redelivery presented " + (pc1 - pc0) + " duplicate event(s)");
  const hc = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (hc.historyCount !== 4) throw new Error("redelivery duplicated selected history: " + hc.historyCount);
});

scenario("prop.bounded_state_under_sustained_activity", async (ctx) => {
  // Sustained activity stays bounded with EXPLICIT accounting: the follow
  // queue, rendered marks, and dedup state each have an explicit cap, and
  // events skipped because of a bound are counted — never silently dropped.
  await propHooks(ctx, 2, 1);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");

  // Pause first so the flood queues instead of presenting.
  await ctx.eval("window.GossipGridPropagation.pause()");
  // Deliver 150 matching events in contract-honouring 50-event pages.
  const pages = [];
  for (let p = 0; p < 3; p++) {
    const evs = [];
    for (let i = 0; i < 50; i++) {
      const seq = p * 50 + i + 1;
      evs.push(telEvent({
        stream_id: SEL_STREAM, seq: seq,
        timestamp: "2026-12-04T12:00:" + String(seq % 60).padStart(2, "0") + "Z",
        kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-1",
      }));
    }
    pages.push(telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, evs, { first_seq: 1, last_seq: (p + 1) * 50, count: (p + 1) * 50 }),
        { is_local: true, discovery_state: "local" }),
    ]));
  }
  await ctx.ctl({ telemetry: { mode: "script", views: pages } });
  for (let k = 0; k < 3; k++) {
    await ctx.eval("window.GossipGridTelemetry.reload()");
    await ctx.waitFor("window.GossipGridSelectedHistory.stats().historyCount === " + ((k + 1) * 50), 8000, "page " + (k + 1) + " merged");
  }

  // The bounded follow queue accounts for every skipped event explicitly.
  let st = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.stats())"));
  if (st.bounds.queue !== 50) throw new Error("queue bound must be explicit: " + JSON.stringify(st.bounds));
  if (st.queueCount !== 50) throw new Error("follow queue must cap at 50, got " + st.queueCount);
  if (st.queueSkipped !== 100) throw new Error("queue skips must be accounted explicitly, got " + st.queueSkipped);

  // Draining also stays bounded: rendered marks cap at 24 with explicit
  // eviction accounting; dedup state stays within its bound.
  await ctx.eval("window.GossipGridPropagation.play()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 50", 30000, "queue drained");
  st = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.stats())"));
  if (st.bounds.marks !== 24 || st.bounds.dedupKeys !== 256 || st.bounds.snapshot !== 200) {
    throw new Error("bounds must be explicit: " + JSON.stringify(st.bounds));
  }
  if (st.marksCount !== 24) throw new Error("rendered marks must cap at 24, got " + st.marksCount);
  if (st.marksEvicted !== 26) throw new Error("evicted marks must be accounted explicitly, got " + st.marksEvicted);
  if (st.dedupKeyCount > 256) throw new Error("dedup state exceeded its bound: " + st.dedupKeyCount);
  if (st.presentedCount !== 50) throw new Error("drain must present exactly the queued 50: " + st.presentedCount);
});

scenario("prop.selection_change_deselection_and_visibility_cancel_playback", async (ctx) => {
  // Obsolete animations and timers are cancelled on every lifecycle event:
  // a selection change, deselection, and a hidden document each cancel
  // in-flight work — and playback never silently auto-resumes.
  await propHooks(ctx, 200, 400); // a LONG dot animation so one is in flight
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: this scenario cancels an IN-FLIGHT presentation of an
  // attempt — the default Propagation view would summarize it instead of
  // animating it. Run under Detailed traffic (REAL click on the actual
  // control) so the cancelled work is the real thing.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  // 15s like every other presentation wait in the suite: under a loaded
  // machine the stub collection round can legitimately take longer than the
  // 8s this wait originally allowed; the assertion itself is unchanged.
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "attempt presented");
  // Catch the dot IN FLIGHT (400ms animation), then change the selection.
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG_B) + ")");
  const dotsAfter = await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length");
  if (dotsAfter !== 0) throw new Error("selection change left an obsolete dot animation: " + dotsAfter);
  let st = await propState(ctx);
  if (!st.active || st.mode !== "follow" || !st.playing || st.presentedCount !== 0) {
    throw new Error("selection change must start a clean session: " + JSON.stringify(st));
  }
  const domMarks = await propDomMarks(ctx);
  if (domMarks.length !== 0) throw new Error("selection change left stale marks: " + domMarks.length);

  // Deselection: playback deactivates and all animation state clears, but
  // the panel REMAINS VISIBLE (Stage 3C.1: the playback controls are present
  // before any message is selected) showing an honest idle state with the
  // selection-dependent controls disabled — never a hidden panel.
  await ctx.eval("window.GossipGridSelectedHistory.deselect()");
  st = await propState(ctx);
  if (st.active || st.playing) throw new Error("deselection must deactivate playback: " + JSON.stringify(st));
  const idle = JSON.parse(await ctx.eval(
    "JSON.stringify({" +
    " hidden: document.getElementById('prop-panel').hidden," +
    " playDisabled: document.getElementById('prop-play').disabled," +
    " restartDisabled: document.getElementById('prop-restart').disabled," +
    " followDisabled: document.getElementById('prop-mode-follow').disabled," +
    " replayDisabled: document.getElementById('prop-mode-replay').disabled," +
    " speedValue: document.getElementById('prop-speed').value," +
    " progress: document.getElementById('prop-progress').textContent," +
    " badge: document.getElementById('prop-mode-badge').textContent })"));
  if (idle.hidden) throw new Error("deselection must NOT hide the playback panel (controls stay visible)");
  if (!idle.playDisabled || !idle.followDisabled || !idle.replayDisabled) {
    throw new Error("deselection must disable the selection-dependent controls: " + JSON.stringify(idle));
  }
  if (idle.progress.indexOf("No message selected") < 0) {
    throw new Error("idle progress must state the honest idle state: " + idle.progress);
  }
  if (idle.badge !== "NO MESSAGE SELECTED") {
    throw new Error("idle badge must report the missing selection: " + idle.badge);
  }
  const marksAfter = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marksAfter.length !== 0) throw new Error("deselection left marks: " + marksAfter.length);

  // Re-select with a NEW event, then hide the document: playback suspends
  // with an honest visible reason and does NOT silently auto-resume.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("window.GossipGridPropagation.state().active", 5000, "playback prepared again after re-selection");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "new attempt presented");
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight");
  await ctx.eval(
    "(function(){ Object.defineProperty(document, 'hidden', {configurable:true, get:function(){ return true; }});" +
    " document.dispatchEvent(new Event('visibilitychange')); })()");
  st = await propState(ctx);
  if (st.playing) throw new Error("hidden document must suspend playback: " + JSON.stringify(st));
  if (st.pauseReason !== "document hidden") throw new Error("suspension must carry an honest reason: " + st.pauseReason);
  if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 0) {
    throw new Error("hidden document left a dot animation running");
  }
  // Becoming visible again does NOT silently auto-resume.
  await ctx.eval("(function(){ delete document.hidden; document.dispatchEvent(new Event('visibilitychange')); })()");
  st = await propState(ctx);
  if (st.playing) throw new Error("playback must not silently auto-resume: " + JSON.stringify(st));
  const progress = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progress.indexOf("document hidden") < 0) throw new Error("the pause reason must stay visible: " + JSON.stringify(progress));
  // Explicit Play resumes.
  await ctx.eval("window.GossipGridPropagation.play()");
  st = await propState(ctx);
  if (!st.playing) throw new Error("explicit Play must resume: " + JSON.stringify(st));
});

scenario("prop.topology_change_reconciles_marks", async (ctx) => {
  // Marks store identities, not coordinates: a membership change reconciles
  // them against the CURRENT topology. A mark whose peer has departed is
  // reconciled away from the drawing (never misdrawn at an obsolete or
  // invented position); a mark on a surviving member follows its stable
  // position. The recorded event history is never rewritten.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: the reconciled-away mark is an ATTEMPT toward the departed
  // peer — the default Propagation view would summarize it instead of
  // drawing (and then reconciling) it. Run under Detailed traffic (REAL
  // click on the actual control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 2", 15000, "2 presented");
  let dom = await propDomMarks(ctx);
  if (dom.length !== 2) throw new Error("expected 2 marks before the membership change: " + dom.length);

  // gossipgrid-1 departs the membership.
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")]) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "membership changed");
  await ctx.waitFor("document.querySelectorAll('#cv-propagation .cv-prop-mark').length === 1", 8000, "mark reconciled");

  // The stored mark on the surviving member is still drawn AT ITS CURRENT
  // position (the layout adapts to the new membership count); the attempt
  // toward the departed peer is reconciled away — never misdrawn.
  dom = await propDomMarks(ctx);
  if (dom.length !== 1 || dom[0].rep !== "stored") throw new Error("wrong marks after churn: " + JSON.stringify(dom));
  const pos = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-0'))"));
  if (!dom[0].ring || Math.abs(dom[0].ring.cx - pos.x) > 0.5 || Math.abs(dom[0].ring.cy - pos.y) > 0.5) {
    throw new Error("surviving mark not at the member's current position: " + JSON.stringify(dom[0]) + " vs " + JSON.stringify(pos));
  }
  if (await ctx.eval("window.GossipGridTopology.positionOf('gossipgrid-1')") !== null) {
    throw new Error("the departed member still has a position");
  }
  // The mark RECORDS keep the recorded event verbatim — reconciliation is
  // presentation-only; history is never rewritten.
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks.length !== 2 || marks[1].rep !== "attempt" || marks[1].to !== "gossipgrid-1") {
    throw new Error("recorded marks must keep the recorded spelling: " + JSON.stringify(marks));
  }
});

scenario("prop.reduced_motion_presents_without_moving_dot", async (ctx) => {
  // prefers-reduced-motion: reduce — the SAME observations are presented
  // step by step with the same descriptions and final-state marks, but never
  // a moving dot: a meaningful non-motion presentation, not a missing one.
  await ctx.cdp.send("Emulation.setEmulatedMedia", {
    features: [{ name: "prefers-reduced-motion", value: "reduce" }],
  }, ctx.sessionId);
  try {
    await propHooks(ctx, 30, 10);
    await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
    await ctx.goto("/");
    await selWaitTelReady(ctx);
    const st0 = await propState(ctx);
    if (st0.reducedMotion !== true) throw new Error("the reduced-motion preference must be tracked: " + JSON.stringify(st0));
    await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
    await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
    // Stage 3C.2: the only event here is an attempt — the default
    // Propagation view would summarize it and present nothing at all, which
    // would make this reduced-motion check vacuous. Run under Detailed
    // traffic (REAL click on the actual control): the SAME observation must
    // be presented step by step, without a moving dot.
    await realClickSelector(ctx, "#prop-presentation-detailed");
    await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
    await ctx.ctl({ telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    ]) });
    await ctx.eval("window.GossipGridTelemetry.reload()");
    await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 8000, "observation presented");
    // The observation IS presented (mark + description) — never a dot.
    const dots = await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length");
    if (dots !== 0) throw new Error("reduced motion must never animate a moving dot: " + dots);
    const dom = await propDomMarks(ctx);
    if (dom.length !== 1 || dom[0].rep !== "attempt") {
      throw new Error("the observation must still be presented under reduced motion: " + JSON.stringify(dom));
    }
    const st = await propState(ctx);
    if (st.currentText.indexOf("outbound delivery attempt") < 0) {
      throw new Error("the description must still be presented under reduced motion: " + JSON.stringify(st.currentText));
    }
    // Well beyond the animation duration: no dot ever appears.
    await sleep(300);
    if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 0) {
      throw new Error("a dot animation appeared under reduced motion");
    }
  } finally {
    await ctx.cdp.send("Emulation.setEmulatedMedia", { features: [] }, ctx.sessionId);
  }
});

// --- Stage 3C playback-correctness regressions --------------------------------
// The scenarios below reproduce the EXACT architect-reported Stage 3C
// playback defects and pin their corrections: ordering under variable
// RFC3339 fractional precision, per-stream sequence order under a recorder
// clock regression, honest late-sequence presentation, authority-change
// reconciliation, the motion-preference stall, mid-flight departure and
// coordinate changes, and dense-fixture label legibility with current-event
// emphasis.

scenario("prop.ordering_handles_variable_rfc3339_fractional_precision", async (ctx) => {
  // Reproduced defect #1: sequence 1 at 12:00:00Z and sequence 1 at
  // 12:00:00.001Z from independent streams were presented 2, 1 — a
  // lexicographic RFC3339 string compare orders the fractional form BEFORE
  // the whole-second form ('.' < 'Z'). Chronological comparison must be
  // NUMERIC on the parsed timestamp (any fractional precision), with the
  // per-stream sequence order preserved on BOTH streams.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "propagation panel prepared");
  // Stage 3C.2: the merge order includes a duplicate and an attempt —
  // routine events the default Propagation view would summarize out of the
  // ordering entirely. Run under Detailed traffic (REAL click on the actual
  // control) so every event participates in the chronological merge.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:00Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02.500Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:00.001Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:01Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 4", 15000, "4 presentations");

  // Chronological merge order: 12:00:00.000 (g0:1), 12:00:00.001 (g1:1),
  // 12:00:01 (g1:2), 12:00:02.5 (g0:2).
  const want = [SEL_STREAM + ":1", PROP_STREAM_B + ":1", PROP_STREAM_B + ":2", SEL_STREAM + ":2"];
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const order = marks.map((m) => m.stream + ":" + m.seq);
  if (JSON.stringify(order) !== JSON.stringify(want)) {
    throw new Error("fractional-precision presentation order wrong: " + JSON.stringify(order) + " want " + JSON.stringify(want));
  }

  // A fresh replay snapshot uses the SAME numeric chronological merge.
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  await ctx.eval("window.GossipGridPropagation.pause()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  const replayMarks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const replayOrder = replayMarks.map((m) => m.stream + ":" + m.seq);
  if (JSON.stringify(replayOrder) !== JSON.stringify(want)) {
    throw new Error("replay fractional-precision order wrong: " + JSON.stringify(replayOrder) + " want " + JSON.stringify(want));
  }
});

scenario("prop.ordering_preserves_stream_sequence_under_clock_regression", async (ctx) => {
  // Reproduced defect #2: sequence 1 at 12:00:05Z and sequence 2 at
  // 12:00:04Z on ONE stream were presented 2, 1 — timestamp-first ordering
  // reorders a stream whose recorder clock regressed. Within one stream the
  // ASCENDING SEQUENCE is the recorder's own order and is never
  // reinterpreted; chronological timestamps choose only among eligible
  // heads of INDEPENDENT streams (interleaved here, deterministic).
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "propagation panel prepared");
  // Stage 3C.2: the regressed stream's second record is an attempt and the
  // other stream carries a duplicate — routine events the default
  // Propagation view would summarize out of the ordering. Run under Detailed
  // traffic (REAL click on the actual control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      // The recorder clock REGRESSED by one second between these records:
      // seq 2 was recorded at an EARLIER timestamp than seq 1.
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:05Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:06Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 4", 15000, "4 presentations");

  // Merge order: g1:1 (12:00:03), g0:1 (12:00:05), g0:2 (sequence order
  // WITHIN the regressed stream — even though its timestamp 12:00:04 is
  // earlier than g0:1's), g1:2 (12:00:06).
  const want = [PROP_STREAM_B + ":1", SEL_STREAM + ":1", SEL_STREAM + ":2", PROP_STREAM_B + ":2"];
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const order = marks.map((m) => m.stream + ":" + m.seq);
  if (JSON.stringify(order) !== JSON.stringify(want)) {
    throw new Error("clock-regression presentation order wrong: " + JSON.stringify(order) + " want " + JSON.stringify(want));
  }

  // The replay snapshot applies the same merge (per-stream sequence order
  // preserved across independent streams).
  await ctx.eval("window.GossipGridPropagation.setMode('replay')");
  await ctx.waitFor("window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  await ctx.eval("window.GossipGridPropagation.pause()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  await ctx.eval("window.GossipGridPropagation.step()");
  const replayOrder = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"))
    .map((m) => m.stream + ":" + m.seq);
  if (JSON.stringify(replayOrder) !== JSON.stringify(want)) {
    throw new Error("replay clock-regression order wrong: " + JSON.stringify(replayOrder) + " want " + JSON.stringify(want));
  }
});

scenario("prop.follow_late_sequence_presented_honestly", async (ctx) => {
  // Follow mode presents newly collected observations as they arrive; it
  // CANNOT retroactively reorder what was already presented. A sequence
  // BELOW the stream's presented watermark (a late or out-of-order
  // collection round) is still presented — honestly: the description states
  // the late arrival and the non-retroactivity, the pending queue keeps
  // ascending stream order, and the bounded dedup gate never re-presents an
  // already-presented sequence.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "propagation panel prepared");

  // Stage 3C.2: every event in this scenario is an attempt — the default
  // Propagation view would summarize all of them and present nothing, which
  // would make the late-arrival contract vacuous. Run under Detailed traffic
  // (REAL click on the actual control): the late below-watermark sequences
  // must still be PRESENTED, honestly.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");

  // First round: only sequence 5 (a collection round that jumped ahead).
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 5, timestamp: "2026-12-04T12:00:05Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
    ], { first_seq: 5, last_seq: 5, count: 1 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "seq 5 presented");

  // Second round: sequences 3 and 4 arrive LATE — below the presented
  // watermark 5. They must still be presented, in ascending stream order,
  // with the late arrival stated — never silently dropped or reordered.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 4, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
    ], { first_seq: 3, last_seq: 4, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 15000, "late sequences presented");

  const st = await propState(ctx);
  if (st.currentText.indexOf("Late arrival") < 0) {
    throw new Error("a below-watermark sequence must state its late arrival honestly: " + JSON.stringify(st.currentText));
  }
  if (st.currentText.indexOf("cannot retroactively reorder") < 0) {
    throw new Error("the late-arrival note must acknowledge that follow cannot retroactively reorder: " + JSON.stringify(st.currentText));
  }
  // The already-presented 5 was never retroactively reordered; the late
  // arrivals present in ascending stream order after it.
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const order = marks.map((m) => String(m.seq));
  if (JSON.stringify(order) !== JSON.stringify(["5", "3", "4"])) {
    throw new Error("late sequences must present in ascending stream order after what was already presented: " + JSON.stringify(order));
  }
  // Redelivering the same round never re-presents an already-presented
  // sequence (the bounded dedup gate).
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await sleep(300); // beyond the dwell: any re-presentation WOULD advance
  const st2 = await propState(ctx);
  if (st2.presentedCount !== 3) {
    throw new Error("redelivery re-presented an already-presented sequence: " + st2.presentedCount);
  }
});

scenario("prop.authority_change_reconciles_marks_and_description", async (ctx) => {
  // Reproduced defect: an event presented as CURRENT under epoch e1 kept
  // claiming current authority (retained mark + current-event description)
  // after the established authority changed to e2. The recorded authority
  // context is IMMUTABLE; the presentation classification is DERIVED from
  // the CURRENT context — reconciled on change even while paused and with
  // NO new matching event. Historical, unknown, current, and
  // lifecycle-disabled activity stay distinguishable, and a historical
  // insertion is never current storage evidence.
  const auth1 = { lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-1" };
  const auth2 = { lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-2" };
  const authOff = { lifecycle_enabled: false };
  const events = [
    telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-1", cluster_id: "cluster-1", epoch_id: "epoch-1" }),
    telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG, cluster_id: "cluster-1", epoch_id: "epoch-1" }),
  ];
  await propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [], {}), { is_local: true, discovery_state: "local" }),
    ], { authority: auth1 }),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: the middle event is an attempt — under the default
  // Propagation view it would be summarized out of the mark set this
  // scenario indexes positionally. Run under Detailed traffic (REAL click on
  // the actual control) so all three recorded events are presented.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, events, { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ], { authority: auth1 }) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 15000, "3 presentations");
  let marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks[0].auth !== "current" || marks[1].auth !== "unknown" || marks[2].auth !== "current") {
    throw new Error("authority under epoch-1 wrong: " + JSON.stringify(marks));
  }
  let st = await propState(ctx);
  if (st.currentText.indexOf("Authority: current.") < 0) {
    throw new Error("the stored event under the established epoch must read current: " + JSON.stringify(st.currentText));
  }

  // PAUSE first, then change the authority with NO new matching event: the
  // same recorded view under epoch-2. Reconciliation must still happen.
  await ctx.eval("window.GossipGridPropagation.pause()");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, events, { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ], { authority: auth2 }) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var m = window.GossipGridPropagation.marks();" +
    " return m.length === 3 && m[0].auth === 'historical' && m[1].auth === 'unknown' && m[2].auth === 'historical'; })()",
    8000, "marks reconciled to the new epoch");

  st = await propState(ctx);
  if (st.presentedCount !== 3) throw new Error("an authority change must not present new events: " + JSON.stringify(st));
  if (st.playing) throw new Error("an authority change must not resume a paused session: " + JSON.stringify(st));
  if (st.currentText.indexOf("Authority: historical") < 0) {
    throw new Error("the current description must be re-derived under the new epoch: " + JSON.stringify(st.currentText));
  }
  if (st.currentText.indexOf("Authority: current.") >= 0) {
    throw new Error("a historical event must never keep claiming current authority: " + JSON.stringify(st.currentText));
  }
  // The RETAINED mark and the rendered drawing agree with the derived class:
  // the epoch-1 insertion is historical, never current storage evidence.
  const dom = await propDomMarks(ctx);
  if (dom[0].auth !== "historical" || dom[2].auth !== "historical" || dom[1].auth !== "unknown") {
    throw new Error("drawn marks not reconciled to the new epoch: " + JSON.stringify(dom));
  }
  // The reconciled description keeps the event's own account (the stored
  // event) — only the AUTHORITY classification changed.
  if (st.currentText.indexOf("stored the original message") < 0) {
    throw new Error("the reconciled description must keep the event account: " + JSON.stringify(st.currentText));
  }

  // Lifecycle disabled: the context-less observation becomes
  // "lifecycle-disabled" while the recorded-context events stay
  // "historical" — all four classes remain distinguishable.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, events, { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ], { authority: authOff }) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var m = window.GossipGridPropagation.marks();" +
    " return m.length === 3 && m[0].auth === 'historical' && m[1].auth === 'lifecycle-disabled' && m[2].auth === 'historical'; })()",
    8000, "marks reconciled to lifecycle-disabled");
});

scenario("prop.motion_change_during_playback_never_stalls", async (ctx) => {
  // Reproduced defect: changing prefers-reduced-motion while playback had
  // PENDING events cancelled both the dwell timer and the animation frame
  // but left playing=true — a stalled queue. A preference change must
  // continue meaningful playback (under reduce: step-by-step presentation
  // without dots) or pause with an accurate state — never stall.
  await propHooks(ctx, 60, 400); // a LONG dot animation: one is in flight
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: every event here is an attempt — the default Propagation
  // view would summarize them and there would be no in-flight animation or
  // pending queue to stall. Run under Detailed traffic (REAL click on the
  // actual control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 2 }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 3 }),
    ], { first_seq: 1, last_seq: 3, count: 3 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "first presented");
  // Catch the dot IN FLIGHT (400ms animation), then change the preference.
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight");
  try {
    await ctx.cdp.send("Emulation.setEmulatedMedia", {
      features: [{ name: "prefers-reduced-motion", value: "reduce" }],
    }, ctx.sessionId);
    // The queue must NOT stall: the remaining observations keep presenting
    // (without any dot) and the state stays accurate.
    await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 10000, "queue drained after the preference change");
    await sleep(250); // beyond the dwell: nothing may be stranded mid-chain
    if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 0) {
      throw new Error("a dot animation survived the reduced-motion change");
    }
    const st = await propState(ctx);
    if (!st.reducedMotion) throw new Error("the preference change must be tracked: " + JSON.stringify(st));
    // Follow mode with an empty queue legitimately waits (playing=true);
    // what must NEVER happen is a STALLED queue — every pending observation
    // was presented and the current description is the last one.
    if (st.currentText.indexOf("outbound delivery attempt") < 0) {
      throw new Error("the last pending observation must be presented after the preference change: " + JSON.stringify(st.currentText));
    }
    const dom = await propDomMarks(ctx);
    if (dom.length !== 3) throw new Error("all three observations must keep their final-state marks: " + JSON.stringify(dom));
  } finally {
    await ctx.cdp.send("Emulation.setEmulatedMedia", { features: [] }, ctx.sessionId);
  }
});

scenario("prop.departure_during_animation_cancels_dot_and_continues", async (ctx) => {
  // Reproduced defect: removing a replica DURING an active transfer left
  // the moving dot animating against obsolete captured coordinates. The
  // animation re-resolves its endpoints every frame: a departed member
  // cancels the dot (the final mark is reconciled by the next render) and
  // the playback chain CONTINUES — remaining work is never stranded.
  await propHooks(ctx, 60, 2000); // a LONG dot animation: mid-flight at the change
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: both events are attempts — the default Propagation view
  // would summarize them and there would be no in-flight animation to
  // cancel. Run under Detailed traffic (REAL click on the actual control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1 }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "first presented");
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight");

  // gossipgrid-1 departs WHILE the dot toward it is mid-flight.
  await ctx.ctl({ cluster: cvFixture([localReplica(), remoteReplica("gossipgrid-2")]) });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 2", 8000, "membership changed");

  // The dot is cancelled promptly — it never animates against the obsolete
  // captured coordinate — and the chain continues: the second observation
  // (toward the SURVIVING peer) is still presented.
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 0", 2000, "dot cancelled on departure");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 2", 10000, "chain continued after departure");
  const st = await propState(ctx);
  if (!st.active) throw new Error("the playback session must survive the departure: " + JSON.stringify(st));
  // The departed-peer mark is reconciled away; the surviving-peer mark is
  // drawn at the CURRENT positions.
  const dom = await propDomMarks(ctx);
  if (dom.length !== 1 || dom[0].rep !== "attempt" || dom[0].to !== "gossipgrid-2") {
    throw new Error("wrong marks after a mid-flight departure: " + JSON.stringify(dom));
  }
  const p2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-2'))"));
  if (!dom[0].line || Math.abs(dom[0].line.x2 - p2.x) > 0.5 || Math.abs(dom[0].line.y2 - p2.y) > 0.5) {
    throw new Error("surviving mark not at the current position: " + JSON.stringify(dom[0]) + " vs " + JSON.stringify(p2));
  }
  // The mark RECORD for the departed peer is kept for honest accounting.
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks.length !== 2 || marks[0].to !== "gossipgrid-1") {
    throw new Error("recorded marks must keep the departed peer verbatim: " + JSON.stringify(marks));
  }
});

scenario("prop.coordinate_change_during_animation_reconciles_path", async (ctx) => {
  // The dot must NEVER animate against obsolete captured coordinates: when
  // the topology re-lays-out MID-FLIGHT (membership grows 3 -> 5, so every
  // node moves), the active animation is safely RECONCILED — it continues on
  // the CURRENT geometry (not cancelled, not stranded at a stale position)
  // and completes without stranding the remaining playback work.
  await propHooks(ctx, 60, 2000);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: both events are attempts — the default Propagation view
  // would summarize them and there would be no in-flight animation to
  // reconcile. Run under Detailed traffic (REAL click on the actual control).
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1 }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "first presented");
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight");
  const oldP1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));

  // Grow the membership: every node moves to a new position mid-flight.
  await ctx.ctl({ cluster: healthy5() });
  await ctx.eval("document.getElementById('cv-refresh').click()");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 5", 8000, "topology re-laid out");

  // The dot is STILL animating shortly after the change (well inside the
  // 2000ms duration): the animation was reconciled onto the current
  // geometry, not cancelled and not stranded.
  await sleep(150);
  if (await ctx.eval("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length") !== 1) {
    throw new Error("a coordinate change must safely reconcile the active animation, not drop or strand it");
  }
  // The animation completes cleanly and the chain continues: the second
  // observation is presented (no stranded work).
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 2", 15000, "chain continued after the re-layout");
  const newP1 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-1'))"));
  if (Math.abs(newP1.x - oldP1.x) < 1 && Math.abs(newP1.y - oldP1.y) < 1) {
    throw new Error("fixture assumption broken: the 5-node layout did not move gossipgrid-1");
  }
  // The reconciled final mark is drawn at the CURRENT positions — the dot's
  // arc and the mark agree on the live geometry.
  const dom = await propDomMarks(ctx);
  const m01 = dom.find((m) => m.rep === "attempt" && m.to === "gossipgrid-1");
  if (!m01 || !m01.line) throw new Error("the attempt mark must still be drawn after the re-layout: " + JSON.stringify(dom));
  const p0 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridTopology.positionOf('gossipgrid-0'))"));
  if (Math.abs(m01.line.x1 - p0.x) > 0.5 || Math.abs(m01.line.y1 - p0.y) > 0.5 ||
      Math.abs(m01.line.x2 - newP1.x) > 0.5 || Math.abs(m01.line.y2 - newP1.y) > 0.5) {
    throw new Error("mark not at the post-re-layout positions: " + JSON.stringify(m01.line) + " vs " + JSON.stringify([p0, newP1]));
  }
});

// propLabelBoxes reads the RENDERED label bounding boxes (client
// coordinates) — the measured, actual text geometry, never an assumption.
async function propLabelBoxes(ctx) {
  return JSON.parse(await ctx.eval(
    "JSON.stringify(Array.prototype.map.call(document.querySelectorAll('#cv-propagation .cv-prop-label'), function(t){" +
    " var r = t.getBoundingClientRect();" +
    " return {text: t.textContent, x: r.x, y: r.y, w: r.width, h: r.height," +
    " current: !!(t.closest && t.closest('.cv-prop-current'))}; }))"));
}

scenario("prop.dense_fixture_emphasizes_current_and_separates_labels", async (ctx) => {
  // Visual-clarity acceptance on a representative FIVE-replica synthetic
  // fixture with numerous attempts, acknowledgments, insertions, and
  // duplicates on shared edges: the CURRENTLY presented mark is emphasized
  // (accumulated marks recede), and no two rendered labels overlap —
  // measured on the ACTUAL rendered text boxes.
  await propHooks(ctx, 20, 10);
  await ctx.ctl({ cluster: healthy5(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  // Stage 3C.2: the dense legibility case is about ALL recorded events on
  // the shared edges — the default Propagation view would summarize six of
  // the nine away. Run under Detailed traffic (REAL click on the actual
  // control); the default view's clutter reduction is pinned by
  // prop.propagation_is_the_default_view_and_detailed_traffic_is_available.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed traffic presentation active");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 4, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_delivery", outcome: "acknowledged", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 5, timestamp: "2026-12-04T12:00:05Z", kind: "gossip_delivery", outcome: "acknowledged", message_id: PROP_MSG, peer: "gossipgrid-2" }),
    ], { first_seq: 1, last_seq: 5, count: 5 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:02.500Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:04.500Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
    telReplica("gossipgrid-2", telPage(PROP_STREAM_C, [
      telEvent({ stream_id: PROP_STREAM_C, seq: 1, timestamp: "2026-12-04T12:00:03.500Z", node_id: "gossipgrid-2", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
      telEvent({ stream_id: PROP_STREAM_C, seq: 2, timestamp: "2026-12-04T12:00:05.500Z", node_id: "gossipgrid-2", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 9", 15000, "9 presentations");

  // Nine marks: the origin storage ring plus four marks on EACH shared
  // edge (attempt, inserted, ack, duplicate) — the exact dense case whose
  // overlapping labels the visual review reported.
  const dom = await propDomMarks(ctx);
  if (dom.length !== 9) throw new Error("expected 9 drawn marks, got " + dom.length);

  // The CURRENTLY presented event is emphasized: exactly one mark carries
  // the current class at full opacity while the accumulated marks recede.
  const emph = JSON.parse(await ctx.eval(
    "JSON.stringify({cur: document.querySelectorAll('#cv-propagation .cv-prop-mark.cv-prop-current').length," +
    " total: document.querySelectorAll('#cv-propagation .cv-prop-mark').length," +
    " opac: Array.prototype.map.call(document.querySelectorAll('#cv-propagation .cv-prop-mark')," +
    "  function(g){ return +getComputedStyle(g).opacity; })})"));
  if (emph.cur !== 1 || emph.total !== 9) {
    throw new Error("exactly one mark must be emphasized as current: " + JSON.stringify(emph));
  }
  if (emph.opac[emph.total - 1] !== 1) {
    throw new Error("the current mark must render at full emphasis: " + JSON.stringify(emph));
  }
  if (!emph.opac.slice(0, emph.total - 1).every((o) => o < 1)) {
    throw new Error("accumulated marks must visually recede: " + JSON.stringify(emph));
  }

  // MEASURED legibility: no two rendered labels overlap (1px tolerance for
  // antialiasing). This is the actual rendered text geometry.
  const boxes = await propLabelBoxes(ctx);
  if (boxes.length < 9) throw new Error("expected at least 9 rendered labels, got " + boxes.length);
  const overlaps = [];
  for (let i = 0; i < boxes.length; i++) {
    for (let j = i + 1; j < boxes.length; j++) {
      const a = boxes[i];
      const b = boxes[j];
      const ox = Math.min(a.x + a.w, b.x + b.w) - Math.max(a.x, b.x);
      const oy = Math.min(a.y + a.h, b.y + b.h) - Math.max(a.y, b.y);
      if (ox > 1 && oy > 1) overlaps.push([a.text, b.text, Math.round(ox), Math.round(oy)]);
    }
  }
  if (overlaps.length > 0) {
    throw new Error("rendered labels overlap in the dense fixture: " + JSON.stringify(overlaps) +
      " boxes: " + JSON.stringify(boxes));
  }
  // The bounded-mark policy is unchanged: 9 marks are well inside the cap
  // and nothing was skipped or evicted.
  const stats = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.stats())"));
  if (stats.marksCount !== 9 || stats.marksEvicted !== 0 || stats.bounds.marks !== 24) {
    throw new Error("bounded-mark policy changed: " + JSON.stringify(stats));
  }
});

// --- Stage 3C.2: presentation modes, propagation summary, live dashboard ----

scenario("prop.propagation_is_the_default_view_and_detailed_traffic_is_available", async (ctx) => {
  // Stage 3C.2 §1/§2: Propagation is the DEFAULT presentation; Detailed
  // traffic is available as an explicit user choice. Under the default,
  // routine events (attempts/acks/duplicates) do NOT consume animation
  // steps — but they remain fully accounted: collected history, the summary
  // counts, and an explicit progress line. Switching the presentation (a
  // REAL click on the actual control) steps every recorded event from the
  // SAME retained history. Nothing is fabricated; the switch never mutates
  // collection, retention, or retrieval state.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);

  // The default is Propagation — before any selection.
  let st = await propState(ctx);
  if (st.presentation !== "propagation") {
    throw new Error("Propagation must be the default presentation: " + JSON.stringify(st));
  }
  const pressed0 = JSON.parse(await ctx.eval(
    "JSON.stringify({p: document.getElementById('prop-presentation-propagation').getAttribute('aria-pressed')," +
    " d: document.getElementById('prop-presentation-detailed').getAttribute('aria-pressed')})"));
  if (pressed0.p !== "true" || pressed0.d !== "false") {
    throw new Error("controls must show Propagation as the default: " + JSON.stringify(pressed0));
  }

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  st = await propState(ctx);
  if (st.presentation !== "propagation") {
    throw new Error("selection must not change the user's presentation preference: " + JSON.stringify(st));
  }

  // Deliver the full recorded story: stored, attempted, inserted,
  // acknowledged, duplicate, failed.
  await ctx.ctl({ telemetry: propStoryViews() });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor(
    "(function(){ var s = window.GossipGridPropagation.state();" +
    " return s.presentedCount === 3 && s.summarizedCount === 3; })()",
    15000, "story events presented/summarized under the default");

  // The presented marks are exactly the propagation story: origin storage,
  // the confirmed new insertion, and the failed delivery. Routine events
  // draw NOTHING — an attempt is never a delivery, and an ack or a duplicate
  // is never a new insertion.
  const dom = await propDomMarks(ctx);
  const byRep = {};
  dom.forEach((m) => { byRep[m.rep] = m; });
  if (dom.length !== 3 || !byRep.stored || !byRep.inserted || !byRep.failed) {
    throw new Error("Propagation view must present only storage/insertion/failure: " + JSON.stringify(dom));
  }
  if (byRep.attempt || byRep.acknowledged || byRep.duplicate) {
    throw new Error("routine events must not consume steps under the default: " + JSON.stringify(dom));
  }
  // Rings (the storage indicators) come ONLY from the recorded storage and
  // insertion events: the origin ring plus the receiver's insertion ring —
  // routine events can never imply storage.
  const rings = dom.filter((m) => m.ring);
  if (rings.length !== 2) {
    throw new Error("unexpected ring count (routine events implied storage?): " + JSON.stringify(rings));
  }

  // Routine events remain fully accounted — never silently dropped.
  const progress = await ctx.eval("document.getElementById('prop-progress').textContent");
  if (progress.indexOf("3 routine event(s) summarized") < 0) {
    throw new Error("the progress line must state the summarized routine events: " + progress);
  }
  const sum = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (sum.events !== 6 || sum.attempts !== 1 || sum.acknowledged !== 1 || sum.duplicates !== 1 || sum.failed !== 1) {
    throw new Error("summary must account for every recorded event: " + JSON.stringify(sum));
  }
  // With no authority context published (the honest zero value), the two
  // storage replicas stay UNKNOWN — never upgraded to a current-epoch claim.
  if (sum.storageReplicas !== 2 || sum.unknownReplicas !== 2 ||
      sum.currentReplicas !== 0 || sum.historicalReplicas !== 0) {
    throw new Error("summary replica buckets wrong without authority context: " + JSON.stringify(sum));
  }
  // Filtering for presentation never mutates the retained history.
  const histLen = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histLen !== 6) throw new Error("presentation filtering changed the retained history: " + histLen);

  // Switch to Detailed traffic with a REAL click: every recorded event is
  // stepped, from the SAME retained history.
  await realClickSelector(ctx, "#prop-presentation-detailed");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed active");
  const pressed1 = JSON.parse(await ctx.eval(
    "JSON.stringify({p: document.getElementById('prop-presentation-propagation').getAttribute('aria-pressed')," +
    " d: document.getElementById('prop-presentation-detailed').getAttribute('aria-pressed')})"));
  if (pressed1.p !== "false" || pressed1.d !== "true") {
    throw new Error("controls must agree with the active presentation: " + JSON.stringify(pressed1));
  }
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'", 15000, "detailed replay completes");
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const reps = marks.map((m) => m.rep).sort();
  // Sorted order, exactly as the comparison above sorts them.
  const wantReps = ["acknowledged", "attempt", "duplicate", "failed", "inserted", "stored"];
  if (JSON.stringify(reps) !== JSON.stringify(wantReps)) {
    throw new Error("Detailed traffic must step every recorded event: " + JSON.stringify(reps));
  }
  const dom2 = await propDomMarks(ctx);
  if (dom2.length !== 6) throw new Error("expected 6 drawn marks under Detailed traffic: " + dom2.length);
  const histLen2 = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histLen2 !== 6) throw new Error("the mode switch changed the retained history: " + histLen2);
  const badge = await ctx.eval("document.getElementById('prop-mode-badge').textContent");
  if (badge.indexOf("DETAILED TRAFFIC") < 0 || badge.indexOf("REPLAY") < 0) {
    throw new Error("the badge must name the presentation and the driver: " + badge);
  }
});

scenario("prop.presentation_switch_preserves_history_and_never_strands_work", async (ctx) => {
  // Stage 3C.2 §2: a presentation switch must not strand timers, lose
  // pending work, or leave the controls inconsistent. The switch cancels
  // transient animation work, PRESERVES the follow queue, marks, dedup
  // state, collection, histories, and cursors, reschedules a playing
  // session under the new presentation, and never changes the paused state.
  await propHooks(ctx, 60, 2000); // a LONG dwell: the first dot is in flight and the next two events still wait in the queue while the switch is exercised
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");

  // A three-event NON-routine story (inserted, failed, inserted) — presented
  // identically under both presentations. The chronologically FIRST event
  // has an animation path, so its long dot deterministically stalls the
  // chain while the other two events wait in the follow queue; the queue
  // snapshot below therefore cannot race a pathless event that the chain
  // advances through in one dwell step instead of one animation.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "failed", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1, reason: "peer unreachable" }),
    ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:01Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
    telReplica("gossipgrid-2", telPage(PROP_STREAM_C, [
      telEvent({ stream_id: PROP_STREAM_C, seq: 1, timestamp: "2026-12-04T12:00:03Z", node_id: "gossipgrid-2", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 1", 15000, "first event presented");
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 1", 2000, "dot in flight at the switch");

  // Snapshot the presentation-INDEPENDENT state before the switch.
  const histBefore = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  const cursorsBefore = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  const marksBefore = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  const queueBefore = (await propState(ctx)).queueCount;
  if (queueBefore !== 2) throw new Error("two events must wait in the follow queue: " + queueBefore);

  // Switch presentation with a REAL click WHILE the chain is playing.
  await realClickSelector(ctx, "#prop-presentation-detailed");

  // Nothing is stranded: the playing session reschedules and the pending
  // work presents under the new presentation.
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 3", 15000, "chain continued after the switch");
  await ctx.waitFor("document.querySelectorAll('#cv-prop-dots .cv-prop-dot').length === 0", 5000, "final animation settled");

  // Collection, histories, and cursors are untouched by the switch; the
  // already-presented marks are preserved (never re-presented, never erased).
  const histAfter = await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())");
  if (histAfter !== histBefore) throw new Error("the presentation switch changed the retained history");
  const cursorsAfter = await ctx.eval("JSON.stringify(window.GossipGridTelemetry.cursors())");
  if (cursorsAfter !== cursorsBefore) throw new Error("the presentation switch changed retrieval cursors");
  const marksAfter = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marksAfter.length !== 3 || JSON.stringify(marksAfter[0]) !== JSON.stringify(marksBefore[0])) {
    throw new Error("marks must be preserved across the switch: " + JSON.stringify(marksAfter));
  }

  // A PAUSED session stays paused across a switch — a presentation change
  // never silently resumes playback, and nothing advances while paused.
  await ctx.eval("window.GossipGridPropagation.pause()");
  await realClickSelector(ctx, "#prop-presentation-propagation");
  await sleep(400); // a wrongly rescheduled (stranded) session would act immediately; nothing may advance
  const st = await propState(ctx);
  if (st.playing) throw new Error("a presentation switch must not resume a paused session: " + JSON.stringify(st));
  if (st.presentedCount !== 3) throw new Error("a paused session advanced across a switch: " + st.presentedCount);
  if (st.presentation !== "propagation") throw new Error("switch back to Propagation failed: " + JSON.stringify(st));
  // The controls agree with the state they report.
  await propExpectControls(ctx, "paused after the switch-back", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: true, progress: "paused",
  });
});

scenario("prop.summary_is_deduplicated_and_authority_aware", async (ctx) => {
  // Stage 3C.2 §3: the compact summary deduplicates replica observations
  // through the ESTABLISHED identity resolution (a replica recorded under
  // its DNS alias is the SAME replica), buckets storage/insertion replicas
  // by authority (current vs historical vs unknown — a historical
  // observation is NEVER combined into apparent current-epoch coverage),
  // surfaces unresolved recording identities, and never claims verified
  // current storage (that remains Stage 3D scope). Counts come from the
  // retained selected-message history — independent of the presentation.
  const auth = { lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-1" };
  const alias = "gossipgrid-1." + CV_IDENTITY_SUFFIX; // established DNS alias of gossipgrid-1
  const aliasStream = "e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0";
  const unresolvedStream = "f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1";
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG, cluster_id: "cluster-1", epoch_id: "epoch-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 3, timestamp: "2026-12-04T12:00:03Z", kind: "gossip_delivery", outcome: "acknowledged", message_id: PROP_MSG, peer: "gossipgrid-1" }),
      telEvent({ stream_id: SEL_STREAM, seq: 4, timestamp: "2026-12-04T12:00:04Z", kind: "gossip_delivery", outcome: "failed", message_id: PROP_MSG, peer: "gossipgrid-2", attempt: 1, reason: "peer unreachable" }),
    ], { first_seq: 1, last_seq: 4, count: 4 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
      telEvent({ stream_id: PROP_STREAM_B, seq: 1, timestamp: "2026-12-04T12:00:05Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0", cluster_id: "cluster-1", epoch_id: "epoch-1" }),
      telEvent({ stream_id: PROP_STREAM_B, seq: 2, timestamp: "2026-12-04T12:00:06Z", node_id: "gossipgrid-1", kind: "gossip_inbound", outcome: "duplicate", message_id: PROP_MSG, peer: "gossipgrid-0", cluster_id: "cluster-1", epoch_id: "epoch-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 })),
    // The SAME replica recorded under its established DNS alias: a distinct
    // event, but NOT a distinct replica.
    telReplica(alias, telPage(aliasStream, [
      telEvent({ stream_id: aliasStream, seq: 1, timestamp: "2026-12-04T12:00:07Z", node_id: alias, kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0", cluster_id: "cluster-1", epoch_id: "epoch-1" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
    telReplica("gossipgrid-2", telPage(PROP_STREAM_C, [
      // Recorded under an EARLIER epoch: historical — never combined into
      // apparent current-epoch coverage.
      telEvent({ stream_id: PROP_STREAM_C, seq: 1, timestamp: "2026-12-04T12:00:08Z", node_id: "gossipgrid-2", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0", cluster_id: "cluster-1", epoch_id: "epoch-0" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
    // A recording identity that does not resolve to any rendered member:
    // surfaced as unresolved, never silently shaped into a count.
    telReplica("gossipgrid-99", telPage(unresolvedStream, [
      telEvent({ stream_id: unresolvedStream, seq: 1, timestamp: "2026-12-04T12:00:09Z", node_id: "gossipgrid-99", kind: "gossip_inbound", outcome: "inserted", message_id: PROP_MSG, peer: "gossipgrid-0" }),
    ], { first_seq: 1, last_seq: 1, count: 1 })),
  ], { authority: auth }) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.history().length === 9", 15000, "all events collected");

  const sum = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (!sum.available || sum.events !== 9) throw new Error("summary must cover all recorded events: " + JSON.stringify(sum));
  if (sum.attempts !== 1 || sum.acknowledged !== 1 || sum.duplicates !== 1 || sum.failed !== 1) {
    throw new Error("routine counts wrong: " + JSON.stringify(sum));
  }
  // Identity-resolution dedup: gossipgrid-1 recorded under its DNS alias is
  // the SAME replica. The storage replicas are gossipgrid-0 (stored),
  // gossipgrid-1 (inserted — the direct observation and the alias dedup into
  // ONE canonical replica), and gossipgrid-2 (the historical insertion): 3,
  // never 4. An unresolved alias would be counted as unresolved instead of
  // deduped — the unresolved === 1 check below pins that down.
  if (sum.storageReplicas !== 3) throw new Error("alias dedup failed: " + JSON.stringify(sum));
  // Authority buckets: the epoch-1 storage/insertion observations are
  // current; the epoch-0 observation is historical — NEVER part of the
  // current-epoch result.
  if (sum.currentReplicas !== 2 || sum.historicalReplicas !== 1 || sum.unknownReplicas !== 0) {
    throw new Error("authority buckets wrong: " + JSON.stringify(sum));
  }
  // The unresolved recording identity is surfaced, never silently counted.
  if (sum.unresolved !== 1) throw new Error("unresolved identity not surfaced: " + JSON.stringify(sum));

  // The RENDERED summary says the same thing, in words, near the topology.
  if (await ctx.eval("document.getElementById('prop-summary').hidden")) {
    throw new Error("summary must be visible for the selected message");
  }
  const text = await ctx.eval("document.getElementById('prop-summary').textContent");
  for (const phrase of ["2 current", "1 historical", "NOT verified current storage coverage",
      "Delivery attempts: 1", "Acknowledgments: 1", "Duplicate receptions: 1", "Failed deliveries: 1",
      "incl. 1 unresolved"]) {
    if (text.indexOf(phrase) < 0) {
      throw new Error("rendered summary missing " + JSON.stringify(phrase) + ": " + text);
    }
  }

  // The counts are independent of the presentation mode: switching to
  // Detailed traffic steps the routine events but changes NOTHING in the
  // summary or the retained history.
  await ctx.eval("window.GossipGridPropagation.setPresentation('detailed')");
  await ctx.waitFor("window.GossipGridPropagation.state().presentation === 'detailed'", 5000, "detailed active");
  await ctx.waitFor("window.GossipGridPropagation.state().presentedCount === 6", 15000, "all non-routine events presented under detailed");
  const sum2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (JSON.stringify(sum2) !== JSON.stringify(sum)) {
    throw new Error("the presentation mode changed the summary: " + JSON.stringify(sum2));
  }
  const histLen = await ctx.eval("window.GossipGridSelectedHistory.history().length");
  if (histLen !== 9) throw new Error("the presentation mode changed the retained history: " + histLen);
});

scenario("prop.summary_incomplete_history_remains_explicit", async (ctx) => {
  // Stage 3C.2 §3: when the available history is incomplete, the summary
  // says so — unavailable sources remain visible instead of silently
  // shaping the counts. The fixture mirrors the real producer: an
  // unreachable source is reported as a replica row with NO telemetry page
  // (internal/web/telemetry.go), and the aggregation counts it unavailable.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: telView([
      telReplica("gossipgrid-0", telPage(SEL_STREAM, [
        telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
      telReplica("gossipgrid-2", null,
        Object.assign({ observation_outcome: "unreachable" },
          { diagnostic_reason: "dial tcp 10.98.12.34:8443: connect: connection refused" })),
    ]),
  });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  // No message selected: the summary is hidden (nothing to summarize).
  if (!await ctx.eval("document.getElementById('prop-summary').hidden")) {
    throw new Error("the summary must be hidden when no message is selected");
  }
  const sum0 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (sum0.available) throw new Error("summary must report unavailable when nothing is selected: " + JSON.stringify(sum0));

  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-summary').hidden", 5000, "summary visible after selection");
  const sum = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (sum.unavailableSources !== 1 || sum.missingSources !== 0) {
    throw new Error("the unavailable source must be accounted: " + JSON.stringify(sum));
  }
  const text = await ctx.eval("document.getElementById('prop-summary').textContent");
  for (const phrase of ["History incomplete", "1 unavailable and 0 missing source(s)",
      "their histories are not included", "NOT verified current storage coverage"]) {
    if (text.indexOf(phrase) < 0) {
      throw new Error("rendered summary missing " + JSON.stringify(phrase) + ": " + text);
    }
  }
});

scenario("prop.routine_snapshot_replay_settles_naturally_and_syncs_controls", async (ctx) => {
  // Stage 3C.2 final-acceptance correction (reproduced defect 1):
  // propPresentNext consumes summarized routine events until the source is
  // exhausted. When that exhaustion happened INSIDE the presentation loop —
  // an entirely routine snapshot, or a snapshot whose final entries are
  // routine — the old code returned without scheduling anything: playback
  // remained playing=true with no timer and no animation frame, and the
  // controls kept offering "Pause" for a playback that had nothing left to
  // pause. Natural completion must settle the state AND keep the visible
  // and accessible controls synchronized with it.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: disabledTelView() });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared");

  // --- Case A: an ENTIRELY routine snapshot -----------------------------
  // Both retained events are routine (attempt + ack): the Propagation view
  // summarizes them without stepping, so the replay consumes the whole
  // snapshot inside one presentation call with nothing to animate and no
  // frame or timer left to settle it.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "acknowledged", message_id: PROP_MSG, peer: "gossipgrid-1" }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.eval("window.GossipGridTelemetry.reload()");
  await ctx.waitFor("window.GossipGridSelectedHistory.history().length === 2", 15000, "routine events collected");

  // Switch to REPLAY through the actual visible control. Settlement must
  // happen (the old code stranded playing=true here with nothing running),
  // and the settled state must be the honest completed state with the
  // controls agreeing with it.
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'",
    5000, "entirely routine replay settles naturally");
  const done = await propExpectControls(ctx, "entirely routine replay completion", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: false, progress: "replay complete",
  });
  if (done.st.snapshotCount !== 2 || done.st.cursor !== done.st.snapshotCount) {
    throw new Error("completion must mean the whole routine snapshot was consumed: " + JSON.stringify(done.st));
  }
  if (done.st.summarizedCount !== 2 || done.st.presentedCount !== 0) {
    throw new Error("routine events must be accounted as summaries, never silently dropped: " + JSON.stringify(done.st));
  }
  if (await ctx.eval("document.querySelectorAll('#cv-propagation .cv-prop-mark').length") !== 0) {
    throw new Error("routine events must draw no marks");
  }
  // Nothing is stranded: well past the dwell, a settled replay stays
  // settled — a stray timer or animation frame would have changed it.
  await sleep(300);
  const after = await propState(ctx);
  if (after.playing || after.pauseReason !== "replay-complete" ||
      after.summarizedCount !== 2 || after.presentedCount !== 0) {
    throw new Error("a settled routine replay must stay settled: " + JSON.stringify(after));
  }
  // The settled control stays operable: Play re-runs the same snapshot and
  // settles again instead of stranding playing=true.
  await ctx.eval("document.getElementById('prop-play').click()");
  await sleep(300);
  const restarted = await propState(ctx);
  if (restarted.playing || restarted.pauseReason !== "replay-complete") {
    throw new Error("restart on a routine-only snapshot must settle, not strand: " + JSON.stringify(restarted));
  }
  if (restarted.summarizedCount !== 2 || restarted.cursor !== restarted.snapshotCount) {
    throw new Error("the restarted routine replay must re-consume and re-account the snapshot: " + JSON.stringify(restarted));
  }

  // --- Case B: a snapshot whose FINAL entry is routine ---------------------
  // stored (story event) then attempted (routine): the last event is
  // consumed as a summary inside the dwell chain, so exhaustion happens
  // with no animation frame and no further presentation call to settle it.
  // A FRESH page isolates this case: the same stream:seq keys would be
  // deduplicated against Case A's history otherwise.
  await ctx.ctl({ cluster: healthy3(), telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
      telEvent({ stream_id: SEL_STREAM, seq: 2, timestamp: "2026-12-04T12:00:02Z", kind: "gossip_delivery", outcome: "attempted", message_id: PROP_MSG, peer: "gossipgrid-1", attempt: 1 }),
    ], { first_seq: 1, last_seq: 2, count: 2 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-panel').hidden", 5000, "panel prepared for routine ending");
  await realClickSelector(ctx, "#prop-mode-replay");
  await ctx.waitFor("window.GossipGridPropagation.state().pauseReason === 'replay-complete'",
    15000, "routine-ending replay settles after the dwell chain");
  const doneB = await propExpectControls(ctx, "routine-ending replay completion", {
    playing: false, text: "Play", aria: "Play playback", disabled: false,
    restartDisabled: false, progress: "replay complete",
  });
  if (doneB.st.snapshotCount !== 2 || doneB.st.cursor !== doneB.st.snapshotCount) {
    throw new Error("completion must mean the whole snapshot was consumed: " + JSON.stringify(doneB.st));
  }
  if (doneB.st.presentedCount !== 1 || doneB.st.summarizedCount !== 1) {
    throw new Error("the story event must be presented and the routine ending summarized: " + JSON.stringify(doneB.st));
  }
  // The presented story event is still accounted as a mark record (the
  // routine ending draws nothing and is only summarized).
  const marks = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.marks())"));
  if (marks.length !== 1 || marks[0].rep !== "stored") {
    throw new Error("only the stored event must carry a mark: " + JSON.stringify(marks));
  }
});

scenario("prop.summary_discloses_unretrieved_history_and_recorder_loss", async (ctx) => {
  // Stage 3C.2 final-acceptance correction (reproduced defect 2): the Live
  // summary must explicitly disclose unretrieved or incomplete history.
  // The old propComputeSummary reported retrievalIncomplete=false whenever
  // NO historical retrieval session existed — implying the collected
  // history was all there was. Recorder loss (events the server-side
  // recorders evicted or dropped before retention) is disclosed too,
  // aggregated from the same per-replica counters the telemetry panel uses.
  await propHooks(ctx, 30, 10);
  await ctx.ctl({ cluster: healthy3(), telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
    ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-summary').hidden", 5000, "summary visible after selection");

  // No retrieval session exists: the summary must say so explicitly instead
  // of implying the collected history is complete.
  const sum = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (!sum.retrievalIncomplete || !sum.historyNotRetrieved) {
    throw new Error("an unretrieved history must be disclosed as incomplete, never implied complete: " + JSON.stringify(sum));
  }
  if (sum.recorderLoss !== 0) {
    throw new Error("this fixture records no recorder loss: " + JSON.stringify(sum));
  }
  const text = await ctx.eval("document.getElementById('prop-summary').textContent");
  for (const phrase of ["History incomplete", "has not been retrieved from server", "NOT complete history"]) {
    if (text.indexOf(phrase) < 0) {
      throw new Error("rendered summary missing " + JSON.stringify(phrase) + ": " + text);
    }
  }

  // Recorder loss: the replica's recorder evicted 2 and dropped 1 events —
  // history that was never retained. The summary must disclose the total
  // instead of silently narrowing the counts to what survived.
  await ctx.ctl({ telemetry: telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
    ], { first_seq: 1, last_seq: 1, count: 1,
      counters: { recorded: 1, evicted_capacity: 2, evicted_age: 0, dropped_contention: 1, dropped_invalid: 0, by_kind: {} } }),
      { is_local: true, discovery_state: "local" }),
  ]) });
  await ctx.goto("/");
  await selWaitTelReady(ctx);
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-summary').hidden", 5000, "summary visible after the loss fixture");
  const sum2 = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (sum2.recorderLoss !== 3) {
    throw new Error("recorder loss must be aggregated from the replica counters, got " + JSON.stringify(sum2));
  }
  if (!sum2.retrievalIncomplete || !sum2.historyNotRetrieved) {
    throw new Error("the unretrieved-history disclosure must survive the loss fixture: " + JSON.stringify(sum2));
  }
  const text2 = await ctx.eval("document.getElementById('prop-summary').textContent");
  if (text2.indexOf("3 event(s) were lost by server-side recorders") < 0) {
    throw new Error("rendered summary must disclose recorder loss: " + text2);
  }
});

scenario("prop.summary_discloses_session_membership_gaps_and_source_issues", async (ctx) => {
  // Stage 3C.2 final-acceptance correction (reproduced defect 2, session
  // side): once a retrieval session EXISTS, the Live summary must reuse the
  // session's OWN accounting — creation-time membership gaps and per-source
  // terminal issues — instead of a single generic line. This fixture has a
  // member the aggregation cannot observe (gossipgrid-2 unreachable), so
  // the session's fixed source set can NEVER account for every member and
  // the summary must disclose exactly that. Mirrors the gap-scenario
  // pattern: cluster "error:500" keeps the topology piggyback from
  // consuming the scripted pages, so they are served only to the explicit
  // initial load and retrieve() calls, strictly in order.
  const snapshot = telView([
    telReplica("gossipgrid-0", telPage(SEL_STREAM, [
      telEvent({ stream_id: SEL_STREAM, seq: 1, timestamp: "2026-12-04T12:00:01Z", kind: "message_local", outcome: "stored", message_id: PROP_MSG }),
    ], { first_seq: 1, last_seq: 1, count: 1 }), { is_local: true, discovery_state: "local" }),
    telReplica("gossipgrid-2", null,
      Object.assign({ observation_outcome: "unreachable" },
        { diagnostic_reason: "dial tcp 10.98.12.34:8443: connect: connection refused" })),
  ]);
  // No propHooks here: this scenario presents NO playback marks or dots — it
  // exercises only the summary API and rendered text — and the error:500
  // cluster renders no topology nodes at all, so propArm's baseline wait
  // could never be satisfied. The mirrored gap scenarios likewise skip it.
  await ctx.ctl({ cluster: "error:500", telemetry: { mode: "script", views: [snapshot, snapshot] } });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 1", 8000, "initial snapshot");
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(PROP_MSG) + ")");
  await ctx.waitFor("!document.getElementById('prop-summary').hidden", 5000, "summary visible after selection");

  // Before retrieval: the not-retrieved disclosure is what applies — no
  // session exists, so no session accounting applies yet.
  const before = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (!before.historyNotRetrieved || before.retrievalIncomplete !== true) {
    throw new Error("pre-retrieval state must disclose unretrieved history: " + JSON.stringify(before));
  }
  if (before.membershipGaps.length !== 0 || before.retrievalIssues.length !== 0) {
    throw new Error("no session exists yet, so no session accounting applies: " + JSON.stringify(before));
  }

  // Retrieve through the EXISTING control: the session captures the
  // creation-time membership observation (one member unobservable) and the
  // fixed source set; gossipgrid-0 completes against its pinned target.
  await ctx.eval("document.getElementById('selmsg-retrieve').click()");
  await ctx.waitFor("!window.GossipGridSelectedHistory.stats().retrieving", 15000, "retrieval done");

  const sum = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridPropagation.summary())"));
  if (sum.historyNotRetrieved) {
    throw new Error("a session now exists — the not-retrieved disclosure must give way to the session accounting: " + JSON.stringify(sum));
  }
  if (!sum.retrievalIncomplete) {
    throw new Error("a session with an unobservable member must NOT be reported complete: " + JSON.stringify(sum));
  }
  if (sum.membershipGaps.length < 1) {
    throw new Error("the creation-time membership gap must be disclosed: " + JSON.stringify(sum));
  }
  let sawSourceIssue = false;
  for (const issue of sum.retrievalIssues) {
    if (issue.indexOf("gossipgrid-2") >= 0) sawSourceIssue = true;
  }
  if (!sawSourceIssue) {
    throw new Error("the unobservable source must be disclosed per-source: " + JSON.stringify(sum));
  }
  // The rendered summary carries the SAME accounting the API reports —
  // re-rendered when retrieval completes, never lagging behind the session.
  const text = await ctx.eval("document.getElementById('prop-summary').textContent");
  for (const phrase of ["membership coverage", "could not be observed", "gossipgrid-2"]) {
    if (text.indexOf(phrase) < 0) {
      throw new Error("rendered summary missing " + JSON.stringify(phrase) + ": " + text);
    }
  }
});

scenario("selmsg.live_selected_panel_shows_real_records_and_honest_unavailable", async (ctx) => {
  // Stage 3C.2 §5: the Live selected-message panel shows the message BODY,
  // origin replica, timestamp, and a compact confirmation status from the
  // EXISTING authenticated message data — safely rendered as text (no HTML
  // injection), bounded and scrollable for long bodies — plus the message ID
  // kept compact so it never dominates. When the record is not available
  // client-side, the panel says so honestly instead of guessing.
  const msgId = "01a24d12-2127-76aa-a29c-ca3787a14011";
  const submittedId = "01a24d12-2127-76aa-a29c-ca3787a14012";
  const unknownId = "01a24d12-2127-76aa-a29c-ca3787a140ff";
  // A body that is BOTH hostile markup and long enough to exceed the
  // bounded box — one fixture, both hazards.
  const hostileBody = "<b>bold?</b> <img src=x onerror=alert(1)> " + "L".repeat(4000);
  await ctx.ctl({
    cluster: healthy3(),
    telemetry: disabledTelView(),
    messages: { total: 1, messages: [
      { id: msgId, body: hostileBody, origin: "gossipgrid-1", created_at: "2026-12-04T12:00:00Z" },
    ] },
    msgPost: { mode: "ok", id: submittedId, body: "submitted detail fixture", origin: "gossipgrid-0", created_at: "2026-12-04T12:01:00Z" },
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#cv-nodes .cv-node').length === 3", 8000, "dashboard loads");
  await ctx.waitFor("document.querySelectorAll('#msg-list li').length === 1", 8000, "message list rendered");

  // A message from the server list: body, origin, timestamp, confirmation
  // status, and the compact ID — all from the existing authenticated data.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(msgId) + ")");
  await ctx.waitFor("!document.getElementById('live-selected-body').hidden", 5000, "body visible");
  const rendered = JSON.parse(await ctx.eval(
    "JSON.stringify({" +
    " body: document.getElementById('live-selected-body').textContent," +
    " bodyOverflowY: getComputedStyle(document.getElementById('live-selected-body')).overflowY," +
    " bodyScrolls: document.getElementById('live-selected-body').scrollHeight > document.getElementById('live-selected-body').clientHeight," +
    " innerElements: document.getElementById('live-selected-body').querySelectorAll('img, script, b, iframe').length," +
    " meta: document.getElementById('live-selected-meta').textContent," +
    " id: document.getElementById('live-selected-id').textContent," +
    " idFont: parseFloat(getComputedStyle(document.getElementById('live-selected-id')).fontSize)," +
    " bodyFont: parseFloat(getComputedStyle(document.getElementById('live-selected-body')).fontSize)," +
    " noteHidden: document.getElementById('live-selected-note').hidden })"));
  if (rendered.body !== hostileBody) {
    throw new Error("the body must render as EXACT text: " + JSON.stringify(rendered.body.slice(0, 80)));
  }
  if (rendered.innerElements !== 0) {
    throw new Error("message markup was parsed into real elements: " + rendered.innerElements);
  }
  // Long bodies stay bounded and scrollable inside the panel.
  if (rendered.bodyOverflowY !== "auto" || !rendered.bodyScrolls) {
    throw new Error("a long body must scroll inside a bounded box: " + JSON.stringify(rendered));
  }
  if (rendered.meta.indexOf("from gossipgrid-1") < 0) {
    throw new Error("meta must name the origin replica: " + rendered.meta);
  }
  if (rendered.meta.indexOf("in server list") < 0) {
    throw new Error("meta must carry the compact confirmation status: " + rendered.meta);
  }
  if (rendered.meta.indexOf("unknown timestamp") >= 0) {
    throw new Error("the record has a timestamp — meta must show it: " + rendered.meta);
  }
  if (rendered.id !== msgId) throw new Error("the full message ID must stay inspectable: " + rendered.id);
  if (!(rendered.idFont < rendered.bodyFont)) {
    throw new Error("the message ID must not dominate the panel: id " + rendered.idFont + " vs body " + rendered.bodyFont);
  }
  if (!rendered.noteHidden) throw new Error("the unavailable note must stay hidden for a known record");

  // An unknown message: honest unavailable state — the ID and recorded
  // history are still tracked; only the details are not available.
  await ctx.eval("window.GossipGridSelectedHistory.select(" + JSON.stringify(unknownId) + ")");
  await ctx.waitFor("!document.getElementById('live-selected-note').hidden", 5000, "unavailable note visible");
  const unknown = JSON.parse(await ctx.eval(
    "JSON.stringify({" +
    " note: document.getElementById('live-selected-note').textContent," +
    " bodyHidden: document.getElementById('live-selected-body').hidden," +
    " metaHidden: document.getElementById('live-selected-meta').hidden," +
    " id: document.getElementById('live-selected-id').textContent })"));
  if (unknown.note.indexOf("Message details unavailable") < 0) {
    throw new Error("the note must state the honest unavailable state: " + unknown.note);
  }
  if (!unknown.bodyHidden || !unknown.metaHidden) {
    throw new Error("body/meta must stay hidden for an unknown record: " + JSON.stringify(unknown));
  }
  if (unknown.id !== unknownId) throw new Error("the ID must still be tracked: " + unknown.id);

  // A freshly submitted message: the confirmation status reflects the
  // VALIDATED acknowledgment (existing authenticated data, never a
  // propagation claim).
  await ctx.eval(
    "(function(){ var ta = document.getElementById('msg-body');" +
    " ta.value = 'submitted detail fixture';" +
    " document.getElementById('msg-form').requestSubmit(); })()");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === " + JSON.stringify(submittedId), 8000, "submission selected");
  await ctx.waitFor("document.getElementById('live-selected-body').textContent === 'submitted detail fixture'", 5000, "submitted body visible");
  const submitted = await ctx.eval("document.getElementById('live-selected-meta').textContent");
  if (submitted.indexOf("server-confirmed") < 0) {
    throw new Error("a validated submission must show the server-confirmed status: " + submitted);
  }
  if (submitted.indexOf("from gossipgrid-0") < 0) {
    throw new Error("the submitted origin must be shown: " + submitted);
  }
});

// Boundary Condition Regression Tests (2026-12-10)
// These test the three independently reproduced boundary conditions.

scenario("live.auto_retrieval_budget_during_slot_wait_reports_budget_not_not_retrieved", async (ctx) => {
  // BC1 regression: when the automatic budget expires while waiting for the
  // shared request slot, BEFORE a retrieval session exists, the outcome must
  // be "budget_exhausted" — NOT "not_retrieved". The actual run termination
  // reason is preserved independently of whether a retrieval session exists.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "budget-during-slot-wait test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    // Slow telemetry: the live poll will hold the slot for 3 seconds.
    telemetry: { mode: "slow", ms: 3000, fixture: selBuildStream(10, { 3: msgId })[0] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 20000, "initial snapshot loaded");
  // Start a live poll that owns the slot for ~3 s.
  await ctx.eval("window.GossipGridTelemetry.reload();");
  // Set a very short budget (100 ms) — it will expire while waiting for the slot.
  await ctx.eval("window.GossipGridTestHooks = { selMsgAutoBudgetMs: 100 };");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // The run should enter waiting state (slot is occupied by the live poll).
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'waiting'", 5000, "waiting for slot");
  // Wait for the budget to expire (100 ms) and the run to stop.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'budget_exhausted'", 10000, "budget exhausted during wait");
  // Verify the outcome is budget_exhausted, NOT not_retrieved.
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state !== "budget_exhausted") {
    throw new Error("budget expiry during slot wait must report budget_exhausted, not " + outcome.state);
  }
  if (outcome.state === "not_retrieved") {
    throw new Error("budget expiry must NOT be misreported as not_retrieved");
  }
  // Verify Retry is offered ( meaningful control when no resumable session exists).
  if (await ctx.eval("document.getElementById('live-retrieve').hidden")) {
    throw new Error("Retry must be offered after budget expiry during slot wait");
  }
});

scenario("live.auto_retrieval_obsolete_waiter_does_not_corrupt_new_run", async (ctx) => {
  // BC2 regression: an obsolete waiter's timeout must NOT alter a newer run's
  // shared state. All shared-state mutations are guarded by run identity.
  // Obsolete waiters are cancelled immediately rather than accumulating.
  const msgId = SEL_MSG_A;
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "obsolete-waiter test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    // Slow telemetry: the live poll will hold the slot for 5 seconds.
    telemetry: { mode: "slow", ms: 5000, fixture: selBuildStream(10, { 3: msgId, 7: msgId })[0] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await disableAutoRefresh(ctx);
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 20000, "initial snapshot loaded");
  // Start a live poll that owns the slot for ~5 s.
  await ctx.eval("window.GossipGridTelemetry.reload();");
  // Start the first automatic run with a budget that will expire during the wait.
  await ctx.eval("window.GossipGridTestHooks = { selMsgAutoBudgetMs: 200 };");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // Wait for the first run to enter waiting state.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'waiting'", 5000, "first run waiting");
  // Cancel the first run (this should immediately cancel its waiter).
  await ctx.eval("window.GossipGridSelectedHistory.deselect();");
  await ctx.waitFor("window.GossipGridSelectedHistory.selected() === ''", 2000, "deselected");
  // Immediately restart the same message with a fresh, longer budget.
  await ctx.eval("window.GossipGridTestHooks = { selMsgAutoBudgetMs: 10000 };");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated again");
  // The new run should enter waiting state (slot still occupied by the live poll).
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'waiting'", 5000, "new run waiting");
  // Wait for the live poll to release the slot (5 s). The new run should
  // then retrieve successfully. The obsolete waiter from the first run should
  // have been cancelled immediately and must NOT corrupt the new run's state.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'complete'", 20000, "new run completed after slot freed");
  // Verify the retrieval completed successfully.
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state !== "complete") {
    throw new Error("new run must complete successfully, got: " + outcome.state);
  }
  // Verify the history was retrieved.
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  const seqs = hist.map((h) => h.event.seq).sort((a, b) => a - b);
  if (seqs.join(",") !== "3,7") throw new Error("retrieval merge failed: " + JSON.stringify(seqs));
});

scenario("live.retrieval_outcome_empty_with_gap_source_is_partial_not_empty", async (ctx) => {
  // BC3 regression: an empty matching-event history with a terminal source
  // status of "gap" must be classified as "partial" — NOT "empty". Retrieval
  // completeness is checked before concluding an empty outcome. Explicit
  // disclosure of gaps is preserved even when zero matching events were retrieved.
  const msgId = SEL_MSG_A;
  // Create a stream with events that do NOT match the selected message, but
  // with gap_before_cursor=true to simulate a history gap.
  const events = [];
  for (let s = 1; s <= 10; s++) events.push(selEv(s, "unrelated-" + s));
  const snapshot = telView([telReplica("gossipgrid-0",
    selPage(events.slice(), { first: 1, last: 10, count: 10 }),
    { is_local: true, discovery_state: "local" })]);
  const gapPage = telView([telReplica("gossipgrid-0",
    selPage(events.slice(), { first: 1, last: 10, count: 10 }, { gap_before_cursor: true }))]);
  await ctx.ctl({
    cluster: "error:500",
    messages: { total: 1, messages: [
      { id: msgId, body: "empty-with-gap test", origin: "gossipgrid-0", created_at: "2026-12-04T12:00:00Z" },
    ] },
    telemetry: { mode: "script", views: [snapshot, gapPage] },
    resetCounters: true,
  });
  await ctx.goto("/");
  await ctx.waitFor("document.querySelectorAll('#tel-events tr').length === 10", 8000, "initial snapshot loaded");
  await liveViewPropagationClick(ctx, 1);
  await ctx.waitFor(liveTabActiveExpr, 5000, "Live tab activated");
  // Wait for the retrieval to complete.
  await ctx.waitFor("window.GossipGridSelectedHistory.retrievalOutcome().state === 'partial'", 15000, "partial outcome (gap with empty history)");
  // Verify the outcome is "partial", NOT "empty".
  const outcome = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.retrievalOutcome())"));
  if (outcome.state !== "partial") {
    throw new Error("empty history with gap source must be partial, not " + outcome.state);
  }
  if (outcome.state === "empty") {
    throw new Error("empty history with gap source must NOT be classified as empty");
  }
  // Verify the status text discloses the incomplete source outcome.
  const statusText = await ctx.eval("document.getElementById('live-retrieval-status').textContent");
  if (statusText.indexOf("incomplete outcomes") < 0 && statusText.indexOf("gap") < 0) {
    throw new Error("the outcome must disclose the gap: " + JSON.stringify(statusText));
  }
  // Verify the source status is "gap".
  const s = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.stats())"));
  if (s.retrieveSourceStatus["gossipgrid-0"] !== "gap") {
    throw new Error("the source status must stay 'gap': " + JSON.stringify(s.retrieveSourceStatus));
  }
  // Verify the history is indeed empty.
  const hist = JSON.parse(await ctx.eval("JSON.stringify(window.GossipGridSelectedHistory.history())"));
  if (hist.length !== 0) throw new Error("history must be empty: " + hist.length);
  // Verify the retrieval is not marked complete.
  if (s.retrieveComplete) throw new Error("a gap must never be reported complete: " + JSON.stringify(s));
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
  // Stage 3C: scenarios that need CDP-level emulation (e.g.
  // prefers-reduced-motion) use these directly.
  ctx.cdp = cdp;
  ctx.sessionId = page.sessionId;

  const results = [];
  try {
    for (const s of scenarios) {
      // A propagation scenario that fails before its navigation could leave a
      // declared arm config pending; clear it so it never leaks into the next
      // scenario's goto (which would otherwise wait for a topology baseline).
      ctx.propArmConfig = null;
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