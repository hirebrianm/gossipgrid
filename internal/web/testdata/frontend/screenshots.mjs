#!/usr/bin/env node
// GossipGrid frontend visual-acceptance screenshot tool (Milestone 6B Stage 1,
// extended for Stage 3B and Stage 3C/3C.2).
//
// Captures the acceptance scenarios of real headless Chrome rendering the
// REAL static assets (internal/web/static) against SYNTHETIC fixture data.
// Every screenshot is badged "SYNTHETIC FIXTURE DATA" so it can never be
// mistaken for a live-cluster observation.
//
// Zero npm dependencies: Node >= 22 built-ins plus the DevTools protocol.
// Prerequisites: node, google-chrome/chromium (CHROME_PATH /
// GOSSIPGRID_CHROME override).
//
// Usage: node screenshots.mjs --out DIR [--chrome PATH]

import { createServer } from "node:http";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { CDP, findChrome, launchChrome, openPage, sleep } from "./cdp.mjs";
import {
  CV_IDENTITY_SUFFIX, cvFixture, healthy3, healthy5, localReplica, remoteReplica,
  telEvent, telPage, telReplica, telView,
} from "./fixtures.mjs";

const scriptDir = dirname(fileURLToPath(import.meta.url));
const staticDir = join(scriptDir, "..", "..", "static");

function arg(name, def) {
  const i = process.argv.indexOf("--" + name);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : def;
}
const outDir = arg("out", null);
const chromeArg = arg("chrome", null);
if (!outDir) {
  console.error("usage: screenshots.mjs --out DIR");
  process.exit(2);
}
mkdirSync(outDir, { recursive: true });

const BADGE = "SYNTHETIC FIXTURE DATA — frontend acceptance screenshot (not a live cluster)";

// --- Fixture scenarios ------------------------------------------------------

const missingReplicaFixture = () => cvFixture([
  localReplica(),
  remoteReplica("gossipgrid-1"),
  remoteReplica("gossipgrid-2"),
  remoteReplica("gossipgrid-3"),
  remoteReplica("gossipgrid-4", {
    discovery_state: "missing",
    observation_outcome: "missing_discovery",
    diagnostic_reason: "replica is expected but not discovered; no dial address available",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
], { epoch_consistency: "unknown" });

const localBlockedFixture = () => cvFixture([
  localReplica(),
  remoteReplica("gossipgrid-1"),
  remoteReplica("gossipgrid-2", {
    observation_outcome: "local_blocked",
    diagnostic_reason: "local authorization blocked the request: peer observation budget exhausted",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
], { epoch_consistency: "unknown" });

const mixedLifecycleFixture = () => cvFixture([
  localReplica(),
  remoteReplica("gossipgrid-1", { lifecycle_state: "READY", ready: true }),
  remoteReplica("gossipgrid-2", { lifecycle_state: "DEGRADED", ready: false }),
  remoteReplica("gossipgrid-3", { lifecycle_state: "SYNCING", ready: false }),
  remoteReplica("gossipgrid-4", { lifecycle_state: "RECOVERY_REQUIRED", ready: false }),
  remoteReplica("gossipgrid-5", {
    observation_outcome: "unreachable", diagnostic_reason: "network failure: connection refused",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
  remoteReplica("gossipgrid-6", {
    observation_outcome: "local_blocked", diagnostic_reason: "peer TLS is disabled on this replica; remote status observation unavailable",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
  remoteReplica("gossipgrid-7", {
    observation_outcome: "peer_rejected", diagnostic_reason: "peer rejected the status request (HTTP 409)",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
  remoteReplica("gossipgrid-8", {
    observation_outcome: "invalid_response", diagnostic_reason: "invalid or incompatible response: decoding peer status: unexpected token",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
  remoteReplica("gossipgrid-9", {
    discovery_state: "missing", observation_outcome: "missing_discovery",
    diagnostic_reason: "replica is expected but not discovered; no dial address available",
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "", observed_at: "",
  }),
  remoteReplica("gossipgrid-10", {
    lifecycle_state: "", metadata_present: false, lifecycle_authorized: null, ready: null,
    cluster_id: "", epoch_id: "", generation: 0, version: "v0.1.0-test",
  }),
], { epoch_consistency: "unknown", discovery_mode: "static" });

const bigFixture = () => {
  const reps = [localReplica()];
  for (let i = 1; i <= 26; i++) reps.push(remoteReplica("gossipgrid-" + i));
  return cvFixture(reps);
};

// --- Telemetry fixtures (Milestone 6B Stage 3B) ------------------------------
// Shape mirrors GET /api/telemetry exactly as internal/web/telemetry.go and
// internal/telemetry.Page serialize it. Identities are synthetic test data.

const TEL_STREAM = "0123456789abcdef0123456789abcdef";
const TEL_MSG = "01a24d12-2127-76aa-a29c-ca3787a13629";

// The documented authority context: lifecycle protection enabled with an
// established cluster/epoch, so the authority column classifies events as
// current / historical / unknown instead of always "lifecycle-disabled".
const TEL_AUTHORITY = {
  lifecycle_enabled: true, cluster_id: "cluster-1", epoch_id: "epoch-1",
};

const telEv = (seq, kind, outcome, extra = {}) => telEvent(Object.assign({
  stream_id: TEL_STREAM,
  seq,
  timestamp: "2026-12-04T12:00:0" + (seq % 10) + "Z",
  kind,
  outcome,
}, extra));

// Healthy telemetry: every documented event category represented, one peer
// recorded under its full DNS identity (the Stage 3B alias-resolution case),
// and ordinary gossip/anti-entropy events that honestly report UNKNOWN
// authority because no epoch context is established for them.
const telHealthyFixture = () => telView([
  telReplica("gossipgrid-0", telPage(TEL_STREAM, [
    telEv(1, "message_local", "stored", { message_id: TEL_MSG, counts: { inserted: 1 } }),
    telEv(2, "gossip_delivery", "acked", { peer: "gossipgrid-2." + CV_IDENTITY_SUFFIX, counts: { delivered: 1 } }),
    telEv(3, "gossip_inbound", "inserted", { peer: "gossipgrid-3." + CV_IDENTITY_SUFFIX, message_id: TEL_MSG }),
    telEv(4, "antientropy", "partial", { peer: "gossipgrid-1", counts: { inventoried: 40, missing: 2, fetched: 2, inserted: 1 } }),
    telEv(5, "bootstrap", "progress", { counts: { pages_completed: 1, records_retained: 120 } }),
    telEv(6, "lifecycle", "transition", { prev_state: "SYNCING", new_state: "READY", reason: "initial sync complete" }),
    telEv(7, "initial_sync", "completed", { counts: { records_retained: 512 } }),
  ], { first_seq: 1, last_seq: 7, count: 7 }), { is_local: true, discovery_state: "local" }),
  telReplica("gossipgrid-1", telPage(TEL_STREAM, [
    telEv(11, "gossip_inbound", "duplicate", { peer: "gossipgrid-0" }),
    telEv(12, "message_local", "stored", { message_id: TEL_MSG }),
  ], { first_seq: 1, last_seq: 12, count: 12 })),
], { authority: TEL_AUTHORITY });

// Telemetry with a genuine collection FAILURE (a reported history gap) and a
// routine ACCOUNTING note (a fresh snapshot that intentionally omitted older
// retained history). Used for the compact-summary acceptance captures.
const telIssuesFixture = () => telView([
  telReplica("gossipgrid-0", telPage(TEL_STREAM, [
    telEv(8, "gossip_delivery", "failed", { peer: "gossipgrid-4." + CV_IDENTITY_SUFFIX, reason: "peer unreachable" }),
    telEv(9, "gossip_inbound", "inserted", { peer: "gossipgrid-1", message_id: TEL_MSG }),
    telEv(10, "antientropy", "partial", { peer: "gossipgrid-2", counts: { inventoried: 18, missing: 0, fetched: 3, inserted: 3 } }),
  ], { first_seq: 1, last_seq: 34, count: 34, gap_before_cursor: true, has_more: true }),
    { is_local: true, discovery_state: "local" }),
], { authority: TEL_AUTHORITY, partial_aggregation: true, unavailable_count: 1 });

// --- Propagation playback fixture (Milestone 6B Stage 3C) --------------------
// The same recorded propagation story the behavioral suite verifies, served as
// a fixed telemetry view: origin storage, an outbound delivery attempt, a
// confirmed insertion at the receiver, a duplicate reception, a validated
// acknowledgment, and a failed delivery — across two replica streams. Peer
// semantics honour the documented producers: gossip_delivery is recorded by
// the SENDING replica (peer = intended destination), gossip_inbound by the
// RECEIVING replica (peer = the authenticated immediate sender). All
// identities are synthetic test data.
const PROP_STREAM_B = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6";

const propEv = (streamId, seq, ts, kind, outcome, extra = {}) => telEvent(Object.assign({
  stream_id: streamId,
  seq,
  timestamp: ts,
  kind,
  outcome,
  message_id: TEL_MSG,
}, extra));

const telPropagationFixture = () => telView([
  telReplica("gossipgrid-0", telPage(TEL_STREAM, [
    propEv(TEL_STREAM, 1, "2026-12-04T12:00:01Z", "message_local", "stored", { counts: { inserted: 1 } }),
    propEv(TEL_STREAM, 2, "2026-12-04T12:00:02Z", "gossip_delivery", "attempted", { peer: "gossipgrid-1", attempt: 1 }),
    propEv(TEL_STREAM, 4, "2026-12-04T12:00:04Z", "gossip_delivery", "acknowledged", { peer: "gossipgrid-1" }),
    propEv(TEL_STREAM, 6, "2026-12-04T12:00:06Z", "gossip_delivery", "failed", { peer: "gossipgrid-2", attempt: 1, reason: "peer unreachable" }),
  ], { first_seq: 1, last_seq: 6, count: 6 }), { is_local: true, discovery_state: "local" }),
  telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
    propEv(PROP_STREAM_B, 1, "2026-12-04T12:00:03Z", "gossip_inbound", "inserted", { peer: "gossipgrid-0" }),
    propEv(PROP_STREAM_B, 2, "2026-12-04T12:00:05Z", "gossip_inbound", "duplicate", { peer: "gossipgrid-0" }),
  ], { first_seq: 1, last_seq: 2, count: 2 })),
], { authority: TEL_AUTHORITY });

// Dense five-replica propagation fixture (Stage 3C playback-correction
// acceptance): numerous attempts, acknowledgments, insertions, and
// duplicates — four marks on EACH shared edge (the exact dense case whose
// overlapping attempt/insertion and acknowledgment/duplicate labels the
// visual review reported), on the healthy 5-replica topology. Fractional
// timestamps exercise the numeric chronological merge. All identities are
// synthetic test data.
const PROP_STREAM_C = "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8";

const telPropagationDenseFixture = () => telView([
  telReplica("gossipgrid-0", telPage(TEL_STREAM, [
    propEv(TEL_STREAM, 1, "2026-12-04T12:00:01Z", "message_local", "stored", { counts: { inserted: 1 } }),
    propEv(TEL_STREAM, 2, "2026-12-04T12:00:02Z", "gossip_delivery", "attempted", { peer: "gossipgrid-1", attempt: 1 }),
    propEv(TEL_STREAM, 3, "2026-12-04T12:00:03Z", "gossip_delivery", "attempted", { peer: "gossipgrid-2", attempt: 1 }),
    propEv(TEL_STREAM, 4, "2026-12-04T12:00:04Z", "gossip_delivery", "acknowledged", { peer: "gossipgrid-1" }),
    propEv(TEL_STREAM, 5, "2026-12-04T12:00:05Z", "gossip_delivery", "acknowledged", { peer: "gossipgrid-2" }),
  ], { first_seq: 1, last_seq: 5, count: 5 }), { is_local: true, discovery_state: "local" }),
  telReplica("gossipgrid-1", telPage(PROP_STREAM_B, [
    propEv(PROP_STREAM_B, 1, "2026-12-04T12:00:02.500Z", "gossip_inbound", "inserted", { peer: "gossipgrid-0" }),
    propEv(PROP_STREAM_B, 2, "2026-12-04T12:00:04.500Z", "gossip_inbound", "duplicate", { peer: "gossipgrid-0" }),
  ], { first_seq: 1, last_seq: 2, count: 2 })),
  telReplica("gossipgrid-2", telPage(PROP_STREAM_C, [
    propEv(PROP_STREAM_C, 1, "2026-12-04T12:00:03.500Z", "gossip_inbound", "inserted", { peer: "gossipgrid-0" }),
    propEv(PROP_STREAM_C, 2, "2026-12-04T12:00:05.500Z", "gossip_inbound", "duplicate", { peer: "gossipgrid-0" }),
  ], { first_seq: 1, last_seq: 2, count: 2 })),
], { authority: TEL_AUTHORITY });

// --- Stub server (static assets + switchable fixture API) -------------------

let currentFixture = healthy5();
let currentTelemetry = telHealthyFixture();
// Switchable confirmed-message list fixture (Stage 3C.1 tab captures): the
// Messages tab renders these rows, and row selection produces the visible
// selected-row feedback and the "View propagation in Live" navigation.
let currentMessages = { total: 0, messages: [] };

// The Messages-tab acceptance fixture: three synthetic confirmed messages.
// Identities and bodies are clearly test data.
const tabMessagesFixture = () => ({
  total: 3,
  messages: [
    {
      id: "019c0f1e-6c0a-7c00-8000-0000000000a1",
      body: "synthetic acceptance message A — cluster convergence checkpoint",
      origin: "gossipgrid-0",
      created_at: "2026-12-04T12:00:00Z",
    },
    {
      id: "019c0f1e-6c0a-7c00-8000-0000000000a2",
      body: "synthetic acceptance message B — anti-entropy reconciliation probe",
      origin: "gossipgrid-2",
      created_at: "2026-12-04T11:58:30Z",
    },
    {
      id: "019c0f1e-6c0a-7c00-8000-0000000000a3",
      body: "synthetic acceptance message C — lifecycle transition notice",
      origin: "gossipgrid-1",
      created_at: "2026-12-04T11:57:00Z",
    },
  ],
});

const DIAGNOSTICS = {
  node_id: "gossipgrid-0", version: "v0.1.0-test", ready: true,
  fips_module: "none", fips_enabled: false,
  lifecycle_enabled: true, lifecycle_state: "READY", lifecycle_reason: "",
  peer_tls_enabled: true, peer_cert_fingerprint: "aabbccdd", peer_reload_count: 0,
  auth_enabled: true, credential_state: "active", credential_generation: 1,
  peer_count: 4, expected_replicas: 5, discovery_stale: false,
  peers: [
    { identity: "gossipgrid-1", state: "found" },
    { identity: "gossipgrid-2", state: "found" },
    { identity: "gossipgrid-3", state: "found" },
    { identity: "gossipgrid-4", state: "found" },
  ],
};

const CONTENT_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
};

const server = createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  const send = (code, type, body) => {
    res.writeHead(code, { "Content-Type": type });
    res.end(body);
  };
  if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
    return send(200, CONTENT_TYPES[".html"], readFileSync(join(staticDir, "index.html")));
  }
  if (req.method === "GET" && url.pathname === "/login") {
    return send(200, CONTENT_TYPES[".html"], readFileSync(join(staticDir, "login.html")));
  }
  if (req.method === "GET" && (url.pathname === "/app.js" || url.pathname === "/styles.css")) {
    const ext = url.pathname.slice(url.pathname.lastIndexOf("."));
    return send(200, CONTENT_TYPES[ext], readFileSync(join(staticDir, url.pathname.slice(1))));
  }
  if (req.method === "GET" && url.pathname === "/api/clusterview") {
    return send(200, "application/json", JSON.stringify(currentFixture));
  }
  if (req.method === "GET" && url.pathname === "/api/telemetry") {
    // The stub ignores the incremental cursor parameters: every request
    // re-serves the current fixture, exactly as a bounded ring with no new
    // events would.
    return send(200, "application/json", JSON.stringify(currentTelemetry));
  }
  if (req.method === "GET" && url.pathname === "/api/diagnostics") {
    return send(200, "application/json", JSON.stringify(DIAGNOSTICS));
  }
  if (req.method === "GET" && url.pathname === "/api/messages") {
    return send(200, "application/json", JSON.stringify(currentMessages));
  }
  if (req.method === "POST" && url.pathname === "/login") {
    // Always reject: the invalid-password acceptance scenario.
    return send(401, "application/json", JSON.stringify({ error: "authentication required" }));
  }
  if (req.method === "POST" && url.pathname === "/api/messages") {
    return send(201, "application/json", JSON.stringify({ id: "m1" }));
  }
  return send(404, "text/plain", "not found");
});

await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const serverUrl = "http://127.0.0.1:" + server.address().port;

// --- Capture helpers ---------------------------------------------------------

const manifest = [];

async function waitFor(page, expr, timeoutMs = 10000, what) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    let v = false;
    try {
      v = await page.evalJs("(function(){ try { return !!(" + expr + "); } catch (e) { return false; } })()");
    } catch { /* navigating */ }
    if (v) return;
    if (Date.now() > deadline) throw new Error("timeout waiting for: " + (what || expr));
    await sleep(50);
  }
}

async function injectBadge(page) {
  await page.evalJs(
    "(function(){ var old = document.getElementById('__fixture-badge'); if (old) old.remove();" +
    " var d = document.createElement('div'); d.id = '__fixture-badge';" +
    " d.textContent = " + JSON.stringify(BADGE) + ";" +
    " d.style.cssText = 'position:fixed;top:6px;left:6px;z-index:2147483647;background:#111827;color:#f9fafb;font:600 11px -apple-system,BlinkMacSystemFont,sans-serif;padding:4px 10px;border-radius:6px;';" +
    " document.body.appendChild(d); })()");
}

async function shot(page, name, description, opts = {}) {
  await sleep(200); // let rendering settle
  const path = join(outDir, name);
  await page.screenshot(path, opts);
  manifest.push({
    file: name, description,
    framing: opts.fullPage ? "full page" : "viewport",
    data: "synthetic fixture (not a live cluster)",
  });
  console.error("captured " + name);
}

// setPresentationMode selects the Stage 3C.2 presentation mode through its
// ACTUAL control button — the same control a real user operates — and waits
// for the playback state to reflect the selection.
async function setPresentationMode(page, presentation) {
  const btnId = presentation === "detailed" ?
    "prop-presentation-detailed" : "prop-presentation-propagation";
  await page.evalJs("document.getElementById('" + btnId + "').click()");
  await waitFor(page,
    "window.GossipGridPropagation.state().presentation === '" + presentation + "'",
    5000, presentation + " presentation mode");
}

// drivePropagationReplay selects the story message and drives the bounded
// replay to completion DETERMINISTICALLY (the step() presentation seam, no
// wall-clock timing) in the given presentation mode, then waits for the
// expected number of drawn marks: "detailed" steps and draws EVERY recorded
// event (origin storage ring, attempt/insertion/duplicate/ack/failed paths
// and rings, and their text labels); "propagation" (the Stage 3C.2 default)
// steps only the substantive observations and summarizes the routine
// attempt/acknowledgment/duplicate events. The caller passes the mark count
// the fixture's story produces in that mode.
async function drivePropagationReplay(page, presentation, expectedMarks) {
  // Deterministic presentation pacing for the capture (never the real
  // 700ms/600ms defaults): the frame content is timing-independent.
  await page.evalJs("window.GossipGridTestHooks = { propStepMs: 1, propAnimMs: 1 };");
  await page.evalJs("window.GossipGridSelectedHistory.select(" + JSON.stringify(TEL_MSG) + ")");
  await waitFor(page, "!document.getElementById('prop-panel').hidden", 5000, "propagation panel");
  // The presentation MUST be selected BEFORE the replay starts: setMode
  // ("replay") auto-plays the snapshot under the ACTIVE presentation, and
  // setMode clears the marks. A routine event consumed as summarized under
  // the default Propagation view stays consumed — the presentation switch
  // preserves consumption by contract (already-presented observations are
  // never erased or re-presented) — so switching AFTER the replay starts
  // would leave a Detailed-traffic capture permanently missing that event.
  await setPresentationMode(page, presentation);
  await page.evalJs("window.GossipGridPropagation.setMode('replay')");
  await waitFor(page, "window.GossipGridPropagation.state().mode === 'replay'", 5000, "replay mode");
  await page.evalJs(
    "(function(){ window.GossipGridPropagation.pause();" +
    " for (var i = 0; i < 60; i++) { if (window.GossipGridPropagation.step() === null) break; } })()");
  await waitFor(page,
    "document.querySelectorAll('#cv-propagation .cv-prop-mark').length === " + expectedMarks,
    5000, expectedMarks + " propagation marks drawn");
}

// --- Main --------------------------------------------------------------------

const chromePath = chromeArg || findChrome();
if (!chromePath) {
  console.error("no Chrome/Chromium binary found (set CHROME_PATH or GOSSIPGRID_CHROME)");
  process.exit(2);
}
const { wsUrl, cleanup } = await launchChrome(chromePath);
const cdp = await CDP.connect(wsUrl);
const page = await openPage(cdp);

const LIGHT = [{ name: "prefers-color-scheme", value: "light" }];
const DARK = [{ name: "prefers-color-scheme", value: "dark" }];
const NARROW = { width: 390, height: 844, deviceScaleFactor: 2, mobile: true };

try {
  // Anchor on the origin. Headless Chrome's default color scheme is
  // environment-dependent (dark on some machines), so pin light explicitly
  // for the main scenarios; 08a/08b capture the theme pair deliberately.
  await page.navigate(serverUrl + "/");
  await cdp.send("Emulation.setEmulatedMedia", { features: LIGHT }, page.sessionId);

  const dashboard = async (name, description, fixture, expectedNodes, opts = {}) => {
    currentFixture = fixture;
    if (opts.telemetry !== undefined) currentTelemetry = opts.telemetry;
    if (opts.messages !== undefined) currentMessages = opts.messages;
    if (opts.metrics) {
      await cdp.send("Emulation.setDeviceMetricsOverride", opts.metrics, page.sessionId);
    }
    if (opts.media) {
      await cdp.send("Emulation.setEmulatedMedia", { features: opts.media }, page.sessionId);
    }
    await page.navigate(serverUrl + "/");
    await waitFor(page,
      "document.querySelectorAll('#cv-nodes .cv-node').length === " + expectedNodes,
      10000, expectedNodes + " nodes");
    if (opts.tab) {
      // Switch to the capture's tab through the actual tab control (the same
      // control a real user activates).
      await page.evalJs("document.getElementById('tab-btn-" + opts.tab + "').click()");
      await waitFor(page,
        "(function(){ var a = document.querySelector('.tab.active'); return a && a.id === 'tab-btn-" + opts.tab + "'; })()",
        5000, opts.tab + " tab active");
    }
    if (opts.selectRow) {
      // Select the FIRST message row through its actual click interaction —
      // the same flow the behavioral suite verifies with real pointer input:
      // the row gains the visible selected feedback and the navigation button.
      await page.evalJs(
        "(function(){ var el = document.querySelector('#msg-list li .msg-id');" +
        " if (!el) throw new Error('no message row rendered'); el.click(); })()");
      await waitFor(page,
        "document.querySelectorAll('#msg-list li.msg-selected-row').length === 1",
        5000, "selected message row feedback");
    }
    if (opts.select) {
      await page.evalJs(
        "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"" + opts.select + "\"]');" +
        " g.dispatchEvent(new MouseEvent('click', {bubbles:true, cancelable:true})); })()");
      await waitFor(page,
        "(document.getElementById('cv-detail').textContent || '').indexOf(" + JSON.stringify(opts.select) + ") >= 0",
        5000, "detail for " + opts.select);
    }
    if (opts.expectRows) {
      await waitFor(page,
        "document.querySelectorAll('#tel-events tr').length === " + opts.expectRows,
        10000, opts.expectRows + " telemetry rows");
    }
    if (opts.expectDiagRows) {
      // The diagnostics table ships static placeholder rows; the meaningful
      // readiness signal is the ACTUAL populated values (node identity and
      // the peer list rendered from the diagnostics fixture).
      await waitFor(page,
        "(document.getElementById('d-node').textContent || '') !== '…' && " +
        " document.querySelectorAll('#peer-list li').length > 0",
        10000, "diagnostics values rendered");
    }
    if (opts.extraWait) {
      // Drive one more telemetry collection round before a resolution-dependent
      // wait: the first telemetry response can be processed before the cluster
      // view supplies the membership vocabulary, leaving identity resolution
      // pending until the next render. One more round re-renders the rows
      // against the now-complete identity model — the same hardening the
      // behavioral suite applies against this load-order race.
      await page.evalJs("window.GossipGridTelemetry.reload()");
      await waitFor(page, opts.extraWait, 10000, opts.extraWaitWhat || opts.extraWait);
    }
    if (opts.selectMessage) {
      await page.evalJs("window.GossipGridSelectedHistory.select(" + JSON.stringify(opts.selectMessage) + ")");
      await waitFor(page, "!document.getElementById('selmsg-container').hidden", 5000, "selected-message panel");
      await waitFor(page, "document.querySelectorAll('#selmsg-history tr').length > 0", 5000, "selected-message rows");
    }
    if (opts.replay) {
      // Stage 3C.2: drive the bounded replay deterministically in the given
      // presentation mode (selected through its actual control button) and
      // wait for the expected drawn marks before the capture.
      await drivePropagationReplay(page, opts.replay.presentation, opts.replay.expectedMarks);
    }
    if (opts.categoryOff) {
      // A REAL click on the rendered category chip: the capture must show
      // what a user actually produces, not a property set.
      await page.evalJs(
        "(function(){ document.querySelector('#" + opts.categoryOff.scope +
        " input[data-category=\"" + opts.categoryOff.cat + "\"]').click(); })()");
      await sleep(200);
    }
    if (opts.expandIssues) {
      await waitFor(page, "!document.getElementById('tel-warning').hidden", 5000, "issue summary");
      await page.evalJs("document.getElementById('tel-warning-summary').click()");
      await waitFor(page,
        "document.getElementById('tel-warning').open && document.getElementById('tel-warning').getBoundingClientRect().height > 60",
        5000, "expanded issue detail");
    }
    await injectBadge(page);
    await shot(page, name, description, opts);
    if (opts.metrics) {
      await cdp.send("Emulation.clearDeviceMetricsOverride", {}, page.sessionId);
    }
    if (opts.media) {
      // Restore the default light emulation for subsequent scenarios.
      await cdp.send("Emulation.setEmulatedMedia", { features: LIGHT }, page.sessionId);
    }
  };

  // 1. Healthy 5-replica cluster.
  await dashboard("01-healthy-5-replicas.png",
    "Healthy 5-replica cluster: local replica plus four READY peers observed over mTLS; epoch consistency 'consistent'.",
    healthy5(), 5);

  // 2. Missing expected replica.
  await dashboard("02-missing-expected-replica.png",
    "Expected 5-replica membership with one expected replica (gossipgrid-4) not discovered: visible as MISSING, aggregation partial, epoch consistency 'unknown'.",
    missingReplicaFixture(), 5);

  // 3. Local authorization block.
  await dashboard("03-local-authorization-block.png",
    "Remote observation blocked by local authorization (gossipgrid-2): rendered BLOCKED, counted unavailable — explicitly NOT a confirmed network failure.",
    localBlockedFixture(), 3);

  // 4. Mixed lifecycle and observation outcomes.
  await dashboard("04-mixed-lifecycle.png",
    "Mixed lifecycle and outcomes: READY, DEGRADED (amber), SYNCING, RECOVERY_REQUIRED (red), unreachable, locally blocked, peer-rejected, invalid response, missing expected replica, and observed-with-unknown-state.",
    mixedLifecycleFixture(), 11);

  // 5. Large membership (>= 25 replicas, adaptive layout).
  await dashboard("05-replicas-27.png",
    "27-replica membership: adaptive circular layout scales the radius with the member count (no fixed cap); fit-to-content frames the whole diagram.",
    bigFixture(), 27);

  // 6. Selected replica details.
  await dashboard("06-selected-replica-details.png",
    "Selected replica (gossipgrid-2) with the detail panel: identity, lifecycle state, effective readiness, bootstrap eligibility, generation, cert fingerprint, and observation timestamp.",
    healthy5(), 5, { select: "gossipgrid-2" });

  // 7. Narrow screen (single-column responsive layout).
  await dashboard("07-narrow-screen.png",
    "Narrow 390px viewport: single-column responsive layout; topology, summary, and controls stack and remain usable.",
    healthy5(), 5, { metrics: NARROW });

  // 8. Light and dark themes.
  await dashboard("08a-light-mode.png",
    "Light theme (prefers-color-scheme: light).",
    healthy5(), 5, { media: LIGHT });
  await dashboard("08b-dark-mode.png",
    "Dark theme (prefers-color-scheme: dark): the topology overlay and panels use the dark palette.",
    healthy5(), 5, { media: DARK });

  // 9. Invalid password feedback (login page).
  await page.navigate(serverUrl + "/login");
  await page.evalJs(
    "(function(){ document.getElementById('password').value = 'definitely-wrong';" +
    " document.getElementById('login-form').requestSubmit(); })()");
  await waitFor(page,
    "document.getElementById('login-error').classList.contains('show') && document.getElementById('login-error').textContent.indexOf('Invalid password') >= 0",
    8000, "invalid password error");
  await injectBadge(page);
  await shot(page, "09-invalid-password-feedback.png",
    "Login page after an incorrect password: the accessible error alert (role=alert) is visible with 'Invalid password.' and the submit button is re-enabled for retry.");

  // 10. Telemetry activity (Stage 3B): category chips, the presentation-only
  // note, identity-resolved peers, and the authority-classification help.
  await dashboard("10-telemetry-activity.png",
    "Telemetry tab (Stage 3B): event-category chip row with All/None and the presentation-only note, the compact issue disclosure, the message-ID filter, per-row authority classification, and a peer recorded under its full DNS identity resolved to its membership identity.",
    healthy5(), 5, {
      telemetry: telHealthyFixture(),
      // Stage 3C.1: the telemetry panel lives in the Telemetry tab; the
      // capture must activate it through the actual tab control, or it would
      // silently render the (default) Live tab instead.
      tab: "telemetry",
      expectRows: 9,
      // The telemetry panel sits below the topology, so a viewport-only
      // capture would not show it at all.
      fullPage: true,
      // The peer is recorded under the server-established alias spelling
      // (CV_IDENTITY_SUFFIX), so it resolves to its membership identity. The
      // first telemetry response can be processed before the cluster view
      // supplies the membership vocabulary; the dashboard drives one more
      // collection round before this wait so the settled render is observed.
      // The resolved peer is not necessarily the newest row, so every Detail
      // cell is searched.
      extraWait: "(function(){ var tds = document.querySelectorAll('#tel-events .tel-detail');" +
        " for (var i = 0; i < tds.length; i++) {" +
        "  if (tds[i].textContent.indexOf('" + "gossipgrid-2." + CV_IDENTITY_SUFFIX + " → gossipgrid-2') >= 0) return true; }" +
        " return false; })()",
      extraWaitWhat: "DNS alias resolution rendered",
    });

  // 11. Compact issue summary, COLLAPSED: a genuine collection failure is
  // named in the always-visible line without filling the panel.
  await dashboard("11-telemetry-issues-collapsed.png",
    "Telemetry tab issue disclosure COLLAPSED: the always-visible summary names the collection failures (history gap, incomplete membership) and the accounting note count, in one compact line instead of the former full-width orange banner.",
    healthy5(), 5, { telemetry: telIssuesFixture(), tab: "telemetry", expectRows: 3, fullPage: true });

  // 11b. The same disclosure EXPANDED by a real click on its summary.
  await dashboard("11b-telemetry-issues-expanded.png",
    "Telemetry tab issue disclosure EXPANDED by clicking its summary: every issue is listed with an explicit failure / accounting severity tag and its full explanation; nothing was dropped to make the panel quieter.",
    healthy5(), 5, { telemetry: telIssuesFixture(), tab: "telemetry", expectRows: 3, expandIssues: true, fullPage: true });

  // 12. Narrow screen with the telemetry panel.
  await dashboard("12-telemetry-narrow.png",
    "Narrow 390px viewport with the Telemetry tab active: the category chips wrap, the event table scrolls inside its own container, and no control overflows the viewport.",
    healthy5(), 5, { telemetry: telHealthyFixture(), tab: "telemetry", expectRows: 9, metrics: NARROW, fullPage: true });

  // 13. Dark appearance with the telemetry panel.
  await dashboard("13-telemetry-dark.png",
    "Dark theme with the Telemetry tab active: category chips, the compact issue disclosure, and the topology state labels stay legible in the dark palette.",
    healthy5(), 5, { telemetry: telHealthyFixture(), tab: "telemetry", expectRows: 9, media: DARK, fullPage: true });

  // 14. Selected-message history with its OWN independent category filter.
  await dashboard("14-selected-message-history.png",
    "Selected-message history (Stage 3A/3B), in the Telemetry tab: the dedicated bounded panel for one message with its own INDEPENDENT event-category chip row, retrieval controls, and progress line.",
    healthy5(), 5, {
      telemetry: telHealthyFixture(),
      // Stage 3C.1: the selected-message history panel lives in the Telemetry
      // tab; activate it through the actual tab control.
      tab: "telemetry",
      expectRows: 9,
      select: "gossipgrid-2",
      selectMessage: TEL_MSG,
      fullPage: true,
    });

  // 15. Propagation playback (Stage 3C), LIGHT mode, DETAILED TRAFFIC
  // presentation (Stage 3C.2): the full recorded story drawn on the topology
  // — origin storage ring, outbound delivery attempt, confirmed insertion,
  // duplicate reception, validated acknowledgment, and failed delivery —
  // with the playback controls, mode badge, progress, current-event
  // description, and the compact animation legend. Captured by driving the
  // bounded replay deterministically (the step() seam), so the frame content
  // is timing-independent. This capture documents the DETAILED TRAFFIC mode
  // explicitly: the default Propagation view summarizes the routine
  // attempt/acknowledgment/duplicate events instead of drawing them.
  currentFixture = healthy3();
  currentTelemetry = telPropagationFixture();
  await page.navigate(serverUrl + "/");
  await waitFor(page, "document.querySelectorAll('#cv-nodes .cv-node').length === 3", 10000, "3 nodes");
  await drivePropagationReplay(page, "detailed", 6);
  await injectBadge(page);
  await shot(page, "15-propagation-full-story.png",
    "Propagation playback (Stage 3C) in DETAILED TRAFFIC presentation mode (Stage 3C.2), light mode: the complete recorded story of one message drawn on the topology — the origin replica's storage ring (gossipgrid-0), an outbound delivery attempt toward gossipgrid-1, a confirmed insertion (sender to receiver, solid ring), a duplicate reception (hollow dashed ring — already present, no new storage), a validated acknowledgment, and a failed delivery toward gossipgrid-2 — together with the playback controls (presentation-mode group, Follow/Replay, Play/Pause, Restart, speed), the DETAILED TRAFFIC · REPLAY mode badge, the playback progress and current-event description, and the compact animation legend. Every representation is colour PLUS a text label and a distinct shape/dash pattern. SYNTHETIC FIXTURE DATA.",
    { fullPage: true });

  // 16. Propagation playback, DARK mode, DETAILED TRAFFIC presentation
  // (Stage 3C.2): the same full story in the dark palette. The two dimmest
  // mark colours (duplicate slate, expired stone) are lightened for
  // dark-canvas contrast; shapes, dashes, and labels keep every distinction.
  await cdp.send("Emulation.setEmulatedMedia", { features: DARK }, page.sessionId);
  currentFixture = healthy3();
  currentTelemetry = telPropagationFixture();
  await page.navigate(serverUrl + "/");
  await waitFor(page, "document.querySelectorAll('#cv-nodes .cv-node').length === 3", 10000, "3 nodes");
  await drivePropagationReplay(page, "detailed", 6);
  await injectBadge(page);
  await shot(page, "16-propagation-dark.png",
    "Propagation playback (Stage 3C) in DETAILED TRAFFIC presentation mode (Stage 3C.2), dark mode: the same complete recorded story and playback interface in the dark palette — the topology marks, controls, DETAILED TRAFFIC · REPLAY mode badge, progress, current-event description, and legend remain legible, with the duplicate/expired mark colours lightened for the dark canvas while shapes, dashes, and labels keep every distinction. SYNTHETIC FIXTURE DATA.",
    { fullPage: true });
  await cdp.send("Emulation.setEmulatedMedia", { features: LIGHT }, page.sessionId);

  // 17. Propagation playback DENSITY acceptance (Stage 3C), DETAILED TRAFFIC
  // presentation (Stage 3C.2): the dense five-replica fixture — four marks on
  // EACH shared edge (two deliveries toward gossipgrid-1 and gossipgrid-2,
  // each with its insertion and duplicate) — the exact dense case whose
  // overlapping attempt/insertion and acknowledgment/duplicate labels the
  // visual review reported. The capture must show the label staggering (fan
  // arcs bowed apart) and the current-event emphasis (the presented mark at
  // full opacity, accumulated marks receded). Fractional timestamps exercise
  // the numeric chronological merge.
  await dashboard("17-propagation-dense-5replica.png",
    "Propagation playback (Stage 3C) in DETAILED TRAFFIC presentation mode (Stage 3C.2), dense five-replica acceptance capture: the complete recorded story of one message on the healthy 5-replica topology — every recorded observation stepped and drawn: the origin replica's storage ring (gossipgrid-0), two outbound delivery attempts (toward gossipgrid-1 and gossipgrid-2), each with its confirmed insertion and duplicate reception (four marks on each shared edge), plus two validated acknowledgments — with the playback controls (including the presentation-mode group), the DETAILED TRAFFIC · REPLAY mode badge, progress, current-event description, and legend. The last presented mark is emphasized at full opacity while accumulated marks recede, and the shared-edge labels are staggered along their fan arcs so the dense case remains readable. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "detailed", expectedMarks: 9 },
      fullPage: true,
    });

  // --- Stage 3C.1 tabbed-interface acceptance captures ---------------------
  // The four tabs (Live, Messages, Telemetry, Diagnostics) in the light
  // appearance, the Live tab in the dark appearance, and the narrow-screen
  // stacked layout with the tab bar. Each capture goes through the ACTUAL tab
  // control; the Messages capture selects a message through the row's actual
  // click interaction.

  // 18. Live tab with a selected replica and a selected message: the left
  // column holds the topology and the always-visible playback controls; the
  // right column stacks the composer, selected-message summary, and replica
  // details.
  await dashboard("18-tabs-live-selected.png",
    "Live tab (Stage 3C.1), light appearance, with selected replica gossipgrid-2 and selected message: the left column holds the interactive topology and the propagation playback controls (always visible, follow mode prepared, collapsed legend/notes disclosure); the right column stacks the composer, the selected-message summary, and the replica details panel. The topology guide and the playback legend/notes are collapsed into accessible expandable sections. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, { select: "gossipgrid-2", selectMessage: TEL_MSG, telemetry: telHealthyFixture() });

  // 19. Messages tab with the selected-row feedback and navigation button.
  await dashboard("19-tabs-messages-selected.png",
    "Messages tab (Stage 3C.1), light appearance: the complete confirmed-message list; the first row is selected through its actual click interaction and shows the visible selected-row feedback (highlight, aria-current marking) and the explicit 'View propagation in Live' navigation button. The composer lives in the Live tab, not here. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      tab: "messages",
      messages: tabMessagesFixture(),
      selectRow: true,
      telemetry: telHealthyFixture(),
    });

  // 20. Telemetry tab (general activity view).
  await dashboard("20-tabs-telemetry.png",
    "Telemetry tab (Stage 3C.1), light appearance: the general activity view — the bounded event table (newest first), the presentation-only category filters, the message-ID filter, collection diagnostics, and the selected-message history panel. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      tab: "telemetry",
      telemetry: telHealthyFixture(),
      expectRows: 9,
    });

  // 21. Diagnostics tab.
  await dashboard("21-tabs-diagnostics.png",
    "Diagnostics tab (Stage 3C.1), light appearance: cluster diagnostics, discovery information, lifecycle state, configuration, and health diagnostics composed from the existing diagnostics endpoint. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      tab: "diagnostics",
      telemetry: telHealthyFixture(),
      expectDiagRows: true,
    });

  // 22. Live tab in the DARK appearance with the same selected state.
  await dashboard("22-tabs-live-dark.png",
    "Live tab (Stage 3C.1), DARK appearance, with selected replica and message: the refined layout and the always-visible playback controls in the dark palette — topology, composer, selected-message summary, replica details, and playback controls remain legible; the collapsed legend disclosures keep their dark styling. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      select: "gossipgrid-2",
      selectMessage: TEL_MSG,
      telemetry: telHealthyFixture(),
      media: DARK,
    });

  // 23. Narrow screen with the tabbed interface: tab bar + stacked Live view.
  await dashboard("23-tabs-narrow-live.png",
    "Narrow 390px viewport (Stage 3C.1), light appearance: the tab bar stays reachable (horizontally scrollable), and the Live view stacks single-column — topology, composer, selected-message summary, replica details, and the playback controls — with no page-level horizontal overflow and the primary controls rendered. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      metrics: NARROW,
      select: "gossipgrid-2",
      selectMessage: TEL_MSG,
      telemetry: telHealthyFixture(),
      fullPage: true,
    });

  // --- Stage 3C.2 presentation-mode acceptance captures ---------------------
  // Both visualization modes on the realistic five-replica fixture with
  // numerous recorded observations, in light, dark, and narrow-screen
  // layouts. The dense fixture records nine observations for the selected
  // message (origin storage, two delivery attempts, two confirmed
  // insertions, two duplicate receptions, two acknowledgments); Propagation
  // (the default) summarizes the six routine ones, Detailed traffic steps
  // all nine. Capture 17 above covers Detailed traffic in light.

  // 24. Propagation mode (the DEFAULT), light appearance.
  await dashboard("24-propagation-mode-dense-light.png",
    "Propagation presentation mode (Stage 3C.2 DEFAULT), light appearance, dense five-replica fixture: of the nine recorded observations for the selected message, the six routine events (two delivery attempts, two acknowledgments, two duplicate receptions) are summarized — not stepped — while the three substantive observations draw their marks: the origin storage ring (gossipgrid-0) and the confirmed insertions at gossipgrid-1 and gossipgrid-2. The compact propagation summary reports identity-resolved, authority-aware recorded observations — 3 replicas with recorded storage/insertion, all classified unknown/no-context (the recorded gossip observations carry no authority context; unknown stays unknown, never relabeled) — plus the attempt/acknowledgment/duplicate/failed counts, explicitly noting that recorded observations are NOT verified current storage coverage. The progress line reports the bounded snapshot position, the six summarized routine events, and 3 presented; the badge names PROPAGATION · REPLAY. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "propagation", expectedMarks: 3 },
      fullPage: true,
    });

  // 25. Propagation mode (the DEFAULT), dark appearance.
  await dashboard("25-propagation-mode-dense-dark.png",
    "Propagation presentation mode (Stage 3C.2 DEFAULT), DARK appearance, dense five-replica fixture: the same summarized propagation view in the dark palette — the substantive marks, the playback controls (including the presentation-mode group), the PROPAGATION · REPLAY mode badge, the progress line with the summarized-event count, and the compact propagation summary remain legible. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "propagation", expectedMarks: 3 },
      media: DARK,
      fullPage: true,
    });

  // 26. Propagation mode (the DEFAULT), narrow screen.
  await dashboard("26-propagation-mode-dense-narrow.png",
    "Propagation presentation mode (Stage 3C.2 DEFAULT), narrow 390px viewport, dense five-replica fixture: the single-column stacked layout keeps the topology, the playback controls (including the presentation-mode group), the progress line, and the compact propagation summary reachable with no page-level horizontal overflow. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "propagation", expectedMarks: 3 },
      metrics: NARROW,
      fullPage: true,
    });

  // 27. Detailed traffic mode, dark appearance.
  await dashboard("27-detailed-traffic-dense-dark.png",
    "Detailed traffic presentation mode (Stage 3C.2), DARK appearance, dense five-replica fixture: every recorded observation is stepped and drawn — origin storage ring, both delivery attempts, both confirmed insertions, both duplicate receptions (hollow dashed rings — already present, no new storage), and both validated acknowledgments — in the dark palette, with the DETAILED TRAFFIC · REPLAY mode badge, playback controls, progress line, and compact propagation summary. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "detailed", expectedMarks: 9 },
      media: DARK,
      fullPage: true,
    });

  // 28. Detailed traffic mode, narrow screen.
  await dashboard("28-detailed-traffic-dense-narrow.png",
    "Detailed traffic presentation mode (Stage 3C.2), narrow 390px viewport, dense five-replica fixture: all nine recorded observations stepped and drawn in the single-column stacked layout — topology, playback controls (including the presentation-mode group), progress line, and compact propagation summary reachable with no page-level horizontal overflow. SYNTHETIC FIXTURE DATA.",
    healthy5(), 5, {
      telemetry: telPropagationDenseFixture(),
      replay: { presentation: "detailed", expectedMarks: 9 },
      metrics: NARROW,
      fullPage: true,
    });
} finally {
  cdp.close();
  await cleanup();
  server.close();
}

writeFileSync(join(outDir, "manifest.json"), JSON.stringify({
  note: "All screenshots use SYNTHETIC fixture data served by a local stub. " +
    "They are frontend rendering acceptance captures, NOT live Kubernetes observations.",
  captured_at: new Date().toISOString(),
  server_url: serverUrl,
  scenarios: manifest,
}, null, 2));
console.error("done: " + manifest.length + " screenshots in " + outDir);