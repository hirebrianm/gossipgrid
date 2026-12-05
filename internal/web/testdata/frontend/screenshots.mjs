#!/usr/bin/env node
// GossipGrid frontend visual-acceptance screenshot tool (Milestone 6B Stage 1).
//
// Captures the nine acceptance scenarios of real headless Chrome rendering
// the REAL static assets (internal/web/static) against SYNTHETIC fixture
// data. Every screenshot is badged "SYNTHETIC FIXTURE DATA" so it can never
// be mistaken for a live-cluster observation.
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
import { cvFixture, healthy5, localReplica, remoteReplica } from "./fixtures.mjs";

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

// --- Stub server (static assets + switchable fixture API) -------------------

let currentFixture = healthy5();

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
  if (req.method === "GET" && url.pathname === "/api/diagnostics") {
    return send(200, "application/json", JSON.stringify(DIAGNOSTICS));
  }
  if (req.method === "GET" && url.pathname === "/api/messages") {
    return send(200, "application/json", JSON.stringify({ total: 0, messages: [] }));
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

async function shot(page, name, description) {
  await sleep(200); // let rendering settle
  const path = join(outDir, name);
  await page.screenshot(path);
  manifest.push({ file: name, description, data: "synthetic fixture (not a live cluster)" });
  console.error("captured " + name);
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
    if (opts.select) {
      await page.evalJs(
        "(function(){ var g = document.querySelector('#cv-nodes [data-identity=\"" + opts.select + "\"]');" +
        " g.dispatchEvent(new MouseEvent('click', {bubbles:true, cancelable:true})); })()");
      await waitFor(page,
        "(document.getElementById('cv-detail').textContent || '').indexOf(" + JSON.stringify(opts.select) + ") >= 0",
        5000, "detail for " + opts.select);
    }
    await injectBadge(page);
    await shot(page, name, description);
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