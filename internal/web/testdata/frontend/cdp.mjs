// Minimal zero-dependency Chrome DevTools Protocol client for GossipGrid
// frontend behavioral tests and visual-acceptance captures.
//
// Requirements: Node.js >= 22 (global WebSocket) and a Chrome/Chromium
// binary. No npm packages: everything uses Node built-ins and the browser's
// own DevTools protocol.

import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// findChrome locates a Chrome/Chromium binary. Precedence:
// CHROME_PATH / GOSSIPGRID_CHROME environment variables, then well-known
// install locations. Returns an absolute path or null.
export function findChrome() {
  const candidates = [];
  if (process.env.CHROME_PATH) candidates.push(process.env.CHROME_PATH);
  if (process.env.GOSSIPGRID_CHROME) candidates.push(process.env.GOSSIPGRID_CHROME);
  candidates.push(
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    "/usr/bin/google-chrome",
    "/usr/bin/google-chrome-stable",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
  );
  const pathDirs = (process.env.PATH || "").split(":").filter(Boolean);
  for (const c of candidates) {
    if (c.includes("/")) {
      if (existsSync(c)) return c;
    } else {
      for (const dir of pathDirs) {
        const p = join(dir, c);
        if (existsSync(p)) return p;
      }
    }
  }
  return null;
}

// launchChrome starts headless Chrome with remote debugging on a random port
// and returns { wsUrl, cleanup }. cleanup kills Chrome and removes the
// temporary profile directory.
export async function launchChrome(chromePath) {
  const userDataDir = mkdtempSync(join(tmpdir(), "gg-cdp-"));
  const child = spawn(chromePath, [
    "--headless=new",
    "--remote-debugging-port=0",
    "--user-data-dir=" + userDataDir,
    "--no-first-run",
    "--no-default-browser-check",
    "--disable-gpu",
    "--disable-dev-shm-usage",
    "--window-size=1280,900",
    "about:blank",
  ], { stdio: "ignore" });

  const portFile = join(userDataDir, "DevToolsActivePort");
  let port = null;
  let browserPath = null;
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null && port === null) {
      throw new Error("chrome exited early (code " + child.exitCode + ")");
    }
    if (existsSync(portFile)) {
      const lines = readFileSync(portFile, "utf8").split("\n");
      if (lines.length >= 2 && lines[0].trim()) {
        port = lines[0].trim();
        browserPath = lines[1].trim();
        break;
      }
    }
    await sleep(100);
  }
  const cleanup = async () => {
    try { child.kill("SIGKILL"); } catch { /* already gone */ }
    await sleep(50);
    try { rmSync(userDataDir, { recursive: true, force: true }); } catch { /* best effort */ }
  };
  if (!port) {
    await cleanup();
    throw new Error("DevToolsActivePort file did not appear within 20s");
  }
  return { child, wsUrl: `ws://127.0.0.1:${port}${browserPath}`, userDataDir, cleanup };
}

// CDP is a JSON-RPC client over a WebSocket connection.
export class CDP {
  constructor(ws) {
    this.ws = ws;
    this.nextId = 0;
    this.pending = new Map();
    this.eventWaiters = [];
    ws.addEventListener("message", (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      if (msg.id !== undefined && this.pending.has(msg.id)) {
        const p = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) p.reject(new Error(msg.error.message));
        else p.resolve(msg.result);
      } else if (msg.method) {
        const waiters = this.eventWaiters.slice();
        for (const w of waiters) w(msg);
      }
    });
  }

  static async connect(wsUrl) {
    const ws = new WebSocket(wsUrl);
    await new Promise((resolve, reject) => {
      ws.addEventListener("open", resolve, { once: true });
      ws.addEventListener("error", () => reject(new Error("websocket connect failed: " + wsUrl)), { once: true });
      setTimeout(() => reject(new Error("websocket connect timeout: " + wsUrl)), 10000);
    });
    return new CDP(ws);
  }

  send(method, params = {}, sessionId) {
    return new Promise((resolve, reject) => {
      const id = ++this.nextId;
      this.pending.set(id, { resolve, reject });
      const msg = { id, method, params };
      if (sessionId) msg.sessionId = sessionId;
      this.ws.send(JSON.stringify(msg));
      setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error("CDP command timed out: " + method));
        }
      }, 30000);
    });
  }

  waitForEvent(method, timeoutMs, sessionId) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.eventWaiters = this.eventWaiters.filter((w) => w !== waiter);
        reject(new Error("timeout waiting for CDP event " + method));
      }, timeoutMs);
      const waiter = (msg) => {
        if (msg.method === method && (!sessionId || msg.sessionId === sessionId)) {
          clearTimeout(timer);
          this.eventWaiters = this.eventWaiters.filter((w) => w !== waiter);
          resolve(msg.params || {});
        }
      };
      this.eventWaiters.push(waiter);
    });
  }

  close() {
    try { this.ws.close(); } catch { /* best effort */ }
  }
}

// openPage creates a new browser tab, attaches to it, and returns helpers
// for navigation and in-page evaluation.
export async function openPage(cdp) {
  const { targetId } = await cdp.send("Target.createTarget", { url: "about:blank" });
  const { sessionId } = await cdp.send("Target.attachToTarget", { targetId, flatten: true });
  await cdp.send("Page.enable", {}, sessionId);
  await cdp.send("Runtime.enable", {}, sessionId);

  return {
    targetId,
    sessionId,
    async navigate(url, timeoutMs = 15000) {
      const loaded = cdp.waitForEvent("Page.loadEventFired", timeoutMs, sessionId);
      await cdp.send("Page.navigate", { url }, sessionId);
      await loaded;
    },
    async evalJs(expression) {
      const res = await cdp.send("Runtime.evaluate", {
        expression,
        awaitPromise: true,
        returnByValue: true,
      }, sessionId);
      if (res.exceptionDetails) {
        const desc = (res.exceptionDetails.exception && res.exceptionDetails.exception.description) ||
          res.exceptionDetails.text;
        throw new Error("page evaluation failed: " + desc);
      }
      return res.result ? res.result.value : undefined;
    },
    async screenshot(path, opts = {}) {
      const { data } = await cdp.send("Page.captureScreenshot", {
        format: "png",
        captureBeyondViewport: !!opts.fullPage,
      }, sessionId);
      const { writeFileSync } = await import("node:fs");
      writeFileSync(path, Buffer.from(data, "base64"));
    },
    // dispatchMouse sends a REAL browser-level mouse event through CDP
    // (Input.dispatchMouseEvent). Unlike synthetic DOM dispatchEvent calls,
    // these produce trusted pointer events with the browser's own
    // hit-testing, pointer-capture behavior, and click targeting — the
    // actual physical-input sequence (pointerdown → pointermove →
    // pointerup → click) rather than a bypass of it. Coordinates are
    // viewport (client) coordinates. opts.buttons carries the held-button
    // bitmask for mouseMoved during a drag.
    async dispatchMouse(type, x, y, opts = {}) {
      const params = { type, x, y };
      if (type === "mousePressed" || type === "mouseReleased") {
        params.button = "left";
        params.buttons = type === "mousePressed" ? 1 : 0;
        params.clickCount = opts.clickCount || 1;
      } else if (type === "mouseMoved") {
        params.button = "none";
        params.buttons = opts.buttons || 0;
      }
      await cdp.send("Input.dispatchMouseEvent", params, sessionId);
    },
  };
}