/* GossipGrid web UI. Vanilla JavaScript, no frameworks, no CDN.
   Communicates with the Go server via fetch. On a 401 it redirects to /login.
   On a 503 it shows an "unavailable" banner. CSRF token is read from the
   gossipgrid_csrf cookie and sent in the X-CSRF-Token header on state-changing
   requests. */

(function () {
  "use strict";

  // CSRF cookie name (matches the Go server's auth.CSRFCookieName).
  var CSRF_COOKIE = "gossipgrid_csrf";

  // Poll interval for the diagnostics (ms).
  var DIAG_POLL_MS = 10000;

  // --- Helpers ---

  function getCookie(name) {
    var m = document.cookie.match(new RegExp("(?:^|; )" + name + "=([^;]*)"));
    return m ? m[1] : "";
  }

  function showBanner(kind, text) {
    var el = document.getElementById("banner");
    if (!el) return;
    el.className = "banner show " + kind;
    el.textContent = text;
  }

  function hideBanner() {
    var el = document.getElementById("banner");
    if (!el) return;
    el.className = "banner";
    el.textContent = "";
  }

  // apiFetch wraps fetch with CSRF header injection for state-changing methods
  // and a 401 redirect. It returns the Response (the caller inspects status).
  function apiFetch(path, opts) {
    opts = opts || {};
    var headers = opts.headers || {};
    var method = (opts.method || "GET").toUpperCase();
    // State-changing methods (POST/PUT/DELETE) require the CSRF header.
    if (method !== "GET" && method !== "HEAD") {
      var token = getCookie(CSRF_COOKIE);
      if (token) {
        headers["X-CSRF-Token"] = token;
      }
    }
    opts.headers = headers;
    return fetch(path, opts).then(function (res) {
      if (res.status === 401) {
        // Unauthenticated: redirect to the login page (only for browser
        // navigation, not for the login POST itself).
        if (path !== "/login") {
          window.location.href = "/login";
        }
      }
      return res;
    });
  }

  // --- Status pill ---

  function updateStatusPill(d) {
    var pill = document.getElementById("status-pill");
    var text = document.getElementById("status-text");
    if (!pill || !text) return;
    var ready = d && d.ready;
    var state = (d && d.lifecycle_state) || "";
    if (ready) {
      pill.className = "status-pill ready";
      text.textContent = "ready" + (state ? " (" + state + ")" : "");
    } else {
      pill.className = "status-pill unready";
      text.textContent = (state || "unready") + (d && d.lifecycle_reason ? " — " + d.lifecycle_reason : "");
    }
  }

  // --- Messages ---

  function escapeHTML(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  // Client-side message state (Milestone 6B Stage 2):
  //   - msgState.pending blocks duplicate submissions while a POST is in
  //     flight;
  //   - msgState.recentConfirmed is a bounded FIFO (max 10) of messages
  //     confirmed by a validated 201 acknowledgment. A confirmed message
  //     is NEVER removed from the display merely because a server list
  //     response does not (yet) contain it — propagation to this view is
  //     asynchronous, and absence from a LIMITED server page is not
  //     evidence of non-propagation. All merging is deduplicated by
  //     message ID. Retention is bounded by COUNT and by LIFETIME: an
  //     entry expires MSG_RECENT_CONFIRMED_TTL_MS after confirmation, so
  //     the browser never claims a message is pending indefinitely.
  //   - msgState.listSeq is a monotonic request sequence: a delayed list
  //     response can never overwrite newer observations. The stale-response
  //     guard covers EVERY observable update an obsolete request makes —
  //     error banners and the count label included, not only successful
  //     list data.
  //
  // Submission outcome classification (Milestone 6B Stage 2 corrections):
  //   - 4xx            — DEFINITIVE rejection: nothing was stored; keep
  //                      the input.
  //   - 5xx (incl. 503)— AMBIGUOUS: a 5xx does not establish that no
  //                      commit occurred, and a 503 is exactly what an
  //                      intermediary produces when the request never
  //                      reached the replica — the app has no reliable
  //                      marker that distinguishes the replica's own
  //                      pre-admission refusal from an intermediary's
  //                      503. Never claim a definitive rejection, never
  //                      auto-retry; keep the input.
  //   - network failure— AMBIGUOUS (the outcome is unknown): no automatic
  //                      retry; keep the input.
  //   - 201            — the server REPORTS storage. The acknowledgment
  //                      body is validated against the API contract
  //                      (canonical message ID, body, origin, creation
  //                      timestamp) BEFORE anything is displayed as
  //                      confirmed or the input is cleared. A VALID
  //                      confirmation clears the input and reconciles the
  //                      list; a malformed OR unreadable acknowledgment is
  //                      reported honestly (the server reported success),
  //                      PRESERVES the input, and is never fabricated into
  //                      a confirmed record.
  //   - other 2xx      — AMBIGUOUS (the contract is 201): nothing is
  //                      fabricated; the input is preserved.
  var MSG_RECENT_CONFIRMED_MAX = 10;
  var MSG_RECENT_CONFIRMED_TTL_MS = 5 * 60 * 1000; // bounded display lifetime
  var msgState = {
    pending: false,
    recentConfirmed: [], // [{msg, addedAt}] — bounded by count AND lifetime
    lastServerData: null,
    listSeq: 0
  };

  // msgRecentConfirmedTTL is the display-retention window. A documented
  // test seam (window.GossipGridTestHooks.msgRecentConfirmedTTLms) may
  // shorten it for the behavioral suite; it affects ONLY the browser-side
  // display-merge window — never server behavior, storage, or security.
  function msgRecentConfirmedTTL() {
    var hooks = window.GossipGridTestHooks;
    if (hooks && typeof hooks.msgRecentConfirmedTTLms === "number" && hooks.msgRecentConfirmedTTLms >= 0) {
      return hooks.msgRecentConfirmedTTLms;
    }
    return MSG_RECENT_CONFIRMED_TTL_MS;
  }

  function pruneRecentConfirmed() {
    var now = Date.now();
    var ttl = msgRecentConfirmedTTL();
    msgState.recentConfirmed = msgState.recentConfirmed.filter(function (e) {
      return now - e.addedAt <= ttl;
    });
  }

  function isRecentConfirmed(id) {
    if (!id) return false;
    pruneRecentConfirmed();
    return msgState.recentConfirmed.some(function (e) { return e.msg.id === id; });
  }

  // The documented 201 acknowledgment contract (the stored Message as the
  // public API serializes it):
  //   id         — canonical UUIDv7: lowercase hyphenated 8-4-4-4-12 form,
  //                version nibble 7, variant nibble 8-9-a-b (the exact
  //                form the store validates and generates);
  //   body       — non-empty string (the stored message text);
  //   origin     — non-empty string (the creating node's identity);
  //   created_at — RFC3339 timestamp string.
  // An acknowledgment missing or violating ANY required field is
  // malformed: the server REPORTED a 201, but the content is not
  // trustworthy enough to display or confirm — a malformed acknowledgment
  // is NEVER shown as a confirmed record, and the user's input is
  // preserved so they can check the list before resubmitting.
  var MSG_CANONICAL_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
  var MSG_RFC3339_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/;

  function msgAckValid(msg) {
    if (!msg || typeof msg !== "object" || Array.isArray(msg)) return false;
    if (typeof msg.id !== "string" || !MSG_CANONICAL_ID_RE.test(msg.id)) return false;
    if (typeof msg.body !== "string" || msg.body === "") return false;
    if (typeof msg.origin !== "string" || msg.origin === "") return false;
    if (typeof msg.created_at !== "string" || !MSG_RFC3339_RE.test(msg.created_at)) return false;
    return !isNaN(Date.parse(msg.created_at));
  }

  function addRecentConfirmed(msg) {
    if (!msg || !msg.id) return;
    pruneRecentConfirmed();
    for (var i = 0; i < msgState.recentConfirmed.length; i++) {
      if (msgState.recentConfirmed[i].msg.id === msg.id) {
        msgState.recentConfirmed[i] = { msg: msg, addedAt: Date.now() }; // refresh in place; order kept
        return;
      }
    }
    msgState.recentConfirmed.push({ msg: msg, addedAt: Date.now() });
    while (msgState.recentConfirmed.length > MSG_RECENT_CONFIRMED_MAX) {
      msgState.recentConfirmed.shift(); // FIFO eviction (oldest first)
    }
  }

  function loadMessages() {
    var seq = ++msgState.listSeq;
    return apiFetch("/api/messages?limit=50").then(function (res) {
      // Stale-response guard: an obsolete request must NEVER paint over a
      // newer observation. The guard applies to EVERY observable update
      // this request makes — error banners and the count label included,
      // not only successful list data.
      if (seq !== msgState.listSeq) return null;
      if (res.status === 503) {
        showBanner("error", "Service unavailable (the replica is not ready to serve messages).");
        document.getElementById("msg-count").textContent = "Unavailable";
        return null;
      }
      if (!res.ok) {
        showBanner("error", "Failed to load messages (HTTP " + res.status + ").");
        return null;
      }
      hideBanner();
      return res.json();
    }).then(function (data) {
      if (!data) return;
      // Stale-response guard (data application): a delayed list response
      // must NEVER overwrite newer observations. Only the LATEST request's
      // data is applied; an older in-flight response is dropped on arrival.
      if (seq !== msgState.listSeq) return;
      msgState.lastServerData = data;
      renderMessageList(data.messages || [], data.total);
    }).catch(function (e) {
      // Stale-response guard (network-error banner): an obsolete request
      // must not surface its error over a newer successful observation.
      if (seq !== msgState.listSeq) return;
      showBanner("error", "Network error: " + e.message);
    });
  }

  // renderMessageList merges the server list with recently confirmed
  // messages the server list does not (yet) contain, deduplicated by ID:
  // server messages first in SERVER ORDER (pagination semantics are the
  // server's — limit=50, ordered by the server), then confirmed messages
  // the current page does not contain. A confirmed message already present
  // in the server list is rendered with a "recently confirmed" pill.
  //
  // Honest labeling: a confirmed message missing from the current list is
  // NEVER labeled "awaiting propagation" — the list is a limited page, and
  // absence from it is not evidence about propagation. Expired
  // (lifetime-bounded) confirmations are pruned before merging.
  function renderMessageList(msgs, total) {
    pruneRecentConfirmed();
    var list = document.getElementById("msg-list");
    var empty = document.getElementById("msg-empty");
    var count = document.getElementById("msg-count");
    if (!list) return;
    var seen = {};
    var rows = [];
    msgs.forEach(function (m) {
      if (!m || !m.id || seen[m.id]) return; // deduplicate by ID
      seen[m.id] = true;
      rows.push({ msg: m, state: isRecentConfirmed(m.id) ? "confirmed" : "plain" });
    });
    msgState.recentConfirmed.forEach(function (entry) {
      var m = entry.msg;
      if (!m || !m.id || seen[m.id]) return;
      seen[m.id] = true;
      rows.push({ msg: m, state: msgState.lastServerData ? "confirmedOffPage" : "confirmedNoList" });
    });
    if (count) count.textContent = (total == null ? rows.length : total) + " message(s)";
    list.innerHTML = "";
    if (rows.length === 0) {
      if (empty) empty.hidden = false;
      return;
    }
    if (empty) empty.hidden = true;
    rows.forEach(function (r) {
      list.appendChild(renderMessageRow(r.msg, r.state));
    });
  }

  function renderMessageRow(m, state) {
    var li = document.createElement("li");
    if (state !== "plain") {
      li.className = "msg-confirmed-row";
      var pill = document.createElement("div");
      var text;
      if (state === "confirmed") {
        text = "recently confirmed"; // present in the server list
      } else if (state === "confirmedOffPage") {
        // Factual only: the current (limited) list page does not contain
        // it. This is NOT a propagation claim.
        text = "server-confirmed — not yet in the current list page";
      } else {
        text = "server-confirmed"; // the list has never loaded successfully
      }
      pill.className = "msg-pill" + (state === "confirmed" ? "" : " msg-pill-pending");
      pill.textContent = text;
      li.appendChild(pill);
    }
    var idEl = document.createElement("div");
    idEl.className = "msg-id";
    idEl.textContent = m.id;
    idEl.title = "Click to select this message for propagation history";
    idEl.style.cursor = "pointer";
    idEl.setAttribute("role", "button");
    idEl.setAttribute("tabindex", "0");
    idEl.setAttribute("aria-label", "Select message " + m.id + " for propagation history");
    (function (msgId) {
      idEl.addEventListener("click", function () { selMsgSelect(msgId); });
      idEl.addEventListener("keydown", function (e) {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); selMsgSelect(msgId); }
      });
    })(m.id);
    var bodyEl = document.createElement("div");
    bodyEl.className = "msg-body";
    bodyEl.textContent = m.body == null ? "" : String(m.body);
    var metaEl = document.createElement("div");
    metaEl.className = "msg-meta";
    var originSpan = document.createElement("span");
    originSpan.className = "msg-origin";
    originSpan.textContent = "from " + (m.origin || "unknown");
    metaEl.appendChild(originSpan);
    metaEl.appendChild(document.createTextNode(" · " + formatTime(m.created_at)));
    li.appendChild(idEl);
    li.appendChild(bodyEl);
    li.appendChild(metaEl);
    return li;
  }

  function formatTime(s) {
    if (!s) return "";
    try {
      var d = new Date(s);
      return d.toLocaleString();
    } catch (e) {
      return s;
    }
  }

  function submitMessage() {
    if (msgState.pending) return; // a submission is already in flight
    var bodyEl = document.getElementById("msg-body");
    var body = bodyEl.value.trim();
    if (!body) {
      showBanner("warn", "Message body must not be empty.");
      return;
    }
    var btn = document.getElementById("msg-submit");
    var submitted = body; // the exact text the user submitted
    msgState.pending = true;
    btn.disabled = true;
    // clearInput preserves user input appropriately, INCLUDING edits made
    // while the request was pending: the field is cleared only when it
    // still holds the submitted text. A user who started typing the next
    // message during the round trip keeps their edit.
    var clearInput = function () {
      if (bodyEl.value.trim() === submitted) bodyEl.value = "";
    };
    fetch("/api/messages", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-CSRF-Token": getCookie(CSRF_COOKIE)
      },
      body: JSON.stringify({ body: body })
    }).then(function (res) {
      if (res.status === 401) { window.location.href = "/login"; return; }
      if (res.status === 403) {
        // Definitive rejection: the message was NOT stored. Keep the input.
        showBanner("error", "CSRF token missing or invalid. Refresh the page and try again.");
        return;
      }
      if (!res.ok) {
        if (res.status >= 500) {
          // AMBIGUOUS server outcome: a 5xx — INCLUDING 503 — does NOT
          // establish that no commit occurred. A 503 is exactly the
          // response an intermediary (proxy/gateway/ingress without a
          // ready backend) produces when the request never reached the
          // replica, and the app has no reliable marker that distinguishes
          // the replica's own pre-admission refusal from an intermediary's
          // 503. Never claim a definitive rejection, do NOT retry
          // automatically (a blind retry could store the message twice),
          // keep the input (and any edits made while the request was
          // pending), and tell the user how to check.
          showBanner("warn", "Server error (HTTP " + res.status + ") — the message may or may not have been stored; not retrying automatically; press Refresh to check.");
          return;
        }
        // 4xx: DEFINITIVE rejection — the replica validated the request
        // and refused; nothing was stored. Keep the input so the user can
        // fix it.
        return res.json().then(function (d) {
          showBanner("error", (d && d.error) || ("HTTP " + res.status));
        }).catch(function () {
          showBanner("error", "HTTP " + res.status);
        });
      }
      if (res.status !== 201) {
        // An unexpected success-family status is NOT a validated
        // confirmation (the documented contract is 201 Created). The
        // outcome is ambiguous: do NOT fabricate a confirmed message and
        // do NOT clear the input — tell the user how to check. No
        // automatic list refresh here: the warning must stay visible.
        showBanner("warn", "Unexpected success status (HTTP " + res.status + ") — the message may or may not have been stored; press Refresh to check.");
        return;
      }
      // 201 Created: the server REPORTS the message was stored. Do NOT
      // clear the input on the status alone: the acknowledgment must
      // first be parsed and validated. Only a VALID confirmation clears
      // the field (and only while it still holds the submitted text, so
      // edits made while the request was pending survive). A malformed
      // or unreadable ack preserves the input and any intervening edits:
      // the outcome is a reported-but-unconfirmed success, never a
      // fabricated confirmation.
      return res.json().then(function (msg) {
        // Validate the required message fields against the API contract
        // (canonical message ID, body, origin, creation timestamp) before
        // displaying anything as confirmed. A malformed success
        // acknowledgment is treated HONESTLY — the server REPORTED storage
        // but the content is not trustworthy enough to display or confirm,
        // and the input is preserved; never fabricate a confirmed message.
        if (msgAckValid(msg)) {
          // A VALID confirmation is the only path that clears the input.
          // hideBanner first, then clear (clearInput preserves any edit
          // the user made while the request was pending).
          hideBanner();
          clearInput();
          addRecentConfirmed(msg);
          // Convenience: focus the telemetry panel on this message's events.
          setTelemetryFilter(msg.id);
          // Stage 3A: auto-select the submitted message for dedicated
          // propagation history tracking.
          selMsgSelect(msg.id);
          // Display the confirmed message IMMEDIATELY — even when the
          // initial message-list request never succeeded (there is simply
          // no server data to merge yet).
          renderMessageList(
            msgState.lastServerData ? (msgState.lastServerData.messages || []) : [],
            msgState.lastServerData ? msgState.lastServerData.total : null
          );
          // Reconcile with the server list.
          loadMessages();
        } else {
          // Malformed confirmation: the server REPORTED a 201 (storage),
          // but the acknowledgment could not be validated, so nothing
          // trustworthy can be displayed and the outcome is NOT confirmed.
          // PRESERVE the input (and any intervening edits) — the user may
          // need to resubmit after checking. Never fabricate a confirmed
          // message. No automatic refresh: the warning stays visible.
          showBanner("warn", "The server reported the message stored (HTTP 201), but the confirmation was malformed — it is not displayed as confirmed and your input is preserved. Press Refresh to check the list before resubmitting.");
        }
      }).catch(function () {
        // 201 but an unreadable body: the confirmation could not be read,
        // so the outcome is NOT confirmed. PRESERVE the input (and any
        // intervening edits); do NOT fabricate a confirmed message. No
        // automatic refresh: the warning stays visible.
        showBanner("warn", "The server reported the message stored (HTTP 201), but the confirmation could not be read — it is not displayed as confirmed and your input is preserved. Press Refresh to check the list before resubmitting.");
      });
    }).catch(function (e) {
      // Network failure: the POST outcome is AMBIGUOUS — the server may or
      // may not have stored the message. Do NOT retry automatically (a
      // blind retry could store it twice); preserve the input and tell the
      // user how to check.
      showBanner("warn", "Submission may or may not have succeeded — not retrying automatically; press Refresh to check. (" + (e.message || "network error") + ")");
    }).then(function () {
      // Always restore the button (finally pattern), whatever happened.
      msgState.pending = false;
      btn.disabled = false;
    });
  }

  // --- Peers ---

  function loadPeers(d) {
    var meta = document.getElementById("peer-meta");
    var list = document.getElementById("peer-list");
    var empty = document.getElementById("peer-empty");
    if (meta) {
      var n = d.peer_count || 0;
      var expected = d.expected_replicas || 0;
      // peer_count is the number of REMOTE (self-excluded) discovered peers;
      // expected_replicas is the total replica count (local included). A
      // healthy N-replica cluster therefore reports (N-1) of (N-1) remote
      // peers with N total. This describes discovery only — it is NOT a
      // health or reachability check (a discovered peer is not confirmed
      // reachable).
      var remote = expected > 0 ? Math.max(expected - 1, 0) : null;
      var text;
      if (remote !== null) {
        text = n + " of " + remote + " remote peer" + (remote === 1 ? "" : "s") + " discovered";
        text += " (" + expected + " replica" + (expected === 1 ? "" : "s") + " total)";
      } else {
        // Replica count unknown (0 or unset): no completion ratio, just count.
        text = n + " remote peer" + (n === 1 ? "" : "s") + " discovered";
      }
      if (d.discovery_stale) {
        text += " (stale)";
      }
      meta.textContent = text;
    }
    if (!list) return;
    list.innerHTML = "";
    var peers = d.peers || [];
    if (peers.length === 0) {
      if (empty) empty.hidden = false;
      return;
    }
    if (empty) empty.hidden = true;
    peers.forEach(function (p) {
      var li = document.createElement("li");
      var idSpan = document.createElement("span");
      idSpan.className = "peer-id";
      idSpan.textContent = p.identity || p.hostname;
      var stateSpan = document.createElement("span");
      stateSpan.className = "peer-state " + (p.state || "found");
      stateSpan.textContent = p.state || "found";
      li.appendChild(idSpan);
      li.appendChild(stateSpan);
      list.appendChild(li);
    });
  }

  // --- Diagnostics ---

  function loadDiagnostics() {
    apiFetch("/api/diagnostics").then(function (res) {
      if (!res.ok) return null;
      return res.json();
    }).then(function (d) {
      if (!d) return;
      updateStatusPill(d);
      loadPeers(d);
      set("d-node", d.node_id);
      set("d-version", d.version);
      set("d-fips", d.fips_module || "n/a");
      set("d-fips-enabled", d.fips_enabled ? "yes" : "no");
      set("d-lifecycle", d.lifecycle_enabled ? d.lifecycle_state : "disabled");
      set("d-lifecycle-reason", d.lifecycle_enabled ? (d.lifecycle_reason || "n/a") : "n/a");
      set("d-peertls", d.peer_tls_enabled ? "enabled" : "disabled");
      set("d-cert-fp", d.peer_tls_enabled ? (d.peer_cert_fingerprint || "n/a") : "n/a");
      set("d-reload-count", d.peer_tls_enabled ? String(d.peer_reload_count) : "n/a");
      set("d-cred-state", d.auth_enabled ? d.credential_state : "disabled");
      set("d-cred-gen", d.auth_enabled && d.credential_generation ? String(d.credential_generation) : "n/a");
    }).catch(function () { /* network error; ignore */ });
  }

  function set(id, val) {
    var el = document.getElementById(id);
    if (el) el.textContent = val == null || val === "" ? "n/a" : val;
  }

  // --- Login (only on the login page) ---

  function showLoginError(text) {
    var errEl = document.getElementById("login-error");
    if (!errEl) return;
    errEl.textContent = text;
    errEl.className = "banner error show";
  }

  function hideLoginError() {
    var errEl = document.getElementById("login-error");
    if (!errEl) return;
    errEl.className = "banner error";
    errEl.textContent = "";
  }

  function initLogin() {
    var form = document.getElementById("login-form");
    if (!form) return;
    var submitting = false;
    form.addEventListener("submit", function (e) {
      e.preventDefault();
      if (submitting) return; // prevent duplicate submissions
      submitting = true;
      hideLoginError(); // clear any previous error
      var btn = document.getElementById("login-submit");
      btn.disabled = true;
      var password = document.getElementById("password").value;
      fetch("/login", {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: "password=" + encodeURIComponent(password)
      }).then(function (res) {
        if (res.status === 503) {
          showLoginError("Service unavailable: no valid credential loaded. Try again later.");
          return;
        }
        if (res.status === 401) {
          showLoginError("Invalid password.");
          return;
        }
        if (res.ok || res.redirected) {
          window.location.href = "/";
          return;
        }
        showLoginError("Login failed (HTTP " + res.status + ").");
      }).catch(function (e) {
        showLoginError("Network error: " + e.message);
      }).then(function () {
        // Always re-enable the button after the response is handled.
        submitting = false;
        btn.disabled = false;
      });
    });
  }

  // --- Cluster View (Milestone 6B Stage 1) ---

  var CV_POLL_MS = 15000;

  // Node colors. DEGRADED is an amber caution color — it is NOT rendered
  // green like READY. Network failure (unreachable/incomplete, slate) is
  // visually distinct from a local authorization block (violet). The
  // legend in index.html mirrors this mapping exactly.
  var CV_COLORS = {
    local: "#2563eb",
    ready: "#16a34a",
    degraded: "#d97706",
    recovery: "#dc2626",
    observedUnknown: "#64748b",
    unreachable: "#94a3b8",
    localBlocked: "#7c3aed",
    rejected: "#ea580c",
    notObserved: "#cbd5e1"
  };

  var cvState = {
    data: null,
    selected: null,
    viewX: 0,
    viewY: 0,
    viewW: 800,
    viewH: 400,
    fitW: 800,
    fitH: 400,
    fitted: false,
    lastCount: -1,
    dragging: false,
    dragMoved: false,
    dragCaptured: false,
    dragStartX: 0,
    dragStartY: 0,
    lastViewX: 0,
    lastViewY: 0,
    pollTimer: null,
    requesting: false,
    lastFetchSeq: 0,
    abortCtrl: null,
    inView: true
  };

  function cvNodeColor(rv) {
    if (rv.is_local) return CV_COLORS.local;
    switch (rv.observation_outcome) {
      case "observed":
        var s = (rv.lifecycle_state || "").toUpperCase();
        if (s === "READY") return CV_COLORS.ready;
        if (s === "DEGRADED") return CV_COLORS.degraded;
        if (s === "SYNCING") return CV_COLORS.degraded;
        if (s === "RECOVERY_REQUIRED") return CV_COLORS.recovery;
        if (s === "") return CV_COLORS.observedUnknown;
        return CV_COLORS.degraded;
      case "unreachable":
      case "incomplete":
        return CV_COLORS.unreachable;
      case "local_blocked":
        return CV_COLORS.localBlocked;
      case "peer_rejected":
      case "invalid_response":
        return CV_COLORS.rejected;
      default:
        // not_attempted, missing_discovery, or an unknown outcome.
        return CV_COLORS.notObserved;
    }
  }

  function cvNodeLabel(rv) {
    var id = rv.identity || "unknown";
    if (id.length > 24) id = id.substring(0, 21) + "…";
    return id;
  }

  // cvStateLabel is the short label drawn inside the node circle.
  function cvStateLabel(rv) {
    if (rv.is_local) return "LOCAL";
    if (rv.observation_outcome === "observed") {
      var s = (rv.lifecycle_state || "").toUpperCase();
      if (s === "RECOVERY_REQUIRED") return "RECOVERY";
      if (s === "") return "UNKNOWN";
      return s.length > 12 ? s.substring(0, 12) : s;
    }
    var map = {
      unreachable: "UNREACHABLE",
      incomplete: "INCOMPLETE",
      peer_rejected: "REJECTED",
      local_blocked: "BLOCKED",
      invalid_response: "INVALID",
      not_attempted: "NOT TRIED",
      missing_discovery: "MISSING"
    };
    return map[rv.observation_outcome] || "UNKNOWN";
  }

  // cvSortedReplicas returns the replicas in a deterministic,
  // identity-based order: the local replica first, then all other members
  // sorted by identity. Unchanged membership therefore produces an
  // unchanged order and unchanged node positions — nodes never rotate or
  // move merely because the backend returned observations in a different
  // completion order.
  function cvSortedReplicas(data) {
    var replicas = ((data && data.replicas) || []).slice();
    replicas.sort(function (a, b) {
      var al = a.is_local ? 1 : 0;
      var bl = b.is_local ? 1 : 0;
      if (al !== bl) return bl - al;
      var ai = String(a.identity || "");
      var bi = String(b.identity || "");
      if (ai < bi) return -1;
      if (ai > bi) return 1;
      return 0;
    });
    return replicas;
  }

  // cvComputeLayout returns an adaptive circular layout centered at
  // (0,0). The radius is derived from the actual node count so adjacent
  // nodes keep a minimum spacing (minSpacing SVG units) well beyond ten
  // replicas — there is no fixed radius cap.
  function cvComputeLayout(count) {
    if (count <= 0) return { positions: [], radius: 0 };
    if (count === 1) return { positions: [{ x: 0, y: 0 }], radius: 0 };
    var minSpacing = 76;
    var radius = Math.max(120, (count * minSpacing) / (2 * Math.PI));
    // For small counts the straight-line (chord) distance between adjacent
    // nodes shrinks; enforce the minimum spacing on the chord as well.
    var chordLimit = minSpacing / (2 * Math.sin(Math.PI / count));
    if (radius < chordLimit) radius = chordLimit;
    var positions = [];
    for (var i = 0; i < count; i++) {
      var angle = (2 * Math.PI * i / count) - Math.PI / 2;
      positions.push({
        x: radius * Math.cos(angle),
        y: radius * Math.sin(angle)
      });
    }
    return { positions: positions, radius: radius };
  }

  function cvRenderTopology() {
    var svg = document.getElementById("cv-topology");
    var nodesG = document.getElementById("cv-nodes");
    var edgesG = document.getElementById("cv-edges");
    if (!svg || !nodesG) return;
    // Remember which node (if any) has keyboard focus so focus can be
    // restored after the re-render; selection and focus survive refreshes.
    var focusedIdentity = null;
    var active = document.activeElement;
    if (active && active.getAttribute) {
      focusedIdentity = active.getAttribute("data-identity");
    }
    nodesG.innerHTML = "";
    if (edgesG) edgesG.innerHTML = "";
    if (!cvState.data) return;

    var replicas = cvSortedReplicas(cvState.data);
    var layout = cvComputeLayout(replicas.length);
    var positions = layout.positions;

    // Draw edges: observation relationships from the local observer's
    // perspective (a dashed line means "the local replica successfully
    // observed this peer's status" — NOT gossip traffic; the caption below
    // the diagram states this explicitly). Only successfully observed
    // peers get an edge.
    var localIdx = -1;
    for (var i = 0; i < replicas.length; i++) {
      if (replicas[i].is_local) { localIdx = i; break; }
    }
    if (edgesG && localIdx >= 0) {
      for (var j = 0; j < replicas.length; j++) {
        if (j === localIdx) continue;
        var rv = replicas[j];
        if (rv.observation_outcome !== "observed") continue;
        var line = document.createElementNS("http://www.w3.org/2000/svg", "line");
        line.setAttribute("x1", positions[localIdx].x);
        line.setAttribute("y1", positions[localIdx].y);
        line.setAttribute("x2", positions[j].x);
        line.setAttribute("y2", positions[j].y);
        line.setAttribute("stroke", "#94a3b8");
        line.setAttribute("stroke-width", "1.5");
        line.setAttribute("stroke-dasharray", "4,3");
        line.setAttribute("opacity", "0.5");
        edgesG.appendChild(line);
      }
    }

    // Draw nodes.
    var NS = "http://www.w3.org/2000/svg";
    replicas.forEach(function (rv, i) {
      var pos = positions[i];
      var g = document.createElementNS(NS, "g");
      g.setAttribute("class", "cv-node");
      g.setAttribute("data-identity", rv.identity);
      g.setAttribute("tabindex", "0");
      g.setAttribute("role", "button");
      g.setAttribute("aria-label", "Replica " + (rv.identity || "unknown") +
        " (" + (rv.observation_outcome || "unknown") +
        (rv.lifecycle_state ? ", " + rv.lifecycle_state : "") + ")");
      g.style.cursor = "pointer";

      // <title> exposes the full identity on hover (long identities are
      // truncated in the visible label but remain inspectable).
      var titleEl = document.createElementNS(NS, "title");
      titleEl.textContent = rv.identity || "unknown";
      g.appendChild(titleEl);

      var circle = document.createElementNS(NS, "circle");
      circle.setAttribute("cx", pos.x);
      circle.setAttribute("cy", pos.y);
      circle.setAttribute("r", "24");
      circle.setAttribute("fill", cvNodeColor(rv));
      circle.setAttribute("fill-opacity", "0.15");
      circle.setAttribute("stroke", cvNodeColor(rv));
      circle.setAttribute("stroke-width", "2");
      if (rv.is_local) {
        circle.setAttribute("stroke-width", "3");
      }
      if (cvState.selected === rv.identity) {
        circle.setAttribute("stroke-width", "3.5");
      }
      g.appendChild(circle);

      var text = document.createElementNS(NS, "text");
      text.setAttribute("x", pos.x);
      text.setAttribute("y", pos.y + 40);
      text.setAttribute("text-anchor", "middle");
      text.setAttribute("font-size", "11");
      text.setAttribute("fill", "#6b7280");
      text.setAttribute("font-family", "ui-monospace, 'SF Mono', Menlo, Consolas, monospace");
      text.textContent = cvNodeLabel(rv);
      g.appendChild(text);

      // State label inside the circle (explicit "UNKNOWN" when the state
      // is not reported — never silently blank).
      var stateText = document.createElementNS(NS, "text");
      stateText.setAttribute("x", pos.x);
      stateText.setAttribute("y", pos.y + 4);
      stateText.setAttribute("text-anchor", "middle");
      stateText.setAttribute("font-size", "10");
      stateText.setAttribute("font-weight", "600");
      stateText.setAttribute("fill", cvNodeColor(rv));
      stateText.textContent = cvStateLabel(rv);
      g.appendChild(stateText);

      // Click handler (suppressed immediately after a pan drag so dragging
      // across a node does not select it).
      g.addEventListener("click", function () {
        if (cvState.dragMoved) return;
        cvSelectNode(rv);
      });
      // Keyboard: Enter or Space selects.
      g.addEventListener("keydown", function (e) {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          cvSelectNode(rv);
        }
      });
      nodesG.appendChild(g);
    });

    // Restore keyboard focus to the same node after the re-render.
    if (focusedIdentity) {
      for (var k = 0; k < nodesG.childNodes.length; k++) {
        var child = nodesG.childNodes[k];
        if (child.getAttribute && child.getAttribute("data-identity") === focusedIdentity) {
          child.focus();
          break;
        }
      }
    }

    cvApplyViewTransform();
  }

  function cvApplyViewTransform() {
    var svg = document.getElementById("cv-topology");
    if (!svg) return;
    svg.setAttribute("viewBox", cvState.viewX + " " + cvState.viewY + " " + cvState.viewW + " " + cvState.viewH);
  }

  function cvSelectNode(rv) {
    cvState.selected = rv.identity;
    cvRenderDetail(rv);
    cvRenderTopology(); // re-render to show selection highlight
    // Keep keyboard focus on the selected node.
    var nodesG = document.getElementById("cv-nodes");
    if (nodesG) {
      for (var k = 0; k < nodesG.childNodes.length; k++) {
        var child = nodesG.childNodes[k];
        if (child.getAttribute && child.getAttribute("data-identity") === rv.identity) {
          child.focus();
          break;
        }
      }
    }
  }

  // cvRenderDetail renders the detail panel for one replica. A null/undefined
  // argument restores the empty selection state (it must never throw). Every
  // value is escaped, and semantically unknown values are rendered
  // explicitly as "unknown" — never as zero, blank, or "n/a" guesswork.
  function cvRenderDetail(rv) {
    var panel = document.getElementById("cv-detail");
    if (!panel) return;
    if (!rv) {
      panel.innerHTML = '<div class="cv-detail-empty">Select a node to see details.</div>';
      return;
    }
    var UNKNOWN = "unknown";
    function yn(v) { return v == null ? UNKNOWN : (v ? "yes" : "no"); }
    function val(v) { return (v === "" || v == null) ? UNKNOWN : String(v); }
    var observed = rv.observation_outcome === "observed";
    var rows = [
      ["Identity", val(rv.identity)],
      ["Node ID", val(rv.node_id)],
      ["Local", rv.is_local ? "yes" : "no"],
      ["Expected", rv.is_expected ? "yes" : "no"],
      ["Unexpected", rv.is_unexpected ? "yes" : "no"],
      ["Discovery", val(rv.discovery_state)],
      ["Outcome", val(rv.observation_outcome)],
      ["Metadata", observed ? (rv.metadata_present ? "present" : "missing") : UNKNOWN],
      ["Lifecycle state", val(rv.lifecycle_state)],
      ["Lifecycle authorized", yn(rv.lifecycle_authorized)],
      ["Ready (effective)", yn(rv.ready)],
      ["Bootstrap source", yn(rv.bootstrap_source_eligible)],
      ["Cluster ID", val(rv.cluster_id)],
      ["Epoch ID", val(rv.epoch_id)],
      ["Generation", rv.generation ? String(rv.generation) : UNKNOWN],
      ["Version", val(rv.version)],
      ["Cert FP", rv.cert_fingerprint ? rv.cert_fingerprint.substring(0, 16) + "…" : UNKNOWN],
      ["Observed at", val(rv.observed_at)],
      ["Reason", val(rv.diagnostic_reason)],
      ["Remote reason", val(rv.remote_reason)]
    ];
    var html = '<div class="cv-detail-title">' + escapeHTML(rv.identity || UNKNOWN) + "</div>";
    rows.forEach(function (r) {
      html += '<div class="cv-detail-row"><span class="cv-detail-label">' + escapeHTML(r[0]) +
              '</span><span class="cv-detail-value">' + escapeHTML(r[1]) + "</span></div>";
    });
    panel.innerHTML = html;
  }

  function cvUpdateSummary() {
    var d = cvState.data;
    if (!d) return;
    set("cv-observer", "Observer: " + (d.observer_id || "unknown"));
    var epochText = "Epoch: " + (d.epoch_id ? d.epoch_id.substring(0, 13) + "…" : "unknown");
    epochText += " (" + String(d.epoch_consistency || "unknown").replace(/_/g, " ") + ")";
    set("cv-epoch", epochText);
    var discText = "Discovery: " + (d.discovery_mode || "unknown") +
      " · " + (d.discovered_peer_count || 0) + " discovered · " +
      (d.expected_replicas || 0) + " expected";
    discText += d.discovery_last_updated
      ? " · updated " + d.discovery_last_updated
      : " · never updated";
    set("cv-discovery", discText);
    set("cv-counts",
      (d.ready_count || 0) + " READY · " +
      (d.observed_count || 0) + " observed · " +
      (d.unreachable_count || 0) + " unreachable · " +
      (d.unavailable_count || 0) + " unavailable · " +
      (d.missing_count || 0) + " missing");
    set("cv-aggregated-at", "Aggregated: " + (d.aggregated_at || "unknown"));
    var partialEl = document.getElementById("cv-partial");
    if (partialEl) partialEl.hidden = !d.partial_aggregation;
    var staleEl = document.getElementById("cv-stale");
    if (staleEl) staleEl.hidden = !d.discovery_stale;
    // Non-blocking warnings derived from the snapshot: stale discovery and
    // partial aggregation. These never cover the topology or its controls.
    var warnings = [];
    if (d.discovery_stale) {
      warnings.push("Discovery data is stale" +
        (d.discovery_last_updated ? " (last updated " + d.discovery_last_updated + ")" : "") + ".");
    }
    if (d.partial_aggregation) {
      warnings.push("Partial aggregation: not every replica was successfully observed.");
    }
    // Truncated membership is NEVER silently hidden: the warning states the
    // omitted count so the diagram is never mistaken for the entire
    // cluster.
    if (d.omitted_member_count > 0) {
      warnings.push("Membership truncated: " + d.omitted_member_count +
        " member(s) omitted to respect the display limit — this diagram does NOT show the entire cluster.");
    }
    cvShowWarning(warnings.join(" "));
  }

  // cvShowWarning displays (or clears, when text is empty) the in-flow
  // warning strip below the summary bar. It deliberately does NOT cover the
  // topology: the retained snapshot and its controls stay usable.
  function cvShowWarning(text) {
    var el = document.getElementById("cv-warning");
    if (!el) return;
    if (!text) {
      el.hidden = true;
      el.textContent = "";
      return;
    }
    el.textContent = text;
    el.hidden = false;
  }

  // cvLoadClusterView fetches the cluster view. Lifecycle guarantees:
  //   - No overlapping requests (the `requesting` guard);
  //   - A sequence number ensures a delayed response never replaces newer
  //     observations;
  //   - The last useful snapshot, selection, and viewport are preserved on
  //     ordinary refresh failures (the warning strip is in-flow and never
  //     covers the topology);
  //   - The loading overlay is shown only before the first successful
  //     snapshot (and again while a retry is in flight after an initial
  //     failure) and dismissed as soon as a snapshot arrives;
  //   - BEFORE the first successful snapshot, failures never claim that a
  //     previous snapshot is being displayed — there is none. The initial
  //     error state is visible in the overlay, and the Refresh control
  //     remains reachable so retry is always possible.
  function cvLoadClusterView() {
    if (cvState.requesting) return; // no overlapping requests
    cvState.requesting = true;
    var seq = ++cvState.lastFetchSeq;
    // Cancel any obsolete in-flight request (defensive: the guard above
    // normally prevents overlap).
    if (cvState.abortCtrl) {
      try { cvState.abortCtrl.abort(); } catch (e) { /* no-op */ }
    }
    cvState.abortCtrl = (typeof AbortController !== "undefined") ? new AbortController() : null;
    var opts = cvState.abortCtrl ? { signal: cvState.abortCtrl.signal } : {};
    // Before the first successful snapshot the loading state is actually
    // visible (the overlay explains the empty state while the fetch runs).
    if (!cvState.data) {
      var loadingOverlay = document.getElementById("cv-topology-overlay");
      if (loadingOverlay) {
        loadingOverlay.hidden = false;
        document.getElementById("cv-overlay-text").textContent = "Loading…";
      }
    }
    apiFetch("/api/clusterview", opts).then(function (res) {
      if (res.status === 401) { return null; } // apiFetch already redirects
      if (!res.ok) {
        if (cvState.data) {
          // A snapshot exists: keep it and warn without obstructing it.
          cvShowWarning("Cluster view refresh failed (HTTP " + res.status + "). Showing last snapshot.");
        } else {
          // No snapshot has EVER been displayed: never claim one is being
          // shown. The initial error state is visible in the overlay; the
          // Refresh control stays reachable and polling retries.
          var overlay = document.getElementById("cv-topology-overlay");
          if (overlay) {
            overlay.hidden = false;
            document.getElementById("cv-overlay-text").textContent =
              "Cluster view failed to load (HTTP " + res.status + "). The view will retry automatically; Refresh is available.";
          }
        }
        return null;
      }
      return res.json();
    }).then(function (data) {
      if (!data) return;
      if (seq !== cvState.lastFetchSeq) return; // stale response: superseded
      cvState.data = data;
      var overlay = document.getElementById("cv-topology-overlay");
      if (overlay) overlay.hidden = true; // dismiss the loading overlay
      cvUpdateSummary();
      var count = (data.replicas || []).length;
      // Fit to content on the first load and whenever the membership size
      // changes; ordinary refreshes preserve the user's viewport.
      if (!cvState.fitted || count !== cvState.lastCount) {
        cvState.lastCount = count;
        cvFitView();
      }
      cvRenderTopology();
      // Preserve selection if the node still exists; clear it safely (and
      // restore the empty state) when the replica is genuinely removed.
      if (cvState.selected) {
        var found = null;
        var reps = data.replicas || [];
        for (var i = 0; i < reps.length; i++) {
          if (reps[i].identity === cvState.selected) { found = reps[i]; break; }
        }
        if (found) {
          cvRenderDetail(found);
        } else {
          cvState.selected = null;
          cvRenderDetail(null);
        }
      }
      // Piggyback (Milestone 6B Stage 2): telemetry refreshes on the same
      // coordinated polling lifecycle as the cluster view — no second
      // timer. Fire-and-forget: the telemetry panel has its own overlap
      // guard and error reporting, and a telemetry failure never affects
      // the cluster view.
      telLoadTelemetry();
    }).catch(function () {
      if (seq !== cvState.lastFetchSeq) return; // superseded: ignore
      if (!cvState.data) {
        // No snapshot yet: the overlay explains the empty state. The
        // Refresh control remains reachable above the topology.
        var overlay = document.getElementById("cv-topology-overlay");
        if (overlay) {
          overlay.hidden = false;
          document.getElementById("cv-overlay-text").textContent =
            "Network error. The view will retry automatically.";
        }
      } else {
        cvShowWarning("Network error refreshing cluster view. Showing last snapshot.");
      }
    }).then(function () {
      cvState.requesting = false;
      cvState.abortCtrl = null;
    });
  }

  // cvFitView sets the viewBox to the actual content bounds (fit to
  // content) with the SVG element's aspect ratio — not a reset to a fixed
  // viewBox.
  function cvFitView() {
    var svg = document.getElementById("cv-topology");
    if (!svg) return;
    var count = cvState.data ? (cvState.data.replicas || []).length : 0;
    var layout = cvComputeLayout(count);
    var pad = 96; // label space below nodes plus margin
    var half = (count <= 1) ? 140 : layout.radius + pad;
    var w = half * 2;
    var h = half * 2;
    var aspect = (svg.clientWidth && svg.clientHeight) ? (svg.clientWidth / svg.clientHeight) : 2;
    if (w / h < aspect) { w = h * aspect; } else { h = w / aspect; }
    cvState.fitW = w;
    cvState.fitH = h;
    cvState.viewW = w;
    cvState.viewH = h;
    cvState.viewX = -w / 2;
    cvState.viewY = -h / 2;
    cvState.fitted = true;
    cvApplyViewTransform();
  }

  // cvZoom scales the viewport about its center, clamped to explicit zoom
  // limits relative to the fit-to-content extents (5x in, 5x out).
  function cvZoom(factor) {
    var minW = cvState.fitW * 0.2;
    var maxW = cvState.fitW * 5;
    var cx = cvState.viewX + cvState.viewW / 2;
    var cy = cvState.viewY + cvState.viewH / 2;
    var nw = Math.max(minW, Math.min(maxW, cvState.viewW * factor));
    var nh = nw * (cvState.fitH / cvState.fitW);
    cvState.viewW = nw;
    cvState.viewH = nh;
    cvState.viewX = cx - nw / 2;
    cvState.viewY = cy - nh / 2;
    cvApplyViewTransform();
  }

  // cvInitPolling implements the polling lifecycle: polling runs only when
  // auto-refresh is checked, the document is visible, and the cluster view
  // is in the viewport. It never polls uncontrolled in the background.
  function cvInitPolling() {
    var autoEl = document.getElementById("cv-auto");
    function pollingAllowed() {
      return !!(autoEl && autoEl.checked) && !document.hidden && cvState.inView;
    }
    function schedule() {
      if (cvState.pollTimer) {
        clearTimeout(cvState.pollTimer);
        cvState.pollTimer = null;
      }
      if (!pollingAllowed()) return;
      cvState.pollTimer = setTimeout(function () {
        cvLoadClusterView();
        schedule();
      }, CV_POLL_MS);
    }
    function resume() {
      if (!pollingAllowed()) return;
      if (!cvState.requesting) cvLoadClusterView();
      schedule();
    }
    if (autoEl) {
      autoEl.addEventListener("change", function () {
        if (autoEl.checked) { resume(); } else { schedule(); }
      });
    }
    document.addEventListener("visibilitychange", function () {
      if (document.hidden) { schedule(); } else { resume(); }
    });
    var container = document.getElementById("cv-topology-container");
    if (container && typeof IntersectionObserver !== "undefined") {
      var obs = new IntersectionObserver(function (entries) {
        cvState.inView = entries[0].isIntersecting;
        if (cvState.inView) { resume(); } else { schedule(); }
      });
      obs.observe(container);
    }
    schedule();
  }

  function initClusterView() {
    var container = document.getElementById("cv-topology-container");
    if (!container) return;

    // Manual refresh.
    var refreshBtn = document.getElementById("cv-refresh");
    if (refreshBtn) refreshBtn.addEventListener("click", cvLoadClusterView);

    // Fit view and explicit zoom controls.
    var fitBtn = document.getElementById("cv-fit");
    if (fitBtn) fitBtn.addEventListener("click", cvFitView);
    var zoomInBtn = document.getElementById("cv-zoom-in");
    if (zoomInBtn) zoomInBtn.addEventListener("click", function () { cvZoom(0.8); });
    var zoomOutBtn = document.getElementById("cv-zoom-out");
    if (zoomOutBtn) zoomOutBtn.addEventListener("click", function () { cvZoom(1.25); });

    // Pan via pointer events (mouse, touch, and pen; touch-action:none in
    // CSS prevents the browser from stealing the gesture for scrolling).
    //
    // Pointer capture is DEFERRED until the pointer actually moves beyond
    // the drag threshold: capturing immediately on pointerdown retargets
    // every subsequent pointer event (and the click that follows it) to
    // the SVG element, so a real physical click on a node would never
    // reach the node. Without capture until a drag starts, a normal click
    // keeps its natural targeting (the node is selected), while a drag
    // captures on the first movement beyond the threshold and pans — and
    // the click suppression guard (dragMoved) plus capture retargeting
    // ensure dragging never selects a node. pointerdown is NOT
    // preventDefault'ed for the same reason (CSS user-select:none in
    // styles.css prevents text selection during a drag instead).
    var svg = document.getElementById("cv-topology");
    if (svg) {
      svg.addEventListener("pointerdown", function (e) {
        cvState.dragging = true;
        cvState.dragMoved = false;
        cvState.dragCaptured = false;
        cvState.dragStartX = e.clientX;
        cvState.dragStartY = e.clientY;
        cvState.lastViewX = cvState.viewX;
        cvState.lastViewY = cvState.viewY;
      });
      svg.addEventListener("pointermove", function (e) {
        if (!cvState.dragging) return;
        var dx = e.clientX - cvState.dragStartX;
        var dy = e.clientY - cvState.dragStartY;
        if (!cvState.dragCaptured && (Math.abs(dx) > 3 || Math.abs(dy) > 3)) {
          // The pointer has actually moved: this is a pan gesture, not a
          // click. Capture from this point on so the gesture keeps panning
          // even when the pointer leaves the SVG or a node.
          cvState.dragMoved = true;
          cvState.dragCaptured = true;
          if (svg.setPointerCapture) {
            try { svg.setPointerCapture(e.pointerId); } catch (err) { /* no-op */ }
          }
        }
        if (!cvState.dragCaptured) return; // below threshold: not a pan yet
        var scale = cvState.viewW / (svg.clientWidth || 1);
        cvState.viewX = cvState.lastViewX - dx * scale;
        cvState.viewY = cvState.lastViewY - dy * scale;
        cvApplyViewTransform();
      });
      svg.addEventListener("pointerup", function (e) {
        cvState.dragging = false;
        if (cvState.dragCaptured && svg.releasePointerCapture &&
            svg.hasPointerCapture && svg.hasPointerCapture(e.pointerId)) {
          try { svg.releasePointerCapture(e.pointerId); } catch (err) { /* no-op */ }
        }
        cvState.dragCaptured = false;
      });
      svg.addEventListener("pointercancel", function (e) {
        cvState.dragging = false;
        if (cvState.dragCaptured && svg.releasePointerCapture &&
            svg.hasPointerCapture && svg.hasPointerCapture(e.pointerId)) {
          try { svg.releasePointerCapture(e.pointerId); } catch (err) { /* no-op */ }
        }
        cvState.dragCaptured = false;
      });
      // Zoom via wheel.
      svg.addEventListener("wheel", function (e) {
        e.preventDefault();
        cvZoom(e.deltaY > 0 ? 1.1 : 0.9);
      }, { passive: false });
    }

    // Initial load + polling.
    cvLoadClusterView();
    cvInitPolling();
  }

  // --- Telemetry (Milestone 6B Stage 2) ---
  //
  // The telemetry panel shows the locally collected event stream plus
  // bounded peer observations aggregated by GET /api/telemetry. Polling is
  // coordinated with the cluster view lifecycle: a refresh is piggybacked
  // on each successful cluster-view load (no second timer), plus one
  // initial fetch on page load, a manual Refresh button, and an immediate
  // fetch when the document becomes visible again. Polling never runs in
  // a hidden tab and in-flight work is cancelled on hide.
  //
  // INCREMENTAL COLLECTION (section 4 mechanism): the browser carries
  // per-SOURCE-replica cursors (identity, expected stream identity,
  // after-seq) and resends them with every poll via the `after` query
  // parameter, so repeated polls collect NEW history instead of
  // re-fetching the newest snapshot. Truncated pages (has_more + next_seq)
  // are followed with BOUNDED catch-up (a fixed number of continuation
  // rounds per poll); when the budget is exhausted, the incomplete
  // history is exposed explicitly — never implied to be complete.
  //
  // ALL browser-side state is bounded: event history (count-capped, with
  // explicit accounting for browser-discarded events), per-identity
  // cursors / stream tracking / restart flags / gap evidence / omitted-
  // snapshot accounting (capped, with eviction watermarks), and rendered
  // rows. Stream restarts are detected both client-side (stream identity
  // change) and from the server's explicit stream_restarted flag; a
  // restarted stream is never silently continued.
  //
  // LOSS EVIDENCE PERSISTENCE: history-loss information (gap reports,
  // restarts, intentionally omitted older snapshot history) is persistent
  // per source identity — a later successful continuation page never
  // erases the evidence that an earlier page reported a gap. When the
  // identity cap is exceeded, an evicted identity retains only its
  // bounded cursor watermark; when even that watermark is forgotten, the
  // loss is accounted explicitly (telState.forgotten) instead of claiming
  // previously discarded events can never be reintroduced under arbitrary
  // membership churn.

  var TEL_MAX_HISTORY = 200;    // browser-side bounded event history (count)
  var TEL_RENDER_MAX = 100;     // bounded rendered rows per refresh
  var TEL_MAX_IDENTITIES = 64;  // bounded per-identity bookkeeping (cursors,
                                // stream tracking, restart flags) — matches
                                // the server's membership cap, so a healthy
                                // cluster never evicts a live cursor
  var TEL_CATCHUP_MAX = 2;      // bounded continuation rounds per poll
                                // (bounded catch-up, never an unlimited loop)
  var TEL_PAGE_LIMIT = 50;      // events requested per replica per request
                                // (the server hard-clamps to its own bounds)

  var telState = {
    data: null,
    history: [],        // [{identity, ev}] — bounded, insertion-ordered
    seen: {},           // "streamID:seq" -> true (dedup key)
    cursors: {},        // identity -> {streamId, afterSeq}: INCREMENTAL
                        // per-SOURCE-stream cursors (never per serving web
                        // replica — Kubernetes load balancing may route
                        // consecutive polls to different observers)
    identityOrder: [],  // bounded recency order of cursor identities
    evicted: {},        // identity -> watermark {streamId, afterSeq} of
                        // evicted cursors (bounded): a reappearing identity
                        // CONTINUES from its last collected sequence instead
                        // of re-snapshotting history the browser dropped
    evictedOrder: [],
    restarted: {},      // identity -> true when the stream identity changed
    gaps: {},           // identity -> true: PERSISTENT history-loss evidence.
                        // A page reporting gap_before_cursor (or a stream
                        // restart) records the loss for that source
                        // permanently: a LATER SUCCESSFUL continuation page
                        // never erases the evidence that an earlier page
                        // reported a gap. Bounded by the identity cap (an
                        // evicted identity's evidence is forgotten with its
                        // collection state — accounted via `forgotten`).
    omittedOlder: {},   // identity -> count of older retained events
                        // intentionally omitted from a fresh snapshot
                        // (has_more without a forward continuation cursor).
                        // Persisted (max observed) and explicitly reported:
                        // forward cursors never collect it.
    forgotten: 0,       // count of collection-state entries entirely
                        // forgotten under bounded identity churn (cursor
                        // watermark cap exceeded). For a forgotten identity
                        // no loss evidence is retained, and previously
                        // discarded events MAY reappear if that identity is
                        // re-snapshotted — the UI says so instead of
                        // claiming evicted events can never return.
    filter: "",         // lowercased message-ID substring filter
    requesting: false,
    abortCtrl: null,
    gen: 0,             // generation token: aborted loops bail out
    lastError: null,
    browserEvicted: 0,  // events discarded by the bounded browser history
    catchupPending: false // bounded catch-up budget exhausted with more to collect
  };

  // telActiveRequest is the SIMPLE SHARED REQUEST-OWNERSHIP slot coordinating
  // the two kinds of GET /api/telemetry request the browser makes: "live"
  // (a normal telemetry poll) and "history" (a selected-message historical
  // retrieval). It is null when free. Live polling and historical retrieval
  // NEVER run simultaneously — whichever requests the slot first holds it
  // until it completes, is cancelled, or errors; the other kind is skipped
  // (not queued, not retried automatically) while the slot is held by the
  // other. Every completion, cancellation, and error path MUST release the
  // slot exactly once (releaseTelRequestOwnership), so a stuck owner can
  // never permanently block the other kind of request.
  var telActiveRequest = null;

  function acquireTelRequestOwnership(kind) {
    if (telActiveRequest !== null && telActiveRequest !== kind) return false;
    telActiveRequest = kind;
    return true;
  }

  function releaseTelRequestOwnership(kind) {
    if (telActiveRequest === kind) telActiveRequest = null;
  }

  function telEventKey(ev) {
    return ev.stream_id + ":" + ev.seq;
  }

  // telDeepCopy returns an independent copy of a JSON-derived value,
  // INCLUDING nested event detail fields (the per-event counts object and
  // any nested arrays/objects): the public history() interface promises
  // snapshot copies, so it must never hand out references that callers
  // could mutate into browser state.
  function telDeepCopy(v) {
    if (v === null || typeof v !== "object") return v;
    if (Array.isArray(v)) {
      var arr = new Array(v.length);
      for (var i = 0; i < v.length; i++) arr[i] = telDeepCopy(v[i]);
      return arr;
    }
    var out = {};
    Object.keys(v).forEach(function (k) { out[k] = telDeepCopy(v[k]); });
    return out;
  }

  // telTouchIdentity keeps the per-identity bookkeeping maps BOUNDED:
  // identities are tracked in a recency-ordered FIFO capped at
  // TEL_MAX_IDENTITIES. Evicting a cursor retains a bounded watermark so
  // a reappearing identity continues incrementally (preventing repeated
  // snapshots from re-introducing previously evicted events and
  // displacing useful history).
  function telTouchIdentity(identity) {
    if (telState.cursors[identity]) {
      var idx = telState.identityOrder.indexOf(identity);
      if (idx >= 0) telState.identityOrder.splice(idx, 1);
      telState.identityOrder.push(identity); // refresh recency
      return;
    }
    var wm = telState.evicted[identity];
    telState.cursors[identity] = wm
      ? { streamId: wm.streamId, afterSeq: wm.afterSeq } // continue, never re-snapshot
      : { streamId: "", afterSeq: 0 };
    telState.identityOrder.push(identity);
    while (telState.identityOrder.length > TEL_MAX_IDENTITIES) {
      var old = telState.identityOrder.shift();
      var cur = telState.cursors[old];
      if (!cur) continue;
      if (!telState.evicted[old]) telState.evictedOrder.push(old);
      telState.evicted[old] = { streamId: cur.streamId, afterSeq: cur.afterSeq };
      delete telState.cursors[old];
      // The evicted identity's loss evidence (restart flags, gap reports,
      // omitted-snapshot accounting) is forgotten together with its cursor;
      // the retained watermark below is the only surviving collection state.
      delete telState.restarted[old];
      delete telState.gaps[old];
      delete telState.omittedOlder[old];
    }
    while (telState.evictedOrder.length > TEL_MAX_IDENTITIES) {
      // The watermark itself is forgotten: for this identity NO collection
      // state survives. Account for it explicitly instead of claiming
      // previously discarded events can never be reintroduced under
      // arbitrary membership churn (a re-snapshot of a forgotten identity
      // starts from zero again).
      delete telState.evicted[telState.evictedOrder.shift()];
      telState.forgotten++;
    }
  }

  function telTruncate(s, n) {
    s = String(s == null ? "" : s);
    return s.length > n ? s.substring(0, n - 1) + "…" : s;
  }

  // telMergePage merges one replica's telemetry page into the bounded
  // browser-side history using that source's INCREMENTAL cursor:
  //   - a changed stream identity (client-side or the server's explicit
  //     stream_restarted flag) means the peer restarted its event stream:
  //     the restart is recorded explicitly and the cursor resets to
  //     snapshot mode for the NEW stream — the old stream is never
  //     silently continued;
  //   - events at or below the established cursor sequence for the same
  //     stream are stale redeliveries (already accounted for, or
  //     deliberately evicted from the bounded history) and are skipped —
  //     repeated snapshots can never re-introduce evicted events and
  //     displace useful newer history;
  //   - the cursor advances to NextSeq when the page was truncated,
  //     otherwise to the last collected sequence. An empty page never
  //     resets an established cursor.
  //
  // LOSS EVIDENCE IS PERSISTENT: a page reporting gap_before_cursor (or a
  // stream restart) records the loss for that source permanently — a later
  // successful continuation page must not erase the evidence that an
  // earlier page reported a gap. A fresh snapshot that intentionally
  // omits older retained history (has_more WITHOUT a forward continuation
  // cursor) is likewise recorded explicitly: forward cursors never
  // collect that history, and the omission stays reported.
  function telMergePage(identity, page) {
    if (!page) return;
    telTouchIdentity(identity);
    var cursor = telState.cursors[identity];

    var serverRestart = !!page.stream_restarted;
    var identityChanged = !!(cursor.streamId && page.stream_id && cursor.streamId !== page.stream_id);
    if (serverRestart || identityChanged) {
      telState.restarted[identity] = true;
      cursor.streamId = page.stream_id || "";
      cursor.afterSeq = 0; // snapshot the NEW stream; never continue the old
    } else if (page.stream_id) {
      cursor.streamId = page.stream_id;
    }
    // Persistent history-loss evidence (never erased by later clean pages).
    if (page.gap_before_cursor || serverRestart || identityChanged) {
      telState.gaps[identity] = true;
    }
    // Intentionally omitted older snapshot history: a fresh snapshot that
    // trimmed older retained events carries has_more WITHOUT next_seq —
    // forward cursors cannot reach it. Record the omission explicitly.
    var pageEvents = page.events || [];
    if (page.has_more && !(page.next_seq > 0)) {
      var omitted = (page.count || 0) - pageEvents.length;
      if (omitted > 0 && omitted > (telState.omittedOlder[identity] || 0)) {
        telState.omittedOlder[identity] = omitted;
      }
    }

    var maxSeq = cursor.afterSeq;
    for (var i = 0; i < pageEvents.length; i++) {
      var ev = pageEvents[i];
      if (!ev) continue;
      // Capture into selected-message history BEFORE general-history
      // eviction (Stage 3A: preserve matching events despite displacement).
      selMsgCaptureEvent(identity, ev);
      // Stale-redelivery guard (see above).
      if (cursor.afterSeq > 0 && ev.seq <= cursor.afterSeq) continue;
      var key = telEventKey(ev);
      if (telState.seen[key]) continue; // already in history
      telState.seen[key] = true;
      telState.history.push({ identity: identity, ev: ev });
      if (ev.seq > maxSeq) maxSeq = ev.seq;
      if (telState.history.length > TEL_MAX_HISTORY) {
        var dropped = telState.history.shift(); // evict the oldest
        if (dropped) {
          delete telState.seen[telEventKey(dropped.ev)];
          telState.browserEvicted++; // account explicitly for browser-discarded history
        }
      }
    }
    // Advance the incremental cursor.
    if (page.has_more && page.next_seq > 0) {
      cursor.afterSeq = page.next_seq; // bounded-catch-up continuation point
    } else if (pageEvents.length > 0) {
      cursor.afterSeq = Math.max(cursor.afterSeq, page.last_seq || 0, maxSeq);
    }
  }

  // telBuildQuery renders the incremental request: the per-replica limit
  // plus one `after` cursor parameter per known source identity with
  // something to carry. Cursor count is bounded by TEL_MAX_IDENTITIES,
  // matching the server's cursor bound.
  function telBuildQuery() {
    var qs = "limit=" + TEL_PAGE_LIMIT;
    var sent = 0;
    for (var i = 0; i < telState.identityOrder.length && sent < TEL_MAX_IDENTITIES; i++) {
      var id = telState.identityOrder[i];
      var c = telState.cursors[id];
      if (!c || (c.afterSeq === 0 && !c.streamId)) continue; // nothing to carry
      qs += "&after=" + encodeURIComponent(id) + ":" + encodeURIComponent(c.streamId) + ":" + c.afterSeq;
      sent++;
    }
    return "/api/telemetry?" + qs;
  }

  // telLoadTelemetry runs one coordinated poll: the initial request plus
  // BOUNDED catch-up rounds while pages report a forward continuation
  // (has_more + next_seq). When the catch-up budget is exhausted with
  // more retained events, catchupPending exposes the incomplete history
  // explicitly. Document visibility is respected: no polling in a hidden
  // tab; in-flight work is cancelled on hide (generation token + abort).
  function telLoadTelemetry() {
    if (telState.requesting) return; // no overlapping requests
    if (document.hidden) return;     // never poll uncontrolled in a hidden tab
    // Shared request ownership: never start a live poll while a historical
    // retrieval owns the request slot (and vice versa — see telHistRetrieve).
    if (!acquireTelRequestOwnership("live")) return;
    telState.requesting = true;
    var gen = ++telState.gen;
    telState.catchupPending = false;

    function fetchRound() {
      var abortCtrl = (typeof AbortController !== "undefined") ? new AbortController() : null;
      telState.abortCtrl = abortCtrl;
      var opts = abortCtrl ? { signal: abortCtrl.signal } : {};
      return apiFetch(telBuildQuery(), opts).then(function (res) {
        if (gen !== telState.gen) return false; // superseded or aborted
        if (res.status === 401) return false;   // apiFetch already redirects
        if (!res.ok) {
          telState.lastError = "Telemetry refresh failed (HTTP " + res.status + ").";
          return false;
        }
        telState.lastError = null;
        return res.json().then(function (data) {
          if (gen !== telState.gen) return false;
          if (!data) return false;
          telState.data = data;
          var hasMore = false;
          var reps = data.replicas || [];
          for (var i = 0; i < reps.length; i++) {
            var rv = reps[i];
            if (!rv) continue;
            var p = rv.telemetry;
            telMergePage(rv.identity || "unknown", p);
            // Forward continuation exists only when the server reports a
            // truncation WITH a usable next-seq (snapshot-mode pages with
            // trimmed older history carry next_seq=0: older history is
            // not reachable forward — the flags report it honestly).
            if (p && p.has_more && p.next_seq > 0) hasMore = true;
          }
          return hasMore;
        });
      }).catch(function (e) {
        if (gen !== telState.gen) return false; // aborted/superseded
        if (e && e.name === "AbortError") return false;
        telState.lastError = "Network error refreshing telemetry: " + ((e && e.message) || "unknown");
        return false;
      });
    }

    function runRound(round) {
      return fetchRound().then(function (hasMore) {
        if (!hasMore || gen !== telState.gen) return false;
        if (round >= TEL_CATCHUP_MAX) return true; // budget exhausted: expose it
        return runRound(round + 1);
      });
    }

    runRound(0).then(function (stillMore) {
      telState.catchupPending = !!stillMore;
    }).catch(function () { /* errors are recorded in fetchRound */ }).then(function () {
      if (gen !== telState.gen) {
        // Superseded by an explicit cancel (document hide): the canceller
        // already released request ownership synchronously, and a newer
        // poll may already own the slot — never release again here.
        return;
      }
      telState.requesting = false;
      telState.abortCtrl = null;
      releaseTelRequestOwnership("live");
      telRender();
    });
  }

  // setTelemetryFilter narrows (or, with an empty argument, clears) the
  // event list to events for one message ID. Used by the filter input and
  // automatically after a confirmed submission.
  function setTelemetryFilter(messageId) {
    telState.filter = String(messageId == null ? "" : messageId).trim().toLowerCase();
    var input = document.getElementById("tel-filter");
    if (input) input.value = telState.filter;
    telRenderEvents();
  }

  function telRenderSummary() {
    var d = telState.data;
    if (!d) {
      set("tel-availability", telState.lastError ? "Telemetry: " + telState.lastError : "Telemetry: loading…");
      set("tel-authority", "…");
      set("tel-retained", "…");
      set("tel-loss", "…");
      set("tel-gaps", "…");
      set("tel-aggregated-at", "…");
      return;
    }
    set("tel-availability",
      "Replicas: " + (d.observed_count || 0) + " observed · " +
      (d.unavailable_count || 0) + " unavailable · " +
      (d.missing_count || 0) + " missing" +
      (d.partial_aggregation ? " (partial)" : ""));
    // The authority classification context: the currently established
    // cluster/epoch (the context events are stamped against) or an honest
    // unknown — lifecycle-disabled operation reports unknown authority,
    // never a fabricated context.
    var auth = d.authority || {};
    if (auth.lifecycle_enabled !== true) {
      set("tel-authority", "Authority: unknown (lifecycle protection disabled)");
    } else if (auth.cluster_id && auth.epoch_id) {
      set("tel-authority", "Authority: " + telTruncate(auth.cluster_id, 12) +
        " / " + telTruncate(auth.epoch_id, 13) + "…");
    } else {
      set("tel-authority", "Authority: unknown (no accepted context yet)");
    }
    var retained = 0, capacity = 0, evCap = 0, evAge = 0, dropC = 0, dropI = 0;
    (d.replicas || []).forEach(function (rv) {
      var p = rv && rv.telemetry;
      if (!p) return;
      retained += p.count || 0;
      if ((p.capacity || 0) > capacity) capacity = p.capacity || 0;
      var c = p.counters || {};
      evCap += c.evicted_capacity || 0;
      evAge += c.evicted_age || 0;
      dropC += c.dropped_contention || 0;
      dropI += c.dropped_invalid || 0;
    });
    set("tel-retained", "Retained events: " + retained + " (max per-replica capacity " + capacity + ")");
    set("tel-loss", "Evicted: " + (evCap + evAge) + " (capacity " + evCap + ", age " + evAge +
      ") · Dropped: " + (dropC + dropI) + " (contention " + dropC + ", invalid " + dropI + ")");
    // Persistent loss evidence: count the sources that have EVER reported
    // a gap or a restart — a later successful continuation page never
    // erases the evidence that an earlier page reported a gap.
    var flagged = {};
    Object.keys(telState.gaps).forEach(function (id) { flagged[id] = true; });
    Object.keys(telState.restarted).forEach(function (id) { flagged[id] = true; });
    set("tel-gaps", "Streams with reported gaps/restarts: " + Object.keys(flagged).length);
    set("tel-aggregated-at", "Aggregated: " + (d.aggregated_at || "unknown"));
  }

  function telRenderWarning() {
    var el = document.getElementById("tel-warning");
    if (!el) return;
    var warnings = [];
    var d = telState.data;
    if (d && d.enabled === false) {
      warnings.push("Telemetry collection is disabled on the local replica — no local events are being recorded; peers may still report their own events.");
    }
    // MEMBERSHIP observation gaps are reported distinctly from event-
    // history gaps: partial aggregation means the replica list does not
    // necessarily cover the full membership, NOT that event history is
    // incomplete (each is accounted separately below).
    if (d && d.partial_aggregation) {
      var memberGaps = [];
      if ((d.unavailable_count || 0) > 0) memberGaps.push(d.unavailable_count + " unavailable");
      if ((d.missing_count || 0) > 0) memberGaps.push(d.missing_count + " missing from discovery");
      if ((d.omitted_member_count || 0) > 0) memberGaps.push(d.omitted_member_count + " member row(s) omitted by the cap");
      warnings.push("Incomplete membership observation: " + (memberGaps.join(", ") || "partial aggregation") +
        " — the replica list does not necessarily cover the full membership. Event-history completeness is reported separately.");
    }
    if (d) {
      (d.replicas || []).forEach(function (rv) {
        var p = rv && rv.telemetry;
        if (!p) return;
        if (p.stream_restarted) {
          warnings.push("Event stream restarted for " + (rv.identity || "unknown") + "; earlier retained events belong to the previous stream.");
        }
        if (p.gap_before_cursor) {
          warnings.push("History gap reported for " + (rv.identity || "unknown") + "; some retained events were not returned.");
        }
      });
    }
    Object.keys(telState.restarted).forEach(function (id) {
      warnings.push("Event stream identity changed for replica " + id + " since the previous observation (peer process restart); events from both streams are shown.");
    });
    // Persistent gap evidence: a gap reported in an EARLIER round stays
    // reported even when the current page is clean.
    var currentFlags = {};
    ((d && d.replicas) || []).forEach(function (rv) {
      var p = rv && rv.telemetry;
      if (p && (p.gap_before_cursor || p.stream_restarted)) currentFlags[rv.identity || "unknown"] = true;
    });
    Object.keys(telState.gaps).forEach(function (id) {
      if (currentFlags[id]) return; // the current page already reports it
      warnings.push("A history gap was reported for replica " + id +
        " during an earlier collection round; a later successful page does not erase that evidence.");
    });
    // Intentionally omitted older snapshot history: reported explicitly,
    // never implied to be collected by forward cursors.
    Object.keys(telState.omittedOlder).forEach(function (id) {
      warnings.push("Replica " + id + ": the fresh snapshot intentionally omitted " +
        telState.omittedOlder[id] + " older retained event(s) (has_more without a forward continuation cursor); " +
        "forward cursors never collect that history — it is reachable only by re-reading the stream incrementally from its beginning.");
    });
    // Forgotten collection state under bounded identity churn: accounted
    // for explicitly rather than claiming evicted events can never return.
    if (telState.forgotten > 0) {
      warnings.push(telState.forgotten + " collection-state entry/entries were forgotten under bounded identity churn (cap " +
        TEL_MAX_IDENTITIES + "); loss evidence for those identities is no longer tracked, and previously discarded events " +
        "MAY reappear if such an identity is re-snapshotted.");
    }
    if (telState.catchupPending) {
      warnings.push("Incomplete history: the bounded catch-up budget was exhausted while at least one stream still reported more retained events. Collection continues from the per-source cursors on the next poll — the history shown is NOT the full stream.");
    }
    if (telState.browserEvicted > 0) {
      warnings.push(telState.browserEvicted + " event(s) were discarded by the browser's bounded history (" + TEL_MAX_HISTORY + " events) — older discarded events are not re-fetched; the server remains the source of truth.");
    }
    if (telState.lastError) {
      warnings.push(telState.lastError + (telState.data ? " Showing the last aggregated view." : ""));
    }
    if (warnings.length === 0) {
      el.hidden = true;
      el.textContent = "";
      return;
    }
    el.textContent = warnings.join(" ");
    el.hidden = false;
  }

  // telClassifyAuthority distinguishes the four authority states the
  // history interface must report (Milestone 6B Stage 2, section 3):
  //
  //   "current"            — the event's recorded authority EQUALS the
  //                          currently established context (lifecycle
  //                          enabled and both identities matching);
  //   "historical"         — the event carries an established authority
  //                          context that is NOT the current one (a
  //                          previous epoch, or no comparable current
  //                          context): inspectable, never evidence of
  //                          current-epoch propagation;
  //   "unknown"            — the event carries NO authority context while
  //                          lifecycle protection is enabled (unknown
  //                          authority stays unknown);
  //   "lifecycle-disabled" — lifecycle protection is disabled (no
  //                          authority context exists) and the event
  //                          carries none.
  //
  // The classification is conservative: an event is never presented as
  // current-authority activity unless its recorded authority matches the
  // established context exactly.
  function telClassifyAuthority(ev, auth) {
    ev = ev || {};
    auth = auth || {};
    var evCluster = ev.cluster_id || "";
    var evEpoch = ev.epoch_id || "";
    if (evCluster !== "" || evEpoch !== "") {
      if (auth.lifecycle_enabled === true &&
        evCluster === (auth.cluster_id || "") &&
        evEpoch === (auth.epoch_id || "")) {
        return "current";
      }
      return "historical";
    }
    return auth.lifecycle_enabled === true ? "unknown" : "lifecycle-disabled";
  }

  var TEL_AUTH_LABELS = {
    "current": "current",
    "historical": "historical",
    "unknown": "unknown",
    "lifecycle-disabled": "no lifecycle"
  };
  var TEL_AUTH_CLASSES = {
    "current": "tel-auth-current",
    "historical": "tel-auth-historical",
    "unknown": "tel-auth-unknown",
    "lifecycle-disabled": "tel-auth-disabled"
  };
  var TEL_AUTH_TITLES = {
    "current": "Recorded under the currently established authority context.",
    "historical": "Recorded under a different (earlier or incomparable) authority context — not evidence of current-epoch propagation.",
    "unknown": "No authority context recorded for this event; unknown authority stays unknown.",
    "lifecycle-disabled": "Lifecycle protection is disabled — no authority context exists."
  };

  // telDetail renders the bounded per-event detail column: state
  // transition, peer, attempt, aggregate counts, and reason.
  function telDetail(ev) {
    var parts = [];
    if (ev.prev_state || ev.new_state) {
      parts.push((ev.prev_state || "?") + " → " + (ev.new_state || "?"));
    }
    if (ev.peer) parts.push("peer " + ev.peer);
    if (ev.attempt) parts.push("attempt " + ev.attempt);
    var c = ev.counts;
    if (c) {
      var cp = [];
      if (c.inventoried) cp.push("inventoried " + c.inventoried);
      if (c.missing) cp.push("missing " + c.missing);
      if (c.fetched) cp.push("fetched " + c.fetched);
      if (c.inserted) cp.push("inserted " + c.inserted);
      if (c.already_present) cp.push("already present " + c.already_present);
      if (c.expired) cp.push("expired " + c.expired);
      if (c.conflicts) cp.push("conflicts " + c.conflicts);
      if (c.pages_completed) cp.push("pages " + c.pages_completed);
      if (c.records_retained) cp.push("retained " + c.records_retained);
      if (cp.length) parts.push(cp.join(", "));
    }
    if (ev.reason) parts.push(ev.reason);
    return parts.join(" · ");
  }

  function telRenderEvents() {
    var tbody = document.getElementById("tel-events");
    var empty = document.getElementById("tel-empty");
    if (!tbody) return;
    var rows = telState.history.slice();
    // Newest first (timestamps are RFC3339 UTC: lexicographic = chronological).
    rows.sort(function (a, b) {
      var ta = (a.ev && a.ev.timestamp) || "";
      var tb = (b.ev && b.ev.timestamp) || "";
      if (ta < tb) return 1;
      if (ta > tb) return -1;
      return 0;
    });
    var filter = telState.filter;
    var total = 0;
    tbody.innerHTML = "";
    for (var i = 0; i < rows.length && total < TEL_RENDER_MAX; i++) {
      var ev = rows[i].ev;
      var mid = String(ev.message_id || "");
      if (filter && mid.toLowerCase().indexOf(filter) === -1) continue;
      total++;
      var tr = document.createElement("tr");
      function telCell(text, cls) {
        var td = document.createElement("td");
        td.textContent = text;
        if (cls) td.className = cls;
        tr.appendChild(td);
        return td;
      }
      telCell(formatTime(ev.timestamp), "tel-time");
      telCell(telTruncate(rows[i].identity, 20), "tel-replica");
      telCell(String(ev.kind == null ? "unknown" : ev.kind), "tel-kind");
      telCell(String(ev.outcome == null ? "unknown" : ev.outcome), "tel-outcome");
      // The authority classification: current / historical / unknown /
      // lifecycle-disabled — historical events stay inspectable but are
      // explicitly labeled, never presented as current-epoch evidence.
      var authState = telClassifyAuthority(ev, telState.data && telState.data.authority);
      var authTd = telCell(TEL_AUTH_LABELS[authState], "tel-authority " + TEL_AUTH_CLASSES[authState]);
      authTd.title = TEL_AUTH_TITLES[authState] +
        (ev.epoch_id ? " Recorded epoch: " + ev.epoch_id : "");
      var midTd = telCell(mid ? telTruncate(mid, 13) : "—", "tel-msgid");
      if (mid) midTd.title = mid; // the full ID stays inspectable on hover
      telCell(telDetail(ev), "tel-detail");
      tbody.appendChild(tr);
    }
    if (empty) {
      if (total > 0) {
        empty.hidden = true;
      } else {
        empty.hidden = false;
        empty.textContent = (telState.history.length === 0)
          ? "No telemetry events collected yet."
          : "No events match the current message ID filter.";
      }
    }
    var countEl = document.getElementById("tel-event-count");
    if (countEl) {
      countEl.textContent = telState.history.length + " event(s) in bounded history" +
        (telState.browserEvicted > 0
          ? " · " + telState.browserEvicted + " discarded by the bounded history"
          : "") +
        (filter ? " · filtered by message ID" : "") +
        (total >= TEL_RENDER_MAX ? " · showing first " + TEL_RENDER_MAX : "");
    }
  }

  function telRender() {
    telRenderSummary();
    telRenderWarning();
    telRenderEvents();
    // Stage 3A correction: the selected-message panel must refresh whenever
    // the general telemetry observation does — live events captured into
    // the selected history during this poll (telMergePage →
    // selMsgCaptureEvent) AND any change to the authority classification
    // context (telState.data.authority) both affect what the panel must
    // show. Without this, incoming live events update
    // GossipGridSelectedHistory.history() but the visible panel would stay
    // stale until the next explicit selection change or retrieval.
    telRenderSelectedMessage();
  }

  function telInit() {
    var refreshBtn = document.getElementById("tel-refresh");
    if (refreshBtn) refreshBtn.addEventListener("click", telLoadTelemetry);
    var filterInput = document.getElementById("tel-filter");
    if (filterInput) {
      filterInput.addEventListener("input", function () {
        telState.filter = filterInput.value.trim().toLowerCase();
        telRenderEvents();
      });
    }
    // Stage 3A: selected-message controls.
    var retrieveBtn = document.getElementById("selmsg-retrieve");
    // "Retrieve history" always starts a FRESH session (resume=false).
    if (retrieveBtn) retrieveBtn.addEventListener("click", function () { telHistRetrieve(false); });
    var continueBtn = document.getElementById("selmsg-continue");
    // "Continue" RESUMES the existing session (resume=true) without
    // resetting its targets or cursors.
    if (continueBtn) continueBtn.addEventListener("click", function () { telHistRetrieve(true); });
    var deselectBtn = document.getElementById("selmsg-deselect");
    if (deselectBtn) deselectBtn.addEventListener("click", selMsgDeselect);
    // Document visibility: hiding the tab CANCELS in-flight telemetry work
    // (generation token + abort — the superseded poll loop bails out
    // without touching state) and no polling runs while hidden. Becoming
    // visible again collects immediately; the incremental cursors bound
    // the work to whatever accumulated since the last cursor.
    // Stage 3A: also cancels in-flight historical retrieval.
    document.addEventListener("visibilitychange", function () {
      if (document.hidden) {
        telState.gen++;
        if (telState.abortCtrl) {
          try { telState.abortCtrl.abort(); } catch (e) { /* no-op */ }
          telState.abortCtrl = null;
        }
        telState.requesting = false;
        // Release the shared request-ownership slot explicitly: the
        // superseded poll's own cleanup callback bails out on the stale
        // generation token (see telLoadTelemetry) and must NOT release the
        // slot a newer request could already have re-acquired.
        releaseTelRequestOwnership("live");
        // Cancel in-flight historical retrieval on hide (this also releases
        // the "history" ownership slot when a retrieval was in flight).
        selMsgCancelRetrieval();
        telRenderSelectedMessage();
      } else {
        telLoadTelemetry();
      }
    });
    // One initial fetch on page load. Subsequent refreshes piggyback on
    // the cluster view polling lifecycle (see cvLoadClusterView) — there
    // is no second timer, so polling stays bounded and coordinated.
    telLoadTelemetry();
  }

  // --- Selected-Message History (Milestone 6B Stage 3A) ----------------------
  //
  // A separate, bounded event history for ONE explicitly selected immutable
  // message ID. Selected-message events are preserved despite unrelated
  // background activity displacing them from the general 200-event history.
  // Historical retrieval reuses GET /api/telemetry with explicit zero
  // cursors to recover retained server-side events that the browser's
  // general history never collected (or already evicted).
  //
  // CORRECTED (Historical Retrieval Correctness pass, 2026-12-06): historical
  // retrieval is now an explicit, bounded SESSION — created fresh by
  // "Retrieve history" and RESUMED (never recreated) by "Continue" — with a
  // fixed source set, pinned stream identities, finite per-source sequence
  // targets captured once, and persistent per-source progress. Every
  // termination reason (target reached, gap, stream restart, missing source,
  // unavailable observation, disabled recorder, budget exhausted, request
  // error) is tracked and reported distinctly; a session is never reported
  // "complete" unless every source actually reached its target with no
  // integrity flag AND the creation-time membership observation fully
  // covered the membership (Final Acceptance Corrections, 2026-12-06).
  // Live polling and historical retrieval share ONE
  // request-ownership slot (telActiveRequest) so they can never run
  // simultaneously. All three selected-history insertion sites (seeding,
  // live capture, retrieval merge) share ONE bounded insertion+eviction
  // helper (selMsgInsertEvent) instead of three duplicate implementations.
  //
  // Resource bounds:
  //   - SELMSG_MAX_HISTORY (500): maximum retained selected-message events
  //   - SELMSG_RETRIEVE_MAX_PAGES (5): bounded pages PER RETRIEVAL ACTION —
  //     the budget resets on every Retrieve/Continue invocation, which is
  //     what lets a continuation make further progress
  //   - SELMSG_RETRIEVE_MAX_REQUESTS (8): bounded requests PER ACTION (same
  //     per-action reset); cumulative counters still report session totals
  //   - The session's source set is fixed at creation from the CURRENT live
  //     cursor identities (itself bounded by TEL_MAX_IDENTITIES) UNIONED
  //     with the rows of the actual membership observation, and never grows
  //     afterwards — membership churn during or after a session cannot
  //     enlarge it. Rows without an established cursor join the set as
  //     terminal, explicitly incomplete sources (initially missing,
  //     unavailable, disabled, or unknown), and the creation-time membership
  //     summary counts (omitted/missing/unavailable/partial) bound the
  //     session's coverage conclusion.
  //   - Retrieval cursors are separate from live collection cursors
  //   - No persistent browser storage

  var SELMSG_MAX_HISTORY = 500;
  var SELMSG_RETRIEVE_MAX_PAGES = 5;
  var SELMSG_RETRIEVE_MAX_REQUESTS = 8;

  var selMsgState = {
    messageId: "",          // the selected immutable message ID ("" = none)
    history: [],            // [{identity, ev}] — bounded, insertion-ordered
    seen: {},               // "streamID:seq" -> true (dedup, separate from general)
    browserEvicted: 0,      // events discarded by the bounded selected history
    seeded: false,          // true once seeded from general history
    // Historical retrieval state (separate from live collection cursors):
    retrieving: false,      // true while a retrieval is in flight
    retrieveGen: 0,         // generation token: aborted retrievals bail out
    retrieveAbortCtrl: null,
    // retrieveSession is the bounded retrieval SESSION (see telHistRetrieve):
    // null when no session exists (before the first Retrieve, or after a
    // selection change/deselect clears it). Created fresh by "Retrieve
    // history"; RESUMED — never recreated — by "Continue". Replacing this
    // reference (rather than accumulating into long-lived per-identity maps)
    // is what bounds retrieval bookkeeping across membership churn: a stale
    // session is discarded wholesale on selection change, and a fresh
    // session never inherits entries from a previous one.
    retrieveSession: null
  };

  // selMsgSelect selects a message ID for dedicated history tracking.
  // Seeds from matching events already in the general history, then
  // captures subsequent matching events. Clears any in-flight retrieval.
  // Re-selecting the ALREADY-selected message is a no-op that PRESERVES
  // the existing history, retrieval session, and progress exactly as-is —
  // a deliberate re-click (e.g. re-clicking a message ID that is already
  // selected) must not silently discard retrieved history.
  function selMsgSelect(messageId) {
    var id = String(messageId || "").trim();
    if (!id) {
      selMsgDeselect();
      return;
    }
    if (id === selMsgState.messageId) {
      telRenderSelectedMessage();
      return;
    }
    // Cancel any in-flight retrieval for the previous selection.
    selMsgCancelRetrieval();
    // Clear previous state coherently.
    selMsgState.messageId = id;
    selMsgState.history = [];
    selMsgState.seen = {};
    selMsgState.browserEvicted = 0;
    selMsgState.seeded = false;
    selMsgState.retrieveSession = null;
    // Seed from matching events already in the general history.
    selMsgSeedFromGeneral();
    selMsgState.seeded = true;
    // Update the UI.
    telRenderSelectedMessage();
    telRenderEvents();
  }

  // selMsgDeselect clears the selected-message state and returns to
  // general activity view.
  function selMsgDeselect() {
    selMsgCancelRetrieval();
    var wasMessageId = selMsgState.messageId;
    selMsgState.messageId = "";
    selMsgState.history = [];
    selMsgState.seen = {};
    selMsgState.browserEvicted = 0;
    selMsgState.seeded = false;
    selMsgState.retrieveSession = null;
    // "Back to general" must not retain the exact-message filter that was
    // set automatically on selection/submission: restore the full general
    // activity view. A filter the user set independently (a different
    // substring, not this message's exact ID) is left untouched.
    if (wasMessageId && telState.filter === wasMessageId.toLowerCase()) {
      setTelemetryFilter("");
    }
    telRenderSelectedMessage();
    telRenderEvents();
  }

  // selMsgInsertEvent is the SINGLE bounded insertion+eviction helper shared
  // by all three selected-history insertion sites (seeding from the general
  // history, live capture during a normal poll, and retrieval merge). It
  // deduplicates by stream identity + sequence number and enforces the
  // SELMSG_MAX_HISTORY cap with explicit discard accounting. This logic
  // previously existed as three near-identical duplicate implementations;
  // it now exists exactly once.
  function selMsgInsertEvent(identity, ev) {
    if (!ev) return false;
    var key = telEventKey(ev);
    if (selMsgState.seen[key]) return false;
    selMsgState.seen[key] = true;
    selMsgState.history.push({ identity: identity, ev: ev });
    if (selMsgState.history.length > SELMSG_MAX_HISTORY) {
      var dropped = selMsgState.history.shift();
      if (dropped) {
        delete selMsgState.seen[telEventKey(dropped.ev)];
        selMsgState.browserEvicted++;
      }
    }
    return true;
  }

  // selMsgSeedFromGeneral copies matching events from the general history
  // into the selected-message history (dedup by stream:seq).
  function selMsgSeedFromGeneral() {
    if (!selMsgState.messageId) return;
    for (var i = 0; i < telState.history.length; i++) {
      var entry = telState.history[i];
      var ev = entry.ev;
      if (!ev) continue;
      if (String(ev.message_id || "") !== selMsgState.messageId) continue;
      selMsgInsertEvent(entry.identity, ev);
    }
  }

  // selMsgCaptureEvent captures one event into the selected-message history.
  // Called from telMergePage for every event before general-history eviction.
  function selMsgCaptureEvent(identity, ev) {
    if (!selMsgState.messageId || !ev) return;
    if (String(ev.message_id || "") !== selMsgState.messageId) return;
    selMsgInsertEvent(identity, ev);
  }

  // selMsgCancelRetrieval cancels any in-flight historical retrieval and
  // releases the shared request-ownership slot when this subsystem held it.
  function selMsgCancelRetrieval() {
    selMsgState.retrieveGen++;
    if (selMsgState.retrieveAbortCtrl) {
      try { selMsgState.retrieveAbortCtrl.abort(); } catch (e) { /* no-op */ }
      selMsgState.retrieveAbortCtrl = null;
    }
    selMsgState.retrieving = false;
    releaseTelRequestOwnership("history");
  }

  // selMsgNewSession creates a FRESH bounded retrieval session: a fixed
  // source set captured from the CURRENT live cursors AND the actual
  // membership observation, each established source's stream identity PINNED
  // (never silently substituted later, even if a page reports a different
  // stream identity or stream_restarted), and a finite per-source target
  // sequence captured once so retrieval does not indefinitely chase newly
  // generated events. Per-source progress (afterSeq, terminal status)
  // persists across Retrieve -> Continue calls within the same session.
  //
  // MEMBERSHIP IS ACCOUNTED, NOT JUST CURSORS (Final Acceptance Corrections,
  // 2026-12-06): a replica the aggregation reported but that has NO live
  // cursor (initially missing, unavailable, disabled, or unknown) is part of
  // the bounded retrieval accounting — it enters the fixed source set with a
  // terminal, explicitly incomplete status. The session NEVER retrieves from
  // an unestablished stream as though its history were known, and a session
  // is never "complete" while any member lacks sufficient stream information
  // or the membership observation itself is partial.
  function selMsgNewSession() {
    var session = {
      order: [],       // the FIXED source set, insertion-ordered (never grows)
      sources: {},     // identity -> {streamId, targetSeq, afterSeq, done, status, gapReported}
      // membership is the OBSERVATION-CONTEXT snapshot captured at creation.
      // The aggregation summary counts bound what the fixed source set can
      // cover: members omitted by the aggregation cap (identities not even
      // enumerable) and members missing from discovery are accounted HERE,
      // never silently ignored.
      membership: {
        observed: !!telState.data,
        partial: !!(telState.data && telState.data.partial_aggregation === true),
        unavailable: (telState.data && telState.data.unavailable_count) || 0,
        missing: (telState.data && telState.data.missing_count) || 0,
        omitted: (telState.data && telState.data.omitted_member_count) || 0
      },
      pagesDone: 0,        // cumulative across the session's whole life
      requestsDone: 0,     // cumulative across the session's whole life
      actionPages: 0,      // per-ACTION budget counters (reset each invocation)
      actionRequests: 0,
      budgetExhausted: false,
      errors: [],      // bounded, honest REQUEST-level error reporting only
      lastUpdate: 0
    };
    // (1) ESTABLISHED live cursors: retrievable sources with a pinned stream
    //     identity and a finite target (the cursor watermark, captured once).
    telState.identityOrder.forEach(function (id) {
      var c = telState.cursors[id];
      if (!c || session.sources[id]) return;
      session.order.push(id);
      if (!c.streamId) {
        // No established stream identity: insufficient stream information.
        // Terminal and explicitly incomplete — never retrieved from as
        // though its history were known.
        session.sources[id] = {
          streamId: "", targetSeq: 0, afterSeq: 0,
          done: true, status: "unestablished", gapReported: false
        };
        return;
      }
      session.sources[id] = {
        streamId: c.streamId,
        targetSeq: c.afterSeq || 0,
        afterSeq: 0,
        done: false,
        // "pending" until this source reaches a terminal outcome. Terminal
        // statuses: "complete" (reached target, no integrity flag), "gap"
        // (reached target but a page reported gap_before_cursor),
        // "incomplete" (stopped before the target with no further
        // continuation offered), "stream_restarted" (the pinned stream
        // identity no longer matches — never silently continued), "missing"
        // (no longer in the membership/observation set at all),
        // "unavailable" (observation failed or was not attempted),
        // "disabled" (telemetry collection disabled on this source),
        // "unestablished" (no established stream cursor/identity for this
        // session — insufficient stream information to bound retrieval).
        status: "pending",
        gapReported: false
      };
    });
    // (2) The ACTUAL membership observation alongside the cursors: every
    //     replica row the aggregation reported joins the fixed set, even
    //     when it has no live cursor. Such a source has no established
    //     stream information for this session, so it is terminal and
    //     EXPLICITLY INCOMPLETE from creation — the session never pretends
    //     its history is known.
    var reps = (telState.data && telState.data.replicas) || [];
    for (var i = 0; i < reps.length; i++) {
      var rv = reps[i];
      if (!rv) continue;
      var id2 = rv.identity || "unknown";
      if (session.sources[id2]) continue; // already covered by a cursor
      session.order.push(id2);
      var page = rv.telemetry;
      var status;
      if (!page) {
        // Observation failed or was never possible. "missing_discovery"
        // (no discovery information at all) is reported distinctly from
        // the other unavailable outcomes.
        status = (rv.observation_outcome === "missing_discovery") ? "missing" : "unavailable";
      } else if (page.enabled === false) {
        // Telemetry collection is disabled on this source: no retained
        // history exists to retrieve.
        status = "disabled";
      } else {
        // Observed page but NO established live cursor (e.g. the cursor was
        // evicted under the identity cap): there is no pinned stream
        // identity/target for this session — insufficient stream
        // information, so retrieval from the beginning is not attempted.
        status = "unestablished";
      }
      session.sources[id2] = {
        streamId: "", targetSeq: 0, afterSeq: 0,
        done: true, status: status, gapReported: false
      };
    }
    return session;
  }

  // selMsgSessionMembershipGaps lists the membership-coverage gaps recorded
  // in the session's creation-time observation. An EMPTY list means the
  // aggregation covered the full membership; ANY gap (or no observation at
  // all) means the session's fixed source set cannot account for every
  // member, so the session can NEVER be reported complete — omitted members
  // are accounted explicitly instead of silently narrowing the conclusion.
  function selMsgSessionMembershipGaps(session) {
    if (!session) return [];
    var m = session.membership;
    if (!m || !m.observed) {
      return ["no membership observation was available when the session was created"];
    }
    var gaps = [];
    if (m.omitted > 0) {
      gaps.push(m.omitted + " member row(s) were omitted by the aggregation cap (identities not enumerable)");
    }
    if (m.missing > 0) gaps.push(m.missing + " member(s) are missing from discovery");
    if (m.unavailable > 0) gaps.push(m.unavailable + " member(s) could not be observed");
    if (m.partial && gaps.length === 0) gaps.push("the membership aggregation is partial");
    return gaps;
  }

  // selMsgSessionComplete determines whether a session's retrieval is
  // COMPLETE: every source in the fixed set reached its finite target AND
  // carries the clean "complete" status (no gap, stream restart, missing
  // source, unavailable observation, disabled recorder, or early stop), AND
  // the creation-time membership observation fully covered the membership
  // (no omitted, missing-from-discovery, or unavailable members — omitted
  // membership is accounted, never silently narrowing the conclusion). A
  // source that stopped early for ANY reason, or a partial membership
  // observation, makes the session incomplete — it is never silently
  // reported as "all targets reached".
  function selMsgSessionComplete(session) {
    if (!session || session.order.length === 0) return false;
    if (selMsgSessionMembershipGaps(session).length > 0) return false;
    for (var i = 0; i < session.order.length; i++) {
      var src = session.sources[session.order[i]];
      if (!src || !src.done || src.status !== "complete") return false;
    }
    return true;
  }

  // selMsgSessionHasPending reports whether a session still has at least one
  // source that has not reached ANY terminal state — the condition under
  // which "Continue" can genuinely resume work (rather than being a no-op).
  function selMsgSessionHasPending(session) {
    if (!session) return false;
    for (var i = 0; i < session.order.length; i++) {
      var src = session.sources[session.order[i]];
      if (src && !src.done) return true;
    }
    return false;
  }

  // telHistRetrieve starts (resume=false, "Retrieve history") or RESUMES
  // (resume=true, "Continue") a bounded historical retrieval session for the
  // selected message. It uses each source's PINNED stream identity and an
  // explicit cursor to retrieve retained history from the beginning of that
  // stream up to a FINITE per-source target captured once at session
  // creation. Historical retrieval cursors are SEPARATE from live collection
  // cursors (live cursors are never read or written here beyond the initial
  // session snapshot).
  function telHistRetrieve(resume) {
    if (!selMsgState.messageId) return;
    if (selMsgState.retrieving) return; // no overlapping retrieval requests
    if (document.hidden) return;        // never retrieve in a hidden tab
    // Shared request ownership: never start while a live poll owns the slot
    // (and vice versa — see telLoadTelemetry). A skipped request is honest
    // and simple: it is never queued or retried automatically, and the
    // controls stay enabled so the user can act again once the slot frees.
    if (!acquireTelRequestOwnership("history")) return;

    var session = selMsgState.retrieveSession;
    if (!resume || !session) {
      // "Retrieve history" always starts a FRESH session; "Continue" with no
      // session to resume (not normally reachable — Continue is only shown
      // once a session exists) also starts a fresh one rather than throwing.
      session = selMsgNewSession();
      selMsgState.retrieveSession = session;
    }
    // Per-ACTION budget reset: every Retrieve/Continue invocation gets a
    // fresh page/request budget (that is what lets "Continue" make further
    // progress after an exhausted action). The cumulative counters
    // (pagesDone/requestsDone) remain session-wide for honest reporting.
    session.actionPages = 0;
    session.actionRequests = 0;
    if (session.order.length === 0) {
      // No established sources at all: nothing to retrieve. This is an
      // honest EMPTY outcome — release ownership and report it explicitly
      // instead of throwing (the previous implementation returned a bare
      // boolean from a fetchPage() whose caller invoked .then() on it).
      releaseTelRequestOwnership("history");
      telRenderSelectedMessage();
      return;
    }

    selMsgState.retrieving = true;
    var gen = ++selMsgState.retrieveGen;
    session.lastUpdate = Date.now();

    function fetchPage() {
      if (gen !== selMsgState.retrieveGen) return Promise.resolve(false);
      // Determine which sources still need work THIS round. The source set
      // is the session's FIXED set — never rebuilt from telState.identityOrder
      // again, so membership churn during the session cannot add or remove
      // sources mid-retrieval.
      var pending = [];
      for (var i = 0; i < session.order.length; i++) {
        var src = session.sources[session.order[i]];
        if (src && !src.done) pending.push(session.order[i]);
      }
      if (pending.length === 0) return Promise.resolve(false); // every source terminal
      if (session.actionRequests >= SELMSG_RETRIEVE_MAX_REQUESTS ||
        session.actionPages >= SELMSG_RETRIEVE_MAX_PAGES) {
        // Only flagged when there IS genuinely pending work the budget
        // stopped — never when everything already reached a terminal state.
        // This is the PER-ACTION budget (reset on each Retrieve/Continue
        // invocation), so an exhausted action leaves pending work that a
        // later Continue can genuinely resume.
        session.budgetExhausted = true;
        return Promise.resolve(false);
      }
      // Build the retrieval query: ONLY the still-pending sources, each with
      // its PINNED stream identity and CURRENT afterSeq cursor.
      var qs = "limit=" + TEL_PAGE_LIMIT;
      for (var j = 0; j < pending.length && j < TEL_MAX_IDENTITIES; j++) {
        var rid = pending[j];
        var rcur = session.sources[rid];
        qs += "&after=" + encodeURIComponent(rid) + ":" + encodeURIComponent(rcur.streamId) + ":" + rcur.afterSeq;
      }
      var abortCtrl = (typeof AbortController !== "undefined") ? new AbortController() : null;
      selMsgState.retrieveAbortCtrl = abortCtrl;
      var opts = abortCtrl ? { signal: abortCtrl.signal } : {};
      session.requestsDone++;
      session.actionRequests++;
      return apiFetch("/api/telemetry?" + qs, opts).then(function (res) {
        if (gen !== selMsgState.retrieveGen) return false;
        if (res.status === 401) return false;
        if (!res.ok) {
          if (session.errors.length < 10) {
            session.errors.push("Retrieval request failed (HTTP " + res.status + ").");
          }
          return false;
        }
        return res.json().then(function (data) {
          if (gen !== selMsgState.retrieveGen) return false;
          if (!data) return false;
          session.pagesDone++;
          session.actionPages++;
          session.lastUpdate = Date.now();
          selMsgProcessRetrievedPage(data, session);
          return fetchPage();
        });
      }).catch(function (e) {
        if (gen !== selMsgState.retrieveGen) return false;
        if (e && e.name === "AbortError") return false;
        if (session.errors.length < 10) {
          session.errors.push("Retrieval network error: " + ((e && e.message) || "unknown"));
        }
        return false;
      });
    }

    // Every path — completion, cancellation, error, and the empty-source
    // case handled above — releases request ownership exactly once.
    fetchPage().then(function () {
      if (gen !== selMsgState.retrieveGen) return;
      selMsgState.retrieving = false;
      selMsgState.retrieveAbortCtrl = null;
      session.lastUpdate = Date.now();
      releaseTelRequestOwnership("history");
      telRenderSelectedMessage();
      telRenderEvents();
    });
  }

  // selMsgProcessRetrievedPage applies ONE retrieval response to the
  // session. It merges ONLY events belonging to the selected message, ONLY
  // from sources in the session's FIXED set, and ONLY within each source's
  // pinned retrieval window (seq strictly greater than the previous cursor,
  // at most that source's finite target) — never an arbitrary response-wide
  // identity, and never events beyond the target (which would chase new
  // activity instead of filling the bounded historical window). EVERY source
  // in the fixed set is accounted for explicitly on every response: absent,
  // failed-observation, disabled, gap-reporting, and stream-restarted
  // sources each receive a distinct terminal status. This function NEVER
  // silently switches a source to a replacement stream identity, and NEVER
  // touches general history or live cursors.
  function selMsgProcessRetrievedPage(data, session) {
    var reps = data.replicas || [];
    var byIdentity = {};
    for (var k = 0; k < reps.length; k++) {
      var rv = reps[k];
      if (!rv) continue;
      byIdentity[rv.identity || "unknown"] = rv;
    }
    for (var i = 0; i < session.order.length; i++) {
      var id = session.order[i];
      var src = session.sources[id];
      if (!src || src.done) continue;
      var rv2 = byIdentity[id];
      if (!rv2) {
        // No longer part of the current membership/observation set at all:
        // terminal, unsuccessful, and explicitly reported (never silently
        // dropped as if it had been retrieved).
        src.done = true;
        src.status = "missing";
        continue;
      }
      var page = rv2.telemetry;
      if (!page) {
        // Observed-but-failed (or not attempted): terminal, unsuccessful.
        src.done = true;
        src.status = "unavailable";
        if (session.errors.length < 10) {
          session.errors.push("Source " + id + " could not be observed (" +
            (rv2.diagnostic_reason || rv2.observation_outcome || "no telemetry page") + ").");
        }
        continue;
      }
      if (page.stream_restarted) {
        // The PINNED stream identity does not match the source's current
        // stream: it restarted since this session was created. NEVER
        // silently switch to the replacement stream — the history of the
        // pinned predecessor stream is not retrievable through this session.
        // Terminal, unsuccessful, and explicitly reported.
        src.done = true;
        src.status = "stream_restarted";
        if (session.errors.length < 10) {
          session.errors.push("Source " + id + " restarted its event stream; history from the pinned predecessor stream is not retrievable in this session.");
        }
        continue;
      }
      if (page.enabled === false) {
        // Telemetry collection is disabled on this source: there is no
        // retained history to retrieve. Terminal, but DISTINCT from
        // "complete" — never silently counted as a successful retrieval.
        src.done = true;
        src.status = "disabled";
        continue;
      }
      // A gap is NOT terminal by itself: events after the gap (if any) are
      // still worth retrieving up to the target. Record it as persistent
      // evidence for this source and keep going, but the source can never
      // reach the clean "complete" status afterwards.
      if (page.gap_before_cursor) src.gapReported = true;

      // Merge ONLY events belonging to the selected message AND only within
      // this source's pinned retrieval window.
      var evts = page.events || [];
      for (var m = 0; m < evts.length; m++) {
        var ev = evts[m];
        if (!ev) continue;
        if (String(ev.message_id || "") !== selMsgState.messageId) continue;
        if (!(ev.seq > src.afterSeq)) continue; // at or behind the cursor: already accounted for
        if (ev.seq > src.targetSeq) continue;    // beyond the finite target: not this session's window
        selMsgInsertEvent(id, ev);
      }
      // Advance this source's persistent cursor (separate from live).
      var maxSeq = src.afterSeq;
      for (var n = 0; n < evts.length; n++) {
        if (evts[n] && evts[n].seq > maxSeq) maxSeq = evts[n].seq;
      }
      if (page.has_more && page.next_seq > 0) maxSeq = Math.max(maxSeq, page.next_seq);
      src.afterSeq = maxSeq;

      // Terminal-progress determination.
      if (src.afterSeq >= src.targetSeq) {
        src.done = true;
        src.status = src.gapReported ? "gap" : "complete";
      } else if (!(page.has_more && page.next_seq > 0)) {
        // No forward continuation offered and the target is not reached:
        // the source stopped early (its retained history ended, or the
        // target was never actually retained). An honest incomplete stop —
        // never presented as "complete".
        src.done = true;
        src.status = src.gapReported ? "gap" : "incomplete";
      }
      // Otherwise (has_more + next_seq, target not yet reached): leave this
      // source pending for the next bounded page.
    }
  }

  // selMsgSourceStatusSnapshot is a bounded, testable/diagnostic view of a
  // session's per-source terminal status (identity -> status string).
  function selMsgSourceStatusSnapshot(session) {
    var out = {};
    if (!session) return out;
    for (var i = 0; i < session.order.length; i++) {
      var id = session.order[i];
      var src = session.sources[id];
      out[id] = src ? src.status : "missing";
    }
    return out;
  }

  // selMsgSessionIssueSummary renders the honest, per-source explanation of
  // why a session is NOT complete — used by the incomplete-history
  // indicator. It never claims a clean completion when any source stopped
  // early, hit a gap, restarted, went missing/unavailable/disabled, or was
  // cut off by the budget.
  function selMsgSessionIssueSummary(session) {
    var issues = [];
    if (!session) return issues;
    var STATUS_TEXT = {
      "gap": "reported a history gap — some retained events were lost before retrieval could reach them",
      "incomplete": "stopped before its target with no further continuation offered — history is incomplete",
      "stream_restarted": "restarted its event stream — history from the pinned predecessor stream is not retrievable in this session",
      "missing": "is not observable in this session (no longer part of the observed membership, or has no discovery information)",
      "unavailable": "could not be observed (unavailable, rejected, or not attempted)",
      "disabled": "has telemetry collection disabled — no retained history exists to retrieve",
      "unestablished": "has no established stream cursor in this browser session — its retained history is not retrievable from the beginning, so it is never retrieved from as though known"
    };
    for (var i = 0; i < session.order.length; i++) {
      var id = session.order[i];
      var src = session.sources[id];
      if (!src || src.status === "complete") continue;
      if (src.status === "pending") continue; // still in progress, not a final issue yet
      issues.push(id + ": " + (STATUS_TEXT[src.status] || "did not reach its target"));
    }
    return issues;
  }

  // telRenderSelectedMessage renders the selected-message panel state.
  function telRenderSelectedMessage() {
    var container = document.getElementById("selmsg-container");
    var idEl = document.getElementById("selmsg-id");
    var historyEl = document.getElementById("selmsg-history");
    var emptyEl = document.getElementById("selmsg-empty");
    var controlsEl = document.getElementById("selmsg-controls");
    var progressEl = document.getElementById("selmsg-progress");
    var incompleteEl = document.getElementById("selmsg-incomplete");

    if (!container) return;

    if (!selMsgState.messageId) {
      container.hidden = true;
      return;
    }
    container.hidden = false;
    if (idEl) idEl.textContent = "Selected message: " + selMsgState.messageId;

    // Render the selected-message event history.
    if (historyEl) {
      historyEl.innerHTML = "";
      var rows = selMsgState.history.slice();
      rows.sort(function (a, b) {
        var ta = (a.ev && a.ev.timestamp) || "";
        var tb = (b.ev && b.ev.timestamp) || "";
        if (ta < tb) return 1;
        if (ta > tb) return -1;
        return 0;
      });
      var renderMax = 100;
      var shown = 0;
      for (var i = 0; i < rows.length && shown < renderMax; i++) {
        var ev = rows[i].ev;
        var tr = document.createElement("tr");
        function selCell(text, cls) {
          var td = document.createElement("td");
          td.textContent = text;
          if (cls) td.className = cls;
          tr.appendChild(td);
          return td;
        }
        selCell(formatTime(ev.timestamp), "tel-time");
        selCell(telTruncate(rows[i].identity, 20), "tel-replica");
        selCell(String(ev.kind == null ? "unknown" : ev.kind), "tel-kind");
        selCell(String(ev.outcome == null ? "unknown" : ev.outcome), "tel-outcome");
        var authState = telClassifyAuthority(ev, telState.data && telState.data.authority);
        var authTd = selCell(TEL_AUTH_LABELS[authState], "tel-authority " + TEL_AUTH_CLASSES[authState]);
        authTd.title = TEL_AUTH_TITLES[authState];
        selCell(telDetail(ev), "tel-detail");
        historyEl.appendChild(tr);
        shown++;
      }
    }
    if (emptyEl) {
      emptyEl.hidden = selMsgState.history.length > 0;
      emptyEl.textContent = selMsgState.history.length === 0
        ? "No events collected for this message yet. This does NOT mean the message was never propagated — events may still be in server-side retained history. Use Retrieve history to search."
        : "";
    }

    var session = selMsgState.retrieveSession;
    var complete = selMsgSessionComplete(session);

    // Progress indicator.
    if (progressEl) {
      var parts = [];
      if (selMsgState.retrieving) {
        parts.push("Retrieving… page " + (session ? session.actionPages : 0) + "/" + SELMSG_RETRIEVE_MAX_PAGES);
      } else if (complete) {
        parts.push("Retrieval complete — every source reached its target with no reported gaps, stream changes, missing/unavailable/disabled sources, or early stops, and the membership observation fully covered the membership.");
      } else if (session && session.pagesDone > 0) {
        parts.push("Retrieved " + session.pagesDone + " page(s), " + session.requestsDone + " request(s).");
      }
      parts.push(selMsgState.history.length + " event(s) tracked");
      if (selMsgState.browserEvicted > 0) {
        parts.push(selMsgState.browserEvicted + " discarded by bounded history");
      }
      progressEl.textContent = parts.join(" · ");
      progressEl.hidden = false;
    }
    if (incompleteEl) {
      var incomplete = [];
      // The budget notice is actionable ONLY while a source still has pending
      // work: once every source reached a terminal state, "Use Continue to
      // resume" would contradict the hidden Continue control and the
      // "retrieval complete" status (caught by rendered-screenshot inspection).
      if (session && session.budgetExhausted && selMsgSessionHasPending(session)) {
        incomplete.push("Retrieval budget exhausted — more retained history may exist. Use Continue to resume this same session (its targets and cursors are not reset).");
      }
      incomplete = incomplete.concat(selMsgSessionIssueSummary(session));
      // Membership coverage is accounted distinctly: omitted/unavailable/
      // missing members bound what the fixed source set can ever conclude,
      // so a partial observation is reported — never silently ignored.
      var memGaps = selMsgSessionMembershipGaps(session);
      if (memGaps.length > 0) {
        incomplete.push("Membership coverage: " + memGaps.join("; ") +
          " — the session's fixed source set cannot account for every member, so the cluster history is NOT complete.");
      }
      if (session && session.errors.length > 0) {
        incomplete.push("Errors: " + session.errors.join(" "));
      }
      if (!complete && !selMsgState.retrieving && (!session || session.pagesDone === 0) && selMsgState.messageId) {
        incomplete.push("History has not been retrieved from server. Observed events are NOT complete history.");
      }
      incompleteEl.textContent = incomplete.join(" ");
      incompleteEl.hidden = incomplete.length === 0;
    }

    // Show/hide controls.
    if (controlsEl) {
      controlsEl.hidden = false;
      var retrieveBtn = document.getElementById("selmsg-retrieve");
      var continueBtn = document.getElementById("selmsg-continue");
      var deselectBtn = document.getElementById("selmsg-deselect");
      if (retrieveBtn) retrieveBtn.disabled = selMsgState.retrieving;
      if (continueBtn) {
        // "Continue" resumes the EXISTING session (never resets it): shown
        // whenever a session exists, retrieval is not in flight, and at
        // least one source still has pending work — this covers both an
        // exhausted budget and a session interrupted (e.g. by document
        // hide) before every source reached a terminal state.
        continueBtn.hidden = !(session && !selMsgState.retrieving && selMsgSessionHasPending(session));
        continueBtn.disabled = selMsgState.retrieving;
      }
      if (deselectBtn) deselectBtn.disabled = selMsgState.retrieving;
    }
  }

  // --- Bounded public interfaces (Stage 3 preparation) ---------------------
  //
  // window.GossipGridTelemetry is the reliable event-history interface
  // prepared for Stage 3 (propagation animation) and the behavioral test
  // suite. It exposes SNAPSHOT COPIES only — callers can never mutate
  // browser state through it, and the message-ID filter is retained as
  // filter(messageId).
  window.GossipGridTelemetry = {
    apiVersion: 1,
    // history returns TRUE independent snapshot copies, including nested
    // event detail fields: mutating a returned event (or its counts) can
    // never affect the collected history.
    history: function () {
      return telState.history.map(function (r) {
        return { identity: r.identity, event: telDeepCopy(r.ev) };
      });
    },
    cursors: function () {
      var out = {};
      telState.identityOrder.forEach(function (id) {
        var c = telState.cursors[id];
        if (c) out[id] = { streamId: c.streamId, afterSeq: c.afterSeq };
      });
      return out;
    },
    stats: function () {
      return {
        historyCount: telState.history.length,
        browserEvicted: telState.browserEvicted,
        cursorCount: telState.identityOrder.length,
        restartedCount: Object.keys(telState.restarted).length,
        gapReportedCount: Object.keys(telState.gaps).length,
        omittedOlderCount: Object.keys(telState.omittedOlder).length,
        forgottenIdentities: telState.forgotten,
        catchupPending: telState.catchupPending,
        requesting: telState.requesting,
        lastError: telState.lastError
      };
    },
    // authority returns the current authority classification context as a
    // snapshot: whether lifecycle protection is enabled and the currently
    // established cluster/epoch identities ("" = unknown). Stage 3 history
    // consumers classify events against THIS context — never a guess.
    authority: function () {
      var a = (telState.data && telState.data.authority) || {};
      return {
        lifecycleEnabled: a.lifecycle_enabled === true,
        clusterId: a.cluster_id || "",
        epochId: a.epoch_id || ""
      };
    },
    // authorityClass classifies one event (or history entry's event) into
    // "current" | "historical" | "unknown" | "lifecycle-disabled" using the
    // same conservative rules as the rendered authority column.
    authorityClass: function (event) {
      return telClassifyAuthority(event, telState.data && telState.data.authority);
    },
    filter: function (messageId) { setTelemetryFilter(messageId); },
    reload: function () { telLoadTelemetry(); }
  };

  // window.GossipGridMessages exposes the bounded confirmed-message state
  // (count bound + lifetime bound) for Stage 3 and the behavioral suite.
  window.GossipGridMessages = {
    apiVersion: 1,
    stats: function () {
      pruneRecentConfirmed();
      return {
        recentConfirmed: msgState.recentConfirmed.length,
        max: MSG_RECENT_CONFIRMED_MAX,
        ttlMs: msgRecentConfirmedTTL()
      };
    }
  };

  // window.GossipGridSelectedHistory exposes the selected-message history
  // interface (Stage 3A) prepared for the future propagation animation.
  // It returns INDEPENDENT snapshot copies — callers can never mutate
  // browser state through it.
  window.GossipGridSelectedHistory = {
    apiVersion: 1,
    // selected returns the currently selected message ID ("" = none).
    selected: function () {
      return selMsgState.messageId;
    },
    // history returns TRUE independent snapshot copies of the selected-
    // message event history, including nested event detail fields.
    history: function () {
      return selMsgState.history.map(function (r) {
        return { identity: r.identity, event: telDeepCopy(r.ev) };
      });
    },
    // stats returns bounded accounting for the selected-message state,
    // derived from the current retrieval SESSION (null when no session
    // exists). retrieveComplete is computed, never a stored flag: it is true
    // only when EVERY source in the fixed set reached its target with the
    // clean "complete" status.
    stats: function () {
      var s = selMsgState.retrieveSession;
      return {
        messageId: selMsgState.messageId,
        historyCount: selMsgState.history.length,
        maxHistory: SELMSG_MAX_HISTORY,
        browserEvicted: selMsgState.browserEvicted,
        seeded: selMsgState.seeded,
        retrieving: selMsgState.retrieving,
        retrievePagesDone: s ? s.pagesDone : 0,
        retrieveRequestsDone: s ? s.requestsDone : 0,
        retrieveBudgetExhausted: s ? s.budgetExhausted : false,
        retrieveComplete: selMsgSessionComplete(s),
        retrieveErrors: s ? s.errors.slice() : [],
        retrieveSourceStatus: selMsgSourceStatusSnapshot(s),
        // Membership accounting captured at session creation (a snapshot
        // copy): omitted/missing/unavailable members bound the fixed source
        // set's coverage, so they are reported, never silently ignored.
        retrieveMembership: s ? {
          observed: s.membership.observed,
          partial: s.membership.partial,
          unavailable: s.membership.unavailable,
          missing: s.membership.missing,
          omitted: s.membership.omitted
        } : null,
        hasPendingSources: selMsgSessionHasPending(s),
        maxPages: SELMSG_RETRIEVE_MAX_PAGES,
        maxRequests: SELMSG_RETRIEVE_MAX_REQUESTS
      };
    },
    // select programmatically selects a message (for testing/animation).
    // Re-selecting the already-selected message preserves its history.
    select: function (messageId) { selMsgSelect(messageId); },
    // deselect clears the selection.
    deselect: function () { selMsgDeselect(); },
    // retrieve starts a FRESH bounded historical retrieval session.
    retrieve: function () { telHistRetrieve(false); },
    // continueRetrieve RESUMES the existing session (never resets it).
    continueRetrieve: function () { telHistRetrieve(true); },
    // authorityClass classifies one event using the same rules as the
    // general telemetry panel.
    authorityClass: function (event) {
      return telClassifyAuthority(event, telState.data && telState.data.authority);
    }
  };

  // --- Init ---

  function init() {
    if (document.getElementById("login-form")) {
      initLogin();
      return;
    }
    // Main app page.
    var msgForm = document.getElementById("msg-form");
    if (msgForm) msgForm.addEventListener("submit", function (e) { e.preventDefault(); submitMessage(); });
    var refresh = document.getElementById("msg-refresh");
    if (refresh) refresh.addEventListener("click", loadMessages);
    loadMessages();
    loadDiagnostics();
    setInterval(loadDiagnostics, DIAG_POLL_MS);
    initClusterView();
    telInit();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
