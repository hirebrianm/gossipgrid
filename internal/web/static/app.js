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

  // redirectToLogin sends the browser to the login page. A 401 body carries a
  // short, non-sensitive condition message ("session expired", "session
  // invalid", "no session"); when it identifies an EXPIRED session, the
  // redirect carries ?reason=expired so the login page can explain WHY the
  // user was sent here (the URL never carries any session material). The body
  // is read from a CLONE so the caller still sees the original response; if
  // the body cannot be read or parsed, the redirect falls back to the plain
  // login page.
  function redirectToLogin(res) {
    var fallback = function () { window.location.href = "/login"; };
    if (!res || typeof res.clone !== "function") { fallback(); return; }
    res.clone().text().then(function (text) {
      var reason = "";
      try {
        var parsed = JSON.parse(text);
        if (parsed && parsed.error === "session expired") {
          reason = "?reason=expired";
        }
      } catch (e) { /* not JSON: plain redirect */ }
      window.location.href = "/login" + reason;
    }).catch(fallback);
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
        // navigation, not for the login POST itself). An expired session
        // carries ?reason=expired so the login page explains the expiration.
        if (path !== "/login") {
          redirectToLogin(res);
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
    // A newly loaded list may carry the record for the currently selected
    // message — refresh the Live summary from the real message data.
    updateLiveSelectedPanel();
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
    // Automatic propagation-history retrieval: EVERY message row offers a
    // "View propagation" action that selects the message, opens the Live
    // view, and automatically retrieves its retained propagation history —
    // no manual Telemetry visit or Continue click required (selMsgViewPropagation).
    var viewBtn = document.createElement("button");
    viewBtn.type = "button";
    viewBtn.className = "btn btn-secondary msg-view-live";
    viewBtn.textContent = "View propagation in Live";
    viewBtn.title = "Select this message, open the Live view, and retrieve its retained propagation history";
    viewBtn.addEventListener("click", function () { selMsgViewPropagation(m.id); });
    // Stage 3C.1: selecting a message ALSO gives visible selection feedback —
    // the selected row is highlighted and marked with aria-current.
    if (selMsgState.messageId && selMsgState.messageId === m.id) {
      li.classList.add("msg-selected-row");
      idEl.setAttribute("aria-current", "true");
      idEl.setAttribute("aria-label", "Selected message " + m.id + " for propagation history");
    }
    li.appendChild(viewBtn);
    return li;
  }

  // renderMessageListFromState re-renders the message list from the last
  // server data (Stage 3C.1): selection changes must update the visible
  // selected-row feedback without requiring a new server round-trip.
  function renderMessageListFromState() {
    var d = msgState.lastServerData;
    if (!d) return;
    renderMessageList(d.messages || [], d.total);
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
      if (res.status === 401) { redirectToLogin(res); return; }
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
    // A redirect to the login page may carry ?reason=expired: the session
    // cookie's idle (sliding) or absolute expiry elapsed while the user was
    // away. Explain it instead of showing a bare form. The server sets this
    // reason on the redirect; it carries no session material, and the notice
    // never blocks the form (a submission clears it and proceeds normally).
    if (window.location.search.indexOf("reason=expired") >= 0) {
      showLoginError("Your session has expired. Please sign in again.");
    }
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
  //
  // There is deliberately NO observer-only color: node color encodes the
  // observation/lifecycle state for EVERY replica including the observer, so
  // giving the observer its own color would hide its own state. The observer
  // is marked by a separate dashed ring instead (see cvRenderObserverMarks).
  var CV_COLORS = {
    ready: "#16a34a",
    degraded: "#d97706",
    recovery: "#dc2626",
    observedUnknown: "#64748b",
    unreachable: "#94a3b8",
    localBlocked: "#7c3aed",
    rejected: "#ea580c",
    notObserved: "#cbd5e1"
  };

  var CV_NODE_RADIUS = 24;
  // The observer ring sits just outside the node circle. It is a decoration
  // in its own SVG layer, never a hit target.
  var CV_OBSERVER_RING_RADIUS = CV_NODE_RADIUS + 7;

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

  // cvNodeState returns the state KEY and COLOR for one replica. The key is
  // the same CSS/legend vocabulary regardless of whether the replica is the
  // observer, which is what lets the dark palette lighten the state TEXT
  // without touching the documented stroke/legend color contract.
  function cvNodeState(rv) {
    switch (rv.observation_outcome) {
      case "observed":
        var s = (rv.lifecycle_state || "").toUpperCase();
        if (s === "READY") return { key: "ready", color: CV_COLORS.ready };
        if (s === "DEGRADED") return { key: "degraded", color: CV_COLORS.degraded };
        if (s === "SYNCING") return { key: "degraded", color: CV_COLORS.degraded };
        if (s === "RECOVERY_REQUIRED") return { key: "recovery", color: CV_COLORS.recovery };
        if (s === "") return { key: "observedUnknown", color: CV_COLORS.observedUnknown };
        return { key: "degraded", color: CV_COLORS.degraded };
      case "unreachable":
      case "incomplete":
        return { key: "unreachable", color: CV_COLORS.unreachable };
      case "local_blocked":
        return { key: "localBlocked", color: CV_COLORS.localBlocked };
      case "peer_rejected":
      case "invalid_response":
        return { key: "rejected", color: CV_COLORS.rejected };
      default:
        // not_attempted, missing_discovery, or an unknown outcome.
        return { key: "notObserved", color: CV_COLORS.notObserved };
    }
  }

  function cvNodeColor(rv) {
    return cvNodeState(rv).color;
  }

  function cvNodeLabel(rv) {
    var id = rv.identity || "unknown";
    if (id.length > 24) id = id.substring(0, 21) + "…";
    return id;
  }

  // cvStateLabel is the short label drawn inside the node circle. It reports
  // the replica's ACTUAL state for every replica, the observer included —
  // the observer is marked by its ring, so its state label is never replaced
  // by an "observer/local" caption that would hide the state.
  function cvStateLabel(rv) {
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

  // cvSortedReplicas returns the replicas in a deterministic order derived
  // from replica identity ALONE. Unchanged membership therefore produces an
  // unchanged order and unchanged node positions: nodes never rotate or move
  // because the backend returned observations in a different completion
  // order AND never because a different replica served the request.
  //
  // The observer must NOT take part in the ordering. Sorting the local
  // replica first means a change of observer repositions every node even
  // though membership is identical, which makes the diagram look as if the
  // cluster changed. The observer is still visually marked (a ring) and its
  // row is still the local row; only the coordinate assignment ignores it.
  //
  // The raw identity is the tiebreaker so two rows that canonicalize to the
  // same value still have a stable, response-independent order.
  function cvSortedReplicas(data) {
    var replicas = ((data && data.replicas) || []).slice();
    replicas.sort(function (a, b) {
      var ai = cvCanonicalKey(a.identity);
      var bi = cvCanonicalKey(b.identity);
      if (ai < bi) return -1;
      if (ai > bi) return 1;
      var ar = String((a && a.identity) || "");
      var br = String((b && b.identity) || "");
      if (ar < br) return -1;
      if (ar > br) return 1;
      return 0;
    });
    return replicas;
  }

  function cvCanonicalKey(identity) {
    return String(identity == null ? "" : identity).trim().toLowerCase();
  }

  // --- Visualization identity resolution (Milestone 6B Stage 3B) ------------
  //
  // Telemetry producers do not share ONE identity vocabulary. The
  // anti-entropy engine keys its per-peer bookkeeping — and therefore the
  // peer identity recorded on its events — by the canonical pod identity
  // once discovery has confirmed one, but falls back to the full DNS
  // certificate identity before that (internal/antientropy peerKey). The
  // same logical peer can therefore appear under two spellings depending on
  // when the event was recorded.
  //
  // This resolves those spellings to one canonical MEMBERSHIP identity for
  // DISPLAY ONLY. It never rewrites a recorded identity, never invents a
  // topology node, never touches certificate validation, authorization,
  // epoch fencing, or recorded-event semantics, and never merges identities
  // merely because their first labels match.
  //
  // EVIDENCE RULE (corrected after architect review): resolution uses ONLY
  // evidence the server explicitly established:
  //   1. the exact membership identities the current cluster view reports, and
  //   2. the server's explicit per-member alias mapping
  //      (ClusterView.identity_aliases, built by the aggregator from the
  //      canonical member identity plus the configured certificate identity
  //      suffix — the very identity peertls.ExpectedPeerDNSIdentity
  //      constructs for the mTLS transport). An alias entry whose OWNER is
  //      absent from the reported membership is rejected outright (Stage 3C
  //      defensive consumer boundary): it would claim a member this snapshot
  //      does not report, so it can never resolve.
  //
  // NOTHING is inferred from a prefix or a suffix. A unique dot-boundary
  // prefix of a recorded string is NOT evidence of identity equivalence: when
  // membership holds short Pod identities, "gossipgrid-1.anything" would
  // otherwise resolve to gossipgrid-1, which is exactly the prohibited
  // first-label matching under another name. An unrelated namespace
  // ("gossipgrid-1.other-namespace.svc.cluster.local") or an arbitrary DNS
  // suffix ("gossipgrid-1.unrelated.example") therefore resolves to
  // UNRESOLVED, never to gossipgrid-1.
  //
  // Statuses:
  //   empty      — no identity was supplied.
  //   no_basis   — the cluster view has not supplied any membership identity
  //                yet, so there is nothing to resolve against. The recorded
  //                string is shown verbatim and NO alias is claimed.
  //   exact      — the recorded string IS a membership identity (lowercased;
  //                compared case-insensitively).
  //   dns_alias  — the recorded string is an EXPLICITLY ESTABLISHED alias of
  //                exactly one member (the server's identity_aliases mapping).
  //   ambiguous  — the recorded string is an established alias claimed by
  //                MORE THAN ONE member. Every claiming member is reported;
  //                the identity is never resolved by guessing. The server's
  //                derivation cannot produce this, so it is a defensive
  //                contract: a consumer must never resolve ambiguous alias
  //                information rather than report it.
  //   unresolved — no membership identity and no established alias matches.
  //                Reported as unresolved and never merged into a peer or
  //                turned into a topology node.
  //
  // CORRESPONDENCE IS NOT AN OBSERVATION: an established alias says only that
  // the server configured these spellings to denote one member. It is never
  // evidence that the member was reached or authenticated successfully — the
  // row's own observation outcome is the only observation evidence.
  //
  // LIMITATION (documented, not silently worked around): the vocabulary is
  // whatever membership the CURRENT cluster view reports. A peer that has
  // LEFT the membership can only be "unresolved", because the alias mapping is
  // rebuilt from the current membership; a member that left and returned under
  // a different spelling keeps its current aliases only. Both are honest
  // outcomes; neither is resolved by inventing a suffix rule.

  // cvIdentityModel holds the current resolution evidence. `members` is a
  // NULL-PROTOTYPE map from canonical membership identity to true; `aliases`
  // is a NULL-PROTOTYPE map from an established alias to the list of claiming
  // member identities. Null prototypes are load-bearing, not stylistic: with
  // an ordinary object literal, inherited Object.prototype properties such as
  // "constructor" and "__proto__" would read as truthy and resolve as exact
  // membership identities even though no such member exists.
  var cvIdentityModel = { members: null, aliases: null, count: 0 };

  function cvRebuildIdentityModel(data) {
    // Object.create(null) so inherited Object.prototype keys can never be
    // mistaken for membership or alias evidence.
    var members = Object.create(null);
    var aliases = Object.create(null);
    var replicas = (data && data.replicas) || [];
    var count = 0;
    for (var i = 0; i < replicas.length; i++) {
      var id = replicas[i] && replicas[i].identity;
      var key = cvCanonicalKey(id);
      if (key) { members[key] = true; count++; }
    }
    // The server's explicit per-member alias mapping. An alias claimed by
    // more than one member is recorded as ambiguous rather than silently
    // reduced to the last writer.
    var aliasList = (data && data.identity_aliases) || [];
    for (var j = 0; j < aliasList.length; j++) {
      var entry = aliasList[j];
      if (!entry) continue;
      var owner = cvCanonicalKey(entry.identity);
      if (!owner) continue;
      // Defensive consumer boundary (Stage 3C): an explicit alias whose
      // owner is ABSENT from the reported membership is rejected — the
      // mapping would claim a member this snapshot does not report, and
      // resolving through it could point at an identity with no rendered
      // node. The server's own derivation cannot produce this; the check
      // closes the consumer-boundary limitation for any future or
      // hand-crafted response.
      if (!cvOwn(members, owner)) continue;
      var list = entry.aliases || [];
      for (var k = 0; k < list.length; k++) {
        var alias = cvCanonicalKey(list[k]);
        if (!alias) continue;
        if (!aliases[alias]) aliases[alias] = [];
        if (aliases[alias].indexOf(owner) < 0) aliases[alias].push(owner);
      }
    }
    cvIdentityModel = { members: members, aliases: aliases, count: count };
  }

  // cvOwn tests a key against a null-prototype map, so only an OWN key
  // established by the server counts as evidence.
  function cvOwn(map, key) {
    return Object.prototype.hasOwnProperty.call(map, key);
  }

  function resolveIdentity(raw) {
    var s = String(raw == null ? "" : raw).trim();
    if (s === "") return { input: s, canonical: "", status: "empty" };
    if (cvIdentityModel.count === 0) {
      return { input: s, canonical: "", status: "no_basis" };
    }
    var lower = s.toLowerCase();
    // (1) Exact membership identity.
    if (cvOwn(cvIdentityModel.members, lower)) {
      return { input: s, canonical: lower, status: "exact" };
    }
    // (2) Explicitly established alias — never a prefix or suffix guess.
    if (cvOwn(cvIdentityModel.aliases, lower)) {
      var claimants = cvIdentityModel.aliases[lower].slice().sort();
      if (claimants.length === 1) {
        return { input: s, canonical: claimants[0], status: "dns_alias" };
      }
      return { input: s, canonical: "", status: "ambiguous", candidates: claimants };
    }
    // (3) No established evidence: unresolved. The recorded string is kept
    // verbatim and is never merged into a peer.
    return { input: s, canonical: "", status: "unresolved" };
  }

  // cvFormatPeer renders one recorded peer identity for display. The
  // RECORDED spelling is always shown first — it is the recorded evidence —
  // and the resolution is appended only when it adds information.
  function cvFormatPeer(raw) {
    var r = resolveIdentity(raw);
    switch (r.status) {
      case "exact":
        return { text: r.input, title: "", resolution: r };
      case "dns_alias":
        return {
          text: r.input + " → " + r.canonical,
          title: "Recorded under a spelling the server explicitly established as an alias of membership " +
            "identity \"" + r.canonical + "\". Nothing was inferred from a prefix or a suffix: the " +
            "cluster view maps this identity to that member directly. This is configured identity " +
            "correspondence, NOT evidence that the peer was reached or authenticated successfully.",
          resolution: r
        };
      case "ambiguous":
        return {
          text: r.input + " (ambiguous: " + cvListCandidates(r.candidates) + ")",
          title: "This identity is an established alias of more than one membership identity (" +
            r.candidates.join(", ") + "). The ambiguity is reported, never resolved by guessing.",
          resolution: r
        };
      case "unresolved":
        return {
          text: r.input + " (unresolved)",
          title: "Neither a current membership identity nor an explicitly established alias matches this " +
            "recorded identity. It is shown exactly as recorded and is never merged into a peer, never " +
            "matched by a shared prefix or suffix, and never shown as a topology node.",
          resolution: r
        };
      case "no_basis":
        return {
          text: r.input,
          title: "No cluster membership has been observed yet, so no alias resolution is claimed.",
          resolution: r
        };
      default:
        return { text: "", title: "", resolution: r };
    }
  }

  function cvListCandidates(candidates) {
    if (candidates.length <= 2) return candidates.join(", ");
    return candidates.slice(0, 2).join(", ") + ", +" + (candidates.length - 2) + " more";
  }

  // cvComputeLayout returns an adaptive circular layout centered at
  // (0,0). The radius is derived from the actual node count so adjacent
  // nodes keep a minimum spacing (minSpacing SVG units) well beyond ten
  // replicas — there is no fixed radius cap. Positions depend only on the
  // index in the identity-sorted order, so they are a pure function of
  // membership: independent of the observer and of the response order.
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

  // cvTopologyModel computes the current coordinate model ONCE. It is the
  // SINGLE SOURCE for both the SVG renderer and the public coordinate
  // interface, so exported coordinates can never drift from what is drawn:
  // the renderer draws exactly what this returns.
  //
  // Coordinates are a pure function of membership (identity-sorted order and
  // count) — never of the observer, the response order, or the selection.
  function cvTopologyModel() {
    if (!cvState.data) return { nodes: [], observer: "", radius: 0 };
    var replicas = cvSortedReplicas(cvState.data);
    var layout = cvComputeLayout(replicas.length);
    var observer = String(cvState.data.observer_id || "");
    var nodes = replicas.map(function (rv, i) {
      var st = cvNodeState(rv);
      return {
        rv: rv,
        identity: String(rv.identity || ""),
        x: layout.positions[i].x,
        y: layout.positions[i].y,
        radius: CV_NODE_RADIUS,
        color: st.color,
        stateKey: st.key,
        outcome: String(rv.observation_outcome || ""),
        lifecycleState: String(rv.lifecycle_state || ""),
        isLocal: !!rv.is_local,
        isObserver: !!rv.is_local,
        selected: cvState.selected === rv.identity
      };
    });
    return { nodes: nodes, observer: observer, radius: layout.radius };
  }

  // cvReplicaByIdentity resolves the CURRENT replica record for a rendered
  // node's data-identity. Node event handlers use it at event time instead
  // of closing over the record captured at element creation, so a REUSED
  // element (surviving a topology refresh) always acts on current data.
  function cvReplicaByIdentity(id) {
    var data = cvState.data;
    if (!data || !data.replicas) return null;
    for (var i = 0; i < data.replicas.length; i++) {
      if (String(data.replicas[i].identity || "") === id) return data.replicas[i];
    }
    return null;
  }

  // cvApplyNodeCommon updates the identity-level attributes every node
  // element carries — shared by creation and in-place refresh so a reused
  // element can never keep a stale class, state, selection, or accessible
  // label.
  function cvApplyNodeCommon(g, n) {
    g.setAttribute("class", "cv-node" + (n.isObserver ? " cv-node-observer" : ""));
    g.setAttribute("data-identity", n.identity);
    g.setAttribute("data-state", n.stateKey);
    g.setAttribute("aria-pressed", n.selected ? "true" : "false");
    g.setAttribute("aria-label", "Replica " + (n.identity || "unknown") +
      " (" + (n.outcome || "unknown") +
      (n.lifecycleState ? ", " + n.lifecycleState : "") + ")" +
      (n.isObserver ? ", observer serving this page" : ""));
  }

  // cvCreateNodeElement builds one node <g> for a model node: title, circle,
  // identity label, and in-circle state label, plus the click/keydown
  // handlers (which resolve the replica at event time — safe under reuse).
  function cvCreateNodeElement(n) {
    var NS = "http://www.w3.org/2000/svg";
    var rv = n.rv;
    var g = document.createElementNS(NS, "g");
    g.setAttribute("tabindex", "0");
    g.setAttribute("role", "button");
    g.style.cursor = "pointer";
    cvApplyNodeCommon(g, n);

    // <title> exposes the full identity on hover (long identities are
    // truncated in the visible label but remain inspectable).
    var titleEl = document.createElementNS(NS, "title");
    g.appendChild(titleEl);

    var circle = document.createElementNS(NS, "circle");
    circle.setAttribute("r", String(n.radius));
    circle.setAttribute("fill-opacity", "0.15");
    circle.setAttribute("stroke-width", "2");
    g.appendChild(circle);

    // Identity label. Fill and weight come from styles.css so the label
    // stays legible in both appearances (a hardcoded gray does not).
    var text = document.createElementNS(NS, "text");
    text.setAttribute("class", "cv-node-label");
    text.setAttribute("text-anchor", "middle");
    text.setAttribute("font-size", "11");
    text.setAttribute("font-family", "ui-monospace, 'SF Mono', Menlo, Consolas, monospace");
    g.appendChild(text);

    // State label inside the circle (explicit "UNKNOWN" when the state
    // is not reported — never silently blank). It reports the replica's
    // own state even for the observer.
    var stateText = document.createElementNS(NS, "text");
    stateText.setAttribute("class", "cv-node-state");
    stateText.setAttribute("text-anchor", "middle");
    stateText.setAttribute("font-size", "10");
    stateText.setAttribute("font-weight", "600");
    g.appendChild(stateText);

    cvUpdateNodeElement(g, n);

    // Click handler (suppressed immediately after a pan drag so dragging
    // across a node does not select it). The replica is resolved from the
    // element's data-identity AT EVENT TIME — never from a stale closure —
    // so a reused element always selects the current record.
    g.addEventListener("click", function () {
      if (cvState.dragMoved) return;
      var live = cvReplicaByIdentity(g.getAttribute("data-identity"));
      if (live) cvSelectNode(live);
    });
    // Keyboard: Enter or Space selects.
    g.addEventListener("keydown", function (e) {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        var live = cvReplicaByIdentity(g.getAttribute("data-identity"));
        if (live) cvSelectNode(live);
      }
    });
    return g;
  }

  // cvUpdateNodeElement refreshes a node element's attributes and content IN
  // PLACE (position, color, labels, title, selection) — the element itself
  // is retained, which is what keeps a real pointer press/release pair
  // targeting the same element across topology refreshes.
  function cvUpdateNodeElement(g, n) {
    var rv = n.rv;
    cvApplyNodeCommon(g, n);
    var titleEl = g.querySelector("title");
    if (titleEl) {
      titleEl.textContent = (rv.identity || "unknown") +
        (n.isObserver ? " — observer serving this page" : "");
    }
    var circle = g.querySelector("circle");
    if (circle) {
      circle.setAttribute("cx", String(n.x));
      circle.setAttribute("cy", String(n.y));
      circle.setAttribute("fill", n.color);
      circle.setAttribute("stroke", n.color);
      circle.setAttribute("stroke-width", n.selected ? "3.5" : "2");
    }
    var text = g.querySelector("text.cv-node-label");
    if (text) {
      text.setAttribute("class", "cv-node-label" + (n.isObserver ? " cv-node-observer-label" : ""));
      text.setAttribute("x", String(n.x));
      text.setAttribute("y", String(n.y + 40));
      text.textContent = cvNodeLabel(rv);
    }
    var stateText = g.querySelector("text.cv-node-state");
    if (stateText) {
      stateText.setAttribute("x", String(n.x));
      stateText.setAttribute("y", String(n.y + 4));
      stateText.setAttribute("fill", n.color);
      stateText.textContent = cvStateLabel(rv);
    }
  }

  function cvRenderTopology() {
    var svg = document.getElementById("cv-topology");
    var nodesG = document.getElementById("cv-nodes");
    var edgesG = document.getElementById("cv-edges");
    var marksG = document.getElementById("cv-observer-marks");
    if (!svg || !nodesG) return;
    // Remember which node (if any) has keyboard focus so focus can be
    // restored after the re-render; selection and focus survive refreshes.
    var focusedIdentity = null;
    var active = document.activeElement;
    if (active && active.getAttribute) {
      focusedIdentity = active.getAttribute("data-identity");
    }
    if (edgesG) edgesG.innerHTML = "";
    if (marksG) marksG.innerHTML = "";
    if (!cvState.data) {
      // Stage 3C: with no topology data every mark identity fails to
      // resolve — reconcile the node and propagation layers to empty rather
      // than leaving a stale drawing behind.
      nodesG.innerHTML = "";
      propRenderMarks();
      return;
    }
    // Stage 3C.2: the NODE layer is deliberately NOT cleared on a normal
    // refresh — node elements are reused in place below (the click-race
    // correction). Only the non-interactive edge/observer layers are rebuilt;
    // they are never hit targets, so replacing them cannot swallow input.

    var NS = "http://www.w3.org/2000/svg";
    var model = cvTopologyModel();
    var nodes = model.nodes;

    // The observing replica is the row flagged is_local by the server. It is
    // found by flag, never by position: position is observer-independent by
    // design, so index 0 is NOT the observer.
    var observerNode = null;
    for (var i = 0; i < nodes.length; i++) {
      if (nodes[i].isLocal) { observerNode = nodes[i]; break; }
    }

    // Draw edges: observation relationships from the observing replica's
    // perspective (a dashed line means "this replica successfully observed
    // that peer's status" — NOT gossip traffic; the caption below the
    // diagram states this explicitly). Only successfully observed peers get
    // an edge. Edges live in a layer UNDER the nodes so they stay visually
    // subordinate, and carry their endpoints so the relationship is
    // inspectable rather than implied by geometry alone.
    if (edgesG && observerNode) {
      for (var j = 0; j < nodes.length; j++) {
        var n = nodes[j];
        if (n.isLocal) continue;
        if (n.outcome !== "observed") continue;
        var line = document.createElementNS(NS, "line");
        line.setAttribute("x1", String(observerNode.x));
        line.setAttribute("y1", String(observerNode.y));
        line.setAttribute("x2", String(n.x));
        line.setAttribute("y2", String(n.y));
        line.setAttribute("data-from", observerNode.identity);
        line.setAttribute("data-to", n.identity);
        edgesG.appendChild(line);
      }
    }

    // Draw the observer marker: a dashed ring in its own layer beneath the
    // nodes. It marks ONLY "this replica serves this page" — never a leader,
    // and never a replacement for the node's own state color or state label.
    if (marksG && observerNode) {
      var ring = document.createElementNS(NS, "circle");
      ring.setAttribute("class", "cv-observer-ring");
      ring.setAttribute("cx", String(observerNode.x));
      ring.setAttribute("cy", String(observerNode.y));
      ring.setAttribute("r", String(CV_OBSERVER_RING_RADIUS));
      ring.setAttribute("data-identity", observerNode.identity);
      marksG.appendChild(ring);
    }

    // Draw nodes — the model's nodes, at the model's coordinates, REUSING
    // existing <g> elements when membership is unchanged.
    //
    // Stage 3C.2 click-race correction: every refresh used to replace the
    // whole node layer (innerHTML = "" + rebuild). A topology refresh that
    // landed between a pointer press and release replaced the pressed
    // element, so press and release shared no target and the browser fired
    // NO click — the user's selection was swallowed. Elements are now keyed
    // by data-identity and UPDATED IN PLACE (attributes, labels, title,
    // state); only genuinely new or departed members are created or removed.
    // This is keyed reuse of the existing elements — deliberately NOT a
    // virtual DOM or rendering framework. Keyboard focus survives reuse
    // naturally, and the click/keydown handlers resolve the replica from the
    // element's data-identity at event time (never from a stale closure), so
    // a reused element always acts on current data.
    var existing = Object.create(null);
    for (var e0 = 0; e0 < nodesG.childNodes.length; e0++) {
      var oldEl = nodesG.childNodes[e0];
      if (oldEl.getAttribute) {
        var oldId = oldEl.getAttribute("data-identity");
        if (oldId !== null && !(oldId in existing)) existing[oldId] = oldEl;
      }
    }
    var wanted = [];
    var claimed = Object.create(null);
    nodes.forEach(function (n) {
      var g = null;
      if (!claimed[n.identity] && existing[n.identity]) {
        g = existing[n.identity];
        claimed[n.identity] = true; // duplicates: only the first is reused
        cvUpdateNodeElement(g, n);
      }
      if (!g) g = cvCreateNodeElement(n);
      wanted.push(g);
    });
    // Remove elements that are no longer model members (departed replicas,
    // and any duplicate-identity leftovers), then enforce model order with
    // MINIMAL moves: an element already at its model position is never
    // touched.
    //
    // This is not a micro-optimization: appendChild on an ALREADY-CONNECTED
    // child removes and re-inserts it, and a remove+reinsert of the pressed
    // node between a pointer press and release makes the browser fire NO
    // click — the exact input-swallowing defect this correction fixes (an
    // in-flight press survives only while its element is never detached).
    // When membership is unchanged the DOM order already matches the model,
    // so a normal refresh moves NOTHING and cannot swallow input; only
    // genuinely reordered, inserted, or leftover elements are moved.
    var stale = [];
    for (var e1 = 0; e1 < nodesG.childNodes.length; e1++) {
      var child = nodesG.childNodes[e1];
      if (wanted.indexOf(child) < 0) stale.push(child);
    }
    stale.forEach(function (el) { nodesG.removeChild(el); });
    for (var w = 0; w < wanted.length; w++) {
      var current = nodesG.childNodes[w];
      if (current === wanted[w]) continue; // already at its model position
      nodesG.insertBefore(wanted[w], current || null);
    }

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
    // Stage 3C: reconcile the propagation mark layer against the CURRENT
    // topology after every render. Marks store identities, not coordinates,
    // so membership changes, stream restarts, and authority changes re-resolve
    // them here — marks whose identities no longer map to rendered members are
    // skipped, never misdrawn against obsolete coordinates.
    propRenderMarks();
  }

  function cvApplyViewTransform() {
    var svg = document.getElementById("cv-topology");
    if (!svg) return;
    svg.setAttribute("viewBox", cvState.viewX + " " + cvState.viewY + " " + cvState.viewW + " " + cvState.viewH);
  }

  // cvReconcileViewport re-applies the preserved view transform when the
  // topology becomes visible again (returning to the Live tab or scrolling
  // back into view) — Stage 3C.1 geometry reconciliation. Node positions are
  // a pure function of membership and the user's zoom/pan is deliberately
  // PRESERVED (never re-fit — topology zoom and pan survive tab changes), so
  // reconciliation only guarantees the drawing matches the preserved state
  // and the container's real geometry.
  function cvReconcileViewport() {
    cvApplyViewTransform();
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
      // "Observer" states the actual fact (this replica serves this page)
      // without implying any leadership role.
      ["Observer", rv.is_local ? "yes — serves this page" : "no"],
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
      // The identity vocabulary for display resolution is whatever THIS
      // snapshot's membership reports — rebuilt on every successful load so
      // a changed membership changes what can be resolved.
      cvRebuildIdentityModel(data);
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

  // cvInitPolling implements the polling lifecycle. Stage 3C.1 correction:
  // ONE coordinated loop serves the whole dashboard. The cluster view is
  // polled only while its topology is actually visible (Live tab active and
  // in the viewport) — the existing bounded request coordination is
  // preserved. While the TELEMETRY tab is active and the topology is not
  // visible, the SAME loop (one timer — schedule() always clears any
  // existing timer before arming a new one, never a second loop) keeps
  // telemetry meaningfully refreshed. Every fetch stays bounded by the
  // existing per-subsystem overlap guards (cvState.requesting,
  // telState.requesting, and the shared request-ownership slot).
  function cvInitPolling() {
    var autoEl = document.getElementById("cv-auto");
    function topologyVisible() {
      return !document.hidden && cvState.inView && activeTab === "live";
    }
    function telemetryTabVisible() {
      return !document.hidden && activeTab === "telemetry" && !cvState.inView;
    }
    function pollingAllowed() {
      return !!(autoEl && autoEl.checked) && (topologyVisible() || telemetryTabVisible());
    }
    function pollNow() {
      if (topologyVisible()) {
        // The cluster-view fetch piggybacks the telemetry refresh (the
        // established single-lifecycle behavior).
        if (!cvState.requesting) cvLoadClusterView();
      } else {
        // Telemetry-only refresh while the Telemetry tab is active: bounded
        // by telLoadTelemetry's own overlap guard and ownership slot.
        telLoadTelemetry();
      }
    }
    function schedule() {
      if (cvState.pollTimer) {
        clearTimeout(cvState.pollTimer);
        cvState.pollTimer = null;
      }
      if (!pollingAllowed()) return;
      cvState.pollTimer = setTimeout(function () {
        cvState.pollTimer = null;
        if (!pollingAllowed()) return; // re-check: visibility may have changed
        pollNow();
        schedule();
      }, CV_POLL_MS);
    }
    function resume() {
      if (!pollingAllowed()) return;
      pollNow();
      schedule();
    }
    // Exposed so switchTab can re-arm (or clear) the single loop on tab
    // change without creating a second timer.
    cvState.pollResume = resume;
    cvState.pollSchedule = schedule;
    if (autoEl) {
      autoEl.addEventListener("change", function () {
        if (autoEl.checked) { resume(); } else { schedule(); }
      });
    }
    document.addEventListener("visibilitychange", function () {
      if (document.hidden) {
        // Stage 3C: hiding the tab cancels obsolete propagation animations
        // (playback pauses with an honest visible reason; it never silently
        // auto-resumes — Play resumes explicitly).
        propSuspend("document hidden");
        schedule();
      } else {
        resume();
      }
    });
    var container = document.getElementById("cv-topology-container");
    if (container && typeof IntersectionObserver !== "undefined") {
      var obs = new IntersectionObserver(function (entries) {
        cvState.inView = entries[0].isIntersecting;
        // Stage 3C: leaving the viewport cancels obsolete animations the
        // same way hiding the tab does.
        if (!cvState.inView) propSuspend("topology left the view");
        if (cvState.inView) {
          // Stage 3C.1: reconciling the preserved viewport geometry against
          // the now-visible SVG, and resuming playback presentation that
          // was deferred while Live was hidden (never an explicitly paused
          // session — pause reasons are not silently cleared).
          cvReconcileViewport();
          propResumeDeferred();
          resume();
        } else {
          schedule();
        }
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
    // Event-category filter state (PRESENTATION ONLY): a category is absent
    // (enabled) or explicitly false (hidden). Never affects collection,
    // retained history, cursors, or completeness accounting.
    categories: {},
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
  // until it completes, is cancelled, or errors. A manual retrieval that
  // finds the slot held is skipped (honest, never queued); the AUTOMATIC
  // retrieval driver instead WAITS for the slot through the event-driven
  // telWaitForSlotFree handoff (bounded by its own budget — no polling
  // loop, no overlapping requests). Every completion, cancellation, and
  // error path MUST release the slot exactly once
  // (releaseTelRequestOwnership), so a stuck owner can never permanently
  // block the other kind of request.
  var telActiveRequest = null;

  function acquireTelRequestOwnership(kind) {
    if (telActiveRequest !== null && telActiveRequest !== kind) return false;
    telActiveRequest = kind;
    return true;
  }

  function releaseTelRequestOwnership(kind) {
    if (telActiveRequest === kind) telActiveRequest = null;
    // Event-driven slot handoff (Final Acceptance Corrections, 2026-12-09):
    // waiters registered through telWaitForSlotFree are woken the moment the
    // slot becomes free — never by a polling loop. Every waiter settles
    // exactly once (release, timeout, or pre-resolve), so a cancelled or
    // timed-out waiter can never double-resolve or leak an open timer.
    if (telActiveRequest === null && telSlotWaiters.length > 0) {
      // The waiter wrappers clear their own timers and self-remove from the
      // list (a no-op here — the list was already drained).
      var waiters = telSlotWaiters.splice(0, telSlotWaiters.length);
      for (var i = 0; i < waiters.length; i++) waiters[i].resolve(true);
    }
  }

  // telSlotWaiters are the pending "wait until the shared request slot frees"
  // registrations: {timer, resolve, cancel}. Bounded in practice — only the
  // single automatic-retrieval driver ever waits, and every waiter settles
  // exactly once (release, timeout, cancel, or pre-resolve).
  var telSlotWaiters = [];

  // telWaitForSlotFree returns {promise, cancel}. The promise resolves true
  // when the shared request slot becomes free within timeoutMs, or false when
  // the timeout elapses first. The cancel function removes THIS waiter
  // IMMEDIATELY (clearing its timer and resolving the promise false) so a
  // cancelled or superseded run's waiter never accumulates until its timeout
  // (Boundary Condition 2 correction). It is EVENT-DRIVEN (the release path
  // wakes waiters directly — no polling loop) and the timeout bounds the wait
  // by the caller's remaining budget. The caller re-checks its own run
  // generation after waking, so a cancelled run never proceeds on a stale wake.
  function telWaitForSlotFree(timeoutMs) {
    var waiter = null;
    var settled = false;
    var promise = new Promise(function (resolve) {
      if (telActiveRequest === null) {
        settled = true;
        resolve(true);
        return;
      }
      waiter = { timer: null, resolve: null, cancel: null };
      waiter.resolve = function (v) {
        if (settled) return;
        settled = true;
        if (waiter.timer !== null) {
          clearTimeout(waiter.timer);
          waiter.timer = null;
        }
        var idx = telSlotWaiters.indexOf(waiter);
        if (idx >= 0) telSlotWaiters.splice(idx, 1);
        resolve(v);
      };
      waiter.cancel = function () { waiter.resolve(false); };
      waiter.timer = setTimeout(function () { waiter.resolve(false); }, timeoutMs);
      telSlotWaiters.push(waiter);
    });
    var cancel = function () {
      if (waiter && waiter.cancel) waiter.cancel();
    };
    return { promise: promise, cancel: cancel };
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
          var prevAuth = telState.data && telState.data.authority;
          telState.data = data;
          // Stage 3C: authority reconciliation — when the established
          // authority context changes, the presentation classifications of
          // existing playback marks and of the current-event description
          // are RE-DERIVED against the new context: while paused, and even
          // when no new matching event arrives. Recorded events are never
          // rewritten; a historical insertion never becomes current
          // storage evidence.
          if (!propAuthorityEqual(prevAuth, data.authority)) propReconcileAuthority();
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

  // --- Event categories (Milestone 6B Stage 3B) -----------------------------
  //
  // The category vocabulary is the documented telemetry Kind wire strings
  // (internal/telemetry Kind.String) plus "unknown" for any kind the server
  // has not documented, so an unexpected kind is never silently hidden by a
  // filter. Chips are labeled with the exact wire string shown in the Kind
  // column: no second vocabulary to keep in sync.
  //
  // FILTERING IS PRESENTATION ONLY. A category set decides which rows are
  // RENDERED. It never removes an event from telState.history or
  // selMsgState.history, never changes a collection cursor, never changes
  // the retained history, and never changes any completeness accounting.
  var TEL_CATEGORIES = [
    "message_local",
    "gossip_delivery",
    "gossip_inbound",
    "antientropy",
    "bootstrap",
    "lifecycle",
    "initial_sync",
    "unknown"
  ];

  function telCategoryOf(ev) {
    var k = String((ev && ev.kind) == null ? "" : ev.kind);
    return TEL_CATEGORIES.indexOf(k) >= 0 ? k : "unknown";
  }

  // telCategoryEnabled is EXCLUSIVE-of-disabled: an unset category is
  // enabled. A brand-new category therefore defaults to VISIBLE rather than
  // silently filtered out.
  function telCategoryEnabled(set, ev) {
    return !set || set[telCategoryOf(ev)] !== false;
  }

  function telCategoriesAll(set) {
    if (!set) return true;
    for (var i = 0; i < TEL_CATEGORIES.length; i++) {
      if (set[TEL_CATEGORIES[i]] === false) return false;
    }
    return true;
  }

  function telCategoriesNone(set) {
    for (var i = 0; i < TEL_CATEGORIES.length; i++) {
      if (set[TEL_CATEGORIES[i]] !== false) return false;
    }
    return true;
  }

  // telRenderCategoryFilter renders (or refreshes) one category chip row.
  // Shared by the general-activity and selected-message panels so the two
  // controls cannot drift apart. Each control owns an INDEPENDENT category
  // set: filtering the general view must not hide the selected message's
  // events, and vice versa.
  function telRenderCategoryFilter(chipsId, set, onToggle) {
    var host = document.getElementById(chipsId);
    if (!host) return;
    if (!host.childNodes.length) {
      TEL_CATEGORIES.forEach(function (cat) {
        var label = document.createElement("label");
        label.className = "tel-cat";
        var input = document.createElement("input");
        input.type = "checkbox";
        input.value = cat;
        input.checked = set[cat] !== false;
        input.setAttribute("data-category", cat);
        input.setAttribute("aria-label", "Event category " + cat);
        input.addEventListener("change", function () {
          if (input.checked) { delete set[cat]; } else { set[cat] = false; }
          onToggle();
        });
        label.appendChild(input);
        label.appendChild(document.createTextNode(cat));
        host.appendChild(label);
      });
    } else {
      for (var i = 0; i < host.childNodes.length; i++) {
        var input = host.childNodes[i].querySelector("input[data-category]");
        if (!input) continue;
        var cat = input.getAttribute("data-category");
        input.checked = set[cat] !== false;
      }
    }
  }

  function telSetAllCategories(set, enabled) {
    TEL_CATEGORIES.forEach(function (cat) {
      if (enabled) { delete set[cat]; } else { set[cat] = false; }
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

  // telCollectIssues classifies every telemetry issue into ONE of two
  // classes, so routine bounded-history accounting is never presented with
  // the same weight as an actual collection failure:
  //
  //   failure    — a genuine operational problem: collection disabled, a
  //                request/collection error, incomplete membership
  //                observation, a stream restart, a reported history gap,
  //                forgotten collection state (loss evidence no longer
  //                tracked), or a catch-up budget exhausted while more
  //                retained history remained.
  //   accounting — routine consequence of the documented bounds: events the
  //                browser's bounded history discarded, and older retained
  //                events a fresh snapshot intentionally omitted.
  //
  // Both classes are always reported; only the emphasis and the compact
  // summary differ. Nothing is dropped to make the panel quieter.
  function telCollectIssues() {
    var issues = [];
    // `kind` is a short stable label for the compact summary line; `text` is
    // the full explanation shown in the expanded details.
    var add = function (severity, kind, text) { issues.push({ severity: severity, kind: kind, text: text }); };
    var d = telState.data;
    if (d && d.enabled === false) {
      add("failure", "collection disabled", "Telemetry collection is disabled on the local replica — no local events are being recorded; peers may still report their own events.");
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
      add("failure", "incomplete membership", "Incomplete membership observation: " + (memberGaps.join(", ") || "partial aggregation") +
        " — the replica list does not necessarily cover the full membership. Event-history completeness is reported separately.");
    }
    if (d) {
      (d.replicas || []).forEach(function (rv) {
        var p = rv && rv.telemetry;
        if (!p) return;
        if (p.stream_restarted) {
          add("failure", "stream restart", "Event stream restarted for " + (rv.identity || "unknown") + "; earlier retained events belong to the previous stream.");
        }
        if (p.gap_before_cursor) {
          add("failure", "history gap", "History gap reported for " + (rv.identity || "unknown") + "; some retained events were not returned.");
        }
      });
    }
    Object.keys(telState.restarted).forEach(function (id) {
      add("failure", "stream restart", "Event stream identity changed for replica " + id + " since the previous observation (peer process restart); events from both streams are shown.");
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
      add("failure", "history gap", "A history gap was reported for replica " + id +
        " during an earlier collection round; a later successful page does not erase that evidence.");
    });
    // Intentionally omitted older snapshot history: reported explicitly,
    // never implied to be collected by forward cursors. This is a routine
    // consequence of the server's bounded ring, not a collection failure.
    Object.keys(telState.omittedOlder).forEach(function (id) {
      add("accounting", "omitted older history", "Replica " + id + ": the fresh snapshot intentionally omitted " +
        telState.omittedOlder[id] + " older retained event(s) (has_more without a forward continuation cursor); " +
        "forward cursors never collect that history — it is reachable only by re-reading the stream incrementally from its beginning.");
    });
    // Forgotten collection state under bounded identity churn: accounted
    // for explicitly rather than claiming evicted events can never return.
    // It is a FAILURE-class issue: the loss-evidence guarantee itself is
    // weakened, and that must not read as ordinary bookkeeping.
    if (telState.forgotten > 0) {
      add("failure", "forgotten collection state", telState.forgotten + " collection-state entry/entries were forgotten under bounded identity churn (cap " +
        TEL_MAX_IDENTITIES + "); loss evidence for those identities is no longer tracked, and previously discarded events " +
        "MAY reappear if such an identity is re-snapshotted.");
    }
    if (telState.catchupPending) {
      add("failure", "incomplete history", "Incomplete history: the bounded catch-up budget was exhausted while at least one stream still reported more retained events. Collection continues from the per-source cursors on the next poll — the history shown is NOT the full stream.");
    }
    if (telState.browserEvicted > 0) {
      add("accounting", "browser-discarded events", telState.browserEvicted + " event(s) were discarded by the browser's bounded history (" + TEL_MAX_HISTORY + " events) — older discarded events are not re-fetched; the server remains the source of truth.");
    }
    if (telState.lastError) {
      add("failure", "collection error", telState.lastError + (telState.data ? " Showing the last aggregated view." : ""));
    }
    return issues;
  }

  // telRenderWarning renders the compact issue summary (Milestone 6B
  // Stage 3B) inside the #tel-warning disclosure. The ALWAYS-VISIBLE summary
  // line names the failure count and the failure kinds even while the
  // details are collapsed, so a genuine collection problem is never hidden
  // behind an extra click; routine accounting notes are summarized without
  // the warning emphasis that used to fill the panel.
  function telRenderWarning() {
    var el = document.getElementById("tel-warning");
    if (!el) return;
    var issues = telCollectIssues();
    if (issues.length === 0) {
      el.hidden = true;
      el.open = false;
      var summaryText = document.getElementById("tel-warning-summary-text");
      var body = document.getElementById("tel-warning-body");
      if (summaryText) summaryText.textContent = "";
      if (body) body.innerHTML = "";
      return;
    }
    var failures = issues.filter(function (i) { return i.severity === "failure"; });
    var accounting = issues.length - failures.length;
    var kinds = {};
    failures.forEach(function (i) { kinds[i.kind] = true; });
    var kindList = Object.keys(kinds);
    var summary = document.getElementById("tel-warning-summary-text");
    if (summary) {
      var parts = [];
      if (failures.length > 0) {
        parts.push(failures.length + " collection failure" + (failures.length === 1 ? "" : "s") +
          (kindList.length ? " — " + cvListCandidates(kindList) : ""));
      }
      if (accounting > 0) {
        parts.push(accounting + " history accounting note" + (accounting === 1 ? "" : "s"));
      }
      summary.textContent = "⚠ " + parts.join(" · ") + " (expand for detail)";
    }
    el.classList.toggle("tel-issues-failure", failures.length > 0);
    var body2 = document.getElementById("tel-warning-body");
    if (body2) {
      body2.innerHTML = "";
      issues.forEach(function (i) {
        var li = document.createElement("li");
        li.className = "tel-issue tel-issue-" + i.severity;
        var tag = document.createElement("span");
        tag.className = "tel-issue-tag";
        tag.textContent = i.severity;
        li.appendChild(tag);
        li.appendChild(document.createTextNode(i.text));
        body2.appendChild(li);
      });
    }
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
  //
  // The peer identity is rendered through the visualization identity
  // resolver: the RECORDED spelling is always shown first, and the resolved
  // membership identity (or an honest ambiguous/unresolved marker) is
  // appended. The recorded event itself is never rewritten.
  function telDetail(ev, peer) {
    var parts = [];
    if (ev.prev_state || ev.new_state) {
      parts.push((ev.prev_state || "?") + " → " + (ev.new_state || "?"));
    }
    if (ev.peer) parts.push("peer " + (peer || cvFormatPeer(ev.peer)).text);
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
    var shown = 0;
    tbody.innerHTML = "";
    for (var i = 0; i < rows.length && total < TEL_RENDER_MAX; i++) {
      var ev = rows[i].ev;
      var mid = String(ev.message_id || "");
      if (filter && mid.toLowerCase().indexOf(filter) === -1) continue;
      // Event-category filtering is PRESENTATION ONLY: it skips rendering a
      // row, never removes it from telState.history, its cursor, or any
      // completeness accounting (see the count line below).
      if (!telCategoryEnabled(telState.categories, ev)) continue;
      total++;
      shown++;
      var tr = document.createElement("tr");
      function telCell(text, cls) {
        var td = document.createElement("td");
        td.textContent = text;
        if (cls) td.className = cls;
        tr.appendChild(td);
        return td;
      }
      telCell(formatTime(ev.timestamp), "tel-time");
      var replicaId = String(rows[i].identity || "");
      var replicaRes = resolveIdentity(replicaId);
      var replicaText = (replicaRes.status === "exact" || replicaRes.status === "dns_alias")
        ? replicaRes.canonical : replicaId;
      var replicaTd = telCell(telTruncate(replicaText, 20), "tel-replica");
      if (replicaRes.status === "unresolved") {
        replicaTd.textContent = telTruncate(replicaId, 20) + " (unresolved)";
        replicaTd.title = "Neither a current membership identity nor an explicitly established alias " +
          "matches this source. It is shown exactly as recorded and is never matched by a shared " +
          "prefix or suffix.";
      } else if (replicaRes.status === "ambiguous") {
        replicaTd.textContent = telTruncate(replicaId, 20) + " (ambiguous)";
        replicaTd.title = "This source identity is an established alias of more than one membership " +
          "identity (" + replicaRes.candidates.join(", ") + "). The ambiguity is reported, never " +
          "resolved by guessing.";
      } else if (replicaRes.status === "dns_alias") {
        replicaTd.title = "Recorded as \"" + replicaId + "\"; the cluster view explicitly establishes " +
          "that spelling as an alias of membership identity \"" + replicaRes.canonical + "\". This is " +
          "configured identity correspondence, not an observation.";
      }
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
      var peer = ev.peer ? cvFormatPeer(ev.peer) : null;
      var detailTd = telCell(telDetail(ev, peer), "tel-detail");
      if (peer && peer.title) detailTd.title = peer.title;
      tbody.appendChild(tr);
    }
    if (empty) {
      if (total > 0) {
        empty.hidden = true;
      } else {
        empty.hidden = false;
        empty.textContent = telState.history.length === 0
          ? "No telemetry events collected yet."
          : "No events match " + telFilterDescription(filter, telState.categories) + ".";
      }
    }
    var countEl = document.getElementById("tel-event-count");
    if (countEl) {
      countEl.textContent = telState.history.length + " event(s) in bounded history" +
        (telState.browserEvicted > 0
          ? " · " + telState.browserEvicted + " discarded by the bounded history"
          : "") +
        (filter || !telCategoriesAll(telState.categories)
          ? " · " + shown + " shown, filtered by " +
            telFilterShortDescription(filter, telState.categories) +
            " (collection and retained history unaffected)"
          : "") +
        (total >= TEL_RENDER_MAX ? " · showing first " + TEL_RENDER_MAX : "");
    }
  }

  // telFilterDescription names exactly which presentation filters are active,
  // so the count line and the empty state never imply a filter that is not
  // actually applied (and never claim a filter changed what is collected).
  function telFilterDescription(messageIdFilter, categories) {
    var parts = [];
    if (messageIdFilter) parts.push("message ID");
    if (!telCategoriesAll(categories)) parts.push("event category");
    if (parts.length === 0) return "no filters";
    if (parts.length === 1) return "the current " + parts[0] + " filter";
    return "the current " + parts.join(" and ") + " filters";
  }

  // telFilterShortDescription is the bare filter list used inside the count
  // line ("filtered by message ID"), where the surrounding sentence already
  // says which filters are meant.
  function telFilterShortDescription(messageIdFilter, categories) {
    var parts = [];
    if (messageIdFilter) parts.push("message ID");
    if (!telCategoriesAll(categories)) parts.push("event category");
    return parts.length ? parts.join(" and ") : "nothing";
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
    // Event-category filter (general activity). Presentation only.
    telRenderCategoryFilter("tel-cats-chips", telState.categories, telRenderEvents);
    var catsAllBtn = document.getElementById("tel-cats-all");
    if (catsAllBtn) catsAllBtn.addEventListener("click", function () {
      telSetAllCategories(telState.categories, true);
      telRenderCategoryFilter("tel-cats-chips", telState.categories, telRenderEvents);
      telRenderEvents();
    });
    var catsNoneBtn = document.getElementById("tel-cats-none");
    if (catsNoneBtn) catsNoneBtn.addEventListener("click", function () {
      telSetAllCategories(telState.categories, false);
      telRenderCategoryFilter("tel-cats-chips", telState.categories, telRenderEvents);
      telRenderEvents();
    });
    // Event-category filter (selected-message history). INDEPENDENT of the
    // general-activity filter; presentation only.
    telRenderCategoryFilter("selmsg-cats-chips", selMsgState.categories, telRenderSelectedMessage);
    var selCatsAllBtn = document.getElementById("selmsg-cats-all");
    if (selCatsAllBtn) selCatsAllBtn.addEventListener("click", function () {
      telSetAllCategories(selMsgState.categories, true);
      telRenderCategoryFilter("selmsg-cats-chips", selMsgState.categories, telRenderSelectedMessage);
      telRenderSelectedMessage();
    });
    var selCatsNoneBtn = document.getElementById("selmsg-cats-none");
    if (selCatsNoneBtn) selCatsNoneBtn.addEventListener("click", function () {
      telSetAllCategories(selMsgState.categories, false);
      telRenderCategoryFilter("selmsg-cats-chips", selMsgState.categories, telRenderSelectedMessage);
      telRenderSelectedMessage();
    });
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

  // Automatic-continuation bounds for the Live "View propagation" retrieval
  // (selMsgAutoRetrieve). Each telHistRetrieve ACTION already carries its own
  // per-action page/request budget (SELMSG_RETRIEVE_MAX_PAGES/REQUESTS); these
  // are the OUTER bounds on how many actions ONE automatic run may take and
  // how long it may run, so a single click can never loop without limit. They
  // bound ONLY the automatic continuation — manual Retrieve/Continue in
  // Telemetry keep their existing per-action semantics. Both are overridable
  // through the documented GossipGridTestHooks seams (same pattern as
  // propStepMs/msgRecentConfirmedTTLms) for deterministic testing.
  var SELMSG_AUTO_MAX_ACTIONS = 4;
  var SELMSG_AUTO_BUDGET_MS = 20000;
  function selMsgAutoMaxActions() {
    var hooks = window.GossipGridTestHooks;
    if (hooks && typeof hooks.selMsgAutoMaxActions === "number" && hooks.selMsgAutoMaxActions > 0) {
      return hooks.selMsgAutoMaxActions;
    }
    return SELMSG_AUTO_MAX_ACTIONS;
  }
  function selMsgAutoBudgetMs() {
    var hooks = window.GossipGridTestHooks;
    if (hooks && typeof hooks.selMsgAutoBudgetMs === "number" && hooks.selMsgAutoBudgetMs > 0) {
      return hooks.selMsgAutoBudgetMs;
    }
    return SELMSG_AUTO_BUDGET_MS;
  }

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
    retrieveSession: null,
    // Event-category filter for THIS panel only (PRESENTATION ONLY). It is
    // independent of the general-activity filter and never affects
    // retrieval, cursors, retained history, or completeness accounting.
    categories: {}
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
    // BC1 correction: reset the preserved stop reason when switching to a
    // NEW message — the previous message's termination reason must not leak
    // into the new message's outcome classification.
    selMsgAutoStopReason = "";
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
    // Stage 3C: the propagation visualization AUTO-PREPARES for the new
    // selection (including after a successful submission): a fresh follow
    // session presents newly collected observations; retained history is
    // available through replay. Any playback state from the previous
    // selection is cancelled and cleared here.
    propPrepare();
    // Update the UI.
    telRenderSelectedMessage();
    telRenderEvents();
    // Stage 3C.1: update the Live view's selected-message panel and the
    // Messages tab's selected-row feedback.
    updateLiveSelectedPanel();
    renderLiveRetrieval();
    renderMessageListFromState();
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
    // Stage 3C: deselect cancels every animation/timer and clears all
    // playback state — leaving the selected message must never leave
    // obsolete marks, dots, or timers behind.
    propSessionReset();
    propState.active = false;
    propRender();
    // "Back to general" must not retain the exact-message filter that was
    // set automatically on selection/submission: restore the full general
    // activity view. A filter the user set independently (a different
    // substring, not this message's exact ID) is left untouched.
    if (wasMessageId && telState.filter === wasMessageId.toLowerCase()) {
      setTelemetryFilter("");
    }
    telRenderSelectedMessage();
    telRenderEvents();
    // Stage 3C.1: update the Live view's selected-message panel and the
    // Messages tab's selected-row feedback.
    updateLiveSelectedPanel();
    renderLiveRetrieval();
    renderMessageListFromState();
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
    // The compact propagation summary is derived from the selected-message
    // history — recompute it whenever the history grows (seeding, live
    // capture, or retrieval merge all flow through this single helper).
    propRenderSummary();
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
    // Stage 3C: only NEWLY captured (inserted) events feed the follow
    // presentation queue — duplicates against the selected history are not
    // new observations, and seeding/retrieval do not enqueue here.
    if (selMsgInsertEvent(identity, ev)) propOnLiveEvent(identity, ev);
  }

  // selMsgCancelRetrieval cancels any in-flight historical retrieval and
  // releases the shared request-ownership slot when this subsystem held it.
  // It also stops any automatic continuation run (selMsgAutoActive), so a
  // selection change, deselection, or document hide can never leave an
  // automatic driver issuing further actions for the old selection.
  function selMsgCancelRetrieval() {
    selMsgState.retrieveGen++;
    if (selMsgState.retrieveAbortCtrl) {
      try { selMsgState.retrieveAbortCtrl.abort(); } catch (e) { /* no-op */ }
      selMsgState.retrieveAbortCtrl = null;
    }
    selMsgState.retrieving = false;
    selMsgAutoActive = false;
    // Boundary Condition 1 correction: preserve the cancellation reason
    // INDEPENDENTLY of whether a retrieval session exists, so the outcome
    // classifier reports "cancelled" even when no session was created yet.
    selMsgAutoStopReason = "cancelled";
    // Boundary Condition 2 correction: cancel the slot waiter IMMEDIATELY
    // so it never accumulates until its timeout or mutates a newer run's state.
    if (selMsgAutoSlotWaitCancel) { selMsgAutoSlotWaitCancel(); selMsgAutoSlotWaitCancel = null; }
    // Cancel also stops any automatic run's wait/timeout state: the run's
    // generation guard (selMsgAutoGen) makes its pending continuations inert,
    // and the budget timer is cleared so it can never abort a later run.
    selMsgAutoWaiting = false;
    selMsgAutoTimedOut = false;
    selMsgAutoDeadline = 0;
    selMsgAutoClearTimer();
    // Classify the cancellation SYNCHRONOUSLY: the aborted fetch's rejection
    // lands a task later, and the outcome classifier must report "cancelled"
    // — not a transient budget stop — the moment the feedback refreshes.
    if (selMsgState.retrieveSession) {
      selMsgState.retrieveSession.lastActionOutcome = "cancelled";
    }
    releaseTelRequestOwnership("history");
    // Refresh the Live feedback: cancellation must never leave a stale
    // "Retrieving…" / "Waiting…" line — the honest cancelled state renders
    // immediately (including the hidden-document cancellation path).
    renderLiveRetrieval();
  }

  // msgFindRecord looks up the client-side message record for one message ID
  // from the EXISTING authenticated message data the app already holds: the
  // last successfully loaded server list, then the bounded recently-confirmed
  // records (validated 201 acknowledgments). It never issues a new request
  // and never fabricates a record — null means the details are simply not
  // available in this view (handled honestly by the Live summary).
  function msgFindRecord(id) {
    if (!id) return null;
    var d = msgState.lastServerData;
    if (d && d.messages) {
      for (var i = 0; i < d.messages.length; i++) {
        if (d.messages[i] && d.messages[i].id === id) return d.messages[i];
      }
    }
    for (var j = 0; j < msgState.recentConfirmed.length; j++) {
      var m = msgState.recentConfirmed[j].msg;
      if (m && m.id === id) return m;
    }
    return null;
  }

  // updateLiveSelectedPanel updates the Live view's compact selected-message
  // panel (Stage 3C.1; Stage 3C.2 enrichment). It shows the message body,
  // origin replica, timestamp, and a compact confirmation status reused from
  // the existing authenticated message data — plus the message ID kept
  // compact (small, subdued) so it never dominates the interface. When the
  // record is not available client-side, the panel says so honestly instead
  // of guessing. Hidden when no message is selected.
  function updateLiveSelectedPanel() {
    var panel = document.getElementById("live-selected-panel");
    var idEl = document.getElementById("live-selected-id");
    var bodyEl = document.getElementById("live-selected-body");
    var metaEl = document.getElementById("live-selected-meta");
    var noteEl = document.getElementById("live-selected-note");
    if (!panel || !idEl) return;
    if (!selMsgState.messageId) {
      panel.hidden = true;
      idEl.textContent = "";
      if (bodyEl) { bodyEl.textContent = ""; bodyEl.hidden = true; }
      if (metaEl) { metaEl.textContent = ""; metaEl.hidden = true; }
      if (noteEl) { noteEl.textContent = ""; noteEl.hidden = true; }
      propRenderSummary();
      return;
    }
    panel.hidden = false;
    // The message ID stays fully inspectable (word-break handles long IDs)
    // but renders small and subdued — it does not dominate the panel.
    idEl.textContent = selMsgState.messageId;
    idEl.title = selMsgState.messageId;
    var record = msgFindRecord(selMsgState.messageId);
    if (!record) {
      // Honest unavailable state: the ID and recorded history are still
      // tracked; only the message details are not available in this view.
      if (bodyEl) { bodyEl.textContent = ""; bodyEl.hidden = true; }
      if (metaEl) { metaEl.textContent = ""; metaEl.hidden = true; }
      if (noteEl) {
        noteEl.textContent = "Message details unavailable in this view — the message ID and recorded history are still tracked.";
        noteEl.hidden = false;
      }
      propRenderSummary();
      return;
    }
    if (noteEl) { noteEl.textContent = ""; noteEl.hidden = true; }
    if (bodyEl) {
      var body = record.body == null ? "" : String(record.body);
      bodyEl.textContent = body === "" ? "(empty message body)" : body;
      bodyEl.hidden = false;
    }
    if (metaEl) {
      metaEl.textContent = "";
      var origin = document.createElement("span");
      origin.className = "live-selected-origin";
      origin.textContent = "from " + (record.origin || "unknown origin");
      metaEl.appendChild(origin);
      var stamp = document.createElement("span");
      stamp.className = "live-selected-time";
      stamp.textContent = " · " + (record.created_at ? formatTime(record.created_at) : "unknown timestamp");
      metaEl.appendChild(stamp);
      var pill = document.createElement("span");
      var confirmed = isRecentConfirmed(selMsgState.messageId);
      var inList = !!(msgState.lastServerData && msgState.lastServerData.messages &&
        msgState.lastServerData.messages.some(function (m) { return m && m.id === selMsgState.messageId; }));
      pill.className = "msg-pill" + (confirmed ? "" : " msg-pill-pending");
      // Compact confirmation status — what the client actually observed,
      // never a propagation claim.
      pill.textContent = confirmed ? "server-confirmed" :
        (inList ? "in server list" : "seen");
      pill.title = confirmed ?
        "Validated 201 acknowledgment received for this message." :
        (inList ? "Present in the loaded server message list." :
          "Recorded from client-side message state.");
      metaEl.appendChild(pill);
      metaEl.hidden = false;
    }
    propRenderSummary();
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
      // lastActionOutcome is the terminal reason of the MOST RECENT retrieval
      // action ("completed" | "budget" | "request_error" | "network_error" |
      // "cancelled" | "" = no action has run yet). The outcome classifier
      // uses it to distinguish a genuine budget stop from an actual request
      // failure or a cancellation — the three were previously conflated.
      lastActionOutcome: "",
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
  // session snapshot). It returns a Promise resolving to true when an action
  // ran to normal completion, or false when it did not run / was cancelled —
  // the automatic-continuation driver (selMsgAutoRetrieve) chains on this to
  // resume the SAME session without any second retrieval implementation.
  function telHistRetrieve(resume) {
    if (!selMsgState.messageId) return Promise.resolve(false);
    if (selMsgState.retrieving) return Promise.resolve(false); // no overlapping retrieval requests
    if (document.hidden) return Promise.resolve(false);        // never retrieve in a hidden tab
    // Shared request ownership: never start while a live poll owns the slot
    // (and vice versa — see telLoadTelemetry). The AUTOMATIC driver waits
    // for the slot to free BEFORE invoking this function (telWaitForSlotFree
    // handoff), so a skip reached here is the manual Retrieve/Continue path:
    // honest and simple — never queued or retried automatically, and the
    // controls stay enabled so the user can act again once the slot frees.
    if (!acquireTelRequestOwnership("history")) return Promise.resolve(false);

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
      renderLiveRetrieval();
      return Promise.resolve(false);
    }

    selMsgState.retrieving = true;
    var gen = ++selMsgState.retrieveGen;
    session.lastUpdate = Date.now();

    function fetchPage() {
      if (gen !== selMsgState.retrieveGen) {
        session.lastActionOutcome = "cancelled";
        return Promise.resolve(false);
      }
      // Determine which sources still need work THIS round. The source set
      // is the session's FIXED set — never rebuilt from telState.identityOrder
      // again, so membership churn during the session cannot add or remove
      // sources mid-retrieval.
      var pending = [];
      for (var i = 0; i < session.order.length; i++) {
        var src = session.sources[session.order[i]];
        if (src && !src.done) pending.push(session.order[i]);
      }
      if (pending.length === 0) {
        session.lastActionOutcome = "completed";
        return Promise.resolve(false); // every source terminal
      }
      if (session.actionRequests >= SELMSG_RETRIEVE_MAX_REQUESTS ||
        session.actionPages >= SELMSG_RETRIEVE_MAX_PAGES) {
        // Only flagged when there IS genuinely pending work the budget
        // stopped — never when everything already reached a terminal state.
        // This is the PER-ACTION budget (reset on each Retrieve/Continue
        // invocation), so an exhausted action leaves pending work that a
        // later Continue can genuinely resume.
        session.budgetExhausted = true;
        session.lastActionOutcome = "budget";
        return Promise.resolve(false);
      }
      // ELAPSED-TIME budget enforcement (Final Acceptance Corrections,
      // 2026-12-09): the deadline is checked before EVERY page request —
      // not only between retrieval actions — using a monotonic clock, and
      // the automatic run's one-shot timer cancels whatever request is
      // in flight when the budget elapses (see selMsgAutoRetrieve). This
      // is set ONLY by the automatic driver; manual Retrieve/Continue keep
      // their existing per-action semantics and are never time-bounded.
      if (selMsgAutoDeadline > 0 && selMsgNow() >= selMsgAutoDeadline) {
        session.budgetExhausted = true;
        session.lastActionOutcome = "budget";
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
        if (gen !== selMsgState.retrieveGen) {
          session.lastActionOutcome = "cancelled";
          return false;
        }
        if (res.status === 401) return false;
        if (!res.ok) {
          // A REQUEST failure (e.g. HTTP 503) is accounted distinctly from
          // unavailable sources, cancellation, and genuine budget
          // exhaustion: the sources stay PENDING (retriable — the failure
          // says nothing about them), and the outcome classifier reports
          // the failure instead of a budget stop.
          session.lastActionOutcome = "request_error";
          if (session.errors.length < 10) {
            session.errors.push("Retrieval request failed (HTTP " + res.status + ").");
          }
          return false;
        }
        return res.json().then(function (data) {
          if (gen !== selMsgState.retrieveGen) {
            session.lastActionOutcome = "cancelled";
            return false;
          }
          if (!data) {
            session.lastActionOutcome = "request_error";
            return false;
          }
          session.pagesDone++;
          session.actionPages++;
          session.lastUpdate = Date.now();
          selMsgProcessRetrievedPage(data, session);
          // Compact Live progress updates as each bounded page lands (the
          // same session accounting the Telemetry panel reads).
          renderLiveRetrieval();
          return fetchPage();
        });
      }).catch(function (e) {
        if (gen !== selMsgState.retrieveGen) {
          session.lastActionOutcome = "cancelled";
          return false;
        }
        if (e && e.name === "AbortError") {
          // An abort is classified by WHO cancelled: the automatic run's
          // elapsed-time budget (its one-shot timer aborts the in-flight
          // request) is a budget stop; any other abort (selection change,
          // deselection, document hide) is a cancellation.
          if (selMsgAutoTimedOut) {
            // The budget elapsed while this request was in flight. The
            // abort happened BEFORE the per-request deadline check could
            // run, so the stop is accounted HERE: the budget flag is set
            // exactly like the check's stop, and the pending work stays
            // pending for a later Continue.
            session.budgetExhausted = true;
            session.lastActionOutcome = "budget";
          } else {
            session.lastActionOutcome = "cancelled";
          }
          return false;
        }
        session.lastActionOutcome = "network_error";
        if (session.errors.length < 10) {
          session.errors.push("Retrieval network error: " + ((e && e.message) || "unknown"));
        }
        return false;
      });
    }

    // Every path — completion, cancellation, error, and the empty-source
    // case handled above — releases request ownership exactly once. The
    // returned promise resolves true only when this action ran to normal
    // completion; a cancelled generation resolves false so the automatic
    // continuation driver stops instead of resuming a superseded run.
    return fetchPage().then(function () {
      if (gen !== selMsgState.retrieveGen) return false;
      selMsgState.retrieving = false;
      selMsgState.retrieveAbortCtrl = null;
      session.lastUpdate = Date.now();
      releaseTelRequestOwnership("history");
      telRenderSelectedMessage();
      telRenderEvents();
      renderLiveRetrieval();
      // The session's state changed materially (retrieval finished), and the
      // compact propagation summary discloses exactly that state — re-render
      // it so the Live disclosure never lags behind the session accounting.
      propRenderSummary();
      return true;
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
        // PRESENTATION ONLY: the panel's category filter skips rendering a
        // row; it never removes it from selMsgState.history, from a
        // retrieval cursor, or from the completeness conclusion.
        if (!telCategoryEnabled(selMsgState.categories, ev)) continue;
        var tr = document.createElement("tr");
        function selCell(text, cls) {
          var td = document.createElement("td");
          td.textContent = text;
          if (cls) td.className = cls;
          tr.appendChild(td);
          return td;
        }
        selCell(formatTime(ev.timestamp), "tel-time");
        var selReplicaId = String(rows[i].identity || "");
        var selReplicaRes = resolveIdentity(selReplicaId);
        var selReplicaTd = selCell(telTruncate(
          (selReplicaRes.status === "exact" || selReplicaRes.status === "dns_alias")
            ? selReplicaRes.canonical : selReplicaId, 20), "tel-replica");
        if (selReplicaRes.status === "unresolved") {
          selReplicaTd.textContent = telTruncate(selReplicaId, 20) + " (unresolved)";
          selReplicaTd.title = "Neither a current membership identity nor an explicitly established " +
            "alias matches this source. It is shown exactly as recorded and is never matched by a " +
            "shared prefix or suffix.";
        } else if (selReplicaRes.status === "ambiguous") {
          selReplicaTd.textContent = telTruncate(selReplicaId, 20) + " (ambiguous)";
          selReplicaTd.title = "This source identity is an established alias of more than one " +
            "membership identity (" + selReplicaRes.candidates.join(", ") + "). The ambiguity is " +
            "reported, never resolved by guessing.";
        }
        selCell(String(ev.kind == null ? "unknown" : ev.kind), "tel-kind");
        selCell(String(ev.outcome == null ? "unknown" : ev.outcome), "tel-outcome");
        var authState = telClassifyAuthority(ev, telState.data && telState.data.authority);
        var authTd = selCell(TEL_AUTH_LABELS[authState], "tel-authority " + TEL_AUTH_CLASSES[authState]);
        authTd.title = TEL_AUTH_TITLES[authState];
        var selPeer = ev.peer ? cvFormatPeer(ev.peer) : null;
        var selDetailTd = selCell(telDetail(ev, selPeer), "tel-detail");
        if (selPeer && selPeer.title) selDetailTd.title = selPeer.title;
        historyEl.appendChild(tr);
        shown++;
      }
    }
    if (emptyEl) {
      var selTotal = selMsgState.history.length;
      var selRendered = historyEl ? historyEl.childNodes.length : 0;
      if (selTotal === 0) {
        emptyEl.hidden = false;
        emptyEl.textContent = "No events collected for this message yet. This does NOT mean the message was never propagated — events may still be in server-side retained history. Use Retrieve history to search.";
      } else if (selRendered === 0) {
        emptyEl.hidden = false;
        emptyEl.textContent = "No events match " +
          telFilterDescription("", selMsgState.categories) + ". " + selTotal +
          " event(s) are still tracked for this message — filtering changes only what is displayed.";
      } else {
        emptyEl.hidden = true;
        emptyEl.textContent = "";
      }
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
      if (!telCategoriesAll(selMsgState.categories)) {
        parts.push("display filtered by category (tracked history and retrieval unaffected)");
      }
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

  // --- Automatic propagation-history retrieval (Live "View propagation") -----
  //
  // Clicking "View propagation" on a Messages row must select the message,
  // open the Live view, and retrieve its available RETAINED propagation
  // history automatically — no manual Telemetry visit and no manual Continue
  // click. This layer adds NO second retrieval implementation, NO new
  // endpoint, and NO polling loop: it drives the SINGLE existing
  // telHistRetrieve session machinery (sessions, cursors, membership
  // accounting, the shared request-ownership slot, and generation/abort
  // cancellation) with an explicit bounded auto-continuation, then renders
  // compact progress + an honest outcome in Live and prepares replay.

  // selMsgAutoActive guards against overlapping automatic runs: a second
  // View-propagation / Retry / Continue while one is driving is ignored
  // (the active run keeps working). Reset on finish, stop, or retrieval
  // cancellation (selection change / deselect / document hide).
  var selMsgAutoActive = false;

  // selMsgAutoGen is the per-RUN identity of the automatic driver
  // (Final Acceptance Corrections, 2026-12-09). Every run captures its
  // generation at start; every continuation point (action resolution, slot
  // handoff wake) verifies it is STILL the current run. Cancellation bumps
  // the generation, so an obsolete continuation of a cancelled run — even
  // for the SAME message restarted afterwards — can never stop or advance
  // the newer run.
  var selMsgAutoGen = 0;

  // selMsgAutoDeadline is the monotonic elapsed-time deadline of the CURRENT
  // automatic run (0 when no run is active). fetchPage checks it before
  // EVERY page request (not only between actions), and the run's one-shot
  // timer aborts whatever request is in flight when it elapses — the budget
  // bounds in-flight work through the EXISTING cancellation mechanism
  // (retrieveAbortCtrl), never a second implementation.
  var selMsgAutoDeadline = 0;
  var selMsgAutoTimer = null;
  var selMsgAutoTimedOut = false;

  // selMsgAutoStopReason preserves the ACTUAL run termination reason
  // independently of whether a retrieval session exists (Boundary Condition 1
  // correction). When the automatic budget expires or the run is cancelled
  // before the first retrieval session is created, the outcome classifier
  // reads this reason instead of falling through to the default "not_retrieved"
  // state. Reset at the start of every run; consumed by selMsgRetrievalOutcome.
  var selMsgAutoStopReason = "";

  // selMsgAutoSlotWaitCancel is the cancel function of the current run's
  // slot-wait registration (Boundary Condition 2 correction). Cancellation
  // and stop call it to REMOVE the obsolete waiter IMMEDIATELY instead of
  // letting it accumulate until its timeout fires — preventing a stale
  // continuation from mutating a newer run's shared state.
  var selMsgAutoSlotWaitCancel = null;

  // selMsgAutoWaiting is true while the automatic run is waiting for a live
  // telemetry poll to release the shared request slot (event-driven handoff
  // via telWaitForSlotFree — never a polling loop, never overlapping
  // requests). The waiting state renders honest feedback in Live; the run
  // stays cancellable through the existing cancellation paths (selection
  // change / deselect / document hide) and its wake-up is generation-guarded.
  var selMsgAutoWaiting = false;

  // selMsgNow is the MONOTONIC elapsed-time source for the automatic budget
  // (performance.now never runs backwards; the Date.now fallback keeps the
  // monotonic property in environments without performance).
  function selMsgNow() {
    return (typeof performance !== "undefined" && typeof performance.now === "function")
      ? performance.now() : Date.now();
  }

  // selMsgCountUncoveredSources counts the session's sources that could not
  // be observed at all (unavailable or missing) — the "unavailable sources"
  // outcome is distinguished from ordinary partial history.
  function selMsgCountUncoveredSources(session) {
    var n = 0;
    if (!session) return 0;
    for (var i = 0; i < session.order.length; i++) {
      var src = session.sources[session.order[i]];
      if (src && (src.status === "unavailable" || src.status === "missing")) n++;
    }
    return n;
  }

  // selMsgRetrievalOutcome classifies the CURRENT retrieval state into ONE
  // honest outcome for the Live disclosure. Every condition is distinguished
  // and never conflated (Final Acceptance Corrections, 2026-12-09):
  //   "complete"         — retained history retrieved from every observed source
  //   "partial"          — partial history (early stops / gaps / membership gaps)
  //   "budget_exhausted" — GENUINE budget stop with work still pending
  //   "request_failed"   — an actual request failure (HTTP/network error);
  //                        the sources stay pending and retriable
  //   "cancelled"        — the run was cancelled (selection change / hide)
  //   "unavailable"      — one or more sources could not be observed
  //   "empty"            — no retained events match (NEVER "never propagated")
  // plus the transitional "waiting", "retrieving", "not_retrieved", and
  // "none" states. An empty matching-event history NEVER conceals unavailable
  // sources or incomplete membership. It reads the SAME session accounting
  // the Telemetry panel uses.
  function selMsgRetrievalOutcome() {
    var session = selMsgState.retrieveSession;
    if (!selMsgState.messageId) {
      return { state: "none", text: "", canContinue: false, detail: "" };
    }
    if (selMsgAutoWaiting) {
      return {
        state: "waiting",
        text: "Waiting for the in-flight live telemetry request to release the shared request slot — automatic retrieval starts when it frees (bounded by the same budget).",
        canContinue: false, detail: ""
      };
    }
    if (selMsgState.retrieving) {
      return {
        state: "retrieving",
        text: "Retrieving retained history… page " + (session ? session.actionPages : 0) +
          "/" + SELMSG_RETRIEVE_MAX_PAGES + " (automatic, bounded)",
        canContinue: false, detail: ""
      };
    }
    // No session yet (or a session with no source set at all): check whether
    // the automatic run stopped with a preserved reason BEFORE defaulting to
    // "not_retrieved" (Boundary Condition 1 correction). When the budget
    // expired or the run was cancelled before a session was created, the
    // actual termination reason is reported honestly — never silently
    // collapsed into the generic not-retrieved state.
    if (!session || session.order.length === 0) {
      if (selMsgAutoStopReason === "budget") {
        return {
          state: "budget_exhausted",
          text: "Retrieval budget reached before any retrieval session was created — retained history has not been retrieved. Retry restarts the automatic run within a fresh budget.",
          canContinue: false, detail: ""
        };
      }
      if (selMsgAutoStopReason === "cancelled") {
        return {
          state: "cancelled",
          text: "Retrieval was cancelled before a session was created — retained history has not been retrieved. Retry restarts the automatic run.",
          canContinue: false, detail: ""
        };
      }
      return {
        state: "not_retrieved",
        text: session
          ? "No retrievable sources were observed for this message when the retrieval session was created — retained history has not been retrieved."
          : "Server-side retained history has not been retrieved yet. Any events shown are only what live collection observed — not complete history.",
        canContinue: false, detail: ""
      };
    }
    // Pending work remains: distinguish WHY the run stopped.
    if (selMsgSessionHasPending(session)) {
      if (session.lastActionOutcome === "request_error" || session.lastActionOutcome === "network_error") {
        return {
          state: "request_failed",
          text: "Retrieval request failed — the remaining sources were NOT retrieved (this says nothing about their availability). Continue resumes this same session from where it stopped.",
          canContinue: true, detail: detailOf(session)
        };
      }
      if (session.lastActionOutcome === "cancelled") {
        return {
          state: "cancelled",
          text: "Retrieval was cancelled before it finished — more retained history may exist. Continue resumes this same session from where it stopped.",
          canContinue: true, detail: detailOf(session)
        };
      }
      return {
        state: "budget_exhausted",
        text: "Retrieval budget reached — more retained history may exist. Continue resumes this same session from where it stopped.",
        canContinue: true, detail: ""
      };
    }
    // Retrieval finished: every source reached a terminal state. Unavailable
    // sources and incomplete membership are classified FIRST — an empty
    // matching-event history must never conceal them.
    var uncovered = selMsgCountUncoveredSources(session);
    var gaps = selMsgSessionMembershipGaps(session);
    var detail = detailOf(session);
    if (uncovered > 0) {
      return {
        state: "unavailable",
        text: (selMsgState.history.length === 0
          ? "No retained events were retrieved — " + uncovered + " source(s) were unavailable or missing, so the retained history may not be fully covered. "
          : "Retrieved partial history — " + uncovered + " source(s) were unavailable or missing, so some retained events may not be covered. ") +
          "This does NOT mean the message was never propagated.",
        canContinue: false, detail: detail
      };
    }
    if (gaps.length > 0) {
      return {
        state: "partial",
        text: (selMsgState.history.length === 0
          ? "No retained events were retrieved, but membership coverage was incomplete, so this is not a complete history. "
          : "Retrieved partial history — membership coverage was incomplete. ") +
          "This does NOT mean the message was never propagated.",
        canContinue: false, detail: detail
      };
    }
    // Boundary Condition 3 correction: check retrieval COMPLETENESS before
    // concluding an empty outcome. A source with a terminal status of "gap",
    // "stream_restarted", "disabled", or "incomplete" means the retained
    // history is NOT fully covered — even when zero matching events were
    // retrieved. The explicit disclosure of these incomplete source outcomes
    // is preserved instead of silently collapsing into "empty".
    var issueList = selMsgSessionIssueSummary(session);
    if (issueList.length > 0) {
      return {
        state: "partial",
        text: (selMsgState.history.length === 0
          ? "No retained events were retrieved, but some sources reported incomplete outcomes (" + issueList.join("; ") + "), so this is not a complete history. "
          : "Retrieved partial history — some sources reported incomplete outcomes. ") +
          "This does NOT mean the message was never propagated.",
        canContinue: false, detail: detail
      };
    }
    if (selMsgState.history.length === 0) {
      return {
        state: "empty",
        text: "No retained events match this message. This does NOT mean the message was never propagated — it may simply have no retained history on the observable sources.",
        canContinue: false, detail: ""
      };
    }
    if (selMsgSessionComplete(session)) {
      return {
        state: "complete",
        text: "Retrieved the retained history for this message from every observed source.",
        canContinue: false, detail: ""
      };
    }
    return {
      state: "partial",
      text: "Retrieved partial history — some sources stopped early, reported gaps, or membership coverage was incomplete.",
      canContinue: false, detail: detail
    };
  }

  // detailOf renders the session's bounded issue + membership detail for the
  // outcome disclosure's tooltip (the compact status line never grows past
  // one sentence).
  function detailOf(session) {
    if (!session) return "";
    return selMsgSessionIssueSummary(session).concat(selMsgSessionMembershipGaps(session)).join(" ");
  }

  // renderLiveRetrieval renders the compact Live retrieval progress + outcome
  // and the contextual Retry / Continue controls. It reads the shared session
  // state (the same accounting as the Telemetry panel) — it never keeps its
  // own copy. Hidden entirely when no message is selected.
  function renderLiveRetrieval() {
    var box = document.getElementById("live-retrieval");
    var statusEl = document.getElementById("live-retrieval-status");
    var retrieveBtn = document.getElementById("live-retrieve");
    var continueBtn = document.getElementById("live-continue");
    if (!box || !statusEl) return;
    if (!selMsgState.messageId) {
      box.hidden = true;
      return;
    }
    box.hidden = false;
    var o = selMsgRetrievalOutcome();
    statusEl.textContent = o.text;
    statusEl.className = "live-retrieval-status live-retrieval-" + o.state;
    statusEl.title = o.detail || o.text;
    // While retrieving OR waiting for the shared slot, no action control is
    // meaningful (the progress line carries the state); the run stays
    // cancellable through the existing cancellation paths.
    var busy = selMsgState.retrieving || selMsgAutoWaiting;
    var canContinue = o.canContinue && !busy;
    if (continueBtn) {
      // Continue resumes the SAME session; offered only while pending work
      // remains and no retrieval or slot wait is in flight.
      continueBtn.hidden = !canContinue;
      continueBtn.disabled = busy;
    }
    if (retrieveBtn) {
      // A fresh Retrieve/Retry is offered only when Continue is not the
      // pending action. It is hidden while busy (the progress line carries
      // that state) to stay compact.
      retrieveBtn.hidden = canContinue || busy;
      retrieveBtn.disabled = busy;
      retrieveBtn.textContent = o.state === "not_retrieved" ? "Retrieve history" : "Retry";
    }
  }

  // selMsgAutoFinish is the single terminal handler for an automatic run: it
  // renders the Live outcome, keeps the Telemetry panel and propagation
  // summary in sync, and — whenever there IS usable (non-empty) history,
  // including a run that stopped PARTIALLY — makes it available in the
  // prepared replay:
  //   - outside replay mode: enter replay (propSetMode builds a fresh
  //     bounded snapshot from the current history);
  //   - already in replay but NOT actively playing (paused at the start/end
  //     or a stale/empty snapshot): REFRESH the snapshot in place so an
  //     explicit View-propagation / Retry action makes the newly retrieved
  //     history available (speed and presentation preferences persist);
  //   - actively playing: NEVER mutate the running snapshot — the bounded-
  //     snapshot semantics stay intact and the next replay picks up the
  //     newer history.
  // An empty result stays in the honest empty state (no replay from nothing).
  function selMsgAutoFinish() {
    renderLiveRetrieval();
    telRenderSelectedMessage();
    propRenderSummary();
    if (selMsgState.history.length === 0 || !propState.active) return;
    if (propState.mode !== "replay") {
      propSetMode("replay");
    } else if (!propState.playing) {
      propRefreshReplaySnapshot();
    }
  }

  // selMsgAutoRetrieve drives bounded AUTOMATIC continuation of the selected
  // message's historical retrieval by chaining the SINGLE telHistRetrieve
  // action. fresh=true discards any session and starts over (Retry); otherwise
  // an existing session is RESUMED and a usable (terminal) session is reused
  // without redundant requests. The run is bounded by an explicit action
  // (request) budget and an elapsed-time budget that is enforced BEFORE EVERY
  // page request (with in-flight cancellation), COORDINATES with the shared
  // request slot by waiting for a live poll to release it (event-driven,
  // bounded by the same budget — never a polling loop, never overlapping
  // requests), stops the moment the selection changes or retrieval is
  // cancelled, and never spins: a skipped, cancelled, or request-failed
  // action ends the run with an honest outcome.
  function selMsgAutoRetrieve(fresh) {
    if (!selMsgState.messageId) return;
    if (selMsgAutoActive) return; // an automatic run is already driving
    var session = selMsgState.retrieveSession;
    // Avoid unnecessary retrieval: a session that already reached a terminal
    // state for every source has nothing to continue — prepare replay from
    // what was already retrieved instead of issuing redundant requests.
    if (!fresh && session && session.order.length > 0 &&
        !selMsgState.retrieving && !selMsgSessionHasPending(session)) {
      selMsgAutoFinish();
      return;
    }
    if (fresh) selMsgState.retrieveSession = null; // Retry/Retrieve starts fresh
    selMsgAutoActive = true;
    var runGen = ++selMsgAutoGen; // per-run identity (obsolete runs bail out)
    var actions = 0;
    var deadline = selMsgNow() + selMsgAutoBudgetMs();
    var msgId = selMsgState.messageId;
    selMsgAutoDeadline = deadline;
    selMsgAutoTimedOut = false;
    selMsgAutoWaiting = false;
    // BC1 correction: reset the preserved stop reason for this new run.
    selMsgAutoStopReason = "";
    // BC2 correction: clear any leftover slot-wait cancel from a prior run.
    selMsgAutoSlotWaitCancel = null;
    // One-shot elapsed-time bound: when the budget elapses, cancel whatever
    // request is in flight through the EXISTING cancellation mechanism
    // (retrieveAbortCtrl) — a single timer, never a polling loop. The run
    // generation check makes the timer inert once this run is superseded.
    selMsgAutoClearTimer();
    selMsgAutoTimer = setTimeout(function () {
      if (runGen !== selMsgAutoGen || !selMsgAutoActive) return;
      selMsgAutoTimedOut = true;
      if (selMsgState.retrieveAbortCtrl) {
        try { selMsgState.retrieveAbortCtrl.abort(); } catch (e) { /* no-op */ }
      }
    }, Math.max(0, deadline - selMsgNow()));
    renderLiveRetrieval();

    // runCurrent: this continuation point still belongs to THIS run — the
    // selection is unchanged, the run is active, and no newer/cancelled run
    // has superseded it. An obsolete continuation never stops or advances a
    // newer run (including a restart of the SAME message after cancellation).
    function runCurrent() {
      return selMsgState.messageId === msgId && selMsgAutoActive && runGen === selMsgAutoGen;
    }

    function step() {
      if (!runCurrent()) return;
      var s = selMsgState.retrieveSession;
      // Finished when a session exists and no source has pending work.
      if (s && !selMsgSessionHasPending(s)) return selMsgAutoStop();
      // Explicit outer bounds on ONE automatic run. BC1 correction: preserve
      // the budget reason INDEPENDENTLY of session existence so the outcome
      // classifier can report it even when no session was created yet.
      if (actions >= selMsgAutoMaxActions()) { selMsgAutoStopReason = "budget"; return selMsgAutoStop(); }
      if (selMsgNow() >= deadline) { selMsgAutoStopReason = "budget"; return selMsgAutoStop(); }
      // Shared request-ownership coordination: a live telemetry poll owns
      // the slot — WAIT for it to release (event-driven handoff, bounded by
      // the SAME remaining budget). No second polling loop, no overlapping
      // requests. The waiting state renders honest feedback in Live, and the
      // wake-up is generation-guarded: a cancelled run never proceeds.
      if (telActiveRequest !== null && telActiveRequest !== "history") {
        var remaining = deadline - selMsgNow();
        if (remaining <= 0) { selMsgAutoStopReason = "budget"; return selMsgAutoStop(); }
        selMsgAutoWaiting = true;
        renderLiveRetrieval();
        var slotWait = telWaitForSlotFree(remaining);
        // BC2 correction: store the cancel function so cancellation and stop
        // can REMOVE this waiter immediately instead of letting it accumulate.
        selMsgAutoSlotWaitCancel = slotWait.cancel;
        return slotWait.promise.then(function (free) {
          // BC2 correction: check run identity BEFORE mutating shared state.
          // An obsolete waiter's timeout must NEVER alter a newer run's state.
          if (!runCurrent()) return;
          selMsgAutoWaiting = false;
          selMsgAutoSlotWaitCancel = null;
          if (!free) { selMsgAutoStopReason = "budget"; return selMsgAutoStop(); } // the wait outlived the budget
          return step();
        });
      }
      actions++;
      var resume = !!s; // resume the existing session, or start fresh
      var p = telHistRetrieve(resume);
      renderLiveRetrieval(); // retrieving is set synchronously for a started action
      return p.then(function (ran) {
        if (!runCurrent()) return;
        var s2 = selMsgState.retrieveSession;
        // An ACTUAL request failure ends the automatic run honestly — the
        // driver never hammers a failing endpoint within one click (the
        // user gets a meaningful Retry/Continue instead).
        if (s2 && (s2.lastActionOutcome === "request_error" || s2.lastActionOutcome === "network_error")) {
          return selMsgAutoStop();
        }
        if (!ran) return selMsgAutoStop(); // skipped / cancelled / empty
        return step();
      });
    }
    step();
  }

  function selMsgAutoClearTimer() {
    if (selMsgAutoTimer !== null) {
      clearTimeout(selMsgAutoTimer);
      selMsgAutoTimer = null;
    }
  }

  function selMsgAutoStop() {
    selMsgAutoActive = false;
    selMsgAutoWaiting = false;
    selMsgAutoDeadline = 0;
    // The timeout flag is run-scoped: clearing it here (like the
    // cancellation path) keeps a later MANUAL Retrieve/Continue action's
    // aborts classified by their actual cause, never by a stale budget stop.
    selMsgAutoTimedOut = false;
    selMsgAutoClearTimer();
    // BC2 correction: cancel any pending slot waiter IMMEDIATELY so it never
    // accumulates until its timeout or mutates a newer run's shared state.
    if (selMsgAutoSlotWaitCancel) { selMsgAutoSlotWaitCancel(); selMsgAutoSlotWaitCancel = null; }
    selMsgAutoFinish();
  }

  // selMsgViewPropagation is the Messages-row entry point: select the message
  // (idempotent — preserves an existing usable session), navigate to Live,
  // and automatically retrieve its retained propagation history.
  function selMsgViewPropagation(messageId) {
    var id = String(messageId || "").trim();
    if (!id) return;
    selMsgSelect(id);
    switchTab("live");
    selMsgAutoRetrieve(false);
    renderLiveRetrieval();
  }

  // --- Propagation playback (Milestone 6B Stage 3C) --------------------------
  //
  // An event-driven animation layer that presents the ACTUAL recorded
  // propagation history of ONE selected message across the existing topology.
  // Every animated element traces to one retained telemetry event from the
  // selected-message history (selMsgState.history) — nothing is fabricated,
  // inferred, or paired: an attempt never implies a delivery, an
  // acknowledgment or duplicate never implies a new insertion, and
  // independent send/receive events are never presented as a correlated
  // exchange.
  //
  // PRODUCER SEMANTICS (inspected before implementing, internal/telemetry,
  // internal/gossip, internal/peertls, internal/server):
  //   - message_local/stored is recorded ONLY after the local replica's
  //     public API successfully stored the message — it highlights the
  //     recording replica as the origin.
  //   - gossip_delivery events are recorded BY THE SENDING replica:
  //     "attempted" marks the real send boundary (after lifecycle admission,
  //     immediately before the transport call; a locally blocked request
  //     records nothing), "acknowledged" a successful validated remote
  //     acknowledgment, "failed" a failed delivery with the engine's bounded
  //     reason code. Peer is the intended authenticated destination.
  //   - gossip_inbound events are recorded BY THE RECEIVING replica:
  //     "inserted" only after storage confirms a new row, "duplicate" when
  //     the record was already present (never a new insertion), "conflict"
  //     (same ID, conflicting content) and "expired" (retention rejected).
  //     Peer is the AUTHENTICATED IMMEDIATE SENDER from the mTLS client
  //     certificate — never the message's origin field.
  //   - Events of other kinds that match the selected message (anti-entropy,
  //     bootstrap, lifecycle, initial sync) are presented as RECORDED
  //     OBSERVATIONS in the current-event description; no propagation path
  //     is drawn for them (per-replica convergence and lifecycle animations
  //     are later-stage scope, deliberately not implemented here).
  //
  // IDENTITY AND AUTHORITY: endpoints are resolved ONLY through the
  // established visualization identity resolver (resolveIdentity) and the
  // rendered-node coordinate interface (GossipGridTopology.positionOf). An
  // animated transfer requires BOTH endpoints to be valid rendered members;
  // ambiguous, unresolved, or departed identities never produce a path or an
  // invented node — the event stays visible in its description and in the
  // selected-message history. Every presented event carries its authority
  // classification (current / historical / unknown / lifecycle-disabled) via
  // the existing telClassifyAuthority rules; unknown-authority events are
  // recorded observations, never verified current-epoch activity. Playback
  // never implies current storage presence or current replica readiness.
  //
  // TIMING HONESTY: live-follow is observation-driven playback, not a
  // real-time packet trace — observations arrive through the EXISTING
  // bounded polling (the cluster view polls every 15s and piggybacks the
  // telemetry refresh), so presentation lags reality by up to the polling
  // interval plus collection delay. Presentation order is a deterministic
  // bounded merge of per-stream sequence-ordered groups (propOrderMerge):
  // ascending sequence WITHIN each stream is always preserved (even under a
  // recorder clock regression), and chronological timestamps — parsed
  // numerically, so variable RFC3339 fractional precision compares
  // correctly — choose among eligible events from INDEPENDENT streams, with
  // stable tie-breakers (source identity, then sequence, then stream key).
  // Cross-replica timestamps inform order only and establish no causality
  // or latency. Follow mode cannot retroactively reorder observations it
  // already presented: a late or below-watermark sequence that arrives
  // afterwards is presented honestly — its description states the late
  // arrival — never silently dropped and never silently reordered. Playback
  // speed changes presentation only — never collection, recording, or
  // observed timestamps.
  //
  // RESOURCE BOUNDS (all explicit): replay snapshot PROP_MAX_SNAPSHOT,
  // follow queue PROP_MAX_QUEUE, rendered marks PROP_MAX_MARKS, dedup keys
  // PROP_MAX_DEDUP. Events skipped by a bound are counted and reported,
  // never silently dropped. Obsolete animations and timers are cancelled on
  // selection change, deselection, document hide, and when the topology
  // leaves the viewport; marks are re-resolved against the CURRENT topology
  // on every render, so membership changes, stream restarts, and authority
  // changes never animate against obsolete coordinates or identities.
  //
  // REDUCED MOTION: prefers-reduced-motion: reduce presents the same
  // observations with the same descriptions and final-state marks, but never
  // a moving dot — a meaningful non-motion presentation.

  var PROP_MAX_SNAPSHOT = 200;  // bounded replay snapshot (most-recent window)
  var PROP_MAX_QUEUE = 50;      // bounded follow presentation queue
  var PROP_MAX_MARKS = 24;      // bounded accumulated rendered marks
  var PROP_MAX_DEDUP = 256;     // bounded presented-key dedup state
  // Stage 3C.2 pacing: the defaults were tuned so a TYPICAL five-replica
  // propagation in the default Propagation presentation (stored + the
  // confirmed insertions; routine attempts/acks/duplicates are summarized,
  // not stepped) reads within several seconds — about 1.3s per stepped
  // event at 1× (dot animation + dwell), so five steps take roughly six
  // seconds. Speed remains user-adjustable (0.25× study … 4×); the pacing
  // changes presentation only, never collection, recording, or observed
  // timestamps. The behavioral suite uses the documented propStepMs /
  // propAnimMs seams instead of these defaults.
  var PROP_BASE_STEP_MS = 700;  // default dwell per presented event
  var PROP_BASE_ANIM_MS = 600;  // default moving-dot animation duration

  // Stage 3C.2 presentation modes. "propagation" (the DEFAULT) steps only
  // the recorded propagation story — origin storage, confirmed new
  // insertions, sender-observed failures, and the other non-routine
  // recorded outcomes (conflict, expired) plus non-animated observations.
  // ROUTINE representations (outbound attempts, validated acknowledgments,
  // duplicate receptions) are SUMMARIZED, never individually stepped: they
  // stay in the underlying history and in the numerical summary, they just
  // do not consume animation steps. "detailed" preserves the Stage 3C
  // behavior — EVERY recorded event with a representation is stepped
  // individually. Both presentation modes present the SAME actual recorded
  // telemetry; nothing is fabricated and no causal relationship is inferred.
  var PROP_ROUTINE_REPS = { attempt: true, acknowledged: true, duplicate: true };

  // Animation colors — a DISTINCT vocabulary from the lifecycle/observation
  // palette (CV_COLORS) and from the dashed slate observation edges. Every
  // color is paired with a text label and a distinct shape/dash pattern in
  // the legend (accessibility: color is never the only distinction).
  var PROP_COLORS = {
    stored: "#0891b2",       // cyan — origin stored
    attempt: "#2563eb",      // blue — outbound delivery attempt
    acknowledged: "#0d9488", // teal — validated acknowledgment
    failed: "#dc2626",       // red — failed delivery attempt
    inserted: "#4f46e5",     // indigo — confirmed insertion
    duplicate: "#64748b",    // slate — already present (hollow, labeled)
    conflict: "#9a3412",     // dark orange — conflict rejection
    expired: "#57534e",      // stone — retention expiration
    observation: "#94a3b8"   // gray — recorded observation (no path)
  };
  var PROP_DASHES = {
    attempt: "6 4", acknowledged: "", failed: "2 4", inserted: "",
    duplicate: "5 4", conflict: "6 3", expired: "3 5"
  };
  var PROP_LABELS = {
    attempt: "attempt", acknowledged: "✓ ack", failed: "✕ failed",
    inserted: "inserted", duplicate: "duplicate", conflict: "conflict",
    expired: "expired", stored: "stored"
  };
  // Representations that draw a ring on a node (receiver or origin).
  var PROP_RING_REPS = { stored: true, inserted: true, duplicate: true };
  // Marks that share an undirected replica pair fan out into quadratic arcs:
  // each mark's control point is offset perpendicular to the node axis by a
  // slot in presentation order. Several recorded events on one edge — e.g.
  // an outbound attempt, its acknowledged receipt, and the receiver's
  // insertion — then stay individually legible instead of collapsing onto a
  // single line with stacked labels. Endpoints remain on the node centers,
  // so direction and ring anchoring are never approximated by the fan.
  var PROP_BOW_PX = 24;
  // Per-slot stagger of a bowed mark's LABEL position along its arc (in
  // curve parameter t): same-edge labels separate along the path as well
  // as across lanes, which is what keeps wide labels (attempt/inserted,
  // ack/duplicate) from overlapping in dense fixtures.
  var PROP_LABEL_T_STEP = 0.15;
  // The complete set of animated representations (everything else is a
  // recorded observation with no mark).
  var PROP_REPS = {
    stored: true, attempt: true, acknowledged: true, failed: true,
    inserted: true, duplicate: true, conflict: true, expired: true
  };

  var propState = {
    active: false,        // the panel is prepared (a message is selected)
    mode: "follow",       // "follow" | "replay" (what drives presentation)
    // Stage 3C.2 presentation mode: "propagation" (default — routine
    // attempts/acks/duplicates are summarized, not stepped) | "detailed"
    // (every recorded event is stepped individually). A user preference
    // like speed: it persists across selection changes.
    presentation: "propagation",
    playing: false,
    speed: 1,
    snapshot: [],         // bounded replay snapshot: ordered [{identity, ev, key}]
    snapshotSkipped: 0,   // tracked events outside the bounded snapshot
    cursor: 0,            // next snapshot index to present (replay)
    queue: [],            // bounded follow queue: pending [{identity, ev, key}]
    queueSkipped: 0,      // events dropped by the bounded follow queue
    marks: [],            // bounded rendered-mark records (re-resolved per render)
    marksEvicted: 0,      // marks evicted under the rendered-marks bound
    presentedKeys: [],    // bounded FIFO of presented "stream:seq" keys (dedup)
    presentedCount: 0,
    // Stage 3C.2: routine events consumed WITHOUT an individual animation
    // step in the default Propagation presentation. Explicitly accounted —
    // never silently dropped; the propagation summary carries the breakdown.
    summarizedCount: 0,
    currentText: "",      // the current event description
    currentEntry: null,   // the last presented entry (description re-derivation seam)
    timer: null,          // dwell timer handle
    raf: null,            // requestAnimationFrame handle (moving dot)
    pauseReason: "",
    reducedMotion: false,
    gen: 0                // generation token: cancelled work bails out
  };

  // Documented test seams (the same GossipGridTestHooks pattern as
  // msgRecentConfirmedTTL): the behavioral suite shortens the dwell and dot
  // animation for deterministic timing instead of fragile wall-clock sleeps.
  // They affect ONLY presentation pacing — never collection, recording, or
  // observed timestamps.
  function propStepMs() {
    var hooks = window.GossipGridTestHooks;
    if (hooks && typeof hooks.propStepMs === "number" && hooks.propStepMs > 0) return hooks.propStepMs;
    return PROP_BASE_STEP_MS;
  }
  function propAnimMs() {
    var hooks = window.GossipGridTestHooks;
    if (hooks && typeof hooks.propAnimMs === "number" && hooks.propAnimMs > 0) return hooks.propAnimMs;
    return PROP_BASE_ANIM_MS;
  }
  function propDwellMs() {
    return Math.max(1, propStepMs() / (propState.speed > 0 ? propState.speed : 1));
  }
  function propAnimDurMs() {
    return Math.max(1, propAnimMs() / (propState.speed > 0 ? propState.speed : 1));
  }

  // propRepresent maps one recorded event to its animation representation.
  // Only the documented kind/outcome combinations the assignment enumerates
  // are animated; anything else is a recorded observation (null).
  function propRepresent(ev) {
    var kind = String((ev && ev.kind) == null ? "" : ev.kind);
    var outcome = String((ev && ev.outcome) == null ? "" : ev.outcome);
    if (kind === "message_local" && outcome === "stored") return "stored";
    if (kind === "gossip_delivery") {
      if (outcome === "attempted") return "attempt";
      if (outcome === "acknowledged") return "acknowledged";
      if (outcome === "failed") return "failed";
    }
    if (kind === "gossip_inbound") {
      if (outcome === "inserted") return "inserted";
      if (outcome === "duplicate") return "duplicate";
      if (outcome === "conflict") return "conflict";
      if (outcome === "expired") return "expired";
    }
    return null;
  }

  // propAnalyze resolves one entry's endpoints against the CURRENT topology
  // at presentation time. Both endpoints of an animated transfer must be
  // valid rendered members; anything else (unresolved, ambiguous, departed,
  // inherited-key lookalikes) yields valid=false and NO path.
  function propAnalyze(entry) {
    var ev = (entry && entry.ev) || {};
    var rep = propRepresent(ev);
    var rec = resolveIdentity(entry.identity);
    var recPos = null;
    if (rec.status === "exact" || rec.status === "dns_alias") {
      recPos = window.GossipGridTopology.positionOf(rec.canonical);
    }
    var peerRaw = String(ev.peer == null ? "" : ev.peer);
    var peer = null;
    var peerPos = null;
    if (peerRaw !== "") {
      peer = resolveIdentity(peerRaw);
      if (peer.status === "exact" || peer.status === "dns_alias") {
        peerPos = window.GossipGridTopology.positionOf(peer.canonical);
      }
    }
    var needs = [];
    var valid = false;
    if (rep === "stored") {
      needs = ["rec"];
      valid = !!recPos;
    } else if (rep === "attempt" || rep === "acknowledged" || rep === "failed" ||
      rep === "inserted" || rep === "duplicate" || rep === "conflict" || rep === "expired") {
      needs = ["rec", "peer"];
      valid = !!(recPos && peerPos);
    }
    return {
      rep: rep, rec: rec, recPos: recPos, peerRaw: peerRaw,
      peer: peer, peerPos: peerPos, needs: needs, valid: valid,
      hasPath: valid && rep !== null && rep !== "stored"
    };
  }

  // propDescribe renders the current-event description: what was recorded,
  // who originated/received/attempted, what it does and does NOT establish,
  // and the authority classification — in words, alongside the color/shape.
  function propDescribe(entry) {
    var ev = entry.ev || {};
    var a = entry.a;
    var when = formatTime(ev.timestamp) || "unknown time";
    var recId = String(entry.identity || "");
    var recText = recId === "" ? "unknown replica" : recId;
    if (a.rec && a.rec.status !== "exact") recText += " (" + a.rec.status + ")";
    var peerText = a.peerRaw === "" ? "" :
      a.peerRaw + ((a.peer && a.peer.status !== "exact") ? " (" + a.peer.status + ")" : "");
    var endpointNote = "";
    if (a.needs.length > 0 && !a.valid) {
      var missing = [];
      if (a.needs.indexOf("rec") >= 0 && !a.recPos) {
        missing.push("the recording replica \"" + (recId || "unknown") + "\"");
      }
      if (a.needs.indexOf("peer") >= 0 && (!a.peer || !a.peerPos)) {
        missing.push("the peer \"" + (a.peerRaw || "unknown") + "\"");
      }
      if (missing.length > 0) {
        endpointNote = " No animation is drawn: " + missing.join(" and ") +
          (missing.length > 1 ? " are" : " is") + " not a rendered replica — the recorded identity " +
          "stays visible in the event history only.";
      }
    }
    var body;
    switch (a.rep) {
      case "stored":
        body = recText + " stored the original message (recorded only after successful storage).";
        break;
      case "attempt":
        body = recText + " → " + (peerText || "?") + ": outbound delivery attempt" +
          (ev.attempt ? " #" + ev.attempt : "") + " — the real send boundary was reached; an " +
          "attempt is NOT a confirmed delivery.";
        break;
      case "acknowledged":
        body = recText + " → " + (peerText || "?") + ": the peer returned a VALIDATED " +
          "acknowledgment — the response echoed the submitted message (ID, body, origin, " +
          "timestamp) under the validated epoch context. An acknowledgment is NOT a new " +
          "insertion on the receiver: the message may already have been present.";
        break;
      case "failed":
        // Producer contract (internal/gossip/gossip.go + peertls.Client.SendMessage):
        // the failed outcome is recorded when the SEND call returns an error —
        // which can happen AFTER the receiver already inserted the message (a
        // lost or invalid response is indistinguishable from non-delivery at the
        // sender). The claim is therefore limited to what the sender observed.
        body = recText + " → " + (peerText || "?") + ": delivery FAILED" +
          (ev.reason ? " (" + ev.reason + ")" : "") + " — a sender-observed failure: the send " +
          "was NOT successfully acknowledged. A transport error can occur AFTER the receiver " +
          "already inserted the message, so the receiver's actual outcome may remain unknown. " +
          "The reason is the engine's bounded classification.";
        break;
      case "inserted":
        body = peerText + " → " + recText + ": the authenticated immediate sender delivered the " +
          "message and " + recText + " confirmed a NEW insertion.";
        break;
      case "duplicate":
        body = peerText + " → " + recText + ": the message was ALREADY PRESENT — duplicate " +
          "reception; no new insertion.";
        break;
      case "conflict":
        body = peerText + " → " + recText + ": the message ID exists with conflicting content — " +
          "a conflict rejection; NOT inserted.";
        break;
      case "expired":
        body = peerText + " → " + recText + ": the message expired under retention — NOT inserted.";
        break;
      default:
        body = recText + ": recorded observation for this message (" +
          String(ev.kind == null ? "unknown" : ev.kind) + "/" +
          String(ev.outcome == null ? "unknown" : ev.outcome) + ") — no propagation path is drawn " +
          "for this event category.";
    }
    if (entry.late) {
      body += " Late arrival: this recorded sequence is BELOW the highest sequence already " +
        "presented for its stream — follow mode presents newly collected observations as " +
        "they arrive and cannot retroactively reorder what was already presented.";
    }
    var auth = telClassifyAuthority(ev, telState.data && telState.data.authority);
    var authNote = {
      "current": " Authority: current.",
      "historical": " Authority: historical — recorded under an earlier context; not verified " +
        "current-epoch activity.",
      "unknown": " Authority: unknown — recorded observation only.",
      "lifecycle-disabled": " Authority: lifecycle protection disabled."
    }[auth] || "";
    return when + " · " + body + endpointNote + authNote;
  }

  // propTimeValue parses one event's RFC3339 timestamp into epoch
  // milliseconds so chronological comparison is NUMERIC, not lexicographic:
  // "12:00:00Z" and "12:00:00.001Z" differ in length, and a string compare
  // would order the fractional form BEFORE the whole-second form (the
  // reproduced presentation-order defect). Fractional seconds of any
  // precision and an optional numeric UTC offset are handled. A missing or
  // unparseable timestamp sorts LAST (+Infinity) — an honest "unknown time"
  // placement that can never masquerade as a known-early event.
  function propTimeValue(ev) {
    var ts = String((ev && ev.timestamp) || "");
    var m = /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:([Zz]|[+-]\d{2}:?\d{2}))?$/.exec(ts);
    if (!m) return Number.POSITIVE_INFINITY;
    var ms = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
    if (!isFinite(ms)) return Number.POSITIVE_INFINITY;
    // Reject rolled-over invalid calendar dates (e.g. 2026-02-30): a
    // timestamp that does not survive its own parse is not a known time.
    var d = new Date(ms);
    if (d.getUTCFullYear() !== +m[1] || d.getUTCMonth() !== +m[2] - 1 ||
      d.getUTCDate() !== +m[3] || d.getUTCHours() !== +m[4] ||
      d.getUTCMinutes() !== +m[5] || d.getUTCSeconds() !== +m[6]) {
      return Number.POSITIVE_INFINITY;
    }
    if (m[7]) ms += Math.round(parseFloat("0." + m[7]) * 1000);
    if (m[8] && m[8] !== "Z" && m[8] !== "z") {
      var sign = m[8].charAt(0) === "-" ? -1 : 1;
      var hh = +m[8].substring(1, 3);
      var mm = +m[8].substring(4).replace(":", "");
      ms -= sign * (hh * 3600000 + mm * 60000);
    }
    return ms;
  }

  // propStreamKey identifies one recording stream: the canonical source
  // identity plus the stream id. Per-stream sequence order is only defined
  // WITHIN one stream; two replicas are independent streams even when their
  // sequence numbers coincide.
  function propStreamKey(entry) {
    var sid = String((entry && entry.ev && entry.ev.stream_id) == null ? "" : entry.ev.stream_id);
    return cvCanonicalKey(entry && entry.identity) + "|" + sid;
  }

  // propOrderCompare is the deterministic TIE-BREAK comparator for the
  // bounded merge: parsed chronological timestamp, then source identity,
  // then sequence, then stream key. It is a lexicographic key over parsed
  // values, so it is transitive — and it is NEVER used alone to order a
  // multi-stream presentation: timestamp-first ordering by itself breaks
  // per-stream sequence order when a recorder clock regresses (the second
  // reproduced defect). propOrderMerge enforces per-stream sequence order
  // first and uses this comparator only to choose among eligible stream
  // heads and to break exact ties.
  function propOrderCompare(x, y) {
    var tx = propTimeValue(x && x.ev);
    var ty = propTimeValue(y && y.ev);
    if (tx < ty) return -1;
    if (tx > ty) return 1;
    var ix = cvCanonicalKey(x && x.identity);
    var iy = cvCanonicalKey(y && y.identity);
    if (ix < iy) return -1;
    if (ix > iy) return 1;
    var sx = (x && x.ev && x.ev.seq) || 0;
    var sy = (y && y.ev && y.ev.seq) || 0;
    if (sx < sy) return -1;
    if (sx > sy) return 1;
    var kx = propStreamKey(x);
    var ky = propStreamKey(y);
    if (kx < ky) return -1;
    if (kx > ky) return 1;
    return 0;
  }

  // propOrderMerge produces the deterministic presentation order for a set
  // of entries: a bounded merge of per-stream sequence-ordered groups. Each
  // stream's entries are ordered by ASCENDING sequence (recorder-clock
  // order within a stream is never reinterpreted); among the eligible stream
  // heads the chronologically earliest timestamp wins, with propOrderCompare
  // as the stable tie-breaker. The result never depends on insertion or
  // arrival order, per-stream sequence order is always preserved, and the
  // merge is a simple linear scan over at most (stream count) heads — no
  // comparator is evaluated out of context, so none can be non-transitive.
  function propOrderMerge(entries) {
    var groups = {};
    var keys = [];
    (entries || []).forEach(function (entry) {
      var k = propStreamKey(entry);
      if (!groups[k]) {
        groups[k] = [];
        keys.push(k);
      }
      groups[k].push(entry);
    });
    var heads = keys.map(function (k) {
      var list = groups[k];
      list.sort(function (a, b) {
        var sa = (a.ev && a.ev.seq) || 0;
        var sb = (b.ev && b.ev.seq) || 0;
        if (sa < sb) return -1;
        if (sa > sb) return 1;
        return propOrderCompare(a, b);
      });
      return { list: list, i: 0 };
    });
    var out = [];
    for (;;) {
      var best = null;
      for (var h = 0; h < heads.length; h++) {
        var hd = heads[h];
        if (hd.i >= hd.list.length) continue;
        if (best === null || propOrderCompare(hd.list[hd.i], best.list[best.i]) < 0) {
          best = hd;
        }
      }
      if (best === null) break;
      out.push(best.list[best.i++]);
    }
    return out;
  }

  // propBuildSnapshot takes a BOUNDED snapshot of the current selected-message
  // history in deterministic presentation order (propOrderMerge: per-stream
  // sequence order preserved, chronological merge across independent streams).
  // The snapshot is the most-recent window in that presentation order
  // (consistent with the bounded-history semantics everywhere else); tracked
  // events older than the cap are explicitly accounted as skipped, never
  // silently dropped. An ACTIVE replay is never modified by later retrieval
  // or collection: the snapshot is fixed at replay start.
  function propBuildSnapshot() {
    var rows = propOrderMerge(selMsgState.history);
    var skipped = 0;
    if (rows.length > PROP_MAX_SNAPSHOT) {
      skipped = rows.length - PROP_MAX_SNAPSHOT;
      rows = rows.slice(rows.length - PROP_MAX_SNAPSHOT);
    }
    propState.snapshot = rows;
    propState.snapshotSkipped = skipped;
    propState.cursor = 0;
  }

  // --- mark rendering ---------------------------------------------------------

  // propMarkGeometry resolves one mark's endpoints against the CURRENT
  // topology at render time. It returns null when any endpoint this
  // representation requires is not a rendered member — a stale or departed
  // identity is reconciled away (the mark is never drawn at an obsolete or
  // invented position).
  function propMarkGeometry(mark) {
    if (!mark.rep || !PROP_REPS[mark.rep]) return null;
    var rec = resolveIdentity(mark.recIdentity);
    var recPos = null;
    if (rec.status === "exact" || rec.status === "dns_alias") {
      recPos = window.GossipGridTopology.positionOf(rec.canonical);
    }
    if (mark.rep === "stored") {
      return recPos ? { x1: recPos.x, y1: recPos.y, x2: recPos.x, y2: recPos.y, hasPath: false } : null;
    }
    var peer = null;
    var peerPos = null;
    if (mark.peerIdentity !== "") {
      peer = resolveIdentity(mark.peerIdentity);
      if (peer.status === "exact" || peer.status === "dns_alias") {
        peerPos = window.GossipGridTopology.positionOf(peer.canonical);
      }
    }
    if (!recPos || !peerPos) return null;
    var outbound = mark.rep === "attempt" || mark.rep === "acknowledged" || mark.rep === "failed";
    var from = outbound ? recPos : peerPos;
    var to = outbound ? peerPos : recPos;
    return { x1: from.x, y1: from.y, x2: to.x, y2: to.y, hasPath: true };
  }

  // propEdgeLanes assigns each mark a quadratic control-point offset for its
  // undirected edge lane. A mark alone on its edge gets a zero offset (the
  // path renders straight, unchanged); marks sharing an edge fan out
  // symmetrically in presentation order. The lane axis is derived from
  // canonical identities and their positions, so marks recorded in opposite
  // directions on the same replica pair share one fan space instead of
  // cancelling each other's offset.
  function propEdgeLanes(marks) {
    var counts = {};
    var infos = marks.map(function (mark) {
      var info = { key: "", bx: 0, by: 0, slot: 0, count: 1, px: 0, py: 0 };
      if (!mark || !mark.rep || !PROP_REPS[mark.rep] || mark.peerIdentity === "") return info;
      var a = resolveIdentity(mark.recIdentity);
      var b = resolveIdentity(mark.peerIdentity);
      if (a.status !== "exact" && a.status !== "dns_alias") return info;
      if (b.status !== "exact" && b.status !== "dns_alias") return info;
      var lo = a.canonical <= b.canonical ? a.canonical : b.canonical;
      var hi = a.canonical <= b.canonical ? b.canonical : a.canonical;
      info.key = lo + "|" + hi;
      var pa = window.GossipGridTopology.positionOf(lo);
      var pb = window.GossipGridTopology.positionOf(hi);
      var dx = pb.x - pa.x;
      var dy = pb.y - pa.y;
      var len = Math.sqrt(dx * dx + dy * dy) || 1;
      info.px = -dy / len;
      info.py = dx / len;
      counts[info.key] = (counts[info.key] || 0) + 1;
      return info;
    });
    var seen = {};
    infos.forEach(function (info) {
      if (!info.key || counts[info.key] < 2) return;
      var idx = seen[info.key] || 0;
      seen[info.key] = idx + 1;
      info.slot = idx;
      info.count = counts[info.key];
      var bow = (idx - (counts[info.key] - 1) / 2) * PROP_BOW_PX;
      info.bx = info.px * bow;
      info.by = info.py * bow;
    });
    return infos;
  }

  // propArrowPoints returns the polygon points of a small arrowhead at the
  // target end, pulled back to the node edge (null when the line is too
  // short for a legible head). Direction is thus visible in the FINAL mark,
  // not only during the moving-dot animation. For a bowed (shared-edge) mark
  // the optional tangent overrides the straight direction: the head must
  // follow the curve's arrival direction, not the chord between the nodes.
  function propArrowPoints(geo, tangent) {
    var dx = geo.x2 - geo.x1;
    var dy = geo.y2 - geo.y1;
    if (tangent) {
      dx = tangent.x;
      dy = tangent.y;
    }
    var len = Math.sqrt(dx * dx + dy * dy);
    if (len < CV_NODE_RADIUS * 2 + 10) return null;
    var ux = dx / len;
    var uy = dy / len;
    var tipX = geo.x2 - ux * (CV_NODE_RADIUS + 3);
    var tipY = geo.y2 - uy * (CV_NODE_RADIUS + 3);
    var size = 8;
    var half = 4.5;
    return tipX.toFixed(1) + "," + tipY.toFixed(1) + " " +
      (tipX - ux * size - uy * half).toFixed(1) + "," + (tipY - uy * size + ux * half).toFixed(1) + " " +
      (tipX - ux * size + uy * half).toFixed(1) + "," + (tipY - uy * size - ux * half).toFixed(1);
  }

  function propMarkTitle(mark, auth) {
    var parts = [];
    parts.push("recorded event — stream " +
      (mark.stream ? mark.stream.substring(0, 8) + "…" : "unknown") + " seq " + mark.seq);
    parts.push("representation: " + mark.rep);
    parts.push("recorded by " + (mark.recIdentity || "unknown"));
    if (mark.peerIdentity) parts.push("peer (as recorded) " + mark.peerIdentity);
    parts.push("authority: " + auth + " — recorded under epoch \"" + (mark.epoch || "none") + "\"");
    if (mark.reason) parts.push("reason: " + mark.reason);
    return parts.join(" · ");
  }

  // propRenderMarks redraws the WHOLE mark layer from the bounded marks
  // array against the current topology coordinates. Because marks store
  // identities (never stale coordinates), a topology refresh, membership
  // change, or stream restart reconciles them automatically: marks whose
  // identities no longer resolve to rendered members are skipped, and marks
  // whose members still exist follow their stable positions.
  function propRenderMarks() {
    var g = document.getElementById("cv-propagation");
    if (!g) return;
    g.innerHTML = "";
    if (!propState.active || propState.marks.length === 0) return;
    var NS = "http://www.w3.org/2000/svg";
    var lanes = propEdgeLanes(propState.marks);
    propState.marks.forEach(function (mark, markIdx) {
      var geo = propMarkGeometry(mark);
      if (!geo) return; // stale identity: reconciled away, never misdrawn
      // The authority classification is DERIVED at render time from the
      // mark's immutable recorded context and the CURRENT authority — an
      // authority change reconciles existing marks even while paused and
      // without a new matching event.
      var auth = propMarkAuth(mark);
      // The most recently presented mark is the CURRENTLY presented event:
      // it renders at full emphasis while accumulated earlier marks recede
      // (targeted legibility refinement — palette, shapes, dashes, and the
      // shared-edge fan are unchanged).
      var isCurrent = markIdx === propState.marks.length - 1;
      var lane = lanes[markIdx];
      var bowed = geo.hasPath && (lane.bx !== 0 || lane.by !== 0);
      var cx = 0;
      var cy = 0;
      if (bowed) {
        cx = (geo.x1 + geo.x2) / 2 + lane.bx;
        cy = (geo.y1 + geo.y2) / 2 + lane.by;
      }
      var color = PROP_COLORS[mark.rep] || PROP_COLORS.observation;
      var wrap = document.createElementNS(NS, "g");
      wrap.setAttribute("class", "cv-prop-mark cv-prop-" + mark.rep +
        (isCurrent ? " cv-prop-current" : ""));
      wrap.setAttribute("data-prop-rep", mark.rep);
      wrap.setAttribute("data-from", mark.recIdentity);
      wrap.setAttribute("data-to", mark.peerIdentity);
      wrap.setAttribute("data-stream", mark.stream);
      wrap.setAttribute("data-seq", String(mark.seq));
      wrap.setAttribute("data-auth", auth);
      var titleEl = document.createElementNS(NS, "title");
      titleEl.textContent = propMarkTitle(mark, auth);
      wrap.appendChild(titleEl);
      if (geo.hasPath) {
        var strokeEl;
        if (bowed) {
          // Shared-edge fan: a quadratic arc whose control point sits in the
          // mark's lane, so every recorded event on the edge keeps its own
          // visible path while the endpoints stay on the node centers.
          strokeEl = document.createElementNS(NS, "path");
          strokeEl.setAttribute("fill", "none"); // paths fill by default; the fan is stroke-only
          strokeEl.setAttribute("d",
            "M " + geo.x1.toFixed(1) + " " + geo.y1.toFixed(1) +
            " Q " + cx.toFixed(1) + " " + cy.toFixed(1) +
            " " + geo.x2.toFixed(1) + " " + geo.y2.toFixed(1));
        } else {
          strokeEl = document.createElementNS(NS, "line");
          strokeEl.setAttribute("x1", String(geo.x1));
          strokeEl.setAttribute("y1", String(geo.y1));
          strokeEl.setAttribute("x2", String(geo.x2));
          strokeEl.setAttribute("y2", String(geo.y2));
        }
        strokeEl.setAttribute("stroke", color);
        strokeEl.setAttribute("stroke-width", "2");
        var dash = PROP_DASHES[mark.rep];
        if (dash) strokeEl.setAttribute("stroke-dasharray", dash);
        wrap.appendChild(strokeEl);
        var head = propArrowPoints(geo, bowed ? { x: geo.x2 - cx, y: geo.y2 - cy } : null);
        if (head) {
          var poly = document.createElementNS(NS, "polygon");
          poly.setAttribute("points", head);
          poly.setAttribute("fill", color);
          wrap.appendChild(poly);
        }
        // Label on its own arc, offset perpendicular so it stays legible.
        // Bowed marks label on the outside of their own arc AND stagger
        // their position ALONG the arc by lane slot, so same-edge marks
        // (e.g. attempt vs inserted, ack vs duplicate) separate in both
        // dimensions instead of stacking labels on neighboring midpoints.
        var mx;
        var my;
        var lx;
        var ly;
        if (bowed) {
          var lt = 0.5;
          if (lane.count > 1) {
            lt = 0.5 + (lane.slot - (lane.count - 1) / 2) * PROP_LABEL_T_STEP;
            lt = Math.max(0.2, Math.min(0.8, lt));
          }
          var qt = 1 - lt;
          mx = qt * qt * geo.x1 + 2 * qt * lt * cx + lt * lt * geo.x2;
          my = qt * qt * geo.y1 + 2 * qt * lt * cy + lt * lt * geo.y2;
          var bl = Math.sqrt(lane.bx * lane.bx + lane.by * lane.by) || 1;
          lx = mx + (lane.bx / bl) * 13;
          ly = my + (lane.by / bl) * 13;
        } else {
          mx = (geo.x1 + geo.x2) / 2;
          my = (geo.y1 + geo.y2) / 2;
          var dx = geo.x2 - geo.x1;
          var dy = geo.y2 - geo.y1;
          var len = Math.sqrt(dx * dx + dy * dy) || 1;
          lx = mx + (-dy / len) * 13;
          ly = my + (dx / len) * 13;
        }
        var label = document.createElementNS(NS, "text");
        label.setAttribute("class", "cv-prop-label");
        label.setAttribute("x", lx.toFixed(1));
        label.setAttribute("y", ly.toFixed(1));
        label.setAttribute("text-anchor", "middle");
        label.setAttribute("fill", color);
        var labelText = PROP_LABELS[mark.rep] || mark.rep;
        if (mark.rep === "attempt" && mark.attempt > 1) labelText += " #" + mark.attempt;
        label.textContent = labelText;
        wrap.appendChild(label);
      }
      if (PROP_RING_REPS[mark.rep]) {
        var ring = document.createElementNS(NS, "circle");
        ring.setAttribute("class", "cv-prop-ring");
        ring.setAttribute("cx", String(geo.x2));
        ring.setAttribute("cy", String(geo.y2));
        ring.setAttribute("r", String(CV_NODE_RADIUS + 12));
        ring.setAttribute("fill", "none");
        ring.setAttribute("stroke", color);
        if (mark.rep === "inserted") {
          ring.setAttribute("stroke-width", "3");
        } else if (mark.rep === "duplicate") {
          // Hollow (dashed) ring: reception of an ALREADY-PRESENT message is
          // visibly distinct from a confirmed insertion.
          ring.setAttribute("stroke-width", "2");
          ring.setAttribute("stroke-dasharray", "4 3");
        } else {
          ring.setAttribute("stroke-width", "2.5");
        }
        wrap.appendChild(ring);
        if (mark.rep === "stored") {
          var ringLabel = document.createElementNS(NS, "text");
          ringLabel.setAttribute("class", "cv-prop-label");
          ringLabel.setAttribute("x", String(geo.x2));
          ringLabel.setAttribute("y", String(geo.y2 - CV_NODE_RADIUS - 17));
          ringLabel.setAttribute("text-anchor", "middle");
          ringLabel.setAttribute("fill", color);
          ringLabel.textContent = "stored";
          wrap.appendChild(ringLabel);
        }
      }
      g.appendChild(wrap);
    });
    // Fan lanes and the along-arc stagger separate labels that share ONE
    // edge, but two DIFFERENT edges whose nodes sit close together can still
    // bring their per-arc labels into contact (the dense five-replica case).
    // Resolve the measured overlaps so every rendered label stays legible.
    propSeparateLabels(g);
  }

  // propSeparateLabels resolves rendered-label overlaps in the mark layer.
  // It measures the ACTUAL rendered text boxes (getBoundingClientRect — the
  // same geometry the legibility acceptance asserts on) and nudges
  // overlapping labels apart along the axis of least penetration, then
  // writes the resolved positions back through the SVG's screen CTM (the
  // canvas viewBox scale). Deterministic (fixed pass budget, stable pair
  // order), bounded (labels <= marks, passes <= PROP_LABEL_SEPARATE_PASSES),
  // and the nudges stay a few pixels, so every label remains visually
  // attached to its own arc. A zero-size box means the layer is not rendered
  // (hidden panel): nothing is measurable and placement is left as placed —
  // the next visible render resolves again.
  var PROP_LABEL_SEPARATE_PASSES = 12;
  var PROP_LABEL_SEPARATE_MARGIN = 3; // guaranteed screen-px gap between boxes

  function propSeparateLabels(g) {
    var labels = g.querySelectorAll("text.cv-prop-label");
    if (labels.length < 2) return;
    var ctm = null;
    try { ctm = g.getScreenCTM(); } catch (e) { ctm = null; }
    var sx = (ctm && isFinite(ctm.a) && ctm.a !== 0) ? ctm.a : 1;
    var sy = (ctm && isFinite(ctm.d) && ctm.d !== 0) ? ctm.d : 1;
    var boxes = [];
    var i;
    for (i = 0; i < labels.length; i++) {
      var r = labels[i].getBoundingClientRect();
      if (r.width === 0 && r.height === 0) return; // not rendered: nothing to measure
      boxes.push({
        el: labels[i],
        attrX: parseFloat(labels[i].getAttribute("x")) || 0,
        attrY: parseFloat(labels[i].getAttribute("y")) || 0,
        x0: r.x, y0: r.y,
        x: r.x, y: r.y, w: r.width, h: r.height,
      });
    }
    for (var pass = 0; pass < PROP_LABEL_SEPARATE_PASSES; pass++) {
      var moved = false;
      for (var a = 0; a < boxes.length; a++) {
        for (var b = a + 1; b < boxes.length; b++) {
          var A = boxes[a];
          var B = boxes[b];
          var ox = Math.min(A.x + A.w, B.x + B.w) - Math.max(A.x, B.x);
          var oy = Math.min(A.y + A.h, B.y + B.h) - Math.max(A.y, B.y);
          if (ox + PROP_LABEL_SEPARATE_MARGIN <= 0 || oy + PROP_LABEL_SEPARATE_MARGIN <= 0) continue;
          if (ox <= oy) {
            var dx = (ox + PROP_LABEL_SEPARATE_MARGIN) / 2;
            if (A.x + A.w / 2 <= B.x + B.w / 2) { A.x -= dx; B.x += dx; }
            else { A.x += dx; B.x -= dx; }
          } else {
            var dy = (oy + PROP_LABEL_SEPARATE_MARGIN) / 2;
            if (A.y + A.h / 2 <= B.y + B.h / 2) { A.y -= dy; B.y += dy; }
            else { A.y += dy; B.y -= dy; }
          }
          moved = true;
        }
      }
      if (!moved) break;
    }
    for (i = 0; i < boxes.length; i++) {
      var bx = boxes[i];
      var ddx = (bx.x - bx.x0) / sx;
      var ddy = (bx.y - bx.y0) / sy;
      if (ddx !== 0) bx.el.setAttribute("x", (bx.attrX + ddx).toFixed(1));
      if (ddy !== 0) bx.el.setAttribute("y", (bx.attrY + ddy).toFixed(1));
    }
  }

  // --- presentation engine ----------------------------------------------------

  function propClearTimer() {
    if (propState.timer) {
      clearTimeout(propState.timer);
      propState.timer = null;
    }
  }

  // propCancelTransient cancels the dwell timer AND the moving-dot animation
  // (and removes any in-flight dot). Every cancellation path (selection
  // change, deselection, document hide, view left, pause, mode switch,
  // restart) goes through here, so no obsolete animation ever outlives the
  // presentation session it belonged to.
  function propCancelTransient() {
    propClearTimer();
    if (propState.raf !== null && window.cancelAnimationFrame) {
      window.cancelAnimationFrame(propState.raf);
    }
    propState.raf = null;
    var dotsG = document.getElementById("cv-prop-dots");
    if (dotsG) dotsG.innerHTML = "";
  }

  function propRecordKey(key) {
    propState.presentedKeys.push(key);
    while (propState.presentedKeys.length > PROP_MAX_DEDUP) {
      propState.presentedKeys.shift(); // bounded FIFO dedup state
    }
  }

  // propStreamHighWater returns the highest sequence already presented for
  // one stream (-1 when nothing from that stream has been presented yet).
  // It scans the BOUNDED presented-key dedup state (at most PROP_MAX_DEDUP
  // keys) — no new unbounded bookkeeping, consistent with the existing
  // resource bounds.
  function propStreamHighWater(streamId) {
    var prefix = String(streamId == null ? "" : streamId) + ":";
    var max = -1;
    for (var i = 0; i < propState.presentedKeys.length; i++) {
      var k = propState.presentedKeys[i];
      if (k.lastIndexOf(prefix, 0) !== 0) continue;
      var n = Number(k.substring(prefix.length));
      if (isFinite(n) && n > max) max = n;
    }
    return max;
  }

  // propIsLateEntry reports whether a pending FOLLOW entry's recorded
  // sequence is below the highest sequence already presented for its stream
  // (a late or out-of-order arrival — e.g. a recorder clock regression or a
  // delayed collection round). Follow mode presents newly collected
  // observations as they arrive and cannot retroactively reorder what was
  // already presented, so a late entry is presented HONESTLY: its
  // description states the late arrival, and the entry is never silently
  // dropped nor silently reordered. Previously presented sequences remain
  // suppressed by the existing bounded dedup gate.
  function propIsLateEntry(entry) {
    var seq = (entry.ev && entry.ev.seq) || 0;
    return propStreamHighWater(entry.ev && entry.ev.stream_id) > seq;
  }

  function propBuildMark(entry) {
    var ev = entry.ev || {};
    return {
      rep: entry.a.rep,
      recIdentity: String(entry.identity || ""),
      peerIdentity: String(ev.peer == null ? "" : ev.peer),
      stream: String(ev.stream_id == null ? "" : ev.stream_id),
      seq: ev.seq || 0,
      // The recorded authority context is stored IMMUTABLY (as recorded).
      // The presentation classification is NEVER frozen here: an event
      // presented as "current" under epoch e1 must not keep claiming
      // current authority after the established context changes to e2.
      cluster: String(ev.cluster_id == null ? "" : ev.cluster_id),
      epoch: String(ev.epoch_id == null ? "" : ev.epoch_id),
      attempt: ev.attempt || 0,
      reason: String(ev.reason == null ? "" : ev.reason)
    };
  }

  // propMarkAuth derives a mark's PRESENTATION authority classification
  // from its immutable recorded context and the CURRENTLY established
  // authority context — the same telClassifyAuthority rules as the tables,
  // evaluated at render time. Authority changes therefore reconcile
  // existing marks (current -> historical, and so on) on every render,
  // whether or not playback is running and whether or not a new matching
  // event arrives. A historical insertion is never presented as current
  // storage evidence.
  function propMarkAuth(mark) {
    return telClassifyAuthority(
      { cluster_id: mark.cluster || "", epoch_id: mark.epoch || "" },
      telState.data && telState.data.authority);
  }

  // propPresent presents ONE entry: bookkeeping (bounded), the mark, and the
  // current-event description. The follow-mode dedup gate prevents duplicate
  // presentation of the same stream/sequence; replay presents its snapshot
  // explicitly and is never gated (an explicit replay re-presents by design).
  function propPresent(entry) {
    if (!entry) return false;
    if (propState.mode === "follow" && propState.presentedKeys.indexOf(entry.key) >= 0) {
      return false; // duplicate presentation suppressed
    }
    entry.a = propAnalyze(entry);
    // Late-arrival honesty applies to live follow only: replay presents an
    // explicit fixed snapshot (its order is the merge order, not an arrival
    // claim), and the dedup gate already suppresses re-presentation.
    entry.late = propState.mode === "follow" && propIsLateEntry(entry);
    entry.text = propDescribe(entry);
    if (propState.mode === "follow") propRecordKey(entry.key);
    // The last presented entry is retained so an authority change can
    // RE-DERIVE its description without a new matching event arriving
    // (the recorded event itself is never rewritten).
    propState.currentEntry = entry;
    propState.presentedCount++;
    if (entry.a.rep !== null) {
      propState.marks.push(propBuildMark(entry));
      while (propState.marks.length > PROP_MAX_MARKS) {
        propState.marks.shift();
        propState.marksEvicted++; // explicit accounting for evicted marks
      }
    }
    propState.currentText = entry.text;
    propRenderMarks();
    propRenderProgress();
    return true;
  }

  // propTakeNext takes the next pending entry for the current mode. Follow
  // presents in the SAME deterministic order as replay — the bounded merge
  // (propOrderMerge): ascending sequence within each stream, chronological
  // timestamps choosing among eligible independent streams — so presentation
  // order NEVER depends on capture or arrival order, even when a burst of
  // observations is collected in one polling round, and a recorder clock
  // regression within one stream never reorders that stream. The queue itself
  // remains a bounded FIFO for eviction (oldest captured entry is dropped
  // first under pressure); take selects the merge's deterministic next entry
  // rather than the head of the queue.
  function propTakeNext() {
    if (propState.mode === "replay") {
      if (propState.cursor >= propState.snapshot.length) return null;
      return propState.snapshot[propState.cursor++];
    }
    if (propState.queue.length === 0) return null;
    var next = propOrderMerge(propState.queue)[0];
    var idx = propState.queue.indexOf(next);
    return propState.queue.splice(idx < 0 ? 0 : idx, 1)[0];
  }

  // propIsRoutineUnderPropagation reports whether one pending entry is
  // consumed as a SUMMARY under the CURRENT presentation: only the default
  // Propagation presentation summarizes, and only the ROUTINE
  // representations (outbound delivery attempts, validated acknowledgments,
  // duplicate receptions). The Detailed traffic presentation never
  // summarizes — every recorded event with a representation is stepped
  // individually, exactly as Stage 3C presented them.
  function propIsRoutineUnderPropagation(entry) {
    if (propState.presentation !== "propagation") return false;
    var rep = propRepresent((entry && entry.ev) || {});
    return rep !== null && PROP_ROUTINE_REPS[rep] === true;
  }

  // propSummarizeEntry consumes one pending entry WITHOUT an individual
  // animation step (Stage 3C.2 Propagation presentation): it is explicitly
  // counted (summarizedCount — never silently dropped), its follow dedup key
  // is recorded so the late-arrival watermark stays honest, and it remains
  // in the underlying history and in the propagation summary. No mark is
  // drawn: an attempt is never a delivery, an acknowledgment or a duplicate
  // is never a new insertion. Presentation only — collection, retained
  // histories, retrieval cursors, authority information, and message state
  // are never touched.
  function propSummarizeEntry(entry) {
    if (propState.mode === "follow" &&
        propState.presentedKeys.indexOf(entry.key) >= 0) {
      return; // duplicate presentation suppressed (same gate as propPresent)
    }
    if (propState.mode === "follow") propRecordKey(entry.key);
    propState.summarizedCount++;
    propRenderProgress();
  }

  // propPresentNext presents the next pending event. With animated=true
  // (automatic playback) it starts the moving-dot animation and chains to
  // the next event after the dwell; with animated=false (the deterministic
  // step() seam) it presents the final state synchronously and schedules
  // nothing. Under the Propagation presentation, routine pending entries
  // are consumed as summaries (counted, never stepped) inside the same
  // call, so every return value is a REAL presented event — the step()
  // contract ("what a user would see") holds in both presentation modes.
  function propPresentNext(animated) {
    // Stage 3C.1: AUTOMATIC (animated) presentation requires a visible Live
    // view — it never runs where the user cannot see it. The deterministic
    // step() seam (animated=false) is an explicit presentation contract and
    // is unaffected.
    if (animated && !propLiveVisible()) return null;
    for (;;) {
      var entry = propTakeNext();
      if (!entry) {
        // Natural completion (Stage 3C.2 final-acceptance correction): the
        // presentation source is exhausted. In replay mode that means the
        // WHOLE bounded snapshot was consumed — possibly with its final
        // entries consumed as routine summaries that draw nothing — so no
        // playback is happening anymore. Settle through propScheduleNext,
        // which records the honest completion reason and synchronizes the
        // VISIBLE and ACCESSIBLE controls (Play/Pause text and aria-label)
        // with the completed state. Follow-mode exhaustion is NOT
        // completion: playback stays armed for the next collected
        // observation, exactly as before.
        if (animated && propState.mode === "replay" &&
            propState.cursor >= propState.snapshot.length) {
          propScheduleNext();
        }
        return null;
      }
      if (propIsRoutineUnderPropagation(entry)) {
        propSummarizeEntry(entry);
        continue; // consumed without an animation step; chain stays alive
      }
      if (!propPresent(entry)) {
        // Follow-mode dedup suppressed this event; keep the chain alive if a
        // later queued event remains.
        if (animated && propState.playing) propScheduleNext();
        return null;
      }
      if (animated && propAnimateDot(entry)) return entry; // chains on completion
      if (animated) propScheduleNext();
      return entry;
    }
  }

  // propDotGeometry re-resolves one animating entry's path against the
  // CURRENT topology on every animation frame: the recorded IDENTITIES are
  // resolved through the same resolver, and the mark's lane offset is
  // recomputed from the current node positions. It returns null when
  // either endpoint no longer resolves to a rendered member — a replica
  // that departs mid-flight never leaves the dot animating against
  // obsolete captured coordinates, and a moved node carries the dot with
  // it instead of stranding it at a stale position.
  function propDotGeometry(entry) {
    var live = propAnalyze(entry);
    if (!live.valid || !live.hasPath) return null;
    var outbound = live.rep === "attempt" || live.rep === "acknowledged" || live.rep === "failed";
    var from = outbound ? live.recPos : live.peerPos;
    var to = outbound ? live.peerPos : live.recPos;
    var geo = { x1: from.x, y1: from.y, x2: to.x, y2: to.y };
    // The dot travels the SAME lane arc its final mark draws (the mark was
    // pushed just before this call), so motion and record agree. The mark
    // is located by its recorded identity fields, not by array position,
    // so the lane stays this entry's lane even if the bounded mark list
    // changed underneath.
    var lane = { bx: 0, by: 0 };
    var streamId = String((entry.ev && entry.ev.stream_id) == null ? "" : entry.ev.stream_id);
    var lanes = null;
    for (var i = propState.marks.length - 1; i >= 0; i--) {
      var m = propState.marks[i];
      if (m.rep === live.rep && m.stream === streamId &&
        m.seq === ((entry.ev && entry.ev.seq) || 0) &&
        m.recIdentity === String(entry.identity || "")) {
        if (lanes === null) lanes = propEdgeLanes(propState.marks);
        lane = lanes[i];
        break;
      }
    }
    return { geo: geo, lane: lane };
  }

  // propAnimateDot runs the moving-dot animation for one presented entry's
  // path. Returns false (and animates nothing) under reduced motion, without
  // a path, or without the dot layer — the observation is still presented
  // (mark + description), which is the meaningful non-motion presentation.
  // The animation re-resolves its geometry against the CURRENT topology on
  // every frame: when endpoint resolution or topology coordinates change
  // mid-flight, the dot is cancelled (the final mark is reconciled by the
  // next render) and the playback chain is rescheduled — cancellation
  // never strands the remaining playback work.
  function propAnimateDot(entry) {
    if (propState.reducedMotion || !entry.a || !entry.a.hasPath) return false;
    var dotsG = document.getElementById("cv-prop-dots");
    if (!dotsG) return false;
    var NS = "http://www.w3.org/2000/svg";
    var first = propDotGeometry(entry);
    if (!first) return false;
    var dot = document.createElementNS(NS, "circle");
    dot.setAttribute("class", "cv-prop-dot");
    dot.setAttribute("r", "5");
    dot.setAttribute("fill", PROP_COLORS[entry.a.rep] || PROP_COLORS.observation);
    dot.setAttribute("cx", String(first.geo.x1));
    dot.setAttribute("cy", String(first.geo.y1));
    dotsG.appendChild(dot);
    var dur = propAnimDurMs();
    var t0 = null;
    function frame(ts) {
      if (propState.raf === null) return; // cancelled
      var live = propDotGeometry(entry);
      if (!live) {
        // Topology or endpoint resolution changed under the animation:
        // cancel the dot and keep the chain alive.
        propState.raf = null;
        if (dot.parentNode) dot.parentNode.removeChild(dot);
        if (propState.active && propState.playing) propScheduleNext();
        return;
      }
      var geo = live.geo;
      var lane = live.lane;
      var bowed = lane.bx !== 0 || lane.by !== 0;
      var cx = bowed ? (geo.x1 + geo.x2) / 2 + lane.bx : 0;
      var cy = bowed ? (geo.y1 + geo.y2) / 2 + lane.by : 0;
      if (t0 === null) t0 = ts;
      var p = dur > 0 ? Math.min(1, (ts - t0) / dur) : 1;
      if (dot.parentNode) {
        var px;
        var py;
        if (bowed) {
          var q = 1 - p;
          px = q * q * geo.x1 + 2 * q * p * cx + p * p * geo.x2;
          py = q * q * geo.y1 + 2 * q * p * cy + p * p * geo.y2;
        } else {
          px = geo.x1 + (geo.x2 - geo.x1) * p;
          py = geo.y1 + (geo.y2 - geo.y1) * p;
        }
        dot.setAttribute("cx", String(px));
        dot.setAttribute("cy", String(py));
      }
      if (p < 1) {
        propState.raf = window.requestAnimationFrame(frame);
      } else {
        propState.raf = null;
        if (dot.parentNode) dot.parentNode.removeChild(dot);
        propScheduleNext();
      }
    }
    propState.raf = window.requestAnimationFrame(frame);
    return true;
  }

  // propScheduleNext schedules the next automatic presentation after the
  // dwell, and handles the replay-completed end state. In follow mode an
  // empty queue simply waits: a newly collected observation schedules the
  // next presentation here (observation-driven playback, not a fixed
  // cadence), and the scheduled presentation always merges the FULLY
  // enqueued batch — never the mid-arrival prefix — so order depends only
  // on the deterministic merge, never on arrival order.
  function propScheduleNext() {
    propClearTimer();
    if (!propState.active || !propState.playing) {
      propRenderProgress();
      return;
    }
    // Stage 3C.1: never present invisibly — when the Live view is not
    // actually showing, observations stay in the BOUNDED queue and
    // presentation resumes when Live becomes visible (propResumeDeferred
    // via switchTab / the IntersectionObserver).
    if (!propLiveVisible()) {
      propRenderProgress();
      return;
    }
    if (propState.mode === "replay" && propState.cursor >= propState.snapshot.length) {
      propState.playing = false;
      propState.pauseReason = "replay-complete";
      // The controls must settle with the completed state, not merely the
      // progress text: Play/Pause shows "Play" with a matching accessible
      // label, because a completed replay has nothing to pause and the next
      // Play restarts it from the beginning.
      propRenderControls();
      propRenderProgress();
      return;
    }
    propState.timer = setTimeout(function () {
      propState.timer = null;
      if (!propState.active || !propState.playing) return;
      propPresentNext(true);
    }, propDwellMs());
  }

  // --- controls ---------------------------------------------------------------

  function propShortId(id) {
    var s = String(id || "");
    return s.length > 13 ? s.substring(0, 13) + "…" : s;
  }

  function propRenderControls() {
    var followBtn = document.getElementById("prop-mode-follow");
    var replayBtn = document.getElementById("prop-mode-replay");
    var playBtn = document.getElementById("prop-play");
    var restartBtn = document.getElementById("prop-restart");
    var speedSel = document.getElementById("prop-speed");
    // Stage 3C.2: the presentation-mode toggles are USER PREFERENCES (like
    // speed) — they stay operable even before a message is selected, so the
    // view can be configured before submission.
    var propBtn = document.getElementById("prop-presentation-propagation");
    var detailedBtn = document.getElementById("prop-presentation-detailed");
    if (propBtn) {
      propBtn.setAttribute("aria-pressed",
        propState.presentation === "propagation" ? "true" : "false");
    }
    if (detailedBtn) {
      detailedBtn.setAttribute("aria-pressed",
        propState.presentation === "detailed" ? "true" : "false");
    }
    // Stage 3C.1: mode, play, and restart all require a selected message —
    // they are DISABLED (not hidden) until one is selected. The speed control
    // stays enabled: playback speed can be configured before submission.
    if (followBtn) {
      followBtn.disabled = !propState.active;
      followBtn.setAttribute("aria-pressed", propState.mode === "follow" ? "true" : "false");
    }
    if (replayBtn) {
      replayBtn.disabled = !propState.active;
      replayBtn.setAttribute("aria-pressed", propState.mode === "replay" ? "true" : "false");
    }
    if (playBtn) {
      playBtn.textContent = propState.playing ? "Pause" : "Play";
      playBtn.disabled = !propState.active;
      playBtn.setAttribute("aria-label", propState.playing ? "Pause playback" : "Play playback");
    }
    if (restartBtn) {
      restartBtn.disabled = !propState.active || propState.mode !== "replay" || propState.snapshot.length === 0;
    }
    if (speedSel) speedSel.value = String(propState.speed);
  }

  function propRenderProgress() {
    var el = document.getElementById("prop-progress");
    var curEl = document.getElementById("prop-current");
    if (el) {
      var parts = [];
      if (!propState.active) {
        // Honest idle state (Stage 3C.1): the panel stays visible before any
        // message is selected; the progress line says exactly that.
        parts.push("No message selected — playback inactive");
      } else if (propState.mode === "replay") {
        parts.push("Replay — event " + Math.min(propState.cursor, propState.snapshot.length) +
          " of " + propState.snapshot.length + " (bounded snapshot)");
        if (propState.snapshotSkipped > 0) {
          parts.push(propState.snapshotSkipped + " older tracked event(s) outside the bounded " +
            "playback snapshot (cap " + PROP_MAX_SNAPSHOT + ")");
        }
        parts.push("speed " + propState.speed + "×");
      } else {
        parts.push("Follow — observation-driven playback of newly collected events");
      }
      if (propState.active && propState.summarizedCount > 0 &&
          propState.presentation === "propagation") {
        parts.push(propState.summarizedCount +
          " routine event(s) summarized (attempts/acks/duplicates do not consume steps in Propagation view)");
      }
      if (propState.active) parts.push(propState.presentedCount + " presented");
      if (propState.mode === "follow" && propState.active && propState.queue.length > 0) {
        parts.push(propState.queue.length + " queued");
      }
      if (propState.mode === "follow" && propState.queueSkipped > 0) {
        parts.push(propState.queueSkipped + " queued event(s) skipped — bounded playback queue " +
          "(cap " + PROP_MAX_QUEUE + ")");
      }
      if (!propState.active) {
        // no pause suffix in the idle state
      } else if (!propState.playing && propState.pauseReason === "replay-complete") {
        parts.push("replay complete");
      } else if (!propState.playing) {
        parts.push("paused" + (propState.pauseReason && propState.pauseReason !== "paused"
          ? " — " + propState.pauseReason : ""));
      }
      el.textContent = parts.join(" · ");
    }
    if (curEl) {
      if (!propState.active) {
        curEl.textContent = "Submit a message or select one in Messages to begin propagation playback. Speed can be configured now; controls that require a selection are disabled.";
      } else if (propState.currentText) {
        curEl.textContent = propState.currentText;
      } else if (propState.mode === "follow") {
        curEl.textContent = "Waiting for newly collected observations for this message.";
      } else if (propState.snapshot.length === 0) {
        curEl.textContent = "No tracked events to replay for this message yet — events may still be in server-side retained history (use Retrieve history).";
      } else {
        curEl.textContent = "Press Play to start the replay.";
      }
    }
  }

  // --- compact propagation summary (Stage 3C.2) ------------------------------
  //
  // The summary counts OBSERVED EVENTS from the available selected-message
  // history (selMsgState.history) — derived independently of the presentation
  // mode and of every presentation filter. Routine events skipped as steps
  // are exactly the events these counts account for.
  //
  // HONESTY RULES (all enforced here):
  //   - "Replicas with recorded storage/insertion" counts DISTINCT replicas
  //     with a recorded message_local/stored or gossip_inbound/inserted
  //     observation, deduplicated through the ESTABLISHED identity resolver
  //     (canonical membership identity; aliases merge, ambiguous/unresolved
  //     spellings are counted separately and stay visible — never merged into
  //     a guessed member).
  //   - Authority buckets are classified per event with the established
  //     telClassifyAuthority rules: a replica with a historical observation
  //     is NEVER combined into an apparent current-epoch coverage result —
  //     current, historical, and unknown (including lifecycle-disabled, i.e.
  //     no authority context) are reported as separate buckets.
  //   - Nothing here claims CURRENT storage presence: a recorded insertion,
  //     even under current authority, is a recorded observation. Independently
  //     verified per-replica storage coverage is explicitly later scope.
  //   - Incomplete history stays visible: browser-side eviction, unseeded or
  //     incomplete retrieval, and unavailable/missing sources are reported.
  function propComputeSummary() {
    var sum = {
      available: selMsgState.messageId !== "",
      events: 0,
      attempts: 0,
      acknowledged: 0,
      duplicates: 0,
      failed: 0,
      storageReps: {},   // canonical identity -> true (union across authorities)
      currentReps: {},   // canonical identity -> true (current-authority storage/insertion)
      historicalReps: {},
      unknownReps: {},   // unknown OR lifecycle-disabled (no authority context)
      unresolved: 0,     // storage/insertion events whose identity does not resolve
      evicted: selMsgState.browserEvicted,
      seeded: selMsgState.seeded,
      retrieving: selMsgState.retrieving,
      // History-accounting disclosure (Stage 3C.2 final-acceptance
      // correction): the summary must NEVER imply that the collected
      // history is complete. NO retrieval session means the server-retained
      // history was never retrieved (the same honest rule the
      // selected-message panel applies); an existing session is accounted
      // through the SAME session logic that panel uses — completeness,
      // per-source issues, and creation-time membership gaps. Server-side
      // recorder loss reuses the telemetry panel's per-replica counters.
      retrievalIncomplete: false,
      historyNotRetrieved: false,
      retrievalIssues: [],   // selMsgSessionIssueSummary(session) output
      membershipGaps: [],    // selMsgSessionMembershipGaps(session) output
      recorderLoss: 0,       // evicted + dropped events recorded by server recorders
      unavailableSources: 0,
      missingSources: 0,
      sourcesKnown: !!telState.data
    };
    var session = selMsgState.retrieveSession;
    if (!session) {
      // No historical retrieval session exists: observed events are NOT
      // complete history. A retrieval in flight necessarily created its
      // session already, so the only in-between state is this one.
      if (!selMsgState.retrieving) {
        sum.historyNotRetrieved = true;
        sum.retrievalIncomplete = true;
      }
    } else {
      if (!selMsgSessionComplete(session)) sum.retrievalIncomplete = true;
      sum.retrievalIssues = selMsgSessionIssueSummary(session);
      sum.membershipGaps = selMsgSessionMembershipGaps(session);
    }
    if (telState.data) {
      sum.unavailableSources = telState.data.unavailable_count || 0;
      sum.missingSources = telState.data.missing_count || 0;
      // Recorder loss: events the server-side bounded recorders EVICTED or
      // DROPPED are history that was never retained — aggregated with the
      // same per-replica counters the telemetry panel reports, so the
      // compact summary discloses the loss instead of silently narrowing
      // the counts to what happened to survive.
      (telState.data.replicas || []).forEach(function (rv) {
        var p = rv && rv.telemetry;
        if (!p) return;
        var c = p.counters || {};
        sum.recorderLoss += (c.evicted_capacity || 0) + (c.evicted_age || 0) +
          (c.dropped_contention || 0) + (c.dropped_invalid || 0);
      });
    }
    for (var i = 0; i < selMsgState.history.length; i++) {
      var entry = selMsgState.history[i];
      var ev = (entry && entry.ev) || {};
      sum.events++;
      var rep = propRepresent(ev);
      if (rep === "attempt") sum.attempts++;
      else if (rep === "acknowledged") sum.acknowledged++;
      else if (rep === "duplicate") sum.duplicates++;
      else if (rep === "failed") sum.failed++;
      if (rep !== "stored" && rep !== "inserted") continue;
      // Storage or insertion observation: deduplicate the recording replica
      // through the established identity resolver and bucket it by the
      // event's authority classification (evaluated against the CURRENT
      // authority context — the same rules as every authority column).
      var rec = resolveIdentity(entry.identity);
      if (rec.status !== "exact" && rec.status !== "dns_alias") {
        sum.unresolved++;
        continue;
      }
      sum.storageReps[rec.canonical] = true;
      var auth = telClassifyAuthority(ev, telState.data && telState.data.authority);
      if (auth === "current") sum.currentReps[rec.canonical] = true;
      else if (auth === "historical") sum.historicalReps[rec.canonical] = true;
      else sum.unknownReps[rec.canonical] = true;
    }
    sum.storageCount = Object.keys(sum.storageReps).length;
    sum.currentCount = Object.keys(sum.currentReps).length;
    sum.historicalCount = Object.keys(sum.historicalReps).length;
    sum.unknownCount = Object.keys(sum.unknownReps).length;
    return sum;
  }

  // propRenderSummary renders the compact observed-event summary near the
  // topology. All dynamic values are escaped; nothing is implied beyond what
  // was recorded. Hidden when no message is selected.
  function propRenderSummary() {
    var el = document.getElementById("prop-summary");
    if (!el) return;
    var sum = propComputeSummary();
    if (!sum.available) {
      el.hidden = true;
      el.innerHTML = "";
      return;
    }
    var issues = [];
    if (!sum.seeded) issues.push("history not yet seeded from collected activity");
    if (sum.evicted > 0) {
      issues.push("browser-side history evicted " + sum.evicted +
        " event(s) under its bound");
    }
    if (sum.retrieving) issues.push("historical retrieval in progress");
    if (sum.historyNotRetrieved) {
      // The reproduced defect: with NO retrieval session the summary used to
      // report retrievalIncomplete=false — implying the collected history
      // was all there was. Unretrieved history is disclosed explicitly.
      issues.push("history has not been retrieved from server — observed events are NOT complete history (use Retrieve history)");
    } else if (sum.retrievalIncomplete) {
      issues.push("historical retrieval incomplete — counts cover collected history only");
      // Reuse the session's OWN accounting (the same logic the
      // selected-message panel renders): known membership-coverage gaps and
      // per-source terminal issues are disclosed, never swallowed.
      if (sum.membershipGaps.length > 0) {
        issues.push("membership coverage: " + sum.membershipGaps.join("; ") +
          " — the session's fixed source set cannot account for every member");
      }
      if (sum.retrievalIssues.length > 0) {
        issues.push(sum.retrievalIssues.join("; "));
      }
    }
    if (sum.recorderLoss > 0) {
      // Recorder loss: events the server-side recorders evicted or dropped
      // were never retained — the counts below cover what survived, never
      // what was lost before collection.
      issues.push(sum.recorderLoss + " event(s) were lost by server-side recorders (evicted or dropped) and are not in the counts");
    }
    if (sum.sourcesKnown && (sum.unavailableSources > 0 || sum.missingSources > 0)) {
      issues.push(sum.unavailableSources + " unavailable and " + sum.missingSources +
        " missing source(s) — their histories are not included");
    }
    var html = "";
    html += '<div class="prop-summary-title">Propagation summary — recorded observations' +
      ' for the selected message' +
      (sum.unresolved > 0 ? " (incl. " + sum.unresolved + " unresolved identity/identities)" : "") +
      '</div>';
    html += '<div class="prop-summary-row">' +
      '<strong>' + sum.storageCount + '</strong> replica(s) with recorded storage/insertion: ' +
      '<span class="prop-summary-auth prop-summary-current">' + sum.currentCount + ' current</span> · ' +
      '<span class="prop-summary-auth prop-summary-historical">' + sum.historicalCount + ' historical</span> · ' +
      '<span class="prop-summary-auth prop-summary-unknown">' + sum.unknownCount +
      ' unknown/no-context</span> — recorded observations, NOT verified current storage coverage' +
      '</div>';
    html += '<div class="prop-summary-row">Delivery attempts: <strong>' + sum.attempts +
      '</strong> · Acknowledgments: <strong>' + sum.acknowledged +
      '</strong> · Duplicate receptions: <strong>' + sum.duplicates +
      '</strong> · Failed deliveries: <strong>' + sum.failed + '</strong>' +
      ' <span class="prop-summary-note">(routine events are summarized, never implied as new insertions)</span>' +
      '</div>';
    if (issues.length > 0) {
      html += '<div class="prop-summary-row prop-summary-warning">⚠ History incomplete: ' +
        escapeHTML(issues.join("; ")) + '.</div>';
    }
    el.innerHTML = html;
    el.hidden = false;
  }

  function propRender() {
    var panel = document.getElementById("prop-panel");
    if (!panel) return;
    // Stage 3C.1 correction: the playback panel is ALWAYS visible in the Live
    // tab — playback controls remain visible before any message is selected
    // (this supersedes the earlier hide-the-panel-when-inactive behavior).
    // Controls that require a selected message are disabled; the speed
    // control stays visible and configurable.
    panel.hidden = false;
    var titleEl = document.getElementById("prop-title");
    var badge = document.getElementById("prop-mode-badge");
    if (!propState.active) {
      if (titleEl) {
        titleEl.textContent = "Propagation playback";
        titleEl.title = "";
      }
      if (badge) {
        badge.textContent = "NO MESSAGE SELECTED";
        badge.className = "prop-mode-badge";
      }
      propRenderControls();
      propRenderProgress();
      return;
    }
    if (titleEl) {
      titleEl.textContent = "Propagation playback — message " + propShortId(selMsgState.messageId);
      titleEl.title = selMsgState.messageId;
    }
    if (badge) {
      // Stage 3C.2: the badge names BOTH the presentation mode and the
      // playback driver, so the two orthogonal modes are never confused.
      var presText = propState.presentation === "propagation" ?
        "PROPAGATION" : "DETAILED TRAFFIC";
      badge.textContent = presText + " · " + (propState.mode === "replay" ?
        "REPLAY — historical snapshot" : "FOLLOW — new observations");
      badge.className = "prop-mode-badge" +
        (propState.mode === "replay" ? " replay" : "") +
        (propState.presentation === "detailed" ? " detailed" : "");
    }
    propRenderControls();
    propRenderProgress();
  }

  // propSetMode switches between follow and replay. Switching clears the
  // presented marks and starts a fresh run of the new mode (the replay mode
  // builds a NEW bounded snapshot — so events retrieved after an earlier
  // replay become available to the subsequent one).
  function propSetMode(mode) {
    if (!propState.active) return;
    if (mode !== "follow" && mode !== "replay") return;
    if (mode === propState.mode) return;
    propCancelTransient();
    propState.gen++;
    propState.mode = mode;
    propState.marks = [];
    propState.marksEvicted = 0;
    propState.queue = [];
    propState.queueSkipped = 0;
    propState.snapshot = [];
    propState.snapshotSkipped = 0;
    propState.cursor = 0;
    propState.currentText = "";
    propState.currentEntry = null;
    propState.summarizedCount = 0;
    propState.pauseReason = "";
    propState.playing = true;
    if (mode === "replay") {
      propBuildSnapshot();
      propRender();
      propRenderMarks();
      if (propState.snapshot.length > 0) {
        propPresentNext(true);
      } else {
        propState.playing = false;
        propState.pauseReason = "no retained events";
        propRender();
      }
      return;
    }
    propRender();
    propRenderMarks();
  }

  // propSetPresentation switches the PRESENTATION mode (Propagation default
  // vs Detailed traffic). The switch is presentation-only:
  //   - transient animation work is cancelled first (no stranded dwell
  //     timer or moving dot can outlive the switch, and the controls settle
  //     with the new presentation instead of an inconsistent state);
  //   - event collection, retained histories, retrieval cursors, authority
  //     information, and message state are never touched;
  //   - the follow queue, replay snapshot, cursor, dedup state, and rendered
  //     marks are PRESERVED — already-presented observations are not erased
  //     and pending observations are not lost by a presentation change;
  //   - a playing session reschedules its pending chain under the new
  //     presentation; a paused session stays paused with its reason visible.
  // propRefreshReplaySnapshot rebuilds the bounded replay snapshot IN PLACE
  // from the CURRENT selected-message history (Final Acceptance Corrections,
  // 2026-12-09). It is used when an explicit View-propagation / Retry action
  // must make newly retrieved history available in the prepared replay while
  // a replay session is already prepared but NOT actively playing (paused at
  // the start/end, or carrying a stale/empty snapshot from before the
  // retrieval). Semantics preserved:
  //   - an ACTIVELY PLAYING snapshot is NEVER mutated (propState.playing
  //     guard) — the bounded-snapshot semantics of an active replay stay
  //     intact; the next replay picks up the newer history;
  //   - speed, presentation mode, and dedup state are untouched (user
  //     preferences persist across selection changes);
  //   - the snapshot stays bounded (propBuildSnapshot enforces
  //     PROP_MAX_SNAPSHOT with explicit skip accounting).
  // Restarting playback after a refresh is the established behavior of
  // ENTERING replay mode (propSetMode) — the refresh presents the same
  // prepared replay from the beginning with the new snapshot.
  function propRefreshReplaySnapshot() {
    if (!propState.active || propState.mode !== "replay") return;
    if (propState.playing) return; // never mutate an actively playing snapshot
    propCancelTransient();
    propState.gen++;
    propState.marks = [];
    propState.marksEvicted = 0;
    propState.snapshot = [];
    propState.snapshotSkipped = 0;
    propState.cursor = 0;
    propState.currentText = "";
    propState.currentEntry = null;
    propState.summarizedCount = 0;
    propState.pauseReason = "";
    propBuildSnapshot();
    propRender();
    propRenderMarks();
    propState.playing = true;
    if (propState.snapshot.length > 0) {
      propPresentNext(true);
    } else {
      propState.playing = false;
      propState.pauseReason = "no retained events";
      propRender();
    }
  }

  function propSetPresentation(presentation) {
    if (presentation !== "propagation" && presentation !== "detailed") return;
    if (presentation === propState.presentation) return;
    propState.presentation = presentation;
    propCancelTransient();
    propRender();
    propRenderSummary();
    if (propState.active && propState.playing &&
        propState.timer === null && propState.raf === null) {
      propScheduleNext();
    }
  }

  function propPlay() {
    if (!propState.active) return;
    if (propState.mode === "replay" && propState.cursor >= propState.snapshot.length) {
      // An empty snapshot has no events to replay at all: restarting would
      // set playing=true and schedule no work, claiming a playback that is
      // not happening. The honest state stays non-playing and the
      // no-retained-events explanation remains visible.
      if (propState.snapshot.length === 0) {
        propState.playing = false;
        propState.pauseReason = "no retained events";
        propRender();
        return;
      }
      // An explicit Play after a completed replay restarts it from the
      // beginning (the snapshot itself is unchanged).
      propRestart();
      return;
    }
    propState.playing = true;
    propState.pauseReason = "";
    propRender();
    if (!propState.timer && propState.raf === null) {
      var pending = propState.mode === "replay"
        ? propState.cursor < propState.snapshot.length
        : propState.queue.length > 0;
      if (pending) propPresentNext(true);
    }
  }

  function propPause(reason) {
    propState.playing = false;
    propState.pauseReason = reason || "paused";
    propCancelTransient();
    propRender();
  }

  // propRestart restarts the replay from the beginning of the SAME bounded
  // snapshot (rebuild is an explicit mode action, never an unpredictable
  // change to an active replay).
  function propRestart() {
    if (!propState.active || propState.mode !== "replay") return;
    propCancelTransient();
    propState.gen++;
    propState.cursor = 0;
    propState.marks = [];
    propState.marksEvicted = 0;
    propState.currentText = "";
    propState.currentEntry = null;
    propState.summarizedCount = 0;
    propState.pauseReason = "";
    propState.playing = true;
    propRenderMarks();
    propRender();
    if (propState.snapshot.length > 0) propPresentNext(true);
  }

  function propSetSpeed(x) {
    var n = Number(x);
    if (!isFinite(n) || n <= 0) return;
    propState.speed = n;
    if (propState.timer) {
      // Reschedule a pending dwell at the new speed; presentation pacing
      // changes, observations and recorded timestamps never do.
      propClearTimer();
      propScheduleNext();
    }
    propRender();
  }

  // propSuspend cancels obsolete animations and timers when the document is
  // hidden or the topology leaves the view. Playback does NOT silently
  // auto-resume: the paused state and its honest reason stay visible, and
  // Play resumes explicitly.
  function propSuspend(reason) {
    propCancelTransient();
    if (!propState.active || !propState.playing) return;
    propState.playing = false;
    propState.pauseReason = reason;
    propRender();
  }

  // propLiveVisible reports whether the Live view is actually showing. The
  // automatic presentation chain (dwell timers and moving dots) must NEVER
  // run where the user cannot see it: selecting a message while Live is
  // hidden still COLLECTS bounded observations, but their presentation is
  // deferred until Live becomes visible again (propResumeDeferred).
  function propLiveVisible() {
    return activeTab === "live" && !document.hidden;
  }

  // propResumeDeferred resumes presentation of work queued while Live was
  // hidden. It acts ONLY on a session that is active, playing, and NOT
  // explicitly paused: the established "playback never silently auto-resumes"
  // rule is preserved (a pause or suspend reason is never silently cleared —
  // Play resumes explicitly). Bounded queue/snapshot state means the deferred
  // observations are still presented when the user returns to Live.
  function propResumeDeferred() {
    if (!propState.active || !propState.playing || propState.pauseReason) return;
    if (propState.timer !== null || propState.raf !== null) return;
    if (!propLiveVisible()) return;
    var pending = propState.mode === "replay"
      ? propState.cursor < propState.snapshot.length
      : propState.queue.length > 0;
    if (!pending) return;
    propScheduleNext();
  }

  // propAuthorityEqual compares two authority contexts by the fields the
  // classification rules use (never by object identity): the presentation
  // only needs to know whether the ESTABLISHED context changed.
  function propAuthorityEqual(a, b) {
    a = a || {};
    b = b || {};
    return (a.lifecycle_enabled === true) === (b.lifecycle_enabled === true) &&
      String(a.cluster_id || "") === String(b.cluster_id || "") &&
      String(a.epoch_id || "") === String(b.epoch_id || "");
  }

  // propReconcileAuthority re-derives the presentation state when the
  // established authority context changes: existing marks are reclassified
  // against the new context (propMarkAuth derives at render time, and
  // propRenderMarks redraws them), and the current-event description is
  // re-derived from the last presented entry — including while playback is
  // paused and when no new matching event arrives. The recorded event is
  // never rewritten: an event recorded under epoch e1 stays historical
  // evidence once the context becomes e2, and historical insertion is
  // never presented as current storage evidence.
  function propReconcileAuthority() {
    if (!propState.active) return;
    if (propState.currentEntry) {
      propState.currentEntry.text = propDescribe(propState.currentEntry);
      propState.currentText = propState.currentEntry.text;
    }
    propRenderMarks();
    propRenderProgress();
    // Authority buckets in the compact summary are evaluated against the
    // CURRENT authority context — reclassify them when the context changes.
    propRenderSummary();
  }

  // propSessionReset cancels everything and clears all bounded playback
  // state (selection change / deselection). The speed preference persists.
  function propSessionReset() {
    propState.gen++;
    propCancelTransient();
    propState.mode = "follow";
    propState.playing = false;
    propState.snapshot = [];
    propState.snapshotSkipped = 0;
    propState.cursor = 0;
    propState.queue = [];
    propState.queueSkipped = 0;
    propState.marks = [];
    propState.marksEvicted = 0;
    propState.presentedKeys = [];
    propState.presentedCount = 0;
    propState.summarizedCount = 0;
    propState.currentText = "";
    propState.currentEntry = null;
    propState.pauseReason = "";
    propRenderMarks();
  }

  // propPrepare is the AUTOMATIC preparation when a message is selected
  // (including after a successful submission): a fresh follow session, ready
  // to present newly collected observations as the existing polling captures
  // them.
  function propPrepare() {
    propSessionReset();
    propState.active = true;
    propState.playing = true;
    propRender();
  }

  // propOnLiveEvent enqueues one NEWLY captured selected-message event for
  // follow presentation. Only live collection enqueues: seeded history (at
  // selection) and retrieved older history (explicit retrieval) are not
  // "newly collected observations" — they are available through replay and
  // the event history instead. Bounded queue with explicit skip accounting.
  function propOnLiveEvent(identity, ev) {
    if (!propState.active || propState.mode !== "follow") return;
    var key = telEventKey(ev);
    if (propState.presentedKeys.indexOf(key) >= 0) return; // already presented
    propState.queue.push({ identity: String(identity || ""), ev: ev, key: key });
    while (propState.queue.length > PROP_MAX_QUEUE) {
      propState.queue.shift(); // bounded FIFO: oldest first
      propState.queueSkipped++;
    }
    if (propState.playing && !propState.timer && propState.raf === null) {
      // SCHEDULE, never present immediately: the rest of the current polling
      // batch may still be enqueuing in this same synchronous task (the whole
      // telemetry response merges in one callback), and presenting the first
      // enqueued event now would order it by ARRIVAL instead of by the
      // deterministic merge — a late-batch event with an earlier timestamp
      // would lose its rightful position. The scheduled chain presents the
      // merge head of the fully-enqueued batch, so presentation order depends
      // only on the merge, never on arrival order within a batch. A pending
      // timer or dot animation already chains the presentation.
      propScheduleNext();
    }
  }

  // propInitMotion tracks prefers-reduced-motion. Under the reduce
  // preference no moving dot ever runs (propAnimateDot declines); the same
  // observations are still presented step by step with the same descriptions
  // and final-state marks — a meaningful non-motion presentation.
  function propInitMotion() {
    if (typeof window.matchMedia !== "function") return;
    var mq;
    try {
      mq = window.matchMedia("(prefers-reduced-motion: reduce)");
    } catch (e) {
      return;
    }
    if (!mq) return;
    propState.reducedMotion = !!mq.matches;
    var onChange = function (e) {
      propState.reducedMotion = !!(e && e.matches);
      // A preference change cancels any in-flight dot animation — but it
      // must NEVER leave a stalled playing state (the reproduced defect:
      // both timer and frame cancelled while playing=true stranded the
      // queue). The presentation chain is rescheduled so playback either
      // continues meaningfully — under reduce: step-by-step presentation
      // without dots, with the same descriptions and final-state marks —
      // or settles into an accurate end state via propScheduleNext's own
      // replay-complete handling. A paused session stays paused.
      propCancelTransient();
      if (propState.active && propState.playing) {
        propScheduleNext();
      }
      propRenderProgress();
    };
    if (typeof mq.addEventListener === "function") {
      mq.addEventListener("change", onChange);
    } else if (typeof mq.addListener === "function") {
      mq.addListener(onChange);
    }
  }

  function propInit() {
    var panel = document.getElementById("prop-panel");
    if (!panel) return;
    propInitMotion();
    // Stage 3C.2: presentation-mode toggles (Propagation default vs Detailed
    // traffic). User preferences — operable before any selection, like speed.
    var propBtn = document.getElementById("prop-presentation-propagation");
    if (propBtn) {
      propBtn.addEventListener("click", function () { propSetPresentation("propagation"); });
    }
    var detailedBtn = document.getElementById("prop-presentation-detailed");
    if (detailedBtn) {
      detailedBtn.addEventListener("click", function () { propSetPresentation("detailed"); });
    }
    var followBtn = document.getElementById("prop-mode-follow");
    if (followBtn) followBtn.addEventListener("click", function () { propSetMode("follow"); });
    var replayBtn = document.getElementById("prop-mode-replay");
    if (replayBtn) replayBtn.addEventListener("click", function () { propSetMode("replay"); });
    var playBtn = document.getElementById("prop-play");
    if (playBtn) {
      playBtn.addEventListener("click", function () {
        if (propState.playing) propPause("paused by user"); else propPlay();
      });
    }
    var restartBtn = document.getElementById("prop-restart");
    if (restartBtn) restartBtn.addEventListener("click", propRestart);
    var speedSel = document.getElementById("prop-speed");
    if (speedSel) {
      speedSel.addEventListener("change", function () { propSetSpeed(parseFloat(speedSel.value)); });
    }
    propRender();
  }

  // --- Bounded public interfaces (Stage 3 preparation) ---------------------
  //
  // window.GossipGridTopology is the small, reusable TOPOLOGY-COORDINATE
  // interface prepared for Stage 3C (propagation animation). It exposes
  // snapshot copies of exactly what the renderer draws — the same
  // cvTopologyModel the SVG is built from — so an animation layer can place
  // overlays on real node coordinates without reimplementing or guessing the
  // layout. It deliberately exposes NO animation framework and no mutable
  // state: callers cannot move a node or change the layout through it.
  //
  // resolveIdentity is the same visualization identity resolver the Detail
  // column uses, so Stage 3C correlates events to topology nodes through one
  // contract instead of inventing a second one.
  window.GossipGridTopology = {
    apiVersion: 1,
    // nodes returns an independent snapshot of the rendered nodes in render
    // order: identity, x/y (SVG user units, centered at 0,0), radius,
    // stateKey, outcome, lifecycleState, isLocal, isObserver, selected.
    nodes: function () {
      return cvTopologyModel().nodes.map(function (n) {
        return {
          identity: n.identity, x: n.x, y: n.y, radius: n.radius,
          stateKey: n.stateKey, outcome: n.outcome,
          lifecycleState: n.lifecycleState, isLocal: n.isLocal,
          isObserver: n.isObserver, selected: n.selected
        };
      });
    },
    // positionOf returns {x, y} for one identity, or null when the identity
    // is not an EXACT rendered member of the current topology. It never
    // invents a position and never resolves by inference:
    //   - an unresolved identity (no membership identity, no established
    //     alias) returns null;
    //   - an AMBIGUOUS identity returns null even though its candidates are
    //     members — picking one would report a misleading position for an
    //     identity whose owner is not established;
    //   - an inherited Object.prototype key such as "constructor" or
    //     "__proto__" matches nothing, because membership is compared against
    //     the rendered node list rather than a prototype-bearing map.
    // An explicitly established alias may be resolved to its member identity
    // first via resolveIdentity() when a caller genuinely wants the member's
    // coordinate; this function reports the position of a RENDERED MEMBER.
    positionOf: function (identity) {
      var key = cvCanonicalKey(identity);
      if (key === "") return null;
      var nodes = cvTopologyModel().nodes;
      for (var i = 0; i < nodes.length; i++) {
        if (cvCanonicalKey(nodes[i].identity) === key) return { x: nodes[i].x, y: nodes[i].y };
      }
      return null;
    },
    // observer returns the identity the server reports as serving this view
    // ("" when unknown), and observerPosition its coordinate (null when the
    // observer is not a rendered member).
    observer: function () {
      var m = cvTopologyModel();
      return m.observer;
    },
    observerPosition: function () {
      var m = cvTopologyModel();
      for (var i = 0; i < m.nodes.length; i++) {
        if (m.nodes[i].isLocal) return { x: m.nodes[i].x, y: m.nodes[i].y };
      }
      return null;
    },
    // edges returns the observation relationships actually drawn: from the
    // observer to each successfully observed peer. Endpoints are identities,
    // so an animation layer never has to reverse-engineer them from geometry.
    edges: function () {
      var m = cvTopologyModel();
      var observer = null;
      for (var i = 0; i < m.nodes.length; i++) {
        if (m.nodes[i].isLocal) { observer = m.nodes[i]; break; }
      }
      if (!observer) return [];
      var out = [];
      m.nodes.forEach(function (n) {
        if (n.isLocal) return;
        if (n.outcome !== "observed") return;
        out.push({ from: observer.identity, to: n.identity, x1: observer.x, y1: observer.y, x2: n.x, y2: n.y });
      });
      return out;
    },
    // resolveIdentity resolves one recorded identity string against the
    // CURRENT membership vocabulary (see the resolver contract above). It
    // never mutates the recorded value and never invents a member.
    resolveIdentity: function (raw) {
      var r = resolveIdentity(raw);
      return {
        input: r.input, canonical: r.canonical, status: r.status,
        candidates: r.candidates ? r.candidates.slice() : []
      };
    },
    // categories lists the event-category vocabulary in display order.
    categories: function () { return TEL_CATEGORIES.slice(); }
  };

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
    // viewPropagation is the Messages-row entry point (select + navigate to
    // Live + bounded automatic retrieval). Behavioral tests exercise the ACTUAL
    // rendered button; this seam exists for targeted programmatic checks.
    viewPropagation: function (messageId) { selMsgViewPropagation(messageId); },
    // retrievalOutcome classifies the current retrieval state into the honest
    // outcome the Live disclosure renders (complete | partial |
    // budget_exhausted | request_failed | cancelled | unavailable | empty |
    // waiting | retrieving | not_retrieved | none), reading the same session
    // accounting as the Telemetry panel.
    retrievalOutcome: function () {
      var o = selMsgRetrievalOutcome();
      return { state: o.state, text: o.text, canContinue: o.canContinue, detail: o.detail || "" };
    },
    // autoRetrievalBounds reports the explicit outer bounds on one automatic
    // continuation run (action/request budget + elapsed-time budget).
    autoRetrievalBounds: function () {
      return { maxActions: selMsgAutoMaxActions(), budgetMs: selMsgAutoBudgetMs() };
    },
    // authorityClass classifies one event using the same rules as the
    // general telemetry panel.
    authorityClass: function (event) {
      return telClassifyAuthority(event, telState.data && telState.data.authority);
    }
  };

  // window.GossipGridPropagation is the Stage 3C playback interface: a
  // snapshot of the bounded playback state, the control operations, the
  // rendered-mark snapshot, and the deterministic step() seam the behavioral
  // suite uses instead of fragile wall-clock sleeps. It exposes NO mutable
  // internals: every return value is an independent copy.
  window.GossipGridPropagation = {
    apiVersion: 1,
    state: function () {
      return {
        active: propState.active,
        mode: propState.mode,
        // Stage 3C.2: the presentation mode ("propagation" default |
        // "detailed") — orthogonal to the follow/replay playback driver.
        presentation: propState.presentation,
        playing: propState.playing,
        speed: propState.speed,
        reducedMotion: propState.reducedMotion,
        messageId: selMsgState.messageId,
        cursor: propState.cursor,
        snapshotCount: propState.snapshot.length,
        snapshotSkipped: propState.snapshotSkipped,
        queueCount: propState.queue.length,
        queueSkipped: propState.queueSkipped,
        presentedCount: propState.presentedCount,
        summarizedCount: propState.summarizedCount,
        currentText: propState.currentText || "",
        pauseReason: propState.pauseReason
      };
    },
    // stats returns the bounded-resource accounting: the explicit bounds and
    // the current/skipped/evicted counts under them. Events skipped because
    // of playback resource limits are accounted here, never silently.
    stats: function () {
      return {
        bounds: {
          snapshot: PROP_MAX_SNAPSHOT,
          queue: PROP_MAX_QUEUE,
          marks: PROP_MAX_MARKS,
          dedupKeys: PROP_MAX_DEDUP
        },
        snapshotCount: propState.snapshot.length,
        snapshotSkipped: propState.snapshotSkipped,
        queueCount: propState.queue.length,
        queueSkipped: propState.queueSkipped,
        marksCount: propState.marks.length,
        marksEvicted: propState.marksEvicted,
        dedupKeyCount: propState.presentedKeys.length,
        presentedCount: propState.presentedCount,
        summarizedCount: propState.summarizedCount
      };
    },
    // marks returns an independent snapshot of the bounded mark records —
    // the representation, recorded endpoint identities, stream, seq, and
    // authority of every presented event that HAS a propagation
    // representation. The authority is DERIVED at call time from the
    // mark's immutable recorded context and the CURRENT authority context
    // (the same classification the drawing uses), never frozen at
    // presentation time. propRenderMarks DRAWS the records whose endpoints
    // still resolve against the current topology; records whose identities
    // no longer resolve are reconciled away from the drawing (the record is
    // kept for explicit accounting — the drawing never misrepresents).
    marks: function () {
      return propState.marks.map(function (m) {
        return {
          rep: m.rep, from: m.recIdentity, to: m.peerIdentity,
          stream: m.stream, seq: m.seq, auth: propMarkAuth(m),
          attempt: m.attempt, reason: m.reason
        };
      });
    },
    setMode: function (mode) { propSetMode(mode); },
    // setPresentation switches the presentation mode (Stage 3C.2):
    // "propagation" (default) summarizes routine attempts/acks/duplicates
    // instead of stepping them; "detailed" steps every recorded event.
    // Presentation-only — collection, histories, cursors, authority, and
    // message state are never modified.
    setPresentation: function (presentation) { propSetPresentation(presentation); },
    // summary returns an independent snapshot of the compact propagation
    // summary: observed-event counts derived from the selected-message
    // history, independent of presentation filters, with authority-aware
    // replica deduplication. available=false when no message is selected.
    summary: function () {
      var s = propComputeSummary();
      return {
        available: s.available,
        events: s.events,
        storageReplicas: s.storageCount,
        currentReplicas: s.currentCount,
        historicalReplicas: s.historicalCount,
        unknownReplicas: s.unknownCount,
        unresolved: s.unresolved,
        attempts: s.attempts,
        acknowledged: s.acknowledged,
        duplicates: s.duplicates,
        failed: s.failed,
        evicted: s.evicted,
        seeded: s.seeded,
        retrieving: s.retrieving,
        retrievalIncomplete: s.retrievalIncomplete,
        // History-accounting disclosure fields (Stage 3C.2 final-acceptance
        // correction): unretrieved history, the session's own membership-gap
        // and per-source issue accounting, and server-side recorder loss.
        historyNotRetrieved: s.historyNotRetrieved,
        retrievalIssues: s.retrievalIssues,
        membershipGaps: s.membershipGaps,
        recorderLoss: s.recorderLoss,
        unavailableSources: s.unavailableSources,
        missingSources: s.missingSources
      };
    },
    play: function () { propPlay(); },
    pause: function () { propPause("paused by user"); },
    restart: function () { propRestart(); },
    setSpeed: function (x) { propSetSpeed(x); },
    // step is the DETERMINISTIC presentation seam: it presents the next
    // pending event with its final visual state (no moving dot, no timers,
    // no wall-clock waiting) and returns the presentation description, or
    // null when nothing is pending. Automatic playback and step() share the
    // same presentation path, so what a test steps is exactly what a user
    // would see.
    step: function () {
      var entry = propPresentNext(false);
      return entry ? (propState.currentText || "") : null;
    }
  };

  // --- Tab navigation (Stage 3C.1) -------------------------------------------
  //
  // Four accessible tabs: Live, Messages, Telemetry, Diagnostics.
  // Tab switching preserves ALL application state: selections, drafts, telemetry
  // histories, playback preferences, topology viewport. No framework, no routing
  // dependency — pure native HTML, CSS, JavaScript.
  //
  // State preservation mechanism: DOM elements in inactive panels are hidden with
  // CSS (display:none via .tab-panel), NOT removed from the DOM. This preserves:
  //   - Selected message and selected replica (cvState.selected, selMsgState.messageId)
  //   - Unsubmitted message text (textarea.value)
  //   - Telemetry histories, retrieval sessions, filters, and cursors (telState, selMsgState)
  //   - Playback speed and mode (propState)
  //   - Topology zoom and pan (cvState.viewX, viewY, viewW, viewH)
  //   - Authentication and session renewal (unchanged; cookie polling continues)
  //
  // Animation rendering is paused while the Live tab is hidden to avoid unnecessary
  // work, but playback STATE and collection HISTORY are preserved. Topology geometry
  // remains valid when returning to Live because node positions are a pure function
  // of membership (identity-sorted order and count), not of visibility or viewport.

  var activeTab = "live";

  function switchTab(tabName) {
    if (tabName === activeTab) return;
    var leavingLive = activeTab === "live" && tabName !== "live";

    // Update tab button states and ARIA attributes.
    var tabs = document.querySelectorAll(".tab");
    tabs.forEach(function (tab) {
      var isActive = tab.id === "tab-btn-" + tabName;
      tab.classList.toggle("active", isActive);
      tab.setAttribute("aria-selected", isActive ? "true" : "false");
      tab.setAttribute("tabindex", isActive ? "0" : "-1");
    });

    // Update panel visibility. Panels are NOT recreated or destroyed — they are
    // simply hidden/shown via the active class, preserving all DOM state.
    var panels = document.querySelectorAll(".tab-panel");
    panels.forEach(function (panel) {
      var isActive = panel.id === "tab-" + tabName;
      panel.classList.toggle("active", isActive);
      if (isActive) {
        panel.removeAttribute("hidden");
      } else {
        panel.setAttribute("hidden", "");
      }
    });

    activeTab = tabName;

    // Stage 3C.1 lifecycle coordination:
    // - Leaving Live synchronously cancels obsolete animation work (the
    //   IntersectionObserver does the same asynchronously; the synchronous
    //   call closes the one-frame gap and the playback visibility guard in
    //   propScheduleNext/propPresentNext blocks any presentation meanwhile).
    if (leavingLive) {
      propSuspend("Live view hidden");
    }
    // - Re-arm (or clear) the SINGLE coordinated polling loop for the new
    //   tab. schedule() always clears any existing timer first, so tab
    //   changes can never create a second polling loop.
    if (cvState.pollSchedule) cvState.pollSchedule();
    if (tabName === "telemetry") {
      // Refresh telemetry immediately on entering the tab — one bounded
      // fetch through the existing overlap/ownership guards (not a second
      // loop); the periodic loop then keeps it meaningfully refreshed.
      telLoadTelemetry();
    }
    if (tabName === "live") {
      // Reconcile the preserved topology geometry against the now-visible
      // SVG, and resume any playback deferred while Live was hidden (only
      // for sessions that were not explicitly paused).
      cvReconcileViewport();
      propResumeDeferred();
    }
  }

  function initTabs() {
    var tabs = document.querySelectorAll(".tab");
    tabs.forEach(function (tab) {
      tab.addEventListener("click", function () {
        var tabName = tab.id.replace("tab-btn-", "");
        switchTab(tabName);
      });
      tab.addEventListener("keydown", function (e) {
        var tabsArr = Array.from(tabs);
        var idx = tabsArr.indexOf(tab);
        if (e.key === "ArrowRight" || e.key === "ArrowDown") {
          e.preventDefault();
          var next = tabsArr[(idx + 1) % tabsArr.length];
          next.focus();
          next.click();
        } else if (e.key === "ArrowLeft" || e.key === "ArrowUp") {
          e.preventDefault();
          var prev = tabsArr[(idx - 1 + tabsArr.length) % tabsArr.length];
          prev.focus();
          prev.click();
        } else if (e.key === "Home") {
          e.preventDefault();
          tabsArr[0].focus();
          tabsArr[0].click();
        } else if (e.key === "End") {
          e.preventDefault();
          tabsArr[tabsArr.length - 1].focus();
          tabsArr[tabsArr.length - 1].click();
        }
      });
    });
  }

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

    // Stage 3C.1: wire the live-view selected-message panel controls.
    var viewTelBtn = document.getElementById("live-view-telemetry");
    if (viewTelBtn) {
      viewTelBtn.addEventListener("click", function () {
        if (selMsgState.messageId) {
          // Navigate to Telemetry tab and ensure the selected message is visible.
          switchTab("telemetry");
          setTelemetryFilter(selMsgState.messageId);
        }
      });
    }
    var deselectBtn = document.getElementById("live-deselect");
    if (deselectBtn) {
      deselectBtn.addEventListener("click", function () {
        selMsgDeselect();
      });
    }
    // Live retrieval controls reuse the SAME session machinery as the
    // Telemetry Retrieve/Continue buttons — no separate retrieval logic.
    // "Retry"/"Retrieve history" starts a FRESH automatic run; "Continue"
    // RESUMES the existing session with automatic bounded continuation.
    var liveRetrieveBtn = document.getElementById("live-retrieve");
    if (liveRetrieveBtn) {
      liveRetrieveBtn.addEventListener("click", function () {
        if (selMsgState.messageId) selMsgAutoRetrieve(true);
      });
    }
    var liveContinueBtn = document.getElementById("live-continue");
    if (liveContinueBtn) {
      liveContinueBtn.addEventListener("click", function () {
        if (selMsgState.messageId) selMsgAutoRetrieve(false);
      });
    }

    // Initialize tab navigation (Stage 3C.1).
    initTabs();

    loadMessages();
    loadDiagnostics();
    setInterval(loadDiagnostics, DIAG_POLL_MS);
    initClusterView();
    telInit();
    // Stage 3C: wire the propagation playback controls (the panel starts
    // hidden and is prepared automatically when a message is selected).
    propInit();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
