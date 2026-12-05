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

  function loadMessages() {
    apiFetch("/api/messages?limit=50").then(function (res) {
      if (res.status === 503) {
        showBanner("error", "Service unavailable (the replica is not ready to serve messages).");
        document.getElementById("msg-count").textContent = "Unavailable";
        return;
      }
      if (!res.ok) {
        showBanner("error", "Failed to load messages (HTTP " + res.status + ").");
        return;
      }
      hideBanner();
      return res.json();
    }).then(function (data) {
      if (!data) return;
      var list = document.getElementById("msg-list");
      var empty = document.getElementById("msg-empty");
      var count = document.getElementById("msg-count");
      if (count) count.textContent = data.total + " message(s)";
      list.innerHTML = "";
      var msgs = data.messages || [];
      if (msgs.length === 0) {
        empty.hidden = false;
        return;
      }
      empty.hidden = true;
      msgs.forEach(function (m) {
        var li = document.createElement("li");
        var idEl = document.createElement("div");
        idEl.className = "msg-id";
        idEl.textContent = m.id;
        var bodyEl = document.createElement("div");
        bodyEl.className = "msg-body";
        bodyEl.textContent = m.body;
        var metaEl = document.createElement("div");
        metaEl.className = "msg-meta";
        var originSpan = document.createElement("span");
        originSpan.className = "msg-origin";
        originSpan.textContent = "from " + m.origin;
        metaEl.appendChild(originSpan);
        metaEl.appendChild(document.createTextNode(" · " + formatTime(m.created_at)));
        li.appendChild(idEl);
        li.appendChild(bodyEl);
        li.appendChild(metaEl);
        list.appendChild(li);
      });
    }).catch(function (e) {
      showBanner("error", "Network error: " + e.message);
    });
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
    var body = document.getElementById("msg-body").value.trim();
    if (!body) {
      showBanner("warn", "Message body must not be empty.");
      return;
    }
    var btn = document.getElementById("msg-submit");
    btn.disabled = true;
    var csrf = getCookie(CSRF_COOKIE);
    fetch("/api/messages", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-CSRF-Token": csrf
      },
      body: JSON.stringify({ body: body })
    }).then(function (res) {
      if (res.status === 401) { window.location.href = "/login"; return; }
      if (res.status === 403) {
        showBanner("error", "CSRF token missing or invalid. Refresh the page and try again.");
        btn.disabled = false;
        return;
      }
      if (res.status === 503) {
        showBanner("error", "Service unavailable: the replica is not ready to accept messages.");
        btn.disabled = false;
        return;
      }
      if (!res.ok) {
        return res.json().then(function (d) {
          showBanner("error", (d && d.error) || ("HTTP " + res.status));
        }).catch(function () {
          showBanner("error", "HTTP " + res.status);
        });
      }
      hideBanner();
      document.getElementById("msg-body").value = "";
      loadMessages();
    }).catch(function (e) {
      showBanner("error", "Network error: " + e.message);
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
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
