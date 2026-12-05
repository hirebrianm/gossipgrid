# Cluster Visualization and Observability (Milestone 6B — proposed design)

**Status:** Stage 1 implemented and locally tested, corrected after architect review, and
final-targeted corrections applied (2026-12-04); not cluster-verified and not marked fully
accepted. This document defines the design for a
cluster-wide view that composes per-replica diagnostics into a single operator-facing dashboard. It is
**not** a new authorization mechanism, **not** a new transport, and **not** a new synchronization
engine — it reuses the existing `GET /api/diagnostics` endpoint, the private peer
`GET /internal/status` endpoint, and the existing discovery snapshot.

## Stage 1 implementation notes (corrected after architect review, 2026-12-04)

Stage 1 is implemented and locally tested. This section is the authoritative description of the
shipped behavior; where a design section below describes a proposal that differs from what
shipped, this section prevails. Stage 1 has **not** been exercised in a live Kubernetes cluster
and is **not** marked fully accepted.

### Production wiring and identity

- `GET /api/clusterview` is registered by the production composition path (`cmd/gossipgrid`),
  not only by test fixtures. The browser never connects to peer mTLS endpoints directly; the
  web handler makes peer status requests server-side over mTLS using the existing
  `peertls.Client.GetStatus` method. The aggregator is fully initialized (peer client, discovery
  snapshot, identity suffix) before the handler is exposed, and no mutable closure capture
  crosses the handler boundary.
- The aggregator is registered **even when peer TLS is disabled**: local diagnostics remain
  available and every remote row reports `local_blocked` with an explicit reason. The cluster
  view never falls back to insecure HTTP.
- Three distinct identities are kept apart: the *logical pod identity* (short name such as
  `gossipgrid-1`, used for membership keys and display), the *dial address* of the peer
  endpoint, and the *certificate identity* — the full authorized DNS name built by
  `peertls.ExpectedPeerDNSIdentity(podID, identitySuffix)` (for example
  `gossipgrid-1.gossipgrid-headless.default.svc.cluster.local`). mTLS verification checks the
  certificate identity; the response never exposes certificate identities or dial addresses.
- Membership canonicalizes identities by stripping the configured identity suffix, so FQDN-style
  expected and discovered entries reconcile with short identities into a single row. A discovered
  host that is not a canonical GossipGrid certificate identity is never dialled and is reported
  `not_attempted` with a reason.

### Membership reconciliation

- The replica list is the **union** of the local replica, discovered peers, and expected
  (configured) identities, ordered deterministically: local first, then identities sorted.
  Discovery iteration order and observation completion order never affect the response.
- Each row carries a discovery state independent of observation outcome: `local`, `discovered`,
  `missing` (expected but not discovered — no dial address exists, outcome
  `missing_discovery`), or `unexpected` (observed but not expected). A failed status query never
  removes a discovered peer or changes its discovery state.
- **Standalone correctness (discovery off):** the default configuration uses the
  operating-system hostname as `NodeID`, `DiscoveryMode: off`, `ExpectedReplicas: 1`, and
  `StatefulSetName: gossipgrid`. With discovery off the StatefulSet ordinal list is a
  configuration default, not an observed membership statement: a standalone node represents the
  **actual local node**, never an invented missing Kubernetes ordinal (`gossipgrid-0`). The
  discovery package itself is unchanged — only the cluster view's interpretation of its snapshot
  is corrected. With discovery off and one expected replica the local node **is** the full
  expected membership (`expected_membership_known: true`).
- **Unknown vs confirmed unexpected membership:** `unexpected` is a confirmed statement and is
  only ever set when the expected set is established. When explicit expected identities are
  unavailable (discovery off with an unverifiable replica count, or no expected identities in the
  snapshot), a discovered member keeps the `discovered` state, is never marked unexpected, and
  the response reports `expected_membership_known: false`. Unknown membership never supports a
  positive cluster-wide conclusion.
- **Membership cap:** at most 64 membership rows (`maxMembershipRows`) are rendered and observed
  per aggregation — a documented practical maximum that comfortably exceeds the 25-node
  verification fixture. Truncation is deterministic (the local observer is always retained
  first, then identity order), and every omitted member is explicitly accounted for by
  `omitted_member_count`; the aggregation is marked partial and no positive cluster-wide
  consistency conclusion is possible. Omitted membership is never silently hidden: the UI warns
  that the diagram does not show the entire cluster. The `expected_identities` list contains
  only expected identities among the retained rows, in the same deterministic order. It is
  omitted when expected membership is unknown. The configured `expected_replicas` count is
  not truncated.

### Observation outcomes and uncertainty

Eight explicit outcomes, never collapsed into a single "unreachable" bucket: `observed`,
`unreachable`, `incomplete`, `peer_rejected`, `local_blocked`, `invalid_response`,
`not_attempted`, `missing_discovery`.

- `unreachable` counts **confirmed network/transport failures only**.
- `unavailable_count` covers `peer_rejected`, `invalid_response`, `incomplete`, `local_blocked`,
  and `not_attempted` — everything meaning "this peer could not be observed" without proving it
  is offline. `missing_count` covers expected replicas with no discovery information.
- `peer_rejected` exposes only the HTTP status code; raw remote response bodies are never
  included in the response.
- Every non-`observed` row carries a bounded, sanitized `diagnostic_reason` (at most 160 runes,
  control characters stripped, whitespace collapsed, ellipsis on truncation).
- **A successful observation clears the obsolete pre-observation diagnostic.** A replica that was
  initialized with a "not attempted" reason (request cancelled or budget exhausted before
  dispatch) and then successfully observed reports `observed` with an empty `diagnostic_reason`:
  it can never simultaneously claim that observation was not attempted. The peer's own separately
  reported reason is preserved in `remote_reason` and is never confused with the local diagnostic.
- `metadata_present` describes **actual cluster/epoch authority metadata** presence. A successful
  response carrying only a lifecycle state string does not make metadata present.
- The response carries `partial_aggregation: true` whenever not every member was observed; the
  UI shows an in-flow (non-obstructing) warning rather than a blocking overlay.

### Epoch consistency

`epoch_consistency` is one of `consistent`, `mismatch`, `unknown`, `not_applicable`:

- `consistent` requires lifecycle enabled, complete discovery, an **established** expected
  membership, every member observed **including the local observer**, valid cluster **and** epoch
  metadata on every observed row (the local observer included — complete remote observations
  never establish consistency when local authority metadata is absent), no unexpected members, no
  truncated membership, and a **stable local authority observation** across the aggregation.
- The local authority context (lifecycle enforcement, authorization decision, cluster ID, epoch
  ID, generation) is captured **before and after** the remote aggregation from one coherent
  in-process snapshot. If it changed, became invalid, or cannot be established during the
  aggregation, the result is `unknown` — an unsupported positive result is never reported. The
  same coherent snapshot feeds the local diagnostics and the lifecycle-readiness decision.
- `mismatch` is reported **only** from validated contradictory cluster/epoch pairs.
- A rejected envelope, missing metadata, an incomplete or failed observation, stale discovery,
  uncertain expected membership, or truncated membership yields `unknown` — never `mismatch`.
  A 409 is not interpreted as confirmed epoch divergence without validated evidence.
- With lifecycle enforcement disabled locally the indicator is `not_applicable`, not
  `consistent`.
- The assessment is a **time-bounded observation**, not an atomic distributed snapshot: the
  before/after authority comparison bounds what the aggregation can claim, but the result always
  remains an observation over a bounded window.

### Lifecycle versus effective readiness

- The local row separates lifecycle authorization (`lifecycle_authorized`) from effective
  application readiness (`ready` = lifecycle authorization **and** the initial-sync barrier,
  mirroring the `/readyz` decision), with `initial_sync_known` / `initial_sync_complete` /
  `initial_sync_expected` reported independently.
- Remote rows: `ready` is always unknown (`null`) because the peer `/internal/status` endpoint
  does not carry the remote initial-sync barrier; absent remote readiness fields are *unknown*,
  never *known false*. `lifecycle_authorized` is reported only when the peer actually reported
  readiness. `metadata_present` says whether a successful observation carried any lifecycle
  metadata.
- `ready_count` counts rows whose lifecycle state is exactly `READY`; `DEGRADED` never counts as
  ready. Generation `0` means unknown and is omitted from the JSON.

### Resource bounds and overload behavior

- The aggregation budget (9 s — deliberately below the public HTTP server's 10 s `WriteTimeout`
  so the JSON response always retains response-writing budget) starts **before** admission to
  aggregate work, so queued work can never escape the budget. The server-wide timeout is not
  raised.
- At most 2 aggregations run simultaneously; a third request is rejected promptly with HTTP 503
  (busy) — there is no waiting queue.
- At most 5 peer status requests are in flight **process-wide** (a semaphore shared across
  aggregations), served by a bounded worker pool — never one goroutine per discovered peer. The
  job channel and the replica slice are bounded by the membership cap (64 rows), not by the raw
  discovered-and-expected set: each dispatched job owns exactly one replica row and its worker
  applies the result directly to that row, so there is no result channel. Membership
  reconciliation itself still scans, deduplicates, and sorts the full discovery snapshot
  before applying the row cap.
- **Application shutdown cancels in-flight aggregation.** `ClusterViewAggregator.Shutdown()` is
  called when the application shuts down; in-flight aggregations are cancelled promptly and
  return their explicit partial results. HTTP graceful-shutdown semantics are unchanged: the
  public server still gives in-flight requests their configured grace period.
- Per-peer timeout 3 s. On cancellation, shutdown, or budget exhaustion every worker terminates
  and the partial results collected so far are preserved, with `not_attempted` / `incomplete`
  outcomes and reasons for the omitted work. No retries and no background work outlive the
  request.
- The per-peer and aggregation timeouts are immutable per-instance fields, so concurrent
  aggregations share no mutable timeout state (verified under the race detector).

### Frontend behavior

- Adaptive circular native-SVG topology: the radius scales with member count (no fixed cap) with
  a minimum neighbour spacing, and fit-to-content framing; 3, 5, 7, 10, 25, and 27 replicas all
  frame without breakage. Positions are identity-based and stable across refreshes; the selection
  survives a refresh and clears safely when the member disappears.
- Interaction: click or Enter/Space to select with focus retained; pointer-drag to pan (a drag
  never counts as a click); wheel and +/− buttons to zoom; "Fit view" reframes the current
  membership.
- **Pointer capture is deferred until a real drag begins.** Capturing the pointer immediately on
  pointerdown retargets every subsequent pointer event (and the click that follows) to the SVG
  element, so a physical click on a node would never reach it. Capture now starts on the first
  movement beyond the drag threshold: a normal physical-style click keeps its natural targeting
  and selects the node, while a drag pans and never selects. This is verified with **real Chrome
  DevTools Protocol mouse input** (`Input.dispatchMouseEvent` — trusted pointerdown/pointermove/
  pointerup/click with the browser's own hit-testing), not synthetic DOM event dispatch.
- **Initial-load feedback is honest:** before the first successful snapshot the loading overlay
  is visible while the fetch runs, and a failed initial load never claims that a previous
  snapshot is being displayed — the overlay states the failure and retry remains available
  (Refresh control plus polling). Only after a snapshot exists does a refresh failure warn
  "Showing last snapshot."
- Refresh lifecycle: no overlapping requests (an in-flight request guards new ones), stale
  responses are aborted or sequence-guarded, the last good snapshot is retained and marked stale
  on refresh failure, and auto-polling (default 15 s, toggleable) pauses while the tab is hidden
  or the topology panel is out of view.
- Login: the error banner is an accessible `role="alert"` region that shows on failure, clears
  stale text before a retry, duplicate submissions are guarded, and the submit button is
  restored after unsuccessful attempts.
- All remote strings are rendered as text, never HTML; identity tooltips expose the full identity.

### Testing and verification coverage

- Backend semantic regressions: certificate-identity mapping (FQDN expected/local/peer entries
  canonicalize; short identities never appear in responses), outcome taxonomy and count classes,
  membership ordering and discovery-state independence, the eight epoch-consistency cases,
  readiness semantics, and reason sanitization.
- Final-correction regressions: successful observation clears the obsolete not-attempted
  diagnostic while preserving the peer's own reason; `metadata_present` requires actual
  cluster/epoch metadata; a real `discovery.Manager` in the default standalone configuration
  (off mode, one expected replica, unrelated hostname) yields exactly one row for the actual
  local node with no invented ordinal; unknown expected membership is never reported as confirmed
  unexpected membership; epoch consistency requires local authority metadata and a stable
  authority observation across the aggregation (changed / invalidated / unestablishable →
  unknown); oversized membership is capped, deterministically ordered, explicitly accounted for,
  and never yields a positive conclusion; application shutdown cancels in-flight aggregation with
  explicit partial results and worker termination.
- Resource-bounds regressions: busy rejection and 503, process-wide peer-request limit,
  cancellation with worker termination (goroutine count returns to baseline), per-peer timeout
  partial results, budget-exhaustion representation, and concurrent-aggregation safety — all
  race-detector clean.
- Production wiring: a real-mTLS regression in `cmd/gossipgrid` exercises the actual
  `peertls.Client.GetStatus` transport with the production identity mapping, plus a negative
  control proving the full certificate identity (not the short logical identity) is required.
- Frontend behavioral tests execute the real `app.js` in headless Chrome over the DevTools
  protocol with zero npm dependencies (prerequisites: Node ≥ 22 and a Chrome/Chromium binary,
  overridable via `CHROME_PATH` / `GOSSIPGRID_CHROME`; the suite skips with an explicit reason
  when either is missing). Twenty-four scenarios cover login feedback and duplicate-submission
  guarding, rendering and legend, layout adaptation and fit, identity-stable positions, missing
  and blocked replicas, degraded coloring, selection preservation, keyboard access, explicit
  unknown rendering, partial/stale warnings, refresh-failure snapshot retention, overlapping
  request prevention, pan/zoom/fit, untrusted-string safety, hidden-tab polling pause, and —
  with real CDP mouse input — a physical-style click selecting a node through the full
  pointerdown/pointerup/click sequence, a real drag panning without selecting, honest initial
  HTTP-error feedback (never claiming a previous snapshot), and the initial loading state being
  visible and dismissable. Source-text frontend assertions were removed.
- Visual acceptance: ten screenshots of the real embedded static assets rendered against
  clearly-labelled **synthetic fixture data** (never live Kubernetes observations), captured
  under the work directory and inspected individually.
- **Not verified:** live Kubernetes rendering of the cluster view. No in-cluster acceptance is
  claimed for Stage 1.

## Motivation

Milestone 6 (the browser UI) provides a **per-replica** diagnostics panel: a single pod's node ID,
lifecycle state, peer list, message count, credential state, and FIPS state. For a five-replica
cluster, an operator must open five separate browser sessions (one per pod) to assemble the full
cluster picture. There is no way to see, from a single view:

- Which replicas are `READY`, which are `SYNCING`, and which are `RECOVERY_REQUIRED`.
- Whether the cluster is in a single epoch or split across epochs (a stale-epoch pod would be
  invisible to per-replica views that do not compare epoch IDs).
- Which replicas have completed their initial sync barrier (M7A) or are still missing peers.
- The convergence state: are all replicas reporting the same message count, or is one lagging?
- The discovery snapshot: is the local replica seeing all five peers, or is discovery stale?

Milestone 6B adds a **cluster view** page to the existing browser UI that aggregates this information
from all reachable replicas. It is an **observability** feature: it reads existing endpoints and
renders a composed view. It does not write, reset, or modify any replica state.

## Design

### Data sources (all existing, no new endpoints)

The cluster view composes three existing data sources:

1. **Local replica diagnostics** — `GET /api/diagnostics` (already authenticated, already exposed
   in the M6 UI). Provides the local node ID, version, FIPS state, lifecycle state, genesis
   status, initial sync barrier state, peer list, peer mTLS state, and credential state.

2. **Remote peer status** — `GET /internal/status` on each reachable peer (the existing private peer
   endpoint, already used by the M4A/M5A peer client). The `peertls.Client` already has a
   `GetStatus` method (added in M4A). Each peer's status response (`PeerStatusInfo`) carries the
   pod identity, node ID, version, certificate fingerprint, lifecycle state, readiness,
   bootstrap-source eligibility, diagnostic reason, and (when lifecycle is enabled) the epoch
   envelope headers (cluster ID, epoch ID, generation). A lifecycle-enabled client validates the
   response envelope before accepting the status.

   **Currently available vs proposed telemetry:** The existing `PeerStatusInfo` struct does
   **not** include message counts or initial-sync progress. Those fields are proposed for the
   M6B Stage 2 telemetry foundation (observed application events with source identity and
   event sequencing). The Stage 1 data model below distinguishes between data that is
   currently available from `PeerStatusInfo` and data that will require the Stage 2 telemetry
   infrastructure.

3. **Discovery snapshot** — the local replica's discovery manager `Snapshot()` (already available
   in the M6 diagnostics). Provides the list of expected peers (hostname, identity, state) and
   whether the snapshot is stale (DNS mode) or fixed (static mode).

### Aggregation protocol

The cluster view page (rendered by the local replica's web handler) performs the following:

1. Read the local diagnostics (in-process; no network).
2. For each peer in the discovery snapshot (excluding self), issue `GET /internal/status` over mTLS
   using the existing `peertls.Client.GetStatus` with the full authorized certificate identity.
   Each request is bounded by a 3 s per-peer timeout and a 9 s total aggregation budget that
   starts before admission (below the 10 s server `WriteTimeout`). Failure modes are classified,
   not collapsed: a transport failure is `unreachable`; a non-success HTTP status is
   `peer_rejected` (status code only); a timeout or cancellation mid-flight is `incomplete`; a
   local authorization block or disabled peer TLS is `local_blocked`; an undecodable or
   TLS-verification failure is `invalid_response`; work omitted by budget or cancellation is
   `not_attempted`; an expected replica with no discovery information is `missing_discovery`.
   None of these is an error for the page as a whole: the response always carries the partial
   membership with explicit outcomes.
3. Compose a **cluster state document** (a new `ClusterView` struct, see below) from the local
   diagnostics and the remote peer status responses.
4. Render the cluster view in the browser.

The aggregation is **eventual and bounded**: it does not block the web handler indefinitely, does not
retry beyond the per-peer timeout, and does not persist anything. A refresh (page reload or a
bounded auto-refresh, e.g. every 15 seconds) re-issues the peer status requests. The view reflects
the state **at the moment of aggregation**, not a continuous stream.

### Cluster state document (`GET /api/clusterview`)

The implemented response is a single JSON document. Identities in the document are the stable
**logical** replica identities (short pod names); certificate identities and dial addresses are
never exposed. Uncertain values are omitted rather than defaulted, and the presence flags state
whether a field was actually reported. Example (static discovery, one expected replica not
discovered, so the aggregation is partial):

```json
{
  "cluster_id": "cluster-1",
  "epoch_id": "epoch-1",
  "observer_id": "gossipgrid-0",
  "observer_node_id": "node-0",
  "observer_version": "v0.1.0-alpha.8",
  "lifecycle_enabled": true,
  "lifecycle_state": "READY",
  "lifecycle_authorized": true,
  "ready": true,
  "readiness_known": true,
  "initial_sync_known": true,
  "initial_sync_complete": true,
  "initial_sync_expected": 4,
  "discovery_mode": "static",
  "discovery_stale": false,
  "discovery_complete": true,
  "discovery_last_updated": "2026-12-04T11:59:00Z",
  "expected_replicas": 5,
  "aggregated_at": "2026-12-04T12:00:01Z",
  "ready_count": 4,
  "observed_count": 4,
  "unreachable_count": 0,
  "unavailable_count": 0,
  "missing_count": 1,
  "discovered_peer_count": 3,
  "partial_aggregation": true,
  "epoch_consistency": "unknown",
  "replicas": [
    {
      "identity": "gossipgrid-0",
      "node_id": "node-0",
      "is_local": true,
      "is_expected": true,
      "discovery_state": "local",
      "observation_outcome": "observed",
      "lifecycle_state": "READY",
      "lifecycle_authorized": true,
      "ready": true,
      "metadata_present": true,
      "cluster_id": "cluster-1",
      "epoch_id": "epoch-1",
      "version": "v0.1.0-alpha.8",
      "cert_fingerprint": "a1b2c3d4e5f6",
      "observed_at": "2026-12-04T12:00:01Z"
    },
    {
      "identity": "gossipgrid-4",
      "is_local": false,
      "is_expected": true,
      "discovery_state": "missing",
      "observation_outcome": "missing_discovery",
      "diagnostic_reason": "replica is expected but not discovered; no dial address available",
      "metadata_present": false
    }
  ]
}
```

Field semantics:

- `lifecycle_authorized`, `ready`, and `bootstrap_source_eligible` are tri-state: absent means
  unknown. For remote rows `ready` is always absent (the peer endpoint carries no initial-sync
  barrier); the local row carries effective readiness.
- `readiness_known`, `initial_sync_known`, and `metadata_present` state whether a value was
  actually reported, so "absent" is never read as "false".
- `generation` is omitted when unknown (`0` means unknown, never a real generation).
- `unreachable_count` counts confirmed transport failures only; `unavailable_count` covers the
  other could-not-observe outcomes; `missing_count` covers expected replicas with no discovery
  information. `ready_count` counts `READY` lifecycle states only.
- `replicas` is deterministically ordered (local first, then identity); discovery state and
  observation outcome are independent fields.
- Message counts and remote initial-sync progress are M6B Stage 2 telemetry and are intentionally
  absent from this schema; the proposed Stage 2/3 fields of the earlier design draft are not part
  of the Stage 1 response.

### Web UI

The cluster view is a section of the existing browser UI. As implemented in Stage 1 it renders:

- A **summary bar**: observer identity, epoch envelope with its consistency assessment, discovery
  mode with discovered/expected counts and last-update time, outcome-classified counts (`READY`,
  observed, unreachable, unavailable, missing), aggregation timestamp, and inline Partial / Stale
  markers.
- An **adaptive native-SVG topology**: one node per membership row, colored by lifecycle state or
  observation outcome (local blue; READY green; SYNCING/DEGRADED amber; RECOVERY_REQUIRED red;
  unreachable/incomplete slate; locally blocked violet; rejected/invalid orange; observed with
  unknown state gray; not observed/missing pale gray), dashed edges from the observer to the peers
  it actually observed (observation edges are status observations, not gossip traffic), and
  identity labels. The circle radius scales with member count and the diagram frames to content.
- A **detail panel** for the selected replica: identity, node ID, local/expected/unexpected flags,
  discovery state, observation outcome with sanitized reason, lifecycle state, lifecycle
  authorization, effective readiness, bootstrap source eligibility, metadata presence, epoch
  envelope, version, certificate fingerprint, and observation timestamp. Unknown values render as
  explicit "unknown", never guessed.
- A **legend** mapping colors to lifecycle states and observation outcomes.
- A message-count **convergence indicator** remains a Stage 2 deliverable (message counts are not
  in `PeerStatusInfo`); Stage 1 shows no convergence badge, and any future one stays a labelled
  heuristic, not a proof of convergence (see the M4C limitations).

The page uses the same vanilla JS / embedded Go template pattern as the existing M6 UI. No
frontend build pipeline, no external assets, no CDN.

### Authentication and authorization

The cluster view page is served on the **public** web router (port 8080) under the existing M6
authentication (single-administrator password, session-bound CSRF). It does **not** expose the
private peer endpoints directly to the browser; instead, the **web handler** (on the local replica)
makes the peer status requests server-side over mTLS and returns the composed `ClusterView`
as JSON. The browser never connects to peer mTLS endpoints.

The peer status requests are **read-only**: `GET /internal/status` returns a status snapshot and
does not mutate state. The existing M5A admission check for the status endpoint (which requires
the requesting peer to carry a valid epoch context when lifecycle is enabled) still applies: the
local replica's `peertls.Client` carries its own epoch context, and a peer that rejects the
request (for example 409 or 503) is reported as `peer_rejected` with the HTTP status code only:
the peer is alive, it rejected the request, and this is neither evidence of an offline peer nor
of epoch divergence.

### What is NOT in scope for 6B

- **No new transport.** The cluster view reuses the existing `peertls.Client` and the existing
  `GET /internal/status` endpoint. No new peer-to-peer protocol, no new multiplexing.
- **No new authorization.** The cluster view does not grant any new privilege. It reads the same
  data the existing diagnostics and peer status endpoints already expose. A `SYNCING` replica
  cannot access the cluster view (the M6 web handler is only registered when the replica is
  ready, or the web router is configured to require authentication regardless of lifecycle
  state — the cluster view does not change this).
- **No write path.** The cluster view does not expose any mutation endpoint. It is read-only
  observability.
- **No metrics export.** Prometheus `/metrics` endpoints, OpenTelemetry, or structured log
  aggregation are **not** part of 6B. They are a candidate for Milestone 9 (the
  resilience/security lab, which includes metrics as a deliverable).
- **No continuous streaming.** The cluster view is a bounded, on-demand aggregation. It does not
  push updates via WebSocket or Server-Sent Events. A page reload or a bounded auto-refresh
  (15 seconds, implemented in vanilla JS with `setTimeout`) is the update mechanism.
- **No Kubernetes API integration.** The cluster view uses the application's own discovery
  snapshot and peer status, not the Kubernetes API. It works identically in local development
  (static discovery) and in-cluster (DNS discovery).

### M6B feature stages (approved roadmap)

M6B is delivered in four feature stages. Each stage has dependencies, deliverables, and
measurable acceptance criteria. The existing Go web infrastructure, embedded assets, vanilla JS,
and native SVG are used throughout. Bounded polling is acceptable; WebSockets, SSE, external
observability systems, frontend frameworks, and Kubernetes API access are **not** required. The
visualization must support both lifecycle-enabled and lifecycle-disabled operation.

**Visual design:** the native SVG visualization must reuse the color and state conventions
defined in [visual-design.md](visual-design.md) — the same semantic accent palette, shape
conventions, and state-color mapping used across the Mermaid diagram set. This ensures an
operator reads the live cluster view with the same mental model as the static diagrams. The
visual design document is the reference; no redesign or new palette is introduced by M6B.

#### Stage 1 — Cluster status and interactive topology

- **Depends on:** M6 (web UI, authentication), M4A (peer status endpoint), M5A (lifecycle state
  machine, epoch fencing).
- **Deliverables:** Authenticated cluster-wide diagnostics endpoint (`GET /api/clusterview`);
  interactive native SVG topology (clickable nodes, hover tooltips, drag-to-pan); observed
  discovery and reachability per peer; readiness and lifecycle state per replica; epoch
  consistency indicator (all reachable replicas in the same cluster/epoch); diagnostic
  uncertainty indicators (unreachable peers, stale discovery, missing metadata).
- **Dynamic cluster topology requirement:** The visualization must render a **dynamic cluster
  topology based on actual observed membership**, not a fixed five-node layout. Five nodes are a
  verification configuration, not a fixed visualization constraint. The topology must support
  variable node counts (any configured replica count), adaptive positioning that adjusts to the
  number of nodes present, live membership changes (a replacement pod appearing in discovery
  after discovery reports it; an unreachable node remains visible with its last known identity
  and an unreachable or stale indication; remove nodes only when membership evidence supports
  removal), stable visual identities
  where practical (a node's position and color are preserved across refreshes when its identity
  is unchanged), and clear distinction between **expected** (configured but not yet observed),
  **discovered** (observed in the discovery snapshot), **reachable** (responded to the peer
  status request), and **READY** (lifecycle state is READY) replicas.
- **Acceptance criteria:** A browser operator sees the observed replicas and known expected identities (not a fixed
  count of five) in a single view with correct lifecycle states; an unreachable peer is shown
  as grey with an error reason (not omitted); epoch mismatch across replicas is visible; the
  view refreshes via bounded polling (≤ 15 s) without blocking the web handler; no peer data
  is fabricated — a field is shown as "unknown" when the peer did not report it. The topology
  adapts to a different node count (e.g. 3, 7, or 10 replicas) without layout breakage; a
  replacement pod appears in the topology on refresh after discovery reports it; stable visual
  identities are preserved across refreshes for unchanged nodes. The existing aggregation,
  data model, tests, template, and wiring design (documented above) are implementation tasks
  within this stage.

#### Stage 2 — Native telemetry foundation

- **Depends on:** Stage 1 (the cluster view page and its data model).
- **Deliverables:** Bounded, concurrency-safe in-memory event buffers (ring buffer or
  bounded slice with atomic counters) per replica; actual observed application events
  (message received, message inserted, anti-entropy batch committed, bootstrap batch
  committed, lifecycle state transition) with timestamps, event sequence numbers, and source
  identity (node ID); dropped-event accounting (total dropped since startup, per-event-type
  counters); bounded collection (the telemetry must not block or interfere with replication
  correctness — a slow consumer is dropped, not queued unboundedly); slow-consumer handling
  (when the buffer is full, new events are dropped and the counter increments, no back-pressure
  on the replication path); authenticated read-only access (telemetry is served under the
  existing M6 authentication); explicit resource budgets (max buffer size, max event size,
  max retention window — all configurable and bounded); graceful degradation (when telemetry
  is unavailable or the buffer is full, the UI shows "telemetry unavailable" rather than
  fabricating data).
- **Acceptance criteria:** No event buffer exceeds its configured size under sustained load;
  dropped-event count is accurate (unit test: fill the buffer, verify the drop counter);
  no message bodies or credentials are ever included in telemetry events (code review +
  static analysis); the replication path's p99 latency is not measurably degraded by telemetry
  collection (benchmarks before/after); the UI correctly shows dropped events and "unknown"
  when data is unavailable.

#### Stage 3 — Replication visualization

- **Depends on:** Stage 2 (the telemetry event buffers and event types).
- **Deliverables:** Visualization of actual gossip message propagation (which peer sent
  which message to which peer, observed via telemetry events); anti-entropy reconciliation
  and transfer (inventory page fetched, message batch committed, cursor advanced — all from
  actual observed events, not inferred); bootstrap progress (batch committed, page completed,
  remaining pages); baseline installation (records installed, conflicts, expirations);
  convergence evidence (per-replica message counts from Stage 2 telemetry, with explicit
  "not a proof of convergence" caveat).
- **Acceptance criteria:** Every visualized event traces to an actual telemetry record (no
  fabricated or inferred events); equal message counts across replicas are shown as a
  heuristic with an explicit "not a proof of convergence" label (ID-only anti-entropy cannot
  detect same-ID content divergence); the bootstrap progress view shows the actual
  FetchBootstrapBaseline result (inserted, already-present, expired, conflict counts); the
  visualization works identically when lifecycle is disabled (no lifecycle-specific fields
  are required).

#### Stage 4 — Lifecycle and resilience visualization

- **Depends on:** Stage 3 (the replication visualization and telemetry), M5B (lifecycle
  metadata, bootstrap admission — Stage 2 minimum for the visualization to be meaningful).
- **Deliverables:** Lifecycle transition visualization (state changes over time, with
  timestamps and reasons from telemetry); epoch/authority transitions (epoch change
  observed, binding accepted, authorization revoked); failure and replacement (a replica
  becomes unreachable, a replacement pod appears in discovery); recovery (a
  RECOVERY_REQUIRED replica transitions back to READY after operator action);
  retention and expiration (messages expired by retention TTL, shown with the threshold);
  integration with planned M9 resilience experiments (the visualization serves as the
  operator-facing dashboard for fault-injection experiments: pod loss, partition, network
  impairment).
- **Acceptance criteria:** Every lifecycle state transition is visualized with its timestamp
  and reason (from telemetry, not inferred); epoch change is visible (the epoch consistency
  indicator flips from green to red); a replacement pod after pod loss is visible in the
  topology within one polling interval; the retention/expiration view shows the actual
  ExpirationThreshold and the count of expired records; the visualization degrades gracefully
  when lifecycle is disabled (lifecycle-specific panels are hidden, not shown as "unknown").

### Dependencies

- **M6** (browser UI, authentication) — the cluster view extends the existing web handler and
  reuses its authentication.
- **M4A** (peer status endpoint) — `GET /internal/status` must exist and be reachable over mTLS.
- **M5A** (lifecycle state machine, epoch fencing) — the cluster view displays lifecycle state
  and validates the epoch envelope on peer status responses (already implemented in the
  `peertls.Client`).
- **M5B Stage 2** (bootstrap admission) — **not** a dependency. The cluster view does not
  interact with bootstrap; it is pure observability.
- **M7A** (Kubernetes deployment) — the cluster view works in the staging cluster without any
  additional configuration; no new Helm values are required.

## ADR

See [ADR-0004: Cluster view as a composed read-only aggregation](decisions/0004-cluster-view.md)
for the decision record.
