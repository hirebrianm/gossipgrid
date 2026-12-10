# Cluster Visualization and Observability (Milestone 6B)

**Status:** Stage 1 implemented and locally tested, corrected after architect review, and
final-targeted corrections applied (2026-12-04); Stage 2 implemented and locally tested
(2026-12-05, including architect-review corrections). Stage 1 was **successfully exercised in the
canonical lifecycle-enabled Kubernetes deployment on 2026-12-04 (CST)** (application revision
`aea7ef4fcd93f519bf9a870190574a62681373c1`; image digest
`sha256:559d2921a275ceece0cc13ebef1e7f0043c50af1f78c7aa8ecfe317b50fe3d33`; see the
[canonical deployment record](kubernetes-deployment.md#canonical-deployment-record-2026-12-04)).
Stage 2 was **live-verified in the canonical deployment on 2026-12-06 (CST)** (application revision
`bac007a97aadb29340bced0647045f4d20652497`; image digest
`sha256:4bbdbc738ba8fb42759c27c46ef6e109edd4842a6d950b7c914b043a32c6c856`; see the
[Stage 2 telemetry results](stage-2-telemetry-results.md)). Stage 3A (dedicated message
propagation history and historical-retrieval correctness) implemented and locally tested
(2026-12-06). Neither stage is marked fully
accepted; full Milestone 7B acceptance remains outstanding. Stage 3B (topology and interface
refinements) is implemented and locally tested (2026-12-07), and Stage 3C (animated message
propagation, including the playback-correctness corrections) is implemented and locally tested
**ONLY** (2026-12-07) — not cluster-verified. Stage 3C.1 (Live Interface Refinement: the tabbed
dashboard, the compact Live layout, and the tab-aware polling/playback lifecycle) is implemented
and locally tested (2026-12-08) — not cluster-verified; see its implementation notes below.
Stage 4 remains designed but not implemented; the propagation animation is **Stage 3C** scope,
not Stage 3B. This document defines the
design for a cluster-wide view that composes per-replica diagnostics into a single operator-facing
dashboard. It is
**not** a new authorization mechanism, **not** a new transport, and **not** a new synchronization
engine — it reuses the existing `GET /api/diagnostics` endpoint, the private peer
`GET /internal/status` endpoint, and the existing discovery snapshot.

## Stage 1 implementation notes (corrected after architect review, 2026-12-04)

Stage 1 is implemented and locally tested. This section is the authoritative description of the
shipped behavior; where a design section below describes a proposal that differs from what
shipped, this section prevails. Stage 1 was **successfully exercised in the canonical
lifecycle-enabled Kubernetes deployment on 2026-12-04 (CST)** at application revision
`aea7ef4fcd93f519bf9a870190574a62681373c1` (image digest
`sha256:559d2921a275ceece0cc13ebef1e7f0043c50af1f78c7aa8ecfe317b50fe3d33`): all five replicas
were observed through the cluster view over peer mTLS and epoch consistency was displayed (see the
[canonical deployment record](kubernetes-deployment.md#canonical-deployment-record-2026-12-04)).
Stage 1 is **not** marked fully accepted: full Milestone 7B acceptance remains outstanding.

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
  when either is missing). The Stage 1 suite defined twenty-four scenarios covering login
  feedback and duplicate-submission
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
- **Not verified:** nothing further for Stage 1 beyond the 2026-12-04 canonical-deployment
  exercise. Full Milestone 7B acceptance is **not** claimed, and several in-cluster acceptance
  checks listed in [stage-2-telemetry-acceptance.md](stage-2-telemetry-acceptance.md) were **not**
  exercised by the 2026-12-06 Stage 2 run — see the per-section breakdown in
  [§5 of the acceptance checklist](stage-2-telemetry-acceptance.md) and the results record in
  [stage-2-telemetry-results.md](stage-2-telemetry-results.md). (The Stage 1 browser suite has
  since grown to 50 scenarios with the Stage 2 messages/telemetry coverage — see
  [testing.md](testing.md).)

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

   **PeerStatusInfo vs the telemetry stream (Stage 2 implemented):** The `PeerStatusInfo`
   struct still does **not** include message counts or initial-sync progress — status and
   telemetry are deliberately separate. Observed application events (with source identity and
   event sequencing) live in the M6B Stage 2 native telemetry foundation: each replica records
   bounded events in-process (`internal/telemetry`), serves them read-only to authenticated
   peers over mTLS (`GET /internal/telemetry`), and the local web handler aggregates the local
   page plus every member's page into `GET /api/telemetry` (session-authenticated, bounded,
   outcome-classified exactly like the cluster view). The Stage 1 data model below therefore
   distinguishes between data available from `PeerStatusInfo` and data available from the
   telemetry stream; the two are never merged into one fabricated view.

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
  "identity_aliases": [
    {
      "identity": "gossipgrid-0",
      "aliases": ["gossipgrid-0.gossipgrid-headless.gossipgrid.svc.cluster.local"]
    },
    {
      "identity": "gossipgrid-4",
      "aliases": ["gossipgrid-4.gossipgrid-headless.gossipgrid.svc.cluster.local"]
    }
  ],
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
- `identity_aliases` is the explicit per-member visualization alias mapping (the
  **Visualization identity resolution** contract further down this page). Each entry
  names one member and the additional identity strings the server ESTABLISHED to denote that same
  member, derived only from the member's canonical identity plus the configured peer certificate
  identity suffix (`peertls.ExpectedPeerDNSIdentity`). It is omitted entirely when no alias could
  be established. It is configured identity correspondence, NOT an observation: it never implies
  the member was discovered, reached, or authenticated. Members with no established alias are
  absent rather than listed empty, and no dial address, port, or transport detail appears here.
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

#### Stage 2 — Native telemetry foundation (implemented 2026-12-05)

**Implementation status:** Stage 2 is implemented and locally tested, including the
architect-review corrections applied 2026-12-05: fixed-length ring storage with rolling
retention, exact cursor boundary semantics, end-to-end incremental collection with per-source
browser cursors, one shared diagnostic resource budget across both diagnostic endpoints, Helm
chart wiring, and honest measured performance evidence (no zero-overhead claims; see "Measured
performance evidence" below). A final telemetry-integrity correction pass (2026-12-05) then
applied: operation-specific authority association at each instrumentation boundary with an
explicit browser-side authority classification (current / historical / unknown /
lifecycle-disabled); persistent history-loss evidence across polls with independent deep
copies, explicit omitted-older-snapshot and forgotten-collection-state accounting, and
partial-aggregation semantics that include missing-discovery rows; rewritten defensive
remote-page validation covering the full documented check set; and message-acknowledgment
field validation (canonical UUIDv7 message ID, non-empty body/origin, RFC3339 created-at)
with ambiguous-vs-definitive outcome classification and a stale-response guard covering every
observable UI update. **Stage 2 was live-verified in the canonical deployment on 2026-12-06** —
see the [Stage 2 telemetry results](stage-2-telemetry-results.md) for the executed scenarios,
measurements, and limitations. Production replication-path p99 remains UNVERIFIED (see below).
Summary of what was built, mapped to the deliverables and acceptance criteria below:

- **Bounded, concurrency-safe recording** — `internal/telemetry` provides a `Recorder` whose
  backing storage is allocated ONCE at construction: a fixed-length slice of exactly `capacity`
  events (capacity 1..8192, default package-bounded; retention 1m..24h). Events are never
  appended after construction; sequence `s` always occupies slot `(s-1) % capacity`. When the
  ring is full, the OLDEST retained event is overwritten (rolling retention) and the loss is
  counted as `evicted_capacity`; otherwise the retained count grows. This deliberately
  supersedes the original deliverable wording "new events are dropped when the buffer is full":
  a drop-newest buffer would silently freeze the visible history exactly when the system is
  busiest. The trade-off — oldest events lost under sustained overload — is explicitly
  accounted, never silent. Age expiry prunes expired slots and counts `evicted_age`; capacity
  and age evictions are distinct counters, and an event lost to one is never also counted in
  the other. Recording never blocks the caller: producers acquire the buffer lock
  non-blockingly, and a momentarily busy recorder drops and counts the event
  (`dropped_contention`) — no back-pressure on any replication path. Malformed or oversized
  events are rejected and counted (`dropped_invalid`), never partially recorded. Configuration
  is opt-in via `GOSSIPGRID_TELEMETRY_ENABLED` (default off), `GOSSIPGRID_TELEMETRY_CAPACITY`,
  and `GOSSIPGRID_TELEMETRY_RETENTION`; when disabled, collection is an explicit no-op
  (measured ~9 ns per call, within noise of the nil-recorder path) and reads report the honest
  disabled state — never fabricated data. The Helm chart exposes the same three settings as
  `telemetry.enabled` / `telemetry.capacity` / `telemetry.retention` (disabled by default; the
  capacity and retention environment variables render only when explicitly set).
- **Observed application events** — seven bounded `Kind` categories serialized as readable
  wire strings (`message_local`, `gossip_delivery`, `gossip_inbound`, `antientropy`,
  `bootstrap`, `lifecycle`, `initial_sync`), each recorded exactly where an established outcome
  is known and never mid-operation:
  - `message_local` — the local replica accepted and stored a message (201 responses only);
  - `gossip_delivery` — outbound delivery per attempt: `attempted` after lifecycle admission
    passed and immediately before the transport send (a locally blocked request records
    nothing), `acknowledged` only after a successful validated transport response, `failed`
    with the engine's bounded typed classification (`transient`, `permanent`, … — never a raw
    error string or response body); retries are attempts with `Attempt > 1`;
  - `gossip_inbound` — inbound replicated message outcomes (`inserted` / `duplicate` /
    `conflict` / `expired`) carrying the authenticated mTLS immediate-sender identity — never
    a message-body field; a duplicate acknowledgment never counts as a new insertion;
  - `antientropy` — reconciliation progress per peer, including partial-commit semantics
    (`committed` with inserted / already-present / expired / conflict counts, plus per-message
    `inserted` / `conflict` / `expired` outcomes);
  - `bootstrap` — bootstrap/reconstruction progress reflecting actual committed progress
    (`committed` per batch, `complete` at sweep end) with correctly named typed counts — the
    synchronized-peer count is a typed field, never a records-retained field;
  - `lifecycle` — committed state transitions via a post-commit hook (never for rejected
    transitions) with a bounded, deliberately selected reason-code vocabulary (ten codes;
    the raw internal reason string is never passed through);
  - `initial_sync` — initial-synchronization barrier completion (one-shot on the
    pending→complete flip) with the synchronized-peer count.

  Message bodies and credentials are never recorded. Requests rejected before a boundary
  record nothing.
- **Stream and authority boundaries** — every event carries the process-specific stream
  identity (a fresh random value per process start: a replaced Pod keeps its name but its
  events belong to a NEW stream) and the authority context (cluster/epoch) associated with
  the OPERATING boundary that recorded it. Authority association is operation-specific
  (`RecordWithAuthority` and the per-kind `*WithAuthority` helpers) and is recorded ONLY
  when the operation has a real established context: the peer server passes the request's
  validated authorization context through to the inner handler so inbound outcomes carry
  the sender's actual epoch, the message server captures its COHERENT authorization snapshot
  at the admission boundary (the decision and the recorded context come from the SAME
  snapshot), and the bootstrap sweep stamps its pinned target cluster/epoch (revalidated at
  every page boundary). Ordinary gossip delivery and anti-entropy establish NO operation
  authority context of their own (the admission guard is opaque to the engine and the
  transport's epoch context is internal to the peer client), so they record UNKNOWN — never
  claiming a specific epoch from unrelated cached published metadata. `SetAuthority` remains
  the published last-resort context for callers that have no operation context of their own;
  the recorder also exposes a read-only `Authority()` accessor. Unknown authority stays
  unknown: events recorded before any authority context
  was published carry empty fields, and a later authority publication never retroactively
  relabels previously retained events. The web aggregation reports an `authority`
  classification context derived from the lifecycle controller's COHERENT authorization
  snapshot (metadata freshness and authority validity included) — NOT from the recorder's
  cached published context, which can be stale (lifecycle-enabled flag plus the currently
  established cluster/epoch; an INCOMPLETE identity is blanked to unknown, an authority
  change during aggregation yields conservative uncertainty, and the zero value reports
  lifecycle-disabled with unknown authority — never a fabricated context), and the browser
  classifies EVERY event against it as current-authority activity,
  historical-authority activity, unknown authority, or lifecycle-disabled operation —
  rendering an explicit Authority column. Historical events are inspectable but are never
  presented as current-epoch evidence. The peer response envelope (`Lifecycle-Active`
  headers) is read-time diagnostic metadata only and never relabels history. Real-mTLS
  regressions cover valid telemetry, operation-authority propagation through every boundary,
  authority mismatch, and unavailable authority with lifecycle enabled. Defensively validated
  remote pages enforce the full documented check set: authenticated logical source identity
  (page node must equal the authenticated peer identity), canonical 32-hex stream identity,
  stream/node consistency (restarted streams carry no events; every event belongs to this
  page's node and stream), requested-count and documented-bound limits, configured-capacity
  bounds, nonnegative retained counts never exceeding capacity, per-event field validation
  (recorded invariants, canonical message IDs, legal kind/outcome combinations, nonnegative
  bounded aggregate counts, non-zero record timestamps), contiguous ascending sequence
  ordering with cursor-boundary enforcement, and the FULL paging contract validated against
  the requested cursor and the page's advertised retained range — the expected returned
  sequence range, event count, continuation state (`has_more`/`next_seq`), and gap reporting
  must all agree, so a page that silently skips retained events, an unexplained empty page,
  wrong continuation flags, or a restart response incompatible with the requested stream is
  rejected (legitimate disabled, expired, cursor-ahead, restart, snapshot, and incremental
  responses are preserved), plus bounded response size (enforced at the transport layer).
- **Cursor semantics and incremental collection** — every read is either a SNAPSHOT (no
  cursor: the newest retained events, oldest-first; `has_more` reports trimmed older history
  and a snapshot NEVER implies complete history) or an INCREMENTAL read (explicit `after_seq`:
  retained events with strictly greater sequence, oldest-first, bounded by the limit).
  Sequences are 1-based within a stream, so `after_seq == 0` unambiguously means "no cursor".
  The boundary cases are exact and regression-tested, including a randomized deterministic
  reference-model comparison: a cursor equal to the newest sequence returns an empty page with
  no gap; a cursor immediately preceding the oldest retained sequence reports NO gap (nothing
  was lost); a cursor predating lost history sets `gap_before_cursor` and returns the retained
  remainder; empty retained history after expiry reports the gap explicitly; a cursor ahead of
  the stream is quiet, with no overflow-prone arithmetic (the increment is computed only after
  establishing `cursor < LastSeq`); a stream identity mismatch reports `stream_restarted`; and
  a limit-truncated page carries `has_more` + `next_seq` continuation. Dropped collection
  attempts (contention) and evicted recorded events remain distinct channels.
  End-to-end, the browser carries per-SOURCE-replica cursors of the form
  `<identity>:<stream_id>:<after_seq>` and resends them with every poll; the server holds no
  cursor state, so Kubernetes load balancing across serving web replicas never invalidates a
  cursor (cursors are keyed by the source stream identity, never by the serving replica).
  Cursor input is bounded at the HTTP boundary (at most 64 values; identity ≤ 253 bytes;
  `stream_id` ≤ 64 bytes; uint64 sequence; malformed input is rejected with 400, never silently
  ignored), and destinations resolve EXCLUSIVELY from the authorized discovery snapshot — a
  cursor is never a destination, and cursors for identities outside the membership are ignored.
  The browser follows `next_seq` with bounded catch-up (at most 2 continuation rounds per poll)
  and exposes incomplete history explicitly when the budget is exhausted.
- **Read paths and API schemas** — the private peer endpoint is mTLS-only (anonymous,
  untrusted-CA, and unauthorized-identity reads fail at the handshake) and is diagnostic: not
  fenced on lifecycle readiness, never on the public web router:

  ```text
  GET /internal/telemetry?limit=50&after_seq=17&stream_id=9f2c1ab34d5e6f708192a3b4c5d6e7f0
  ```

  `limit` defaults to 50 (max 200; invalid values fall back to the default). The response is
  the recorder's bounded page — a valid example:

  ```json
  {
    "enabled": true,
    "stream_id": "9f2c1ab34d5e6f708192a3b4c5d6e7f0",
    "node_id": "gossipgrid-1",
    "events": [
      {
        "stream_id": "9f2c1ab34d5e6f708192a3b4c5d6e7f0",
        "seq": 18,
        "timestamp": "2026-12-05T12:00:00Z",
        "node_id": "gossipgrid-1",
        "kind": "gossip_delivery",
        "outcome": "acknowledged",
        "message_id": "019c0f1e-6c0a-7c00-8000-0000000000b0",
        "peer": "gossipgrid-2",
        "attempt": 1,
        "cluster_id": "cluster-a",
        "epoch_id": "epoch-3"
      }
    ],
    "first_seq": 11,
    "last_seq": 34,
    "count": 24,
    "capacity": 1024,
    "counters": {
      "recorded": 34,
      "evicted_capacity": 0,
      "evicted_age": 0,
      "dropped_contention": 0,
      "dropped_invalid": 0,
      "by_kind": { "gossip_delivery": 20, "gossip_inbound": 14 }
    }
  }
  ```

  Optional page fields report the boundary state explicitly: `gap_before_cursor`,
  `stream_restarted`, `has_more`, and `next_seq` (the continuation cursor). A lifecycle-enabled
  peer additionally sets the diagnostic envelope headers (`Lifecycle-Active` plus the accepted
  cluster/epoch when metadata exists) from one consistent authorization snapshot.
  The public web endpoint uses the existing M6 session authentication and aggregates the local
  page plus every membership row's page under the cluster-view contracts (prompt 503
  busy-rejection, deterministic ordering — local first, then by identity — explicit
  `omitted_member_count`, outcome-classified summary counts, bounded sanitized reasons that
  never include raw remote response bodies):

  ```text
  GET /api/telemetry?limit=20&after=gossipgrid-1:9f2c1ab34d5e6f708192a3b4c5d6e7f0:17&after=gossipgrid-2::0
  ```

  The repeatable `after` parameter carries the per-source cursors. The response wraps each
  replica's page (`telemetry`, omitted when the peer was not observed) with its observation
  outcome and diagnostic reason, plus the local collection state (`enabled`, `node_id`,
  `stream_id`, `capacity`, `event_limit`), `aggregated_at`, the summary counts
  (`observed_count`, `unavailable_count`, `missing_count`), the `authority` classification
  context, and `partial_aggregation` — which is true whenever ANY member row was omitted
  (membership-cap truncation), unavailable, or missing from discovery: an incomplete
  membership observation is never presented as complete.
- **Shared diagnostic resource ownership** — the cluster-view and telemetry aggregators share
  ONE diagnostic resource budget, installed by the composition root before serving: at most 2
  simultaneous aggregations across BOTH endpoints, at most 5 in-flight diagnostic peer requests
  process-wide across both endpoints, a 3s per-peer timeout, a 9s aggregation budget below the
  public server's 10s WriteTimeout, and no waiting queue (excess work is rejected promptly).
  Cancellation and application-shutdown semantics are unchanged. The public telemetry response
  therefore has an actual overall bound: at most 64 membership rows × at most 100 events per
  row, every event field length-bounded and validated at record time. A concurrent
  mixed-endpoint regression proves the combined limits.
- **UI and browser-side bounds** — the cluster view page carries a telemetry panel below the
  topology: summary bar (availability, retained, loss accounting, gap/restart counts,
  persistent-gap evidence), warning strip (disabled collection, server-reported gaps/restarts,
  client-detected stream-identity changes, browser-discarded history), and a bounded event
  table (newest first, at most 100 rendered rows) with a per-row Authority column
  (current / historical / unknown / lifecycle-disabled, classified against the aggregation's
  authority context) and a message-ID filter that a confirmed submission sets automatically.
  Loss evidence is PERSISTENT, never transient: a server-reported gap or browser-discarded
  history for a source identity survives across polls as explicit per-identity evidence;
  omitted older retained snapshots (a `has_more` page without a forward continuation cursor)
  are accounted separately; collection-state entries forgotten under bounded identity churn
  are counted and surfaced, never silently claimed safe. The warning strip distinguishes
  incomplete MEMBERSHIP observation (unavailable / missing-discovery rows — an observation
  problem) from incomplete EVENT history (gaps, omitted older snapshots, forgotten state — a
  retention problem); the two are reported through separate warning paths and are never
  conflated. The event-history interface (`history()`) returns independent deep copies, so no
  consumer can mutate the browser's internal state through a returned value. Every piece of
  browser-side state is bounded: at most 200 retained events; at most 64 per-identity
  cursors/bookkeeping entries, with evicted identities retaining a bounded watermark so
  reappearing sources cannot silently reintroduce stale evicted events; at most 2 catch-up
  rounds per poll; and confirmed-message display retention bounded by BOTH count (10) and
  lifetime (5 minutes). Polling respects document visibility (cancelled when hidden, resumed
  on show, with generation-token cancellation of superseded polls) and piggybacks on each
  successful cluster-view load — no second polling timer. A reliable event-history interface
  is prepared for Stage 3; no propagation animation yet.
- **Measured performance evidence** (Go benchmarks on the development host; raw output
  retained outside the repository): the recorder record path is allocation-free —
  ~583–683 ns/op enabled, ~8.5–9.7 ns/op disabled, ~9–10 ns/op nil recorder, ~7.2–8.5 µs per
  snapshot read. Under 12-way parallel recording the non-blocking producer contract drops
  rather than waits; the parallel benchmark reports successful recordings (~2,950–3,430 of
  20,000 attempts) separately from contention-dropped attempts (~16,570–17,050). On the actual
  outbound replication path (one full delivery operation: admission check, attempt
  reservation, both telemetry recordings, stub transport send, bookkeeping, and the
  per-message work-state construction), telemetry enabled measures ~2.3–3.3 µs/op versus
  ~0.9–1.4 µs/op disabled — a measurable ~1.4–1.5 µs contribution per delivery with ZERO
  additional allocations. Sampled per-operation latency (in-process harness, 20k samples per
  run): enabled p50 ~1.8–2.6 µs, p99 ~5.9–13.4 µs; disabled p50 ~0.6–0.9 µs, p99 ~3.1–4.8 µs.
  LIMITATIONS: the transport is an in-process stub (no network cost), harness percentiles
  include timer overhead, and they are not production measurements — production
  replication-path p99 remains UNVERIFIED, the acceptance criterion below is NOT claimed as
  satisfied, and no zero-overhead or zero-degradation claim is made.

[View full-size SVG](diagrams/generated/concept-telemetry.svg) · [View PNG](diagrams/generated/concept-telemetry.png)
<!-- DIAGRAM:concept-telemetry -->
```mermaid
flowchart LR
    subgraph SRC["Observed application events (recorded only where the outcome is established)"]
        M["Local message acceptance<br/>201 responses only"]
        GD["Outbound gossip delivery<br/>attempted before send, acknowledged on validated response,<br/>failed with bounded typed classification"]
        GI["Inbound gossip boundaries<br/>inserted, duplicate, conflict, expired<br/>authenticated mTLS sender identity"]
        AE["Anti-entropy reconciliation<br/>committed partial-commit counts,<br/>inserted / conflict / expired"]
        BB["Bootstrap progress<br/>actual committed batches, sweep complete"]
        L["Committed lifecycle transitions<br/>post-commit hook, bounded reason-code vocabulary"]
        A["Initial-sync barrier<br/>one-shot completion"]
    end
    M --> R
    GD --> R
    GI --> R
    AE --> R
    BB --> R
    L --> R
    A --> R
    AUTH["Operation-specific authority association<br/>cluster/epoch captured at each recording boundary<br/>unknown stays unknown, never relabeled<br/>browser classifies current/historical/unknown/disabled"] --> R
    R["internal/telemetry Recorder<br/>fixed-length ring, rolling retention<br/>atomic stream id and 1-based sequence<br/>four accounted loss channels, never blocks"]
    R -->|"full ring overwrites oldest"| EV["evicted_capacity / evicted_age<br/>explicit accounting, never silent"]
    R -->|"busy recorder or malformed event"| DR["dropped_contention / dropped_invalid<br/>producers never wait"]
    R -->|"disabled"| H["Honest disabled state<br/>never fabricated data"]
    R -->|"local page, in-process"| AGG
    P["Peer replicas<br/>GET /internal/telemetry<br/>mTLS + identity authorization<br/>limit, after_seq, stream_id"] -->|"bounded incremental read<br/>retained range, gap, restart, continuation"| AGG
    AGG["Web telemetry aggregator<br/>GET /api/telemetry, session-authenticated<br/>shared diagnostic budget with cluster view:<br/>2 aggregations, 5 peer requests, no queue<br/>per-source cursors, stateless server"]
    AGG --> UI["Cluster view telemetry panel<br/>per-source cursors, bounded identities (64)<br/>bounded history (200) + render cap (100)<br/>bounded catch-up (2 rounds), visibility-aware polling"]
```

The original deliverables and acceptance criteria are retained verbatim below as the original
requirements. Two places required explicit refinement or could not be claimed as satisfied —
both are stated in the status summary above: the "new events are dropped when the buffer is
full" deliverable was deliberately refined to rolling retention with explicit capacity-eviction
accounting, and the "replication path's p99 latency is not measurably degraded" acceptance
criterion is not claimed (in-process measurements show a per-delivery telemetry contribution;
production p99 evidence remains unverified).

- **Depends on:** Stage 1 (the cluster view page and its data model).
- **Deliverables:** Bounded, concurrency-safe in-memory event buffers (ring buffer or
  bounded slice with atomic counters) per replica; actual observed application events
  (message received, message inserted, anti-entropy batch committed, bootstrap batch
  committed, lifecycle state transition) with timestamps, event sequence numbers, and source
  identity (node ID); dropped-event accounting (total dropped since startup, per-event-type
  counters); bounded collection (the telemetry must not block or interfere with replication
  correctness — a slow consumer is dropped, not queued unboundedly); slow-consumer handling
  (when the buffer is full, new events are dropped and the counter increments, no back-pressure
  on the replication path) *[superseded — the shipped behavior is rolling retention: a full ring
  overwrites the OLDEST retained event with `evicted_capacity` accounting; the non-blocking
  producer still drops on contention with `dropped_contention` accounting — see the Stage 2
  implementation notes above]*; authenticated read-only access (telemetry is served under the
  existing M6 authentication); explicit resource budgets (max buffer size, max event size,
  max retention window — all configurable and bounded); graceful degradation (when telemetry
  is unavailable or the buffer is full, the UI shows "telemetry unavailable" rather than
  fabricating data).
- **Acceptance criteria:** No event buffer exceeds its configured size under sustained load;
  dropped-event count is accurate (unit test: fill the buffer, verify the drop counter)
  *[superseded — the shipped regression tests fill the ring and verify the capacity-eviction
  (`evicted_capacity`) accounting, per the implementation notes above]*;
  no message bodies or credentials are ever included in telemetry events (code review +
  static analysis); the replication path's p99 latency is not measurably degraded by telemetry
  collection (benchmarks before/after); the UI correctly shows dropped events and "unknown"
  when data is unavailable.

#### Stage 3A — Dedicated message propagation history (implemented 2026-12-06)

**Implementation status:** Stage 3A is implemented and locally tested (2026-12-06), including
the historical-retrieval correctness pass applied the same day: bounded retrieval sessions with
a fixed source set and pinned stream identities, per-action retrieval budgets (reset on every
Retrieve/Continue invocation), shared live/history request ownership so polling and retrieval
never overlap, and honest terminal source outcomes (complete / gap / incomplete /
stream_restarted / missing / unavailable / disabled / unestablished). The final-acceptance
corrections pass (2026-12-06) additionally fixed two independently reproduced defects:
initially unavailable telemetry sources are now included in bounded retrieval accounting
(the session's fixed source set is the union of established live cursors AND the actual
membership observation; sources without sufficient stream information remain explicitly
incomplete and are never retrieved from), and the coverage-helper regression is deterministic
under any TMPDIR configuration (isolated synthetic repositories with sibling temporary bases
inside the scratch area). It is
**not** marked live-verified or architect-accepted; full Milestone 7B acceptance remains
outstanding. Stages 3B and 3C are implemented and locally tested (2026-12-07) in the sections
below — 3C locally tested ONLY, not cluster-verified — and Stage 4 remains designed but not
implemented; the propagation animation is Stage 3C scope, not Stage 3B.

Stage 3A solves the demonstrated problem from the Stage 2 live verification: routine
anti-entropy activity displaced all events associated with the selected message from the
browser's bounded 200-event general history, requiring browser-console scripts to recover
49 message-specific events through the existing incremental telemetry API.

**Selected-message history:**

- A separate, bounded event history (max 500 events) for ONE explicitly selected immutable
  message ID is maintained independently of the general telemetry history.
- A message is automatically selected after a valid successful submission (201 with a
  validated acknowledgment body).
- An existing message can be selected by clicking its ID in the message list.
- Selected-message history is seeded from matching events already in the general history.
- Subsequent matching events are captured into the selected history BEFORE general-history
  eviction, so they survive even when >200 unrelated events displace them from the general view.
- Deduplication uses the same stream-identity:sequence-number key as the general history.
- An explicit maximum retained event count (500) with browser-discarded event accounting.
- All associated indexes, cursors, and bookkeeping are bounded.
- Selection changes clear and replace the previous state coherently.
- No persistent browser storage is used.

**Historical event retrieval:**

- Reuses `GET /api/telemetry` and its existing per-source incremental cursor contract.
- A visible "Retrieve history" control retrieves retained historical events for the selected
  message from all source replicas.
- "Retrieve history" always starts a NEW bounded retrieval session: a fixed source set (the
  union of the established live cursor identities AND the rows of the actual membership
  observation when the session begins — later membership churn cannot alter it), a pinned
  stream identity per source (a restart response is terminal and never silently
  re-pinned to a replacement stream), and persistent per-source cursors.
- Initially missing, unavailable, disabled, or unknown members (no live cursor) join the
  fixed source set as terminal, explicitly incomplete sources: the session NEVER retrieves
  from an unestablished stream as though its history were known, and the creation-time
  membership summary counts (unavailable / missing-from-discovery / omitted-by-cap /
  partial-aggregation) are accounted in the session and exposed via `stats()` — omitted
  membership can never be silently narrowed out of the conclusion.
- "Continue history" resumes the EXISTING session: sequence targets and per-source cursors are
  never reset, so continuation genuinely advances past the previous action's stopping point.
- Uses established stream identities and explicit zero cursors to retrieve older retained history.
- Historical retrieval cursors are kept SEPARATE from normal live collection cursors — live
  cursors are never overwritten.
- A finite per-source sequence target (captured from the live cursor at session start, never
  recomputed) prevents indefinite chasing of newly generated events; events beyond the target
  window are excluded from the merge.
- Bounded pages (max 5) and requests (max 8) per retrieval action — each Retrieve/Continue
  invocation resets its own budget; cumulative counters still report session totals.
- Explicit progress reporting and continuation controls when the budget is exhausted.
- Live polling and historical retrieval never run simultaneously: one shared request-ownership
  slot ("live" vs "history") is acquired before any telemetry request and released on every
  completion, cancellation, error, and empty-source path.
- Coordinates with existing polling and cancellation (hidden-document cancels retrieval; a
  selection change cancels it and a delayed response for the old selection cannot modify the
  new one).
- Every source reaches an honest terminal status — complete, gap, incomplete, stream_restarted,
  missing, unavailable, disabled, or unestablished (no established stream cursor/identity for
  this session — insufficient stream information). A reported gap or a stream restart is never
  accepted as complete, and the session is only reported complete when EVERY source in the
  fixed set reached its target with the clean "complete" status AND the creation-time
  membership observation fully covered the membership (no omitted, missing-from-discovery, or
  unavailable members). An empty result never implies the message was never propagated.
- Never automatically repeats an unlimited historical scan.

**Resource bounds:**

| Bound | Value | Purpose |
| --- | --- | --- |
| SELMSG_MAX_HISTORY | 500 | Maximum retained selected-message events |
| SELMSG_RETRIEVE_MAX_PAGES | 5 | Bounded pages per retrieval action |
| SELMSG_RETRIEVE_MAX_REQUESTS | 8 | Bounded total requests per retrieval action |
| TEL_MAX_HISTORY | 200 | General history (unchanged) |
| TEL_MAX_IDENTITIES | 64 | Per-identity bookkeeping cap (unchanged) |

**Frontend interface (prepared for Stage 3C propagation animation):**

`window.GossipGridSelectedHistory` exposes:

- `selected()` — the currently selected message ID ("" = none)
- `history()` — independent snapshot copies of the selected-message event history
- `stats()` — bounded accounting (history count, evictions, retrieval state, per-source
  status snapshot, and creation-time membership accounting)
- `select(messageId)` / `deselect()` — programmatic selection
- `retrieve()` — start a FRESH bounded historical retrieval session
- `continueRetrieve()` — resume the existing retrieval session (never resets targets or cursors)
- `authorityClass(event)` — classify one event using the same rules as the general panel

**Test coverage:**

The headless-Chrome behavioral suite was extended from 50 to 60 scenarios in the initial
Stage 3A pass (auto-selection on submission, survival of matching events beyond 200 unrelated
events, historical retrieval recovering omitted events, retrieval not disturbing live cursors,
selection changes clearing history coherently, deselection, bounded history with discard
accounting, hidden-document cancellation, message-ID click selection, and honest empty-result
indicators).

The historical-retrieval correctness pass (2026-12-06) reworked all 10 Stage 3A fixtures to
honor the real telemetry API contract — canonical 32-hex stream identities, at most 50 events
per page, contiguous page sequences, and fresh-snapshot vs incremental-read semantics matching
the server — and extended the suite from 60 to 71 scenarios. The 11 new scenarios cover:
multi-page retrieval continuing across actions with per-action budgets, the retrieval window
excluding events beyond the target, honest gap and stream-restart reporting, distinct terminal
source outcomes (missing/disabled/unavailable/initially-unavailable), cancellation with delayed
responses during selection changes, live and history requests never overlapping (proven with
stub-server telemetry concurrency tracking), live events updating the visible selected-message
panel and authority column, the fixed source set across membership churn, deduplication and
independent snapshot copies, and ownership release on empty-source retrieval.

The final-acceptance corrections pass (2026-12-06) extended the suite from 71 to 72 scenarios
and corrected the two fixture expectations that had deliberately excluded an initially
unavailable replica from the retrieval session: an initially unavailable member (no live
cursor) is now accounted from the membership observation as a terminal, explicitly incomplete
source whose later-delivered events are still never merged. The new scenario proves the
architect's reproduction as a regression: with one fully observed and one initially
unavailable replica, the observable source completes while the unavailable replica prevents
any "complete" cluster-history conclusion — it appears in the source-status snapshot and the
membership accounting, is named by the incomplete-history indicator, and is never queried
(proven through the stub's recorded `after` request parameters). The fixture helper's
unavailable-outcome list was also corrected to mirror the server's classification exactly
(`unreachable` counts as unavailable).

**Limitations:**

- No propagation animation (Stage 3C scope, not Stage 3B).
- No replay playback or adjustable speed.
- No per-replica message counts.
- No event-category filtering (superseded by Stage 3B, which adds presentation-only
  category filtering for both the general and the selected-message panels).
- Cross-replica timestamp differences are displayed but never interpreted as causal ordering.
- The topology remains dynamic and is never hardcoded to five replicas.

#### Stage 3B — Topology and interface refinements (implemented 2026-12-07)

- **Depends on:** Stage 1 (interactive topology), Stage 2 (telemetry event buffers and UI
  panel), Stage 3A (selected-message history and its retrieval controls).

**Implementation status:** Stage 3B is implemented and locally tested (2026-12-07), with the
identity-resolution acceptance correction applied the same day after independent architect
review. It is **not** marked live-verified or architect-accepted; full Milestone 7B acceptance
remains outstanding. Stage 3C (propagation animation) is implemented and locally tested
(2026-12-07) — locally tested ONLY, not cluster-verified — in the section below; Stage 3B
prepared the small, reusable interfaces Stage 3C consumes. Stage 3B itself introduced no
animation framework, no
new telemetry categories, no anti-entropy failure instrumentation, and no per-replica message
counts, and made no protocol, dependency, or infrastructure change.

**Backend scope of the correction:** the original Stage 3B pass was entirely frontend
(`internal/web/static`). The identity-resolution correction adds ONE narrow, read-only field to
the existing authenticated cluster-view response — `identity_aliases`
(`internal/web/cluster_view.go`). It exposes no dial address, introduces no new endpoint, and
changes no transport, authentication, authorization, discovery, or epoch-fencing behavior. The
telemetry aggregator and its wire contract are untouched.

Stage 3B corrects three problems observed during the Stage 2 live verification and the
Stage 3A review:

1. The topology reordered every node when a DIFFERENT replica served the page, because the
   local observer was sorted first. Unchanged membership therefore looked like a cluster
   change.
2. Telemetry producers do not share one peer-identity vocabulary, so the same logical peer
   could appear under two spellings in the Detail column (the Stage 2 identity-vocabulary
   caveat, documented under Stage 3 below).
3. The full-width orange warning banner overwhelmed the interface during normal
   bounded-history operation, so routine accounting and genuine collection failures carried
   the same visual weight.

**Stable topology:**

- Node coordinates are a pure function of MEMBERSHIP ONLY: the identity-sorted order and the
  node count. The observer, the response order, and the current selection take no part in the
  ordering, so unchanged membership produces byte-identical coordinates.
- Sorting uses a canonical key (trimmed, lowercased) with the raw identity as the tiebreaker,
  so two rows that canonicalize to the same value still have a stable, response-independent
  order.
- The adaptive circular layout derives its radius from the actual node count and enforces a
  minimum spacing on both the arc and the chord, well beyond ten replicas. There is no fixed
  radius cap and the membership is never hardcoded to five replicas.
- Selection, keyboard focus, zoom, and pan survive refreshes. An ordinary refresh preserves
  the user's viewport exactly; a membership-SIZE change deliberately re-fits to the new
  content (the documented, deterministic behavior), and focus is restored onto the re-created
  node element.
- Removing the selected replica clears the selection safely and returns the detail panel to
  its empty state; it never leaves a phantom selection.
- The observer is marked by a dashed ring in its own SVG layer beneath the nodes. It is never
  a hit target, never replaces the node's own state color or state label, and the legend names
  it as "the replica serving this page" — explicitly not a leader.
- Observation edges (dashed lines from the observing replica to each successfully observed
  peer) live in a layer under the nodes, are thinner and more transparent than the nodes, and
  carry their `data-from` / `data-to` endpoints so the relationship is inspectable rather than
  implied by geometry. They remain status observations, never gossip traffic.
- Node state labels render in both appearances using a painted halo (`paint-order: stroke
  fill`) instead of a hardcoded gray, and every node reports its ACTUAL state — the observer
  included.

**Visualization identity resolution:**

Telemetry does not share one identity vocabulary: the anti-entropy engine keys its per-peer
bookkeeping by the canonical pod identity once discovery has confirmed one, and falls back to
the full DNS certificate identity before that (`peerKey` in `internal/antientropy`). Stage 3B
maps those spellings to one canonical MEMBERSHIP identity for DISPLAY ONLY.

**Evidence rule (corrected after architect review).** An identity is resolved from
ESTABLISHED EVIDENCE ONLY, and there are exactly two kinds:

1. an EXACT membership identity the current cluster view reports; and
2. an EXPLICITLY ESTABLISHED ALIAS from the server's per-member mapping,
   `ClusterView.identity_aliases`.

The server derives that mapping in `buildIdentityAliases`
(`internal/web/cluster_view.go`) from canonical identity information it already holds: each
member's canonical identity combined with the configured peer certificate identity suffix by the
same `peertls.ExpectedPeerDNSIdentity` the mTLS transport requires. Nothing else produces an
alias — never a recorded event, never a dial address, never a request parameter, and never a
prefix or suffix inference.

**Nothing is inferred from a prefix or a suffix.** A unique dot-boundary prefix is NOT evidence
of identity equivalence. When membership consists of short Pod identities, matching a recorded
string against `"<member>."` is the prohibited first-label matching under another name: with
`gossipgrid-1` in membership, `gossipgrid-1.other-namespace.svc.cluster.local` and
`gossipgrid-1.unrelated.example` both stay `unresolved` and are never merged into `gossipgrid-1`.
An earlier revision accepted a unique strict dot-boundary prefix; that rule was wrong and is
replaced by the explicit mapping above.

`resolveIdentity(raw)` returns `{input, canonical, status, candidates?}` with exactly these
statuses:

| Status | Meaning |
| --- | --- |
| `empty` | No identity was supplied. |
| `no_basis` | No cluster membership has been observed yet, so there is nothing to resolve against. The recorded string is shown verbatim and NO alias is claimed. |
| `exact` | The recorded string IS a membership identity (compared case-insensitively). |
| `dns_alias` | The recorded string is an EXPLICITLY ESTABLISHED alias of exactly one member (`identity_aliases`). |
| `ambiguous` | The recorded string is an established alias claimed by MORE THAN ONE member. Every claimant is reported; the identity is never resolved by guessing. |
| `unresolved` | Neither a membership identity nor an established alias matches. Reported as unresolved, never merged into a peer, never turned into a topology node. |

The contract's invariants:

- Resolution uses only exact membership identities and the server's explicit alias mapping. No
  prefix rule, no suffix strip, and no shared-first-label merge exists in the resolver.
- Lookups are collision-safe and prototype-safe. Membership and alias indexes are
  null-prototype maps compared with an own-property test, so inherited `Object.prototype` keys
  such as `constructor` and `__proto__` resolve as `unresolved` when no corresponding member
  exists — they are never read as membership identities through inheritance.
- The server's alias derivation is injective (distinct canonical identities under one fixed
  suffix cannot collide) and never emits an alias that would shadow a member identity. A
  consumer must not rely on that proof: `ambiguous` remains a real status so ambiguous alias
  information is reported rather than resolved by ordering luck.
- Configured identity correspondence is NOT an observation. An alias says only that the server
  configured these spellings to denote one member; it is never evidence that the member was
  discovered, reached, or authenticated successfully. The row's own `observation_outcome` and
  `discovery_state` remain the only observation evidence, and the resolution tooltip says so.
- Recorded identities are never rewritten. The recorded spelling is always shown FIRST and the
  resolution is appended only when it adds information
  (`gossipgrid-1.gossipgrid-headless.gossipgrid.svc.cluster.local → gossipgrid-1`).
- Members with no established alias are simply ABSENT from the mapping — a full dotted identity
  gets no alias (appending the suffix would fabricate an identity nothing produces), and with no
  configured suffix nobody gets one. Absence is the honest state, never "no alias needed".
- The vocabulary is whatever membership the CURRENT cluster-view snapshot reports, rebuilt on
  every successful load.
- No topology node is ever invented from an event identity, and `positionOf()` returns `null`
  for anything that is not a rendered member — including an `unresolved` identity and an
  `ambiguous` one, whose owner is not established.
- Certificate validation, authorization, epoch fencing, discovery behavior, and recorded-event
  semantics are untouched: this is a display-layer concern only. No dial address is exposed and
  no new endpoint is introduced.

**Documented limitations of the resolver** (stated, not silently worked around): a peer that
has LEFT the membership can only be `unresolved`, because the alias mapping is rebuilt from the
current membership; a member that returns under a different spelling keeps only its current
aliases. Both are honest outcomes; neither is resolved by inventing a suffix rule. The claimant
list is truncated in the visible text (`a, b, +N more`) but the title attribute always names
every claimant.

**Telemetry interface refinements:**

- The warning banner is replaced by a compact `<details>` disclosure. The ALWAYS-VISIBLE
  summary line names the failure count and the failure kinds even while collapsed, so a
  genuine operational problem is never hidden behind an extra click.
- Every issue is classified into exactly one of two severities, and both classes are always
  reported — only the emphasis and the summary differ. Nothing is dropped to make the panel
  quieter:
  - `failure` — collection disabled, a request/collection error, incomplete membership
    observation, a stream restart, a reported history gap, forgotten collection state (the
    loss-evidence guarantee itself is weakened), or a catch-up budget exhausted while more
    retained history remained.
  - `accounting` — routine consequences of the documented bounds: events the browser's bounded
    history discarded, and older retained events a fresh snapshot intentionally omitted.
- Persistent loss evidence is preserved: a gap or restart reported in an EARLIER round stays
  reported even when a later page is clean, and survives a subsequent collection error.
- Missing/unavailable replicas, recorder contention drops, capacity/age evictions, stream
  restarts, reported history gaps, browser-discarded events, intentionally omitted historical
  events, forgotten collection state, and retrieval progress/incomplete results all remain
  visible.
- Event-category filtering was added to BOTH the general-activity panel and the
  selected-message panel. Each control owns an INDEPENDENT category set, and filtering is
  PRESENTATION ONLY: it decides which rows are RENDERED and never removes an event from the
  collected history, never changes a collection cursor, and never changes any completeness
  accounting. The count line and the empty states state this explicitly.
- The category vocabulary IS the documented telemetry Kind wire-string set plus `unknown` for
  any kind the server has not documented, so an unexpected kind is never silently hidden and
  there is no second vocabulary to keep in sync. An unset category defaults to VISIBLE.
- The existing message-ID filter is preserved and composes with the category filter (both are
  named in the count line and the empty state).
- Selected-message retrieval and continuation controls are unchanged and unaffected by
  filtering: a filtered panel still tracks, retrieves, and concludes identically.
- Authority classifications are explained accessibly through a disclosure that states why
  ordinary gossip-delivery and anti-entropy events report `unknown` authority: no epoch context
  is established for those boundaries, so the panel reports unknown rather than claiming one.

**Visual polish (no general redesign):** unified button spacing/alignment for Submit and
Refresh, wrapping for long identifiers and lifecycle reasons, a more readable selected-replica
detail panel, a compact telemetry control row, single-column responsive behavior on narrow
screens, and visible keyboard focus states — all reusing the existing shared styles.

**Frontend interface (prepared for Stage 3C):**

`window.GossipGridTopology` (`apiVersion: 1`) exposes snapshot copies of exactly what the
renderer draws — the same single model the SVG is built from, so exported coordinates can never
drift from what is displayed:

- `nodes()` — rendered nodes in render order: identity, x/y (SVG user units, centered at
  0,0), radius, stateKey, outcome, lifecycleState, isLocal, isObserver, selected
- `positionOf(identity)` — `{x, y}` for one identity, or `null` for a non-member (canonical,
  case-insensitive; never invents a position, and never returns a coordinate for an `unresolved`
  or `ambiguous` identity — an ambiguous identity's owner is not established)
- `observer()` / `observerPosition()` — the identity the server reports as serving this view
  and its coordinate (`null` when the observer is not a rendered member)
- `edges()` — the observation relationships actually drawn, with identity endpoints AND
  coordinates, so an animation layer never reverse-engineers them from geometry
- `resolveIdentity(raw)` — the same resolver the Detail column uses, so Stage 3C correlates
  events to topology nodes through ONE contract
- `categories()` — the event-category vocabulary in display order

It deliberately exposes no animation framework and no mutable state: callers cannot move a node
or change the layout through it.

**Test coverage:**

The headless-Chrome behavioral suite was extended from 72 to 82 scenarios by Stage 3B and from
82 to 84 by the identity-resolution correction. Those scenarios observe real browser behavior
only (rendered SVG geometry, computed styles and layout, real CDP mouse input, and the bounded
public interfaces) — no source-text assertions:

- `topo.node_coordinates_do_not_depend_on_observer` — identical membership and response order
  with a different observing replica moves the ring and nothing else; the observer is found by
  flag, never by position; the observer keeps its own state color and label.
- `topo.node_coordinates_do_not_depend_on_response_order` — three observation-completion
  orders produce identical coordinates in the SVG AND through the exported interface, which
  must agree with the drawn geometry exactly.
- `topo.observation_edges_and_observer_marking_are_accurate` — edges exist only for
  successfully observed peers, their endpoints are the real node centers, exactly one
  concentric ring surrounds the observer without being a hit target, the SVG layer order puts
  nodes last, edges are thinner and more transparent than nodes, and the legend never implies
  leadership.
- `topo.membership_change_preserves_selection_and_viewport` — selection, focus, and zoom
  survive an ordinary refresh; a membership change re-fits and keeps the selection; removing
  the selected replica clears it safely.
- `ident.exact_membership_and_established_alias_resolve` — an exact membership identity renders
  verbatim without an arrow; the server's explicitly established alias (the real chart-derived
  certificate identity for `gossipgrid-1`, not an invention) resolves for display with the
  recorded spelling shown first; the tooltip names the established evidence and states that it is
  NOT an observation; the recorded value is preserved verbatim in the collected history; and no
  topology node is invented for an alias.
- `ident.unrelated_namespace_and_arbitrary_suffix_are_unresolved` — the exact identities the
  architect reproduced (`gossipgrid-1.other-namespace.svc.cluster.local` and
  `gossipgrid-1.unrelated.example`) plus a shared-first-label stranger all stay `unresolved`
  with no canonical member and no candidates, render as `(unresolved)` with an explanation that
  names the absence of prefix/suffix matching, are never merged, invent no topology node, and
  leave a real membership identity resolving exactly in the same table.
- `ident.missing_ambiguous_and_inherited_identities_are_not_guessed` — `no_basis` claims nothing
  before any membership exists; with membership present but NO alias established, the correct
  full DNS spelling stays `unresolved` rather than being reconstructed; an alias claimed by two
  members is reported `ambiguous` with every claimant, resolves to no canonical member, and
  returns no position for either claimant's coordinate; and inherited `Object.prototype` keys
  (`constructor`, `__proto__`, `toString`, `hasOwnProperty`, `valueOf`, `isPrototypeOf`) resolve
  as `unresolved` with no position instead of reading as membership identities.
- `ident.departed_membership_stops_resolving` — an alias resolves while its member is present
  and becomes `unresolved` after that member leaves, the surviving member is unaffected, and the
  departed peer's recorded events are preserved verbatim rather than altered or dropped.
- `tel.category_filter_is_presentation_only` — chips match the wire vocabulary and default to
  visible; filtering changes rendered rows only, never the history, cursors, or accounting;
  None/All and the composing message-ID filter are named correctly.
- `tel.issue_summary_is_compact_and_details_expand` — the failure summary is genuinely visible
  and compact while collapsed, the body is not rendered until expanded by a real click,
  accounting-only issues carry no failure emphasis, and a clean observation shows no warning.
- `tel.collection_failure_stays_visible_across_polls` — a later clean page never erases earlier
  gap evidence, and a genuine collection failure is named in the always-visible summary and
  keeps the earlier evidence in its expanded detail.
- `selmsg.category_filter_never_changes_retrieval` — the two panels' filters are independent,
  and a multi-page retrieval session with its budget exhausted and its continuation still
  tracks, retrieves, and concludes identically while a display filter is active.

The visual-acceptance screenshot tool gained a `/api/telemetry` stub endpoint and six new
captures (telemetry activity with identity-resolved peers, the compact issue summary collapsed
and expanded, narrow-screen and dark-theme telemetry, and the selected-message panel with its
own independent category filter). All captures remain badged as synthetic fixture data.

A computed-layout audit (`.qwen/work/scripts/m6b-stage3b-visual-audit.mjs`) complements the
screenshots by measuring what the page actually computes rather than how it looks: page-level
horizontal overflow, unintended element overflow, out-of-viewport painting, control spacing and
wrapping, disclosure visibility and expansion, dark- and light-theme legibility, and real
interaction. It renders the real embedded static assets in headless Chrome against the same
synthetic fixtures in four configurations (desktop light, desktop light with collection
failures, desktop dark, and a 390×844 narrow screen) plus a separate interaction pass.

The audit found two genuine defects, both corrected.

The first: the All and None category actions were separate flex items in the wrapping category
row, so at 1280 px the chip row filled the first line and split the pair — All ended the first
line at x=1146 while None wrapped alone onto the next line at x=73. They are now grouped in a
non-wrapping `.tel-cats-actions` container so the pair moves as a unit; measured `sameLine: true`
with All at x=73 and None at x=116 on the same y in all configurations.

The second: the Messages Submit and Refresh buttons sit flush against each other. Submit belongs
to the form and Refresh to the list, so the two action rows necessarily stack, but `.msg-form-actions`
carried only a top margin, leaving a measured **0 px** gap between them (Submit's bottom edge at
y=1687 coincided exactly with Refresh's top edge). `.msg-form-actions` now carries an 8 px bottom
margin as well; measured gap 8 px on desktop and 7 px at 390 px wide (sub-pixel rounding), with
both buttons sharing the same left edge.

Measured results after those corrections: page-level horizontal overflow is zero in every
configuration; the only elements reporting content wider than their box are the two SVG node
labels (inside the SVG viewBox, not page overflow) and the visually-hidden filter help text;
and the telemetry table sits in an intentional `overflow-x: auto` container, so on the narrow
screen the 673 px table scrolls inside its 322 px container without widening the page. A
dedicated long-identifier fixture — an over-long DNS peer identity, an over-long message ID,
and a long lifecycle reason — produces zero overflowing elements, confirming those strings wrap
rather than clip. The issue disclosure expands from 34 px to 154 px on a real click and returns
to 34 px when collapsed. An unchecked category chip is visibly distinguished (opacity 1 → 0.55 plus
line-through), a topology node is keyboard reachable with `role=button`, `tabindex=0`, an
explicit `aria-label`, and a visible focus ring, and filtering to no matching events shows the
filtered empty state while the count line keeps stating that collection is unaffected.

**Remaining narrow-screen limitation (pre-existing, not introduced by Stage 3B):** the
telemetry table's nowrap columns give the Time column roughly 270 px and the Detail column
roughly 50 px at 390 px wide, which produces very tall rows (up to 173 px for a single row).
The data stays reachable by horizontal scrolling and the page never overflows, but the column
proportions are poor on a phone. That table CSS is untouched by Stage 3B, so it is recorded
here as a known limitation rather than absorbed as unrequested scope.

#### Stage 3C — Animated message propagation (implemented 2026-12-07)

- **Depends on:** Stage 1 (interactive topology and `window.GossipGridTopology`), Stage 2
  (telemetry event buffers and UI panel), Stage 3A (selected-message history and its
  retrieval controls), Stage 3B (identity resolution and the prepared frontend interfaces).

**Implementation status:** Stage 3C is implemented and locally tested ONLY (2026-12-07); it is
not cluster-verified, not live-verified, and not architect-accepted. Full Milestone 7B
acceptance remains outstanding. The Stage 3C playback-correctness corrections (numeric
chronological presentation order, authority re-derivation, animation lifecycle, failure
semantics, and visual clarity) were applied on the same day and are covered by the eight
dedicated regression scenarios described under Test coverage. Every playback behavior
described here — and every captured screenshot — was exercised against synthetic fixtures in
headless Chrome; all captures carry the synthetic-fixture badge.

Stage 3C animates ACTUAL OBSERVED message propagation across the existing cluster topology.
It introduces no new telemetry categories, no endpoints, no transport or protocol change, no
animation-framework dependency, and no second identity vocabulary: playback is driven solely
by events already collected through the existing bounded telemetry pipeline, correlated
through the single Stage 3B resolver, and bounded by the caps below. Presentation never
touches collection: filtering, pausing, replaying, and retrieval behave exactly as in
Stages 3A/3B.

[View full-size SVG](diagrams/generated/concept-propagation-animation.svg) · [View PNG](diagrams/generated/concept-propagation-animation.png)
<!-- DIAGRAM:concept-propagation-animation -->
```mermaid
flowchart LR
    subgraph OBS["Actual observed telemetry (existing bounded collection, unchanged)"]
        SE["message_local / stored<br/>origin replica stored the message"]
        GD["gossip_delivery attempted, acknowledged, failed<br/>recorded by the SENDING replica<br/>peer = intended destination"]
        GI["gossip_inbound inserted, duplicate, conflict, expired<br/>recorded by the RECEIVING replica<br/>peer = authenticated immediate sender"]
        AE["anti-entropy events<br/>collected and accounted, NOT animated"]
    end
    SE --> HIST["Selected-message history (Stage 3A)<br/>bounded 500 events under explicit selection<br/>explicit retrieval adds older retained events<br/>empty or partial history never implies never propagated"]
    GD --> HIST
    GI --> HIST
    HIST -->|"follow: newly collected observations<br/>lag up to one polling interval plus collection delay"| ORDER["Deterministic presentation order<br/>numeric chronological comparison of parsed RFC3339 timestamps<br/>bounded merge of per-stream sequence-ordered groups<br/>never capture or arrival order;<br/>cross-replica timestamps establish no causality"]
    HIST -->|"replay: bounded 200-event snapshot,<br/>skipped older events accounted"| ORDER
    ORDER --> RESOLVE["Stage 3B identity resolution<br/>exact membership identity or established alias only<br/>unresolved, ambiguous, empty, inherited:<br/>no path, no invented node, fully accounted"]
    TOPO["Cluster topology (Stage 1)<br/>identity-only coordinates;<br/>positionOf() returns null for non-members"] --> RESOLVE
    RESOLVE --> RENDER["Mark layer (bounded 24 marks)<br/>8 representations, color never the only distinction<br/>shared undirected edges fan into quadratic arcs,<br/>labels staggered along the fan, endpoints on node centers<br/>marks store identities and reconcile on membership change<br/>current mark emphasized, accumulated marks recede"]
    RENDER --> DOT["Moving dot travels the same arc as the final mark<br/>geometry re-resolved against current topology every frame;<br/>cancelled on every session-ending path;<br/>reduced motion presents without a dot"]
    RENDER --> PLAY["Playback controls and honest state<br/>Follow, Replay, Play, Restart, speed 0.25x to 4x<br/>2400 ms dwell and 900 ms dot divided by speed, pacing only<br/>progress line, REPLAY badge, pause reasons<br/>authority re-derived from current context on every render"]
    AE -->|"accounted, never animated"| PLAY
```

**Event meanings (the playback vocabulary):**

Each representation carries its own color, dash pattern, shape (ring vs path vs arrow), and
text label, so color is never the only distinction:

| Kind / outcome | Representation | Meaning as drawn |
| --- | --- | --- |
| `message_local` / `stored` | ring on the origin replica, labeled `stored` | The ORIGIN replica stored the message; nothing was transferred, so no path is drawn. |
| `gossip_delivery` / `attempted` | dashed outbound path toward the intended peer, labeled `attempt` (with `#n` when retrying) | An outbound delivery ATTEMPT recorded by the SENDING replica. Never a confirmed delivery. |
| `gossip_delivery` / `acknowledged` | solid outbound path, labeled `✓ ack` | A validated acknowledgment of an attempt — a remote response, never a new insertion on the peer. |
| `gossip_delivery` / `failed` | distinctly dashed outbound path, labeled `✕ failed` | A SENDER-OBSERVED failure: the sending replica's send call returned an error. The receiver's actual outcome may remain unknown — a transport error can surface after the receiver already stored the message — so playback never claims the receiver stored nothing; the engine's bounded reason is quoted verbatim in the event description. |
| `gossip_inbound` / `inserted` | solid path from the authenticated immediate sender to the receiver plus a solid prominent ring on the receiver | A confirmed NEW stored copy at the receiving replica. |
| `gossip_inbound` / `duplicate` | dashed path plus a hollow (dashed) ring on the receiver | Reception of an ALREADY-PRESENT message: no new storage. |
| `gossip_inbound` / `conflict` | path plus ring in the conflict color | Rejected, conflicting content. |
| `gossip_inbound` / `expired` | path plus ring in the expiration color | Rejected, retention expired. |

Anti-entropy events are collected and accounted but are NOT animated: the panel states this,
because anti-entropy reconciles retained history rather than propagating one selected
message. Producer semantics are preserved exactly as recorded — `gossip_delivery` events come
from the SENDING replica (its `peer` is the intended destination) and `gossip_inbound` events
from the RECEIVING replica (its `peer` is the authenticated immediate sender) — and each mark
is drawn from those recorded roles, never reinterpreted.

**Identity and authority correctness:**

- Every mark endpoint resolves through the ONE Stage 3B resolver
  (`window.GossipGridTopology.resolveIdentity`): an exact membership identity or an explicitly
  established alias, rendered `input → canonical` when the alias adds information. Unresolved,
  ambiguous, empty, and inherited (`__proto__`-style) identities draw no path and invent no
  node; the event stays fully accounted in the description and history with its recorded
  spelling verbatim, and the description states that no animation is drawn.
- Marks store IDENTITIES, never coordinates. A topology refresh, membership change, or
  departed member reconciles the mark layer on every render: a mark whose endpoints no longer
  resolve to rendered members is skipped, never misdrawn at an obsolete or invented position.
- Authority is RE-DERIVED, never frozen at presentation time. Each mark stores the
  IMMUTABLE recorded authority context of its event (cluster id and epoch id); the
  presentation classification (`current`, `historical`, or `unknown`) is derived from that
  recorded context against the CURRENT authority context on every render and description,
  using the same classification as the tables. When a telemetry collection detects an
  authority-context change, the mark layer, the current-event description, and the progress
  line are re-derived immediately — a mark drawn under a previous epoch becomes `historical`
  on the next render without any manual refresh, and the current-event description always
  names the authority of the event being presented as of now. `unknown` stays visibly
  unknown — ordinary gossip-delivery boundaries establish no epoch context — and historical
  playback never implies current storage presence or current-epoch activity.

**Shared-edge fan (legibility):**

Several recorded events routinely share one replica pair — an outbound attempt, its
acknowledged receipt, the receiver's insertion, and a duplicate all live on the same edge.
Collapsing them onto a single line hides events, so marks that share an undirected edge fan
out into parallel quadratic arcs: each mark's control point sits in a lane assigned in
presentation order, its label sits outside its own arc, and the endpoints stay exactly on the
node centers so direction and ring anchoring are never approximated by the fan. A mark alone
on its edge renders as a plain straight line, unchanged, and the moving dot follows the same
arc its final mark draws. This fan was added after visual inspection of the first captured
animation frames showed same-edge marks collapsing into one indistinguishable line with
stacked labels; a behavioral assertion now pins that shared-edge marks fan into distinct
paths.

On dense edges the labels themselves are STAGGERED along the quadratic Bezier of each fan
arc (a fixed step of arc parameter `PROP_LABEL_T_STEP`), so several marks sharing one edge
keep distinct, readable labels instead of overlapping at the arc midpoint. The CURRENTLY
presented mark is emphasized at full opacity while accumulated marks recede (CSS opacity),
so the operator's eye tracks the live event through dense playback even when many marks
share the edges around it. A dense five-replica acceptance capture (four marks on each
shared edge) pins the combined result.

**Playback semantics:**

- Follow mode is OBSERVATION-DRIVEN playback of newly collected telemetry: observations
  arrive through the existing bounded polling, so presentation lags reality by up to the
  polling interval plus collection delay. It is not a real-time packet trace, and the panel
  says so.
- Replay mode presents a bounded snapshot of the retained selected-message history in the
  SAME deterministic order as follow mode: RFC3339 timestamps are parsed NUMERICALLY to
  epoch milliseconds (variable fractional precision and optional timezone offsets included;
  lexicographic string comparison is never used, because it mis-orders e.g.
  `12:00:00.001Z` before `12:00:00Z`), and the parsed order is produced by a BOUNDED MERGE
  of per-stream sequence-ordered groups: each stream's events keep their ascending recorded
  sequence first, and the merge chooses among the stream heads chronologically, so even a
  recorder clock regression cannot invert a stream's internal order. Ties break by source
  identity, then sequence, then stream key, making the comparator transitive. Presentation
  order never depends on capture or arrival order. Cross-replica timestamps inform order
  only and establish no causality or latency.
- Follow mode HONESTLY labels late arrivals: an observation whose sequence falls below a
  stream's already-presented high-water mark (detected against the bounded presented-key
  dedup state) is presented with an explicit "Late arrival" note in its description — it is
  never silently folded into the "current" position as if it were new.
- Controls: Follow, Replay, Play, Restart, and a speed selector (0.25× study through 4×).
  Speed divides the dwell and dot duration only; it never changes what is presented or in
  what order. The REPLAY badge and the progress line (`event X of Y · Z presented`, pause
  reasons) keep historical playback visibly distinct from live follow.
- The Play/Pause control ALWAYS agrees with what playback is actually doing. A replay that
  runs out of events settles the whole control surface, not just the progress text: the
  button reads `Play` with the `Play playback` accessible label, because a completed replay
  has nothing left to pause and the next Play restarts the same bounded snapshot. Play on a
  replay with an EMPTY snapshot never claims a playback — it stays honestly non-playing with
  the no-retained-events explanation visible, instead of setting a `playing` flag that
  schedules no work.
- Cancellation is coherent: selection change, deselection, document hide, view left, pause,
  mode switch, and restart all cancel the dwell timer, the moving dot, and any in-flight
  animation; no obsolete animation outlives the session it belonged to.
- Under `prefers-reduced-motion` no moving dot is ever created; the same observations are
  presented step by step with marks and descriptions. A MOTION-PREFERENCE CHANGE MID-PLAYBACK
  never stalls playback: the preference listener cancels the in-flight transient animation
  and, when playback is actively running, reschedules the next step — the queue keeps
  draining instead of freezing with a stale `playing` flag.
- The moving dot's geometry is RE-RESOLVED against the current topology on every animation
  frame. If an endpoint replica departs (or its position becomes unresolvable) mid-flight,
  the dot is cancelled and the presentation chain is rescheduled against the resolved mark
  layer — the dot never animates against obsolete coordinates, and no mark is skipped or
  misdrawn because of it.
- The test seams `window.GossipGridTestHooks.propStepMs` / `propAnimMs` shorten dwell and dot
  duration for deterministic, timing-independent playback in the behavioral suite; they
  affect presentation pacing only, never collection, recording, or observed timestamps.

**Resource bounds and timing limits:**

| Bound | Value | Purpose |
| --- | --- | --- |
| PROP_MAX_MARKS | 24 | Bounded rendered-mark layer; evicted marks are counted, never silently lost |
| PROP_MAX_SNAPSHOT | 200 | Bounded replay snapshot (most-recent window) |
| PROP_MAX_DEDUP | 256 | Bounded follow-mode presented-key dedup state |
| PROP_BASE_STEP_MS | 2400 | Default dwell per presented event |
| PROP_BASE_ANIM_MS | 900 | Default moving-dot duration |

The selected-message and general histories keep their own Stage 3A/3B bounds; playback adds
no unbounded state and no persistent browser storage.

**Incomplete history, honestly presented:**

- Playback presents only what the bounded histories retain. An empty or partial history never
  implies the message was never propagated — the same rule as Stage 3A retrieval, restated in
  the panel.
- The replay snapshot is the most-recent bounded window: events outside it are counted and
  named in the progress line ("N older tracked event(s) outside the bounded snapshot"), never
  silently dropped.
- Retrieved historical events join SUBSEQUENT replays; they never mutate an active replay or
  its cursor.
- Marks for members that have left the topology are skipped on the next render, and the event
  description remains the honest record of what was observed.

**Test coverage:**

The headless-Chrome behavioral suite was extended from 84 to 97 scenarios by Stage 3C and to
105 by the Stage 3C playback-correctness corrections (see [testing.md](testing.md)). The 13
original scenarios cover: follow-mode playback of the recorded story with exact
representations, directions, dashes, rings, and labels (including the shared-edge fan
assertion); description honesty for attempt vs ack vs insertion vs duplicate vs failure; the
other inbound outcomes and the unanimated kinds; unresolved, ambiguous, and inherited
identities drawing no paths; authority classes staying distinguishable across re-renders;
submission auto-selection preparing playback; replay pause/restart/speed controls; retrieved
events joining later replays only; deterministic arrival-independent presentation order;
bounded state under sustained activity; cancellation on selection change, deselection, and
document visibility; topology-change mark reconciliation; and reduced-motion presentation
without a moving dot.

The 8 playback-correctness scenarios cover each corrected defect: numeric chronological
ordering under variable RFC3339 fractional precision (the lexicographic-comparison defect);
per-stream sequence preservation under recorder clock regression (the bounded-merge
guarantee); follow-mode late sequences presented honestly with an explicit note; authority
context changes reconciling marks, descriptions, and the progress line without a manual
refresh (no frozen classification); motion-preference changes mid-playback never stalling the
queue; an endpoint replica departing mid-animation cancelling the dot and continuing the
presentation; coordinate changes mid-animation re-resolving the path against the current
topology; and the dense five-replica fixture emphasizing the current event while separating
overlapping shared-edge labels. The failure-semantics wording correction (sender-observed
failure, never "delivered nothing") is asserted inside the existing description-honesty
scenario, and the legend wording is asserted in the representations scenario. The
visual-acceptance tool gained three propagation captures (light, dark, and the dense
five-replica acceptance capture) badged as synthetic fixture data.

**Limitations:**

- Not cluster-verified: no propagation animation frame has been observed in a real cluster.
- Anti-entropy activity is accounted but not animated.
- No causality or latency is claimed from cross-replica timestamps.
- Follow-mode presentation lags reality by the polling interval plus collection delay.
- Replay covers only the bounded snapshot window; older retained events require explicit
  retrieval (Stage 3A) and then join subsequent replays.
- Per-replica message counts and convergence evidence remain Stage 3/Stage 4 design scope.

#### Stage 3C.1 — Live Interface Refinement (implemented 2026-12-08)

**Depends on:** Stage 1 (topology and cluster view), Stage 2 (telemetry panel and its
collection lifecycle), Stage 3A (selected-message history and retrieval), Stage 3C
(propagation playback and its controls).

**Implementation status:** Stage 3C.1 is implemented and locally tested (2026-12-08); it is
NOT cluster-verified and NOT architect-accepted (the 2026-12-08 architect review rejected the
first completion report; the findings are addressed in this pass). Full Milestone 7B
acceptance remains outstanding.

Live Kubernetes verification demonstrated that the vertically stacked interface made it
difficult to submit a message and observe its propagation without immediate scrolling.
Stage 3C.1 reorganizes the EXISTING functionality into a compact tabbed dashboard. It is
layout and navigation ONLY: no gossip behavior, replication protocol, telemetry producer,
playback ordering, event semantics, history bound, authentication behavior, endpoint,
transport, or dependency changes; no frontend framework, routing dependency, or new backend
API; the established visual identity is preserved.

**Tabbed interface.** Four accessible tabs replace the single vertical stack: **Live** (the
default authenticated view: topology, composer, selected-message summary, playback controls,
and selected-replica details), **Messages** (the complete message list and message
selection), **Telemetry** (general activity, selected-message history, category filters,
historical retrieval, and collection diagnostics), and **Diagnostics** (the existing cluster,
discovery, lifecycle, configuration, and health diagnostics). The tabs use native
`role="tablist"`/`role="tab"`/`role="tabpanel"` semantics with arrow-key navigation, visible
focus, and correct hidden-panel behavior. Every panel keeps its EXISTING implementation —
functionality was reorganized, never duplicated: the composer moved from Messages to Live
with its submission logic unchanged, the telemetry panel kept its piggybacked collection
lifecycle, and the diagnostics panel is unchanged.

**Live layout.** The Live view is a two-column grid on desktop (topology left; composer,
selected-message summary, and replica details right) and stacks responsively on narrow
screens. Three corrections from the first pass are load-bearing:

- The playback panel is ALWAYS visible in the Live tab — playback controls remain visible
  before any message is selected, deliberately superseding the earlier hide-the-panel
  behavior. Controls that require a selected message (mode, play, restart) are disabled
  until then and the speed control stays configurable through the actual visible
  user-interaction surface; deselection returns the panel to an honest idle state
  ("NO MESSAGE SELECTED", progress stating the selection is absent) rather than hiding it.
- The former nested topology/detail grid (`.cluster-view-body`) is REMOVED. Selected-replica
  details live in the right column beneath the composer and the selected-message summary,
  keeping them compact and readable beside the topology.
- Lengthy explanations and legends (the topology guide and the playback legend/notes) move
  into native `<details>`/`<summary>` disclosures so the primary content stays compact while
  the full information is preserved and keyboard- and screen-reader-accessible.

At a representative 1280x900 desktop viewport the topology, the composer, and the PRIMARY
playback controls are simultaneously fully visible without scrolling, before AND after a
selection — verified against ACTUAL rendered geometry through a real CDP viewport override
(`Emulation.setDeviceMetricsOverride`, always cleared in a `finally` block), not DOM
presence. The viewport assertion is deliberately not weakened to omit playback controls.

**Navigation and state preservation.** Tab changes hide panels with CSS (`display:none`),
never by removing DOM, so switching tabs does not recreate application state. Preserved
across a full tab cycle: the selected message and selected replica, unsubmitted draft text,
telemetry histories, retrieval sessions, filters, and cursors, playback speed and mode,
topology zoom and pan, and the authenticated session. Selecting an existing message in
Messages gives convenient visible feedback (the selected row is highlighted and the
Live right column shows the selected-message summary) with a "View Telemetry" button that
navigates to the message's detailed telemetry. The behavioral suite verifies this with an
ACTUAL message row click through the real UI — never a fabricated ID passed directly to the
public JavaScript interface.

**Tab lifecycle coordination.** The cluster-view polling loop remains ONE bounded,
visibility-aware loop; telemetry collection piggybacks on it (no second timer). The
lifecycle is tab-aware rather than purely viewport-driven:

- While the Telemetry tab is active, telemetry keeps refreshing meaningfully (exactly one
  request per interval — verified with the stub server's real request counters) even though
  the topology is not visible, without creating another polling loop.
- Selecting a message while Live is hidden queues its observations without consuming the
  playback presentation invisibly: the queue count advances while the presented count
  stays at zero until Live becomes visible.
- Leaving Live suspends obsolete animation work with an honest reason (for example "Live
  view hidden"); returning reconciles the preserved viewport geometry against the visible
  SVG and resumes only DEFERRED presentation — a session that was explicitly paused is
  never auto-resumed, and Play resumes it explicitly.
- Document visibility handling and the bounded request coordination are unchanged.

**Narrow screens.** The layout stacks responsively and the control rows wrap
(`flex-wrap`), so no page-level horizontal overflow is introduced; the behavioral suite
verifies actual narrow-screen usability (the topology and playback panel still render and
are usable) with the emulated viewport restored in a `finally` block.

**Testing.** The headless-Chrome behavioral suite grew from 108 to 118 scenarios (required
gate): Live is the default authenticated view; all four tabs expose their intended
functionality; keyboard navigation and focus work; the 1280x900 geometry is verified before
and after selection; playback speed is configurable before selection; submitting from Live
immediately selects the message and prepares propagation; selecting an existing message
allows viewing its propagation in Live; draft text, selections, filters, histories,
cursors, playback preferences, and topology zoom/pan survive tab changes; tab changes
create no duplicate polling (verified with real request counters) and no obsolete animation
work; and the narrow-screen layout stays usable. One harness subtlety is recorded: after a
tab round-trip, the coordinated cluster-view refresh can replace the topology node DOM
between the pointerdown and pointerup of a REAL CDP mouse click, so the browser correctly
fires no click event; the state-preservation scenario retries the real pointer input a
bounded number of times instead of falling back to synthetic `dispatchEvent` (which would
not exercise the real browser event pipeline).

**Ancillary correction.** The stale `SetRenewedSessionCookie` source comment (which overstated
the browser-side absolute-expiration guarantee) is corrected to state that Max-Age is relative
to the browser's receipt time per RFC 6265 and that the signed absolute deadline remains the
authoritative, server-re-enforced boundary. The authentication implementation itself is
unchanged.

**Limitations:**

- Not cluster-verified: the tabbed dashboard has not been exercised in a real cluster.
- The telemetry table on very narrow screens still requires horizontal scrolling with
  nowrap columns (pre-existing, recorded in the Stage 3B notes; untouched here).
- Playback presentation still lags reality by the polling interval plus collection delay
  (Stage 3C semantics, unchanged).

#### Stage 3C.2 — Propagation Visualization Refinement (implemented 2026-12-08)

**Depends on:** Stage 1 (topology), Stage 2 (telemetry collection), Stage 3A
(selected-message history and retrieval), Stage 3C (propagation playback), and
Stage 3C.1 (tabbed Live layout).

**Implementation status:** Stage 3C.2 is implemented and locally tested (2026-12-08); it is
NOT cluster-verified and NOT architect-reviewed. Full Milestone 7B acceptance remains
outstanding.

Stage 3C stepped EVERY recorded event through the animation, so a typical
five-replica propagation spent most of its steps on routine outbound attempts,
validated acknowledgments, and duplicate receptions — correct, but slow to read and
cluttered on screen. Separately, a real defect in the topology refresh cycle could
swallow a user's node selection. Stage 3C.2 refines presentation clarity and pacing,
adds an at-a-glance propagation summary, and fixes the click race. It changes
PRESENTATION ONLY: no gossip behavior, replication protocol, telemetry producer,
event semantics, recording, retrieval, history bound, authentication, endpoint,
transport, or dependency changes; no frontend framework; the established visual
identity, lifecycle colors, observer indication, identity resolution, and authority
distinctions are all preserved.

**Presentation modes.** Two modes present the SAME actual recorded telemetry —
nothing is fabricated, dropped, reordered, and no causal relationship is inferred:

- **Propagation** (the DEFAULT) steps only the recorded propagation story: origin
  storage, confirmed insertions, sender-observed failures, conflicts, expirations,
  and other non-animated observations. ROUTINE representations — outbound
  delivery attempts, validated acknowledgments, duplicate receptions — are
  SUMMARIZED, never individually stepped: they stay in the underlying history and
  in the numerical summary, they just do not consume animation steps. The progress
  line reports the exact number of summarized routine events (never silently
  dropped), and the mode badge names the active presentation.
- **Detailed traffic** preserves the Stage 3C behavior: every recorded event with
  a representation is stepped individually.

Switching modes is a USER PREFERENCE (like speed and driver mode): it cancels
transient animation work, PRESERVES the follow queue, bounded snapshot, retrieval
cursors, presented-key dedup state, accumulated marks, event collection, retained
histories, and authority information; reschedules an active playing session under
the new presentation; a paused session stays paused (a switch never silently
resumes playback); and no timer or animation frame is stranded either way.

A replay that runs out of events — including a snapshot whose FINAL entries are
routine events consumed as summaries with nothing to animate — settles to the
honest completed state: playback stops, the progress line reports the completion,
and the visible AND accessible controls synchronize with it (the control offers
Play, which restarts the same bounded snapshot; it never offers to pause a
playback that is not running and has nothing left to pause).

**Pacing.** The default dwell (700 ms) and dot-animation (600 ms) durations were
tuned so a TYPICAL five-replica propagation in the default Propagation presentation
reads within several seconds — about 1.3 s per stepped event at 1×, so five steps
take roughly six seconds. Speed remains user-adjustable (0.25× study … 4×),
Detailed traffic remains available for event-by-event replay, and the pacing
changes affect presentation only — never collection, recording, or observed
timestamps. The behavioral suite uses the documented `propStepMs` / `propAnimMs`
seams instead of these defaults.

**Compact propagation summary.** A compact summary renders near the topology and
counts OBSERVED EVENTS from the available selected-message history — derived
independently of the presentation mode and of every presentation filter, so the
events skipped as routine steps are exactly the events the counts account for.
Its honesty rules are enforced in code:

- Replica storage/insertion counts are DEDUPLICATED through the ESTABLISHED
  identity resolver: a replica recorded under its DNS alias is the SAME replica;
  ambiguous or unresolved spellings are counted separately and stay visible —
  never merged into a guessed member. Unresolved-identity counts are surfaced
  explicitly.
- Authority buckets (current / historical / unknown, including lifecycle-disabled
  with no authority context) use the established `telClassifyAuthority` rules: a
  replica with a historical observation is NEVER combined into an apparent
  current-epoch coverage result.
- The summary states explicitly that it reports "recorded observations, NOT
  verified current storage coverage" — independently verified per-replica storage
  coverage is later scope (Stage 3D) and is deliberately NOT claimed here.
- Incomplete history stays visible: browser-side eviction, unseeded or incomplete
  retrieval, and unavailable/missing sources are all reported. History that has
  NEVER been retrieved is disclosed explicitly as such — the absence of a
  retrieval session never implies completeness. When a retrieval session
  exists, the summary REUSES that session's own accounting: creation-time
  membership-coverage gaps and per-source terminal issues are disclosed, and
  server-side recorder loss (events the recorders evicted or dropped before
  retention) is aggregated from the same per-replica counters the telemetry
  panel reports.

**Topology click-race correction.** Every topology refresh used to replace the
whole node layer (`innerHTML = ""` plus rebuild). A refresh landing between a
pointer press and release replaced the pressed element, so press and release
shared no target and Chrome fired NO click — the user's selection was swallowed.
The node `<g>` elements are now keyed by `data-identity` and UPDATED IN PLACE
(attributes, labels, title, state); only genuinely new or departed members are
created or removed, and only the non-interactive edge/observer layers (never hit
targets) are rebuilt. The order-enforcement step moves ONLY nodes whose position
actually changed — it never re-appends an already-connected node, because
re-appending detaches and re-reattaches the element, and Chrome suppresses the
click when the press target is detached mid-gesture (moving a DIFFERENT node is
harmless; moving the pressed node is not). This is keyed reuse of the existing
elements — deliberately NOT a virtual DOM or rendering framework. Keyboard focus
survives reuse naturally, and the click/keydown handlers resolve the replica from
the element's `data-identity` at event time (never from a stale closure). The
correction is verified with a DETERMINISTIC single-press-release regression (a
trusted CDP mouse press and release across a topology refresh, with NO retry)
plus a negative control (a genuinely replaced node swallows the click, pinning the
browser semantics rather than the app behavior).

**Live dashboard.** The selected-message panel in Live is enriched with the
message body, origin, created timestamp, confirmation status, and a compact
message ID, so the user can read what was submitted while watching it propagate.
The playback controls moved into the topology header bar directly above the
diagram, keeping the whole propagation surface — controls, topology, summary —
together. The 1280x900 simultaneous-visibility geometry from Stage 3C.1 is
preserved with the more compact control bar.

**Testing.** The headless-Chrome behavioral suite grew from 118 to 128 scenarios
(required gate; `expectedBrowserScenarioCount` kept in sync): Propagation is the
default view (routine representations summarized, every representation stepped
under Detailed traffic); a presentation switch preserves history, cursors, marks,
and the follow queue and never strands work (including a paused session that stays
paused); the summary is identity-deduplicated and authority-aware (a DNS alias
merges into its canonical replica; historical observations never inflate
current-epoch coverage); the summary discloses incomplete history honestly; a
single trusted press-release selects a node across a topology refresh with no
retry; a replaced node demonstrably swallows the click (negative control); and the
enriched live selected-message panel renders body, origin, timestamp,
confirmation, and compact ID. The final-acceptance corrections added three
regressions: an ENTIRELY routine replay snapshot and a snapshot whose FINAL entry
is routine both settle to the honest completed state (no stranded
`playing=true` with no timer or frame) with the visible and accessible controls
synchronized; the summary discloses unretrieved history (no retrieval session)
and server-side recorder loss explicitly; and a retrieval session's membership
gaps and per-source issues are surfaced through the summary's own accounting.
The visual-acceptance set grew from 23 to 28
captures: propagation-mode dense five-replica light/dark/narrow plus
detailed-traffic dense dark/narrow; the pre-existing dense captures now drive
Detailed traffic explicitly (their implicit reliance on "everything is stepped"
would otherwise have broken under the new default).

**Limitations:**

- Not cluster-verified and not architect-reviewed.
- The summary reports recorded observations only; it never claims verified
  current-epoch storage coverage (per-replica storage verification is Stage 3D
  scope).
- Playback presentation still lags reality by the polling interval plus
  collection delay (Stage 3C semantics, unchanged).
- The telemetry table on very narrow screens still requires horizontal scrolling
  with nowrap columns (pre-existing, recorded in the Stage 3B notes; untouched
  here).

#### Follow-up — Automatic propagation-history retrieval (implemented 2026-12-09, final-acceptance corrections 2026-12-10)

**Depends on:** Stage 2 (telemetry collection), Stage 3A (selected-message history,
bounded retrieval sessions, and the shared request-ownership slot), Stage 3C/3C.1/3C.2
(the Live view, playback, and the selected-message panel).

**Implementation status:** implemented and locally tested (2026-12-09); six
independently reproduced defects from the 2026-12-09 architect review corrected
(2026-12-10 — see "Final-acceptance corrections" below); NOT cluster-verified and
NOT yet re-accepted by the architect. Full Milestone 7B acceptance remains
outstanding.

Viewing an EXISTING message's propagation was cumbersome: the operator had to visit
the Telemetry tab, start the retrieval, possibly continue it across budget actions,
and then return to Live — all manual steps for what is one intent ("show me this
message's propagation"). This follow-up makes the Messages-row "View propagation in
Live" action do the whole job in one click. It is a frontend usability layer ONLY:
no gossip, authentication, telemetry API, endpoint, transport, or infrastructure
change; no new retrieval implementation; no second polling loop; no frontend
framework.

**One entry point, one mechanism.** EVERY message row offers "View propagation in
Live". Clicking it (real pointer input — the behavioral suite clicks the actual
rendered button) selects the message, opens the Live view, and retrieves its
available retained propagation history AUTOMATICALLY:

- The automatic continuation drives the SINGLE existing `telHistRetrieve` session
  machinery — sessions, fixed source sets, pinned stream identities, cursors,
  membership accounting, the shared request-ownership slot, and generation/abort
  cancellation. There is no second retrieval implementation and no new endpoint.
- The run is bounded by EXPLICIT budgets: the existing per-action page/request
  budget (reset per action) plus an outer bound of 4 automatic actions
  (`SELMSG_AUTO_MAX_ACTIONS`) and a 20 s elapsed-time budget
  (`SELMSG_AUTO_BUDGET_MS`), both overridable through the documented
  `GossipGridTestHooks` seams (`selMsgAutoMaxActions` / `selMsgAutoBudgetMs`) for
  deterministic testing. The elapsed-time budget is enforced with a MONOTONIC
  clock (`performance.now`, `Date.now` fallback) and is checked BEFORE EVERY page
  request — not only between automatic actions — and the run's single one-shot
  timer aborts whatever request is in flight when the deadline elapses through the
  EXISTING cancellation mechanism (`retrieveAbortCtrl`), so the budget genuinely
  bounds in-flight work. A budget stop leaves an honest `budget_exhausted` outcome
  with Continue available — the run never loops without limit and never claims
  completeness it did not reach.
- The automatic run COORDINATES with normal polling through the shared
  request-ownership slot: when a live telemetry poll owns the slot, the run WAITS
  for it to release (an event-driven handoff via `telWaitForSlotFree`, bounded by
  the SAME remaining elapsed-time budget) instead of silently skipping retrieval.
  There is NO second polling loop and NO overlapping request; the waiting state
  renders honest feedback in Live and the run stays cancellable through the
  existing cancellation paths. Waiter bookkeeping is strictly bounded: a run
  holds at most ONE waiter, EVERY shared-state mutation in the handoff
  continuation is guarded by the run's identity, and an obsolete waiter is
  cancelled and removed immediately when the run stops or is cancelled (never
  left to accumulate until its timeout).
- Every automatic run carries a per-run GENERATION identity (`selMsgAutoGen`).
  Cancellation bumps the generation, so an obsolete continuation of a cancelled
  run — even for the SAME message restarted afterwards — can never stop or advance
  a newer run; every continuation point (action resolution, slot-handoff wake)
  verifies it is still the current run.
- Redundant retrieval is avoided: re-opening an ALREADY-SELECTED message whose
  session is complete and usable reuses that session (replay re-prepared, zero new
  requests). "Retry" in Live starts a fresh session; "Continue" resumes the SAME
  session (cumulative accounting keeps growing).
- Cancellation is total: a selection change, deselection, or hidden document stops
  the automatic run, and the generation/abort guards ensure a delayed response for
  the old selection can never modify the new message's state or history.
- Newly submitted messages are unaffected: immediate submission confirmation and
  Follow-mode collection behavior are preserved (retrieval is only ever an explicit
  action or the View-propagation entry).

**Compact Live feedback.** The Live selected-message panel gains a compact
retrieval disclosure (`aria-live` status line + contextual controls): in-flight
progress ("Retrieving retained history… page N/5") or an explicit WAITING line
while a live poll owns the shared slot, and exactly ONE honest outcome when
retrieval ends. The outcome classification distinguishes EVERY terminal condition
and never conflates them — `complete` (retained history retrieved from every
observed source), `partial` (gaps / incomplete membership), `budget_exhausted`
(GENUINE budget stop with work still pending), `request_failed` (an ACTUAL
HTTP/network failure — the remaining sources stay pending and retriable, and this
is never misreported as budget exhaustion), `cancelled` (the run was cancelled by
a selection change or document hide), `unavailable` (one or more sources could not
be observed), and `empty` (no retained events match — NEVER "never propagated").
Retry is offered when a fresh run makes sense and Continue ONLY while genuine
pending work remains. An empty matching-event history NEVER conceals unavailable
sources or incomplete membership — those are classified FIRST. The same
completeness check precedes the empty verdict for EVERY incomplete source
outcome (reported gaps, stream restarts, disabled or unestablished recorders): a
retrieval that matched zero events but whose sources reported incomplete
outcomes is classified `partial` WITH explicit disclosure — never `empty`. The
actual run termination reason is preserved independently of whether a retrieval
session exists: if the budget expires — or the run is cancelled — while waiting
for the shared request slot BEFORE any session was created, the outcome is
`budget_exhausted` or `cancelled` (never `not_retrieved`) and Retry restarts the
automatic run within a fresh budget. The feedback is
visible in Live itself; the Telemetry tab is never required for the common path,
and manual Telemetry retrieval with its full per-source diagnostics remains
unchanged. The empty outcome explicitly states that missing retained history does
NOT mean the message was never propagated.

**Replay preparation.** When an automatic run genuinely finishes with available
history, replay is prepared automatically through the EXISTING bounded replay
machinery — playback speed, presentation mode, and the snapshot/queue/mark bounds
are untouched. An explicit View-propagation or Retry action makes the newly
retrieved history available in the prepared replay EVEN WHEN playback is already
in Replay mode carrying a stale snapshot: if the replay is NOT actively playing
(paused at the start/end or stale), the snapshot is REFRESHED in place so the new
history is presented; if it IS actively playing, the running snapshot is NEVER
mutated (the bounded-snapshot semantics stay intact and the next replay picks up
the newer history). A run that stops with partial but usable history is made
conveniently replayable the same way. An empty result prepares no replay.

**Preserved invariants.** Live collection cursors are never read or written by the
automatic driver (historical cursors stay separate); the shared live/history
request-ownership slot is unchanged (live polling and retrieval still never
overlap); the Telemetry panel's manual Retrieve/Continue and detailed diagnostics
are unchanged; the established resource bounds (history cap, per-action budgets,
playback bounds) are unchanged.

**Resource bounds (additions):**

| Bound | Value | Purpose |
| --- | --- | --- |
| SELMSG_AUTO_MAX_ACTIONS | 4 | Maximum automatic continuation actions per automatic run |
| SELMSG_AUTO_BUDGET_MS | 20000 | Elapsed-time budget per automatic run |

**Frontend interface (additions):** `window.GossipGridSelectedHistory` gains
`viewPropagation(messageId)` (the programmatic entry point — behavioral tests
exercise the ACTUAL rendered button), `retrievalOutcome()` (the honest outcome
classification: state + text + canContinue + detail), and `autoRetrievalBounds()`
(the explicit outer bounds).

**Testing.** The headless-Chrome behavioral suite grew from 128 to 148 scenarios
(required gate). The nine original scenarios (128→137) verify, through real pointer
input on the actual rendered controls: the View-propagation interaction end to end
(select + navigate + automatic retrieval + outcome rendered in Live without any
Telemetry visit); automatic multi-page continuation across actions (a six-page
stream completes from one click, live cursors preserved); the action budget and the
elapsed-time budget each stopping a run honestly with pending work and offering
Continue directly in Live (Continue resuming the SAME session — the stub's scripted
telemetry mode gained an optional per-request delay to make the elapsed-time budget
deterministic); the distinct empty / partial / unavailable outcomes (empty never
claiming non-propagation and preparing no replay; a reported gap never complete; an
unobservable source never complete or plain-partial); in-flight progress visibility
and selection-change isolation (the obsolete run cancelled, the delayed response
never affecting the new message, no request fallout); and reuse of a usable
completed session without redundant requests. The 2026-12-10 final-acceptance
corrections then added eight scenarios (137→145) — real browser regressions for the
reproduced defects: automatic retrieval WAITING for an in-flight live poll to
release the shared slot (honest waiting feedback, cancellation while waiting, no
second polling loop); genuine elapsed-time-budget enforcement (the deadline checked
before EVERY page request, monotonic clock, the one-shot timer aborting in-flight
work through the existing cancellation — an overrunning request is the last one);
honest outcome classification (an actual request failure is never reported as
budget exhaustion; an all-sources-unavailable session is never `not_retrieved`; an
empty matching-event history never conceals unavailable sources or incomplete
membership; cancellation is its own outcome); hidden-document cancellation
refreshing the Live feedback and a per-run generation guard isolating a cancelled
run from a restarted run of the SAME message; replay preparation from newly
retrieved history (a stale empty snapshot is refreshed once retrieval settles while
an ACTIVELY playing snapshot is never mutated; speed and presentation preferences
persist); and a HEALTHY, source-consistent cluster-view end-to-end scenario (real
message-row click → Live → retrieval → replay → the recorded insertion ANIMATED
between two valid rendered replicas — moving dot observed in flight, final mark and
ring geometry between the replicas' rendered positions). The 2026-12-10
boundary-condition corrections then added three scenarios (145→148): a budget
expiry during the shared-slot wait BEFORE any retrieval session exists reports
the preserved termination reason `budget_exhausted` (cancellation likewise —
never `not_retrieved`, with a meaningful Retry); an obsolete slot waiter cannot
corrupt a newer run (every shared-state mutation is guarded by run identity and
obsolete waiters are cancelled immediately); and an empty matching-event history
with a terminal `gap` source status is classified `partial` with explicit
disclosure — the completeness check precedes the empty verdict.

**Limitations:**

- Not cluster-verified. The 2026-12-09 architect review reproduced six defects,
  all corrected on 2026-12-10; re-acceptance is still pending.
- The automatic run is bounded BY DESIGN: a budget-exhausted run requires an
  explicit Continue — it never silently continues forever.
- The elapsed-time budget bounds in-flight work through cancellation, so a single
  request already underway is aborted at the deadline; the budget is a hard
  automatic-run bound (the underlying request's own timeout is unchanged).
- The Live disclosure is deliberately compact; per-source diagnostics remain in
  the Telemetry panel.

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
- **Known identity-vocabulary caveat (Stage 2 implementation, carried into Stage 3):** peer
  identity is NOT a single vocabulary across telemetry producers. The anti-entropy engine's
  per-peer bookkeeping key (`peerKey` in `internal/antientropy`) is the canonical pod identity
  when known, but falls back to the full DNS expected identity when `PeerTarget.PodIdentity`
  is empty (before discovery has confirmed a pod identity). The same logical peer can
  therefore appear under two spellings (short pod name vs full DNS FQDN) depending on when
  the event was recorded. This is deliberate and bounded (never a raw network address), and
  changing the recorded identity now would alter the Stage 2 contract; Stage 3 correlation
  must canonicalize both spellings through the same identity canonicalization the cluster
  view uses for membership, and must never treat the two spellings as distinct peers.
- **Addressed for visualization by Stage 3B (2026-12-07), identity resolution corrected after
  architect review (2026-12-07):** the cluster view reports an explicit per-member alias mapping
  (`identity_aliases`) derived from established canonical identity information, and the frontend
  resolver canonicalizes both spellings to one membership identity for DISPLAY ONLY using that
  mapping plus exact membership identities. Recorded identities, the Stage 2 wire contract,
  certificate validation, authorization, discovery behavior, and epoch fencing are unchanged, and
  an identity with no established evidence is reported `unresolved` rather than guessed. An
  earlier revision resolved a DNS alias on a unique strict dot-boundary prefix match; that rule
  was WRONG — with short Pod identities in membership it is the prohibited first-label matching
  under another name, so `gossipgrid-1.other-namespace.svc.cluster.local` and
  `gossipgrid-1.unrelated.example` would both have resolved to `gossipgrid-1`. Prefix and suffix
  inference is gone entirely. Stage 3 correlation must reuse
  `window.GossipGridTopology.resolveIdentity()` rather than inventing a second vocabulary; the
  backend caveat itself (two spellings can be recorded for one peer) still stands.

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
- **M7A** (Kubernetes deployment) — the cluster view (Stage 1) works in the staging cluster
  without any additional configuration and required no new Helm values (exercised in the canonical
  lifecycle-enabled deployment, 2026-12-04); Stage 2 telemetry adds
  the opt-in `telemetry.enabled` / `telemetry.capacity` / `telemetry.retention` Helm values
  (disabled by default), so a telemetry-enabled deployment sets them explicitly (set explicitly and
  exercised live in the canonical deployment on 2026-12-06 — see the
  [Stage 2 telemetry results](stage-2-telemetry-results.md)).

## Live verification results

The 2026-12-06 live acceptance run for Stage 2 is recorded in
[stage-2-telemetry-results.md](stage-2-telemetry-results.md): the controlled rolling upgrade, live
message propagation and its recovered event accounting, incremental collection of retained server
history after the browser's bounded history wrapped, and a controlled single-replica stream
restart. The reusable operator procedure and its per-section exercised-vs-outstanding breakdown are
in [stage-2-telemetry-acceptance.md](stage-2-telemetry-acceptance.md).

The follow-up items surfaced by that run (separate selected-message propagation history, retained
historical event retrieval, stable topology positioning across observer changes, event-category
filters, compact expandable diagnostics, propagation animation with adjustable replay speed,
identity normalization and authority uncertainty, anti-entropy failure visibility and per-replica
convergence evidence) are recorded there as **Stage 3** work and are **not** implemented here. The
topology remains dynamic and derived from actual authorized membership; it must never hardcode a
fixed replica count.

## ADR

See [ADR-0004: Cluster view as a composed read-only aggregation](decisions/0004-cluster-view.md)
for the decision record.
