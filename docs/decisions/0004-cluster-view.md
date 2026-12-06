# ADR-0004: Cluster view as a composed read-only aggregation

**Status:** Implemented (Stage 1) · **Date:** 2026-11-24 (proposed) · **Implemented:** 2026-12-04

**Post-implementation correction (2026-12-04):** this ADR's wording was amended after architect
review to match the shipped behavior: the aggregation budget is 9 s (not 10 s) and starts before
admission; overload is rejected promptly with HTTP 503; concurrent peer requests are bounded
process-wide; and observation failures are classified into explicit outcomes rather than
collapsed into `unreachable`. The corrected Stage 1 description lives in
[cluster-visualization.md](../cluster-visualization.md). Stage 1 was **successfully exercised in
the canonical lifecycle-enabled Kubernetes deployment on 2026-12-04 (CST)** (application revision
`aea7ef4fcd93f519bf9a870190574a62681373c1`; see the
[canonical deployment record](../kubernetes-deployment.md#canonical-deployment-record-2026-12-04));
full Milestone 7B acceptance remains outstanding, so Stage 1 is **not** marked fully accepted.

## Context

The M6 browser UI provides a per-replica diagnostics panel. For a multi-replica cluster, an
operator must open one browser session per pod to see the full picture: which replicas are
ready, which are syncing, whether all are on the same epoch, and whether message counts
converge. There is no single view that composes this information from all reachable replicas.

The existing `GET /internal/status` peer endpoint (M4A) already returns the pod identity,
node ID, version, lifecycle state, readiness, bootstrap-source eligibility, and (when
lifecycle is enabled) the epoch envelope headers (cluster ID, epoch ID, generation) for each
peer over mTLS. The `PeerStatusInfo` struct does **not** include message counts or
initial-sync progress — those belong to the M6B Stage 2 telemetry foundation, which is now
**implemented** (2026-12-05) as a separate, bounded native event stream: each replica records
observed events in-process (`internal/telemetry`), serves them read-only to authenticated
peers over mTLS (`GET /internal/telemetry`), and the web handler aggregates every member's
page into the session-authenticated `GET /api/telemetry`. Status and telemetry remain
deliberately separate sources; they are never merged into one fabricated view. Every retained
event is stamped with the authority context (cluster/epoch) established at record time —
unknown authority stays unknown and is never retroactively relabeled — and reads support
incremental per-source cursors with explicit gap, stream-restart, and continuation reporting,
so a snapshot never implies complete history. The
local replica's `peertls.Client` already has a `GetStatus` method. The discovery snapshot
already lists the expected peers. The lifecycle state, reachability, and epoch data are
already available; the message-count and sync-progress data comes from the Stage 2
telemetry stream.

## Decision

Add a **read-only cluster view** page to the existing M6 browser UI. The web handler (on the
local replica) aggregates the local diagnostics (in-process) with a bounded, per-peer
`GET /internal/status` request to each peer in the discovery snapshot, and renders a composed
`ClusterView` document. The browser never connects to peer mTLS endpoints directly; the
aggregation happens server-side on the local replica.

Key constraints:

- **Read-only.** The cluster view does not expose any mutation endpoint. It reads the same data
  the existing diagnostics and peer status endpoints already expose.
- **Bounded.** A per-peer timeout (3 s) and a total aggregation budget (9 s — below the public
  server's 10 s `WriteTimeout` and started before admission to aggregate work) prevent the web
  handler from blocking indefinitely. At most two aggregations run simultaneously and a third is
  rejected promptly with HTTP 503 (no waiting queue); at most five peer status requests are in
  flight process-wide. Failure modes are classified explicitly — `unreachable` only for confirmed
  transport failures, with `peer_rejected`, `incomplete`, `local_blocked`, `invalid_response`,
  `not_attempted`, and `missing_discovery` for the rest — so an unobservable peer is reported as
  such, never as an error for the page as a whole.
- **Eventual, not continuous.** The view reflects the state at the moment of aggregation. A
  page reload or a bounded auto-refresh (15 s, vanilla JS `setTimeout`) is the update mechanism.
  No WebSocket, no SSE, no polling tighter than 5 s.
- **No new transport, no new authorization, no metrics export, no Kubernetes API integration.**
  The cluster view reuses the existing `peertls.Client`, the existing `GET /internal/status`
  endpoint, the existing M6 authentication, and the existing discovery snapshot.

## Consequences

- A new `ClusterView` struct and `GET /api/clusterview` handler in `internal/web`. The browser
  template is a new tab in the existing UI (vanilla JS, no external assets, no build pipeline).
- The aggregation is best-effort: a peer that is unreachable, in a different epoch, or in
  `RECOVERY_REQUIRED` is reported as such. The view does not attempt to "fix" or "promote" any
  replica.
- The convergence indicator (all replicas report the same observed message count) is a
  **heuristic**, not a proof: ID-only anti-entropy cannot detect same-ID content divergence
  (M4C limitation). The view must be labelled accordingly. The message count is an observed
  telemetry value (M6B Stage 2), not a field in the current `PeerStatusInfo` struct.
- The cluster view works identically in local development (static discovery) and in-cluster
  (DNS discovery). Stage 1 required no new Helm values; Stage 2 telemetry adds the opt-in
  `telemetry.*` Helm values (disabled by default).
- The cluster view is Stage 1 of Milestone 6B (the complete M6B feature roadmap: Stage 1
  composed status aggregation — implemented; Stage 2 bounded telemetry event buffers —
  implemented 2026-12-05 and corrected after architect review the same day (fixed-length ring
  with rolling retention and explicit eviction accounting, exact cursor boundary semantics,
  record-time authority stamping, incremental per-source collection, and one shared diagnostic
  resource budget across both diagnostic endpoints), including the peer `GET /internal/telemetry`
  read endpoint and the session-authenticated `GET /api/telemetry` aggregation whose UI panel
  piggybacks on the cluster view's bounded polling lifecycle rather than adding a second timer; Stage 3
  propagation/reconciliation visualization; Stage 4 lifecycle/resilience visualization; see
  [cluster-visualization.md](../cluster-visualization.md)). It is a sub-milestone after 6,
  before 7B. It does not block 7B: the lifecycle enforcement and in-cluster recovery tests
  do not depend on a cluster view.
- Metrics export (Prometheus `/metrics`, OpenTelemetry) is **not** part of 6B. It is a
  candidate for Milestone 9.
- **Visual design.** The native SVG cluster view must reuse the color and state conventions
  defined in [visual-design.md](../visual-design.md) — the same semantic accent palette and
  state-color mapping used across the Mermaid diagram set. This is a design reference only;
  no redesign or implementation is included in this ADR.

References: [cluster-visualization.md](../cluster-visualization.md),
[architecture.md](../architecture.md), [M4C anti-entropy limitations](../gossip-and-bootstrap.md#anti-entropy-milestone-4c--implemented-2026-11-20).
