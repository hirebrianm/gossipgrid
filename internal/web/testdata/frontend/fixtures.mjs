// Synthetic cluster-view fixtures shared by the behavioral test harness and
// the visual-acceptance screenshot tool. All identities and metadata are
// clearly test data — nothing here comes from a live cluster.

export function localReplica(extra = {}) {
  return Object.assign({
    identity: "gossipgrid-0",
    node_id: "gossipgrid-0",
    is_local: true,
    is_expected: true,
    discovery_state: "local",
    observation_outcome: "observed",
    lifecycle_state: "READY",
    lifecycle_authorized: true,
    ready: true,
    metadata_present: true,
    cluster_id: "cluster-1",
    epoch_id: "epoch-1",
    generation: 3,
    version: "v0.1.0-test",
    cert_fingerprint: "aabbccddeeff00112233445566778899aabbccdd",
    observed_at: "2026-12-04T12:00:00Z",
  }, extra);
}

export function remoteReplica(identity, extra = {}) {
  return Object.assign({
    identity,
    node_id: identity,
    is_local: false,
    is_expected: true,
    discovery_state: "discovered",
    observation_outcome: "observed",
    lifecycle_state: "READY",
    lifecycle_authorized: true,
    metadata_present: true,
    cluster_id: "cluster-1",
    epoch_id: "epoch-1",
    generation: 3,
    version: "v0.1.0-test",
    observed_at: "2026-12-04T12:00:00Z",
  }, extra);
}

export function cvFixture(replicas, extra = {}) {
  const ids = replicas.map((r) => r.identity);
  const outcome = (r) => r.observation_outcome;
  return Object.assign({
    cluster_id: "cluster-1",
    epoch_id: "epoch-1",
    generation: 3,
    observer_id: "gossipgrid-0",
    observer_node_id: "gossipgrid-0",
    observer_version: "v0.1.0-test",
    lifecycle_enabled: true,
    lifecycle_state: "READY",
    lifecycle_authorized: true,
    ready: true,
    readiness_known: true,
    discovery_mode: "static",
    discovery_stale: false,
    discovery_complete: true,
    discovery_last_updated: "2026-12-04T11:59:00Z",
    expected_replicas: ids.length,
    expected_identities: ids,
    aggregated_at: "2026-12-04T12:00:01Z",
    ready_count: replicas.filter((r) => r.lifecycle_state === "READY").length,
    observed_count: replicas.filter((r) => outcome(r) === "observed").length,
    unreachable_count: replicas.filter((r) => outcome(r) === "unreachable").length,
    unavailable_count: replicas.filter((r) =>
      ["incomplete", "peer_rejected", "local_blocked", "invalid_response", "not_attempted"].includes(outcome(r))).length,
    missing_count: replicas.filter((r) => outcome(r) === "missing_discovery").length,
    discovered_peer_count: replicas.filter((r) => ["discovered", "unexpected"].includes(r.discovery_state)).length,
    partial_aggregation: replicas.some((r) => outcome(r) !== "observed"),
    epoch_consistency: "consistent",
    replicas,
  }, extra);
}

export const healthy3 = () => cvFixture([
  localReplica(),
  remoteReplica("gossipgrid-1"),
  remoteReplica("gossipgrid-2"),
]);

// healthy5 is the acceptance-screenshot "healthy 5-replica" fixture.
export const healthy5 = () => cvFixture([
  localReplica(),
  remoteReplica("gossipgrid-1"),
  remoteReplica("gossipgrid-2"),
  remoteReplica("gossipgrid-3"),
  remoteReplica("gossipgrid-4"),
]);

// --- Telemetry fixtures (Milestone 6B Stage 2) ------------------------------
// Shape mirrors GET /api/telemetry (TelemetryView): local collection state
// plus per-replica bounded pages (telemetry.Page). Kind/Outcome are the
// JSON wire strings, exactly as the recorder serializes them.

export function telEvent(extra = {}) {
  return Object.assign({
    stream_id: "00000000000000000000000000000000",
    seq: 1,
    timestamp: "2026-12-04T12:00:00Z",
    node_id: "gossipgrid-0",
    kind: "message_local",
    outcome: "stored",
    message_id: "",
    peer: "",
    attempt: 0,
    reason: "",
    prev_state: "",
    new_state: "",
    counts: {},
  }, extra);
}

// telPage builds one replica's telemetry.Page (events must be oldest-first).
export function telPage(streamId, events, extra = {}) {
  return Object.assign({
    enabled: true,
    stream_id: streamId,
    node_id: "gossipgrid-0",
    events,
    first_seq: events.length ? events[0].seq : undefined,
    last_seq: events.length ? events[events.length - 1].seq : undefined,
    count: events.length,
    capacity: 1024,
    gap_before_cursor: false,
    stream_restarted: false,
    counters: {
      recorded: events.length, evicted_capacity: 0, evicted_age: 0,
      dropped_contention: 0, dropped_invalid: 0, by_kind: {},
    },
  }, extra);
}

export function telReplica(identity, telemetry, extra = {}) {
  return Object.assign({
    identity,
    node_id: identity,
    is_local: false,
    discovery_state: "discovered",
    observation_outcome: "observed",
    observed_at: "2026-12-04T12:00:01Z",
    telemetry,
  }, extra);
}

export function telView(replicas, extra = {}) {
  const outcome = (r) => r.observation_outcome;
  return Object.assign({
    enabled: true,
    node_id: "gossipgrid-0",
    stream_id: "00000000000000000000000000000000",
    capacity: 1024,
    event_limit: 20,
    aggregated_at: "2026-12-04T12:00:01Z",
    // Authority classification context (Milestone 6B Stage 2, section 3).
    // Default: lifecycle-disabled with unknown authority — the honest zero
    // value (no context published), exactly as an un-wired aggregator
    // reports it.
    authority: { lifecycle_enabled: false },
    observed_count: replicas.filter((r) => outcome(r) === "observed").length,
    // Mirrors the server's outcome->count classification exactly
    // (internal/web/telemetry.go): unreachable counts as UNAVAILABLE —
    // every non-observed, non-missing_discovery outcome does.
    unavailable_count: replicas.filter((r) =>
      ["unreachable", "incomplete", "peer_rejected", "local_blocked", "invalid_response", "not_attempted"].includes(outcome(r))).length,
    missing_count: replicas.filter((r) => outcome(r) === "missing_discovery").length,
    partial_aggregation: replicas.some((r) => outcome(r) !== "observed"),
    replicas,
  }, extra);
}

// disabledTelView is the honest disabled state: enabled=false, no events.
export const disabledTelView = () => telView([], { enabled: false });