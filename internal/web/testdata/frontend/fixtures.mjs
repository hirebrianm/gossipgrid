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