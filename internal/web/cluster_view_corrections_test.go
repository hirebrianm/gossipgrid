package web

import (
	"context"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/discovery"
	"gossipgrid/internal/peertls"
)

// Targeted-correction regressions for the Milestone 6B Stage 1 architect
// review (final corrections pass). Each test addresses one accepted-scope
// correction:
//
//  1. a successful observation must clear the obsolete "not attempted"
//     diagnostic and MetadataPresent must describe actual cluster/epoch
//     metadata, not a lifecycle state string;
//  2. standalone/default configuration membership: a real discovery
//     Manager in off mode with one expected replica represents the ACTUAL
//     local node, never an invented Kubernetes ordinal; unknown expected
//     membership is never reported as confirmed unexpected membership;
//  3. epoch consistency requires valid local authority metadata, stable
//     authority across the aggregation, and established expected
//     membership;
//  4. membership rows and observation work are capped, omission is
//     explicitly accounted for, and application shutdown cancels in-flight
//     aggregation.

// --- Correction 1: successful-observation diagnostic ---

func TestClusterView_ObservedClearsObsoleteNotAttemptedDiagnostic(t *testing.T) {
	// A successfully observed replica must NEVER simultaneously report
	// that observation was not attempted: applyObservedStatus clears the
	// obsolete pre-observation failure reason. The peer's OWN separately
	// reported reason is preserved in RemoteReason.
	querier := newMockPeerQuerier()
	info := observedPeer("gossipgrid-1")
	info.DiagnosticReason = "peer-reported internal reason"
	querier.setResponse("gossipgrid-1", info)

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "gossipgrid-1")
	if rv.ObservationOutcome != outcomeObserved {
		t.Fatalf("outcome = %q, want observed", rv.ObservationOutcome)
	}
	if rv.DiagnosticReason != "" {
		t.Errorf("observed replica still carries a diagnostic reason %q; the obsolete "+
			"not-attempted failure reason must be cleared on successful observation", rv.DiagnosticReason)
	}
	if strings.Contains(rv.DiagnosticReason, "not attempted") {
		t.Error("observed replica must not report that observation was not attempted")
	}
	// The peer's separately reported reason is preserved, not confused
	// with the local diagnostic.
	if rv.RemoteReason != "peer-reported internal reason" {
		t.Errorf("RemoteReason = %q, want the peer's own reported reason preserved", rv.RemoteReason)
	}
}

func TestClusterView_MetadataPresentRequiresClusterEpochMetadata(t *testing.T) {
	// MetadataPresent describes ACTUAL cluster/epoch authority metadata
	// presence. A successful response carrying only a lifecycle state
	// string does NOT make metadata present (locally or remotely).
	querier := newMockPeerQuerier()
	// Remote: lifecycle state only, no cluster/epoch metadata.
	querier.setResponse("gossipgrid-1", &peertls.PeerStatusInfo{
		NodeID:         "gossipgrid-1",
		Version:        "test-v1",
		LifecycleState: "READY",
	})
	// Remote: full cluster/epoch metadata.
	querier.setResponse("gossipgrid-2", observedPeer("gossipgrid-2"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)

	// Local diagnostics: lifecycle enabled and READY, but NO cluster/epoch
	// metadata accepted yet.
	local := testLocal(true)
	local.ClusterID = ""
	local.EpochID = ""
	local.Generation = 0
	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return local },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		true,
		nil,
	)
	view := callClusterView(t, agg)

	stateOnly := replicaFor(t, view, "gossipgrid-1")
	if stateOnly.MetadataPresent {
		t.Error("a response with only a lifecycle state string must not report metadata present")
	}
	if stateOnly.ObservationOutcome != outcomeObserved {
		t.Errorf("outcome = %q, want observed", stateOnly.ObservationOutcome)
	}
	withMeta := replicaFor(t, view, "gossipgrid-2")
	if !withMeta.MetadataPresent {
		t.Error("a response with cluster/epoch metadata must report metadata present")
	}
	localRow := replicaFor(t, view, "gossipgrid-0")
	if localRow.MetadataPresent {
		t.Error("local row without cluster/epoch metadata must not report metadata present")
	}
}

// --- Correction 2: standalone and expected membership ---

// mapDiscoverySnapshot mirrors the production main.go mapping of a real
// discovery.Snapshot into the cluster view's discovery input.
func mapDiscoverySnapshot(ds discovery.Snapshot, expectedReplicas int) ClusterViewDiscovery {
	peers := make([]ClusterViewPeer, 0, len(ds.Peers))
	for _, p := range ds.Peers {
		id := p.PodIdentity
		if id == "" {
			id = p.Hostname
		}
		peers = append(peers, ClusterViewPeer{
			Identity:    id,
			DialAddr:    p.Address,
			PodIdentity: p.PodIdentity,
		})
	}
	expected := make([]string, len(ds.ExpectedIdentities))
	for i, id := range ds.ExpectedIdentities {
		expected[i] = id.Hostname
	}
	var localNodeID string
	if ds.LocalNode != nil {
		localNodeID = ds.LocalNode.PodIdentity
	}
	return ClusterViewDiscovery{
		Mode:               string(ds.Mode),
		Stale:              ds.Stale,
		LastUpdated:        ds.LastUpdated,
		ExpectedReplicas:   expectedReplicas,
		ExpectedIdentities: expected,
		DiscoveredPeers:    peers,
		LocalNodeID:        localNodeID,
	}
}

func TestClusterView_StandaloneDefaultConfigurationRepresentsActualLocalNode(t *testing.T) {
	// The DEFAULT configuration: NodeID is the operating-system hostname
	// (here an arbitrary hostname unrelated to any StatefulSet), discovery
	// mode off, ExpectedReplicas 1, StatefulSetName "gossipgrid". The real
	// discovery Manager still supplies gossipgrid-0 as the configuration-
	// derived expected ordinal — but the cluster view must represent the
	// ACTUAL local node, not an invented missing Kubernetes ordinal.
	// Replication discovery semantics are unchanged: the discovery snapshot
	// itself still carries the ordinal list.
	nodeID := "standalone-dev-box"
	discMgr := discovery.NewManager(discovery.Config{
		Mode:             discovery.ModeOff,
		ExpectedReplicas: 1,
		StatefulSetName:  "gossipgrid",
		NodeID:           nodeID,
	}, nil, nil)
	if err := discMgr.Start(t.Context()); err != nil {
		t.Fatalf("discovery.Start: %v", err)
	}
	defer discMgr.Shutdown()

	ds := discMgr.Snapshot()
	// Discovery semantics unchanged: the configuration-derived ordinal list
	// is still present in the snapshot, and the local node identity cannot
	// be established for an unrelated hostname.
	if len(ds.ExpectedIdentities) != 1 || ds.ExpectedIdentities[0].Hostname != "gossipgrid-0" {
		t.Fatalf("discovery snapshot expected identities = %v, want the unchanged configuration default [gossipgrid-0]", ds.ExpectedIdentities)
	}
	if ds.LocalNode != nil {
		t.Fatalf("discovery must not establish a pod identity for an unrelated hostname, got %+v", ds.LocalNode)
	}
	disc := mapDiscoverySnapshot(ds, 1)

	querier := newMockPeerQuerier()
	// The local diagnostics carry the actual standalone hostname.
	local := testLocal(true)
	local.NodeID = nodeID
	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return local },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		true,
		nil,
	)
	view := callClusterView(t, agg)

	if len(view.Replicas) != 1 {
		rows := make([]string, 0, len(view.Replicas))
		for _, rv := range view.Replicas {
			rows = append(rows, rv.Identity+"("+rv.DiscoveryState+")")
		}
		t.Fatalf("standalone view has %d rows %v, want exactly 1 (the actual local node; no invented gossipgrid-0 ordinal)", len(view.Replicas), rows)
	}
	row := view.Replicas[0]
	if !row.IsLocal {
		t.Error("the single row must be the local node")
	}
	if row.Identity != nodeID {
		t.Errorf("local identity = %q, want the actual node identity %q", row.Identity, nodeID)
	}
	if !row.IsExpected {
		t.Error("the standalone local node is the expected single replica")
	}
	if !view.ExpectedMembershipKnown {
		t.Error("a standalone configuration with discovery off and one expected replica has established expected membership (the local node)")
	}
	if len(view.ExpectedIdentities) != 1 || view.ExpectedIdentities[0] != nodeID {
		t.Errorf("ExpectedIdentities = %v, want [%s]", view.ExpectedIdentities, nodeID)
	}
	if view.ObserverID != nodeID {
		t.Errorf("ObserverID = %q, want %q", view.ObserverID, nodeID)
	}
	// The genuine single-node cluster with valid local authority metadata
	// supports a positive consistency conclusion.
	if view.EpochConsistency != epochConsistent {
		t.Errorf("EpochConsistency = %q, want consistent for a genuine single-node standalone", view.EpochConsistency)
	}
	if view.DiscoveryMode != "off" {
		t.Errorf("DiscoveryMode = %q, want off", view.DiscoveryMode)
	}
}

func TestClusterView_StandaloneWithKubernetesIdentityStillOneNode(t *testing.T) {
	// Discovery off with a canonical StatefulSet identity as the NodeID:
	// the local node IS gossipgrid-0, so the configuration-derived ordinal
	// agrees with reality — still exactly one row, no duplicate.
	discMgr := discovery.NewManager(discovery.Config{
		Mode:             discovery.ModeOff,
		ExpectedReplicas: 1,
		StatefulSetName:  "gossipgrid",
		NodeID:           "gossipgrid-0",
	}, nil, nil)
	if err := discMgr.Start(t.Context()); err != nil {
		t.Fatalf("discovery.Start: %v", err)
	}
	defer discMgr.Shutdown()

	disc := mapDiscoverySnapshot(discMgr.Snapshot(), 1)
	querier := newMockPeerQuerier()
	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	if len(view.Replicas) != 1 {
		t.Fatalf("len(Replicas) = %d, want 1", len(view.Replicas))
	}
	if view.Replicas[0].Identity != "gossipgrid-0" || !view.Replicas[0].IsLocal {
		t.Errorf("row = %+v, want the local gossipgrid-0", view.Replicas[0])
	}
}

func TestClusterView_UnknownExpectedMembershipIsNotUnexpected(t *testing.T) {
	// When explicit expected identities are unavailable (no expected
	// identities in the snapshot), a discovered member's expected
	// membership is UNKNOWN: it must never be rendered as CONFIRMED
	// unexpected membership, and no positive cluster-wide consistency
	// conclusion is supported.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := ClusterViewDiscovery{
		Mode:               "dns",
		Stale:              false,
		LastUpdated:        time.Now(),
		ExpectedReplicas:   0, // no expected identities established
		ExpectedIdentities: nil,
		DiscoveredPeers: []ClusterViewPeer{
			{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		},
		LocalNodeID: "gossipgrid-0",
	}
	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	if view.ExpectedMembershipKnown {
		t.Error("ExpectedMembershipKnown must be false when no expected identities are available")
	}
	if len(view.ExpectedIdentities) != 0 {
		t.Errorf("ExpectedIdentities = %v, want empty when expected membership is unknown", view.ExpectedIdentities)
	}
	rv := replicaFor(t, view, "gossipgrid-1")
	if rv.IsUnexpected {
		t.Error("a discovered member must NOT be marked confirmed-unexpected when expected membership is unknown")
	}
	if rv.DiscoveryState != discoveryDiscovered {
		t.Errorf("discovery_state = %q, want discovered (unknown expected membership, not confirmed unexpected)", rv.DiscoveryState)
	}
	if view.EpochConsistency != epochUnknown {
		t.Errorf("EpochConsistency = %q, want unknown (expected membership uncertain)", view.EpochConsistency)
	}
}

// --- Correction 3: epoch consistency completeness ---

func TestClusterView_EpochConsistencyRequiresLocalMetadata(t *testing.T) {
	// Complete remote observations must NOT establish a positive
	// consistency result when the LOCAL cluster/epoch metadata is absent:
	// the local observer is a relevant observed member too.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	local := testLocal(true)
	local.ClusterID = "" // local authority metadata absent
	local.EpochID = ""
	local.Generation = 0
	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return local },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		true,
		nil,
	)
	view := callClusterView(t, agg)

	if view.Replicas[0].IsLocal != true {
		t.Fatal("first row should be local")
	}
	if view.EpochConsistency != epochUnknown {
		t.Errorf("EpochConsistency = %q, want unknown when local authority metadata is absent despite complete remote observations", view.EpochConsistency)
	}
}

func TestClusterView_EpochConsistencyAuthorityChangeDuringAggregation(t *testing.T) {
	// The local authority observation is captured before AND after the
	// remote aggregation. A changed, invalidated, or unestablishable
	// authority context yields uncertainty — never an unsupported positive
	// result.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	cases := []struct {
		name  string
		after func(*ClusterViewLocal)
	}{
		{
			name: "authority context changes (different cluster/epoch)",
			after: func(l *ClusterViewLocal) {
				l.ClusterID = "cluster-2"
				l.EpochID = "epoch-2"
			},
		},
		{
			name: "authority becomes invalid (metadata lost)",
			after: func(l *ClusterViewLocal) {
				l.ClusterID = ""
				l.EpochID = ""
			},
		},
		{
			name: "authorization decision lost",
			after: func(l *ClusterViewLocal) {
				l.LifecycleAuthorized = false
			},
		},
		{
			name: "authority cannot be established (lifecycle disabled mid-aggregation)",
			after: func(l *ClusterViewLocal) {
				l.LifecycleEnabled = false
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := testLocal(true)
			var mu sync.Mutex
			calls := 0
			agg := NewClusterViewAggregator(
				func() ClusterViewLocal {
					mu.Lock()
					defer mu.Unlock()
					calls++
					l := base
					if calls > 1 {
						tc.after(&l)
					}
					return l
				},
				func() ClusterViewDiscovery { return disc },
				querier.query,
				testSuffix,
				true,
				nil,
			)
			view := callClusterView(t, agg)
			if calls < 2 {
				t.Fatalf("local diagnostics captured %d time(s); the aggregator must capture the authority observation before and after remote aggregation", calls)
			}
			if view.EpochConsistency != epochUnknown {
				t.Errorf("EpochConsistency = %q, want unknown when the local authority context changes during aggregation", view.EpochConsistency)
			}
		})
	}
}

func TestClusterView_EpochConsistencyStableAuthorityRemainsPositive(t *testing.T) {
	// Control: with a stable, valid local authority context and complete
	// remote observations, the positive conclusion is still supported (the
	// before/after capture must not regress the healthy case).
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)
	if view.EpochConsistency != epochConsistent {
		t.Errorf("EpochConsistency = %q, want consistent for a stable valid authority context", view.EpochConsistency)
	}
}

// --- Correction 4: complete resource bounds and shutdown ---

func TestClusterView_OversizedMembershipBoundedAndAccounted(t *testing.T) {
	// Membership beyond the documented cap is bounded, deterministically
	// ordered, explicitly accounted for, and can never yield a positive
	// cluster-wide consistency conclusion. The local observer is always
	// retained.
	const peerCount = 70 // gossipgrid-1 .. gossipgrid-70
	querier := newMockPeerQuerier()
	expected := []string{"gossipgrid-0"}
	peers := make([]ClusterViewPeer, 0, peerCount)
	for i := 1; i <= peerCount; i++ {
		id := peerID(i)
		peers = append(peers, ClusterViewPeer{Identity: id, DialAddr: id + ":8443", PodIdentity: id})
		expected = append(expected, id)
	}
	disc := ClusterViewDiscovery{
		Mode:               "static",
		LastUpdated:        time.Now(),
		ExpectedReplicas:   len(expected),
		ExpectedIdentities: expected,
		DiscoveredPeers:    peers,
		LocalNodeID:        "gossipgrid-0",
	}
	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	if len(view.Replicas) != maxMembershipRows {
		t.Fatalf("len(Replicas) = %d, want the documented cap %d", len(view.Replicas), maxMembershipRows)
	}
	omitted := 1 + peerCount - maxMembershipRows
	if omitted <= 0 {
		t.Fatalf("test fixture too small: omitted = %d", omitted)
	}
	if view.OmittedMemberCount != omitted {
		t.Errorf("OmittedMemberCount = %d, want %d (omitted membership must be explicitly accounted for)", view.OmittedMemberCount, omitted)
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation must be true when membership was truncated")
	}
	if view.EpochConsistency == epochConsistent {
		t.Error("truncated membership must never yield a positive cluster-wide consistency conclusion")
	}
	// The local observer is always retained, first.
	if !view.Replicas[0].IsLocal || view.Replicas[0].Identity != "gossipgrid-0" {
		t.Errorf("first row = %+v, want the retained local observer", view.Replicas[0])
	}
	// Deterministic order: local first, then the retained identities in
	// identity order (the first maxMembershipRows-1 after the local).
	allIDs := append([]string{"gossipgrid-0"}, expected[1:]...)
	sort.Slice(allIDs[1:], func(i, j int) bool { return allIDs[1+i] < allIDs[1+j] })
	want := allIDs[:maxMembershipRows]
	if len(view.ExpectedIdentities) != len(want) {
		t.Fatalf("len(ExpectedIdentities) = %d, want %d", len(view.ExpectedIdentities), len(want))
	}
	for i, id := range want {
		if view.ExpectedIdentities[i] != id {
			t.Errorf("ExpectedIdentities[%d] = %q, want %q", i, view.ExpectedIdentities[i], id)
		}
	}
	for i := range want {
		if view.Replicas[i].Identity != want[i] {
			t.Fatalf("row %d identity = %q, want %q (deterministic truncated order)", i, view.Replicas[i].Identity, want[i])
		}
	}
	// Omitted identities must not appear.
	kept := make(map[string]bool, len(want))
	for _, id := range want {
		kept[id] = true
	}
	for _, rv := range view.Replicas {
		if !kept[rv.Identity] {
			t.Errorf("identity %q rendered despite truncation", rv.Identity)
		}
	}
	// No row is silently dropped: every rendered remote row carries an
	// explicit outcome.
	for _, rv := range view.Replicas[1:] {
		if rv.ObservationOutcome == "" {
			t.Errorf("replica %s has no observation outcome", rv.Identity)
		}
	}
}

func TestClusterView_ShutdownCancelsInFlightAggregation(t *testing.T) {
	// Application shutdown cancels in-flight cluster-view aggregation: the
	// call returns promptly with explicit per-row outcomes, workers
	// terminate, and Shutdown is idempotent. HTTP graceful-shutdown
	// semantics are untouched (this is aggregator-level cancellation).
	const peerCount = 8
	querier := newMockPeerQuerier()
	release := querier.blockAll(true) // blocked queries return ctx.Err() when their ctx is cancelled
	defer close(release)

	expected := []string{"gossipgrid-0"}
	peers := make([]ClusterViewPeer, 0, peerCount)
	for i := 1; i <= peerCount; i++ {
		id := peerID(i)
		peers = append(peers, ClusterViewPeer{Identity: id, DialAddr: id + ":8443", PodIdentity: id})
		expected = append(expected, id)
	}
	disc := ClusterViewDiscovery{
		Mode:               "static",
		LastUpdated:        time.Now(),
		ExpectedReplicas:   len(expected),
		ExpectedIdentities: expected,
		DiscoveredPeers:    peers,
		LocalNodeID:        "gossipgrid-0",
	}
	agg := newTestAggregator(querier, disc, false, true)

	baseline := runtime.NumGoroutine()
	type result struct {
		view *ClusterView
		err  error
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		view, err := agg.ClusterView(context.Background())
		done <- result{view, err}
	}()

	waitFor(t, func() bool { return querier.currentInFlight() >= 1 },
		"at least one peer request should be in flight before shutdown")

	agg.Shutdown()
	agg.Shutdown() // idempotent: must not panic or block

	var res result
	select {
	case res = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("aggregation did not return after Shutdown; in-flight aggregation must be cancelled")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("shutdown cancellation took %s; it must be prompt", elapsed)
	}
	if res.err != nil {
		t.Errorf("ClusterView after shutdown returned error %v; explicit partial results must be returned instead", res.err)
	}
	if res.view == nil {
		t.Fatal("nil view after shutdown cancellation")
	}
	// Every remote row carries an explicit outcome — nothing silently
	// dropped by the cancellation.
	for _, rv := range res.view.Replicas[1:] {
		switch rv.ObservationOutcome {
		case outcomeNotAttempted, outcomeIncomplete, outcomeUnreachable:
		default:
			t.Errorf("replica %s outcome = %q after shutdown cancellation, want an explicit incomplete outcome", rv.Identity, rv.ObservationOutcome)
		}
		if rv.DiagnosticReason == "" {
			t.Errorf("replica %s has no diagnostic reason after shutdown cancellation", rv.Identity)
		}
	}
	// Workers terminate.
	waitFor(t, func() bool { return runtime.NumGoroutine() <= baseline },
		"worker goroutines should terminate after shutdown cancellation")
}

func TestClusterView_ShutdownBeforeAggregationReturnsExplicitPartial(t *testing.T) {
	// An aggregation started AFTER shutdown was already signalled is
	// cancelled immediately and still returns explicit partial results
	// (the shutdown watcher fires as soon as the budget context is created).
	querier := newMockPeerQuerier()
	release := querier.blockAll(true)
	defer close(release)

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, false, true)
	agg.Shutdown()

	view, err := agg.ClusterView(context.Background())
	if err != nil {
		t.Fatalf("ClusterView after Shutdown: %v", err)
	}
	rv := replicaFor(t, view, "gossipgrid-1")
	switch rv.ObservationOutcome {
	case outcomeNotAttempted, outcomeIncomplete:
	default:
		t.Errorf("outcome = %q, want an explicit incomplete/not-attempted outcome after shutdown", rv.ObservationOutcome)
	}
	if querier.callCount("gossipgrid-1") > 1 {
		t.Errorf("peer queried %d time(s) after shutdown; cancelled work must not be retried", querier.callCount("gossipgrid-1"))
	}
}
