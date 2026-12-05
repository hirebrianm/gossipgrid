package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/web"
)

// TestClusterViewProductionWiring_RealMTLS is the production-wiring
// regression for the cluster view: it exercises the ACTUAL mTLS transport
// with the same identity mapping main.go wires in production.
//
// The aggregator's queryPeerStatus dependency is a real
// peertls.Client.GetStatus against a real mTLS peer node, and the peer node
// presents a certificate whose SAN is the FULL authorized DNS identity
// ("<pod>." + configured identity suffix). The test asserts:
//
//   - the remote replica is genuinely observed over mTLS (not mocked),
//   - the client was called with the full certificate identity, never the
//     short logical pod identity,
//   - the short logical identity alone is rejected by the transport — the
//     identity mapping is load-bearing, so a test that mocks GetStatus
//     with short identities cannot substitute for this regression.
func TestClusterViewProductionWiring_RealMTLS(t *testing.T) {
	sharedCA := newTestCA(t, "cv-wiring")
	node0 := newIntegrationNode(t, sharedCA, "gossipgrid-0")
	node1 := newIntegrationNode(t, sharedCA, "gossipgrid-1")

	var mu sync.Mutex
	var queriedIdentities []string
	queryPeerStatus := func(ctx context.Context, dialAddr, expectedIdentity string) (*peertls.PeerStatusInfo, error) {
		mu.Lock()
		queriedIdentities = append(queriedIdentities, expectedIdentity)
		mu.Unlock()
		return node0.client.GetStatus(ctx, dialAddr, expectedIdentity)
	}

	agg := web.NewClusterViewAggregator(
		func() web.ClusterViewLocal {
			return web.ClusterViewLocal{
				NodeID:              node0.podID,
				Version:             "v0.1.0-int",
				LifecycleEnabled:    false,
				LifecycleAuthorized: true,
				ReadinessKnown:      true,
				Ready:               true,
			}
		},
		func() web.ClusterViewDiscovery {
			return web.ClusterViewDiscovery{
				Mode:               "static",
				LastUpdated:        time.Now(),
				ExpectedReplicas:   2,
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
				DiscoveredPeers: []web.ClusterViewPeer{
					{Identity: "gossipgrid-1", DialAddr: node1.addr, PodIdentity: "gossipgrid-1"},
				},
				LocalNodeID: "gossipgrid-0",
			}
		},
		queryPeerStatus,
		intSuffix,
		true,
		nil,
	)

	view, err := agg.ClusterView(context.Background())
	if err != nil {
		t.Fatalf("ClusterView: %v", err)
	}

	// The remote replica is genuinely observed over the real mTLS transport.
	var peer *web.ReplicaView
	for i := range view.Replicas {
		if view.Replicas[i].Identity == "gossipgrid-1" {
			peer = &view.Replicas[i]
		}
	}
	if peer == nil {
		t.Fatalf("gossipgrid-1 missing from cluster view (have %d rows)", len(view.Replicas))
	}
	if peer.ObservationOutcome != "observed" {
		t.Fatalf("outcome = %q (reason %q), want observed over real mTLS", peer.ObservationOutcome, peer.DiagnosticReason)
	}
	if peer.NodeID != "gossipgrid-1" || peer.Version != "v0.1.0-int" {
		t.Errorf("observed status = node %q version %q, want gossipgrid-1 / v0.1.0-int", peer.NodeID, peer.Version)
	}
	if peer.ObservedAt == "" {
		t.Error("observed row should carry an observation timestamp")
	}
	if peer.Ready != nil {
		t.Error("remote effective readiness must be unknown (nil); the peer status endpoint does not report the barrier")
	}

	// The production identity mapping was used: exactly one query, with the
	// FULL authorized certificate DNS identity.
	mu.Lock()
	got := append([]string(nil), queriedIdentities...)
	mu.Unlock()
	want := "gossipgrid-1." + intSuffix
	if len(got) != 1 || got[0] != want {
		t.Errorf("peer queries used identities %v, want exactly [%s]", got, want)
	}

	// Negative control: the short logical pod identity is NOT an authorized
	// certificate identity and must be rejected by the real transport.
	if _, err := node0.client.GetStatus(context.Background(), node1.addr, "gossipgrid-1"); err == nil {
		t.Fatal("GetStatus with the short logical identity unexpectedly succeeded; the certificate identity mapping is load-bearing")
	}
}
