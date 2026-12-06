package web

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/telemetry"
)

// Shared diagnostic budget regression (Milestone 6B Stage 2). The
// cluster-view and telemetry aggregators must share ONE process-wide
// budget in production: at most maxConcurrentAggregations simultaneous
// diagnostic aggregations ACROSS BOTH endpoints, at most
// maxConcurrentPeers in-flight diagnostic peer requests ACROSS BOTH
// endpoints, with no queue. This test proves the combined limits hold
// under concurrent MIXED load — with private per-endpoint budgets the
// shared gate would observe up to 2xmaxConcurrentPeers concurrent peer
// requests.

// sharedPeerGate is a blocking gate shared by both endpoints' peer
// queriers: it counts concurrent in-flight peer requests across BOTH
// aggregators and blocks every query until released.
type sharedPeerGate struct {
	mu       sync.Mutex
	inFlight int
	max      int
	release  chan struct{}
}

func newSharedPeerGate() *sharedPeerGate {
	return &sharedPeerGate{release: make(chan struct{})}
}

func (g *sharedPeerGate) enter() {
	g.mu.Lock()
	g.inFlight++
	if g.inFlight > g.max {
		g.max = g.inFlight
	}
	g.mu.Unlock()
}

func (g *sharedPeerGate) leave() {
	g.mu.Lock()
	g.inFlight--
	g.mu.Unlock()
}

func (g *sharedPeerGate) releaseAll() { close(g.release) }

func (g *sharedPeerGate) snapshot() (inFlight, peak int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inFlight, g.max
}

// waitSaturation waits (bounded) until the shared gate observed at least
// n concurrent in-flight peer requests.
func (g *sharedPeerGate) waitSaturation(n int) bool {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, m := g.snapshot(); m >= n {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// eightMemberDiscovery builds an 8-member static discovery snapshot:
// gossipgrid-0 is local, the other seven are discovered remote members —
// enough remote rows (7 per aggregation) to saturate the shared 5-slot
// peer budget from both endpoints at once.
func eightMemberDiscovery() ClusterViewDiscovery {
	expected := make([]string, 0, 8)
	var discovered []ClusterViewPeer
	for i := 0; i < 8; i++ {
		id := "gossipgrid-" + itoa(i)
		expected = append(expected, id)
		if i > 0 {
			discovered = append(discovered, ClusterViewPeer{
				Identity: id, DialAddr: id + ":8443", PodIdentity: id,
			})
		}
	}
	return testDiscovery(expected, discovered...)
}

func TestMixedDiagnostics_SharedBudgetAcrossEndpoints(t *testing.T) {
	gate := newSharedPeerGate()
	disc := eightMemberDiscovery()

	// Both endpoints' peer queries pass through the SAME gate and return a
	// typed transport failure once released (the outcome is irrelevant; the
	// concurrency accounting is what is under test).
	statusQuery := func(ctx context.Context, dialAddr, expectedIdentity string) (*peertls.PeerStatusInfo, error) {
		gate.enter()
		defer gate.leave()
		select {
		case <-gate.release:
		case <-ctx.Done():
		}
		return nil, peertls.NewPeerTransportError(expectedIdentity, "test gate", errors.New("blocked by test"))
	}
	telQuery := func(ctx context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error) {
		gate.enter()
		defer gate.leave()
		select {
		case <-gate.release:
		case <-ctx.Done():
		}
		return nil, peertls.NewPeerTransportError(expectedIdentity, "test gate", errors.New("blocked by test"))
	}

	cvAgg := NewClusterViewAggregator(
		func() ClusterViewLocal { return testLocal(false) },
		func() ClusterViewDiscovery { return disc },
		statusQuery, testSuffix, true, nil,
	)
	telAgg := NewTelemetryAggregator(
		"gossipgrid-0",
		func(uint64, string, int) telemetry.Page {
			return *testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1)
		},
		func() ClusterViewDiscovery { return disc },
		telQuery, testSuffix, true, nil,
	)

	// Share ONE budget across both endpoints (the production wiring).
	diag := NewDiagnosticResources()
	cvAgg.SetDiagnosticResources(diag)
	telAgg.SetDiagnosticResources(diag)

	// Run one MIXED aggregation per endpoint concurrently.
	cvErr := make(chan error, 1)
	telErr := make(chan error, 1)
	go func() {
		_, err := cvAgg.ClusterView(context.Background())
		cvErr <- err
	}()
	go func() {
		_, err := telAgg.Telemetry(context.Background(), 10, nil)
		telErr <- err
	}()

	// The shared 5-slot peer budget must saturate: 7 remote rows per
	// endpoint contend for the SAME slots. With private per-endpoint
	// budgets the gate would reach (and the busy checks below would fail
	// to reject) 2x the documented bound.
	if !gate.waitSaturation(maxConcurrentPeers) {
		gate.releaseAll()
		inFlight, peak := gate.snapshot()
		t.Fatalf("shared peer budget never reached %d concurrent requests (inFlight=%d peak=%d)", maxConcurrentPeers, inFlight, peak)
	}
	if _, peak := gate.snapshot(); peak > maxConcurrentPeers {
		t.Errorf("concurrent in-flight peer requests = %d, exceeds the shared bound %d", peak, maxConcurrentPeers)
	}

	// Both aggregation slots are now held (one per endpoint): a THIRD
	// aggregation on EITHER endpoint is rejected promptly — the combined
	// admission limit holds across both endpoints, with no queue.
	if _, err := cvAgg.ClusterView(context.Background()); !errors.Is(err, errAggregationBusy) {
		t.Errorf("cluster view while both slots are held: err = %v, want errAggregationBusy", err)
	}
	if _, err := telAgg.Telemetry(context.Background(), 10, nil); !errors.Is(err, errTelemetryAggregationBusy) {
		t.Errorf("telemetry while both slots are held: err = %v, want errTelemetryAggregationBusy", err)
	}

	// Release and confirm both aggregations terminate cleanly.
	gate.releaseAll()
	for _, ch := range []chan error{cvErr, telErr} {
		select {
		case err := <-ch:
			if err != nil {
				t.Errorf("mixed aggregation terminated with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("aggregation did not terminate after release")
		}
	}
	if inFlight, _ := gate.snapshot(); inFlight != 0 {
		t.Errorf("in-flight peer requests after completion = %d, want 0", inFlight)
	}
}
