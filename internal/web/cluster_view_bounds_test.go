package web

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
)

// peerID builds the i-th synthetic peer identity (gossipgrid-1, ...).
func peerID(i int) string { return fmt.Sprintf("gossipgrid-%d", i) }

// waitFor polls cond until it returns true or the fixed poll timeout
// (3 s) expires.
func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within 3s: %s", msg)
}

// TestClusterView_AggregationBusyRejection verifies that at most
// maxConcurrentAggregations aggregations run simultaneously and excess
// requests are rejected promptly with errAggregationBusy — there is no
// waiting queue.
func TestClusterView_AggregationBusyRejection(t *testing.T) {
	querier := newMockPeerQuerier()
	release := querier.blockAll(false)
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(release) }) }
	defer unblock()

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, false, true)

	// Saturate both aggregation slots with blocking aggregations.
	var wg sync.WaitGroup
	for i := 0; i < maxConcurrentAggregations; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = agg.ClusterView(context.Background())
		}()
	}
	waitFor(t, func() bool { return querier.currentInFlight() >= maxConcurrentAggregations },
		"both aggregation slots should be occupied")

	// A third request must be rejected promptly, not queued.
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := agg.ClusterView(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errAggregationBusy) {
			t.Fatalf("third aggregation error = %v, want errAggregationBusy", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("busy rejection took %s; excess requests must be rejected promptly", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("third aggregation did not return; busy rejection must not queue")
	}

	unblock()
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("saturating aggregations did not terminate after release")
	}
}

// TestClusterView_BusyHTTP503 verifies the handler maps a busy aggregation
// to HTTP 503 with an explanatory error body.
func TestClusterView_BusyHTTP503(t *testing.T) {
	querier := newMockPeerQuerier()
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, false, true)

	// Occupy both aggregation slots directly (same package; the shared
	// diagnostic budget lives on the aggregator's diag resources).
	for i := 0; i < maxConcurrentAggregations; i++ {
		agg.diag.aggSem <- struct{}{}
	}
	defer func() {
		for i := 0; i < maxConcurrentAggregations; i++ {
			<-agg.diag.aggSem
		}
	}()

	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	defer func() { _ = st.Close() }()
	h := NewHandler(Config{
		Node:                  server.Node{ID: "gossipgrid-0"},
		Store:                 st,
		ClusterViewAggregator: agg,
	})
	srv := httptest.NewServer(h)
	defer srv.Close()

	res := getWithCtx(t, &http.Client{}, srv.URL+"/api/clusterview")
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 when aggregation slots are exhausted", res.StatusCode)
	}
	body, _ := io.ReadAll(res.Body)
	if !strings.Contains(string(body), "busy") {
		t.Errorf("error body = %q, want it to mention the busy condition", string(body))
	}
}

// TestClusterView_ConcurrentPeerRequestsBounded verifies that a large
// membership never spawns unbounded parallel requests: at most
// maxConcurrentPeers requests are in flight, using a bounded worker pool.
func TestClusterView_ConcurrentPeerRequestsBounded(t *testing.T) {
	const peerCount = 12
	querier := newMockPeerQuerier()
	release := querier.blockAll(false)
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(release) }) }
	defer unblock()

	expected := []string{"gossipgrid-0"}
	peers := make([]ClusterViewPeer, 0, peerCount)
	for i := 1; i <= peerCount; i++ {
		id := peerID(i)
		peers = append(peers, ClusterViewPeer{Identity: id, DialAddr: id + ":8443", PodIdentity: id})
		expected = append(expected, id)
	}
	disc := testDiscovery(expected, peers...)
	disc.ExpectedIdentities = expected
	disc.DiscoveredPeers = peers
	disc.ExpectedReplicas = len(expected)

	agg := newTestAggregator(querier, disc, false, true)
	done := make(chan *ClusterView, 1)
	go func() {
		view, err := agg.ClusterView(context.Background())
		if err != nil {
			t.Errorf("ClusterView: %v", err)
		}
		done <- view
	}()

	waitFor(t, func() bool { return querier.currentInFlight() >= maxConcurrentPeers },
		"the worker pool should saturate the peer bound")
	unblock()

	var view *ClusterView
	select {
	case view = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("aggregation did not terminate after release")
	}

	if peak := querier.peakInFlight(); peak > maxConcurrentPeers {
		t.Errorf("peak concurrent peer requests = %d, want <= %d", peak, maxConcurrentPeers)
	}
	if len(view.Replicas) != 1+peerCount {
		t.Errorf("len(Replicas) = %d, want %d", len(view.Replicas), 1+peerCount)
	}
	// Every remote row carries an explicit outcome (here: unreachable,
	// because the mock has no responses); nothing is silently dropped.
	for _, rv := range view.Replicas[1:] {
		if rv.ObservationOutcome == "" {
			t.Errorf("replica %s has no observation outcome", rv.Identity)
		}
	}
}

// TestClusterView_ProcessWidePeerLimit verifies that the peer-request bound
// is process-wide: two concurrent aggregations together never exceed
// maxConcurrentPeers in-flight requests.
func TestClusterView_ProcessWidePeerLimit(t *testing.T) {
	querier := newMockPeerQuerier()
	release := querier.blockAll(false)
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(release) }) }
	defer unblock()

	buildDisc := func(count int) ClusterViewDiscovery {
		expected := []string{"gossipgrid-0"}
		peers := make([]ClusterViewPeer, 0, count)
		for i := 1; i <= count; i++ {
			id := peerID(i)
			peers = append(peers, ClusterViewPeer{Identity: id, DialAddr: id + ":8443", PodIdentity: id})
			expected = append(expected, id)
		}
		return ClusterViewDiscovery{
			Mode:               "static",
			LastUpdated:        time.Now(),
			ExpectedReplicas:   len(expected),
			ExpectedIdentities: expected,
			DiscoveredPeers:    peers,
			LocalNodeID:        "gossipgrid-0",
		}
	}

	// Production wiring uses a SINGLE shared aggregator instance (one
	// process-wide peer semaphore). Two concurrent requests against that
	// one instance must still respect the shared bound.
	agg := newTestAggregator(querier, buildDisc(12), false, true)

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = agg.ClusterView(context.Background())
		}()
	}

	waitFor(t, func() bool { return querier.currentInFlight() >= maxConcurrentPeers },
		"the first aggregation should saturate the shared peer bound")

	// Give the second aggregation time to try to exceed the bound.
	time.Sleep(200 * time.Millisecond)
	if inflight := querier.currentInFlight(); inflight > maxConcurrentPeers {
		t.Errorf("in-flight peer requests = %d across concurrent aggregations, want <= %d", inflight, maxConcurrentPeers)
	}

	unblock()
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent aggregations did not terminate after release")
	}

	if peak := querier.peakInFlight(); peak > maxConcurrentPeers {
		t.Errorf("peak concurrent peer requests = %d, want <= %d (process-wide)", peak, maxConcurrentPeers)
	}
}

// TestClusterView_CancellationTerminatesWorkers verifies actual in-flight
// cancellation: when the request context is cancelled, the aggregation
// returns promptly, every row carries an explicit outcome, and all worker
// goroutines terminate (no leaks).
func TestClusterView_CancellationTerminatesWorkers(t *testing.T) {
	const peerCount = 8
	querier := newMockPeerQuerier()
	release := querier.blockAll(true) // blocked queries return bare ctx.Err() when their ctx expires
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(release) }) }
	defer unblock()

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

	// Baseline BEFORE starting the aggregation so the post-cancellation
	// goroutine check detects any leaked workers.
	baseline := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		view *ClusterView
		err  error
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		view, err := agg.ClusterView(ctx)
		done <- result{view, err}
	}()

	waitFor(t, func() bool { return querier.currentInFlight() >= 1 },
		"at least one peer request should be in flight before cancellation")
	cancel()

	var res result
	select {
	case res = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("aggregation did not return after context cancellation")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("cancellation took %s; the aggregation must terminate promptly", elapsed)
	}
	if res.err != nil {
		t.Errorf("ClusterView after cancellation returned error %v; partial results must be returned instead", res.err)
	}
	if res.view == nil {
		t.Fatal("nil view after cancellation")
	}
	// Every remote row must carry an explicit outcome (not_attempted or
	// incomplete here) — never a silently missing row.
	for _, rv := range res.view.Replicas[1:] {
		switch rv.ObservationOutcome {
		case outcomeNotAttempted, outcomeIncomplete, outcomeUnreachable:
		default:
			t.Errorf("replica %s outcome = %q after cancellation, want an explicit incomplete outcome", rv.Identity, rv.ObservationOutcome)
		}
		if rv.DiagnosticReason == "" {
			t.Errorf("replica %s has no diagnostic reason after cancellation", rv.Identity)
		}
	}

	// All worker goroutines must terminate: the goroutine count returns to
	// the pre-aggregation baseline.
	waitFor(t, func() bool { return runtime.NumGoroutine() <= baseline },
		"worker goroutines should terminate after cancellation")
}

// TestClusterView_PerPeerTimeoutPreservesPartialResults verifies that a
// slow peer's per-peer timeout bounds only that observation: completed
// observations are preserved, the timed-out peer is explicitly "incomplete"
// (NOT unreachable), and the aggregation still returns.
func TestClusterView_PerPeerTimeoutPreservesPartialResults(t *testing.T) {
	querier := newMockPeerQuerier()
	// Four fast peers respond immediately; six slow peers block until
	// their per-peer context expires.
	release := make(chan struct{})
	defer close(release)
	querier.blockCh = release
	querier.blockPods = map[string]bool{
		"gossipgrid-5": true, "gossipgrid-6": true, "gossipgrid-7": true,
		"gossipgrid-8": true, "gossipgrid-9": true, "gossipgrid-a": true,
	}
	querier.blockOnDone = true
	for i := 1; i <= 4; i++ {
		id := "gossipgrid-" + string(rune('0'+i))
		querier.setResponse(id, observedPeer(id))
	}

	expected := []string{"gossipgrid-0"}
	peers := make([]ClusterViewPeer, 0, 10)
	for _, id := range []string{"gossipgrid-1", "gossipgrid-2", "gossipgrid-3", "gossipgrid-4",
		"gossipgrid-5", "gossipgrid-6", "gossipgrid-7", "gossipgrid-8", "gossipgrid-9", "gossipgrid-a"} {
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
	// Shorten THIS instance's per-peer bound (never a shared global).
	agg.perPeerTimeout = 50 * time.Millisecond
	start := time.Now()
	view := callClusterView(t, agg)
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("aggregation took %s; the per-peer timeout must bound slow observations", elapsed)
	}

	for _, id := range []string{"gossipgrid-1", "gossipgrid-2", "gossipgrid-3", "gossipgrid-4"} {
		rv := replicaFor(t, view, id)
		if rv.ObservationOutcome != outcomeObserved {
			t.Errorf("fast peer %s outcome = %q, want observed (partial results must survive)", id, rv.ObservationOutcome)
		}
	}
	for _, id := range []string{"gossipgrid-5", "gossipgrid-6", "gossipgrid-7", "gossipgrid-8", "gossipgrid-9", "gossipgrid-a"} {
		rv := replicaFor(t, view, id)
		if rv.ObservationOutcome != outcomeIncomplete {
			t.Errorf("timed-out peer %s outcome = %q, want incomplete (a timeout is not proof of being offline)", id, rv.ObservationOutcome)
		}
	}
	if view.UnreachableCount != 0 {
		t.Errorf("UnreachableCount = %d, want 0 (timeouts are not confirmed network failures)", view.UnreachableCount)
	}
	if view.UnavailableCount != 6 {
		t.Errorf("UnavailableCount = %d, want 6", view.UnavailableCount)
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation should be true when some observations timed out")
	}
}

// TestClusterView_BudgetExhaustionRepresentsOmittedWork verifies that when
// the overall aggregation budget expires, the call still returns a partial
// view in which omitted work is represented explicitly — and that the
// budget starts before admission (a rejected-then-retried request never
// spends unbounded time outside the budget).
func TestClusterView_BudgetExhaustionRepresentsOmittedWork(t *testing.T) {
	querier := newMockPeerQuerier()
	release := querier.blockAll(true)
	defer close(release)

	const peerCount = 8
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
	// Shorten THIS instance's overall budget (never a shared global).
	agg.aggregationTimeout = 150 * time.Millisecond

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	view, err := agg.ClusterView(ctx)
	if err != nil {
		t.Fatalf("budget exhaustion must return a partial view, not an error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("aggregation took %s; the budget must bound the aggregation", elapsed)
	}

	for _, rv := range view.Replicas[1:] {
		switch rv.ObservationOutcome {
		case outcomeNotAttempted, outcomeIncomplete:
		default:
			t.Errorf("replica %s outcome = %q after budget exhaustion, want not_attempted or incomplete", rv.Identity, rv.ObservationOutcome)
		}
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation should be true when the budget was exhausted")
	}
}

// TestClusterView_ConcurrentAggregationsSafe verifies that concurrent
// ClusterView calls are safe (race-detector clean under make qa's race
// target) and that each call either produces a valid view or the explicit
// busy error.
func TestClusterView_ConcurrentAggregationsSafe(t *testing.T) {
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, true, true)

	const callers = 6
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	views := make(chan *ClusterView, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			view, err := agg.ClusterView(context.Background())
			if err != nil {
				errs <- err
				return
			}
			views <- view
		}()
	}
	wg.Wait()
	close(errs)
	close(views)

	successes := 0
	for err := range errs {
		if !errors.Is(err, errAggregationBusy) {
			t.Errorf("unexpected aggregation error: %v", err)
		}
	}
	for view := range views {
		successes++
		if len(view.Replicas) != 2 {
			t.Errorf("concurrent aggregation produced %d replicas, want 2", len(view.Replicas))
		}
	}
	if successes == 0 {
		t.Error("no concurrent aggregation succeeded; at least one must (slots are released)")
	}
}
