package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/auth"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
)

// testSuffix is the configured peer certificate identity suffix used by the
// cluster-view tests. The aggregator must construct full authorized DNS
// certificate identities ("<pod>." + suffix) when querying peers — the short
// logical pod identity is NOT an authorized certificate identity.
const testSuffix = "gossipgrid-headless.default.svc.cluster.local"

// mockPeerQuerier simulates peer status responses. It records the calls it
// receives (including the FULL expected identity argument), tracks concurrent
// in-flight queries, and can block queries on a channel to exercise the
// resource bounds (busy rejection, per-peer timeout, cancellation).
type mockPeerQuerier struct {
	mu         sync.Mutex
	responses  map[string]*peertls.PeerStatusInfo
	errors     map[string]error
	calls      map[string]int    // short pod key -> call count
	identities map[string]string // short pod key -> last expectedIdentity argument

	blockCh     chan struct{}   // when non-nil, queries for blocking pods wait on this or ctx
	blockPods   map[string]bool // nil => all pods block when blockCh is non-nil
	blockOnDone bool            // when a blocked query's ctx expires, return bare ctx.Err()

	inFlight    int
	maxInFlight int
}

func newMockPeerQuerier() *mockPeerQuerier {
	return &mockPeerQuerier{
		responses:  make(map[string]*peertls.PeerStatusInfo),
		errors:     make(map[string]error),
		calls:      make(map[string]int),
		identities: make(map[string]string),
	}
}

// podKey extracts the short logical pod identity from a (possibly full)
// certificate DNS identity: the portion before the first dot.
func podKey(identity string) string {
	if i := strings.Index(identity, "."); i > 0 {
		return identity[:i]
	}
	return identity
}

func (m *mockPeerQuerier) query(ctx context.Context, dialAddr, expectedIdentity string) (*peertls.PeerStatusInfo, error) {
	pod := podKey(expectedIdentity)

	m.mu.Lock()
	m.calls[pod]++
	m.identities[pod] = expectedIdentity
	m.inFlight++
	if m.inFlight > m.maxInFlight {
		m.maxInFlight = m.inFlight
	}
	blocking := m.blockCh != nil && (m.blockPods == nil || m.blockPods[pod])
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.inFlight--
		m.mu.Unlock()
	}()

	if blocking {
		select {
		case <-m.blockCh:
		case <-ctx.Done():
			if m.blockOnDone {
				return nil, ctx.Err()
			}
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err, ok := m.errors[pod]; ok {
		return nil, err
	}
	if info, ok := m.responses[pod]; ok {
		return info, nil
	}
	return nil, peertls.NewPeerTransportError(expectedIdentity, "no response", errors.New("simulated timeout"))
}

func (m *mockPeerQuerier) setResponse(pod string, info *peertls.PeerStatusInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.responses[pod] = info
}

func (m *mockPeerQuerier) setError(pod string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.errors[pod] = err
}

// blockAll makes every subsequent query block until the returned release
// channel is closed (or its context expires, controlled by blockOnDone).
func (m *mockPeerQuerier) blockAll(blockOnDone bool) chan struct{} {
	ch := make(chan struct{})
	m.mu.Lock()
	m.blockCh = ch
	m.blockPods = nil
	m.blockOnDone = blockOnDone
	m.mu.Unlock()
	return ch
}

func (m *mockPeerQuerier) callCount(pod string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[pod]
}

func (m *mockPeerQuerier) lastIdentity(pod string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.identities[pod]
}

func (m *mockPeerQuerier) peakInFlight() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.maxInFlight
}

func (m *mockPeerQuerier) currentInFlight() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inFlight
}

// --- Aggregator construction helpers ---

// testLocal builds the local replica diagnostics: lifecycle-enabled nodes
// carry cluster/epoch metadata and READY state; disabled nodes report
// vacuous lifecycle authorization.
func testLocal(lifecycleEnabled bool) ClusterViewLocal {
	d := ClusterViewLocal{
		NodeID:              "gossipgrid-0",
		Version:             "test-v1",
		LifecycleEnabled:    lifecycleEnabled,
		LifecycleAuthorized: true,
		ReadinessKnown:      true,
		Ready:               true,
	}
	if lifecycleEnabled {
		d.LifecycleState = "READY"
		d.ClusterID = "cluster-1"
		d.EpochID = "epoch-1"
		d.Generation = 1
	}
	return d
}

// testDiscovery builds a complete (non-stale, successfully refreshed)
// static-mode discovery snapshot.
func testDiscovery(expected []string, discovered ...ClusterViewPeer) ClusterViewDiscovery {
	return ClusterViewDiscovery{
		Mode:               "static",
		Stale:              false,
		LastUpdated:        time.Now(),
		ExpectedReplicas:   len(expected),
		ExpectedIdentities: expected,
		DiscoveredPeers:    discovered,
		LocalNodeID:        "gossipgrid-0",
	}
}

func newTestAggregator(querier *mockPeerQuerier, disc ClusterViewDiscovery, lifecycleEnabled, remoteObsEnabled bool) *ClusterViewAggregator {
	return NewClusterViewAggregator(
		func() ClusterViewLocal { return testLocal(lifecycleEnabled) },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		remoteObsEnabled,
		nil,
	)
}

// callClusterView invokes the aggregator and fails the test on error.
func callClusterView(t *testing.T, agg *ClusterViewAggregator) *ClusterView {
	t.Helper()
	view, err := agg.ClusterView(context.Background())
	if err != nil {
		t.Fatalf("ClusterView: %v", err)
	}
	return view
}

// replicaFor returns the replica row with the given identity, or fails.
func replicaFor(t *testing.T, view *ClusterView, identity string) *ReplicaView {
	t.Helper()
	for i := range view.Replicas {
		if view.Replicas[i].Identity == identity {
			return &view.Replicas[i]
		}
	}
	t.Fatalf("replica %q not found in view (have %d rows)", identity, len(view.Replicas))
	return nil
}

// observedPeer builds a peer status response with the standard test epoch.
func observedPeer(nodeID string) *peertls.PeerStatusInfo {
	return &peertls.PeerStatusInfo{
		NodeID:          nodeID,
		Version:         "test-v1",
		LifecycleState:  "READY",
		Readiness:       true,
		ReadinessKnown:  true,
		ClusterID:       "cluster-1",
		EpochID:         "epoch-1",
		Generation:      1,
		CertFingerprint: "fp-" + nodeID,
	}
}

// --- HTTP server builders ---

// newClusterViewTestServer builds an authenticated web server with a cluster
// view aggregator wired in.
func newClusterViewTestServer(t *testing.T, password string, disc ClusterViewDiscovery, querier *mockPeerQuerier, lifecycleEnabled, remoteObsEnabled bool) (*httptest.Server, func()) {
	t.Helper()
	dir := t.TempDir()
	credPath := filepath.Join(dir, "admin-credential.json")
	cf, err := auth.GenerateCredential(password, 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeCredFile(credPath, cf); err != nil {
		t.Fatalf("writeCredFile: %v", err)
	}
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	rel := auth.NewReloader(credPath, time.Hour, time.Hour, nil)
	if err := rel.Start(t.Context()); err != nil {
		t.Fatalf("reloader.Start: %v", err)
	}
	provider := auth.NewProvider(rel)

	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return testLocal(lifecycleEnabled) },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		remoteObsEnabled,
		nil,
	)

	h := NewHandler(Config{
		Node:                  server.Node{ID: "gossipgrid-0"},
		Store:                 st,
		AuthProvider:          provider,
		CookieSecure:          false,
		ClusterViewAggregator: agg,
	})
	srv := httptest.NewServer(h)
	cleanup := func() {
		srv.Close()
		rel.Shutdown()
		_ = st.Close()
	}
	return srv, cleanup
}

// newClusterViewNoAuthServer builds a web server with a cluster view
// aggregator but NO authentication (AuthProvider is nil).
func newClusterViewNoAuthServer(t *testing.T, disc ClusterViewDiscovery, querier *mockPeerQuerier, lifecycleEnabled, remoteObsEnabled bool) (*httptest.Server, func()) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return testLocal(lifecycleEnabled) },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		remoteObsEnabled,
		nil,
	)
	h := NewHandler(Config{
		Node:                  server.Node{ID: "gossipgrid-0"},
		Store:                 st,
		ClusterViewAggregator: agg,
	})
	srv := httptest.NewServer(h)
	cleanup := func() {
		srv.Close()
		_ = st.Close()
	}
	return srv, cleanup
}

// --- HTTP endpoint tests ---

func TestClusterView_AuthenticatedSuccess(t *testing.T) {
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	querier.setResponse("gossipgrid-2", observedPeer("gossipgrid-2"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)

	srv, cleanup := newClusterViewTestServer(t, "admin", disc, querier, true, true)
	defer cleanup()

	jarClient := &http.Client{Jar: mustNewJar(t)}
	loginReq, _ := http.NewRequestWithContext(t.Context(), "POST", srv.URL+"/login",
		strings.NewReader("password=admin"))
	loginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loginRes, err := jarClient.Do(loginReq)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	_ = loginRes.Body.Close()

	cvRes := getWithCtx(t, jarClient, srv.URL+"/api/clusterview")
	defer func() { _ = cvRes.Body.Close() }()
	if cvRes.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(cvRes.Body)
		t.Fatalf("GET /api/clusterview status = %d, want 200; body: %s", cvRes.StatusCode, string(body))
	}
	var view ClusterView
	if err := json.NewDecoder(cvRes.Body).Decode(&view); err != nil {
		t.Fatalf("decode cluster view: %v", err)
	}
	if view.ObserverID != "gossipgrid-0" {
		t.Errorf("ObserverID = %q, want gossipgrid-0", view.ObserverID)
	}
	if view.ClusterID != "cluster-1" {
		t.Errorf("ClusterID = %q, want cluster-1", view.ClusterID)
	}
	if len(view.Replicas) != 3 {
		t.Fatalf("len(Replicas) = %d, want 3", len(view.Replicas))
	}
	// Deterministic order: local first, then by identity.
	if !view.Replicas[0].IsLocal || view.Replicas[0].Identity != "gossipgrid-0" {
		t.Errorf("first replica = %+v, want local gossipgrid-0", view.Replicas[0])
	}
	if view.Replicas[1].Identity != "gossipgrid-1" || view.Replicas[2].Identity != "gossipgrid-2" {
		t.Errorf("replica order = [%s %s], want [gossipgrid-1 gossipgrid-2]", view.Replicas[1].Identity, view.Replicas[2].Identity)
	}
	for _, rv := range view.Replicas {
		if rv.ObservationOutcome != outcomeObserved {
			t.Errorf("replica %s outcome = %q, want observed", rv.Identity, rv.ObservationOutcome)
		}
	}
	if view.ObservedCount != 3 {
		t.Errorf("ObservedCount = %d, want 3", view.ObservedCount)
	}
	if view.EpochConsistency != epochConsistent {
		t.Errorf("EpochConsistency = %q, want consistent", view.EpochConsistency)
	}
}

func TestClusterView_Unauthenticated(t *testing.T) {
	querier := newMockPeerQuerier()
	disc := testDiscovery([]string{"gossipgrid-0", "gossipgrid-1"})
	srv, cleanup := newClusterViewTestServer(t, "admin", disc, querier, false, true)
	defer cleanup()

	client := noRedirectClient()
	res := getWithCtx(t, client, srv.URL+"/api/clusterview")
	defer drainBody(t, res)
	if res.StatusCode != http.StatusUnauthorized && res.StatusCode != http.StatusSeeOther {
		t.Errorf("unauthenticated status = %d, want 401 or 303", res.StatusCode)
	}
}

func TestClusterView_NoAuth(t *testing.T) {
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	srv, cleanup := newClusterViewNoAuthServer(t, disc, querier, false, true)
	defer cleanup()

	client := &http.Client{}
	res := getWithCtx(t, client, srv.URL+"/api/clusterview")
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want 200; body: %s", res.StatusCode, string(body))
	}
	var view ClusterView
	if err := json.NewDecoder(res.Body).Decode(&view); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(view.Replicas) != 2 {
		t.Errorf("len(Replicas) = %d, want 2", len(view.Replicas))
	}
}

func TestClusterView_NoAggregator(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	defer func() { _ = st.Close() }()
	h := NewHandler(Config{
		Node:  server.Node{ID: "gossipgrid-0"},
		Store: st,
	})
	srv := httptest.NewServer(h)
	defer srv.Close()

	client := &http.Client{}
	res := getWithCtx(t, client, srv.URL+"/api/clusterview")
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 when aggregator is nil", res.StatusCode)
	}
}

// --- Membership semantics ---

func TestClusterView_SingleReplicaConsistentEpoch(t *testing.T) {
	// A genuine single-replica configuration: the local replica alone is
	// the full expected membership and it is successfully observed, so a
	// positive "consistent" conclusion is supported.
	querier := newMockPeerQuerier()
	disc := testDiscovery([]string{"gossipgrid-0"})

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	if len(view.Replicas) != 1 {
		t.Fatalf("len(Replicas) = %d, want 1", len(view.Replicas))
	}
	if !view.Replicas[0].IsLocal {
		t.Error("single replica should be local")
	}
	if view.ObservedCount != 1 {
		t.Errorf("ObservedCount = %d, want 1", view.ObservedCount)
	}
	if view.EpochConsistency != epochConsistent {
		t.Errorf("EpochConsistency = %q, want consistent for a genuine single-replica cluster", view.EpochConsistency)
	}
}

func TestClusterView_ExpectedButMissingReplica(t *testing.T) {
	// Expected membership has three replicas, but discovery only found one.
	// The missing replica must remain visible, and the aggregation must be
	// explicitly partial with the epoch result unknown.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	if len(view.Replicas) != 3 {
		t.Fatalf("len(Replicas) = %d, want 3 (missing replica must remain visible)", len(view.Replicas))
	}
	missing := replicaFor(t, view, "gossipgrid-2")
	if missing.DiscoveryState != discoveryMissing {
		t.Errorf("gossipgrid-2 discovery_state = %q, want missing", missing.DiscoveryState)
	}
	if missing.ObservationOutcome != outcomeMissingDiscovery {
		t.Errorf("gossipgrid-2 outcome = %q, want missing_discovery", missing.ObservationOutcome)
	}
	if !missing.IsExpected {
		t.Error("gossipgrid-2 should be marked expected")
	}
	if view.MissingCount != 1 {
		t.Errorf("MissingCount = %d, want 1", view.MissingCount)
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation should be true when an expected replica is missing")
	}
	if querier.callCount("gossipgrid-2") != 0 {
		t.Error("no status query should be attempted for a replica with no dial address")
	}
	if view.EpochConsistency != epochUnknown {
		t.Errorf("EpochConsistency = %q, want unknown (incomplete membership)", view.EpochConsistency)
	}
}

func TestClusterView_FailedQueryKeepsDiscovered(t *testing.T) {
	// A failed status query must NOT make a discovered peer undiscovered.
	querier := newMockPeerQuerier()
	querier.setError("gossipgrid-1", peertls.NewPeerTransportError("gossipgrid-1", "connection refused", errors.New("simulated")))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "gossipgrid-1")
	if rv.DiscoveryState != discoveryDiscovered {
		t.Errorf("discovery_state = %q, want discovered (a failed query does not undo discovery)", rv.DiscoveryState)
	}
	if rv.ObservationOutcome != outcomeUnreachable {
		t.Errorf("outcome = %q, want unreachable", rv.ObservationOutcome)
	}
	if view.UnreachableCount != 1 {
		t.Errorf("UnreachableCount = %d, want 1", view.UnreachableCount)
	}
	if view.UnavailableCount != 0 {
		t.Errorf("UnavailableCount = %d, want 0", view.UnavailableCount)
	}
	if view.DiscoveredPeerCount != 1 {
		t.Errorf("DiscoveredPeerCount = %d, want 1", view.DiscoveredPeerCount)
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation should be true when a peer could not be observed")
	}
}

func TestClusterView_UnexpectedPeer(t *testing.T) {
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-99", observedPeer("gossipgrid-99"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-99", DialAddr: "gossipgrid-99:8443", PodIdentity: "gossipgrid-99"},
	)

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "gossipgrid-99")
	if !rv.IsUnexpected {
		t.Error("gossipgrid-99 should be marked unexpected")
	}
	if rv.IsExpected {
		t.Error("gossipgrid-99 should NOT be marked expected")
	}
	if rv.DiscoveryState != discoveryUnexpected {
		t.Errorf("discovery_state = %q, want unexpected", rv.DiscoveryState)
	}
	// An unexpected discovered member blocks a cluster-wide positive
	// conclusion even when the observation itself succeeded.
	if view.EpochConsistency != epochUnknown {
		t.Errorf("EpochConsistency = %q, want unknown (unexpected membership)", view.EpochConsistency)
	}
}

func TestClusterView_NonCanonicalHostNotAttempted(t *testing.T) {
	// A discovered host that is not a canonical GossipGrid pod identity
	// cannot be mapped to an authorized certificate identity: no mTLS
	// request is attempted, and the row states this explicitly.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "leftover-host", DialAddr: "10.0.0.5:8443", PodIdentity: ""},
	)

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "leftover-host")
	if rv.ObservationOutcome != outcomeNotAttempted {
		t.Errorf("outcome = %q, want not_attempted", rv.ObservationOutcome)
	}
	if !strings.Contains(rv.DiagnosticReason, "canonical") {
		t.Errorf("reason = %q, want it to mention the canonical-identity constraint", rv.DiagnosticReason)
	}
	if rv.DiscoveryState != discoveryUnexpected {
		t.Errorf("discovery_state = %q, want unexpected", rv.DiscoveryState)
	}
	if querier.callCount("leftover-host") != 0 {
		t.Error("no status query should be attempted for a non-canonical host")
	}
}

// --- Identity mapping ---

func TestClusterView_FullCertificateIdentityMapping(t *testing.T) {
	// The aggregator must construct the FULL authorized DNS certificate
	// identity (pod identity + configured suffix) for every peer query —
	// never the short logical pod identity. It must also canonicalize
	// FQDN-configured identities (local node and discovered peers).
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	querier.setResponse("gossipgrid-2", observedPeer("gossipgrid-2"))

	disc := ClusterViewDiscovery{
		Mode:             "static",
		LastUpdated:      time.Now(),
		ExpectedReplicas: 3,
		// Expected identities given in FQDN form must canonicalize.
		ExpectedIdentities: []string{"gossipgrid-0." + testSuffix, "gossipgrid-1." + testSuffix, "gossipgrid-2." + testSuffix},
		DiscoveredPeers: []ClusterViewPeer{
			{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
			// Discovery may report the peer's FQDN pod identity.
			{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2." + testSuffix},
		},
		// The local node identity may also be reported as an FQDN.
		LocalNodeID: "gossipgrid-0." + testSuffix,
	}

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	// Every peer query used the full certificate identity.
	for _, pod := range []string{"gossipgrid-1", "gossipgrid-2"} {
		got := querier.lastIdentity(pod)
		want := pod + "." + testSuffix
		if got != want {
			t.Errorf("peer %s: expectedIdentity = %q, want %q", pod, got, want)
		}
	}
	// Identities in the response remain the short logical forms.
	local := replicaFor(t, view, "gossipgrid-0")
	if !local.IsLocal {
		t.Error("FQDN local node identity should canonicalize to gossipgrid-0 and be recognized as local")
	}
	for _, rv := range view.Replicas {
		if strings.Contains(rv.Identity, ".") {
			t.Errorf("replica identity %q should be the canonical short logical identity", rv.Identity)
		}
	}
	// Expected identities are canonicalized and deduplicated.
	wantExpected := []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}
	if len(view.ExpectedIdentities) != len(wantExpected) {
		t.Fatalf("ExpectedIdentities = %v, want %v", view.ExpectedIdentities, wantExpected)
	}
	for i := range wantExpected {
		if view.ExpectedIdentities[i] != wantExpected[i] {
			t.Errorf("ExpectedIdentities[%d] = %q, want %q", i, view.ExpectedIdentities[i], wantExpected[i])
		}
	}
}

// --- Observation outcome taxonomy ---

func TestClusterView_OutcomeTaxonomy(t *testing.T) {
	// Each unsuccessful condition is an explicit, distinct outcome. Only
	// confirmed transport failures count as unreachable; everything else
	// is unavailable (or missing) — never collapsed into "unreachable".
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	querier.setError("gossipgrid-2", peertls.NewPeerTransportError("gossipgrid-2", "connection refused", errors.New("simulated")))
	querier.setError("gossipgrid-3", peertls.NewPeerHTTPStatusError("gossipgrid-3", 409, "secret remote body"))
	querier.setError("gossipgrid-4", peertls.NewPeerAckError("gossipgrid-4", "malformed status body"))
	querier.setError("gossipgrid-5", context.DeadlineExceeded)

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2", "gossipgrid-3", "gossipgrid-4", "gossipgrid-5"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-3", DialAddr: "gossipgrid-3:8443", PodIdentity: "gossipgrid-3"},
		ClusterViewPeer{Identity: "gossipgrid-4", DialAddr: "gossipgrid-4:8443", PodIdentity: "gossipgrid-4"},
		ClusterViewPeer{Identity: "gossipgrid-5", DialAddr: "gossipgrid-5:8443", PodIdentity: "gossipgrid-5"},
	)

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	cases := map[string]string{
		"gossipgrid-1": outcomeObserved,
		"gossipgrid-2": outcomeUnreachable,
		"gossipgrid-3": outcomePeerRejected,
		"gossipgrid-4": outcomeInvalid,
		"gossipgrid-5": outcomeIncomplete,
	}
	for identity, want := range cases {
		rv := replicaFor(t, view, identity)
		if rv.ObservationOutcome != want {
			t.Errorf("replica %s outcome = %q, want %q", identity, rv.ObservationOutcome, want)
		}
	}
	if view.UnreachableCount != 1 {
		t.Errorf("UnreachableCount = %d, want 1 (only the confirmed transport failure)", view.UnreachableCount)
	}
	// unavailable counts peer_rejected + invalid_response + incomplete.
	if view.UnavailableCount != 3 {
		t.Errorf("UnavailableCount = %d, want 3 (peer_rejected + invalid_response + incomplete)", view.UnavailableCount)
	}
	// The rejected peer's raw response body must never surface.
	rejected := replicaFor(t, view, "gossipgrid-3")
	if strings.Contains(rejected.DiagnosticReason, "secret remote body") {
		t.Errorf("peer_rejected reason leaked the raw remote body: %q", rejected.DiagnosticReason)
	}
	if !strings.Contains(rejected.DiagnosticReason, "409") {
		t.Errorf("peer_rejected reason should carry the HTTP status code: %q", rejected.DiagnosticReason)
	}
}

func TestClusterView_LocalBlockedError(t *testing.T) {
	// A PeerBlockedError from the querier is a LOCAL authorization block:
	// no request was sent, and it is not proof the peer is offline.
	querier := newMockPeerQuerier()
	querier.setError("gossipgrid-1", peertls.NewPeerBlockedError("gossipgrid-1", "no fresh observation"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "gossipgrid-1")
	if rv.ObservationOutcome != outcomeLocalBlocked {
		t.Errorf("outcome = %q, want local_blocked", rv.ObservationOutcome)
	}
	if view.UnreachableCount != 0 {
		t.Errorf("UnreachableCount = %d, want 0 (a local block is not a network failure)", view.UnreachableCount)
	}
	if view.UnavailableCount != 1 {
		t.Errorf("UnavailableCount = %d, want 1", view.UnavailableCount)
	}
}

func TestClusterView_PeerTLSDisabled(t *testing.T) {
	// With peer TLS disabled on this replica, remote observations are
	// explicitly locally blocked. Local diagnostics remain available, no
	// request is attempted, and there is never an insecure-HTTP fallback.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	agg := newTestAggregator(querier, disc, false, false)
	view := callClusterView(t, agg)

	rv := replicaFor(t, view, "gossipgrid-1")
	if rv.ObservationOutcome != outcomeLocalBlocked {
		t.Errorf("outcome = %q, want local_blocked", rv.ObservationOutcome)
	}
	if !strings.Contains(rv.DiagnosticReason, "peer TLS is disabled") {
		t.Errorf("reason = %q, want it to state that peer TLS is disabled", rv.DiagnosticReason)
	}
	if querier.callCount("gossipgrid-1") != 0 {
		t.Error("no peer request should be attempted when peer TLS is disabled")
	}
	if view.UnreachableCount != 0 {
		t.Errorf("UnreachableCount = %d, want 0", view.UnreachableCount)
	}
	if view.UnavailableCount != 1 {
		t.Errorf("UnavailableCount = %d, want 1", view.UnavailableCount)
	}
	// Local diagnostics are still fully available.
	local := replicaFor(t, view, "gossipgrid-0")
	if local.ObservationOutcome != outcomeObserved {
		t.Errorf("local outcome = %q, want observed", local.ObservationOutcome)
	}
}

// --- Readiness semantics ---

func TestClusterView_RemoteReadinessUnknown(t *testing.T) {
	// Remote effective readiness is unknown (the peer status endpoint does
	// not report the remote initial-sync barrier). Absent remote lifecycle
	// fields must not be reported as known-false.
	querier := newMockPeerQuerier()
	// A peer that reports NO lifecycle fields at all (lifecycle disabled
	// remotely): Readiness/BootstrapSourceEligible absent.
	querier.setResponse("gossipgrid-1", &peertls.PeerStatusInfo{
		NodeID:  "gossipgrid-1",
		Version: "test-v1",
	})
	// A peer that explicitly reports readiness=false (field present).
	querier.setResponse("gossipgrid-2", &peertls.PeerStatusInfo{
		NodeID:         "gossipgrid-2",
		Version:        "test-v1",
		LifecycleState: "SYNCING",
		Readiness:      false,
		ReadinessKnown: true,
		ClusterID:      "cluster-1",
		EpochID:        "epoch-1",
	})

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	r1 := replicaFor(t, view, "gossipgrid-1")
	if r1.LifecycleAuthorized != nil {
		t.Errorf("absent remote lifecycle field should be unknown (nil), got %v", *r1.LifecycleAuthorized)
	}
	if r1.Ready != nil {
		t.Error("remote Ready must always be nil (remote effective readiness is unknown)")
	}
	if r1.BootstrapSourceEligible != nil {
		t.Error("absent remote bootstrap field should be unknown (nil)")
	}

	r2 := replicaFor(t, view, "gossipgrid-2")
	if r2.LifecycleAuthorized == nil || *r2.LifecycleAuthorized {
		t.Errorf("reported-false remote readiness should be present and false, got %v", r2.LifecycleAuthorized)
	}
	if r2.Ready != nil {
		t.Error("remote Ready must always be nil even when the peer reports lifecycle readiness")
	}

	// The LOCAL row carries the effective readiness (lifecycle AND barrier).
	local := replicaFor(t, view, "gossipgrid-0")
	if local.Ready == nil || !*local.Ready {
		t.Error("local effective readiness should be reported true")
	}
	if local.LifecycleAuthorized == nil || !*local.LifecycleAuthorized {
		t.Error("local lifecycle authorization should be reported true")
	}
}

func TestClusterView_ReadyCountExcludesDegraded(t *testing.T) {
	// Only the actual READY state counts toward ReadyCount; DEGRADED does
	// not.
	querier := newMockPeerQuerier()
	ready := observedPeer("gossipgrid-1")
	ready.LifecycleState = "READY"
	degraded := observedPeer("gossipgrid-2")
	degraded.LifecycleState = "DEGRADED"
	degraded.Readiness = false
	querier.setResponse("gossipgrid-1", ready)
	querier.setResponse("gossipgrid-2", degraded)

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)

	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	// Local (READY) + gossipgrid-1 (READY) = 2. gossipgrid-2 is DEGRADED.
	if view.ReadyCount != 2 {
		t.Errorf("ReadyCount = %d, want 2 (DEGRADED must not count as READY)", view.ReadyCount)
	}
}

// --- Epoch consistency ---

func TestClusterView_EpochConsistencyCases(t *testing.T) {
	// The eight corrected epoch-consistency scenarios from the Stage 1
	// review. Each case builds an independent aggregator.
	type peerSetup struct {
		pod      string
		response *peertls.PeerStatusInfo
		err      error
	}
	cases := []struct {
		name       string
		lifecycle  bool
		disc       ClusterViewDiscovery
		peers      []peerSetup
		wantResult string
	}{
		{
			name:      "known epoch and all peers observed consistently",
			lifecycle: true,
			disc: testDiscovery(
				[]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
			),
			peers:      []peerSetup{{pod: "gossipgrid-1", response: observedPeer("gossipgrid-1")}},
			wantResult: epochConsistent,
		},
		{
			name:      "one known epoch and multiple unreachable replicas: unknown",
			lifecycle: true,
			disc: testDiscovery(
				[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
			),
			peers: []peerSetup{
				{pod: "gossipgrid-1", err: peertls.NewPeerTransportError("gossipgrid-1", "refused", errors.New("x"))},
				{pod: "gossipgrid-2", err: peertls.NewPeerTransportError("gossipgrid-2", "refused", errors.New("x"))},
			},
			wantResult: epochUnknown,
		},
		{
			name:       "missing expected replica: unknown",
			lifecycle:  true,
			disc:       testDiscovery([]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}),
			peers:      nil,
			wantResult: epochUnknown,
		},
		{
			name:      "successful observation without metadata: unknown",
			lifecycle: true,
			disc: testDiscovery(
				[]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
			),
			peers:      []peerSetup{{pod: "gossipgrid-1", response: &peertls.PeerStatusInfo{NodeID: "gossipgrid-1", Version: "test-v1"}}},
			wantResult: epochUnknown,
		},
		{
			name:      "validated contradictory epochs: mismatch",
			lifecycle: true,
			disc: testDiscovery(
				[]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
			),
			peers: []peerSetup{{pod: "gossipgrid-1", response: func() *peertls.PeerStatusInfo {
				info := observedPeer("gossipgrid-1")
				info.EpochID = "epoch-9"
				return info
			}()}},
			wantResult: epochMismatch,
		},
		{
			name:      "rejected envelope is not a mismatch",
			lifecycle: true,
			disc: testDiscovery(
				[]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
			),
			peers:      []peerSetup{{pod: "gossipgrid-1", err: peertls.NewPeerAckError("gossipgrid-1", "epoch envelope rejected")}},
			wantResult: epochUnknown,
		},
		{
			name:      "stale discovery: unknown",
			lifecycle: true,
			disc: func() ClusterViewDiscovery {
				d := testDiscovery(
					[]string{"gossipgrid-0", "gossipgrid-1"},
					ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
				)
				d.Stale = true
				return d
			}(),
			peers:      []peerSetup{{pod: "gossipgrid-1", response: observedPeer("gossipgrid-1")}},
			wantResult: epochUnknown,
		},
		{
			name:      "discovery never completed successfully: unknown",
			lifecycle: true,
			disc: func() ClusterViewDiscovery {
				d := testDiscovery(
					[]string{"gossipgrid-0", "gossipgrid-1"},
					ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
				)
				d.Mode = "dns"
				d.LastUpdated = time.Time{} // never refreshed
				return d
			}(),
			peers:      []peerSetup{{pod: "gossipgrid-1", response: observedPeer("gossipgrid-1")}},
			wantResult: epochUnknown,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			querier := newMockPeerQuerier()
			for _, p := range tc.peers {
				if p.response != nil {
					querier.setResponse(p.pod, p.response)
				}
				if p.err != nil {
					querier.setError(p.pod, p.err)
				}
			}
			agg := newTestAggregator(querier, tc.disc, tc.lifecycle, true)
			view := callClusterView(t, agg)
			if view.EpochConsistency != tc.wantResult {
				t.Errorf("EpochConsistency = %q, want %q", view.EpochConsistency, tc.wantResult)
			}
		})
	}
}

func TestClusterView_EpochNotApplicableWhenLifecycleDisabled(t *testing.T) {
	// With lifecycle enforcement disabled locally, epoch consistency is
	// not applicable — and the local lifecycle authorization decision is
	// not reported as a known value.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	if view.LifecycleEnabled {
		t.Error("LifecycleEnabled should be false")
	}
	if view.LifecycleAuthorized != nil {
		t.Error("LifecycleAuthorized should be unknown (nil) when lifecycle enforcement is disabled")
	}
	if view.EpochConsistency != epochNotApplicable {
		t.Errorf("EpochConsistency = %q, want not_applicable", view.EpochConsistency)
	}
}

// --- Sanitization and bounding ---

func TestClusterView_SanitizedReasons(t *testing.T) {
	// Diagnostic reasons are bounded and sanitized: control characters are
	// stripped, whitespace collapsed, length capped, and raw remote bodies
	// never surface.
	longBody := strings.Repeat("A", 500) + "\r\n\x00injected"
	querier := newMockPeerQuerier()
	querier.setError("gossipgrid-1", peertls.NewPeerHTTPStatusError("gossipgrid-1", 500, longBody))
	querier.setError("gossipgrid-2", peertls.NewPeerTransportError("gossipgrid-2", strings.Repeat("z", 400), errors.New("x")))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)

	agg := newTestAggregator(querier, disc, false, true)
	view := callClusterView(t, agg)

	for _, identity := range []string{"gossipgrid-1", "gossipgrid-2"} {
		rv := replicaFor(t, view, identity)
		reason := rv.DiagnosticReason
		if len([]rune(reason)) > maxDiagnosticReasonRunes {
			t.Errorf("replica %s reason length = %d runes, want <= %d", identity, len([]rune(reason)), maxDiagnosticReasonRunes)
		}
		if strings.ContainsAny(reason, "\r\n\x00") {
			t.Errorf("replica %s reason contains control characters: %q", identity, reason)
		}
	}
	rejected := replicaFor(t, view, "gossipgrid-1")
	if strings.Contains(rejected.DiagnosticReason, "AAAA") || strings.Contains(rejected.DiagnosticReason, "injected") {
		t.Errorf("reason leaked remote body content: %q", rejected.DiagnosticReason)
	}
}

func TestClusterView_SanitizeDiagnosticReasonUnit(t *testing.T) {
	got := sanitizeDiagnosticReason("  a\r\nb\x00c   d  ")
	if got != "a b c d" {
		t.Errorf("sanitizeDiagnosticReason = %q, want %q", got, "a b c d")
	}
	long := sanitizeDiagnosticReason(strings.Repeat("x", maxDiagnosticReasonRunes+50))
	if n := len([]rune(long)); n != maxDiagnosticReasonRunes {
		t.Errorf("truncated length = %d, want %d", n, maxDiagnosticReasonRunes)
	}
	if !strings.HasSuffix(long, "…") {
		t.Error("truncated reason should end with the ellipsis marker")
	}
}

// --- Deterministic ordering ---

func TestClusterView_DeterministicOrder(t *testing.T) {
	// The replica order is local-first then identity-sorted, independent of
	// discovery order and observation completion order.
	build := func(peers []ClusterViewPeer) []string {
		querier := newMockPeerQuerier()
		for _, p := range peers {
			querier.setResponse(p.PodIdentity, observedPeer(p.PodIdentity))
		}
		disc := testDiscovery([]string{"gossipgrid-2", "gossipgrid-0", "gossipgrid-1"}, peers...)
		agg := newTestAggregator(querier, disc, false, true)
		view := callClusterView(t, agg)
		ids := make([]string, 0, len(view.Replicas))
		for _, rv := range view.Replicas {
			ids = append(ids, rv.Identity)
		}
		return ids
	}

	forward := []ClusterViewPeer{
		{Identity: "gossipgrid-1", DialAddr: "g1:8443", PodIdentity: "gossipgrid-1"},
		{Identity: "gossipgrid-2", DialAddr: "g2:8443", PodIdentity: "gossipgrid-2"},
	}
	reversed := []ClusterViewPeer{forward[1], forward[0]}

	gotA := build(forward)
	gotB := build(reversed)
	want := []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}
	if strings.Join(gotA, ",") != strings.Join(want, ",") {
		t.Errorf("order = %v, want %v", gotA, want)
	}
	if strings.Join(gotB, ",") != strings.Join(want, ",") {
		t.Errorf("reversed discovery produced a different order: %v, want %v", gotB, want)
	}
}

// --- Discovery staleness ---

func TestClusterView_StaleDiscovery(t *testing.T) {
	querier := newMockPeerQuerier()
	disc := ClusterViewDiscovery{
		Mode:               "dns",
		Stale:              true,
		LastUpdated:        time.Now().Add(-5 * time.Minute),
		ExpectedReplicas:   2,
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
		DiscoveredPeers: []ClusterViewPeer{
			{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		},
		LocalNodeID: "gossipgrid-0",
	}
	// Lifecycle enabled so the stale-discovery uncertainty is actually
	// assessed (disabled lifecycle yields not_applicable by design).
	agg := newTestAggregator(querier, disc, true, true)
	view := callClusterView(t, agg)

	if !view.DiscoveryStale {
		t.Error("DiscoveryStale should be true")
	}
	if view.DiscoveryMode != "dns" {
		t.Errorf("DiscoveryMode = %q, want dns", view.DiscoveryMode)
	}
	if view.DiscoveryComplete {
		t.Error("DiscoveryComplete should be false when stale")
	}
	if !view.PartialAggregation {
		t.Error("PartialAggregation should be true when discovery is stale")
	}
	if view.EpochConsistency != epochUnknown {
		t.Errorf("EpochConsistency = %q, want unknown when discovery is stale", view.EpochConsistency)
	}
}

// mustNewJar creates a cookie jar for tests.
func mustNewJar(t *testing.T) http.CookieJar {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar.New: %v", err)
	}
	return jar
}

// getWithCtx performs a GET request using the provided client and context.
func getWithCtx(t *testing.T, client *http.Client, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do: %v", err)
	}
	return res
}
