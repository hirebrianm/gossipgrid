package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/auth"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
	"gossipgrid/internal/telemetry"
)

// Telemetry aggregation tests (Milestone 6B Stage 2). The aggregator
// reuses the cluster-view machinery, so these tests exercise the same
// bounds and outcome semantics through the telemetry read path: local
// disabled-state honesty, outcome classification, deterministic ordering,
// limit clamping, busy rejection, membership-cap omission accounting,
// shutdown cancellation, and diagnostic reasons that never expose raw
// remote response bodies.

// --- Mock peer telemetry querier ---

type mockTelQuerier struct {
	mu         sync.Mutex
	pages      map[string]*telemetry.Page
	errors     map[string]error
	calls      map[string]int    // short pod key -> call count
	identities map[string]string // short pod key -> last expectedIdentity argument
	limits     map[string]int    // short pod key -> last limit argument
	afterSeqs  map[string]uint64 // short pod key -> last after_seq (cursor) argument
	streamIDs  map[string]string // short pod key -> last stream_id (expected stream) argument

	blockCh     chan struct{} // when non-nil, queries wait on this or ctx
	blockOnDone bool          // when a blocked query's ctx expires, return bare ctx.Err()

	inFlight    int
	maxInFlight int
}

func newMockTelQuerier() *mockTelQuerier {
	return &mockTelQuerier{
		pages:      make(map[string]*telemetry.Page),
		errors:     make(map[string]error),
		calls:      make(map[string]int),
		identities: make(map[string]string),
		limits:     make(map[string]int),
		afterSeqs:  make(map[string]uint64),
		streamIDs:  make(map[string]string),
	}
}

func (m *mockTelQuerier) query(ctx context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error) {
	pod := podKey(expectedIdentity)

	m.mu.Lock()
	m.calls[pod]++
	m.identities[pod] = expectedIdentity
	m.limits[pod] = limit
	m.afterSeqs[pod] = afterSeq
	m.streamIDs[pod] = streamID
	m.inFlight++
	if m.inFlight > m.maxInFlight {
		m.maxInFlight = m.inFlight
	}
	blocking := m.blockCh != nil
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
	if page, ok := m.pages[pod]; ok {
		return page, nil
	}
	return nil, peertls.NewPeerTransportError(expectedIdentity, "no response", errors.New("simulated failure"))
}

func (m *mockTelQuerier) setPage(pod string, page *telemetry.Page) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pages[pod] = page
}

func (m *mockTelQuerier) setError(pod string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.errors[pod] = err
}

func (m *mockTelQuerier) blockAll(blockOnDone bool) chan struct{} {
	ch := make(chan struct{})
	m.mu.Lock()
	m.blockCh = ch
	m.blockOnDone = blockOnDone
	m.mu.Unlock()
	return ch
}

func (m *mockTelQuerier) callCount(pod string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[pod]
}

func (m *mockTelQuerier) lastIdentity(pod string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.identities[pod]
}

func (m *mockTelQuerier) waitForInFlight(want int) bool {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		cur := m.inFlight
		m.mu.Unlock()
		if cur >= want {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// --- Page fixtures ---

func testTelPage(nodeID, streamID string, events int) *telemetry.Page {
	page := &telemetry.Page{
		Enabled:  true,
		StreamID: streamID,
		NodeID:   nodeID,
		Capacity: 1024,
		Count:    events,
		Events:   make([]telemetry.Event, 0, events),
		Counters: telemetry.Counters{Recorded: uint64(events)},
	}
	for i := 0; i < events; i++ {
		seq := uint64(i + 1)
		page.Events = append(page.Events, telemetry.Event{
			StreamID:  streamID,
			Seq:       seq,
			Timestamp: time.Date(2026, 12, 4, 12, i, 0, 0, time.UTC),
			NodeID:    nodeID,
			Kind:      telemetry.KindMessageLocal,
			Outcome:   telemetry.OutcomeStored,
		})
		if events > 0 {
			page.FirstSeq = page.Events[0].Seq
			page.LastSeq = page.Events[len(page.Events)-1].Seq
		}
	}
	return page
}

func disabledTelPage() telemetry.Page {
	return telemetry.Page{Enabled: false, StreamID: strings.Repeat("a", 32), Capacity: 1024}
}

func enabledTelPageFunc(page *telemetry.Page) func(afterSeq uint64, streamID string, limit int) telemetry.Page {
	return func(uint64, string, int) telemetry.Page {
		if page == nil {
			return disabledTelPage()
		}
		p := *page
		if len(p.Events) > 0 {
			p.Events = p.Events[:min(len(p.Events), defaultWebTelemetryLimit)]
			p.Count = len(p.Events)
		}
		return p
	}
}

func newTelTestAggregator(querier *mockTelQuerier, disc ClusterViewDiscovery, localPage *telemetry.Page, remoteObsEnabled bool) *TelemetryAggregator {
	return NewTelemetryAggregator(
		"gossipgrid-0",
		enabledTelPageFunc(localPage),
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		remoteObsEnabled,
		nil,
	)
}

func callTelemetry(t *testing.T, agg *TelemetryAggregator, limit int) *TelemetryView {
	t.Helper()
	view, err := agg.Telemetry(context.Background(), limit, nil)
	if err != nil {
		t.Fatalf("Telemetry: %v", err)
	}
	return view
}

func telReplicaFor(t *testing.T, view *TelemetryView, identity string) *TelemetryReplicaView {
	t.Helper()
	for i := range view.Replicas {
		if view.Replicas[i].Identity == identity {
			return &view.Replicas[i]
		}
	}
	t.Fatalf("replica %q not found in telemetry view (have %d rows)", identity, len(view.Replicas))
	return nil
}

func threeNodeDiscovery() ClusterViewDiscovery {
	return testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)
}

// --- Aggregator behavior ---

func TestTelemetryAggregator_LocalDisabledIsHonest(t *testing.T) {
	querier := newMockTelQuerier()
	agg := newTelTestAggregator(querier, threeNodeDiscovery(), nil, false)
	view := callTelemetry(t, agg, 0)

	if view.Enabled {
		t.Error("disabled local collection must be reported as enabled=false")
	}
	local := telReplicaFor(t, view, "gossipgrid-0")
	if !local.IsLocal || local.ObservationOutcome != outcomeObserved {
		t.Errorf("local replica must always be observable, got %+v", local)
	}
	if local.Telemetry == nil || local.Telemetry.Enabled {
		t.Error("local replica must carry the honest disabled page")
	}
	// With remote observation disabled, no peer request may be attempted.
	if querier.callCount("gossipgrid-1") != 0 || querier.callCount("gossipgrid-2") != 0 {
		t.Error("peer telemetry requests must not be attempted when remote observation is disabled")
	}
	for _, id := range []string{"gossipgrid-1", "gossipgrid-2"} {
		rv := telReplicaFor(t, view, id)
		if rv.ObservationOutcome != outcomeLocalBlocked {
			t.Errorf("replica %s outcome = %q, want local_blocked", id, rv.ObservationOutcome)
		}
		if rv.Telemetry != nil {
			t.Errorf("replica %s must not carry fabricated telemetry", id)
		}
	}
}

func TestTelemetryAggregator_OutcomesOrderingAndFullIdentity(t *testing.T) {
	querier := newMockTelQuerier()
	querier.setPage("gossipgrid-1", testTelPage("gossipgrid-1", strings.Repeat("b", 32), 3))
	querier.setError("gossipgrid-2", peertls.NewPeerTransportError(
		"gossipgrid-2."+testSuffix, "boom", errors.New("simulated network failure")))

	agg := newTelTestAggregator(querier, threeNodeDiscovery(),
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 2), true)
	view := callTelemetry(t, agg, 50)

	// Deterministic ordering: local first, then by identity.
	if len(view.Replicas) != 3 {
		t.Fatalf("expected 3 replica rows, got %d", len(view.Replicas))
	}
	order := []string{view.Replicas[0].Identity, view.Replicas[1].Identity, view.Replicas[2].Identity}
	want := []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("replica order = %v, want %v", order, want)
			break
		}
	}

	// The FULL authorized DNS certificate identity is passed to the peer
	// client — never the short logical identity.
	if got := querier.lastIdentity("gossipgrid-1"); got != "gossipgrid-1."+testSuffix {
		t.Errorf("expected full DNS identity for gossipgrid-1, got %q", got)
	}

	g1 := telReplicaFor(t, view, "gossipgrid-1")
	if g1.ObservationOutcome != outcomeObserved || g1.Telemetry == nil {
		t.Errorf("gossipgrid-1 must be observed with a page, got %+v", g1)
	}
	g2 := telReplicaFor(t, view, "gossipgrid-2")
	if g2.ObservationOutcome != outcomeUnreachable {
		t.Errorf("gossipgrid-2 outcome = %q, want unreachable", g2.ObservationOutcome)
	}
	if g2.Telemetry != nil {
		t.Error("a failed observation must never carry a fabricated page")
	}

	if view.ObservedCount != 2 || view.UnavailableCount != 1 || view.MissingCount != 0 {
		t.Errorf("summary counts = observed %d, unavailable %d, missing %d; want 2/1/0",
			view.ObservedCount, view.UnavailableCount, view.MissingCount)
	}
	if !view.PartialAggregation {
		t.Error("an unavailable replica must mark the aggregation partial")
	}
	if view.EventLimit != 50 {
		t.Errorf("EventLimit = %d, want 50", view.EventLimit)
	}
}

func TestTelemetryAggregator_MissingDiscoveryIsExplicit(t *testing.T) {
	querier := newMockTelQuerier()
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	querier.setPage("gossipgrid-1", testTelPage("gossipgrid-1", strings.Repeat("b", 32), 1))
	agg := newTelTestAggregator(querier, disc,
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)
	view := callTelemetry(t, agg, 0)

	g2 := telReplicaFor(t, view, "gossipgrid-2")
	if g2.ObservationOutcome != outcomeMissingDiscovery {
		t.Errorf("expected-but-not-discovered outcome = %q, want missing_discovery", g2.ObservationOutcome)
	}
	if g2.DiscoveryState != discoveryMissing {
		t.Errorf("discovery state = %q, want missing", g2.DiscoveryState)
	}
	if view.MissingCount != 1 {
		t.Errorf("missing count = %d, want 1", view.MissingCount)
	}
	// Regression (Milestone 6B Stage 2 corrections, section 4): a member
	// missing from discovery marks the aggregation partial on its own —
	// PartialAggregation must not exclude MissingCount, even when the
	// observed member returned a complete page (no omission, no
	// unavailability). The UI relies on this flag to distinguish an
	// incomplete MEMBERSHIP observation from incomplete event history.
	if !view.PartialAggregation {
		t.Error("a replica missing from discovery must mark the aggregation partial (MissingCount must count toward PartialAggregation)")
	}
	if querier.callCount("gossipgrid-2") != 0 {
		t.Error("no dial address exists for a missing replica; no request may be attempted")
	}
}

func TestTelemetryAggregator_LimitClamp(t *testing.T) {
	var seenLimits []int
	var mu sync.Mutex
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		func(_ uint64, _ string, limit int) telemetry.Page {
			mu.Lock()
			seenLimits = append(seenLimits, limit)
			mu.Unlock()
			return *testTelPage("gossipgrid-0", strings.Repeat("a", 32), 2)
		},
		func() ClusterViewDiscovery { return threeNodeDiscovery() },
		func(ctx context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error) {
			mu.Lock()
			seenLimits = append(seenLimits, limit)
			mu.Unlock()
			return testTelPage("peer", "s", 1), nil
		},
		testSuffix, true, nil,
	)

	// Below the minimum selects the documented default.
	view := callTelemetry(t, agg, 0)
	if view.EventLimit != defaultWebTelemetryLimit {
		t.Errorf("limit 0 -> EventLimit %d, want default %d", view.EventLimit, defaultWebTelemetryLimit)
	}
	// Above the maximum is hard-clamped.
	view = callTelemetry(t, agg, maxWebTelemetryLimit+500)
	if view.EventLimit != maxWebTelemetryLimit {
		t.Errorf("oversized limit -> EventLimit %d, want clamp %d", view.EventLimit, maxWebTelemetryLimit)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, l := range seenLimits {
		if l < 1 || l > maxWebTelemetryLimit {
			t.Errorf("downstream limit %d outside the documented web bounds [1,%d]", l, maxWebTelemetryLimit)
		}
	}
}

func TestTelemetryAggregator_BusyRejection(t *testing.T) {
	querier := newMockTelQuerier()
	release := querier.blockAll(true)
	closeOnce := sync.OnceFunc(func() { close(release) })
	defer closeOnce()

	agg := newTelTestAggregator(querier, threeNodeDiscovery(),
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)

	// Occupy both aggregation slots with slow aggregations.
	var wg sync.WaitGroup
	errs := make([]error, maxConcurrentAggregations)
	for i := 0; i < maxConcurrentAggregations; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = agg.Telemetry(context.Background(), 10, nil)
		}(i)
	}
	if !querier.waitForInFlight(maxConcurrentAggregations) {
		t.Fatal("blocked peer queries never started")
	}

	// The excess request is rejected promptly (no waiting queue).
	done := make(chan error, 1)
	go func() {
		_, err := agg.Telemetry(context.Background(), 10, nil)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errTelemetryAggregationBusy) {
			t.Errorf("excess request error = %v, want errTelemetryAggregationBusy", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("excess request was not rejected promptly (waiting queue?)")
	}

	closeOnce()
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("occupying aggregation %d: %v", i, err)
		}
	}
}

func TestTelemetryAggregator_MembershipCapWithOmissionAccounting(t *testing.T) {
	querier := newMockTelQuerier()
	expected := []string{"gossipgrid-0"}
	var discovered []ClusterViewPeer
	for i := 1; i <= maxMembershipRows+10; i++ {
		id := "gossipgrid-" + itoa(i)
		expected = append(expected, id)
		discovered = append(discovered, ClusterViewPeer{
			Identity: id, DialAddr: id + ":8443", PodIdentity: id,
		})
	}
	disc := ClusterViewDiscovery{
		Mode:               "static",
		LastUpdated:        time.Now(),
		ExpectedReplicas:   len(expected),
		ExpectedIdentities: expected,
		DiscoveredPeers:    discovered,
		LocalNodeID:        "gossipgrid-0",
	}
	agg := newTelTestAggregator(querier, disc,
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)
	view := callTelemetry(t, agg, 10)

	if len(view.Replicas) != maxMembershipRows {
		t.Errorf("replica rows = %d, want the membership cap %d", len(view.Replicas), maxMembershipRows)
	}
	// 1 local + (maxMembershipRows+10) discovered = maxMembershipRows+11 entries;
	// the cap keeps maxMembershipRows, so maxMembershipRows+11-maxMembershipRows = 11 omitted.
	if view.OmittedMemberCount != 11 {
		t.Errorf("omitted_member_count = %d, want 11 (explicit accounting, never silent)", view.OmittedMemberCount)
	}
	if !view.PartialAggregation {
		t.Error("truncated membership must mark the aggregation partial")
	}
}

func TestTelemetryAggregator_ShutdownCancelsInFlight(t *testing.T) {
	querier := newMockTelQuerier()
	release := querier.blockAll(true)

	agg := newTelTestAggregator(querier, threeNodeDiscovery(),
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)

	done := make(chan *TelemetryView, 1)
	go func() {
		view, err := agg.Telemetry(context.Background(), 10, nil)
		if err != nil {
			t.Errorf("aggregation after shutdown cancellation: %v", err)
		}
		done <- view
	}()
	if !querier.waitForInFlight(1) {
		t.Fatal("blocked peer query never started")
	}

	agg.Shutdown() // must cancel in-flight work
	close(release)

	select {
	case view := <-done:
		if view == nil {
			t.Fatal("nil view after shutdown cancellation")
		}
		// Every row keeps an explicit outcome; nothing silently vanishes.
		for _, rv := range view.Replicas {
			if rv.ObservationOutcome == "" {
				t.Errorf("replica %s lost its explicit outcome on cancellation", rv.Identity)
			}
		}
	case <-time.After(5 * time.Second):
		t.Error("aggregation did not terminate after Shutdown")
	}
	// Shutdown is idempotent.
	agg.Shutdown()
}

func TestTelemetryAggregator_ReasonNeverExposesResponseBody(t *testing.T) {
	querier := newMockTelQuerier()
	// A peer HTTP rejection whose raw body contains sensitive material:
	// only the status code may surface, never the body.
	querier.setError("gossipgrid-1", peertls.NewPeerHTTPStatusError(
		"gossipgrid-1."+testSuffix, http.StatusForbidden, "password=hunter2 token=supersecret"))
	agg := newTelTestAggregator(querier, threeNodeDiscovery(),
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)
	view := callTelemetry(t, agg, 10)

	g1 := telReplicaFor(t, view, "gossipgrid-1")
	if g1.ObservationOutcome != outcomePeerRejected {
		t.Errorf("outcome = %q, want peer_rejected", g1.ObservationOutcome)
	}
	if !strings.Contains(g1.DiagnosticReason, "403") {
		t.Errorf("reason must expose the status code: %q", g1.DiagnosticReason)
	}
	for _, secret := range []string{"hunter2", "supersecret", "password", "token"} {
		if strings.Contains(g1.DiagnosticReason, secret) {
			t.Errorf("diagnostic reason leaked remote body material %q: %q", secret, g1.DiagnosticReason)
		}
	}
	// The full serialized response must not carry the body either.
	data, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	if strings.Contains(string(data), "hunter2") || strings.Contains(string(data), "supersecret") {
		t.Error("serialized telemetry view exposed remote response body material")
	}
}

// --- HTTP endpoint ---

func newTelemetryTestServer(t *testing.T, password string, disc ClusterViewDiscovery, querier *mockTelQuerier, localPage *telemetry.Page, remoteObsEnabled bool) (*httptest.Server, func()) {
	t.Helper()
	dir := t.TempDir()
	credPath := dir + "/admin-credential.json"
	cf, err := auth.GenerateCredential(password, 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeCredFile(credPath, cf); err != nil {
		t.Fatalf("writeCredFile: %v", err)
	}
	dbPath := dir + "/test.db"
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	rel := auth.NewReloader(credPath, time.Hour, time.Hour, nil)
	if err := rel.Start(t.Context()); err != nil {
		t.Fatalf("reloader.Start: %v", err)
	}
	provider := auth.NewProvider(rel)

	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		enabledTelPageFunc(localPage),
		func() ClusterViewDiscovery { return disc },
		querier.query,
		testSuffix,
		remoteObsEnabled,
		nil,
	)
	h := NewHandler(Config{
		Node:                server.Node{ID: "gossipgrid-0"},
		Store:               st,
		AuthProvider:        provider,
		CookieSecure:        false,
		TelemetryAggregator: agg,
	})
	srv := httptest.NewServer(h)
	cleanup := func() {
		srv.Close()
		rel.Shutdown()
		_ = st.Close()
	}
	return srv, cleanup
}

func TestTelemetryEndpoint_Authenticated(t *testing.T) {
	querier := newMockTelQuerier()
	querier.setPage("gossipgrid-1", testTelPage("gossipgrid-1", strings.Repeat("b", 32), 2))
	srv, cleanup := newTelemetryTestServer(t, "admin", threeNodeDiscovery(), querier,
		testTelPage("gossipgrid-0", strings.Repeat("a", 32), 1), true)
	defer cleanup()

	// Unauthenticated: rejected (redirect to login for browsers, 401 for API).
	unauthReq, _ := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/api/telemetry", nil)
	res, err := http.DefaultClient.Do(unauthReq)
	if err != nil {
		t.Fatalf("unauthenticated GET: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode == http.StatusOK {
		t.Fatal("unauthenticated request must not receive telemetry data")
	}

	jarClient := &http.Client{Jar: mustNewJar(t)}
	loginReq, _ := http.NewRequestWithContext(t.Context(), "POST", srv.URL+"/login",
		strings.NewReader("password=admin"))
	loginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loginRes, err := jarClient.Do(loginReq)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	_ = loginRes.Body.Close()
	// The default client follows the post-login redirect, so the final
	// status is the dashboard (200); the session cookie is what matters.

	authReq, _ := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/api/telemetry", nil)
	res, err = jarClient.Do(authReq)
	if err != nil {
		t.Fatalf("authenticated GET: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	var view TelemetryView
	if err := json.NewDecoder(res.Body).Decode(&view); err != nil {
		t.Fatalf("decode view: %v", err)
	}
	if len(view.Replicas) != 3 {
		t.Errorf("replica rows = %d, want 3", len(view.Replicas))
	}
	if view.Replicas[0].Identity != "gossipgrid-0" || !view.Replicas[0].IsLocal {
		t.Error("the local replica must be the first row")
	}
}

func TestTelemetryEndpoint_NilAggregatorIs503(t *testing.T) {
	dbPath := t.TempDir() + "/test.db"
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	h := NewHandler(Config{
		Node:  server.Node{ID: "gossipgrid-0"},
		Store: st,
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer func() { _ = st.Close() }()

	nilReq, _ := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/api/telemetry", nil)
	res, err := http.DefaultClient.Do(nilReq)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 (telemetry not available)", res.StatusCode)
	}
}
