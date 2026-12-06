package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
	"gossipgrid/internal/telemetry"
)

// Incremental telemetry collection tests for the PUBLIC API (Milestone
// 6B Stage 2). These drive the real HTTP handler, the real aggregator, and
// REAL telemetry.Recorder instances: every gap, eviction, and
// stream-restart state is produced by the recorder's actual behavior —
// never by injecting fixture page flags. The remote "peers" are a thin
// transport shim that delegates to per-pod real recorders (the mTLS wire
// itself is covered end-to-end in internal/peertls).

var telEventCounter atomic.Uint64

// telUUID returns a deterministic canonical UUID (8-4-4-4-12 lowercase
// hex) for test event recording.
func telUUID(n int) string {
	return fmt.Sprintf("019b%04x-0000-7000-8000-%012x", n, n)
}

// recordTelEvents records n real gossip_inbound/inserted events on rec,
// each with a unique canonical message ID.
func recordTelEvents(t *testing.T, rec *telemetry.Recorder, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		id := telUUID(int(telEventCounter.Add(1)))
		rec.RecordGossipInbound(id, "gossipgrid-0", telemetry.OutcomeInserted, "")
	}
}

func newRealTelRecorder(t *testing.T, nodeID string, capacity int) *telemetry.Recorder {
	t.Helper()
	rec, err := telemetry.NewRecorder(nodeID, telemetry.Config{Enabled: true, Capacity: capacity})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return rec
}

func telSeqs(page *telemetry.Page) []uint64 {
	seqs := make([]uint64, 0, len(page.Events))
	for i := range page.Events {
		seqs = append(seqs, page.Events[i].Seq)
	}
	return seqs
}

// assertTelSeqRange verifies the page carries exactly seqs from..to,
// oldest-first, contiguous.
func assertTelSeqRange(t *testing.T, page *telemetry.Page, from, to uint64) {
	t.Helper()
	if page == nil {
		t.Fatalf("nil page; want seqs %d..%d", from, to)
	}
	if uint64(len(page.Events)) != to-from+1 {
		t.Fatalf("page carries %d events (seqs %v), want %d (%d..%d)", len(page.Events), telSeqs(page), to-from+1, from, to)
	}
	for i, s := range telSeqs(page) {
		if s != from+uint64(i) {
			t.Fatalf("page seqs %v are not contiguous %d..%d", telSeqs(page), from, to)
		}
	}
}

// recorderHolder is a swappable local recorder reference: swapping in a
// fresh recorder is a REAL stream restart (new stream identity), exactly
// as a process restart produces.
type recorderHolder struct {
	mu  sync.Mutex
	rec *telemetry.Recorder
}

func (h *recorderHolder) swap(r *telemetry.Recorder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rec = r
}

// page is the localTelemetry closure target: the real cursor read.
func (h *recorderHolder) page(afterSeq uint64, streamID string, limit int) telemetry.Page {
	h.mu.Lock()
	rec := h.rec
	h.mu.Unlock()
	return rec.EventsAfter(streamID, afterSeq, limit)
}

// telCursorRecord is what a remote peer query received on the wire.
type telCursorRecord struct {
	after  uint64
	stream string
	dial   string
	limit  int
}

// realTelPeers is the remote transport shim: it resolves each expected
// identity to a REAL recorder and performs the real cursor read on it.
// It records every call so tests can prove which cursors and destinations
// were used (destinations always from discovery, never from cursors).
type realTelPeers struct {
	mu      sync.Mutex
	recs    map[string]*telemetry.Recorder
	errs    map[string]error
	cursors map[string]telCursorRecord
	calls   map[string]int
}

func newRealTelPeers() *realTelPeers {
	return &realTelPeers{
		recs:    make(map[string]*telemetry.Recorder),
		errs:    make(map[string]error),
		cursors: make(map[string]telCursorRecord),
		calls:   make(map[string]int),
	}
}

func (p *realTelPeers) setRecorder(pod string, rec *telemetry.Recorder) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recs[pod] = rec
}

func (p *realTelPeers) setError(pod string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.errs[pod] = err
}

func (p *realTelPeers) callCount(pod string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[pod]
}

func (p *realTelPeers) lastCursor(pod string) telCursorRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cursors[pod]
}

func (p *realTelPeers) query(_ context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error) {
	pod := podKey(expectedIdentity)
	p.mu.Lock()
	p.calls[pod]++
	p.cursors[pod] = telCursorRecord{after: afterSeq, stream: streamID, dial: dialAddr, limit: limit}
	err := p.errs[pod]
	rec := p.recs[pod]
	p.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, peertls.NewPeerTransportError(expectedIdentity, "no recorder", errors.New("simulated unavailable member"))
	}
	page := rec.EventsAfter(streamID, afterSeq, limit)
	return &page, nil
}

// newTelHTTPServer serves the real public handler WITHOUT auth (auth is
// disabled when no provider is configured — the same semantics the
// endpoint documents), so tests can exercise the wire contract directly.
func newTelHTTPServer(t *testing.T, nodeID string, agg *TelemetryAggregator) *httptest.Server {
	t.Helper()
	st, err := store.New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	h := NewHandler(Config{
		Node:                server.Node{ID: nodeID},
		Store:               st,
		TelemetryAggregator: agg,
	})
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.Close()
		_ = st.Close()
	})
	return srv
}

// getTelStatus performs GET /api/telemetry?query and returns the HTTP
// status plus the decoded view (decoding is best-effort for error cases).
func getTelStatus(t *testing.T, srv *httptest.Server, query string) (int, TelemetryView) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/api/telemetry"+query, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext GET /api/telemetry%s: %v", query, err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/telemetry%s: %v", query, err)
	}
	defer func() { _ = res.Body.Close() }()
	var view TelemetryView
	_ = json.NewDecoder(res.Body).Decode(&view)
	return res.StatusCode, view
}

// findTelRow returns the replica row for the identity, or nil (a
// non-fatal lookup for membership-change assertions).
func findTelRow(view *TelemetryView, identity string) *TelemetryReplicaView {
	for i := range view.Replicas {
		if view.Replicas[i].Identity == identity {
			return &view.Replicas[i]
		}
	}
	return nil
}

// cursorQuery builds the repeatable `after` cursor parameter string from
// an identity-keyed cursor map (the browser's per-source-stream state).
func cursorQuery(cursors map[string][2]string) string {
	ids := make([]string, 0, len(cursors))
	for id := range cursors {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "&after=%s:%s:%s", id, cursors[id][0], cursors[id][1])
	}
	return b.String()
}

// browserCursors extracts the identity-keyed cursor map a browser would
// retain from a telemetry response: per SOURCE replica, the observed
// stream identity and the last collected sequence.
func browserCursors(t *testing.T, view TelemetryView) map[string][2]string {
	t.Helper()
	cursors := make(map[string][2]string)
	for i := range view.Replicas {
		rv := &view.Replicas[i]
		if rv.Telemetry == nil {
			continue
		}
		last := fmt.Sprintf("%d", rv.Telemetry.LastSeq)
		cursors[rv.Identity] = [2]string{rv.Telemetry.StreamID, last}
	}
	return cursors
}

// TestTelemetryHTTP_IncrementalMoreThanOnePageBetweenPolls is the public
// API regression for the required scenario: a replica records MORE events
// between two polls than fit in one response page, and the retained
// intervening history is proven retrievable through bounded catch-up over
// the real handler.
func TestTelemetryHTTP_IncrementalMoreThanOnePageBetweenPolls(t *testing.T) {
	rec0 := newRealTelRecorder(t, "gossipgrid-0", 64)
	rec1 := newRealTelRecorder(t, "gossipgrid-1", 64)
	peers := newRealTelPeers()
	peers.setRecorder("gossipgrid-1", rec1)

	holder := &recorderHolder{rec: rec0}
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		holder.page,
		func() ClusterViewDiscovery {
			return testDiscovery([]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"})
		},
		peers.query, testSuffix, true, nil,
	)
	srv := newTelHTTPServer(t, "gossipgrid-0", agg)

	// Poll 1 (snapshot, no cursor): the browser learns the local stream.
	recordTelEvents(t, rec0, 5)
	status, view := getTelStatus(t, srv, "?limit=10")
	if status != http.StatusOK {
		t.Fatalf("poll 1 status = %d, want 200", status)
	}
	local := telReplicaFor(t, &view, "gossipgrid-0")
	if local.Telemetry == nil || local.Telemetry.Count != 5 || local.Telemetry.LastSeq != 5 {
		t.Fatalf("poll 1 local page = %+v; want 5 events up to seq 5", local.Telemetry)
	}
	stream := local.Telemetry.StreamID

	// BETWEEN the polls the replica records 25 more events — more than the
	// 10-event page bound. All are retained.
	recordTelEvents(t, rec0, 25)

	// Poll 2 with the cursor: the local row must carry events 6..15 (the
	// FIRST retained page after the cursor), never the newest 10.
	status, view = getTelStatus(t, srv, "?limit=10&after=gossipgrid-0:"+stream+":5")
	if status != http.StatusOK {
		t.Fatalf("poll 2 status = %d, want 200", status)
	}
	local = telReplicaFor(t, &view, "gossipgrid-0")
	page := local.Telemetry
	assertTelSeqRange(t, page, 6, 15)
	if !page.HasMore || page.NextSeq != 15 {
		t.Errorf("poll 2: hasMore=%v nextSeq=%d; want true/15", page.HasMore, page.NextSeq)
	}
	if page.GapBeforeCursor || page.StreamRestarted {
		t.Errorf("poll 2 over fully retained history must report no gap/restart: %+v", page)
	}
	// The retained range is reported even when the page is a slice — a
	// truncated page never implies complete history.
	if page.FirstSeq != 1 || page.LastSeq != 30 || page.Count != 30 {
		t.Errorf("retained range = %d..%d count=%d; want 1..30 count=30", page.FirstSeq, page.LastSeq, page.Count)
	}

	// Bounded catch-up: follow NextSeq across polls until HasMore clears.
	collected := telSeqs(page)
	after := page.NextSeq
	for polls := 0; page.HasMore; polls++ {
		if polls > 5 {
			t.Fatal("bounded catch-up did not converge")
		}
		_, view = getTelStatus(t, srv, fmt.Sprintf("?limit=10&after=gossipgrid-0:%s:%d", stream, after))
		page = telReplicaFor(t, &view, "gossipgrid-0").Telemetry
		if page.GapBeforeCursor {
			t.Fatal("catch-up over retained history must never report a gap")
		}
		collected = append(collected, telSeqs(page)...)
		after = page.NextSeq
	}

	// The union of pages is EXACTLY the 25 intervening events (6..30),
	// each retrieved once, in stream order.
	if len(collected) != 25 {
		t.Fatalf("catch-up collected %d events, want 25", len(collected))
	}
	for i, s := range collected {
		if s != uint64(6+i) {
			t.Fatalf("catch-up seqs diverge at index %d: got %d, want %d (full: %v)", i, s, 6+i, collected)
		}
	}
	// The remote row was polled as a snapshot (no cursor for it).
	if c := peers.lastCursor("gossipgrid-1"); c.after != 0 || c.stream != "" {
		t.Errorf("remote row without a cursor must be a snapshot read, got %+v", c)
	}
}

// TestTelemetryHTTP_CursorBoundsAndValidation covers the HTTP boundary of
// the incremental contract: bounded cursor count, bounded identity and
// stream representations, bounded sequence representation, and the
// discovery-only destination rule.
func TestTelemetryHTTP_CursorBoundsAndValidation(t *testing.T) {
	rec1 := newRealTelRecorder(t, "gossipgrid-1", 64)
	peers := newRealTelPeers()
	peers.setRecorder("gossipgrid-1", rec1)
	recordTelEvents(t, rec1, 2)

	holder := &recorderHolder{rec: newRealTelRecorder(t, "gossipgrid-0", 64)}
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		holder.page,
		func() ClusterViewDiscovery {
			return testDiscovery([]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"})
		},
		peers.query, testSuffix, true, nil,
	)
	srv := newTelHTTPServer(t, "gossipgrid-0", agg)

	_, view := getTelStatus(t, srv, "")
	stream1 := telReplicaFor(t, &view, "gossipgrid-1").Telemetry.StreamID

	tooMany := ""
	for i := 0; i <= maxWebTelemetryCursors; i++ {
		tooMany += "&after=gossipgrid-1::1"
	}
	invalid := []string{
		"?after=gossipgrid-1:stream:notanumber",                 // sequence representation
		"?after=gossipgrid-1:twofields",                         // wrong field count
		"?after=a:b:c:d",                                        // wrong field count
		"?after=:stream:5",                                      // empty identity
		"?after=gossipgrid-1:" + strings.Repeat("s", 65) + ":5", // oversized stream identity
		"?after=gossipgrid-1::18446744073709551616",             // beyond uint64
		"?after=" + strings.Repeat("i", 254) + ":stream:5",      // oversized identity
		"?" + tooMany,                                           // over the cursor count bound
	}
	for _, q := range invalid {
		status, _ := getTelStatus(t, srv, q)
		if status != http.StatusBadRequest {
			t.Errorf("query %q: status = %d, want 400 (bounded, honest rejection)", q, status)
		}
	}

	// A cursor for an identity OUTSIDE the membership is ignored: no
	// destination is ever derived from cursor material.
	status, _ := getTelStatus(t, srv, "?after=gossipgrid-9::5")
	if status != http.StatusOK {
		t.Fatalf("unknown-identity cursor: status = %d, want 200 (ignored, not an error)", status)
	}
	if peers.callCount("gossipgrid-9") != 0 {
		t.Error("a cursor must never create a destination for an identity outside the authorized discovery")
	}
	if c := peers.lastCursor("gossipgrid-1"); c.after != 0 || c.stream != "" {
		t.Errorf("unknown-identity cursor leaked into another row's read: %+v", c)
	}

	// A valid cursor is applied to the source row, and the destination is
	// the discovery-provided dial address (never request material).
	status, _ = getTelStatus(t, srv, "?after=gossipgrid-1:"+stream1+":1")
	if status != http.StatusOK {
		t.Fatalf("valid cursor: status = %d, want 200", status)
	}
	c := peers.lastCursor("gossipgrid-1")
	if c.after != 1 || c.stream != stream1 {
		t.Errorf("peer received cursor after=%d stream=%q; want after=1 stream=%q", c.after, c.stream, stream1)
	}
	if c.dial != "gossipgrid-1:8443" {
		t.Errorf("destination = %q, want the discovery-provided address", c.dial)
	}
}

// TestTelemetryHTTP_TrueEvictionSurfaced verifies that a REAL capacity
// eviction (small ring overwritten by sustained recording) is exposed
// explicitly through the public API — never silently as complete history.
func TestTelemetryHTTP_TrueEvictionSurfaced(t *testing.T) {
	// Capacity 8: recording 20 events truly evicts 12 by rolling retention.
	rec0 := newRealTelRecorder(t, "gossipgrid-0", 8)
	peers := newRealTelPeers()
	holder := &recorderHolder{rec: rec0}
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		holder.page,
		func() ClusterViewDiscovery { return testDiscovery([]string{"gossipgrid-0"}) },
		peers.query, testSuffix, false, nil,
	)
	srv := newTelHTTPServer(t, "gossipgrid-0", agg)

	recordTelEvents(t, rec0, 20)

	// Snapshot: the page never implies completeness (8 retained > 5 bound).
	_, view := getTelStatus(t, srv, "?limit=5")
	local := telReplicaFor(t, &view, "gossipgrid-0")
	if local.Telemetry == nil || !local.Telemetry.HasMore || local.Telemetry.Count != 8 || local.Telemetry.LastSeq != 20 {
		t.Fatalf("snapshot = %+v; want hasMore count=8 lastSeq=20", local.Telemetry)
	}
	stream := local.Telemetry.StreamID

	// A stale cursor predating the evicted window: the gap AND the
	// capacity-eviction accounting must both be explicit.
	_, view = getTelStatus(t, srv, "?limit=50&after=gossipgrid-0:"+stream+":2")
	page := telReplicaFor(t, &view, "gossipgrid-0").Telemetry
	if !page.GapBeforeCursor {
		t.Error("a cursor predating evicted history must report gap_before_cursor")
	}
	assertTelSeqRange(t, page, 13, 20)
	if page.Counters.EvictedCapacity != 12 {
		t.Errorf("evicted_capacity = %d, want 12 (true eviction accounting)", page.Counters.EvictedCapacity)
	}
	if page.Counters.EvictedAge != 0 {
		t.Errorf("evicted_age = %d, want 0 (capacity and age evictions stay distinct)", page.Counters.EvictedAge)
	}

	// A cursor immediately preceding the oldest retained event is not a gap.
	_, view = getTelStatus(t, srv, "?limit=50&after=gossipgrid-0:"+stream+":12")
	page = telReplicaFor(t, &view, "gossipgrid-0").Telemetry
	if page.GapBeforeCursor {
		t.Error("a cursor at FirstSeq-1 must not report a gap")
	}
	assertTelSeqRange(t, page, 13, 20)
}

// TestTelemetryHTTP_StreamRestartRealRecorder verifies REAL stream
// restarts (local recorder swap and remote recorder swap): a cursor from
// the previous stream is reported as restarted, never continued.
func TestTelemetryHTTP_StreamRestartRealRecorder(t *testing.T) {
	rec0a := newRealTelRecorder(t, "gossipgrid-0", 64)
	rec1a := newRealTelRecorder(t, "gossipgrid-1", 64)
	peers := newRealTelPeers()
	peers.setRecorder("gossipgrid-1", rec1a)

	holder := &recorderHolder{rec: rec0a}
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		holder.page,
		func() ClusterViewDiscovery {
			return testDiscovery([]string{"gossipgrid-0", "gossipgrid-1"},
				ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"})
		},
		peers.query, testSuffix, true, nil,
	)
	srv := newTelHTTPServer(t, "gossipgrid-0", agg)

	recordTelEvents(t, rec0a, 3)
	recordTelEvents(t, rec1a, 3)
	_, view := getTelStatus(t, srv, "")
	localStream := telReplicaFor(t, &view, "gossipgrid-0").Telemetry.StreamID
	remoteStream := telReplicaFor(t, &view, "gossipgrid-1").Telemetry.StreamID

	// REAL restarts on both sides: fresh recorders (new stream identities).
	rec0b := newRealTelRecorder(t, "gossipgrid-0", 64)
	rec1b := newRealTelRecorder(t, "gossipgrid-1", 64)
	holder.swap(rec0b)
	peers.setRecorder("gossipgrid-1", rec1b)
	recordTelEvents(t, rec0b, 2)
	recordTelEvents(t, rec1b, 2)

	// Old cursors must report the restart explicitly, with no events.
	q := "?after=gossipgrid-0:" + localStream + ":3&after=gossipgrid-1:" + remoteStream + ":3"
	_, view = getTelStatus(t, srv, q)
	for _, id := range []string{"gossipgrid-0", "gossipgrid-1"} {
		page := telReplicaFor(t, &view, id).Telemetry
		if page == nil || !page.StreamRestarted {
			t.Errorf("row %s: a previous-stream cursor must report stream_restarted, got %+v", id, page)
			continue
		}
		if len(page.Events) != 0 {
			t.Errorf("row %s: a restarted stream must never continue with old events", id)
		}
		if id == "gossipgrid-0" && page.StreamID == localStream {
			t.Error("row gossipgrid-0: must report the NEW stream identity")
		}
	}

	// Fresh snapshots observe the new streams; incremental collection
	// resumes cleanly on them.
	_, view = getTelStatus(t, srv, "")
	newLocal := telReplicaFor(t, &view, "gossipgrid-0").Telemetry
	if newLocal.StreamID == localStream || newLocal.Count != 2 || newLocal.LastSeq != 2 {
		t.Errorf("local snapshot = %+v; want the new stream with 2 events", newLocal)
	}
	_, view = getTelStatus(t, srv, "?after=gossipgrid-0:"+newLocal.StreamID+":2")
	page := telReplicaFor(t, &view, "gossipgrid-0").Telemetry
	if page.StreamRestarted || page.GapBeforeCursor || len(page.Events) != 0 {
		t.Errorf("a cursor at the new stream's tip must be empty without gap/restart, got %+v", page)
	}
}

// discFor builds a discovery snapshot with an explicit local identity
// (two different serving replicas observe the same cluster with different
// local members).
func discFor(localID string, expected []string, discovered ...ClusterViewPeer) ClusterViewDiscovery {
	d := testDiscovery(expected, discovered...)
	d.LocalNodeID = localID
	return d
}

// TestTelemetryHTTP_IdentityKeyedCursorsAcrossServingReplicas covers the
// Kubernetes load-balancer observer change: the browser's cursors are
// keyed by SOURCE stream identity, so a cursor map collected from one
// serving web replica works unchanged against another — including the
// cursor for the OTHER replica's local stream, which becomes a remote
// source. No server holds cursor state.
func TestTelemetryHTTP_IdentityKeyedCursorsAcrossServingReplicas(t *testing.T) {
	recA := newRealTelRecorder(t, "gossipgrid-0", 64)
	recB := newRealTelRecorder(t, "gossipgrid-1", 64)
	recC := newRealTelRecorder(t, "gossipgrid-2", 64)
	peers := newRealTelPeers()
	peers.setRecorder("gossipgrid-0", recA)
	peers.setRecorder("gossipgrid-1", recB)
	peers.setRecorder("gossipgrid-2", recC)

	newAggFor := func(localNodeID string, rec *telemetry.Recorder, disc ClusterViewDiscovery) *TelemetryAggregator {
		holder := &recorderHolder{rec: rec}
		return NewTelemetryAggregator(
			localNodeID,
			holder.page,
			func() ClusterViewDiscovery { return disc },
			peers.query, testSuffix, true, nil,
		)
	}

	discA := discFor("gossipgrid-0", []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)
	discB := discFor("gossipgrid-1", []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-0", DialAddr: "gossipgrid-0:8443", PodIdentity: "gossipgrid-0"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)
	srvA := newTelHTTPServer(t, "gossipgrid-0", newAggFor("gossipgrid-0", recA, discA))
	srvB := newTelHTTPServer(t, "gossipgrid-1", newAggFor("gossipgrid-1", recB, discB))

	// Initial state and the browser's first poll against serving replica A.
	recordTelEvents(t, recA, 4)
	recordTelEvents(t, recB, 3)
	recordTelEvents(t, recC, 2)
	_, viewA := getTelStatus(t, srvA, "?limit=10")
	cursors := browserCursors(t, viewA)
	if len(cursors) != 3 {
		t.Fatalf("browser cursors = %d rows, want 3", len(cursors))
	}

	// Events are recorded on ALL sources between the polls.
	recordTelEvents(t, recA, 2) // seqs 5..6
	recordTelEvents(t, recB, 5) // seqs 4..8
	recordTelEvents(t, recC, 3) // seqs 3..5

	// The LB now routes to serving replica B. The SAME identity-keyed
	// cursor map is resent unchanged (the server holds no cursor state).
	_, viewB := getTelStatus(t, srvB, "?limit=10"+cursorQuery(cursors))

	// B's local row (gossipgrid-1) continues ITS OWN stream incrementally.
	assertTelSeqRange(t, telReplicaFor(t, &viewB, "gossipgrid-1").Telemetry, 4, 8)
	// B's remote row for gossipgrid-0 continues A's stream — the cursor
	// follows the SOURCE stream across serving replicas.
	assertTelSeqRange(t, telReplicaFor(t, &viewB, "gossipgrid-0").Telemetry, 5, 6)
	// B's remote row for gossipgrid-2 continues its own stream.
	assertTelSeqRange(t, telReplicaFor(t, &viewB, "gossipgrid-2").Telemetry, 3, 5)

	// No row reports a gap or a restart: every source stream was intact.
	for i := range viewB.Replicas {
		page := viewB.Replicas[i].Telemetry
		if page == nil || page.GapBeforeCursor || page.StreamRestarted {
			t.Errorf("row %s: unexpected gap/restart state: %+v", viewB.Replicas[i].Identity, page)
		}
	}
	// Every destination used the discovery-provided address.
	for _, pod := range []string{"gossipgrid-0", "gossipgrid-2"} {
		if d := peers.lastCursor(pod).dial; !strings.HasPrefix(d, pod+":") {
			t.Errorf("pod %s destination %q does not come from discovery", pod, d)
		}
	}
}

// TestTelemetryHTTP_MembershipChangeAndUnavailableMember covers the
// remaining observer-change cases through the public API: a member that
// disappears leaves its cursor harmlessly ignored (no row, no request), a
// newly discovered member starts with a snapshot, and an unavailable
// member yields an explicit outcome that does NOT consume the browser's
// cursor (recovery continues exactly where the last successful poll left
// off).
func TestTelemetryHTTP_MembershipChangeAndUnavailableMember(t *testing.T) {
	rec1 := newRealTelRecorder(t, "gossipgrid-1", 64)
	rec2 := newRealTelRecorder(t, "gossipgrid-2", 64)
	rec3 := newRealTelRecorder(t, "gossipgrid-3", 64)
	peers := newRealTelPeers()
	peers.setRecorder("gossipgrid-1", rec1)
	peers.setRecorder("gossipgrid-2", rec2)
	peers.setRecorder("gossipgrid-3", rec3)

	var mu sync.Mutex
	curDisc := testDiscovery([]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)
	holder := &recorderHolder{rec: newRealTelRecorder(t, "gossipgrid-0", 64)}
	agg := NewTelemetryAggregator(
		"gossipgrid-0",
		holder.page,
		func() ClusterViewDiscovery {
			mu.Lock()
			defer mu.Unlock()
			return curDisc
		},
		peers.query, testSuffix, true, nil,
	)
	srv := newTelHTTPServer(t, "gossipgrid-0", agg)

	// Poll 1: establish cursors for gossipgrid-1 and gossipgrid-2.
	recordTelEvents(t, rec1, 2)
	recordTelEvents(t, rec2, 1)
	_, view := getTelStatus(t, srv, "")
	cursors := browserCursors(t, view)

	// More events on gossipgrid-1 between the polls.
	recordTelEvents(t, rec1, 3) // seqs 3..5

	// OBSERVER CHANGE: gossipgrid-2 disappears, gossipgrid-3 appears.
	mu.Lock()
	curDisc = testDiscovery([]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-3"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-3", DialAddr: "gossipgrid-3:8443", PodIdentity: "gossipgrid-3"},
	)
	mu.Unlock()
	recordTelEvents(t, rec3, 1)

	// Poll 2: the SAME browser cursor map (including the now-gone
	// gossipgrid-2) is resent unchanged.
	beforeG2 := peers.callCount("gossipgrid-2")
	_, view = getTelStatus(t, srv, "?"+cursorQuery(cursors))
	assertTelSeqRange(t, telReplicaFor(t, &view, "gossipgrid-1").Telemetry, 3, 5)
	// The disappeared member has no row and its cursor triggered NO
	// request: cursors never create destinations.
	if findTelRow(&view, "gossipgrid-2") != nil {
		t.Error("a disappeared member must not keep a row")
	}
	if peers.callCount("gossipgrid-2") != beforeG2 {
		t.Error("a cursor for a member outside the membership must never trigger a request")
	}
	// The new member starts with a snapshot (no cursor for it).
	g3 := telReplicaFor(t, &view, "gossipgrid-3")
	assertTelSeqRange(t, g3.Telemetry, 1, 1)
	if c := peers.lastCursor("gossipgrid-3"); c.after != 0 || c.stream != "" {
		t.Errorf("new member must be read as a snapshot, got %+v", c)
	}
	// The browser advances its gossipgrid-1 cursor from the successful poll.
	g1Page := telReplicaFor(t, &view, "gossipgrid-1").Telemetry
	cursors["gossipgrid-1"] = [2]string{g1Page.StreamID, fmt.Sprintf("%d", g1Page.LastSeq)}
	cursor := cursors["gossipgrid-1"]

	// UNAVAILABLE MEMBER: gossipgrid-1 goes down; the row must be an
	// explicit failure with no fabricated page.
	peers.setError("gossipgrid-1", peertls.NewPeerTransportError(
		"gossipgrid-1."+testSuffix, "network", errors.New("simulated member unavailable")))
	recordTelEvents(t, rec1, 1) // seq 6 recorded while unavailable
	_, view = getTelStatus(t, srv, "?after=gossipgrid-1:"+cursor[0]+":"+cursor[1])
	g1 := telReplicaFor(t, &view, "gossipgrid-1")
	if g1.ObservationOutcome != outcomeUnreachable {
		t.Errorf("unavailable member outcome = %q, want unreachable", g1.ObservationOutcome)
	}
	if g1.Telemetry != nil {
		t.Error("an unavailable member must never carry a fabricated page")
	}
	if !view.PartialAggregation {
		t.Error("an unavailable member must mark the aggregation partial")
	}

	// RECOVERY with the SAME cursor: the failure did not consume it, so
	// incremental collection resumes exactly where the last successful
	// poll left off (only the event recorded during the outage arrives).
	peers.setError("gossipgrid-1", nil)
	_, view = getTelStatus(t, srv, "?after=gossipgrid-1:"+cursor[0]+":"+cursor[1])
	assertTelSeqRange(t, telReplicaFor(t, &view, "gossipgrid-1").Telemetry, 6, 6)
	if c := peers.lastCursor("gossipgrid-1"); c.after == 0 {
		t.Error("recovery poll must reuse the browser's cursor, not fall back to a snapshot")
	}
}
