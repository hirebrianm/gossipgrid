package peertls

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Defensive remote page validation regressions (Milestone 6B Stage 2,
// section 5). GetTelemetry must never trust a decoded page merely because
// it parses and passes the envelope check: every documented page invariant
// is re-verified client-side, and incompatible observations are rejected
// with the existing typed classification (PeerAckError) — without ever
// exposing the raw peer response body.
//
// Each test serves a hand-crafted page over real mTLS from a server whose
// certificate identity the client expects, so the rejection is proven to
// come from the page validation itself (not from the transport or
// identity layers).

// secretBodyMarker is embedded in every crafted page; the client's error
// text must NEVER contain it (raw peer response bodies are never exposed).
const secretBodyMarker = "SECRET-PEER-BODY-MARKER-9f3a"

// craftedTelStream is the stream identity used by the crafted pages.
const craftedTelStream = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// telPageBase returns a JSON object describing a minimal, fully valid
// telemetry page (one retained gossip_inbound/inserted event at seq 1).
// The mutate callback lets each test introduce exactly one violation.
func telPageBase(mutate func(map[string]any)) string {
	page := map[string]any{
		"enabled":   true,
		"stream_id": craftedTelStream,
		"node_id":   "gossipgrid-1",
		"events": []any{
			map[string]any{
				"kind":       "gossip_inbound",
				"outcome":    "inserted",
				"message_id": validID(),
				"seq":        1,
				"timestamp":  "2026-12-05T00:00:00Z",
				"stream_id":  craftedTelStream,
				"node_id":    "gossipgrid-1",
				"reason":     secretBodyMarker,
			},
		},
		"first_seq": 1,
		"last_seq":  1,
		"count":     1,
		"capacity":  100,
	}
	if mutate != nil {
		mutate(page)
	}
	out, err := json.Marshal(page)
	if err != nil {
		panic(err)
	}
	return string(out)
}

// startRawTelServer serves the given raw body (HTTP 200, JSON) from an
// mTLS listener whose certificate identity is gossipgrid-1.<testSuffix>,
// so the client's transport and identity checks pass and ONLY the page
// content can cause a rejection.
func startRawTelServer(t *testing.T, ca *testCA, body string) (addr string, stop func()) {
	t.Helper()
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgr := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	cfg := mgr.TLSConfigForServer()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	})}
	go func() {
		_ = srv.Serve(listener)
	}()
	return listener.Addr().String(), func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
}

// expectPageRejection asserts that GetTelemetry rejects the served page
// with a PeerAckError that never exposes the raw body content.
func expectPageRejection(t *testing.T, node *messageTestNode, addr, label string, limit int, afterSeq uint64, streamID string) {
	t.Helper()
	_, err := node.client.GetTelemetry(context.Background(), addr, "gossipgrid-1."+testSuffix, limit, afterSeq, streamID)
	if err == nil {
		t.Fatalf("%s: expected the page to be rejected, but GetTelemetry succeeded", label)
	}
	var ackErr *PeerAckError
	if !errors.As(err, &ackErr) {
		t.Fatalf("%s: error = %T (%v), want *PeerAckError", label, err, err)
	}
	if strings.Contains(err.Error(), secretBodyMarker) {
		t.Fatalf("%s: the raw peer response body leaked into the error: %v", label, err)
	}
}

// TestGetTelemetryRejectsPageExceedingRequestedLimit: a page carrying more
// events than the REQUESTED limit is incompatible (the endpoint promises
// at most the requested count), even though every event is individually
// valid.
func TestGetTelemetryRejectsPageExceedingRequestedLimit(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	body := telPageBase(func(p map[string]any) {
		ev := p["events"].([]any)[0].(map[string]any)
		ev2 := map[string]any{}
		for k, v := range ev {
			ev2[k] = v
		}
		ev2["seq"] = 2
		ev3 := map[string]any{}
		for k, v := range ev {
			ev3[k] = v
		}
		ev3["seq"] = 3
		p["events"] = []any{ev, ev2, ev3}
		p["first_seq"] = 1
		p["last_seq"] = 3
		p["count"] = 3
	})
	addr, stop := startRawTelServer(t, ca, body)
	defer stop()

	// The request asks for 2 events; the page carries 3.
	expectPageRejection(t, nodeA, addr, "exceeding requested limit", 2, 0, "")
	// The same page satisfies a request of 3.
	if _, err := nodeA.client.GetTelemetry(context.Background(), addr, "gossipgrid-1."+testSuffix, 3, 0, ""); err != nil {
		t.Fatalf("the same page must be accepted when the requested limit covers it: %v", err)
	}
}

// TestGetTelemetryRejectsInvalidEventEnums: events with an out-of-range
// kind or outcome (including the lower bound) are incompatible.
func TestGetTelemetryRejectsInvalidEventEnums(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label  string
		mutate func(map[string]any)
	}{
		{
			label: "unknown kind string",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["kind"] = "bogus_kind"
			},
		},
		{
			label: "out-of-range numeric kind",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["kind"] = 99
			},
		},
		{
			label: "negative numeric kind",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["kind"] = -1
			},
		},
		{
			label: "unknown outcome string",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["outcome"] = "bogus_outcome"
			},
		},
		{
			label: "message kind without a canonical message ID",
			mutate: func(p map[string]any) {
				ev := p["events"].([]any)[0].(map[string]any)
				ev["kind"] = "message_local"
				delete(ev, "message_id")
			},
		},
		{
			label: "non-canonical message ID",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["message_id"] = "not-a-canonical-uuid"
			},
		},
		{
			label: "negative aggregate count",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["counts"] = map[string]any{"inserted": -5}
			},
		},
	}
	for _, tc := range cases {
		addr, stop := startRawTelServer(t, ca, telPageBase(tc.mutate))
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsSequenceViolations: events must be oldest-first
// with strictly ascending sequences, and a cursor request never returns
// events at or before the cursor.
func TestGetTelemetryRejectsSequenceViolations(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	// (1) Out-of-order sequences within the page.
	body := telPageBase(func(p map[string]any) {
		ev := p["events"].([]any)[0].(map[string]any)
		ev2 := map[string]any{}
		for k, v := range ev {
			ev2[k] = v
		}
		ev2["seq"] = 5
		p["events"] = []any{ev2, ev} // seq 5 before seq 1: not ascending
		p["first_seq"] = 1
		p["last_seq"] = 5
		p["count"] = 2
	})
	addr, stop := startRawTelServer(t, ca, body)
	expectPageRejection(t, nodeA, addr, "non-ascending sequences", 10, 0, "")
	stop()

	// (2) An event at or before the requested cursor.
	body = telPageBase(nil) // one valid event at seq 1
	addr, stop = startRawTelServer(t, ca, body)
	expectPageRejection(t, nodeA, addr, "event at or before the cursor", 10, 10, "")
	stop()
}

// TestGetTelemetryRejectsStreamInconsistency: a requested stream either
// matches the served page or is explicitly reported as restarted; a
// restarted stream never carries events.
func TestGetTelemetryRejectsStreamInconsistency(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	// (1) The page serves a DIFFERENT stream than requested, without a
	// restart report.
	body := telPageBase(nil)
	addr, stop := startRawTelServer(t, ca, body)
	expectPageRejection(t, nodeA, addr, "stream mismatch without restart report", 10, 0, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	stop()

	// (2) The page reports a restart BUT carries events (a previous
	// stream can never be continued).
	body = telPageBase(func(p map[string]any) {
		p["stream_restarted"] = true
	})
	addr, stop = startRawTelServer(t, ca, body)
	expectPageRejection(t, nodeA, addr, "restarted stream carrying events", 10, 0, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	stop()

	// (3) A page with no stream identity at all.
	body = telPageBase(func(p map[string]any) {
		p["stream_id"] = ""
	})
	addr, stop = startRawTelServer(t, ca, body)
	expectPageRejection(t, nodeA, addr, "missing stream identity", 10, 0, "")
	stop()
}

// TestGetTelemetryRejectsRangeAndContinuationInconsistency: the retained
// range, retained count, and continuation cursor must be consistent with
// the returned events.
func TestGetTelemetryRejectsRangeAndContinuationInconsistency(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label  string
		mutate func(map[string]any)
	}{
		{
			label: "events without a retained range",
			mutate: func(p map[string]any) {
				delete(p, "first_seq")
				delete(p, "last_seq")
			},
		},
		{
			label: "event older than the retained range",
			mutate: func(p map[string]any) {
				p["first_seq"] = 50
				p["last_seq"] = 60
				p["count"] = 11
			},
		},
		{
			label: "event newer than the retained range",
			mutate: func(p map[string]any) {
				p["first_seq"] = 1
				p["last_seq"] = 1
				p["count"] = 1
				p["events"].([]any)[0].(map[string]any)["seq"] = 9
			},
		},
		{
			label: "retained count exceeding ring capacity",
			mutate: func(p map[string]any) {
				p["count"] = 200
				p["capacity"] = 100
			},
		},
		{
			label: "negative retained count",
			mutate: func(p map[string]any) {
				p["count"] = -1
			},
		},
		{
			label: "retained range without retained events",
			mutate: func(p map[string]any) {
				p["events"] = []any{}
				p["count"] = 0
				// first_seq/last_seq stay 1/1: a range with no retention.
			},
		},
		{
			label: "continuation cursor inconsistent with events",
			mutate: func(p map[string]any) {
				p["has_more"] = true
				p["next_seq"] = 99
			},
		},
	}
	for _, tc := range cases {
		addr, stop := startRawTelServer(t, ca, telPageBase(tc.mutate))
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsIdentityViolations: every event must belong to
// the page's node AND stream, and the page's logical node identity must
// agree with the AUTHENTICATED peer identity (the mTLS certificate's
// logical identity, not the raw SAN).
func TestGetTelemetryRejectsIdentityViolations(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label  string
		mutate func(map[string]any)
	}{
		{
			label: "event from a different node",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["node_id"] = "gossipgrid-99"
			},
		},
		{
			label: "event with no node identity",
			mutate: func(p map[string]any) {
				delete(p["events"].([]any)[0].(map[string]any), "node_id")
			},
		},
		{
			label: "page node identity disagreeing with the authenticated peer",
			mutate: func(p map[string]any) {
				p["node_id"] = "gossipgrid-99"
				p["events"].([]any)[0].(map[string]any)["node_id"] = "gossipgrid-99"
			},
		},
		{
			label: "event from a different stream",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["stream_id"] = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			},
		},
	}
	for _, tc := range cases {
		addr, stop := startRawTelServer(t, ca, telPageBase(tc.mutate))
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsNonCanonicalStreamIdentity: the stream identity
// must be the canonical 32-lowercase-hex-character representation — not
// oversized, uppercase, or non-hex (the serving recorder's identity is
// 16 random bytes, hex-encoded, by construction).
func TestGetTelemetryRejectsNonCanonicalStreamIdentity(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	oversized := strings.Repeat("a", 1000)
	cases := []struct {
		label string
		id    string
	}{
		{label: "1,000-byte stream identity", id: oversized},
		{label: "uppercase hex stream identity", id: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
		{label: "non-hex stream identity", id: "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"},
		{label: "31-character stream identity", id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		{label: "33-character stream identity", id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	}
	for _, tc := range cases {
		body := telPageBase(func(p map[string]any) {
			p["stream_id"] = tc.id
			p["events"].([]any)[0].(map[string]any)["stream_id"] = tc.id
		})
		addr, stop := startRawTelServer(t, ca, body)
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsCapacityViolations: the reported configured
// capacity must lie within the documented bounds
// [telemetry.MinCapacity, telemetry.MaxCapacity] — negative (the review
// defect: Capacity=-1), zero, and above-MaxCapacity are incompatible. An
// honest disabled recorder still reports its real configured capacity and
// is covered by the acceptance regressions elsewhere.
func TestGetTelemetryRejectsCapacityViolations(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label    string
		capacity int
	}{
		{label: "negative capacity", capacity: -1},
		{label: "zero capacity", capacity: 0},
		{label: "capacity above the documented maximum", capacity: 8193},
	}
	for _, tc := range cases {
		body := telPageBase(func(p map[string]any) {
			p["capacity"] = tc.capacity
		})
		addr, stop := startRawTelServer(t, ca, body)
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsRetainedRangeInconsistency: a single retained
// event whose LastSeq claims 9,999 is incompatible — the retained window
// is contiguous by construction, so LastSeq-FirstSeq+1 must equal Count.
func TestGetTelemetryRejectsRetainedRangeInconsistency(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label  string
		mutate func(map[string]any)
	}{
		{
			label: "single event with a 9,999 LastSeq",
			mutate: func(p map[string]any) {
				p["last_seq"] = 9999
			},
		},
		{
			label: "retained range with a gap",
			mutate: func(p map[string]any) {
				ev := p["events"].([]any)[0].(map[string]any)
				ev2 := map[string]any{}
				for k, v := range ev {
					ev2[k] = v
				}
				ev2["seq"] = 4
				p["events"] = []any{ev, ev2} // seqs 1 and 4: not contiguous
				p["first_seq"] = 1
				p["last_seq"] = 4
				p["count"] = 2
			},
		},
		{
			label: "nonempty retained window reporting no range",
			mutate: func(p map[string]any) {
				p["first_seq"] = 0
				p["last_seq"] = 0
			},
		},
	}
	for _, tc := range cases {
		addr, stop := startRawTelServer(t, ca, telPageBase(tc.mutate))
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsIllegalKindOutcomeCombination: the kind/outcome
// pair must be one the documented instrumentation boundaries produce —
// message_local/acknowledged (the review defect example: a locally stored
// message has no remote acknowledgment) is incompatible even though both
// enum values are individually valid.
func TestGetTelemetryRejectsIllegalKindOutcomeCombination(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label   string
		kind    string
		outcome string
	}{
		{label: "message_local/acknowledged", kind: "message_local", outcome: "acknowledged"},
		{label: "message_local/inserted", kind: "message_local", outcome: "inserted"},
		{label: "gossip_delivery/stored", kind: "gossip_delivery", outcome: "stored"},
		{label: "lifecycle/committed", kind: "lifecycle", outcome: "committed"},
		{label: "initial_sync/transitioned", kind: "initial_sync", outcome: "transitioned"},
	}
	for _, tc := range cases {
		body := telPageBase(func(p map[string]any) {
			ev := p["events"].([]any)[0].(map[string]any)
			ev["kind"] = tc.kind
			ev["outcome"] = tc.outcome
			// message_local requires a canonical message ID; the others
			// ignore it. Keep the base fixture's ID in every case.
		})
		addr, stop := startRawTelServer(t, ca, body)
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsTimestampAndCounterViolations: every event must
// carry a record timestamp (the recorder stamps every event), and the
// per-kind counter map may only contain documented kind labels
// (fixed-cardinality counter keys).
func TestGetTelemetryRejectsTimestampAndCounterViolations(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	cases := []struct {
		label  string
		mutate func(map[string]any)
	}{
		{
			label: "event with no record timestamp",
			mutate: func(p map[string]any) {
				delete(p["events"].([]any)[0].(map[string]any), "timestamp")
			},
		},
		{
			label: "zero-valued record timestamp",
			mutate: func(p map[string]any) {
				p["events"].([]any)[0].(map[string]any)["timestamp"] = "0001-01-01T00:00:00Z"
			},
		},
		{
			label: "unknown per-kind counter key",
			mutate: func(p map[string]any) {
				p["counters"] = map[string]any{"by_kind": map[string]any{"bogus_kind": uint64(5)}}
			},
		},
		{
			label: "unknown-kind counter label",
			mutate: func(p map[string]any) {
				p["counters"] = map[string]any{"by_kind": map[string]any{"unknown": uint64(5)}}
			},
		},
	}
	for _, tc := range cases {
		addr, stop := startRawTelServer(t, ca, telPageBase(tc.mutate))
		expectPageRejection(t, nodeA, addr, tc.label, 10, 0, "")
		stop()
	}
}

// TestGetTelemetryRejectsIncrementalPageWithoutContinuation: an
// INCREMENTAL read (a stream was requested) truncated by the limit must
// carry the forward continuation cursor determined by the requested cursor
// and the advertised retained range — only a fresh snapshot may report
// more events without one.
func TestGetTelemetryRejectsIncrementalPageWithoutContinuation(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	// (1) An incremental read truncated by the limit (3 retained, limit 1)
	// whose page omits the continuation cursor: the expected window
	// determines a forward cursor at the first event, so the page is
	// incompatible.
	body := telPageBase(func(p map[string]any) {
		p["first_seq"] = 1
		p["last_seq"] = 3
		p["count"] = 3
		p["has_more"] = true // no next_seq: incremental truncation without a cursor
	})
	addr, stop := startRawTelServer(t, ca, body)
	defer stop()

	// Incremental request (stream established): rejected.
	expectPageRejection(t, nodeA, addr, "incremental page without continuation", 1, 0, craftedTelStream)

	// (2) A fresh snapshot request (no stream, no cursor) legitimately
	// reports HasMore WITHOUT a continuation cursor (the documented
	// snapshot semantics: trimmed older history is not forward-reachable).
	// The conforming snapshot page (2 retained, limit 1, newest event
	// returned) is accepted.
	snapBody := telPageBase(func(p map[string]any) {
		ev := p["events"].([]any)[0].(map[string]any)
		ev["seq"] = 2
		p["first_seq"] = 1
		p["last_seq"] = 2
		p["count"] = 2
		p["has_more"] = true
	})
	snapAddr, stopSnap := startRawTelServer(t, ca, snapBody)
	defer stopSnap()
	if _, err := nodeA.client.GetTelemetry(context.Background(), snapAddr, "gossipgrid-1."+testSuffix, 1, 0, ""); err != nil {
		t.Fatalf("a conforming fresh snapshot page with has_more must be accepted: %v", err)
	}
}

// TestGetTelemetryAcceptsContractConformingPage: the validation must not
// reject a page that conforms to the documented contract (regression
// against over-strict validation). The page is an INCREMENTAL zero-cursor
// read of an established stream, truncated by the limit: the expected
// window, continuation state, and gap state are exactly what the paging
// contract determines.
func TestGetTelemetryAcceptsContractConformingPage(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	// Three retained events; the established-stream zero-cursor read with
	// limit 2 returns the first two, truncated, with the documented
	// continuation cursor.
	body := telPageBase(func(p map[string]any) {
		ev := p["events"].([]any)[0].(map[string]any)
		ev2 := map[string]any{}
		for k, v := range ev {
			ev2[k] = v
		}
		ev2["seq"] = 2
		p["events"] = []any{ev, ev2}
		p["first_seq"] = 1
		p["last_seq"] = 3
		p["count"] = 3
		p["has_more"] = true
		p["next_seq"] = 2
	})
	addr, stop := startRawTelServer(t, ca, body)
	defer stop()

	page, err := nodeA.client.GetTelemetry(context.Background(), addr, "gossipgrid-1."+testSuffix, 2, 0, craftedTelStream)
	if err != nil {
		t.Fatalf("a contract-conforming page must be accepted: %v", err)
	}
	if len(page.Events) != 2 || page.NextSeq != 2 || !page.HasMore {
		t.Errorf("accepted page = %+v, want 2 events with continuation at seq 2", page)
	}
}
