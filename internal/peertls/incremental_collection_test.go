package peertls

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"gossipgrid/internal/telemetry"
)

// Incremental telemetry collection end-to-end regression (Milestone 6B
// Stage 2). Every test here drives the REAL production path: the real
// mTLS Client.GetTelemetry against a real authenticated peer listener
// serving a REAL telemetry.Recorder. Gap, eviction, and stream-restart
// states are produced by the recorder's actual behavior (capacity
// eviction, recorder replacement) — never by injecting fixture flags.

// recordTelEvents records n real gossip_inbound/inserted events on rec,
// each with a fresh canonical UUIDv7 message ID.
func recordTelEvents(t *testing.T, rec *telemetry.Recorder, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		id, err := uuid.NewV7()
		if err != nil {
			t.Fatalf("uuid.NewV7: %v", err)
		}
		rec.RecordGossipInbound(id.String(), "gossipgrid-0", telemetry.OutcomeInserted, "")
	}
}

// seqsOf returns the Seq of every event in the page, in order.
func seqsOf(page *telemetry.Page) []uint64 {
	seqs := make([]uint64, 0, len(page.Events))
	for i := range page.Events {
		seqs = append(seqs, page.Events[i].Seq)
	}
	return seqs
}

func assertSeqRange(t *testing.T, page *telemetry.Page, from, to uint64) {
	t.Helper()
	got := seqsOf(page)
	if len(got) != int(to-from+1) {
		t.Fatalf("page carries %d events (seqs %v), want exactly %d (seqs %d..%d)", len(got), got, to-from+1, from, to)
	}
	for i, s := range got {
		if s != from+uint64(i) {
			t.Fatalf("page seqs %v are not contiguous %d..%d", got, from, to)
		}
	}
}

// newIncrementalFixture builds the standard two-node mTLS fixture: nodeA
// holds a real Client, nodeB a real PeerServer listener serving rec.
func newIncrementalFixture(t *testing.T) (client *Client, addrB string, peerSrv *PeerServer, rec *telemetry.Recorder, stopAll func()) {
	t.Helper()
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	storeB := newMessageTestStore(t)
	rec = newPeerTelRecorder(t)
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, peerSrv, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, 0)
	return nodeA.client, addrB, peerSrv, rec, func() { stopB(); stopA() }
}

// TestIncrementalRetrievalMoreThanOnePageOverMTLS is the required real
// end-to-end regression: a replica records MORE events between two polls
// than fit in one response page, and the retained intervening history is
// proven retrievable through bounded catch-up (HasMore/NextSeq
// continuation) over the real mTLS wire.
func TestIncrementalRetrievalMoreThanOnePageOverMTLS(t *testing.T) {
	client, addrB, _, rec, stopAll := newIncrementalFixture(t)
	defer stopAll()
	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	// The browser's first poll establishes the cursor: 5 events, snapshot.
	recordTelEvents(t, rec, 5)
	page1, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, "")
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if page1.Count != 5 || page1.LastSeq != 5 || page1.HasMore {
		t.Fatalf("first poll: count=%d lastSeq=%d hasMore=%v; want 5/5/false", page1.Count, page1.LastSeq, page1.HasMore)
	}
	streamID := page1.StreamID
	if len(streamID) != 32 {
		t.Fatalf("stream identity = %q, want 32 hex characters", streamID)
	}

	// BETWEEN the polls the replica records 25 more events — more than
	// the 10-event page bound. All are retained (capacity 1024).
	recordTelEvents(t, rec, 25)

	// Poll with the cursor: the FIRST page must be events 6..15 — never
	// the newest 10 (21..30). This proves after_seq crossed the wire and
	// was applied, and that the intervening history is retrievable.
	page2, err := client.GetTelemetry(ctx, addrB, expected, 10, 5, streamID)
	if err != nil {
		t.Fatalf("second poll: %v", err)
	}
	assertSeqRange(t, page2, 6, 15)
	if !page2.HasMore || page2.NextSeq != 15 {
		t.Errorf("second poll: hasMore=%v nextSeq=%d; want true/15", page2.HasMore, page2.NextSeq)
	}
	if page2.GapBeforeCursor || page2.StreamRestarted {
		t.Errorf("second poll must report no gap and no restart, got %+v", page2)
	}
	// The retained range is always reported, even when the page is a slice.
	if page2.FirstSeq != 1 || page2.LastSeq != 30 || page2.Count != 30 {
		t.Errorf("retained range = %d..%d count=%d; want 1..30 count=30", page2.FirstSeq, page2.LastSeq, page2.Count)
	}

	// BOUNDED catch-up: follow NextSeq across polls (no unlimited paging —
	// each page is bound by the limit, and the loop is driven by HasMore).
	polls := 0
	after := page2.NextSeq
	var collected []uint64
	collected = append(collected, seqsOf(page2)...)
	for page2.HasMore {
		if polls > 5 {
			t.Fatal("catch-up exceeded the bounded loop; NextSeq continuation is not progressing")
		}
		polls++
		page2, err = client.GetTelemetry(ctx, addrB, expected, 10, after, streamID)
		if err != nil {
			t.Fatalf("catch-up poll: %v", err)
		}
		if page2.GapBeforeCursor {
			t.Fatal("bounded catch-up over fully retained history must never report a gap")
		}
		collected = append(collected, seqsOf(page2)...)
		after = page2.NextSeq
		if page2.HasMore && after == 0 {
			t.Fatal("HasMore without a continuation cursor")
		}
	}

	// The union of all catch-up pages is EXACTLY the 25 intervening
	// events (seqs 6..30), each retrieved once, in stream order.
	assertSeqRange(t, &telemetry.Page{Events: toEvents(collected)}, 6, 30)
}

// TestIncrementalEmptyStreamThenBurstOverMTLS is the required real
// end-to-end regression for the established-empty-stream defect: the
// stream is observed while EMPTY, a burst larger than one page arrives,
// and the established-stream zero-cursor read must return the burst
// OLDEST-FIRST from sequence 1 (never the newest-events snapshot
// behavior), fully drainable through bounded continuation.
func TestIncrementalEmptyStreamThenBurstOverMTLS(t *testing.T) {
	client, addrB, _, rec, stopAll := newIncrementalFixture(t)
	defer stopAll()
	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	// First observation: the stream is EMPTY. A zero-cursor read with NO
	// expected stream is a fresh snapshot — empty, honest stream identity.
	page1, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, "")
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if page1.Count != 0 || len(page1.Events) != 0 || page1.GapBeforeCursor {
		t.Fatalf("first poll: count=%d events=%d gap=%v; want empty, no gap", page1.Count, len(page1.Events), page1.GapBeforeCursor)
	}
	streamID := page1.StreamID
	if len(streamID) != 32 {
		t.Fatalf("stream identity = %q, want 32 hex characters", streamID)
	}

	// The zero cursor on the ESTABLISHED (still empty) stream reads from
	// the beginning of a never-written stream: empty, no gap.
	page2, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, streamID)
	if err != nil {
		t.Fatalf("established-empty poll: %v", err)
	}
	if page2.Count != 0 || len(page2.Events) != 0 || page2.GapBeforeCursor {
		t.Fatalf("established-empty poll: count=%d events=%d gap=%v; want empty, no gap (nothing existed to be lost)", page2.Count, len(page2.Events), page2.GapBeforeCursor)
	}

	// BETWEEN the polls the replica records a burst larger than one page.
	recordTelEvents(t, rec, 25)

	// The established-stream zero-cursor read must return the burst from
	// the BEGINNING (seqs 1..10) — never the newest 10 (16..25).
	page3, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, streamID)
	if err != nil {
		t.Fatalf("post-burst poll: %v", err)
	}
	assertSeqRange(t, page3, 1, 10)
	if !page3.HasMore || page3.NextSeq != 10 {
		t.Errorf("post-burst poll: hasMore=%v nextSeq=%d; want true/10", page3.HasMore, page3.NextSeq)
	}
	if page3.GapBeforeCursor || page3.StreamRestarted {
		t.Errorf("post-burst poll must report no gap and no restart, got %+v", page3)
	}

	// Bounded continuation drains the FULL burst exactly once, in order.
	after := page3.NextSeq
	collected := seqsOf(page3)
	polls := 0
	for page3.HasMore {
		if polls > 5 {
			t.Fatal("catch-up exceeded the bounded loop; NextSeq continuation is not progressing")
		}
		polls++
		page3, err = client.GetTelemetry(ctx, addrB, expected, 10, after, streamID)
		if err != nil {
			t.Fatalf("catch-up poll: %v", err)
		}
		if page3.GapBeforeCursor {
			t.Fatal("bounded catch-up over fully retained history must never report a gap")
		}
		collected = append(collected, seqsOf(page3)...)
		after = page3.NextSeq
		if page3.HasMore && after == 0 {
			t.Fatal("HasMore without a continuation cursor")
		}
	}
	assertSeqRange(t, &telemetry.Page{Events: toEvents(collected)}, 1, 25)
}

// toEvents adapts a seq slice for the shared range assertion.
func toEvents(seqs []uint64) []telemetry.Event {
	evs := make([]telemetry.Event, 0, len(seqs))
	for _, s := range seqs {
		evs = append(evs, telemetry.Event{Seq: s})
	}
	return evs
}

// TestIncrementalStreamRestartOverMTLS exercises a REAL stream restart:
// the peer's recorder is replaced (a fresh stream identity, as a process
// restart produces). A cursor from the previous stream must be reported
// as restarted, never silently continued.
func TestIncrementalStreamRestartOverMTLS(t *testing.T) {
	client, addrB, peerSrv, rec1, stopAll := newIncrementalFixture(t)
	defer stopAll()
	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	recordTelEvents(t, rec1, 3)
	page1, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, "")
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	stream1 := page1.StreamID

	// REAL restart: install a fresh recorder (new stream identity) and
	// record two events on it.
	rec2, err := telemetry.NewRecorder("gossipgrid-1", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	peerSrv.SetTelemetry(rec2)
	recordTelEvents(t, rec2, 2)

	// The old cursor (previous stream) must report the restart explicitly.
	page2, err := client.GetTelemetry(ctx, addrB, expected, 10, 3, stream1)
	if err != nil {
		t.Fatalf("restart poll: %v", err)
	}
	if !page2.StreamRestarted {
		t.Error("a cursor from the previous stream must report stream_restarted")
	}
	if len(page2.Events) != 0 {
		t.Errorf("a restarted stream must never continue with old events, got %d", len(page2.Events))
	}
	if page2.StreamID == stream1 {
		t.Error("the restarted page must report the NEW stream identity")
	}

	// A fresh snapshot observes the new stream honestly.
	page3, err := client.GetTelemetry(ctx, addrB, expected, 10, 0, "")
	if err != nil {
		t.Fatalf("post-restart snapshot: %v", err)
	}
	if page3.StreamID != page2.StreamID || page3.Count != 2 || page3.LastSeq != 2 {
		t.Errorf("post-restart snapshot = stream %q count %d last %d; want the new stream with 2 events", page3.StreamID, page3.Count, page3.LastSeq)
	}

	// And incremental collection resumes cleanly on the new stream.
	page4, err := client.GetTelemetry(ctx, addrB, expected, 10, 2, page3.StreamID)
	if err != nil {
		t.Fatalf("new-stream cursor poll: %v", err)
	}
	if page4.StreamRestarted || page4.GapBeforeCursor || len(page4.Events) != 0 {
		t.Errorf("a cursor at the new stream's tip must be empty without gap/restart, got %+v", page4)
	}
}

// TestIncrementalTrueEvictionOverMTLS produces a REAL capacity eviction
// (a small ring overwritten by sustained recording) and verifies the loss
// is exposed explicitly on the wire — never silently represented as
// complete history. It also covers the MaxUint64 cursor and the snapshot
// completeness bound end-to-end.
func TestIncrementalTrueEvictionOverMTLS(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()
	storeB := newMessageTestStore(t)
	// Capacity 8: recording 20 events truly evicts 12 by rolling retention.
	rec, err := telemetry.NewRecorder("gossipgrid-1", telemetry.Config{Enabled: true, Capacity: 8})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, 0)
	defer stopB()

	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	recordTelEvents(t, rec, 20)

	// A stale cursor (seq 2) predates the retained window: the gap and the
	// capacity-eviction accounting must both be explicit on the wire.
	page, err := nodeA.client.GetTelemetry(ctx, addrB, expected, 50, 2, "")
	if err != nil {
		t.Fatalf("eviction poll: %v", err)
	}
	if !page.GapBeforeCursor {
		t.Error("a cursor predating evicted history must report gap_before_cursor")
	}
	assertSeqRange(t, page, 13, 20)
	if page.Counters.EvictedCapacity != 12 {
		t.Errorf("evicted_capacity = %d, want 12 (true capacity eviction accounting)", page.Counters.EvictedCapacity)
	}
	if page.Counters.EvictedAge != 0 {
		t.Errorf("evicted_age = %d, want 0 (capacity and age evictions stay distinct)", page.Counters.EvictedAge)
	}
	if page.Count != 8 {
		t.Errorf("retained count = %d, want 8 (the ring capacity)", page.Count)
	}

	// A cursor immediately preceding the oldest retained event is NOT a
	// gap — nothing between it and FirstSeq was lost.
	page2, err := nodeA.client.GetTelemetry(ctx, addrB, expected, 50, 12, "")
	if err != nil {
		t.Fatalf("boundary poll: %v", err)
	}
	if page2.GapBeforeCursor {
		t.Error("a cursor at FirstSeq-1 must not report a gap")
	}
	assertSeqRange(t, page2, 13, 20)

	// A snapshot never implies complete history: 8 retained events exceed
	// the 5-event page, so HasMore reports the trimmed older history.
	page3, err := nodeA.client.GetTelemetry(ctx, addrB, expected, 5, 0, "")
	if err != nil {
		t.Fatalf("snapshot poll: %v", err)
	}
	if !page3.HasMore || page3.Count != 8 || page3.LastSeq != 20 {
		t.Errorf("snapshot = hasMore %v count %d last %d; want true/8/20", page3.HasMore, page3.Count, page3.LastSeq)
	}

	// MaxUint64 must not wrap into old events over the wire.
	page4, err := nodeA.client.GetTelemetry(ctx, addrB, expected, 10, math.MaxUint64, "")
	if err != nil {
		t.Fatalf("MaxUint64 poll: %v", err)
	}
	if len(page4.Events) != 0 || page4.GapBeforeCursor || page4.StreamRestarted {
		t.Errorf("after_seq=MaxUint64 must yield an empty, gap-free page, got %+v", page4)
	}
}

// TestIncrementalUnavailableMemberOverMTLS verifies that an unavailable
// member is a typed transport failure (never an empty page, never a
// protocol classification), and that the client bounds the expected
// stream identity before sending.
func TestIncrementalUnavailableMemberOverMTLS(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()
	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	// Port 1 on loopback has no listener: an unavailable member.
	_, err := nodeA.client.GetTelemetry(ctx, "127.0.0.1:1", expected, 10, 5, strings.Repeat("a", 32))
	if err == nil {
		t.Fatal("an unavailable member must fail the telemetry read")
	}
	var transport *PeerTransportError
	if !errors.As(err, &transport) {
		t.Errorf("unavailable member error = %T (%v), want *PeerTransportError (never a protocol incompatibility)", err, err)
	}

	// The client bounds the expected stream identity BEFORE sending: an
	// over-length identity is a local programming error, never a remote
	// condition to classify as transport or protocol failure.
	_, err = nodeA.client.GetTelemetry(ctx, "127.0.0.1:1", expected, 10, 5, strings.Repeat("a", maxTelemetryStreamIDBytes+1))
	if err == nil {
		t.Fatal("an over-length expected stream identity must be rejected locally")
	}
	var httpErr *PeerHTTPStatusError
	var ackErr *PeerAckError
	if errors.As(err, &httpErr) || errors.As(err, &ackErr) {
		t.Errorf("over-length stream identity must be a LOCAL error, got remote classification: %v", err)
	}
	if !strings.Contains(err.Error(), "stream identity") {
		t.Errorf("local bound error should name the violated bound: %v", err)
	}
}
