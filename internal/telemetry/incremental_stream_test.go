package telemetry

import (
	"testing"
	"time"
)

// Incremental-retrieval regressions (Milestone 6B Stage 2, section 1): a
// previously observed (possibly EMPTY) stream is NOT a fresh-snapshot
// request. Read mode is decided by the pair (ifStreamID, afterSeq):
//
//   - ("", 0): fresh snapshot — the NEWEST retained events;
//   - (established stream, 0): incremental read from the BEGINNING of the
//     current stream, which is what makes a burst larger than one page
//     fully retrievable after an empty first observation.
//
// The existing ring/cursor regressions (ring_regression_test.go) and the
// cursor/gap tests in telemetry_test.go are retained unchanged: they
// exercise snapshot reads ("", ...) and explicit non-zero cursors, whose
// behavior this section does not alter.

// TestEstablishedEmptyStreamThenBurstReadsOldestFirst covers the core
// section-1 defect: observing a stream while it is EMPTY, then a burst
// arriving. The zero cursor on the established stream must return the
// burst OLDEST-FIRST from sequence 1 — never the newest-events snapshot
// behavior of a fresh read.
func TestEstablishedEmptyStreamThenBurstReadsOldestFirst(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: time.Hour})
	stream := r.StreamID()

	// (1) First observation: the stream is EMPTY. An established-stream
	// zero-cursor read is an incremental read from the beginning of a
	// stream that has never been written: empty page, NO gap (nothing
	// existed to be lost), and no continuation.
	page := r.EventsAfter(stream, 0, 10)
	if len(page.Events) != 0 || page.GapBeforeCursor || page.HasMore || page.NextSeq != 0 {
		t.Fatalf("empty established-stream read: got events=%d gap=%v hasMore=%v nextSeq=%d, want empty/no-gap/no-continuation",
			len(page.Events), page.GapBeforeCursor, page.HasMore, page.NextSeq)
	}

	// (2) A burst arrives. The same established-stream zero-cursor read
	// must return ALL of it oldest-first from sequence 1.
	for i := 1; i <= 5; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	page = r.EventsAfter(stream, 0, 10)
	if len(page.Events) != 5 {
		t.Fatalf("burst read returned %d events, want 5", len(page.Events))
	}
	for i, ev := range page.Events {
		if ev.Seq != uint64(i+1) {
			t.Errorf("event %d: Seq = %d, want %d (established-stream zero cursor must read oldest-first from the beginning)", i, ev.Seq, i+1)
		}
	}
	if page.GapBeforeCursor || page.HasMore {
		t.Errorf("burst read reported gap=%v hasMore=%v, want neither (complete retrieval)", page.GapBeforeCursor, page.HasMore)
	}
	if page.NextSeq != 0 {
		t.Errorf("burst read reported NextSeq=%d, want 0 (page was not truncated)", page.NextSeq)
	}
}

// TestEstablishedZeroCursorDrainsBurstAcrossPages covers complete
// incremental retrieval when the burst is LARGER than one page: the
// established-stream zero cursor returns the first page oldest-first with
// an explicit continuation, and draining via NextSeq collects every event
// exactly once, in order.
func TestEstablishedZeroCursorDrainsBurstAcrossPages(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 64, RetentionWindow: time.Hour})
	stream := r.StreamID()

	// Empty first observation establishes the stream.
	if page := r.EventsAfter(stream, 0, 4); len(page.Events) != 0 {
		t.Fatalf("expected empty first observation, got %d events", len(page.Events))
	}

	// A burst larger than one page.
	const total = 10
	for i := 1; i <= total; i++ {
		r.Record(validEvent(testUUID(i)))
	}

	var collected []uint64
	after := uint64(0)
	for round := 0; round < 10; round++ { // generous bound; the loop must terminate
		page := r.EventsAfter(stream, after, 4)
		if page.GapBeforeCursor {
			t.Fatalf("round %d: unexpected GapBeforeCursor on a fully retained stream", round)
		}
		for _, ev := range page.Events {
			collected = append(collected, ev.Seq)
		}
		if !page.HasMore {
			if page.NextSeq != 0 {
				t.Errorf("round %d: final page reported NextSeq=%d, want 0", round, page.NextSeq)
			}
			break
		}
		if page.NextSeq == 0 || page.NextSeq <= after {
			t.Fatalf("round %d: truncated page must carry a forward continuation cursor, got NextSeq=%d (after=%d)", round, page.NextSeq, after)
		}
		if page.NextSeq != page.Events[len(page.Events)-1].Seq {
			t.Errorf("round %d: NextSeq=%d is not the last returned Seq=%d", round, page.NextSeq, page.Events[len(page.Events)-1].Seq)
		}
		after = page.NextSeq
	}
	if len(collected) != total {
		t.Fatalf("drained %d events, want %d", len(collected), total)
	}
	for i, seq := range collected {
		if seq != uint64(i+1) {
			t.Fatalf("drain order violated at %d: Seq=%d, want %d (collected=%v)", i, seq, i+1, collected)
		}
	}
}

// TestEstablishedZeroCursorAfterFullExpiryReportsGap covers the zero
// cursor against expired history: the stream was observed, its events
// fully expired, and the established-stream zero-cursor read must report
// the loss explicitly (GapBeforeCursor) instead of pretending the history
// never existed.
func TestEstablishedZeroCursorAfterFullExpiryReportsGap(t *testing.T) {
	clk := newTestClock()
	r := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: 10 * time.Minute, Now: clk.Now})
	stream := r.StreamID()

	for i := 1; i <= 3; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	// Advance beyond the retention window: every event expires.
	clk.Advance(20 * time.Minute)

	page := r.EventsAfter(stream, 0, 10)
	if len(page.Events) != 0 || page.Count != 0 {
		t.Fatalf("expected empty retained history after expiry, got events=%d count=%d", len(page.Events), page.Count)
	}
	if !page.GapBeforeCursor {
		t.Error("established-stream zero cursor over fully expired history must report GapBeforeCursor (loss is never silent)")
	}
	if page.HasMore || page.NextSeq != 0 {
		t.Errorf("expired zero-cursor read reported hasMore=%v nextSeq=%d, want neither", page.HasMore, page.NextSeq)
	}
}

// TestFreshSnapshotWithoutStreamStillReturnsNewest pins the fresh-snapshot
// behavior that the established-stream fix must NOT change: a read with no
// expected stream and a zero cursor still returns the NEWEST events with
// HasMore and no forward continuation cursor.
func TestFreshSnapshotWithoutStreamStillReturnsNewest(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: time.Hour})
	for i := 1; i <= 5; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	page := r.EventsAfter("", 0, 3)
	if len(page.Events) != 3 {
		t.Fatalf("snapshot returned %d events, want 3", len(page.Events))
	}
	if page.Events[0].Seq != 3 || page.Events[2].Seq != 5 {
		t.Errorf("snapshot returned Seqs [%d..%d], want the newest [3..5]", page.Events[0].Seq, page.Events[2].Seq)
	}
	if !page.HasMore {
		t.Error("snapshot of a truncated history must report HasMore")
	}
	if page.NextSeq != 0 {
		t.Errorf("snapshot reported NextSeq=%d, want 0 (snapshots carry no forward continuation)", page.NextSeq)
	}
	if page.GapBeforeCursor {
		t.Error("snapshot must never report GapBeforeCursor (no cursor was requested)")
	}
}

// TestStreamReplacementDoesNotContinueOldSequence covers stream
// replacement: a new recorder process owns a NEW stream identity, and the
// replacement stream's sequences start at 1 — a previously observed stream
// can never be continued across the replacement. Reading the OLD stream
// identity reports StreamRestarted explicitly.
func TestStreamReplacementDoesNotContinueOldSequence(t *testing.T) {
	old := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: time.Hour})
	oldStream := old.StreamID()
	for i := 1; i <= 3; i++ {
		old.Record(validEvent(testUUID(i)))
	}

	// The replacement: a new process/recorder with a new stream identity.
	fresh := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: time.Hour})
	newStream := fresh.StreamID()
	if newStream == oldStream {
		t.Fatal("expected a distinct stream identity for the replacement recorder")
	}

	// Reading the OLD stream identity reports the restart explicitly and
	// carries no events — the previous stream is never continued.
	page := fresh.EventsAfter(oldStream, 0, 10)
	if !page.StreamRestarted {
		t.Error("reading a replaced stream identity must report StreamRestarted")
	}
	if len(page.Events) != 0 {
		t.Errorf("replaced-stream read returned %d events, want none", len(page.Events))
	}

	// The replacement stream records its own events: sequences start at 1
	// (the old stream's sequences are NOT continued), and the established
	// zero-cursor read returns them from the beginning.
	fresh.Record(validEvent(testUUID(10)))
	fresh.Record(validEvent(testUUID(11)))
	page = fresh.EventsAfter(newStream, 0, 10)
	if len(page.Events) != 2 {
		t.Fatalf("replacement-stream read returned %d events, want 2", len(page.Events))
	}
	if page.Events[0].Seq != 1 || page.Events[1].Seq != 2 {
		t.Errorf("replacement stream Seqs = [%d,%d], want [1,2] (must not continue the old stream's sequence)", page.Events[0].Seq, page.Events[1].Seq)
	}
	if page.StreamRestarted || page.GapBeforeCursor {
		t.Errorf("current-stream read reported restarted=%v gap=%v, want neither", page.StreamRestarted, page.GapBeforeCursor)
	}
}
