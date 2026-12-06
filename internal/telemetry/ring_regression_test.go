package telemetry

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"
)

// Ring-buffer and cursor regression suite (Milestone 6B Stage 2
// architect review). These tests cover the defects found in the reviewed
// implementation:
//
//  1. The ring appended to its backing slice while r.count was below
//     capacity, so after retention pruning reduced r.count the backing
//     slice kept growing beyond the intended ring slots (len(buf) !=
//     capacity, stale events readable, retention violated).
//  2. A cursor immediately preceding the oldest retained event was
//     reported as a gap.
//  3. afterSeq == math.MaxUint64 wrapped (afterSeq+1 -> 0) and returned
//     stale events instead of an empty "nothing new" page.
//  4. With all retained history expired, a cursor predating the last
//     recorded sequence reported no loss of history.
//
// The suite includes the architect-mandated scenarios (partial expiry +
// refill, complete expiry + refill, repeated cycles, wraparound then
// expiry, capacity-1 ring, sustained multi-period operation, fixed
// backing length) plus a randomized reference-model comparison.

// backingState verifies the fixed-length storage invariants under the lock
// (same package):
//
//   - len(buf) is exactly capU when enabled (allocated once, never
//     appended to) and 0 when disabled;
//   - every retained sequence's slot holds a non-zero event;
//   - the number of zero slots is exactly capU - count (no stale data
//     outside the retained range, no cleared slot inside it).
func backingState(t *testing.T, r *Recorder) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.enabled {
		if len(r.buf) != 0 {
			t.Fatalf("disabled recorder must not allocate ring storage, len(buf) = %d", len(r.buf))
		}
		return
	}
	if len(r.buf) != int(r.capU) {
		t.Fatalf("backing storage length = %d, want exactly capacity %d (fixed-length ring; never append)",
			len(r.buf), r.capU)
	}
	zeros := 0
	for s := r.nextSeq - r.count; s < r.nextSeq; s++ {
		if r.buf[(s-1)%r.capU] == (Event{}) {
			t.Fatalf("slot for retained sequence %d is zero", s)
		}
	}
	for i := range r.buf {
		if r.buf[i] == (Event{}) {
			zeros++
		}
	}
	if zeros != int(r.capU)-int(r.count) {
		t.Fatalf("zero slots = %d, want %d (capU=%d count=%d): stale data outside the retained range",
			zeros, int(r.capU)-int(r.count), r.capU, r.count)
	}
}

// --- Fixed backing length across the full lifecycle ---

func TestFixedBackingLengthAcrossLifecycle(t *testing.T) {
	clk := newTestClock()
	r := mustRecorder(t, Config{Enabled: true, Capacity: 4, RetentionWindow: 10 * time.Minute, Now: clk.Now})
	backingState(t, r)
	// Fill, wrap, expire, refill — the backing length must NEVER change.
	for cycle := 0; cycle < 5; cycle++ {
		for i := 0; i < 7; i++ {
			r.Record(validEvent(testUUID(cycle*7 + i + 1)))
		}
		clk.Advance(11 * time.Minute) // expire everything recorded this cycle
		for i := 0; i < 3; i++ {
			r.Record(validEvent(testUUID(100 + cycle*3 + i)))
		}
		backingState(t, r)
		page := r.Snapshot(100)
		if page.Count != 3 {
			t.Fatalf("cycle %d: expected 3 retained after full expiry + refill, got %d", cycle, page.Count)
		}
		if page.FirstSeq != uint64(cycle*10+8) {
			t.Fatalf("cycle %d: unexpected retention range start %d", cycle, page.FirstSeq)
		}
		backingState(t, r)
	}
	c := r.Counters()
	// Accounting: age evictions cover the expired events; capacity
	// evictions cover the overwrites. They are distinct channels, and
	// recorded == retained + evictedCapacity + evictedAge (nothing was
	// dropped: single-threaded, all events valid).
	if c.Recorded != uint64(5*10) {
		t.Errorf("recorded = %d, want 50", c.Recorded)
	}
	final := r.Snapshot(1000)
	if c.Recorded != uint64(final.Count)+c.EvictedCapacity+c.EvictedAge {
		t.Errorf("accounting mismatch: recorded=%d retained=%d evictedCapacity=%d evictedAge=%d",
			c.Recorded, final.Count, c.EvictedCapacity, c.EvictedAge)
	}
	if c.DroppedInvalid != 0 || c.DroppedContention != 0 {
		t.Errorf("unexpected drops: %+v", c)
	}
}

// --- The architect's exact reproduction: expiry then refill ---

func TestExpiryThenRefillDoesNotCorruptRing(t *testing.T) {
	clk := newTestClock()
	// Capacity 2, retention 1 minute (the minimum).
	r := mustRecorder(t, Config{Enabled: true, Capacity: 2, RetentionWindow: time.Minute, Now: clk.Now})
	r.Record(validEvent(testUUID(1))) // seq 1 at t0
	r.Record(validEvent(testUUID(2))) // seq 2 at t0
	clk.Advance(2 * time.Minute)      // both events are now expired
	r.Record(validEvent(testUUID(3))) // seq 3 at t+2m

	// The reviewed defect: the backing slice grew (append path) and the
	// zeroed slots were misread. Correct behavior: exactly one retained
	// event (seq 3), range [3,3], and the backing storage is unchanged.
	backingState(t, r)
	page := r.Snapshot(10)
	if page.Count != 1 || len(page.Events) != 1 {
		t.Fatalf("expected exactly 1 retained event, got count=%d events=%d", page.Count, len(page.Events))
	}
	if page.Events[0].Seq != 3 || page.FirstSeq != 3 || page.LastSeq != 3 {
		t.Errorf("expected seq 3 retained (range [3,3]), got first=%d last=%d event seq=%d",
			page.FirstSeq, page.LastSeq, page.Events[0].Seq)
	}
	c := r.Counters()
	if c.EvictedAge != 2 {
		t.Errorf("expected 2 age evictions, got %d", c.EvictedAge)
	}
	if c.EvictedCapacity != 0 {
		t.Errorf("expected 0 capacity evictions, got %d", c.EvictedCapacity)
	}

	// Refill continues correctly past the expiry boundary.
	clk.Advance(45 * time.Second) // t+2m45s
	r.Record(validEvent(testUUID(4)))
	clk.Advance(45 * time.Second) // t+3m30s: seq 3 (t+2m) is now 90s old -> expired
	r.Record(validEvent(testUUID(5)))
	backingState(t, r)
	page = r.Snapshot(10)
	// Retention window 1m: seq 3 expired during the refill; seqs 4,5 retained.
	if page.Count != 2 || page.FirstSeq != 4 || page.LastSeq != 5 {
		t.Errorf("expected range [4,5] retained, got count=%d [%d,%d]", page.Count, page.FirstSeq, page.LastSeq)
	}
	if c := r.Counters(); c.EvictedAge != 3 {
		t.Errorf("expected 3 age evictions after the refill expiry, got %d", c.EvictedAge)
	}
}

// --- Capacity-1 ring ---

func TestCapacityOneRing(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 1, RetentionWindow: time.Hour})
	for i := 1; i <= 5; i++ {
		r.Record(validEvent(testUUID(i)))
		backingState(t, r)
		page := r.Snapshot(10)
		if page.Count != 1 || page.Events[0].Seq != uint64(i) {
			t.Fatalf("iteration %d: expected exactly seq %d retained, got count=%d events=%+v",
				i, i, page.Count, page.Events)
		}
	}
	if c := r.Counters(); c.EvictedCapacity != 4 || c.Recorded != 5 {
		t.Errorf("expected 5 recorded / 4 capacity evictions, got %+v", c)
	}
}

// --- Wraparound then expiry, repeated cycles (sustained multi-period) ---

func TestWraparoundThenExpiryRepeatedCycles(t *testing.T) {
	clk := newTestClock()
	const cap0 = 3
	r := mustRecorder(t, Config{Enabled: true, Capacity: cap0, RetentionWindow: 5 * time.Minute, Now: clk.Now})
	seq := uint64(0)
	record := func(n int) {
		for i := 0; i < n; i++ {
			seq++
			r.Record(validEvent(testUUID(int(seq))))
		}
	}
	// Phase A: fill and wrap around the ring (capacity evictions only).
	record(5)
	if c := r.Counters(); c.EvictedCapacity != 2 || c.EvictedAge != 0 {
		t.Fatalf("phase A accounting: %+v", c)
	}
	// Phase B: let the oldest retained events expire while new ones keep
	// arriving (mixed eviction channels, ring must stay consistent).
	for period := 0; period < 6; period++ {
		record(2)
		clk.Advance(3 * time.Minute)
		record(2)
		clk.Advance(3 * time.Minute)
		backingState(t, r)
		page := r.Snapshot(100)
		if page.Count > cap0 {
			t.Fatalf("period %d: retained %d exceeds capacity %d", period, page.Count, cap0)
		}
		// Retained sequences must be contiguous and within the ring.
		if page.Count > 0 {
			if page.FirstSeq != page.LastSeq-uint64(page.Count-1) {
				t.Fatalf("period %d: retained range [%d,%d] is not contiguous", period, page.FirstSeq, page.LastSeq)
			}
			for i := 1; i < len(page.Events); i++ {
				if page.Events[i].Seq != page.Events[i-1].Seq+1 {
					t.Fatalf("period %d: events not contiguous: %d then %d", period,
						page.Events[i-1].Seq, page.Events[i].Seq)
				}
			}
		}
	}
	c := r.Counters()
	// Hard invariant: recorded == retained + evictedCapacity + evictedAge
	// (nothing dropped: no contention, no invalid).
	if c.Recorded != seq {
		t.Errorf("recorded = %d, want %d", c.Recorded, seq)
	}
	final := r.Snapshot(1000)
	if c.Recorded != uint64(final.Count)+c.EvictedCapacity+c.EvictedAge {
		t.Errorf("accounting mismatch: recorded=%d retained=%d evictedCapacity=%d evictedAge=%d",
			c.Recorded, final.Count, c.EvictedCapacity, c.EvictedAge)
	}
	if c.DroppedInvalid != 0 || c.DroppedContention != 0 {
		t.Errorf("unexpected drops: %+v", c)
	}
	backingState(t, r)
}

// --- Randomized reference-model comparison ---

// referenceRing is an intentionally simple, obviously-correct model of the
// ring semantics: a slice of retained events with explicit append/evict/
// expire behavior, compared event-by-event and counter-by-counter against
// the real Recorder under randomized operation sequences.
type referenceRing struct {
	capacity   int
	retention  time.Duration
	now        func() time.Time
	events     []Event // retained, oldest-first, chronological
	nextSeq    uint64
	evictedCap uint64
	evictedAge uint64
}

func newReferenceRing(capacity int, retention time.Duration, now func() time.Time) *referenceRing {
	return &referenceRing{capacity: capacity, retention: retention, now: now}
}

func (m *referenceRing) record(id string) {
	// Expire first (lazy pruning mirrors the Recorder: on record and read).
	m.expire()
	m.nextSeq++
	ev := validEvent(id)
	ev.Seq = m.nextSeq
	ev.Timestamp = m.now().UTC()
	m.events = append(m.events, ev)
	if len(m.events) > m.capacity {
		// Drop the OLDEST retained event (rolling retention).
		m.events = m.events[1:]
		m.evictedCap++
	}
}

func (m *referenceRing) expire() {
	cutoff := m.now().Add(-m.retention)
	for len(m.events) > 0 && m.events[0].Timestamp.Before(cutoff) {
		m.events = m.events[1:]
		m.evictedAge++
	}
}

func TestRandomizedReferenceModelComparison(t *testing.T) {
	rng := rand.New(rand.NewSource(20261205)) // deterministic seed for reproducibility
	clk := newTestClock()
	const capacity = 5
	r := mustRecorder(t, Config{Enabled: true, Capacity: capacity,
		RetentionWindow: 10 * time.Minute, Now: clk.Now})
	model := newReferenceRing(capacity, 10*time.Minute, clk.Now)

	for step := 0; step < 5000; step++ {
		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4, 5:
			// Record an event (sometimes with a gap in sequence usage — the
			// recorder only sees actual records, like the model).
			model.record(fmt.Sprintf("m-%d", step))
			r.Record(validEvent(testUUID(step + 1)))
			// Keep sequences aligned: the recorder's seq counter advances by
			// 1 per record, same as the model.
		case 6:
			// Advance the clock (possibly beyond the retention window).
			clk.Advance(time.Duration(rng.Intn(25)) * time.Minute)
		case 7:
			// Snapshot comparison. Page.Count is the TOTAL retained count;
			// Page.Events is capped by the requested limit (newest events).
			limit := 1 + rng.Intn(8)
			model.expire()
			got := r.Snapshot(limit)
			if got.Count != len(model.events) {
				t.Fatalf("step %d: snapshot count = %d, model = %d", step, got.Count, len(model.events))
			}
			n := len(model.events)
			if n > limit {
				n = limit
			}
			if len(got.Events) != n {
				t.Fatalf("step %d: snapshot events = %d, model expects %d (limit %d)",
					step, len(got.Events), n, limit)
			}
			for i := 0; i < n; i++ {
				want := model.events[len(model.events)-n+i]
				if got.Events[i].Seq != want.Seq {
					t.Fatalf("step %d: snapshot event %d seq = %d, model = %d",
						step, i, got.Events[i].Seq, want.Seq)
				}
			}
			if got.FirstSeq != firstSeqOf(model) || got.LastSeq != lastSeqOf(model) {
				t.Fatalf("step %d: range [%d,%d], model [%d,%d]", step,
					got.FirstSeq, got.LastSeq, firstSeqOf(model), lastSeqOf(model))
			}
		case 8:
			// Incremental cursor comparison against the model's retained
			// set. The cursor is always >= 1: cursor 0 means snapshot mode
			// (sequences are 1-based), which case 7 covers.
			after := uint64(1 + rng.Intn(8))
			got := r.EventsAfter("", after, 8)
			var wantSeqs []uint64
			model.expire()
			for _, ev := range model.events {
				if ev.Seq > after {
					wantSeqs = append(wantSeqs, ev.Seq)
				}
			}
			if len(wantSeqs) > 8 {
				wantSeqs = wantSeqs[:8]
			}
			if len(got.Events) != len(wantSeqs) {
				t.Fatalf("step %d: cursor %d returned %d events, model expects %d",
					step, after, len(got.Events), len(wantSeqs))
			}
			for i := range wantSeqs {
				if got.Events[i].Seq != wantSeqs[i] {
					t.Fatalf("step %d: cursor %d event %d seq = %d, model = %d",
						step, after, i, got.Events[i].Seq, wantSeqs[i])
				}
			}
			// Gap semantics: a gap exists exactly when history between the
			// cursor and the retained range was lost — either retained
			// events exist but the cursor predates the oldest retained
			// sequence minus one, or NOTHING is retained and every event
			// after the cursor was lost (the cursor predates the last
			// recorded sequence).
			wantGap := false
			if len(model.events) == 0 {
				wantGap = after < model.nextSeq
			} else if after < model.events[0].Seq-1 {
				wantGap = true
			}
			if got.GapBeforeCursor != wantGap {
				t.Fatalf("step %d: cursor %d gap = %v, model = %v (retained first seq %d)",
					step, after, got.GapBeforeCursor, wantGap, firstSeqOf(model))
			}
		case 9:
			// Storage invariant check under the lock.
			backingState(t, r)
		}
	}
	// Final accounting equality: recorded == retained + evictedCapacity +
	// evictedAge (no invalid or contention drops in this single-threaded run).
	model.expire()
	c := r.Counters()
	if c.Recorded != model.nextSeq {
		t.Errorf("recorded = %d, model recorded = %d", c.Recorded, model.nextSeq)
	}
	if c.EvictedCapacity != model.evictedCap {
		t.Errorf("evictedCapacity = %d, model = %d", c.EvictedCapacity, model.evictedCap)
	}
	if c.EvictedAge != model.evictedAge {
		t.Errorf("evictedAge = %d, model = %d", c.EvictedAge, model.evictedAge)
	}
	if c.Recorded != uint64(len(model.events))+c.EvictedCapacity+c.EvictedAge {
		t.Errorf("final accounting mismatch: recorded=%d retained=%d evCap=%d evAge=%d",
			c.Recorded, len(model.events), c.EvictedCapacity, c.EvictedAge)
	}
	backingState(t, r)
}

func firstSeqOf(m *referenceRing) uint64 {
	if len(m.events) == 0 {
		return 0
	}
	return m.events[0].Seq
}

func lastSeqOf(m *referenceRing) uint64 {
	if len(m.events) == 0 {
		return 0
	}
	return m.events[len(m.events)-1].Seq
}

// --- Cursor boundary regressions (architect review items 2-4) ---

func TestCursorImmediatelyPrecedingOldestIsNotAGap(t *testing.T) {
	// Capacity 4, record 6: retained seqs 3..6 (seqs 1,2 capacity-evicted).
	r := mustRecorder(t, Config{Enabled: true, Capacity: 4, RetentionWindow: time.Hour})
	for i := 1; i <= 6; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	// Cursor 2 == FirstSeq-1: the events after the cursor (3..6) are ALL
	// retained — nothing between the cursor and the oldest retained event
	// was lost, so NO gap may be reported.
	page := r.EventsAfter("", 2, 10)
	if page.GapBeforeCursor {
		t.Error("cursor == FirstSeq-1 must NOT report a gap (nothing between them was lost)")
	}
	if len(page.Events) != 4 || page.Events[0].Seq != 3 || page.Events[3].Seq != 6 {
		t.Errorf("expected retained seqs 3..6, got %d events starting at %d", len(page.Events), page.Events[0].Seq)
	}
	if page.HasMore || page.NextSeq != 0 {
		t.Errorf("full page must not report continuation: hasMore=%v nextSeq=%d", page.HasMore, page.NextSeq)
	}
	// One lower (cursor 1): seq 2 was capacity-evicted — a REAL gap.
	page = r.EventsAfter("", 1, 10)
	if !page.GapBeforeCursor {
		t.Error("cursor 1 predates retained history (seq 2 lost); gap must be reported")
	}
}

func TestCursorMaxUint64DoesNotWrap(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 8, RetentionWindow: time.Hour})
	for i := 1; i <= 4; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	// The reviewed defect: afterSeq+1 overflowed to 0 and the page logic
	// returned stale events. The cursor is ahead of the recorded stream:
	// the correct result is an empty page with no gap and no continuation.
	page := r.EventsAfter("", math.MaxUint64, 10)
	if len(page.Events) != 0 {
		t.Errorf("cursor at MaxUint64 must return no events, got %d", len(page.Events))
	}
	if page.GapBeforeCursor {
		t.Error("a cursor ahead of the stream must not report a gap")
	}
	if page.HasMore || page.NextSeq != 0 {
		t.Errorf("no continuation expected: hasMore=%v nextSeq=%d", page.HasMore, page.NextSeq)
	}
	// Retention metadata is still reported honestly.
	if page.FirstSeq != 1 || page.LastSeq != 4 || page.Count != 4 {
		t.Errorf("retention range must still be reported: [%d,%d] count=%d",
			page.FirstSeq, page.LastSeq, page.Count)
	}
	// A cursor near (but below) MaxUint64 behaves the same way.
	page = r.EventsAfter("", math.MaxUint64-1, 10)
	if len(page.Events) != 0 || page.GapBeforeCursor {
		t.Errorf("cursor ahead of stream: events=%d gap=%v", len(page.Events), page.GapBeforeCursor)
	}
}

func TestCursorAfterFullExpiryReportsLostHistory(t *testing.T) {
	clk := newTestClock()
	r := mustRecorder(t, Config{Enabled: true, Capacity: 16, RetentionWindow: 10 * time.Minute, Now: clk.Now})
	for i := 1; i <= 5; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	clk.Advance(11 * time.Minute) // all five events expire
	// Cursor 3 predates the last recorded sequence (5): events 4 and 5
	// existed and were ALL lost. The reviewed implementation returned a
	// silent empty page; the correct behavior reports the loss.
	page := r.EventsAfter("", 3, 10)
	if !page.GapBeforeCursor {
		t.Error("all retained history expired after the cursor; gap_before_cursor must be reported")
	}
	if len(page.Events) != 0 {
		t.Errorf("expected no events, got %d", len(page.Events))
	}
	if page.Count != 0 || page.FirstSeq != 0 || page.LastSeq != 0 {
		t.Errorf("retention window must be empty: count=%d [%d,%d]", page.Count, page.FirstSeq, page.LastSeq)
	}
	// A cursor AT or ahead of the last recorded sequence: no gap (nothing
	// after the cursor was lost).
	page = r.EventsAfter("", 5, 10)
	if page.GapBeforeCursor {
		t.Error("cursor == last recorded seq must not report a gap after full expiry")
	}
	page = r.EventsAfter("", 9, 10)
	if page.GapBeforeCursor {
		t.Error("cursor ahead of the recorded stream must not report a gap after full expiry")
	}
	// A never-written stream with any cursor: no history ever existed.
	r2 := mustRecorder(t, Config{Enabled: true, Capacity: 4, RetentionWindow: time.Hour})
	page = r2.EventsAfter("", 3, 10)
	if page.GapBeforeCursor || len(page.Events) != 0 {
		t.Errorf("never-written stream must report no gap: gap=%v events=%d", page.GapBeforeCursor, len(page.Events))
	}
}

func TestCursorPaginationContinuation(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 100, RetentionWindow: time.Hour})
	for i := 1; i <= 10; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	// Cursor 0..: walk the retained range with limit 3 and verify the
	// continuation state at every step.
	page := r.EventsAfter("", 0, 3)
	// Snapshot mode: newest 3 (8,9,10); HasMore reports trimmed older history.
	if !page.HasMore || page.NextSeq != 0 {
		t.Errorf("snapshot with trimmed history: hasMore=%v nextSeq=%d", page.HasMore, page.NextSeq)
	}
	if len(page.Events) != 3 || page.Events[0].Seq != 8 || page.Events[2].Seq != 10 {
		t.Fatalf("snapshot must return the newest events: %+v", page.Events)
	}

	// Incremental walk from cursor 1: pages (2,3,4), (5,6,7), (8,9,10).
	var walked []uint64
	cursor := uint64(1)
	for round := 0; round < 5; round++ {
		page = r.EventsAfter("", cursor, 3)
		for _, ev := range page.Events {
			walked = append(walked, ev.Seq)
		}
		if !page.HasMore {
			break
		}
		if page.NextSeq == 0 || page.NextSeq != page.Events[len(page.Events)-1].Seq {
			t.Fatalf("round %d: NextSeq %d must equal the last returned seq %d",
				round, page.NextSeq, page.Events[len(page.Events)-1].Seq)
		}
		cursor = page.NextSeq
	}
	want := []uint64{2, 3, 4, 5, 6, 7, 8, 9, 10}
	if len(walked) != len(want) {
		t.Fatalf("walked %d events %v, want %v", len(walked), walked, want)
	}
	for i := range want {
		if walked[i] != want[i] {
			t.Fatalf("walked %v, want %v", walked, want)
		}
	}
	// After the walk is exhausted: empty page, no continuation, no gap.
	page = r.EventsAfter("", 10, 3)
	if len(page.Events) != 0 || page.HasMore || page.GapBeforeCursor {
		t.Errorf("exhausted cursor must be quiet: events=%d hasMore=%v gap=%v",
			len(page.Events), page.HasMore, page.GapBeforeCursor)
	}
}

func TestDisabledRecorderAllocatesNoStorage(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: false, Capacity: 64})
	if len(r.buf) != 0 {
		t.Errorf("disabled recorder allocated %d slots of ring storage", len(r.buf))
	}
	r.Record(validEvent(testUUID(1)))
	// Helpers on a disabled recorder are silent no-ops (no allocation path
	// is exercised; behavior contract: nothing recorded).
	r.RecordMessageLocal(testUUID(2))
	if c := r.Counters(); c.Recorded != 0 || c.DroppedInvalid != 0 {
		t.Errorf("disabled recorder must record nothing: %+v", c)
	}
	// A disabled page still reports the configured capacity honestly.
	page := r.Snapshot(10)
	if page.Capacity != 64 {
		t.Errorf("disabled page capacity = %d, want 64", page.Capacity)
	}
}
