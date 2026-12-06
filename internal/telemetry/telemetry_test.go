package telemetry

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// testClock is a deterministic, concurrency-safe clock for retention tests.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock() *testClock {
	return &testClock{t: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func mustRecorder(t *testing.T, cfg Config) *Recorder {
	t.Helper()
	r, err := NewRecorder("gossipgrid-test", cfg)
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return r
}

func validEvent(id string) Event {
	return Event{
		Kind:      KindMessageLocal,
		Outcome:   OutcomeStored,
		MessageID: id,
	}
}

func testUUID(n int) string {
	return fmt.Sprintf("019b%04d-0000-7000-8000-000000000000", n)
}

// --- Empty buffer ---

func TestEmptyBuffer(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	page := r.Snapshot(10)
	if page.Enabled != true {
		t.Error("expected enabled=true")
	}
	if page.Count != 0 || len(page.Events) != 0 {
		t.Errorf("expected empty buffer, got count=%d events=%d", page.Count, len(page.Events))
	}
	if page.FirstSeq != 0 || page.LastSeq != 0 {
		t.Errorf("expected zero range for empty buffer, got [%d,%d]", page.FirstSeq, page.LastSeq)
	}
	if page.StreamID == "" {
		t.Error("expected non-empty stream identity")
	}
	if page.NodeID != "gossipgrid-test" {
		t.Errorf("expected node identity gossipgrid-test, got %q", page.NodeID)
	}
	c := r.Counters()
	if c.Recorded != 0 || c.EvictedCapacity != 0 || c.EvictedAge != 0 ||
		c.DroppedContention != 0 || c.DroppedInvalid != 0 {
		t.Errorf("expected all-zero counters, got %+v", c)
	}
}

// --- Disabled collection ---

func TestDisabledCollection(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: false})
	r.Record(validEvent(testUUID(1)))
	r.RecordGossipDelivery(testUUID(2), "gossipgrid-1", 1, OutcomeAttempted, "")
	page := r.Snapshot(10)
	if page.Enabled {
		t.Error("expected enabled=false")
	}
	if page.Count != 0 {
		t.Errorf("expected no retained events, got %d", page.Count)
	}
	c := r.Counters()
	if c.Recorded != 0 || c.DroppedInvalid != 0 || c.DroppedContention != 0 {
		t.Errorf("disabled recording must be a silent no-op, got %+v", c)
	}
	// A disabled recorder still reports an honest stream identity.
	if r.StreamID() == "" {
		t.Error("expected honest stream identity on disabled recorder")
	}
}

// --- Nil recorder safety (telemetry-disabled operation everywhere) ---

func TestNilRecorderIsNoOp(t *testing.T) {
	var r *Recorder
	r.Record(validEvent(testUUID(1)))
	r.RecordMessageLocal(testUUID(2))
	r.RecordGossipDelivery(testUUID(3), "p", 1, OutcomeFailed, "x")
	r.RecordGossipInbound(testUUID(4), "p", OutcomeInserted, "")
	r.RecordAntiEntropy("p", OutcomeCommitted, "", Counts{Inserted: 1}, "")
	r.RecordBootstrap("p", OutcomeCommitted, Counts{}, "")
	r.RecordLifecycle("A", "B", "reason")
	r.RecordInitialSync(1, "")
	if r.StreamID() != "" || r.NodeID() != "" || r.Enabled() {
		t.Error("nil recorder must report the disabled state")
	}
	page := r.Snapshot(10)
	if page.Enabled || page.Count != 0 {
		t.Errorf("nil recorder snapshot must be empty/disabled, got %+v", page)
	}
	c := r.Counters()
	if c.Recorded != 0 {
		t.Errorf("nil recorder counters must be zero, got %+v", c)
	}
}

// --- Capacity enforcement and ring wraparound with eviction accounting ---

func TestCapacityEnforcementAndWraparound(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 4, RetentionWindow: time.Hour})
	for i := 1; i <= 10; i++ {
		r.Record(validEvent(testUUID(i)))
	}
	page := r.Snapshot(100)
	if page.Count != 4 {
		t.Fatalf("expected capacity 4 retained, got %d", page.Count)
	}
	if page.Capacity != 4 {
		t.Errorf("expected capacity 4 reported, got %d", page.Capacity)
	}
	// Rolling retention keeps the NEWEST events: 7..10.
	wantSeqs := []uint64{7, 8, 9, 10}
	for i, ev := range page.Events {
		if ev.Seq != wantSeqs[i] {
			t.Errorf("event %d: expected seq %d, got %d", i, wantSeqs[i], ev.Seq)
		}
	}
	if page.FirstSeq != 7 || page.LastSeq != 10 {
		t.Errorf("expected retained range [7,10], got [%d,%d]", page.FirstSeq, page.LastSeq)
	}
	c := r.Counters()
	if c.Recorded != 10 {
		t.Errorf("expected 10 recorded, got %d", c.Recorded)
	}
	if c.EvictedCapacity != 6 {
		t.Errorf("expected 6 capacity evictions, got %d", c.EvictedCapacity)
	}
	if c.DroppedInvalid != 0 || c.DroppedContention != 0 {
		t.Errorf("unexpected drops: %+v", c)
	}
	if byKind := c.ByKind["message_local"]; byKind != 10 {
		t.Errorf("expected per-kind count 10, got %d", byKind)
	}
}

// --- Retention expiry ---

func TestRetentionExpiry(t *testing.T) {
	clk := newTestClock()
	r := mustRecorder(t, Config{Enabled: true, Capacity: 100, RetentionWindow: 10 * time.Minute, Now: clk.Now})
	r.Record(validEvent(testUUID(1)))
	clk.Advance(5 * time.Minute)
	r.Record(validEvent(testUUID(2)))
	clk.Advance(6 * time.Minute) // event 1 is now 11 minutes old (expired); event 2 is 6 minutes old
	page := r.Snapshot(100)
	if page.Count != 1 {
		t.Fatalf("expected 1 retained event after expiry, got %d", page.Count)
	}
	if page.Events[0].Seq != 2 {
		t.Errorf("expected seq 2 retained, got %d", page.Events[0].Seq)
	}
	c := r.Counters()
	if c.EvictedAge != 1 {
		t.Errorf("expected 1 age eviction, got %d", c.EvictedAge)
	}
	if c.EvictedCapacity != 0 {
		t.Errorf("expected 0 capacity evictions, got %d", c.EvictedCapacity)
	}
}

// --- Stream identity and sequence behavior ---

func TestStreamIdentityAndSequences(t *testing.T) {
	r1 := mustRecorder(t, Config{Enabled: true})
	r2 := mustRecorder(t, Config{Enabled: true})
	if r1.StreamID() == r2.StreamID() {
		t.Fatal("each recorder (process start) must establish a NEW stream identity")
	}
	if len(r1.StreamID()) != 2*streamIDBytes {
		t.Errorf("expected %d hex chars, got %d", 2*streamIDBytes, len(r1.StreamID()))
	}
	r1.Record(validEvent(testUUID(1)))
	r1.Record(validEvent(testUUID(2)))
	page := r1.Snapshot(10)
	if page.Events[0].Seq != 1 || page.Events[1].Seq != 2 {
		t.Errorf("expected monotonically increasing sequences starting at 1, got %d,%d",
			page.Events[0].Seq, page.Events[1].Seq)
	}
	for _, ev := range page.Events {
		if ev.StreamID != r1.StreamID() {
			t.Errorf("event stream %q != recorder stream %q", ev.StreamID, r1.StreamID())
		}
		if ev.NodeID != "gossipgrid-test" {
			t.Errorf("event node %q != recorder node", ev.NodeID)
		}
		if ev.Timestamp.Location() != time.UTC {
			t.Errorf("expected UTC timestamps, got %v", ev.Timestamp.Location())
		}
	}
}

// --- Incremental retrieval: cursors, gaps, stream restarts ---

func TestEventsAfterCursorAndGaps(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 4, RetentionWindow: time.Hour})
	for i := 1; i <= 6; i++ { // seqs 1..6; capacity 4 keeps seqs 3..6
		r.Record(validEvent(testUUID(i)))
	}
	// Cursor within retained history: seqs 4..6 after cursor 3.
	page := r.EventsAfter(r.StreamID(), 3, 10)
	if page.GapBeforeCursor {
		t.Error("cursor 3 is within retained history; no gap expected")
	}
	if len(page.Events) != 3 || page.Events[0].Seq != 4 || page.Events[2].Seq != 6 {
		t.Errorf("expected seqs 4,5,6, got %v", page.Events)
	}
	// Cursor predating retained history: explicit gap, retained events returned.
	page = r.EventsAfter(r.StreamID(), 1, 10)
	if !page.GapBeforeCursor {
		t.Error("cursor 1 predates retained history (first retained seq 3); gap must be reported")
	}
	if len(page.Events) != 4 { // seqs 2 is gone; retained 3..6 all have Seq > 1
		t.Errorf("expected 4 retained events after gapped cursor, got %d", len(page.Events))
	}
	// Wrong stream identity: restart reported, no events.
	page = r.EventsAfter("0000000000000000000000000000dead", 0, 10)
	if !page.StreamRestarted {
		t.Error("expected StreamRestarted for a foreign stream identity")
	}
	if len(page.Events) != 0 {
		t.Errorf("expected no events for a restarted stream, got %d", len(page.Events))
	}
	// Empty stream identity (no cursor check): normal snapshot.
	page = r.EventsAfter("", 0, 2)
	if len(page.Events) != 2 || page.Events[0].Seq != 5 || page.Events[1].Seq != 6 {
		t.Errorf("expected newest 2 events (5,6), got %v", page.Events)
	}
}

// --- Oversized or invalid events ---

func TestInvalidAndOversizedEvents(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	bad := []Event{
		{Kind: KindUnknown, Outcome: OutcomeStored},                       // unknown kind
		{Kind: KindMessageLocal, Outcome: OutcomeUnknown},                 // unknown outcome
		{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: "no"}, // non-canonical ID
		{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: strings.Repeat("a", 37)},
		{Kind: KindGossipDelivery, Outcome: OutcomeFailed, Peer: strings.Repeat("p", maxIDBytes+1)},
		{Kind: KindGossipDelivery, Outcome: OutcomeFailed, Reason: strings.Repeat("r", maxReasonBytes+1)},
		{Kind: KindLifecycle, Outcome: OutcomeTransitioned, NewState: strings.Repeat("s", maxStateBytes+1)},
		{Kind: KindAntiEntropy, Outcome: OutcomeCommitted, Counts: Counts{Inserted: -1}},
	}
	for _, ev := range bad {
		r.Record(ev)
	}
	c := r.Counters()
	if c.DroppedInvalid != uint64(len(bad)) {
		t.Errorf("expected %d invalid drops, got %d", len(bad), c.DroppedInvalid)
	}
	if c.Recorded != 0 {
		t.Errorf("no invalid event may be recorded, got %d", c.Recorded)
	}
	// A valid event still records afterwards.
	r.Record(validEvent(testUUID(1)))
	if r.Counters().Recorded != 1 {
		t.Error("expected the valid event to record")
	}
	// Uppercase canonical UUIDs are accepted (bounded canonical form).
	upper := strings.ToUpper(testUUID(9))
	r.Record(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: upper})
	if r.Counters().DroppedInvalid != uint64(len(bad)) {
		t.Error("uppercase canonical UUID must be valid")
	}
}

// --- Nonblocking producer behavior and contention accounting ---

func TestProducerNeverBlocksOnBusyRecorder(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	// Simulate a busy recorder (a reader or another producer holds the
	// lock). Record must NOT block: it drops and counts.
	r.mu.Lock()
	done := make(chan struct{})
	go func() {
		r.Record(validEvent(testUUID(1)))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Record blocked on a busy recorder; the producer path must never wait")
	}
	r.mu.Unlock()
	c := r.Counters()
	if c.DroppedContention != 1 {
		t.Errorf("expected 1 contention drop, got %d", c.DroppedContention)
	}
	if c.Recorded != 0 {
		t.Errorf("the contended event must not be recorded, got %d", c.Recorded)
	}
}

// --- Concurrent producers and readers ---

func TestConcurrentProducersAndReaders(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 256, RetentionWindow: time.Hour})
	const producers, perProducer = 8, 500
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				r.Record(Event{
					Kind:      KindGossipDelivery,
					Outcome:   OutcomeAttempted,
					MessageID: testUUID(p*perProducer + i),
					Peer:      fmt.Sprintf("peer-%d", p),
				})
			}
		}(p)
	}
	// Concurrent readers must never observe a torn or inconsistent page.
	stop := make(chan struct{})
	var readWG sync.WaitGroup
	for rd := 0; rd < 4; rd++ {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				page := r.Snapshot(64)
				if page.Count > page.Capacity {
					t.Errorf("retained count %d exceeds capacity %d", page.Count, page.Capacity)
				}
				// Sequences within a page must be strictly increasing.
				for i := 1; i < len(page.Events); i++ {
					if page.Events[i].Seq <= page.Events[i-1].Seq {
						t.Errorf("page sequences not increasing: %d after %d",
							page.Events[i].Seq, page.Events[i-1].Seq)
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	readWG.Wait()

	c := r.Counters()
	wantProduced := uint64(producers * perProducer)
	// Every produced event is either recorded, dropped for contention, or
	// (once recorded) later evicted or retained. The hard invariants:
	// recorded + contention drops == produced (no invalid events here),
	// and evicted/retained never exceed recorded.
	if c.Recorded+c.DroppedContention != wantProduced {
		t.Errorf("accounting mismatch: recorded=%d dropped=%d sum=%d want=%d",
			c.Recorded, c.DroppedContention, c.Recorded+c.DroppedContention, wantProduced)
	}
	page := r.Snapshot(1000)
	if page.Count > 256 {
		t.Errorf("capacity violated: %d retained", page.Count)
	}
}

// --- Config validation ---

func TestConfigValidation(t *testing.T) {
	if _, err := NewRecorder("n", Config{Enabled: true, Capacity: 0}); err != nil {
		t.Errorf("zero capacity must select the default: %v", err)
	}
	if _, err := NewRecorder("n", Config{Enabled: true, Capacity: MaxCapacity + 1}); err == nil {
		t.Error("expected capacity above MaxCapacity to be rejected")
	}
	if _, err := NewRecorder("n", Config{Enabled: true, Capacity: -1}); err == nil {
		t.Error("expected negative capacity to be rejected (0 selects the default)")
	}
	if _, err := NewRecorder("n", Config{Enabled: true, RetentionWindow: MinRetentionWindow - time.Second}); err == nil {
		t.Error("expected retention below MinRetentionWindow to be rejected")
	}
	if _, err := NewRecorder("n", Config{Enabled: true, RetentionWindow: MaxRetentionWindow + time.Hour}); err == nil {
		t.Error("expected retention above MaxRetentionWindow to be rejected")
	}
	if _, err := NewRecorder(strings.Repeat("n", maxIDBytes+1), Config{Enabled: true}); err == nil {
		t.Error("expected oversized node identity to be rejected")
	}
	r := mustRecorder(t, Config{})
	capacity, window := r.Retention()
	if capacity != DefaultCapacity || window != DefaultRetentionWindow {
		t.Errorf("expected defaults (%d,%s), got (%d,%s)", DefaultCapacity, DefaultRetentionWindow, capacity, window)
	}
}

// --- Reason sanitization ---

func TestSanitizeReasonBounds(t *testing.T) {
	long := strings.Repeat("x", maxReasonBytes*2)
	out := SanitizeReason(long)
	if len(out) > maxReasonBytes {
		t.Errorf("sanitized reason %d bytes exceeds bound %d", len(out), maxReasonBytes)
	}
	ctrl := SanitizeReason("bad\nreason\twith\x00control")
	if strings.ContainsAny(ctrl, "\n\t\x00") {
		t.Errorf("control characters must be replaced: %q", ctrl)
	}
	if SanitizeReason("") != "" {
		t.Error("empty reason must stay empty")
	}
}

// --- Benchmarks (telemetry recording overhead) ---

func BenchmarkRecordEnabled(b *testing.B) {
	r, err := NewRecorder("bench-node", Config{Enabled: true, Capacity: 1024})
	if err != nil {
		b.Fatal(err)
	}
	ev := Event{Kind: KindGossipDelivery, Outcome: OutcomeAttempted, MessageID: testUUID(1), Peer: "gossipgrid-1"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev.Seq = 0 // Recorder assigns; keep the input identical each iteration
		r.Record(ev)
	}
}

func BenchmarkRecordDisabled(b *testing.B) {
	r, err := NewRecorder("bench-node", Config{Enabled: false})
	if err != nil {
		b.Fatal(err)
	}
	ev := Event{Kind: KindGossipDelivery, Outcome: OutcomeAttempted, MessageID: testUUID(1), Peer: "gossipgrid-1"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Record(ev)
	}
}

func BenchmarkRecordNil(b *testing.B) {
	var r *Recorder
	ev := Event{Kind: KindGossipDelivery, Outcome: OutcomeAttempted, MessageID: testUUID(1), Peer: "gossipgrid-1"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Record(ev)
	}
}

// BenchmarkRecordParallel measures concurrent producers against one recorder
// and reports the outcome accounting separately (section 11): successful
// recordings vs attempts dropped because the recorder was momentarily busy.
// Producers never wait, so contention drops are the honest cost of the
// nonblocking producer contract under load.
func BenchmarkRecordParallel(b *testing.B) {
	r, err := NewRecorder("bench-node", Config{Enabled: true, Capacity: 4096})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ev := Event{Kind: KindGossipInbound, Outcome: OutcomeInserted, MessageID: testUUID(2), Peer: "gossipgrid-2"}
		for pb.Next() {
			r.Record(ev)
		}
	})
	b.StopTimer()
	c := r.Counters()
	b.Logf("recordings=%d contention_dropped=%d invalid_dropped=%d", c.Recorded, c.DroppedContention, c.DroppedInvalid)
}

func BenchmarkSnapshot(b *testing.B) {
	r, err := NewRecorder("bench-node", Config{Enabled: true, Capacity: 1024})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 1024; i++ {
		r.Record(validEvent(testUUID(i % 1000)))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = r.Snapshot(100)
	}
}
