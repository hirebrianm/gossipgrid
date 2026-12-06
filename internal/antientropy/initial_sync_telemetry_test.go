package antientropy

import (
	"testing"

	"gossipgrid/internal/telemetry"
)

// Initial-sync barrier telemetry instrumentation test (Milestone 6B
// Stage 2): the barrier flip is the single established completion
// boundary. The event fires exactly once — on the call that transitions
// pending -> complete — never for rejected, duplicate, or post-completion
// calls, and a nil recorder is a silent no-op that never affects the
// barrier decision.

func newTelTestRecorder(t *testing.T) *telemetry.Recorder {
	t.Helper()
	rec, err := telemetry.NewRecorder("node-initial-sync", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return rec
}

func TestInitialSyncBarrierRecordsSingleCompletionEvent(t *testing.T) {
	rec := newTelTestRecorder(t)
	tracker := NewInitialSyncTracker(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}, "gossipgrid-0")
	tracker.SetTelemetry(rec)

	// First expected peer: barrier still pending — no event.
	if tracker.RecordComplete("gossipgrid-1") {
		t.Error("barrier flipped on the first of two expected peers")
	}
	// A peer outside the configured membership never counts — no event.
	if tracker.RecordComplete("gossipgrid-stale") {
		t.Error("unexpected peer flipped the barrier")
	}
	if page := rec.Snapshot(10); page.Count != 0 {
		t.Errorf("non-flipping calls must not record events, got %d", page.Count)
	}

	// Last outstanding expected peer: the single flip — exactly one event.
	if !tracker.RecordComplete("gossipgrid-2") {
		t.Fatal("barrier did not flip on the last outstanding expected peer")
	}
	page := rec.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected exactly 1 initial_sync event, got %d", page.Count)
	}
	ev := page.Events[0]
	if ev.Kind != telemetry.KindInitialSync || ev.Outcome != telemetry.OutcomeComplete {
		t.Errorf("event kind/outcome = %v/%v, want initial_sync/complete", ev.Kind, ev.Outcome)
	}
	// The barrier counts PEERS, and the count must be reported in the
	// correctly-named PeersSynchronized aggregate — never in a
	// records-retained field (a peer count is not a record count).
	if ev.Counts.PeersSynchronized != 2 {
		t.Errorf("completed peer count = %d, want 2", ev.Counts.PeersSynchronized)
	}
	if ev.Counts.Inserted != 0 || ev.Counts.Fetched != 0 || ev.Counts.Inventoried != 0 {
		t.Errorf("initial-sync completion must not fabricate record counts: %+v", ev.Counts)
	}
	if ev.Reason == "" {
		t.Error("completion event must carry its reason")
	}

	// One-shot: post-completion calls return false and record nothing more
	// (including a repeat for the peer that completed the barrier).
	if tracker.RecordComplete("gossipgrid-2") || tracker.RecordComplete("gossipgrid-1") {
		t.Error("barrier flip must be one-shot")
	}
	if page2 := rec.Snapshot(10); page2.Count != 1 {
		t.Errorf("post-completion calls must not record events, got %d", page2.Count)
	}
}

func TestInitialSyncNilRecorderIsSilentNoOp(t *testing.T) {
	// No SetTelemetry call: the disabled state. The barrier decision and
	// the flip return value are unchanged and nothing panics.
	tracker := NewInitialSyncTracker(
		[]string{"gossipgrid-0", "gossipgrid-1"}, "gossipgrid-0")
	if tracker.RecordComplete("gossipgrid-1") != true {
		t.Error("barrier must flip without a recorder configured")
	}
	if !tracker.Complete() {
		t.Error("tracker must report complete without a recorder configured")
	}
}

func TestInitialSyncVacuousBarrierRecordsNothing(t *testing.T) {
	// Single-replica deployment: the barrier is vacuously satisfied at
	// construction; there is no flip boundary and no event.
	rec := newTelTestRecorder(t)
	tracker := NewInitialSyncTracker([]string{"gossipgrid-0"}, "gossipgrid-0")
	tracker.SetTelemetry(rec)
	if !tracker.Complete() {
		t.Error("vacuous barrier must be complete immediately")
	}
	if page := rec.Snapshot(10); page.Count != 0 {
		t.Errorf("vacuous barrier must not record an initial_sync event, got %d", page.Count)
	}
}
