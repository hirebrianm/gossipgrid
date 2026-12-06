package telemetry

import (
	"strings"
	"testing"
)

// Telemetry-disabled allocation regressions (Milestone 6B Stage 2,
// section 7): every typed recording helper must return immediately on a
// nil or disabled recorder BEFORE constructing or sanitizing the event —
// telemetry-disabled operation performs no reason sanitization, no event
// construction, and no allocation, even when the caller passes a long
// free-text reason that would otherwise be formatted and truncated.
func TestDisabledHelpersAvoidAllocation(t *testing.T) {
	// A long free-text reason: on an enabled recorder this would be
	// sanitized (allocation + truncation); on a disabled/nil recorder the
	// helper must not even look at it.
	longReason := strings.Repeat("x", maxReasonBytes*4)
	const msgID = "019c0f1e-6c0a-7c00-8000-000000000000"

	// (1) Disabled recorder.
	disabled := mustRecorder(t, Config{Enabled: false, Capacity: 64})
	allocs := testing.AllocsPerRun(2000, func() {
		disabled.RecordMessageLocal(msgID)
		disabled.RecordGossipDelivery(msgID, "gossipgrid-1", 1, OutcomeFailed, longReason)
		disabled.RecordGossipInbound(msgID, "gossipgrid-0", OutcomeDuplicate, longReason)
		disabled.RecordAntiEntropy("gossipgrid-1", OutcomeCommitted, "", Counts{Inserted: 3}, longReason)
		disabled.RecordBootstrap("gossipgrid-0", OutcomeComplete, Counts{Inserted: 3}, longReason)
		disabled.RecordLifecycle("SYNCING", "READY", longReason)
		disabled.RecordInitialSync(2, longReason)
	})
	if allocs != 0 {
		t.Errorf("disabled-recorder helpers allocated %v alloc(s) per run, want 0", allocs)
	}

	// (2) Nil recorder (the explicit telemetry-unset mode): the same
	// guarantee — the nil guard precedes every allocation path.
	var nilRec *Recorder
	allocs = testing.AllocsPerRun(2000, func() {
		nilRec.RecordMessageLocal(msgID)
		nilRec.RecordGossipDelivery(msgID, "gossipgrid-1", 1, OutcomeFailed, longReason)
		nilRec.RecordGossipInbound(msgID, "gossipgrid-0", OutcomeDuplicate, longReason)
		nilRec.RecordAntiEntropy("gossipgrid-1", OutcomeCommitted, "", Counts{Inserted: 3}, longReason)
		nilRec.RecordBootstrap("gossipgrid-0", OutcomeComplete, Counts{Inserted: 3}, longReason)
		nilRec.RecordLifecycle("SYNCING", "READY", longReason)
		nilRec.RecordInitialSync(2, longReason)
	})
	if allocs != 0 {
		t.Errorf("nil-recorder helpers allocated %v alloc(s) per run, want 0", allocs)
	}

	// Sanity: nothing was recorded by either path.
	if c := disabled.Counters(); c.Recorded != 0 {
		t.Errorf("disabled recorder recorded %d events, want 0", c.Recorded)
	}
}
