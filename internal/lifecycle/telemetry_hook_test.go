package lifecycle

import (
	"errors"
	"testing"

	"gossipgrid/internal/telemetry"
)

// Telemetry hook instrumentation tests (Milestone 6B Stage 2): the
// lifecycle transition boundary. The hook is the single authoritative
// observation point — it fires only for transitions actually committed to
// the machine's state and log, never for rejected ones, and installing or
// removing it never changes transition behavior.

func TestTransitionHookObservesCommittedTransitions(t *testing.T) {
	m := NewMachine(nil)
	var calls [][3]string
	m.SetTransitionHook(func(prev, next, reason string) {
		calls = append(calls, [3]string{prev, next, reason})
	})

	if err := m.transition(DISCOVERING, "local dependencies ready"); err != nil {
		t.Fatalf("transition to DISCOVERING: %v", err)
	}
	if err := m.transition(READY, "epoch accepted"); err != nil {
		t.Fatalf("transition to READY: %v", err)
	}

	if len(calls) != 2 {
		t.Fatalf("hook fired %d time(s), want 2", len(calls))
	}
	want := [][3]string{
		{"STARTING", "DISCOVERING", "local dependencies ready"},
		{"DISCOVERING", "READY", "epoch accepted"},
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Errorf("hook call %d = %v, want %v", i, calls[i], want[i])
		}
	}

	// The hook fires AFTER the transition is committed: the machine state
	// and the transition log agree with the hook observations (the log is
	// newest-first; the hook order is chronological).
	snap := m.Snapshot()
	if snap.State != READY || snap.PreviousState != DISCOVERING {
		t.Errorf("machine state after transitions = %v (prev %v), want READY (prev DISCOVERING)",
			snap.State, snap.PreviousState)
	}
	if len(snap.Transitions) != 2 {
		t.Fatalf("transition log has %d entries, want 2", len(snap.Transitions))
	}
}

func TestRejectedTransitionNeverFiresTheHook(t *testing.T) {
	m := NewMachine(nil)
	fired := 0
	m.SetTransitionHook(func(prev, next, reason string) { fired++ })

	// STARTING -> READY is not in the transition table: the transition is
	// rejected and the hook must NOT fire (no fabricated observation).
	err := m.transition(READY, "attempted from an unauthorized state")
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("error = %v, want ErrInvalidTransition", err)
	}
	if fired != 0 {
		t.Errorf("hook fired %d time(s) for a rejected transition, want 0", fired)
	}
	if m.State() != STARTING {
		t.Errorf("state = %v after a rejected transition, want STARTING", m.State())
	}
}

func TestHookIsOptionalAndRemovable(t *testing.T) {
	// Default: no hook installed; transitions behave identically.
	m := NewMachine(nil)
	if err := m.transition(DISCOVERING, "r1"); err != nil {
		t.Fatalf("transition: %v", err)
	}

	// A hook can be installed and later removed (nil); removal never
	// changes transition behavior.
	fired := 0
	m.SetTransitionHook(func(prev, next, reason string) { fired++ })
	if err := m.transition(READY, "r2"); err != nil {
		t.Fatalf("transition: %v", err)
	}
	if fired != 1 {
		t.Errorf("hook fired %d time(s), want 1", fired)
	}
	m.SetTransitionHook(nil)
	if err := m.transition(DEGRADED, "r3"); err != nil {
		t.Fatalf("transition: %v", err)
	}
	if fired != 1 {
		t.Errorf("hook fired after removal (%d total), want it to stop at 1", fired)
	}
	if m.State() != DEGRADED {
		t.Errorf("state = %v, want DEGRADED", m.State())
	}
}

func TestHookWiredToTelemetryRecorderRecordsLifecycleEvents(t *testing.T) {
	rec, err := telemetry.NewRecorder("node-hook-test", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	m := NewMachine(nil)
	// This is exactly the wiring main.go performs.
	m.SetTransitionHook(func(prev, next, reason string) {
		rec.RecordLifecycle(prev, next, reason)
	})

	if err := m.transition(DISCOVERING, "local dependencies ready"); err != nil {
		t.Fatalf("transition: %v", err)
	}
	if err := m.transition(SYNCING, "epoch authorized"); err != nil {
		t.Fatalf("transition: %v", err)
	}

	page := rec.Snapshot(10)
	if page.Count != 2 {
		t.Fatalf("expected 2 lifecycle events, got %d", page.Count)
	}
	// Events are oldest-first in the retained page.
	first, second := page.Events[0], page.Events[1]
	if first.Kind != telemetry.KindLifecycle || first.Outcome != telemetry.OutcomeTransitioned {
		t.Errorf("first event kind/outcome = %v/%v, want lifecycle/transitioned", first.Kind, first.Outcome)
	}
	if first.PrevState != "STARTING" || first.NewState != "DISCOVERING" || first.Reason != "local dependencies ready" {
		t.Errorf("first event = %+v, want STARTING -> DISCOVERING with the transition reason", first)
	}
	if second.PrevState != "DISCOVERING" || second.NewState != "SYNCING" {
		t.Errorf("second event = %+v, want DISCOVERING -> SYNCING", second)
	}
}
