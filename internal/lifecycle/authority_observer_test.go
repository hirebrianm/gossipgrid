package lifecycle

import (
	"context"
	"testing"
	"time"

	"gossipgrid/internal/telemetry"
)

// Authority-context regressions (Milestone 6B Stage 2, section 5): the
// composition-root wiring that publishes the established authority context
// to the telemetry recorder (lifeCtrl.SetAuthorityObserver ->
// telRec.SetAuthority) and the source-grounded stamping policy it feeds:
//
//   - unavailable authority: no observer firing; recorded events keep an
//     EMPTY (unknown) authority context;
//   - accepted metadata: the observer fires with the accepted
//     cluster/epoch; subsequent events are stamped with it;
//   - epoch change: previously recorded events NEVER retroactively change
//     (they keep the epoch in effect at record time); only NEW events
//     carry the new epoch;
//   - transient unavailability after acceptance: the last established
//     context remains (an error does not retract it; unknown is never
//     fabricated).
//
// The wiring below mirrors main.go exactly (transition hook through
// TelemetryReasonCode + authority observer through SetAuthority).

// authorityTestEpochID is a distinct epoch identity for the epoch-change
// phase.
const authorityTestEpochID = "0190e8a3-1c2d-7000-9000-222222222222"

// markerEventID is a canonical UUID used as a message-ID marker so the
// test can find its own recorded events among any transition-hook events.
const markerEventID = "0190e8a2-6b0c-7000-8000-0000000000aa"

func TestAuthorityObserverStampsRecordTimeContext(t *testing.T) {
	rec, err := telemetry.NewRecorder("node-auth-test", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}

	// The metadata source starts UNAVAILABLE: no authority can be
	// established.
	src := NewFakeMetadataSourceUnavailable()
	binding := &fakeBindingStoreWithMessages{}
	m := NewMachine(nil)
	ctrl := NewController(Config{
		MetadataPollInterval: 20 * time.Millisecond,
		NodeID:               "gossipgrid-9",
		Enabled:              true,
	}, m, src, binding, nil)

	// Notify channel: fires each time the controller accepts fresh, valid
	// metadata (the observer contract).
	accepted := make(chan [2]string, 16)

	// The production wiring (main.go): the observer publishes the
	// established context to the recorder; the transition hook records
	// lifecycle transitions with bounded reason codes.
	ctrl.SetAuthorityObserver(func(clusterID, epochID string) {
		rec.SetAuthority(clusterID, epochID)
		accepted <- [2]string{clusterID, epochID}
	})
	m.SetTransitionHook(func(prev, next, reason string) {
		rec.RecordLifecycle(prev, next, TelemetryReasonCode(reason))
	})

	ctx := context.Background()
	if err := ctrl.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer ctrl.Stop(context.Background())

	// (1) UNAVAILABLE AUTHORITY: Start's initial read failed, so no
	// observer fired. Record a marker event: its authority context must
	// be EMPTY (unknown authority remains unknown — it is never
	// fabricated from a failed read).
	recordMarker(t, rec, "phase-1-unavailable")
	if ev := findMarker(t, rec, "phase-1-unavailable"); ev == nil {
		t.Fatal("marker event phase-1 not found")
	} else {
		if ev.ClusterID != "" || ev.EpochID != "" {
			t.Errorf("phase-1 event authority = (%q, %q), want empty (unknown authority remains unknown)", ev.ClusterID, ev.EpochID)
		}
	}
	assertNoAuthority(t, accepted, "phase 1 (unavailable metadata)")

	// (2) ACCEPTED METADATA: the operator's pending authorization becomes
	// observable. The worker accepts it; the observer fires with the
	// accepted identities.
	src.SetMetadata(pendingMeta())
	got := waitAuthority(t, accepted, "phase 2 (first acceptance)")
	if got[0] != testClusterID || got[1] != testEpochID {
		t.Fatalf("observer fired with (%q, %q), want (%q, %q)", got[0], got[1], testClusterID, testEpochID)
	}
	// Events recorded AFTER acceptance carry the established context.
	recordMarker(t, rec, "phase-2-established")
	if ev := findMarker(t, rec, "phase-2-established"); ev == nil {
		t.Fatal("marker event phase-2 not found")
	} else {
		if ev.ClusterID != testClusterID || ev.EpochID != testEpochID {
			t.Errorf("phase-2 event authority = (%q, %q), want the established (%q, %q)", ev.ClusterID, ev.EpochID, testClusterID, testEpochID)
		}
	}

	// (3) EPOCH CHANGE: a new epoch becomes authoritative. The observer
	// fires with the NEW identities; NEW events carry the new epoch; the
	// phase-2 event (recorded under the previous epoch) is NEVER
	// retroactively relabeled.
	newMeta := pendingMeta()
	newMeta.EpochID = authorityTestEpochID
	src.SetMetadata(newMeta)
	got = waitAuthority(t, accepted, "phase 3 (epoch change)")
	if got[1] != authorityTestEpochID {
		t.Fatalf("observer fired with epoch %q after the epoch change, want %q", got[1], authorityTestEpochID)
	}
	recordMarker(t, rec, "phase-3-new-epoch")
	if ev := findMarker(t, rec, "phase-3-new-epoch"); ev == nil {
		t.Fatal("marker event phase-3 not found")
	} else {
		if ev.ClusterID != testClusterID || ev.EpochID != authorityTestEpochID {
			t.Errorf("phase-3 event authority = (%q, %q), want (%q, %q)", ev.ClusterID, ev.EpochID, testClusterID, authorityTestEpochID)
		}
	}
	// The phase-2 event STILL carries the previous epoch: a later
	// SetAuthority never relabels already-committed events.
	if ev := findMarker(t, rec, "phase-2-established"); ev == nil {
		t.Fatal("marker event phase-2 disappeared")
	} else if ev.EpochID != testEpochID {
		t.Errorf("phase-2 event was retroactively relabeled to epoch %q (want %q)", ev.EpochID, testEpochID)
	}

	// (4) TRANSIENT UNAVAILABILITY AFTER ACCEPTANCE: the source becomes
	// unavailable. Wait until the worker has observed the unavailability
	// (a deterministic condition, not a fixed sleep), then record a
	// marker: the observer does NOT fire with empty identities, and the
	// last established context remains stamped on new events (an error
	// does not retract an established authority; consumers must treat the
	// retained context as historical, not as fresh evidence).
	before := src.ReadCount()
	src.SetUnavailable()
	waitUntil(t, func() bool { return src.ReadCount() > before }, "worker to observe the unavailable source")
	recordMarker(t, rec, "phase-4-source-down")
	if ev := findMarker(t, rec, "phase-4-source-down"); ev == nil {
		t.Fatal("marker event phase-4 not found")
	} else {
		if ev.EpochID != authorityTestEpochID {
			t.Errorf("phase-4 event authority epoch = %q, want the last established %q (unavailability must not retract it)", ev.EpochID, authorityTestEpochID)
		}
	}
	assertNoAuthority(t, accepted, "phase 4 (transient unavailability)")
}

// waitAuthority waits (bounded) for the next observer firing and returns
// the observed cluster/epoch identities.
func waitAuthority(t *testing.T, ch chan [2]string, phase string) [2]string {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for the authority observer to fire: %s", phase)
		return [2]string{}
	}
}

// assertNoAuthority fails if the observer fired unexpectedly during a
// phase where no fresh, valid metadata can be accepted.
func assertNoAuthority(t *testing.T, ch chan [2]string, phase string) {
	t.Helper()
	select {
	case a := <-ch:
		t.Fatalf("observer fired with %v during %s, but no fresh, valid metadata can be accepted", a, phase)
	default:
	}
}

// waitUntil waits (bounded) for cond to become true.
func waitUntil(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// recordMarker records one marker event (a canonical message-local event
// carrying the given tag in its reason) through the recorder.
func recordMarker(t *testing.T, rec *telemetry.Recorder, tag string) {
	t.Helper()
	rec.Record(telemetry.Event{
		Kind:      telemetry.KindMessageLocal,
		Outcome:   telemetry.OutcomeStored,
		MessageID: markerEventID,
		Reason:    tag,
	})
}

// findMarker returns the recorded event with the given tag reason, or nil.
func findMarker(t *testing.T, rec *telemetry.Recorder, tag string) *telemetry.Event {
	t.Helper()
	page := rec.Snapshot(512)
	for i := range page.Events {
		if page.Events[i].Reason == tag {
			return &page.Events[i]
		}
	}
	return nil
}
