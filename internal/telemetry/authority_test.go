package telemetry

import (
	"strings"
	"sync"
	"testing"
)

// Authority-context regression tests (Milestone 6B Stage 2 architect
// review): events must carry the authority context established AT RECORD
// TIME, unknown authority must stay unknown, and a later SetAuthority must
// never retroactively relabel previously retained events.

func TestSetAuthorityStampsRecordedEvents(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	r.SetAuthority("cluster-a", "epoch-1")
	r.Record(validEvent(testUUID(1)))

	page := r.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected 1 event, got %d", page.Count)
	}
	if page.Events[0].ClusterID != "cluster-a" || page.Events[0].EpochID != "epoch-1" {
		t.Errorf("event authority = (%q,%q), want (cluster-a, epoch-1)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
}

func TestUnknownAuthorityStaysUnknown(t *testing.T) {
	// No SetAuthority call (lifecycle protection disabled, or no accepted
	// metadata yet): events carry EMPTY authority fields. The recorder
	// never infers or fabricates an authority context.
	r := mustRecorder(t, Config{Enabled: true})
	r.Record(validEvent(testUUID(1)))
	page := r.Snapshot(10)
	if page.Events[0].ClusterID != "" || page.Events[0].EpochID != "" {
		t.Errorf("unknown authority must stay unknown, got (%q,%q)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
	// Explicit clearing publishes empty (unknown) context for subsequent
	// events — wiring may retract a context, never invent one.
	r.SetAuthority("cluster-a", "epoch-1")
	r.SetAuthority("", "")
	r.Record(validEvent(testUUID(2)))
	page = r.Snapshot(10)
	if page.Events[1].ClusterID != "" || page.Events[1].EpochID != "" {
		t.Errorf("cleared authority must stamp unknown, got (%q,%q)",
			page.Events[1].ClusterID, page.Events[1].EpochID)
	}
}

func TestSetAuthorityNeverRelabelsRetainedEvents(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	r.SetAuthority("cluster-a", "epoch-1")
	r.Record(validEvent(testUUID(1)))
	r.Record(validEvent(testUUID(2)))

	// The cluster moves to a new epoch. Previously retained events KEEP
	// the epoch under which they were recorded — consumers can then tell
	// stale-epoch history from current-epoch activity.
	r.SetAuthority("cluster-a", "epoch-2")
	r.Record(validEvent(testUUID(3)))

	page := r.Snapshot(10)
	if page.Count != 3 {
		t.Fatalf("expected 3 events, got %d", page.Count)
	}
	if page.Events[0].EpochID != "epoch-1" || page.Events[1].EpochID != "epoch-1" {
		t.Errorf("old events must keep epoch-1, got (%q,%q)",
			page.Events[0].EpochID, page.Events[1].EpochID)
	}
	if page.Events[2].EpochID != "epoch-2" {
		t.Errorf("new event must carry epoch-2, got %q", page.Events[2].EpochID)
	}
}

func TestInvalidAuthorityUpdatesAreIgnored(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true})
	r.SetAuthority("cluster-a", "epoch-1")
	// Oversized, control-character, and invalid-UTF-8 updates are ignored
	// entirely: the last valid context is retained (wiring mistakes can
	// never inject malformed authority material into events).
	r.SetAuthority(strings.Repeat("c", maxAuthorityBytes+1), "epoch-1")
	r.SetAuthority("cluster-a", "epoch\n2")
	r.SetAuthority("cluster-a", string([]byte{0xff, 0xfe}))
	r.Record(validEvent(testUUID(1)))
	page := r.Snapshot(10)
	if page.Events[0].ClusterID != "cluster-a" || page.Events[0].EpochID != "epoch-1" {
		t.Errorf("invalid authority updates must be ignored, got (%q,%q)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
}

func TestAuthorityFieldValidationBounds(t *testing.T) {
	// ValidateEvent enforces the authority bounds on the wire path too
	// (defense in depth for remote pages).
	r := mustRecorder(t, Config{Enabled: true})
	ev := validEvent(testUUID(1))
	ev.ClusterID = strings.Repeat("c", maxAuthorityBytes+1)
	r.Record(ev)
	ev = validEvent(testUUID(2))
	ev.EpochID = "epoch\x00injected"
	r.Record(ev)
	if c := r.Counters(); c.DroppedInvalid != 2 {
		t.Errorf("expected 2 invalid drops for oversized/control-char authority fields, got %d", c.DroppedInvalid)
	}
	// The bound itself is accepted.
	ev = validEvent(testUUID(3))
	ev.ClusterID = strings.Repeat("c", maxAuthorityBytes)
	r.Record(ev)
	if c := r.Counters(); c.DroppedInvalid != 2 || c.Recorded != 1 {
		t.Errorf("authority field at the bound must be accepted: %+v", c)
	}
}

func TestSetAuthorityConcurrentWithRecording(t *testing.T) {
	// SetAuthority is an atomic swap: concurrent recording and authority
	// updates never race, block, or panic. Events carry SOME context that
	// was valid at their record time (one of the published values or the
	// initial unknown state) — never a torn or fabricated combination.
	r := mustRecorder(t, Config{Enabled: true, Capacity: 256})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; ; j++ {
				select {
				case <-stop:
					return
				default:
				}
				r.SetAuthority("cluster-a", "epoch-x")
				r.Record(validEvent(testUUID(1 + (i*7919+j)%9000)))
				select {
				case <-stop:
					return
				default:
				}
				r.SetAuthority("cluster-b", "epoch-y")
			}
		}(i)
	}
	// Let the producers run, then stop them and verify the retained page.
	for i := 0; i < 50000; i++ {
		r.Snapshot(8)
	}
	close(stop)
	wg.Wait()
	page := r.Snapshot(8)
	for _, ev := range page.Events {
		switch ev.EpochID {
		case "", "epoch-x", "epoch-y":
		default:
			t.Errorf("torn or fabricated authority context: (%q,%q)", ev.ClusterID, ev.EpochID)
		}
		if (ev.ClusterID == "") != (ev.EpochID == "") {
			t.Errorf("cluster and epoch must be stamped together: (%q,%q)", ev.ClusterID, ev.EpochID)
		}
	}
}
