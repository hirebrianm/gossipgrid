package gossip

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/telemetry"
)

// Outbound gossip delivery telemetry regressions (Milestone 6B Stage 2,
// section 7). These exercise the ACTUAL production delivery path
// (attemptDelivery) with the injectable delivery/selector dependencies the
// gossip suite already uses, and verify the instrumentation boundaries:
//
//   - a delivery ATTEMPT is recorded only after lifecycle admission passed
//     and immediately before the transport send: a locally blocked request
//     produces NO attempted event;
//   - an attempt is NOT a confirmed acknowledgment: the acknowledged event
//     is recorded only after a successful validated transport response;
//   - a failed delivery carries the engine's bounded, typed error
//     classification as the reason (never a raw error string);
//   - retries are attempts with Attempt > 1 (per-attempt accounting);
//   - telemetry-disabled operation is behaviorally equivalent and records
//     nothing.

// flakyDelivery fails the first N calls per peer identity and succeeds
// afterward (deterministic transient-failure-then-recovery simulation).
type flakyDelivery struct {
	mu       sync.Mutex
	calls    map[string]int
	failN    map[string]int
	allCalls int
}

func newFlakyDelivery(failN map[string]int) *flakyDelivery {
	return &flakyDelivery{calls: map[string]int{}, failN: failN}
}

func (f *flakyDelivery) Send(_ context.Context, target PeerTarget, msg peertls.MessageWire) (*peertls.MessageWire, error) {
	f.mu.Lock()
	f.allCalls++
	f.calls[target.ExpectedIdentity]++
	n := f.calls[target.ExpectedIdentity]
	limit := f.failN[target.ExpectedIdentity]
	f.mu.Unlock()
	if n <= limit {
		// A generic transport error classifies as transient (not a typed
		// peertls error), mirroring a connection reset.
		return nil, errors.New("connection reset by peer")
	}
	return &peertls.MessageWire{ID: msg.ID, Body: msg.Body, Origin: msg.Origin, CreatedAt: msg.CreatedAt}, nil
}

func (f *flakyDelivery) totalCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.allCalls
}

// newTelEngine builds a single-peer engine with telemetry installed before
// Start (the documented SetTelemetry contract) and returns the engine, the
// recorder, and the peer target.
func newTelEngine(t *testing.T, del Delivery, enabled bool, target PeerTarget) (*Engine, *telemetry.Recorder) {
	t.Helper()
	cfg := testConfig()
	cfg.Rounds = 1
	cfg.MaxAttempts = 3
	cfg.RetryBase = 5 * time.Millisecond
	cfg.RetryMax = 20 * time.Millisecond
	sel := &staticSelector{peers: []PeerTarget{target}}
	rec, err := telemetry.NewRecorder("gossipgrid-0", telemetry.Config{Enabled: enabled})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	e := New(cfg, sel, del, nil)
	e.SetTelemetry(rec)
	if err := e.Start(context.Background()); err != nil {
		t.Fatalf("engine Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.Stop(ctx)
	})
	return e, rec
}

// deliveryEvents returns the recorded gossip_delivery events oldest-first.
func deliveryEvents(t *testing.T, rec *telemetry.Recorder) []telemetry.Event {
	t.Helper()
	page := rec.Snapshot(100)
	var out []telemetry.Event
	for _, ev := range page.Events {
		if ev.Kind == telemetry.KindGossipDelivery {
			out = append(out, ev)
		}
	}
	return out
}

// drainWait waits (bounded) for the engine to finish all work.
func drainWait(t *testing.T, e *Engine) {
	t.Helper()
	if !waitUntil(t, 3*time.Second, func() bool {
		st := e.Stats()
		return st.QueueDepth == 0 && st.PendingWork == 0 && st.DelayedRetries == 0
	}) {
		t.Fatal("engine did not drain within deadline")
	}
}

func testPeerTarget() PeerTarget {
	return PeerTarget{DialAddr: "127.0.0.1:8441", ExpectedIdentity: "gossipgrid-1.suffix", PodIdentity: "gossipgrid-1"}
}

// TestOutboundGossipTelemetryAttemptThenAck: a successful delivery records
// exactly one attempted event (before the transport send) and one
// acknowledged event (after the validated response), both at attempt 1. An
// attempt is never conflated with a confirmed acknowledgment.
func TestOutboundGossipTelemetryAttemptThenAck(t *testing.T) {
	del := newFakeDelivery()
	e, rec := newTelEngine(t, del, true, testPeerTarget())

	msgID := "019c0f1e-6c0a-7c00-8000-0000000000b0"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msgID, "hello")})
	drainWait(t, e)

	events := deliveryEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 delivery events (attempted + acknowledged), got %d: %+v", len(events), events)
	}
	if events[0].Outcome != telemetry.OutcomeAttempted || events[0].Attempt != 1 {
		t.Errorf("first event = %+v, want attempted at attempt 1", events[0])
	}
	if events[1].Outcome != telemetry.OutcomeAcknowledged || events[1].Attempt != 1 {
		t.Errorf("second event = %+v, want acknowledged at attempt 1", events[1])
	}
	for _, ev := range events {
		if ev.MessageID != msgID {
			t.Errorf("event message ID = %q, want %q", ev.MessageID, msgID)
		}
		// The destination is the intended authenticated peer identity
		// (the per-peer bookkeeping key), never a raw network address.
		if ev.Peer != "gossipgrid-1" {
			t.Errorf("event peer = %q, want the logical peer identity gossipgrid-1", ev.Peer)
		}
	}
	if e.Stats().SuccessfulAcks != 1 {
		t.Errorf("expected 1 successful ack, got %d", e.Stats().SuccessfulAcks)
	}
}

// TestOutboundGossipTelemetryTransientFailureRetry: a transient failure
// records failed at attempt 1 with the bounded typed classification
// ("transient" — never the raw error string), and the retry records a new
// attempt/acknowledgment pair at attempt 2. Retries are attempts with
// Attempt > 1.
func TestOutboundGossipTelemetryTransientFailureRetry(t *testing.T) {
	del := newFlakyDelivery(map[string]int{"gossipgrid-1.suffix": 1})
	e, rec := newTelEngine(t, del, true, testPeerTarget())

	msgID := "019c0f1e-6c0a-7c00-8000-0000000000b1"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msgID, "retry me")})
	drainWait(t, e)

	events := deliveryEvents(t, rec)
	type want struct {
		outcome telemetry.Outcome
		attempt int
		reason  string
	}
	wantSeq := []want{
		{telemetry.OutcomeAttempted, 1, ""},
		{telemetry.OutcomeFailed, 1, "transient"},
		{telemetry.OutcomeAttempted, 2, ""},
		{telemetry.OutcomeAcknowledged, 2, ""},
	}
	if len(events) != len(wantSeq) {
		t.Fatalf("expected %d delivery events, got %d: %+v", len(wantSeq), len(events), events)
	}
	for i, w := range wantSeq {
		ev := events[i]
		if ev.Outcome != w.outcome || ev.Attempt != w.attempt || ev.Reason != w.reason {
			t.Errorf("event %d = %+v, want outcome=%v attempt=%d reason=%q", i, ev, w.outcome, w.attempt, w.reason)
		}
		if ev.MessageID != msgID {
			t.Errorf("event %d message ID = %q, want %q", i, ev.MessageID, msgID)
		}
	}
	if del.totalCalls() != 2 {
		t.Errorf("expected exactly 2 transport calls, got %d", del.totalCalls())
	}
}

// TestOutboundGossipTelemetryPermanentFailure: a permanent rejection
// records failed at attempt 1 with the bounded typed classification
// ("permanent"), makes no further attempts (no retry chain), and the
// recorded reason is the classification — never the raw error or response
// body.
func TestOutboundGossipTelemetryPermanentFailure(t *testing.T) {
	del := newFakeDelivery()
	// A typed 400 rejection: the peer deterministically rejected the
	// message (permanent, not retried).
	del.failures["gossipgrid-1.suffix"] = peertls.NewPeerHTTPStatusError("gossipgrid-1.suffix", 400, "BODY-SHOULD-NOT-LEAK")
	e, rec := newTelEngine(t, del, true, testPeerTarget())

	msgID := "019c0f1e-6c0a-7c00-8000-0000000000b2"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msgID, "rejected")})
	drainWait(t, e)

	events := deliveryEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 delivery events (attempted + failed), got %d: %+v", len(events), events)
	}
	if events[0].Outcome != telemetry.OutcomeAttempted || events[0].Attempt != 1 {
		t.Errorf("first event = %+v, want attempted at attempt 1", events[0])
	}
	failed := events[1]
	if failed.Outcome != telemetry.OutcomeFailed || failed.Attempt != 1 {
		t.Errorf("second event = %+v, want failed at attempt 1", failed)
	}
	if failed.Reason != "permanent" {
		t.Errorf("failed reason = %q, want the bounded typed classification %q", failed.Reason, "permanent")
	}
	// The raw error/response body must never appear in the event.
	for _, ev := range events {
		if ev.Reason == "BODY-SHOULD-NOT-LEAK" || len(ev.Reason) > 64 {
			t.Errorf("event reason %q is not a bounded classification code", ev.Reason)
		}
	}
	// No retry chain: exactly one transport call.
	if n := del.callCount(); n != 1 {
		t.Errorf("expected exactly 1 transport call (no retries), got %d", n)
	}
}

// TestOutboundGossipTelemetryLocallyBlockedNoAttempt: a request blocked
// locally by the lifecycle admission guard (before the transport send)
// produces NO events at all — an attempt event is never claimed for traffic
// that was not sent toward the peer.
func TestOutboundGossipTelemetryLocallyBlockedNoAttempt(t *testing.T) {
	del := newFakeDelivery()
	cfg := testConfig()
	cfg.Rounds = 1
	sel := &staticSelector{peers: []PeerTarget{testPeerTarget()}}
	rec, err := telemetry.NewRecorder("gossipgrid-0", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	e := New(cfg, sel, del, nil)
	e.SetTelemetry(rec)
	// The admission guard rejects everything (a lockout).
	e.SetAdmissionCheck(func(context.Context) error {
		return errors.New("lifecycle lockout: no fresh, matching authorization")
	})
	if err := e.Start(context.Background()); err != nil {
		t.Fatalf("engine Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.Stop(ctx)
	}()

	e.Enqueue(MessageEvent{Message: makeTestMsg("019c0f1e-6c0a-7c00-8000-0000000000b3", "blocked")})

	// The block is synchronous at Enqueue: give any hypothetical worker a
	// bounded window, then assert nothing was sent and nothing recorded.
	time.Sleep(100 * time.Millisecond)
	if n := del.callCount(); n != 0 {
		t.Errorf("locally blocked request made %d transport call(s), want 0", n)
	}
	if events := deliveryEvents(t, rec); len(events) != 0 {
		t.Errorf("locally blocked request recorded %d delivery event(s), want 0: %+v", len(events), events)
	}
}

// authoritySwitchDelivery flips the recorder's published authority during
// the FIRST transport round trip (inside Send), simulating an authority
// change DURING an observed in-flight delivery: the operation was admitted
// under the OLD context, and the authority moves on before the outcome is
// recorded.
type authoritySwitchDelivery struct {
	inner    Delivery
	rec      *telemetry.Recorder
	cluster  string
	epoch    string
	mu       sync.Mutex
	switched bool
}

func (d *authoritySwitchDelivery) Send(ctx context.Context, target PeerTarget, msg peertls.MessageWire) (*peertls.MessageWire, error) {
	d.mu.Lock()
	if !d.switched {
		d.switched = true
		d.mu.Unlock()
		// The authority is accepted and published WHILE the delivery is
		// in flight (before the ack is recorded).
		d.rec.SetAuthority(d.cluster, d.epoch)
	} else {
		d.mu.Unlock()
	}
	return d.inner.Send(ctx, target, msg)
}

// TestOutboundGossipDeliveryRecordsUnknownAuthorityOnAuthorityChange:
// ordinary gossip delivery establishes NO operation authority context of
// its own (the admission guard is opaque to the engine; the transport's
// validated epoch context is internal to the peer client), so delivery
// events record as UNKNOWN authority. An authority change DURING the
// transport round trip — or any published context at all — must never be
// claimed as the operation's epoch evidence (Milestone 6B Stage 2,
// section 3, corrected).
func TestOutboundGossipDeliveryRecordsUnknownAuthorityOnAuthorityChange(t *testing.T) {
	rec, err := telemetry.NewRecorder("gossipgrid-0", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	// A context is published before the operation...
	rec.SetAuthority("cluster-a", "epoch-1")
	// ...and the authority moves to epoch-2 DURING the transport round trip.
	del := &authoritySwitchDelivery{inner: newFakeDelivery(), rec: rec, cluster: "cluster-a", epoch: "epoch-2"}

	// Drive the engine with the switch delivery AND the SAME recorder the
	// authority is published on.
	cfg := testConfig()
	cfg.Rounds = 1
	cfg.MaxAttempts = 3
	sel := &staticSelector{peers: []PeerTarget{testPeerTarget()}}
	e2 := New(cfg, sel, del, nil)
	e2.SetTelemetry(rec)
	if err := e2.Start(context.Background()); err != nil {
		t.Fatalf("engine Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e2.Stop(ctx)
	}()

	msgID := "019c0f1e-6c0a-7c00-8000-0000000000b5"
	e2.Enqueue(MessageEvent{Message: makeTestMsg(msgID, "in-flight authority change")})
	drainWait(t, e2)

	events := deliveryEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 delivery events (attempted + acknowledged), got %d: %+v", len(events), events)
	}
	for _, ev := range events {
		if ev.ClusterID != "" || ev.EpochID != "" {
			t.Errorf("%v event authority = (%q, %q), want UNKNOWN — ordinary gossip delivery must never claim a "+
				"specific operation epoch from cached recorder metadata, and an authority change during the "+
				"round trip must not relabel the operation",
				ev.Outcome, ev.ClusterID, ev.EpochID)
		}
	}
}

// TestOutboundGossipMixedAuthorityHistoryStaysUnknown: deliveries observed
// while different authority contexts are published retain UNKNOWN authority
// in the bounded history — the published context is unrelated cached
// metadata and is never stamped onto ordinary gossip delivery events
// (Milestone 6B Stage 2 section 3, corrected).
func TestOutboundGossipMixedAuthorityHistoryStaysUnknown(t *testing.T) {
	del := newFakeDelivery()
	e, rec := newTelEngine(t, del, true, testPeerTarget())

	rec.SetAuthority("cluster-a", "epoch-1")
	msg1 := "019c0f1e-6c0a-7c00-8000-0000000000b6"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msg1, "first epoch")})
	drainWait(t, e)

	// The authority moves on; the next delivery is observed while it is
	// published — still recorded as unknown.
	rec.SetAuthority("cluster-a", "epoch-2")
	msg2 := "019c0f1e-6c0a-7c00-8000-0000000000b7"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msg2, "second epoch")})
	drainWait(t, e)

	events := deliveryEvents(t, rec)
	if len(events) != 4 {
		t.Fatalf("expected 4 delivery events (2 attempts + 2 acks), got %d: %+v", len(events), events)
	}
	seen := map[string]bool{}
	for _, ev := range events {
		if ev.ClusterID != "" || ev.EpochID != "" {
			t.Errorf("message %q %v event authority = (%q, %q), want UNKNOWN — the published context must never "+
				"be claimed as the operation's epoch evidence",
				ev.MessageID, ev.Outcome, ev.ClusterID, ev.EpochID)
		}
		seen[ev.MessageID] = true
	}
	if !seen[msg1] || !seen[msg2] || len(seen) != 2 {
		t.Errorf("unexpected delivery event set: %v", seen)
	}
}

// TestOutboundGossipTelemetryDisabledEquivalence: with collection disabled,
// delivery behavior is unchanged (the message is delivered and acknowledged)
// and NOTHING is recorded — the telemetry-disabled path is a true no-op.
func TestOutboundGossipTelemetryDisabledEquivalence(t *testing.T) {
	del := newFakeDelivery()
	e, rec := newTelEngine(t, del, false, testPeerTarget())

	msgID := "019c0f1e-6c0a-7c00-8000-0000000000b4"
	e.Enqueue(MessageEvent{Message: makeTestMsg(msgID, "disabled")})
	drainWait(t, e)

	// Delivery behavior is identical to the enabled case.
	if n := del.callCount(); n != 1 {
		t.Errorf("expected 1 transport call with telemetry disabled, got %d", n)
	}
	if acks := e.Stats().SuccessfulAcks; acks != 1 {
		t.Errorf("expected 1 successful ack with telemetry disabled, got %d", acks)
	}
	// Nothing is recorded.
	if events := deliveryEvents(t, rec); len(events) != 0 {
		t.Errorf("telemetry-disabled delivery recorded %d event(s), want 0: %+v", len(events), events)
	}
	page := rec.Snapshot(10)
	if page.Count != 0 || page.Counters.Recorded != 0 {
		t.Errorf("telemetry-disabled recorder must record nothing: count=%d recorded=%d", page.Count, page.Counters.Recorded)
	}
}
