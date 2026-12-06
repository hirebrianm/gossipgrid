package gossip

// Performance-evidence benchmarks (Milestone 6B Stage 2, section 11).
//
// These measure the ACTUAL outbound replication path — Engine.attemptDelivery,
// the function that performs lifecycle admission, attempt reservation, the
// telemetry recording boundaries (attempted / acknowledged / failed), the
// transport send, and per-peer bookkeeping — with telemetry enabled and
// disabled. Each measured operation is one message delivered to one peer,
// including the per-message work-state construction that reserveMsg performs
// in production; a fresh state is used per operation because a successful
// delivery permanently marks the peer excluded for that state.
//
// Limitations (reported honestly, no "zero overhead" claims):
//
//   - The transport is an in-process stub with zero network cost, so these
//     numbers bound the telemetry contribution to the replication path; they
//     are NOT end-to-end delivery latency.
//   - The latency benchmark's samples include time.Now() overhead (tens of
//     ns on this platform) in every operation; it affects both arms equally,
//     so the enabled-vs-disabled comparison is the meaningful signal while
//     absolute percentiles are upper-bounded estimates.
//   - Percentiles come from a single-process harness with the Go benchmark
//     auto-tuner; they are representative evidence, not production p99.

import (
	"context"
	"slices"
	"testing"
	"time"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/telemetry"
)

// benchMsgID is a canonical message identifier (the recorder validates it on
// every recorded delivery event).
const benchMsgID = "019c0f1e-6c0a-7c00-8000-0000000000c0"

// noopDelivery is a zero-bookkeeping transport stub. fakeDelivery records
// every call in a slice, which grows without bound under benchmark loads;
// this stub returns a valid acknowledgment wire and nothing else, so the
// measured cost is the engine and telemetry path, not test instrumentation.
type noopDelivery struct{}

func (noopDelivery) Send(_ context.Context, _ PeerTarget, msg peertls.MessageWire) (*peertls.MessageWire, error) {
	return &peertls.MessageWire{ID: msg.ID, Body: msg.Body, Origin: msg.Origin, CreatedAt: msg.CreatedAt}, nil
}

// benchDeliveryEngine builds an engine with the given telemetry mode and the
// production wiring shape (a recorder is always installed; Enabled controls
// collection, matching cmd/gossipgrid's startup path).
func benchDeliveryEngine(b *testing.B, enabled bool) (*Engine, *telemetry.Recorder) {
	b.Helper()
	e := New(testConfig(), &staticSelector{peers: []PeerTarget{testPeerTarget()}}, noopDelivery{}, nil)
	rec, err := telemetry.NewRecorder("gossipgrid-0", telemetry.Config{Enabled: enabled})
	if err != nil {
		b.Fatalf("NewRecorder: %v", err)
	}
	e.SetTelemetry(rec)
	return e, rec
}

// benchMsgState constructs a per-message work state equivalent to what
// reserveMsg produces, without registering it in the engine's pending map
// (attemptDelivery never consults it there).
func benchMsgState(msg peertls.MessageWire) *msgState {
	return &msgState{
		msg:          msg,
		excluded:     make(map[string]bool),
		permanent:    make(map[string]bool),
		failedPeers:  make(map[string]bool),
		pendingRetry: make(map[string]bool),
		inFlightPeer: make(map[string]int),
		attempts:     make(map[string]int),
		inFlight:     1,
	}
}

// BenchmarkAttemptDelivery_TelemetryEnabled measures one full delivery
// operation (admission check, attempt reservation, two telemetry recordings,
// stub transport send, bookkeeping, state construction) with collection on.
func BenchmarkAttemptDelivery_TelemetryEnabled(b *testing.B) {
	benchAttemptDelivery(b, true)
}

// BenchmarkAttemptDelivery_TelemetryDisabled is the control arm: identical
// work with telemetry collection disabled (the recorder is installed but
// records nothing).
func BenchmarkAttemptDelivery_TelemetryDisabled(b *testing.B) {
	benchAttemptDelivery(b, false)
}

func benchAttemptDelivery(b *testing.B, enabled bool) {
	b.Helper()
	e, _ := benchDeliveryEngine(b, enabled)
	msg := makeTestMsg(benchMsgID, "perf-evidence") // built once, outside the timer
	target := testPeerTarget()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.attemptDelivery(ctx, benchMsgState(msg), target, false)
	}
}

// BenchmarkAttemptDeliveryParallel_TelemetryEnabled measures concurrent
// deliveries against one shared recorder and reports the recording outcome
// accounting separately: successful recordings vs attempts dropped because
// the recorder was momentarily busy (producers never wait).
func BenchmarkAttemptDeliveryParallel_TelemetryEnabled(b *testing.B) {
	e, rec := benchDeliveryEngine(b, true)
	msg := makeTestMsg(benchMsgID, "perf-evidence")
	target := testPeerTarget()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			e.attemptDelivery(ctx, benchMsgState(msg), target, false)
		}
	})
	b.StopTimer()
	c := rec.Counters()
	b.Logf("recordings=%d contention_dropped=%d invalid_dropped=%d", c.Recorded, c.DroppedContention, c.DroppedInvalid)
}

// BenchmarkAttemptDeliveryLatency_TelemetryEnabled samples the per-operation
// wall-clock latency of the full delivery operation and reports p50/p95/p99.
// See the file comment for sampling-overhead and representativeness limits.
func BenchmarkAttemptDeliveryLatency_TelemetryEnabled(b *testing.B) {
	benchDeliveryLatency(b, true)
}

// BenchmarkAttemptDeliveryLatency_TelemetryDisabled is the disabled control
// arm for the latency comparison.
func BenchmarkAttemptDeliveryLatency_TelemetryDisabled(b *testing.B) {
	benchDeliveryLatency(b, false)
}

func benchDeliveryLatency(b *testing.B, enabled bool) {
	b.Helper()
	e, _ := benchDeliveryEngine(b, enabled)
	msg := makeTestMsg(benchMsgID, "perf-evidence")
	target := testPeerTarget()
	ctx := context.Background()
	// Warm up so lazy allocations and the first timer reads do not skew
	// the reported distribution.
	for i := 0; i < 1024; i++ {
		e.attemptDelivery(ctx, benchMsgState(msg), target, false)
	}
	samples := make([]time.Duration, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		e.attemptDelivery(ctx, benchMsgState(msg), target, false)
		samples[i] = time.Since(start)
	}
	b.StopTimer()
	slices.Sort(samples)
	pct := func(p float64) time.Duration { return samples[int(p*float64(len(samples)-1))] }
	var total time.Duration
	for _, d := range samples {
		total += d
	}
	b.Logf("samples=%d mean=%s p50=%s p95=%s p99=%s max=%s",
		len(samples), total/time.Duration(len(samples)), pct(0.50), pct(0.95), pct(0.99), samples[len(samples)-1])
}
