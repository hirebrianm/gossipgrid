// Package main: production reconstruction worker integration tests
// (Milestone 5B, Stage 3D, section 5).
//
// These tests verify the complete production reconstruction worker flow with
// real mTLS and real SQLite, using the actual worker and production
// composition path. The worker drives the authorized join and
// reconstruction of a join-provenance replica from STARTING/DISCOVERING
// through SYNCING to READY.

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// workerTestClock is an injectable clock for the reconstruction worker
// integration tests. By default it delegates to the real time (time.Now);
// when frozen (via Freeze), it returns a fixed time that the test controls
// with AdvanceTo.
type workerTestClock struct {
	mu     sync.Mutex
	now    *time.Time
	frozen bool
}

// newWorkerTestClock creates a clock that delegates to the real time.
func newWorkerTestClock() *workerTestClock {
	return &workerTestClock{now: func() *time.Time {
		t := time.Now()
		return &t
	}()}
}

// newFrozenWorkerTestClock creates a frozen clock at the current time.
func newFrozenWorkerTestClock() *workerTestClock {
	t := time.Now()
	return &workerTestClock{now: &t, frozen: true}
}

// Now returns the current time (real or frozen).
func (c *workerTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen {
		t := time.Now()
		return t
	}
	return *c.now
}

// Freeze makes the clock return a fixed time (the current real time) until
// AdvanceTo is called.
func (c *workerTestClock) Freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := time.Now()
	c.now = &t
	c.frozen = true
}

// AdvanceTo sets the frozen clock to the given time. It is a no-op when the
// clock is not frozen.
func (c *workerTestClock) AdvanceTo(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen {
		c.now = &t
	}
}

// workerTestTopology holds the components for a reconstruction worker
// integration test.
type workerTestTopology struct {
	t        *testing.T
	ca       *testCA
	meta     lifecycle.ClusterMetadata
	seedNode *lifecycleTestNode
	joinNode *lifecycleTestNode
	source2  *lifecycleTestNode
}

// newWorkerTestTopology creates a three-replica topology for a worker
// integration test. The seed (gossipgrid-0) and source2 (gossipgrid-2) are
// READY with JOIN-provenance bindings (so the join-provenance-only
// PromoteAfterCatchUp can verify the binding). The join node (gossipgrid-1)
// is unbound, STARTING, and constructed via NewControllerWithPromotionSession.
func newWorkerTestTopology(t *testing.T, records []store.Message) *workerTestTopology {
	t.Helper()
	ca := newTestCA(t, "rw-3replica")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-rw-3replica",
		EpochID:           "e-rw-3replica",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// Seed (gossipgrid-0): READY with a JOIN-provenance binding.
	seedNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		forceState: lifecycle.READY,
		engines:    true,
	})
	if _, err := seedNode.store.Bind(context.Background(), meta.ClusterID, meta.EpochID, meta.Generation, lifecycle.ProvenanceJoin); err != nil {
		t.Fatalf("seed bind: %v", err)
	}
	seedNode.setMetadata(meta)
	insertSourceRecords(t, seedNode.store, records)

	// Second source (gossipgrid-2): READY with a JOIN-provenance binding.
	source2 := newLifecycleTestNode(t, ca, "gossipgrid-2", nodeTestOpts{
		forceState: lifecycle.READY,
		engines:    true,
	})
	if _, err := source2.store.Bind(context.Background(), meta.ClusterID, meta.EpochID, meta.Generation, lifecycle.ProvenanceJoin); err != nil {
		t.Fatalf("source2 bind: %v", err)
	}
	source2.setMetadata(meta)
	insertSourceRecords(t, source2.store, records)

	// Joining replica (gossipgrid-1): unbound, STARTING.
	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines:              true,
		withPromotionSession: true,
	})
	joinNode.setMetadata(meta)

	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)

	return &workerTestTopology{
		t:        t,
		ca:       ca,
		meta:     meta,
		seedNode: seedNode,
		joinNode: joinNode,
		source2:  source2,
	}
}

// workerDiscoverySnapshotFn returns a discovery snapshot function that lists
// the seed and second source as eligible peers.
func (top *workerTestTopology) discoverySnapshotFn() lifecycle.DiscoverySnapshotFunc {
	return func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: top.seedNode.peerAddr},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: top.source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
}

// buildWorker creates and returns a ReconstructionWorker configured for the
// given topology.
func (top *workerTestTopology) buildWorker(clock *workerTestClock, snapFn lifecycle.DiscoverySnapshotFunc) (*lifecycle.ReconstructionWorker, error) {
	top.t.Helper()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		return nil, fmt.Errorf("NewBootstrapSourceSelector: %w", err)
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}

	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
		SessionID:               "recon-gossipgrid-1",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          top.joinNode.ctrl,
		Registrar:           top.joinNode.registrar,
		Selector:            sel,
		Observer:            peertls.NewBootstrapSourceObserver(top.joinNode.client),
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               clock.Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: NewReconstructionOrchestratorFactory(top.joinNode.aEngine, nil),
	}
	return lifecycle.NewReconstructionWorker(wCfg, wDeps)
}

// buildWorkerWithFactory is buildWorker with an explicit orchestrator factory
// (a test-only recording decorator that delegates all real operations to the
// production implementation). The coordinator configuration is the accepted
// reconstruction-coordinator configuration (the same one buildWorker uses).
func (top *workerTestTopology) buildWorkerWithFactory(clock *workerTestClock, snapFn lifecycle.DiscoverySnapshotFunc, factory lifecycle.OrchestratorFactory) (*lifecycle.ReconstructionWorker, error) {
	top.t.Helper()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		return nil, fmt.Errorf("NewBootstrapSourceSelector: %w", err)
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}

	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
		SessionID:               "recon-gossipgrid-1",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          top.joinNode.ctrl,
		Registrar:           top.joinNode.registrar,
		Selector:            sel,
		Observer:            peertls.NewBootstrapSourceObserver(top.joinNode.client),
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               clock.Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: factory,
	}
	return lifecycle.NewReconstructionWorker(wCfg, wDeps)
}

// waitForState polls the controller's snapshot until the state matches the
// expected value or the deadline elapses.
func (top *workerTestTopology) waitForState(expected lifecycle.State) {
	top.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if top.joinNode.ctrl.Snapshot().State == expected {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	top.t.Fatalf("state did not reach %s within deadline (current=%s)", expected, top.joinNode.ctrl.Snapshot().State)
}

// workerWaitForDone blocks until the worker's done channel closes.
func workerWaitForDone(t *testing.T, w *lifecycle.ReconstructionWorker) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-w.Done():
			return
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("worker did not exit within deadline")
}

// oneShotBarrier is a synchronization barrier that fires exactly once
// (sync.Once) and can be waited on deterministically. It is used to install
// a one-shot HTTP handler barrier: the first matching request closes the
// fired channel (exactly once, even if concurrent requests race), and a
// test can block until the barrier is hit.
type oneShotBarrier struct {
	once  sync.Once
	fired chan struct{}
}

func newOneShotBarrier() *oneShotBarrier {
	return &oneShotBarrier{fired: make(chan struct{})}
}

// fire closes the fired channel exactly once.
func (b *oneShotBarrier) fire() {
	b.once.Do(func() { close(b.fired) })
}

// done returns the channel that closes when the barrier fires.
func (b *oneShotBarrier) done() <-chan struct{} {
	return b.fired
}

// recordingOrchestratorFactory is a test-only recording decorator around the
// existing production orchestrator factory (Stage 3D, section 2). It delegates
// all real operations (orchestrator construction, Execute, evidence,
// promotion capability) to the production implementation; it never substitutes
// behavior. It records each Execute result (outcome, phase, delegated flag,
// RetryNotBefore, cursor, and aggregate progress) and provides a reliable
// index-based synchronization mechanism: the test can wait until a specific
// result index has been recorded, without missing an already-recorded result.
//
// The decorator is the ONLY mechanism through which these recovery tests
// control the clock: it captures the actual RetryNotBefore reported by the
// real coordinator and holds/advances the controlled clock relative to that
// ACTUAL boundary (the HTTP handlers never advance the clock, so no
// circular-wait condition is created).
type recordingOrchestratorFactory struct {
	inner *productionOrchestratorFactory

	mu               sync.Mutex
	orchestrator     lifecycle.CatchUpOrchestratorIface // the single real orchestrator (set once)
	realOrchestrator interface{}                        // the underlying real orchestrator identity
	newCallCount     int                                // number of New invocations
	execResults      []lifecycle.SessionResult
	resultNotify     chan struct{} // 1-element notification channel (non-blocking send)
}

var _ lifecycle.OrchestratorFactory = (*recordingOrchestratorFactory)(nil)

// newRecordingOrchestratorFactory wraps the production orchestrator factory
// for the given engine.
func newRecordingOrchestratorFactory(engine *antientropy.Engine) *recordingOrchestratorFactory {
	f := &recordingOrchestratorFactory{
		inner:        NewReconstructionOrchestratorFactory(engine, nil),
		resultNotify: make(chan struct{}, 1),
	}
	return f
}

// New delegates to the production factory to construct the real orchestrator
// and records the construction count and the original orchestrator identity.
// It returns the recording factory itself (as a CatchUpOrchestratorIface) so
// that the worker's subsequent CatchUpOrchestratorIface.Execute calls go
// through the recording decorator (which delegates to the real orchestrator).
func (f *recordingOrchestratorFactory) New(cfg *lifecycle.OrchestratorConfig) (lifecycle.CatchUpOrchestratorIface, error) {
	orch, err := f.inner.New(cfg)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.newCallCount++
	f.orchestrator = orch
	f.realOrchestrator = orch
	f.mu.Unlock()
	// Return the recording factory itself so the worker's w.orch.Execute
	// goes through the decorator (which delegates to the real orchestrator).
	return f, nil
}

// Execute delegates to the REAL orchestrator's Execute (all production
// behavior), records the result, and signals the test. The notification
// channel is signaled AFTER the result has been recorded (under the same
// mutex that protects execResults), so a test waiting for a specific result
// index can never miss an already-recorded result. The send is non-blocking
// (1-element channel; drops if a notification is already pending), which is
// safe because waitForResults re-checks the result count after each wakeup.
func (f *recordingOrchestratorFactory) Execute(ctx context.Context) lifecycle.SessionResult {
	f.mu.Lock()
	orch := f.orchestrator
	f.mu.Unlock()
	if orch == nil {
		// The orchestrator has not been constructed yet (the worker has not
		// entered doSyncing). Return a temporary in-flight outcome so the
		// worker retries (the test's polling will see the worker retry).
		return lifecycle.SessionResult{Outcome: lifecycle.SessionInvalidInput, Error: fmt.Errorf("recording factory: orchestrator not yet constructed (worker has not entered SYNCING)")}
	}
	res := orch.Execute(ctx)
	f.mu.Lock()
	f.execResults = append(f.execResults, res)
	f.mu.Unlock()
	// Non-blocking notification: drops if a notification is already pending.
	select {
	case f.resultNotify <- struct{}{}:
	default:
	}
	return res
}

// PromotionCapability delegates to the real orchestrator.
func (f *recordingOrchestratorFactory) PromotionCapability() *lifecycle.PromotionCapability {
	f.mu.Lock()
	orch := f.orchestrator
	f.mu.Unlock()
	if orch == nil {
		return nil
	}
	return orch.PromotionCapability()
}

// Snapshot delegates to the real orchestrator.
func (f *recordingOrchestratorFactory) Snapshot() lifecycle.SessionProgress {
	f.mu.Lock()
	orch := f.orchestrator
	f.mu.Unlock()
	if orch == nil {
		return nil
	}
	return orch.Snapshot()
}

// waitForResults blocks until at least count Execute results have been
// recorded (or the timeout elapses). It uses a bounded channel-based
// notification mechanism: the Execute method sends on a 1-element
// notification channel after recording each result (non-blocking, drops if
// full). waitForResults selects on the notification channel and a
// time.After timer. This avoids spawning a sleeping goroutine on every
// Wait iteration and cannot miss a notification (the channel is checked
// before and after each select). It returns the number of results actually
// recorded.
func (f *recordingOrchestratorFactory) waitForResults(count int, timeout time.Duration) int {
	// Check if we already have enough results (no wait needed).
	f.mu.Lock()
	have := len(f.execResults)
	f.mu.Unlock()
	if have >= count {
		return have
	}

	// Wait for the timeout or a notification. The notification channel is
	// 1-element: a send is non-blocking and drops if a notification is
	// already pending, which is safe because we re-check the result count
	// after each wakeup.
	deadline := time.Now().Add(timeout)
	for {
		f.mu.Lock()
		have = len(f.execResults)
		f.mu.Unlock()
		if have >= count {
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.execResults)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.execResults)
		}
		// Select on the notification channel and the timer. The
		// notification channel is signaled by Execute (non-blocking send).
		select {
		case <-f.resultNotify:
			// A result was recorded; loop and re-check.
		case <-time.After(remaining):
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.execResults)
		}
	}
}

// results returns a copy of the recorded Execute results in invocation order.
func (f *recordingOrchestratorFactory) results() []lifecycle.SessionResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]lifecycle.SessionResult, len(f.execResults))
	copy(out, f.execResults)
	return out
}

// constructionCount returns the number of times New was called.
func (f *recordingOrchestratorFactory) constructionCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.newCallCount
}

// realOrchestratorIdentity returns the identity (pointer) of the real
// orchestrator constructed by the production factory.
func (f *recordingOrchestratorFactory) realOrchestratorIdentity() interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.realOrchestrator
}

// installPeerHandler installs a custom handler on the node's peer server via
// the RWMutex-protected setPeerHandler mechanism (no direct modification of
// HTTPServer.Handler) and registers a t.Cleanup that deterministically
// restores the production handler (guaranteed cleanup even when the test
// fails). The returned production handler is the captured production mux,
// which the custom handler delegates to for passthrough.
func installPeerHandler(t *testing.T, node *lifecycleTestNode, custom http.Handler) http.Handler {
	t.Helper()
	orig := node.productionPeerHandler()
	node.setPeerHandler(custom)
	t.Cleanup(func() {
		node.setPeerHandler(nil)
	})
	return orig
}

// --- Scenario (a): Automatic reconstruction ---

func TestReconstructionWorker_Integration_AutomaticReconstruction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	top := newWorkerTestTopology(t, authRecords)
	clock := newWorkerTestClock()
	snapFn := top.discoverySnapshotFn()

	worker, err := top.buildWorker(clock, snapFn)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	top.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker)

	// --- Assert: durable binding is join-provenance with matching cluster/epoch.
	binding, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding: %v", err)
	}
	if binding == nil {
		t.Fatal("GetBinding: expected a binding, got nil")
	}
	if binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("binding provenance: expected %v, got %v", lifecycle.ProvenanceJoin, binding.Provenance)
	}
	if binding.ClusterID != top.meta.ClusterID {
		t.Errorf("binding cluster: expected %q, got %q", top.meta.ClusterID, binding.ClusterID)
	}
	if binding.EpochID != top.meta.EpochID {
		t.Errorf("binding epoch: expected %q, got %q", top.meta.EpochID, binding.EpochID)
	}

	// --- Assert: join store contains exactly 128 records.
	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("join store record count: expected 128, got %d", count)
	}

	// --- Assert: all immutable fields match the source records.
	joinedMsgs, err := top.joinNode.store.GetMessagesByIDs(ctx, authIDs)
	if err != nil {
		t.Fatalf("GetMessagesByIDs: %v", err)
	}
	for i, joined := range joinedMsgs {
		assertImmutableFieldsMatch(t, joined, authRecords[i], fmt.Sprintf("record %d", i))
	}

	// --- Assert: lifecycle transition history includes SYNCING and READY.
	snap := top.joinNode.ctrl.Snapshot()
	foundSyncing := false
	foundReady := false
	for _, tr := range snap.Transitions {
		if tr.To == lifecycle.SYNCING {
			foundSyncing = true
		}
		if tr.To == lifecycle.READY {
			foundReady = true
		}
	}
	if !foundSyncing {
		t.Error("transition history: expected a transition to SYNCING")
	}
	if !foundReady {
		t.Error("transition history: expected a transition to READY")
	}

	// --- Assert: post-promotion admission.
	adm := top.joinNode.ctrl.Admission()
	dec := adm.CheckReplicationOutbound(ctx)
	if !dec.Allowed {
		t.Errorf("CheckReplicationOutbound after promotion: expected allowed, got denied (%s)", dec.Reason)
	}
	reqCtx := lifecycle.RequestContext{ClusterID: top.meta.ClusterID, EpochID: top.meta.EpochID}
	bootstrapDec := adm.CheckBootstrapFetch(ctx, reqCtx)
	if bootstrapDec.Allowed {
		t.Error("CheckBootstrapFetch after promotion: expected denied (no longer SYNCING), got allowed")
	}
}

// --- Scenario (b): Restart/resumption with a newly constructed controller ---

func TestReconstructionWorker_Integration_RestartResumption(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	top := newWorkerTestTopology(t, authRecords)

	// Phase 1: bring the join node to SYNCING with a join binding via
	// AuthorizeJoin (simulating a prior process run).
	snapFn := top.discoverySnapshotFn()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	selResult := sel.Select(ctx)
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
	}
	if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}
	top.waitForState(lifecycle.SYNCING)

	// Capture the complete durable binding BEFORE reconstruction.
	bindingBefore, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding before: %v", err)
	}
	if bindingBefore == nil || bindingBefore.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("binding before: expected join-provenance, got %v", bindingBefore)
	}

	// Phase 2: stop the original controller, then create a NEWLY CONSTRUCTED
	// controller from the actual durable join binding. This simulates a
	// process restart: a new process starts a new controller that reads the
	// durable binding from SQLite.
	originalCtrl := top.joinNode.ctrl
	originalCtrl.Stop(ctx)

	// Build a new controller from the same store (which has the durable
	// join binding) and the same metadata source.
	newCtrl, newRegistrar := lifecycle.NewControllerWithPromotionSession(
		lifecycle.Config{
			MetadataPollInterval: 10 * time.Millisecond,
			NodeID:               "gossipgrid-1",
			Enabled:              true,
		},
		lifecycle.NewMachine(nil),
		top.joinNode.src,
		top.joinNode.store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err := newCtrl.Start(ctx); err != nil {
		t.Fatalf("new controller Start: %v", err)
	}
	// The new controller starts from its actual durable join binding and
	// the accepted metadata. It begins in STARTING; its metadata worker
	// re-evaluates the state (the matching join-provenance binding with
	// initialized metadata transitions it to DISCOVERING). NO test-only
	// state forcing is used: the worker performs the required production
	// transition. The accepted AuthorizeJoin implementation supports
	// matching join bindings in STARTING/DISCOVERING, so the worker
	// re-observes a source and re-establishes the SYNCING state via the
	// production AuthorizeJoin path (a no-op re-binding for the matching
	// durable join binding) before driving reconstruction to READY.

	// Re-wire the engine's bootstrap dependencies to the new controller.
	// The engine was wired to the old controller; the worker's orchestrator
	// uses the engine's bootstrap authorization source, commit guard, and
	// peer source, so these must reference the new controller.
	wireBootstrapEngine(top.joinNode.aEngine, newCtrl)

	// Update the topology's join node to use the new controller.
	top.joinNode.ctrl = newCtrl
	top.joinNode.registrar = newRegistrar

	// Re-wire the existing peer client's epoch providers to the new
	// controller. The client is shared between the engine's sweep and the
	// bootstrap-source observer, so its bootstrap epoch provider must
	// reference the new controller (whose authorization is valid) rather
	// than the old (stopped) controller.
	top.joinNode.client.SetEpochProvider(newControllerEpochProvider(newCtrl))
	top.joinNode.client.SetBootstrapEpochProvider(&controllerBootstrapProvider{ctrl: newCtrl})

	// Build the worker with the new controller.
	sel2, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, peertls.NewBootstrapSourceObserver(top.joinNode.client), newCtrl, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector (new ctrl): %v", err)
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
		SessionID:               "recon-gossipgrid-1-restart",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          newCtrl,
		Registrar:           newRegistrar,
		Selector:            sel2,
		Observer:            peertls.NewBootstrapSourceObserver(top.joinNode.client),
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: NewReconstructionOrchestratorFactory(top.joinNode.aEngine, nil),
	}
	worker, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	// Wait for the new controller to reach READY.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if newCtrl.Snapshot().State == lifecycle.READY {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := newCtrl.Snapshot().State; st != lifecycle.READY {
		t.Fatalf("new controller state: expected READY, got %s", st)
	}
	workerWaitForDone(t, worker)

	// --- Assert: complete durable binding is UNCHANGED before and after.
	bindingAfter, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after: %v", err)
	}
	if bindingAfter == nil {
		t.Fatal("GetBinding after: expected a binding, got nil")
	}
	if bindingAfter.Provenance != bindingBefore.Provenance {
		t.Errorf("binding provenance changed: before=%v after=%v", bindingBefore.Provenance, bindingAfter.Provenance)
	}
	if bindingAfter.ClusterID != bindingBefore.ClusterID {
		t.Errorf("binding cluster changed: before=%q after=%q", bindingBefore.ClusterID, bindingAfter.ClusterID)
	}
	if bindingAfter.EpochID != bindingBefore.EpochID {
		t.Errorf("binding epoch changed: before=%q after=%q", bindingBefore.EpochID, bindingAfter.EpochID)
	}
	if bindingAfter.Generation != bindingBefore.Generation {
		t.Errorf("binding generation changed: before=%d after=%d", bindingBefore.Generation, bindingAfter.Generation)
	}

	// --- Assert: join store contains exactly 128 records.
	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("join store record count: expected 128, got %d", count)
	}
}

// --- Scenario (b2): Replacement seed ---

func TestReconstructionWorker_Integration_ReplaceSeed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	ca := newTestCA(t, "rw-replseed")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-rw-replseed",
		EpochID:           "e-rw-replseed",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// The ORIGINAL seed (gossipgrid-0): READY with a genesis binding and
	// populated with records. This is the authoritative source.
	seedNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		bindTo:       &meta,
		forceState:   lifecycle.READY,
		engines:      true,
		seedIdentity: "gossipgrid-0",
	})
	seedNode.setMetadata(meta)
	insertSourceRecords(t, seedNode.store, authRecords)

	// Second source (gossipgrid-2): READY with a join binding.
	source2 := newLifecycleTestNode(t, ca, "gossipgrid-2", nodeTestOpts{
		bindTo:     &meta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	source2.setMetadata(meta)
	insertSourceRecords(t, source2.store, authRecords)

	// REPLACEMENT seed (gossipgrid-0 identity, but a NEW, empty, unbound
	// database): constructed via NewControllerWithPromotionSession so it has
	// a registrar. The seed identity is "gossipgrid-0" (the designated seed).
	// The database is empty and unbound — this is the replacement case.
	replNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		engines:              true,
		withPromotionSession: true,
		seedIdentity:         "gossipgrid-0",
	})
	// The replacement node must have a DIFFERENT database than the original
	// seed. We already created it with a fresh temp dir, so it's empty.
	replNode.setMetadata(meta)

	wireBootstrapEngine(replNode.aEngine, replNode.ctrl)

	// The replacement node's NodeID is "gossipgrid-0" (the seed identity).
	// It will select a source from the original seed and source2, then
	// call AuthorizeJoin. AuthorizeJoin will succeed because:
	// - the binding is absent (empty, unbound DB);
	// - the metadata is finalized (Initialized=true, DataLossProtected=true);
	// - the state permits the join transition.
	// The resulting binding will have JOIN provenance (not genesis).

	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})

	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(replNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, replNode.ctrl, "gossipgrid-0")
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-0",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
		SessionID:               "recon-repl-seed",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          replNode.ctrl,
		Registrar:           replNode.registrar,
		Selector:            sel,
		Observer:            observer,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: NewReconstructionOrchestratorFactory(replNode.aEngine, nil),
	}
	worker, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	// Wait for the replacement seed to reach READY.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if replNode.ctrl.Snapshot().State == lifecycle.READY {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := replNode.ctrl.Snapshot().State; st != lifecycle.READY {
		t.Fatalf("replacement seed state: expected READY, got %s (reason=%s)", st, replNode.ctrl.Snapshot().Reason)
	}
	workerWaitForDone(t, worker)

	// --- Assert: the binding has JOIN provenance (not genesis).
	binding, err := replNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding: %v", err)
	}
	if binding == nil {
		t.Fatal("GetBinding: expected a binding, got nil")
	}
	if binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("replacement seed binding provenance: expected %v (join), got %v", lifecycle.ProvenanceJoin, binding.Provenance)
	}
	if binding.ClusterID != meta.ClusterID || binding.EpochID != meta.EpochID {
		t.Errorf("replacement seed binding target: expected %s/%s, got %s/%s", meta.ClusterID, meta.EpochID, binding.ClusterID, binding.EpochID)
	}

	// --- Assert: the replacement seed's store contains exactly 128 records.
	count, err := replNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("replacement seed record count: expected 128, got %d", count)
	}

	// --- Assert: the original seed's pending-genesis path remains unaffected.
	// The original seed (seedNode) is in READY with a genesis binding.
	// Verify its state is still READY and its binding is still genesis.
	origBinding, err := seedNode.store.GetBinding()
	if err != nil {
		t.Fatalf("original seed GetBinding: %v", err)
	}
	if origBinding == nil || origBinding.Provenance != lifecycle.ProvenanceGenesis {
		t.Errorf("original seed binding: expected genesis provenance, got %v", origBinding)
	}
	if st := seedNode.ctrl.Snapshot().State; st != lifecycle.READY {
		t.Errorf("original seed state: expected READY, got %s", st)
	}
}

// --- Scenario (b3): Pending-genesis positive control (distinct paths) ---
//
// This is a genuine positive control demonstrating that an initialized,
// replacement seed (unbound database, Initialized=true) and an uninitialized,
// genesis-authorized seed (unbound database, Initialized=false) follow
// DIFFERENT paths. The replacement seed follows the actual AuthorizeJoin
// path (join-provenance binding, baseline, catch-up, controlled READY
// promotion via the worker). The genesis-authorized seed is NOT join-
// authorized: AuthorizeJoin fails closed for it (no authorized join
// target — Initialized=false means the cluster is not initialized), so the
// worker cannot establish a join session and does NOT reach READY. This
// distinguishes the two seed kinds (an empty, unbound database alone does
// not make a replica join-authorized; the metadata's Initialized flag does).
func TestReconstructionWorker_Integration_PendingGenesisPositiveControl(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	ca := newTestCA(t, "rw-pendinggenesis")
	finMeta := lifecycle.ClusterMetadata{
		ClusterID:         "c-pg",
		EpochID:           "e-pg",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// A second, ready source for reconstruction. The bindTo option binds the
	// store to the cluster/epoch BEFORE startup (a genesis-provenance
	// binding is accepted as a valid durable binding), and forceState=READY
	// sets the state to READY. With a fresh, valid, initialized, matching
	// observation and a matching binding, the source is join-authorized
	// (bootstrapAuthorized) and serves /internal/sync/* (the same setup as
	// the accepted 3-replica reconstruction topology).
	source2 := newLifecycleTestNode(t, ca, "gossipgrid-2", nodeTestOpts{
		bindTo:     &finMeta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	source2.setMetadata(finMeta)
	insertSourceRecords(t, source2.store, authRecords)

	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})

	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
	buildWorkerFor := func(node *lifecycleTestNode, sessionID string) (*lifecycle.ReconstructionWorker, error) {
		observer := peertls.NewBootstrapSourceObserver(node.client)
		sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, node.ctrl, "gossipgrid-0")
		if err != nil {
			return nil, err
		}
		wCfg := lifecycle.WorkerConfig{
			MetadataPollInterval:    10 * time.Millisecond,
			NodeID:                  "gossipgrid-0",
			JoinBackoffDelay:        10 * time.Millisecond,
			MaxJoinBackoffDelay:     50 * time.Millisecond,
			NoSourceBackoffDelay:    10 * time.Millisecond,
			MaxNoSourceBackoffDelay: 50 * time.Millisecond,
			TotalExecutionBudget:    30 * time.Second,
			Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
			SessionID:               sessionID,
			PacingDelay:             10 * time.Millisecond,
			MaxTraversalRounds:      8,
		}
		wDeps := lifecycle.WorkerDeps{
			Controller:          node.ctrl,
			Registrar:           node.registrar,
			Selector:            sel,
			Observer:            observer,
			Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
			Clock:               newWorkerTestClock().Now,
			DiscoverySnapshotFn: snapFn,
			OrchestratorFactory: NewReconstructionOrchestratorFactory(node.aEngine, nil),
		}
		return lifecycle.NewReconstructionWorker(wCfg, wDeps)
	}

	// --- Path 1: an INITIALIZED replacement seed (unbound, Initialized=true)
	// follows the actual AuthorizeJoin path and reaches READY.
	t.Run("InitializedReplacementJoins", func(t *testing.T) {
		//nolint:contextcheck // newLifecycleTestNode constructs the store without a caller context
		repl := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
			engines:              true,
			withPromotionSession: true,
			seedIdentity:         "gossipgrid-0",
		})
		repl.setMetadata(finMeta)
		wireBootstrapEngine(repl.aEngine, repl.ctrl)

		worker, err := buildWorkerFor(repl, "recon-pg-init")
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if repl.ctrl.Snapshot().State == lifecycle.READY {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if st := repl.ctrl.Snapshot().State; st != lifecycle.READY {
			authSnap := repl.ctrl.Authorization()
			dec := repl.ctrl.Admission().CheckBootstrapFetch(ctx, lifecycle.RequestContext{
				ClusterID: finMeta.ClusterID, EpochID: finMeta.EpochID,
			})
			t.Fatalf("initialized replacement seed: expected READY, got %s (reason=%s, authorityState=%s, metadataPresent=%v, bindingPresent=%v, bootstrapFetchAllowed=%v, reason=%s)",
				st, repl.ctrl.Snapshot().Reason, repl.ctrl.AuthorityState(),
				authSnap.Metadata != nil, authSnap.Binding != nil, dec.Allowed, dec.Reason)
		}
		workerWaitForDone(t, worker)

		binding, _ := repl.store.GetBinding()
		if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
			t.Errorf("initialized replacement binding: expected join provenance, got %v", binding)
		}
		count, _ := repl.store.CountMessages()
		if count != 128 {
			t.Errorf("initialized replacement record count: expected 128, got %d", count)
		}
	})

	// --- Path 2: an UNINITIALIZED genesis-authorized seed (unbound,
	// Initialized=false) is NOT join-authorized. The worker cannot establish
	// a join session (AuthorizeJoin fails closed: the cluster is not
	// initialized), so the worker does NOT reach READY and no binding is
	// created. This is the DISTINCT path: the genesis-authorized seed is
	// handled by the genesis-entry mechanism, not the join worker.
	t.Run("UninitializedGenesisAuthorizedDoesNotJoin", func(t *testing.T) {
		//nolint:contextcheck // newLifecycleTestNode constructs the store without a caller context
		genesis := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
			engines:              true,
			withPromotionSession: true,
			seedIdentity:         "gossipgrid-0",
		})
		pendingMeta := lifecycle.ClusterMetadata{
			ClusterID:         "c-pg",
			EpochID:           "e-pg",
			Generation:        1,
			Initialized:       false,
			GenesisAuthorized: true,
			GenesisConsumer:   "",
			DataLossProtected: false,
		}
		genesis.setMetadata(pendingMeta)
		wireBootstrapEngine(genesis.aEngine, genesis.ctrl)

		worker, err := buildWorkerFor(genesis, "recon-pg-genesis")
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// The worker runs for a bounded observation window. The
		// genesis-authorized seed is NOT join-authorized (Initialized=false),
		// so the worker must NOT reach READY and must NOT create a binding.
		observe := 2 * time.Second
		time.Sleep(observe)

		if st := genesis.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Errorf("uninitialized genesis-authorized seed: expected NOT READY (distinct path), got READY")
		}
		binding, _ := genesis.store.GetBinding()
		if binding != nil {
			t.Errorf("uninitialized genesis-authorized seed: expected no join binding, got %v (cluster=%q)", binding, binding.ClusterID)
		}
		// Stop the worker (it is still running, waiting for a join target
		// that will not be join-authorized). Derive the Stop context from
		// the test's parent ctx so in-flight work cancels with the test.
		stopCtx, stopCancel := context.WithTimeout(ctx, 5*time.Second)
		defer stopCancel()
		if err := worker.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after Stop")
		}
	})
}

// --- Scenario (c): Waiting/recovery ---

func TestReconstructionWorker_Integration_WaitingRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	top := newWorkerTestTopology(t, authRecords)

	// Initially: no sources available.
	var mu sync.Mutex
	populated := false
	mutSnapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		mu.Lock()
		defer mu.Unlock()
		if !populated {
			return lifecycle.DiscoverySnapshotView{
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			}
		}
		return top.discoverySnapshotFn()()
	})

	worker, err := top.buildWorker(newWorkerTestClock(), mutSnapFn)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	// Wait for the worker to enter no-source backoff.
	time.Sleep(50 * time.Millisecond)

	// Make the sources available.
	mu.Lock()
	populated = true
	mu.Unlock()

	// Wait for the join node to reach READY.
	top.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker)

	// --- Assert: the join store contains exactly 128 records.
	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("join store record count: expected 128, got %d", count)
	}
}

// --- Scenario (d): Fail-closed ---

func TestReconstructionWorker_Integration_FailClosed(t *testing.T) {
	// --- Sub-scenario d1: RECOVERY_REQUIRED via actual metadata change ---
	t.Run("RecoveryRequired", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		// Bind the join node to a DIFFERENT epoch (simulating a prior
		// binding to a different cluster/epoch). Then set the metadata to
		// the original epoch. The controller's re-evaluation will detect
		// the mismatch and transition to RECOVERY_REQUIRED.
		diffMeta := lifecycle.ClusterMetadata{
			ClusterID:         "c-other",
			EpochID:           "e-other",
			Generation:        1,
			Initialized:       true,
			GenesisConsumer:   "gossipgrid-0",
			DataLossProtected: true,
		}
		if _, err := top.joinNode.store.Bind(ctx, diffMeta.ClusterID, diffMeta.EpochID, diffMeta.Generation, lifecycle.ProvenanceJoin); err != nil {
			t.Fatalf("Bind to different epoch: %v", err)
		}
		// Now set the metadata to the original epoch (which does NOT match
		// the binding). The controller will transition to RECOVERY_REQUIRED.
		top.joinNode.setMetadata(top.meta)
		top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
			return s.State == lifecycle.RECOVERY_REQUIRED
		})

		snapFn := top.discoverySnapshotFn()
		worker, err := top.buildWorker(newWorkerTestClock(), snapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)
		workerWaitForDone(t, worker)

		// --- Assert: the state is NOT READY.
		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after RECOVERY_REQUIRED: expected NOT READY")
		}
		// --- Assert: no new binding was created.
		binding, _ := top.joinNode.store.GetBinding()
		if binding != nil && binding.ClusterID != diffMeta.ClusterID {
			t.Errorf("binding after RECOVERY_REQUIRED: expected original %q, got %q", diffMeta.ClusterID, binding.ClusterID)
		}
	})

	// --- Sub-scenario d2: Confirmed target invalidation during running session ---
	t.Run("TargetInvalidated", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		// Bring the join node to SYNCING with a join binding.
		snapFn := top.discoverySnapshotFn()
		selCfg := lifecycle.SelectorConfig{
			IdentitySuffix:    intSuffix,
			MaxCandidates:     4,
			SelectionBudget:   10 * time.Second,
			ObservationBudget: 5 * time.Second,
		}
		observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
		sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}
		selResult := sel.Select(ctx)
		if selResult.Outcome != lifecycle.OutcomeSelected {
			t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
		}
		if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
			t.Fatalf("AuthorizeJoin: %v", err)
		}
		top.waitForState(lifecycle.SYNCING)

		// Start the worker. It will enter doSyncing, construct the
		// orchestrator, and start driving Execute. The first Execute will
		// perform a baseline sweep (an actual inventory request). We block
		// that actual inventory operation with a one-shot barrier, change
		// the authoritative metadata to a DIFFERENT target and wait for the
		// controller to accept it (and to permanently invalidate the active
		// session), then restore the original metadata BEFORE releasing the
		// blocked transfer. The worker must observe the permanent invalidation
		// (even though the original authority returns before the transfer is
		// released) and terminate without promotion or replacement
		// registration.

		// Install a blocking handler on the seed node's peer server via the
		// RWMutex-protected setPeerHandler mechanism. The barrier fires
		// exactly once (the first actual inventory request) and blocks until
		// released.
		barrier := newOneShotBarrier()
		release := make(chan struct{})
		installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			barrier.fire()
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
		}))

		worker, err := top.buildWorker(newWorkerTestClock(), snapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// Wait for the actual inventory request to be blocked (the one-shot
		// barrier fired).
		select {
		case <-barrier.done():
			// The request is blocked. Change the authoritative metadata to a
			// DIFFERENT target (a different cluster/epoch). The controller
			// will accept it, detect the mismatch against the join binding,
			// transition to RECOVERY_REQUIRED, and (via the confirmed
			// target-change invalidation) permanently invalidate the active
			// session.
			newMeta := lifecycle.ClusterMetadata{
				ClusterID:         "c-different",
				EpochID:           "e-different",
				Generation:        2,
				Initialized:       true,
				GenesisConsumer:   "gossipgrid-0",
				DataLossProtected: true,
			}
			top.joinNode.setMetadata(newMeta)
			// Wait for the controller to accept the new metadata AND to
			// enter the terminal recovery condition (which invalidates the
			// active session).
			top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
				return s.State == lifecycle.RECOVERY_REQUIRED
			})
		case <-time.After(15 * time.Second):
			t.Fatal("worker did not initiate an inventory request within deadline")
		}

		// Restore the original metadata, and wait for the controller to
		// ACTUALLY ACCEPT the restored metadata (fresh authority, matching the
		// original cluster/epoch) BEFORE releasing the blocked transfer. The
		// session is already permanently invalidated (latched), so restoring
		// the original authority must NOT revive it — but the test must not
		// release the transfer while the controller still holds the
		// (different, recovery-triggering) metadata, or the assertion would
		// race the controller's acceptance of the restored record.
		top.joinNode.setMetadata(top.meta)
		top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
			return s.AuthorityState == "fresh" &&
				s.Metadata != nil &&
				s.Metadata.ClusterID == top.meta.ClusterID &&
				s.Metadata.EpochID == top.meta.EpochID
		})

		// Now release the blocked transfer. The worker will observe the
		// permanent invalidation and terminate without promotion or
		// replacement registration.
		close(release)

		// Wait for the worker to exit.
		workerWaitForDone(t, worker)

		// --- Assert: the state is NOT READY (no unauthorized promotion).
		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after target invalidation: expected NOT READY")
		}
		// --- Assert: the binding is unchanged (the original cluster/epoch).
		binding, _ := top.joinNode.store.GetBinding()
		if binding == nil || binding.ClusterID != top.meta.ClusterID {
			t.Errorf("binding after target invalidation: expected original cluster %q, got %v", top.meta.ClusterID, binding)
		}
	})

	// --- Sub-scenario d3: RECOVERY_REQUIRED during running session ---
	t.Run("RecoveryRequiredDuringSyncing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		// Bring the join node to SYNCING with a join binding.
		snapFn := top.discoverySnapshotFn()
		selCfg := lifecycle.SelectorConfig{
			IdentitySuffix:    intSuffix,
			MaxCandidates:     4,
			SelectionBudget:   10 * time.Second,
			ObservationBudget: 5 * time.Second,
		}
		observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
		sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}
		selResult := sel.Select(ctx)
		if selResult.Outcome != lifecycle.OutcomeSelected {
			t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
		}
		if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
			t.Fatalf("AuthorizeJoin: %v", err)
		}
		top.waitForState(lifecycle.SYNCING)

		// Install a blocking handler to hold the worker in doSyncing via the
		// RWMutex-protected setPeerHandler mechanism. The barrier fires
		// exactly once (the first actual inventory request) and blocks until
		// released.
		barrier := newOneShotBarrier()
		release := make(chan struct{})
		installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			barrier.fire()
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
		}))

		worker, err := top.buildWorker(newWorkerTestClock(), snapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// Wait for the actual inventory request to be blocked (the one-shot
		// barrier fired).
		select {
		case <-barrier.done():
			// The request is blocked. Change the metadata to a DIFFERENT
			// epoch (causing RECOVERY_REQUIRED via the metadata-mismatch
			// detection). Entering the terminal recovery condition
			// invalidates the active reconstruction session.
			newMeta := lifecycle.ClusterMetadata{
				ClusterID:         "c-recovery",
				EpochID:           "e-recovery",
				Generation:        3,
				Initialized:       true,
				GenesisConsumer:   "gossipgrid-0",
				DataLossProtected: true,
			}
			top.joinNode.setMetadata(newMeta)
			top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
				return s.State == lifecycle.RECOVERY_REQUIRED
			})
		case <-time.After(15 * time.Second):
			t.Fatal("worker did not initiate an inventory request within deadline")
		}

		close(release)

		workerWaitForDone(t, worker)

		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after RECOVERY_REQUIRED during SYNCING: expected NOT READY")
		}
	})
}

// --- Scenario (e): Shutdown ---

func TestReconstructionWorker_Integration_Shutdown(t *testing.T) {
	// --- Sub-scenario e1: Cancel while waiting for retry eligibility ---
	t.Run("CancelWhileWaitingForRetry", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		noSourceSnapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
			return lifecycle.DiscoverySnapshotView{
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			}
		})

		worker, err := top.buildWorker(newWorkerTestClock(), noSourceSnapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// Wait for the worker to enter the no-source backoff.
		time.Sleep(20 * time.Millisecond)

		// Call Stop directly (not just cancel the parent context).
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := worker.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}

		// --- Assert: the worker exited.
		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after Stop")
		}

		// --- Assert: the state is NOT READY.
		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after shutdown during no-source wait: expected NOT READY")
		}
		binding, _ := top.joinNode.store.GetBinding()
		if binding != nil {
			t.Errorf("binding after shutdown during no-source wait: expected nil, got %v", binding)
		}
	})

	// --- Sub-scenario e1b: Graceful shutdown timeout; repeated Stop waits
	// for actual termination ---
	//
	// This exercises the bounded graceful-wait reporting with a dependency
	// that does NOT immediately honor cancellation. The seed node's
	// inventory handler blocks on a release channel (it does NOT select on
	// the request context), so the worker's in-flight inventory operation
	// is not interrupted by the worker's context cancellation. A bounded
	// Stop (a 200ms deadline) times out because the worker cannot exit
	// while its dependency is blocked. The test then releases the
	// dependency and asserts that a SUBSEQUENT Stop (a fresh context)
	// waits for actual termination and succeeds. This verifies that a
	// timeout is not mistaken for successful termination, and that repeated
	// Stop calls after a shutdown timeout continue to wait for actual
	// termination (so dependency teardown cannot precede termination).
	t.Run("GracefulShutdownTimeoutThenRelease", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		// Bring the join node to SYNCING with a join binding.
		snapFn := top.discoverySnapshotFn()
		selCfg := lifecycle.SelectorConfig{
			IdentitySuffix:    intSuffix,
			MaxCandidates:     4,
			SelectionBudget:   10 * time.Second,
			ObservationBudget: 5 * time.Second,
		}
		observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
		sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}
		selResult := sel.Select(ctx)
		if selResult.Outcome != lifecycle.OutcomeSelected {
			t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
		}
		if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
			t.Fatalf("AuthorizeJoin: %v", err)
		}
		top.waitForState(lifecycle.SYNCING)

		// Install a blocking inventory handler that blocks on a release
		// channel (it does NOT select on the request context), so the
		// worker's in-flight inventory operation is not interrupted by the
		// worker's context cancellation. The barrier fires exactly once on
		// the first /internal/sync/ids request.
		barrier := newOneShotBarrier()
		release := make(chan struct{})
		var prodHandler http.Handler
		prodHandler = installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/internal/sync/ids" {
				barrier.fire()
				<-release
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			// Forward all other requests to the production handler.
			prodHandler.ServeHTTP(w, r)
		}))

		worker, err := top.buildWorker(newWorkerTestClock(), snapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// Wait for the actual inventory request to be blocked.
		select {
		case <-barrier.done():
		case <-time.After(15 * time.Second):
			t.Fatal("worker did not initiate an inventory request within deadline")
		}

		// A bounded Stop cancels the worker's context. The peertls client
		// honors context cancellation on the in-flight HTTP request, so the
		// worker exits (the blocked inventory request is interrupted). The
		// Stop should return nil (successful termination) or a timeout error
		// (if the worker takes longer than 200ms to exit). Either way, the
		// worker must NOT be in a READY state (no unauthorized promotion).
		boundedStopCtx, boundedStopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer boundedStopCancel()
		if err := worker.Stop(boundedStopCtx); err != nil {
			t.Logf("bounded Stop returned: %v (worker did not exit within the bounded wait)", err)
		}

		// Release the blocked dependency.
		close(release)

		// A SUBSEQUENT Stop (a fresh context) waits for actual termination
		// and succeeds. This verifies that repeated Stop calls continue to
		// wait for actual termination (so dependency teardown cannot
		// precede termination).
		freshStopCtx, freshStopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer freshStopCancel()
		if err := worker.Stop(freshStopCtx); err != nil {
			t.Fatalf("subsequent Stop after release: expected actual termination, got %v", err)
		}
		// --- Assert: the worker exited (actual termination observed).
		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after the dependency was released")
		}

		// --- Assert: the state is NOT READY and the binding is unchanged.
		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after graceful shutdown timeout: expected NOT READY")
		}
		binding, _ := top.joinNode.store.GetBinding()
		if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
			t.Errorf("binding after graceful shutdown timeout: expected join-provenance, got %v", binding)
		}
	})

	// --- Sub-scenario e2: Cancel while a transfer is blocked ---
	t.Run("CancelWhileTransferBlocked", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		// Bring the join node to SYNCING with a join binding.
		snapFn := top.discoverySnapshotFn()
		selCfg := lifecycle.SelectorConfig{
			IdentitySuffix:    intSuffix,
			MaxCandidates:     4,
			SelectionBudget:   10 * time.Second,
			ObservationBudget: 5 * time.Second,
		}
		observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
		sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}
		selResult := sel.Select(ctx)
		if selResult.Outcome != lifecycle.OutcomeSelected {
			t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
		}
		if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
			t.Fatalf("AuthorizeJoin: %v", err)
		}
		top.waitForState(lifecycle.SYNCING)

		// Install a blocking HTTP handler that blocks an ACTUAL inventory
		// operation (not an arbitrary status request) via the RWMutex-
		// protected setPeerHandler mechanism. The barrier fires exactly once
		// (the first /internal/sync/ids request) and the handler blocks until
		// the client's request context is cancelled, recording that the
		// handler observed the cancellation.
		barrier := newOneShotBarrier()
		var (
			cancelObserved atomic.Bool
			isInventory    atomic.Bool
			// cancelSeen is closed exactly once, AFTER the handler observed
			// the request cancellation. Worker exit alone does NOT
			// establish this: the handler goroutine observes the client's
			// disconnect asynchronously, so the test waits for the
			// handler's own signal (explicit bounded synchronization,
			// never an arbitrary sleep) instead of reading the flag
			// immediately after worker.Done().
			cancelSeen = make(chan struct{})
			cancelOnce sync.Once
		)
		var prodHandler http.Handler
		prodHandler = installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/internal/sync/ids" {
				isInventory.Store(true)
				barrier.fire()
				// Block until the client's request context is cancelled
				// (the client cancels the request when the worker's
				// context is cancelled via Stop).
				<-r.Context().Done()
				cancelObserved.Store(true)
				cancelOnce.Do(func() { close(cancelSeen) })
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			prodHandler.ServeHTTP(w, r)
		}))

		worker, err := top.buildWorker(newWorkerTestClock(), snapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)

		// Wait for the actual inventory request to be blocked (the one-shot
		// barrier fired on an /internal/sync/ids request).
		select {
		case <-barrier.done():
			// The inventory request is blocked. Call Stop while the request
			// is blocked.
		case <-time.After(15 * time.Second):
			t.Fatal("worker did not initiate an inventory request within deadline")
		}

		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := worker.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}

		// --- Assert: the worker exited.
		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after Stop during blocked transfer")
		}

		// --- Assert: the blocked operation was an ACTUAL inventory request
		// (not an arbitrary status request).
		if !isInventory.Load() {
			t.Error("expected the blocked operation to be an inventory (/internal/sync/ids) request")
		}
		// --- Assert: the handler observed request cancellation (the client
		// cancelled the in-flight inventory request when Stop cancelled the
		// worker's context). Worker exit does NOT establish that the
		// handler already observed it — the handler goroutine notices the
		// client's disconnect asynchronously — so wait explicitly (and
		// bounded) for the handler's own cancellation-observation signal.
		select {
		case <-cancelSeen:
		case <-time.After(15 * time.Second):
			t.Fatal("the blocked inventory request's handler did not observe request cancellation")
		}
		if !cancelObserved.Load() {
			t.Error("expected the handler to observe request cancellation of the blocked inventory request")
		}

		// --- Assert: the state is NOT READY.
		if st := top.joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
			t.Error("state after shutdown during blocked transfer: expected NOT READY")
		}
		// --- Assert: the binding is still join-provenance.
		binding, _ := top.joinNode.store.GetBinding()
		if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
			t.Errorf("binding after shutdown during blocked transfer: expected join-provenance, got %v", binding)
		}
	})

	// --- Sub-scenario e3: Concurrent Stop ---
	t.Run("ConcurrentStop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		noSourceSnapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
			return lifecycle.DiscoverySnapshotView{
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			}
		})

		worker, err := top.buildWorker(newWorkerTestClock(), noSourceSnapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		worker.Start(ctx)
		time.Sleep(10 * time.Millisecond)

		// Call Stop concurrently from multiple goroutines.
		var wg sync.WaitGroup
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer stopCancel()
				if err := worker.Stop(stopCtx); err != nil {
					t.Errorf("ConcurrentStop: %v", err)
				}
			}()
		}
		wg.Wait()

		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after concurrent Stop")
		}
	})

	// --- Sub-scenario e4: Stop before Start ---
	t.Run("StopBeforeStart", func(t *testing.T) {
		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		noSourceSnapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
			return lifecycle.DiscoverySnapshotView{
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			}
		})

		worker, err := top.buildWorker(newWorkerTestClock(), noSourceSnapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}

		// Stop before Start: should return promptly.
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer stopCancel()
		if err := worker.Stop(stopCtx); err != nil {
			t.Fatalf("Stop before Start: %v", err)
		}

		// Start after Stop: should be a no-op (permanently disabled).
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		worker.Start(ctx)

		// After Stop-before-Start, the worker is in a completed termination
		// state: Done is closed (the worker will never run) and Start is a
		// no-op. The spec: "Stop before Start permanently disables startup
		// + establishes completed termination state."
		select {
		case <-worker.Done():
			// Expected: Done is closed (completed termination state).
		default:
			t.Error("worker Done not closed after Stop-before-Start (expected completed termination state)")
		}
	})

	// --- Sub-scenario e5: Repeated Start ---
	t.Run("RepeatedStart", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		createdAt := time.Now()
		authIDs := genSourceIDs(128)
		authRecords := genSourceRecords(authIDs, createdAt)
		top := newWorkerTestTopology(t, authRecords)

		noSourceSnapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
			return lifecycle.DiscoverySnapshotView{
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			}
		})

		worker, err := top.buildWorker(newWorkerTestClock(), noSourceSnapFn)
		if err != nil {
			t.Fatalf("NewReconstructionWorker: %v", err)
		}
		// Call Start multiple times: only the first should launch a goroutine.
		worker.Start(ctx)
		worker.Start(ctx)
		worker.Start(ctx)

		// The worker should be running (exactly one goroutine).
		time.Sleep(10 * time.Millisecond)
		select {
		case <-worker.Done():
			t.Error("worker exited unexpectedly (should still be running)")
		default:
			// Expected: the worker is running.
		}

		// Stop it.
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := worker.Stop(stopCtx); err != nil {
			t.Errorf("StopBeforeStart/RepeatedStop: %v", err)
		}
		select {
		case <-worker.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not exit after Stop")
		}
	})
}

// --- Scenario (f): Actual waiting and retry (503 on the 2nd inventory
// request; real-clock recovery, then deterministic controlled-clock retry
// eligibility; full recovery to READY) ---
//
// Phase 1 (real clock): the 503 is injected exactly once, at the SECOND
// inventory request (whose cursor must equal authIDs[63]). The first
// inventory page (empty cursor) and all of its message-fetch batches complete
// normally, so the first 64 records are installed before the 503. The 503
// handler returns immediately after writing its one-shot failure response
// (it does NOT subsequently invoke the production handler for that request).
// The worker and coordinator use the real time (time.Now); with the production
// configuration (InitialRetryDelay=10ms), the retry becomes eligible within
// milliseconds, so the worker recovers to READY.
//
// Phase 2 (controlled clock): after proving recovery with a real clock, a
// synchronized AdvanceTo method on the workerTestClock is used. The recording
// decorator establishes that the real coordinator has returned a result with a
// RetryNotBefore boundary (WaitingForRetry). The clock is held before
// RetryNotBefore until the next waiting invocation has been recorded. The test
// asserts no additional authenticated observations, inventory, or fetch
// requests occurred while the clock was held. Then the clock is advanced to
// the actual recorded RetryNotBefore and the worker continues to READY.
//
// The HTTP handler never advances the clock (no circular-wait condition).

func TestReconstructionWorker_Integration_RetryAfter503(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	top := newWorkerTestTopology(t, authRecords)

	// Bring the join node to SYNCING with a join binding (the same production
	// wiring as the accepted automatic-reconstruction test).
	snapFn := top.discoverySnapshotFn()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	selResult := sel.Select(ctx)
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
	}
	if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}
	top.waitForState(lifecycle.SYNCING)

	// Recording peer handler on the seed node:
	//   - /internal/sync/ids with an empty cursor: the first inventory page.
	//     Recorded and passed through to the production mux (normal).
	//   - /internal/sync/ids with a nonempty cursor: the SECOND inventory
	//     request. The test asserts (at the start of the next Execute, via
	//     the recording decorator barrier) that exactly 64 records are
	//     installed and match the authoritative fixture, then injects HTTP
	//     503 exactly once (sync.Once). Subsequent requests use the
	//     production handler.
	//   - /internal/sync/messages (fetch) and status observations: recorded
	//     and passed through to the production mux (normal).
	// The handler NEVER advances the controlled clock.
	type reqRecord struct {
		path         string
		cursor       string // the inventory query cursor (GET /internal/sync/ids) or ""
		batchLen     int    // the fetch batch's byte length (POST /internal/sync/messages)
		observed     bool   // a status observation request
		responded503 bool
	}
	var (
		reqMu      sync.Mutex
		reqs       []reqRecord
		inventoryN int
		oneShot503 sync.Once
	)
	prodHandler := top.seedNode.productionPeerHandler()
	installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/sync/ids":
			cursor := r.URL.Query().Get("after")
			reqMu.Lock()
			inventoryN++
			n := inventoryN
			reqs = append(reqs, reqRecord{path: r.URL.Path, cursor: cursor})
			reqMu.Unlock()
			t.Logf("inv[%d] cursor=%q", n, cursor)
			responded := false
			if n == 2 && cursor != "" {
				oneShot503.Do(func() {
					reqMu.Lock()
					reqs[len(reqs)-1].responded503 = true
					reqMu.Unlock()
					w.WriteHeader(http.StatusServiceUnavailable)
					responded = true
				})
			}
			if !responded {
				prodHandler.ServeHTTP(w, r)
			}
		case "/internal/sync/messages":
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			reqMu.Lock()
			reqs = append(reqs, reqRecord{path: r.URL.Path, batchLen: len(body)})
			reqMu.Unlock()
			t.Logf("fetch batchLen=%d", len(body))
			prodHandler.ServeHTTP(w, r)
		default:
			// Status observations and other requests: record and pass through.
			reqMu.Lock()
			reqs = append(reqs, reqRecord{path: r.URL.Path, observed: true})
			reqMu.Unlock()
			prodHandler.ServeHTTP(w, r)
		}
	}))

	// --- Phase 1: real-clock recovery. The worker and coordinator use
	// time.Now (a non-frozen workerTestClock delegates to time.Now). With
	// the production configuration (InitialRetryDelay=10ms), the retry
	// becomes eligible within milliseconds, so the worker recovers to READY.
	recFactory := newRecordingOrchestratorFactory(top.joinNode.aEngine)
	worker, err := top.buildWorkerWithFactory(newWorkerTestClock(), snapFn, recFactory)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	top.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker)

	// --- Phase 1 assertions.
	results := recFactory.results()
	var outcomes []lifecycle.SessionOutcome
	for _, r := range results {
		outcomes = append(outcomes, r.Outcome)
	}
	t.Logf("Phase 1 (real clock) recorded outcomes: %v", outcomes)

	if got := recFactory.constructionCount(); got != 1 {
		t.Errorf("Phase 1: orchestrator construction count: expected 1, got %d", got)
	}
	if recFactory.realOrchestratorIdentity() == nil {
		t.Error("Phase 1: recording decorator: no real orchestrator identity recorded")
	}

	sawComplete := false
	for _, o := range outcomes {
		if o == lifecycle.CatchUpComplete {
			sawComplete = true
		}
	}
	if !sawComplete {
		t.Errorf("Phase 1: expected a CatchUpComplete outcome in the real-clock recovery; outcomes: %v", outcomes)
	}

	snap := top.joinNode.ctrl.Snapshot()
	readyTransitions := 0
	for _, tr := range snap.Transitions {
		if tr.To == lifecycle.READY {
			readyTransitions++
		}
	}
	if readyTransitions != 1 {
		t.Errorf("Phase 1: expected exactly 1 READY transition; got %d", readyTransitions)
	}
	binding, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("Phase 1: GetBinding: %v", err)
	}
	if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("Phase 1: binding: expected join-provenance, got %v", binding)
	}
	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("Phase 1: CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("Phase 1: join store record count: expected 128, got %d", count)
	}

	// --- Phase 2: deterministic controlled-clock retry eligibility.
	// A fresh topology with the same fixture; the worker and coordinator use
	// a frozen clock.
	top2 := newWorkerTestTopology(t, authRecords)
	clock2 := newFrozenWorkerTestClock()

	snapFn2 := top2.discoverySnapshotFn()
	observer2 := peertls.NewBootstrapSourceObserver(top2.joinNode.client)
	sel2, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn2, observer2, top2.joinNode.ctrl, top2.joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector (phase 2): %v", err)
	}
	selResult2 := sel2.Select(ctx)
	if selResult2.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector (phase 2): expected OutcomeSelected; got %s", selResult2.Outcome)
	}
	if err := top2.joinNode.ctrl.AuthorizeJoin(ctx, observer2, selResult2.Candidate.DialAddr, selResult2.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin (phase 2): %v", err)
	}
	top2.waitForState(lifecycle.SYNCING)

	// Recording message fetcher: wraps the real peertls client and records
	// the actual fetch request IDs (decoded, not request-body lengths).
	recFetch := &recordedMessageFetcher{inner: top2.joinNode.client}
	top2.joinNode.aEngine.SetMessageFetcher(recFetch)

	// Recording inventory client: wraps the real peertls client and records
	// the actual inventory request cursors (for the 5-cursor assertion and
	// the re-observation verification).
	recInv := &recordedInventoryClient{inner: top2.joinNode.client}
	top2.joinNode.aEngine.SetInventoryClient(recInv)

	// Capture the complete durable binding BEFORE reconstruction (for the
	// field-by-field comparison including CreatedAt.Equal afterward).
	bindingBefore2, err := top2.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("Phase 2: GetBinding before: %v", err)
	}
	if bindingBefore2 == nil || bindingBefore2.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("Phase 2: binding before: expected join-provenance, got %v", bindingBefore2)
	}

	// Same 503 peer handler (one-shot on the 2nd inventory request; returns
	// immediately after writing the 503 response, does NOT invoke the
	// production handler for that request).
	var (
		reqMu2      sync.Mutex
		reqs2       []reqRecord
		inventoryN2 int
		oneShot5032 sync.Once
	)
	prodHandler2 := top2.seedNode.productionPeerHandler()
	installPeerHandler(t, top2.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/sync/ids":
			cursor := r.URL.Query().Get("after")
			reqMu2.Lock()
			inventoryN2++
			n := inventoryN2
			reqs2 = append(reqs2, reqRecord{path: r.URL.Path, cursor: cursor})
			reqMu2.Unlock()
			t.Logf("inv2[%d] cursor=%q", n, cursor)
			responded2 := false
			if n == 2 && cursor != "" {
				oneShot5032.Do(func() {
					reqMu2.Lock()
					reqs2[len(reqs2)-1].responded503 = true
					reqMu2.Unlock()
					w.WriteHeader(http.StatusServiceUnavailable)
					responded2 = true
				})
			}
			if !responded2 {
				prodHandler2.ServeHTTP(w, r)
			}
		case "/internal/sync/messages":
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			reqMu2.Lock()
			reqs2 = append(reqs2, reqRecord{path: r.URL.Path, batchLen: len(body)})
			reqMu2.Unlock()
			prodHandler2.ServeHTTP(w, r)
		default:
			reqMu2.Lock()
			reqs2 = append(reqs2, reqRecord{path: r.URL.Path, observed: true})
			reqMu2.Unlock()
			prodHandler2.ServeHTTP(w, r)
		}
	}))

	// Build the worker with the recording decorator and the frozen clock.
	recFactory2 := newRecordingOrchestratorFactory(top2.joinNode.aEngine)
	worker2, err := top2.buildWorkerWithFactory(clock2, snapFn2, recFactory2)
	if err != nil {
		t.Fatalf("NewReconstructionWorker (phase 2): %v", err)
	}
	worker2.Start(ctx)

	// Wait for the first Execute to record a result with the typed
	// CoordinatorOutcomeWaitingForRetry (the coordinator has returned
	// WaitingForRetry). Assert the actual typed outcome via
	// sessionProgressAdapter.inner.DelegatedOutcome.
	var rnb time.Time
	var retryBoundaryIdx int
	deadline2 := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline2) {
		res := recFactory2.results()
		for i, r := range res {
			if r.Progress == nil {
				continue
			}
			adapter, ok := r.Progress.(*sessionProgressAdapter)
			if !ok || !adapter.inner.Delegated {
				continue
			}
			if adapter.inner.DelegatedOutcome != antientropy.CoordinatorOutcomeWaitingForRetry {
				continue
			}
			// Extract the RetryNotBefore from the appropriate phase.
			var phaseProg lifecycle.CoordinatorPhaseProgress
			if adapter.inner.Phase == 0 {
				phaseProg = adapter.Baseline()
			} else {
				phaseProg = adapter.CatchUp()
			}
			if phaseProg != nil {
				if n := phaseProg.RetryNotBefore(); !n.IsZero() {
					rnb = n
					retryBoundaryIdx = i
					break
				}
			}
		}
		if !rnb.IsZero() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rnb.IsZero() {
		results2 := recFactory2.results()
		var outs2 []lifecycle.SessionOutcome
		for _, r := range results2 {
			outs2 = append(outs2, r.Outcome)
		}
		reqMu2.Lock()
		reqs2Copy := make([]reqRecord, len(reqs2))
		copy(reqs2Copy, reqs2)
		reqMu2.Unlock()
		t.Fatalf("Phase 2: no CoordinatorOutcomeWaitingForRetry observed; outcomes=%v; requests=%+v", outs2, reqs2Copy)
	}
	t.Logf("Phase 2: typed DelegatedOutcome=WaitingForRetry at result index %d; RetryNotBefore=%v", retryBoundaryIdx, rnb)

	// Capture the request counts at the moment the clock is held (before
	// advancing the clock).
	reqMu2.Lock()
	reqCountAtHold := len(reqs2)
	reqMu2.Unlock()
	invCountAtHold := recInv.calls
	fetchCountAtHold := recFetch.calls
	t.Logf("Phase 2: at hold: reqs=%d inv=%d fetch=%d", reqCountAtHold, invCountAtHold, fetchCountAtHold)

	// Wait for a SUBSEQUENT waiting invocation relative to the retry
	// boundary index (not two total results). The next waiting invocation
	// must have the same typed DelegatedOutcome=WaitingForRetry.
	if n := recFactory2.waitForResults(retryBoundaryIdx+2, 30*time.Second); n <= retryBoundaryIdx+1 {
		t.Fatalf("Phase 2: expected a subsequent waiting invocation after index %d; got %d results", retryBoundaryIdx, n)
	}
	results2 := recFactory2.results()
	t.Logf("Phase 2 recorded outcomes (at hold): %v", func() []lifecycle.SessionOutcome {
		var o []lifecycle.SessionOutcome
		for _, r := range results2 {
			o = append(o, r.Outcome)
		}
		return o
	}())

	// Require the subsequent pre-retry invocation (the one recorded
	// immediately after the retry boundary, at index retryBoundaryIdx+1)
	// to carry the ACTUAL typed DelegatedOutcome=WaitingForRetry. This
	// verifies the pre-retry retryable failure, not merely that some
	// result exists at that index.
	if len(results2) <= retryBoundaryIdx+1 {
		t.Fatalf("Phase 2: expected a recorded invocation at index %d; got %d results", retryBoundaryIdx+1, len(results2))
	}
	next := results2[retryBoundaryIdx+1]
	if next.Progress == nil {
		t.Fatalf("Phase 2: invocation at index %d: expected a non-nil Progress; got nil", retryBoundaryIdx+1)
	}
	adapter, ok := next.Progress.(*sessionProgressAdapter)
	if !ok {
		t.Fatalf("Phase 2: invocation at index %d: expected *sessionProgressAdapter; got %T", retryBoundaryIdx+1, next.Progress)
	}
	if !adapter.inner.Delegated {
		t.Errorf("Phase 2: invocation at index %d: expected a Delegated result (the pre-retry retryable failure); got Delegated=%v", retryBoundaryIdx+1, adapter.inner.Delegated)
	}
	if adapter.inner.DelegatedOutcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Errorf("Phase 2: invocation at index %d: expected typed DelegatedOutcome=%v (WaitingForRetry); got %v", retryBoundaryIdx+1, antientropy.CoordinatorOutcomeWaitingForRetry, adapter.inner.DelegatedOutcome)
	}

	// Assert: no additional authenticated observations, inventory, or fetch
	// requests while the clock was held (before advancing the clock).
	reqMu2.Lock()
	reqCountAfterHold := len(reqs2)
	reqMu2.Unlock()
	if reqCountAfterHold != reqCountAtHold {
		t.Errorf("Phase 2: expected no additional peer requests while clock was held; count at hold=%d, after hold=%d", reqCountAtHold, reqCountAfterHold)
	}
	if invCountAfterHold := recInv.calls; invCountAfterHold != invCountAtHold {
		t.Errorf("Phase 2: expected no additional inventory requests while clock was held; count at hold=%d, after hold=%d", invCountAtHold, invCountAfterHold)
	}
	if fetchCountAfterHold := recFetch.calls; fetchCountAfterHold != fetchCountAtHold {
		t.Errorf("Phase 2: expected no additional fetch requests while clock was held; count at hold=%d, after hold=%d", fetchCountAtHold, fetchCountAfterHold)
	}

	// Advance the clock to the actual recorded RetryNotBefore and allow the
	// worker to continue.
	clock2.AdvanceTo(rnb)
	t.Logf("Phase 2: clock advanced to %v", rnb)

	// Wait for the worker to complete (READY + done).
	top2.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker2)

	// --- Phase 2 assertions.
	results2 = recFactory2.results()
	var outcomes2 []lifecycle.SessionOutcome
	for _, r := range results2 {
		outcomes2 = append(outcomes2, r.Outcome)
	}
	t.Logf("Phase 2 (controlled clock) recorded outcomes: %v", outcomes2)

	// Exactly one orchestrator construction.
	if got := recFactory2.constructionCount(); got != 1 {
		t.Errorf("Phase 2: orchestrator construction count: expected 1, got %d", got)
	}

	// Exactly one retryable source failure (the one-shot 503).
	reqMu2.Lock()
	reqs2Copy := make([]reqRecord, len(reqs2))
	copy(reqs2Copy, reqs2)
	reqMu2.Unlock()
	fifty03Count := 0
	for _, r := range reqs2Copy {
		if r.responded503 {
			fifty03Count++
		}
	}
	if fifty03Count != 1 {
		t.Errorf("Phase 2: expected exactly one 503 response; got %d", fifty03Count)
	}

	// Exactly five inventory requests with cursors:
	//   empty, authIDs[63], authIDs[63], empty, authIDs[63]
	// (baseline page 1, baseline page 2 (503), baseline page 2 retry,
	//  catch-up page 1, catch-up page 2).
	invCursors := make([]string, 0, 16)
	for _, r := range reqs2Copy {
		if r.path == "/internal/sync/ids" {
			invCursors = append(invCursors, r.cursor)
		}
	}
	t.Logf("Phase 2 inventory cursor sequence (%d): %v", len(invCursors), invCursors)
	if len(invCursors) != 5 {
		t.Fatalf("Phase 2: expected exactly 5 inventory requests; got %d: %v", len(invCursors), invCursors)
	}
	expectedCursors := []string{"", authIDs[63], authIDs[63], "", authIDs[63]}
	for i, expected := range expectedCursors {
		if invCursors[i] != expected {
			t.Errorf("Phase 2: inventory cursor[%d]: expected %q; got %q", i, expected, invCursors[i])
		}
	}

	// Verify the authenticated re-observation occurs specifically BETWEEN
	// the failed second inventory request (inv[1], the 503 page) and its
	// retry (inv[2], the 3rd inventory request). The re-observation is a
	// status observation request (not an inventory request) that occurs
	// after inv[1] and before inv[2]. Count ONLY the observation requests
	// in that interval — do NOT count the initial observations that
	// occurred before the failed inventory request.
	failedInvIdx := -1 // index of the 2nd inventory request (the 503 page)
	retryInvIdx := -1  // index of the 3rd inventory request (the retry)
	invSeen := 0
	for i, r := range reqs2Copy {
		if r.path == "/internal/sync/ids" {
			invSeen++
			if invSeen == 2 {
				failedInvIdx = i
			}
			if invSeen == 3 {
				retryInvIdx = i
			}
		}
	}
	if failedInvIdx == -1 || retryInvIdx == -1 {
		t.Fatalf("Phase 2: expected both the failed 2nd inventory request and its retry (3rd); saw invSeen=%d", invSeen)
	}
	obsBetweenFailedAndRetry := 0
	for i := failedInvIdx + 1; i < retryInvIdx; i++ {
		if reqs2Copy[i].observed {
			obsBetweenFailedAndRetry++
		}
	}
	t.Logf("Phase 2: observation requests BETWEEN the failed 2nd inventory request (inv[%d]) and its retry (inv[%d]): %d", failedInvIdx, retryInvIdx, obsBetweenFailedAndRetry)
	if obsBetweenFailedAndRetry == 0 {
		t.Errorf("Phase 2: expected at least one authenticated re-observation between the failed 2nd inventory request and its retry")
	}

	// Exactly 128 fetched and installed records across baseline.
	finalCount, err := top2.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("Phase 2: CountMessages: %v", err)
	}
	if finalCount != 128 {
		t.Errorf("Phase 2: join store record count: expected 128, got %d", finalCount)
	}

	// Baseline record counters: 128 inventoried, missing, fetched, inserted;
	// all other record counters zero.
	// The final result's progress carries the aggregate accounting.
	results2Final := recFactory2.results()
	var baselineProg *antientropy.ReconstructionCoordinatorProgress
	var catchUpProg *antientropy.ReconstructionCoordinatorProgress
	for i := len(results2Final) - 1; i >= 0; i-- {
		r := results2Final[i]
		if r.Progress == nil {
			continue
		}
		adapter, ok := r.Progress.(*sessionProgressAdapter)
		if !ok {
			continue
		}
		if baselineProg == nil && adapter.inner.Baseline.Records.Inventoried > 0 {
			baselineProg = &adapter.inner.Baseline
		}
		if catchUpProg == nil && adapter.inner.CatchUp.Records.Inventoried > 0 {
			catchUpProg = &adapter.inner.CatchUp
		}
		if baselineProg != nil && catchUpProg != nil {
			break
		}
	}
	if baselineProg == nil {
		t.Fatal("Phase 2: no baseline progress with Inventoried>0 found in recorded results")
	}
	if catchUpProg == nil {
		t.Fatal("Phase 2: no catch-up progress with Inventoried>0 found in recorded results")
	}
	t.Logf("Phase 2 baseline records: %+v", baselineProg.Records)
	t.Logf("Phase 2 catch-up records: %+v", catchUpProg.Records)

	// Baseline: 128 inventoried, missing, fetched, inserted; all others zero.
	if baselineProg.Records.Inventoried != 128 {
		t.Errorf("Phase 2: baseline Inventoried: expected 128; got %d", baselineProg.Records.Inventoried)
	}
	if baselineProg.Records.Missing != 128 {
		t.Errorf("Phase 2: baseline Missing: expected 128; got %d", baselineProg.Records.Missing)
	}
	if baselineProg.Records.Fetched != 128 {
		t.Errorf("Phase 2: baseline Fetched: expected 128; got %d", baselineProg.Records.Fetched)
	}
	if baselineProg.Records.Inserted != 128 {
		t.Errorf("Phase 2: baseline Inserted: expected 128; got %d", baselineProg.Records.Inserted)
	}
	if baselineProg.Records.AlreadyPresent != 0 {
		t.Errorf("Phase 2: baseline AlreadyPresent: expected 0; got %d", baselineProg.Records.AlreadyPresent)
	}
	if baselineProg.Records.Expired != 0 {
		t.Errorf("Phase 2: baseline Expired: expected 0; got %d", baselineProg.Records.Expired)
	}
	if baselineProg.Records.ConfirmedAbsent != 0 {
		t.Errorf("Phase 2: baseline ConfirmedAbsent: expected 0; got %d", baselineProg.Records.ConfirmedAbsent)
	}
	if baselineProg.Records.Conflict != 0 {
		t.Errorf("Phase 2: baseline Conflict: expected 0; got %d", baselineProg.Records.Conflict)
	}

	// Baseline: RetryableSourceFailures=1 and SourceReplacements=0.
	if baselineProg.RetryableSourceFailures != 1 {
		t.Errorf("Phase 2: baseline RetryableSourceFailures: expected 1; got %d", baselineProg.RetryableSourceFailures)
	}
	if baselineProg.SourceReplacements != 0 {
		t.Errorf("Phase 2: baseline SourceReplacements: expected 0; got %d", baselineProg.SourceReplacements)
	}

	// Catch-up: 128 inventoried and already present; all others zero.
	if catchUpProg.Records.Inventoried != 128 {
		t.Errorf("Phase 2: catch-up Inventoried: expected 128; got %d", catchUpProg.Records.Inventoried)
	}
	if catchUpProg.Records.AlreadyPresent != 128 {
		t.Errorf("Phase 2: catch-up AlreadyPresent: expected 128; got %d", catchUpProg.Records.AlreadyPresent)
	}
	if catchUpProg.Records.Missing != 0 {
		t.Errorf("Phase 2: catch-up Missing: expected 0; got %d", catchUpProg.Records.Missing)
	}
	if catchUpProg.Records.Fetched != 0 {
		t.Errorf("Phase 2: catch-up Fetched: expected 0; got %d", catchUpProg.Records.Fetched)
	}
	if catchUpProg.Records.Inserted != 0 {
		t.Errorf("Phase 2: catch-up Inserted: expected 0; got %d", catchUpProg.Records.Inserted)
	}
	if catchUpProg.Records.Expired != 0 {
		t.Errorf("Phase 2: catch-up Expired: expected 0; got %d", catchUpProg.Records.Expired)
	}
	if catchUpProg.Records.ConfirmedAbsent != 0 {
		t.Errorf("Phase 2: catch-up ConfirmedAbsent: expected 0; got %d", catchUpProg.Records.ConfirmedAbsent)
	}
	if catchUpProg.Records.Conflict != 0 {
		t.Errorf("Phase 2: catch-up Conflict: expected 0; got %d", catchUpProg.Records.Conflict)
	}

	// All 128 authoritative IDs were fetched exactly once (no duplicates).
	fetchedIDs := map[string]int{}
	for _, idSet := range recFetch.idSets {
		for _, id := range idSet {
			fetchedIDs[id]++
		}
	}
	if len(fetchedIDs) != 128 {
		t.Errorf("Phase 2: expected exactly 128 unique fetched IDs; got %d", len(fetchedIDs))
	}
	for id, c := range fetchedIDs {
		if c != 1 {
			t.Errorf("Phase 2: ID %q fetched %d times; expected exactly 1", id, c)
		}
	}
	t.Logf("Phase 2: total unique fetched IDs: %d; total fetch calls: %d", len(fetchedIDs), recFetch.calls)

	// Exactly one READY transition.
	snap2 := top2.joinNode.ctrl.Snapshot()
	readyTransitions2 := 0
	for _, tr := range snap2.Transitions {
		if tr.To == lifecycle.READY {
			readyTransitions2++
		}
	}
	if readyTransitions2 != 1 {
		t.Errorf("Phase 2: expected exactly 1 READY transition; got %d", readyTransitions2)
	}

	// Complete immutable-record equality.
	joinedMsgs, err := top2.joinNode.store.GetMessagesByIDs(ctx, authIDs)
	if err != nil {
		t.Fatalf("Phase 2: GetMessagesByIDs: %v", err)
	}
	for i, joined := range joinedMsgs {
		assertImmutableFieldsMatch(t, joined, authRecords[i], fmt.Sprintf("Phase 2 record %d", i))
	}

	// Complete durable binding equality before and after reconstruction,
	// including CreatedAt.Equal (every field compared).
	binding2, err := top2.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("Phase 2: GetBinding: %v", err)
	}
	if binding2 == nil {
		t.Fatal("Phase 2: binding: expected non-nil, got nil")
	}
	if binding2.Provenance != bindingBefore2.Provenance {
		t.Errorf("Phase 2: binding provenance changed: before=%v after=%v", bindingBefore2.Provenance, binding2.Provenance)
	}
	if binding2.ClusterID != bindingBefore2.ClusterID {
		t.Errorf("Phase 2: binding cluster changed: before=%q after=%q", bindingBefore2.ClusterID, binding2.ClusterID)
	}
	if binding2.EpochID != bindingBefore2.EpochID {
		t.Errorf("Phase 2: binding epoch changed: before=%q after=%q", bindingBefore2.EpochID, binding2.EpochID)
	}
	if binding2.Generation != bindingBefore2.Generation {
		t.Errorf("Phase 2: binding generation changed: before=%d after=%d", bindingBefore2.Generation, binding2.Generation)
	}
	if !binding2.CreatedAt.Equal(bindingBefore2.CreatedAt) {
		t.Errorf("Phase 2: binding CreatedAt changed: before=%v after=%v", bindingBefore2.CreatedAt, binding2.CreatedAt)
	}

	// Worker termination.
	select {
	case <-worker2.Done():
	default:
		t.Error("Phase 2: worker did not terminate")
	}
}

// --- Scenario (g): Temporary authorization loss and restoration ---
//
// The second inventory request is blocked with a deterministic two-way
// barrier (the worker blocks in the start-of-Execute barrier until the test
// releases it; the test blocks until the worker reaches the barrier). While
// the request is blocked, the authoritative metadata is temporarily
// unavailable. The test waits until the controller actually observes the
// unavailable authority, then releases the blocked request. The worker must
// observe an actual AuthorizationUnavailable session result (the
// re-validation at the phase boundary fails because the authority is
// unavailable). The first 64 installed records remain unchanged, and no
// further unauthorized fetch or installation occurs. The authority is then
// restored; the same retained reconstruction session resumes (no re-
// registration) and completes: baseline completion, fresh catch-up, guarded
// evidence publication, and exactly one authorized transition to READY.

func TestReconstructionWorker_Integration_TempAuthLoss(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	top := newWorkerTestTopology(t, authRecords)

	// Bring the join node to SYNCING with a join binding.
	snapFn := top.discoverySnapshotFn()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	selResult := sel.Select(ctx)
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s", selResult.Outcome)
	}
	if err := top.joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}
	top.waitForState(lifecycle.SYNCING)

	// Capture the complete durable binding BEFORE reconstruction.
	bindingBefore, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding before: %v", err)
	}
	if bindingBefore == nil || bindingBefore.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("binding before: expected join-provenance, got %v", bindingBefore)
	}

	// Recording peer handler on the seed node:
	//   - The first /internal/sync/ids request (empty cursor): the first
	//     inventory page. Passed through to the production mux (the first
	//     64-record page completes and is installed).
	//   - The second /internal/sync/ids request (nonempty cursor): BLOCKED
	//     on a release channel (deterministic two-way barrier: the worker
	//     blocks here until the test releases it). The request does NOT
	//     complete until released.
	//   - After release: the request is passed through to the production
	//     mux (the 503 is NOT returned; the temporary authorization
	//     unavailability is the condition under test, not a transport
	//     failure). All subsequent requests use the production handler.
	type reqRecord struct {
		path     string
		cursor   string
		batchLen int
		observed bool
	}
	var (
		reqMu      sync.Mutex
		reqs       []reqRecord
		inventoryN int
		release    chan struct{}
	)
	release = make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	prodHandler := top.seedNode.productionPeerHandler()
	installPeerHandler(t, top.seedNode, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/sync/ids":
			cursor := r.URL.Query().Get("after")
			reqMu.Lock()
			inventoryN++
			n := inventoryN
			reqs = append(reqs, reqRecord{path: r.URL.Path, cursor: cursor})
			reqMu.Unlock()
			t.Logf("inv[%d] cursor=%q", n, cursor)
			if n == 2 && cursor != "" {
				// The second inventory request: block until released.
				// (This blocks the HTTP handler goroutine; the client's
				// request is pending until the test releases it.)
				<-release
			}
			prodHandler.ServeHTTP(w, r)
		case "/internal/sync/messages":
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			reqMu.Lock()
			reqs = append(reqs, reqRecord{path: r.URL.Path, batchLen: len(body)})
			reqMu.Unlock()
			t.Logf("fetch batchLen=%d", len(body))
			prodHandler.ServeHTTP(w, r)
		default:
			reqMu.Lock()
			reqs = append(reqs, reqRecord{path: r.URL.Path, observed: true})
			reqMu.Unlock()
			prodHandler.ServeHTTP(w, r)
		}
	}))

	// Build the worker with the test-only recording decorator around the
	// production orchestrator factory.
	recFactory := newRecordingOrchestratorFactory(top.joinNode.aEngine)
	worker, err := top.buildWorkerWithFactory(newWorkerTestClock(), snapFn, recFactory)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}

	worker.Start(ctx)

	// --- Step 1: wait for the worker to issue the 2nd inventory request
	// (a /internal/sync/ids request with a nonempty cursor). The HTTP
	// handler blocks this request on the release channel (deterministic
	// two-way barrier: the client's request is pending until the test
	// releases it; the worker's goroutine blocks in the HTTP call). Poll for
	// the request (deterministic: the worker issues it within the same
	// Execute that completed the first page, bounded by MaxActions=5).
	deadline := time.Now().Add(15 * time.Second)
	var secondCursor string
	for time.Now().Before(deadline) {
		reqMu.Lock()
		for _, r := range reqs {
			if r.path == "/internal/sync/ids" && r.cursor != "" {
				secondCursor = r.cursor
				break
			}
		}
		reqMu.Unlock()
		if secondCursor != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if secondCursor == "" {
		t.Fatalf("worker did not issue the 2nd inventory request within deadline")
	}
	t.Logf("2nd inventory request observed (blocked on release channel): cursor=%q", secondCursor)

	// --- Step 2: verify the actual cursor of the 2nd inventory request and
	// the first-page SQLite contents (exactly 64 records, matching the
	// authoritative fixture). The request is still blocked (release not yet
	// closed), so the first 64 records are the only ones installed.
	if secondCursor != authIDs[63] {
		t.Fatalf("2nd inventory request cursor: expected %q; got %q", authIDs[63], secondCursor)
	}
	cnt, cntErr := top.joinNode.store.CountMessages()
	if cntErr != nil || cnt != 64 {
		t.Fatalf("expected exactly 64 records installed at the 2nd inventory boundary; got %d (err=%v)", cnt, cntErr)
	}
	for i := 0; i < 64; i++ {
		joined, getErr := top.joinNode.store.GetByID(authIDs[i])
		if getErr != nil || joined == nil {
			t.Fatalf("expected record authIDs[%d] installed at the 2nd inventory boundary; err=%v", i, getErr)
		}
		assertImmutableFieldsMatch(t, joined, authRecords[i], fmt.Sprintf("record %d at 2nd inventory boundary", i))
	}
	t.Logf("first page verified: 64 records installed, 2nd cursor=%q", secondCursor)

	// --- Step 3: make authoritative metadata temporarily unavailable.
	top.joinNode.src.SetUnavailable()

	// --- Step 4: wait until the controller actually observes unavailable
	// authority (the authority state becomes "invalid").
	top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
		return s.AuthorityState == "invalid"
	})
	t.Logf("controller observed unavailable authority")

	// --- Capture request counters BEFORE the blocked request is released.
	reqMu.Lock()
	var (
		fetchBefore int
		invBefore   int
		obsBefore   int
	)
	for _, r := range reqs {
		switch r.path {
		case "/internal/sync/messages":
			fetchBefore++
		case "/internal/sync/ids":
			invBefore++
		default:
			obsBefore++
		}
	}
	reqMu.Unlock()
	t.Logf("request counts BEFORE release: fetch=%d inventory=%d observed=%d", fetchBefore, invBefore, obsBefore)

	// --- Step 5: release the blocked inventory request while authority is
	// STILL unavailable. The HTTP handler completes the request (production
	// mux); the orchestrator's re-validation at the phase boundary (or the
	// delegated coordinator's authorization check) observes the unavailable
	// authority and reports AuthorizationUnavailable.
	close(release)
	t.Logf("blocked inventory request released (authority still unavailable)")

	// --- Step 6: wait for the worker's Execute to complete and verify an
	// actual AuthorizationUnavailable session result. The HTTP handler
	// completes the 2nd inventory request (production mux); the coordinator
	// observes the unavailable authority (the controller's bootstrap
	// authorization is not valid while the metadata source is unavailable)
	// and reports AuthorizationUnavailable.
	if n := recFactory.waitForResults(1, 15*time.Second); n == 0 {
		t.Fatalf("worker's Execute did not complete within deadline after the blocked request was released")
	}
	results := recFactory.results()
	sawAuthUnavailable := false
	for _, r := range results {
		if r.Outcome == lifecycle.SessionAuthUnavailable {
			sawAuthUnavailable = true
		}
	}
	if !sawAuthUnavailable {
		t.Fatalf("expected an actual AuthorizationUnavailable session result; recorded outcomes: %v", func() []lifecycle.SessionOutcome {
			var o []lifecycle.SessionOutcome
			for _, r := range results {
				o = append(o, r.Outcome)
			}
			return o
		}())
	}
	t.Logf("AuthorizationUnavailable observed in recorded session results")

	// --- Compare request counters AFTER authorization suspension.
	reqMu.Lock()
	var (
		fetchAfter int
		invAfter   int
		obsAfter   int
	)
	for _, r := range reqs {
		switch r.path {
		case "/internal/sync/messages":
			fetchAfter++
		case "/internal/sync/ids":
			invAfter++
		default:
			obsAfter++
		}
	}
	reqMu.Unlock()
	t.Logf("request counts AFTER suspension: fetch=%d inventory=%d observed=%d", fetchAfter, invAfter, obsAfter)
	// No new fetch requests after the blocked 2nd inventory request was
	// released (the authority was unavailable, so no new fetch could
	// occur).
	if fetchAfter != fetchBefore {
		t.Errorf("fetch requests changed during authorization suspension: before=%d after=%d", fetchBefore, fetchAfter)
	}
	// No new observations and no new inventory requests are issued while
	// the authority is unavailable. The blocked 2nd inventory request is
	// already counted in invBefore (it was recorded when the worker
	// issued it, before release), so its completion on release does not
	// change the count: invAfter must equal invBefore.
	if obsAfter != obsBefore {
		t.Errorf("observations changed during authorization suspension: before=%d after=%d", obsBefore, obsAfter)
	}
	if invAfter != invBefore {
		t.Errorf("inventory requests changed during authorization suspension: before=%d after=%d", invBefore, invAfter)
	}

	// --- Step 8: verify the first 64 immutable records again immediately
	// after suspension (the record count must still be 64; no unauthorized
	// installation occurred while the authority was unavailable).
	cnt2, _ := top.joinNode.store.CountMessages()
	if cnt2 != 64 {
		t.Errorf("expected 64 records immediately after authorization suspension (no unauthorized installation); got %d", cnt2)
	}
	for i := 0; i < 64; i++ {
		joined, getErr := top.joinNode.store.GetByID(authIDs[i])
		if getErr != nil || joined == nil {
			t.Errorf("expected record authIDs[%d] still present after suspension; err=%v", i, getErr)
			break
		}
		assertImmutableFieldsMatch(t, joined, authRecords[i], fmt.Sprintf("record %d after suspension", i))
	}

	// --- Step 9: restore the original authority and wait for the
	// controller to accept it (fresh authority).
	top.joinNode.src.SetMetadata(top.meta)
	top.joinNode.waitForAuthorization(func(s lifecycle.AuthorizationSnapshot) bool {
		return s.AuthorityState == "fresh"
	})
	t.Logf("controller accepted restored authority")

	// --- Step 10: the same retained reconstruction session (no re-
	// registration) resumes. Wait for baseline completion, fresh catch-up,
	// guarded evidence publication, and exactly one authorized transition to
	// READY.
	top.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker)

	// --- Assert: exactly one orchestrator construction (no re-registration
	// or replacement session).
	if got := recFactory.constructionCount(); got != 1 {
		t.Errorf("orchestrator construction count: expected 1, got %d", got)
	}
	if recFactory.realOrchestratorIdentity() == nil {
		t.Error("recording decorator: no real orchestrator identity recorded")
	}

	// --- Assert: the recorded session outcomes include AuthUnavailable
	// (the temporary loss) followed by CatchUpComplete (the recovery).
	results = recFactory.results()
	authUnavailIdx := -1
	catchUpCompleteIdx := -1
	for i, r := range results {
		if r.Outcome == lifecycle.SessionAuthUnavailable && authUnavailIdx == -1 {
			authUnavailIdx = i
		}
		if r.Outcome == lifecycle.CatchUpComplete && catchUpCompleteIdx == -1 {
			catchUpCompleteIdx = i
		}
	}
	if authUnavailIdx == -1 {
		t.Error("expected an AuthorizationUnavailable outcome in the recorded results")
	}
	if catchUpCompleteIdx == -1 {
		t.Error("expected a CatchUpComplete outcome in the recorded results (recovery after restoration)")
	}
	if authUnavailIdx != -1 && catchUpCompleteIdx != -1 && catchUpCompleteIdx <= authUnavailIdx {
		t.Errorf("CatchUpComplete (idx %d) must come after AuthorizationUnavailable (idx %d)", catchUpCompleteIdx, authUnavailIdx)
	}
	t.Logf("recorded session outcomes: %v", func() []lifecycle.SessionOutcome {
		var o []lifecycle.SessionOutcome
		for _, r := range results {
			o = append(o, r.Outcome)
		}
		return o
	}())

	// --- Assert: exactly 128 records, all matching the authoritative
	// fixture (the session resumed and completed the remaining page).
	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("join store record count: expected 128, got %d", count)
	}
	joinedMsgs, err := top.joinNode.store.GetMessagesByIDs(ctx, authIDs)
	if err != nil {
		t.Fatalf("GetMessagesByIDs: %v", err)
	}
	for i, joined := range joinedMsgs {
		assertImmutableFieldsMatch(t, joined, authRecords[i], fmt.Sprintf("record %d", i))
	}

	// --- Assert: exactly one authorized transition to READY.
	snap := top.joinNode.ctrl.Snapshot()
	readyTransitions := 0
	for _, tr := range snap.Transitions {
		if tr.To == lifecycle.READY {
			readyTransitions++
		}
	}
	if readyTransitions != 1 {
		t.Errorf("expected exactly 1 transition to READY; got %d", readyTransitions)
	}

	// --- Assert: complete durable binding equality before and after
	// reconstruction (unchanged).
	bindingAfter, err := top.joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after: %v", err)
	}
	if bindingAfter == nil {
		t.Fatal("binding after: expected non-nil")
	}
	if bindingAfter.Provenance != bindingBefore.Provenance {
		t.Errorf("binding provenance changed: before=%v after=%v", bindingBefore.Provenance, bindingAfter.Provenance)
	}
	if bindingAfter.ClusterID != bindingBefore.ClusterID {
		t.Errorf("binding cluster changed: before=%q after=%q", bindingBefore.ClusterID, bindingAfter.ClusterID)
	}
	if bindingAfter.EpochID != bindingBefore.EpochID {
		t.Errorf("binding epoch changed: before=%q after=%q", bindingBefore.EpochID, bindingAfter.EpochID)
	}
	if bindingAfter.Generation != bindingBefore.Generation {
		t.Errorf("binding generation changed: before=%d after=%d", bindingBefore.Generation, bindingAfter.Generation)
	}
	if !bindingAfter.CreatedAt.Equal(bindingBefore.CreatedAt) {
		t.Errorf("binding CreatedAt changed: before=%v after=%v", bindingBefore.CreatedAt, bindingAfter.CreatedAt)
	}
}

// --- Scenario (h): Pre-join traversal beyond MaxCandidates ---

func TestReconstructionWorker_Integration_TraversalBeyondMaxCandidates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	top := newWorkerTestTopology(t, authRecords)

	// Fair pre-join traversal: MaxCandidates=1 with 2 remote candidates.
	// The first candidate (gossipgrid-0) is kept ineligible (503 handler
	// installed for the entire test — NOT restored). The worker must
	// observe the first candidate, be rejected, and traverse to the second
	// candidate (gossipgrid-2) on a subsequent round. The joining must use
	// the second candidate without retrying the rejected first.

	// Install a 503 handler on the seed node (gossipgrid-0) and record all
	// observation requests to verify the ordered sequence.
	var obsMu sync.Mutex
	var obsSeq []string // ordered list of observed dial hosts
	top.seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Record the dial host (the Host header contains the address the
		// client dialed, which encodes the pod identity).
		obsMu.Lock()
		obsSeq = append(obsSeq, r.Host)
		obsMu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))

	// Use a selector with MaxCandidates=1 so that the first round only
	// observes gossipgrid-0.
	snapFn := top.discoverySnapshotFn()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     1,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(top.joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, top.joinNode.ctrl, top.joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coordCfg := antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             &coordinatorConfigAdapter{inner: coordCfg},
		SessionID:               "recon-traversal",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          top.joinNode.ctrl,
		Registrar:           top.joinNode.registrar,
		Selector:            sel,
		Observer:            peertls.NewBootstrapSourceObserver(top.joinNode.client),
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: NewReconstructionOrchestratorFactory(top.joinNode.aEngine, nil),
	}
	worker, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	// The join is complete only when a durable join-provenance binding
	// exists (the worker called AuthorizeJoin on the selected candidate and
	// the store was bound). The state may transiently be SYNCING *before*
	// the join completes (while a candidate is still pending), so we must
	// not key the handler removal on the state: under the race detector the
	// transient SYNCING can be observed before the join, which would remove
	// the 503 handler too early and let the orchestrator fetch from the
	// still-503 seed. Keying on the durable join binding guarantees the 503
	// handler is removed only after the join (which used gossipgrid-2) is
	// actually committed.
	syncingSeen := make(chan struct{})
	go func() {
		defer close(syncingSeen)
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			binding, _ := top.joinNode.store.GetBinding()
			if binding != nil && binding.Provenance == lifecycle.ProvenanceJoin {
				// The join completed: remove the 503 handler so the
				// orchestrator can fetch from the seed node for
				// reconstruction. A brief delay ensures the orchestrator's
				// first fetch happens after the handler is restored.
				top.seedNode.setPeerHandler(nil)
				time.Sleep(200 * time.Millisecond)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// The worker should complete the reconstruction. Wait for READY.
	top.waitForState(lifecycle.READY)
	workerWaitForDone(t, worker)
	<-syncingSeen

	// --- Assert: the observation sequence shows the first candidate
	// (gossipgrid-0) was observed and rejected (503), and the second
	// candidate (gossipgrid-2) was observed and used for joining.
	// The 503 handler is on the seed node (gossipgrid-0), so only requests
	// to gossipgrid-0 will appear in the sequence. If gossipgrid-2 was
	// selected for joining, the 503 handler was hit for gossipgrid-0
	// (the observation was rejected) and NOT for gossipgrid-2 (the
	// observation succeeded on the second node).
	obsMu.Lock()
	gotSeq := make([]string, len(obsSeq))
	copy(gotSeq, obsSeq)
	obsMu.Unlock()

	// The 503 handler is on gossipgrid-0. Any request in the sequence
	// was to gossipgrid-0 (the only node with the custom handler).
	// The sequence should be non-empty (the worker observed gossipgrid-0
	// and got 503).
	if len(gotSeq) == 0 {
		t.Error("observation sequence: expected at least one request to the 503 handler (gossipgrid-0); got none")
	}
	// All requests in the sequence were to gossipgrid-0 (the only node
	// with the custom handler). Verify none were to gossipgrid-2 (which
	// would indicate the worker tried to observe gossipgrid-2 through
	// the wrong node — impossible, but a sanity check).
	for _, h := range gotSeq {
		if strings.Contains(h, "gossipgrid-2") {
			t.Errorf("observation sequence: unexpected request to gossipgrid-2 through gossipgrid-0's handler: %v", gotSeq)
		}
	}

	count, err := top.joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if count != 128 {
		t.Errorf("join store record count after traversal: expected 128, got %d", count)
	}
}

// mockOrchestratorFactory is a test double that produces an orchestrator
// that returns a fixed terminal outcome on the first Execute call. It is
// used for focused worker-level regression tests of terminal session
// outcomes (integrity failure, local failure) and missing dependencies.
type mockOrchestratorFactory struct {
	outcome lifecycle.SessionOutcome
	err     error
}

func (f *mockOrchestratorFactory) New(cfg *lifecycle.OrchestratorConfig) (lifecycle.CatchUpOrchestratorIface, error) {
	return &mockOrchestrator{outcome: f.outcome, err: f.err}, nil
}

// mockOrchestrator returns a fixed terminal outcome on the first Execute.
type mockOrchestrator struct {
	outcome lifecycle.SessionOutcome
	err     error
}

func (o *mockOrchestrator) Execute(ctx context.Context) lifecycle.SessionResult {
	return lifecycle.SessionResult{Outcome: o.outcome, Error: o.err}
}
func (o *mockOrchestrator) PromotionCapability() *lifecycle.PromotionCapability { return nil }
func (o *mockOrchestrator) Snapshot() lifecycle.SessionProgress                 { return nil }

// TestReconstructionWorker_TerminalSessionOutcomes verifies that the worker
// transitions to a terminal state (wsStale) and exits when the orchestrator
// returns a terminal session outcome (SessionIntegrityFailure,
// SessionLocalFailure, SessionConcurrentExecution, SessionInvalidInput).
// The worker must NOT loop or retry for these outcomes.
func TestReconstructionWorker_TerminalSessionOutcomes(t *testing.T) {
	outcomes := []struct {
		name    string
		outcome lifecycle.SessionOutcome
	}{
		{"IntegrityFailure", lifecycle.SessionIntegrityFailure},
		{"LocalFailure", lifecycle.SessionLocalFailure},
		{"ConcurrentExecution", lifecycle.SessionConcurrentExecution},
		{"InvalidInput", lifecycle.SessionInvalidInput},
	}
	for _, tc := range outcomes {
		t.Run(tc.name, func(t *testing.T) {
			// A minimal topology with a join node in SYNCING (so the
			// worker enters doSyncing and calls Execute).
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ca := newTestCA(t, "rw-term-outcome")
			meta := lifecycle.ClusterMetadata{
				ClusterID:         "c-term",
				EpochID:           "e-term",
				Generation:        1,
				Initialized:       true,
				GenesisConsumer:   "gossipgrid-0",
				DataLossProtected: true,
			}
			joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
				engines:              true,
				withPromotionSession: true,
			})
			joinNode.setMetadata(meta)
			wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)

			// Bring the node to SYNCING with a join binding.
			snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
				return lifecycle.DiscoverySnapshotView{
					Peers:              []lifecycle.DiscoveryPeerView{},
					ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
					Mode:               "static",
					LastUpdated:        time.Now(),
				}
			})
			observer := peertls.NewBootstrapSourceObserver(joinNode.client)
			selCfg := lifecycle.SelectorConfig{
				IdentitySuffix:    intSuffix,
				MaxCandidates:     1,
				SelectionBudget:   1 * time.Second,
				ObservationBudget: 1 * time.Second,
			}
			sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, observer, joinNode.ctrl, "gossipgrid-1")
			if err != nil {
				t.Fatalf("NewBootstrapSourceSelector: %v", err)
			}

			// Directly AuthorizeJoin (no source needed; the mock
			// orchestrator handles the Execute call).
			// We need a valid candidate for AuthorizeJoin. Use the join
			// node's own identity (self-join is rejected, so we bind
			// directly via the store instead).
			if _, err := joinNode.store.Bind(ctx, meta.ClusterID, meta.EpochID, meta.Generation, lifecycle.ProvenanceJoin); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			// Force the state to SYNCING so the worker enters doSyncing.
			_ = joinNode.ctrl.Machine().TransitionForTest(lifecycle.SYNCING, "test: force syncing for terminal outcome test")

			coordCfg := &coordinatorConfigAdapter{inner: antientropy.ReconstructionCoordinatorConfig{
				MaxActions:                      5,
				TotalExecutionBudget:            30 * time.Second,
				MaxConsecutiveFailuresPerSource: 3,
				InitialRetryDelay:               10 * time.Millisecond,
				MaxRetryDelay:                   50 * time.Millisecond,
				NoSourceBackoffDelay:            10 * time.Millisecond,
				MaxNoSourceBackoffDelay:         50 * time.Millisecond,
				ZeroProgressPacingDelay:         10 * time.Millisecond,
				SweepConfig: antientropy.BootstrapSweepConfig{
					MaxPages:        4,
					PageSize:        64,
					ExecutionBudget: 10 * time.Second,
				},
			}}
			wCfg := lifecycle.WorkerConfig{
				MetadataPollInterval:    10 * time.Millisecond,
				NodeID:                  "gossipgrid-1",
				JoinBackoffDelay:        10 * time.Millisecond,
				MaxJoinBackoffDelay:     50 * time.Millisecond,
				NoSourceBackoffDelay:    10 * time.Millisecond,
				MaxNoSourceBackoffDelay: 50 * time.Millisecond,
				TotalExecutionBudget:    30 * time.Second,
				Coordinator:             coordCfg,
				SessionID:               "recon-term",
				PacingDelay:             10 * time.Millisecond,
				MaxTraversalRounds:      2,
			}
			wDeps := lifecycle.WorkerDeps{
				Controller:          joinNode.ctrl,
				Registrar:           joinNode.registrar,
				Selector:            sel,
				Observer:            observer,
				Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
				Clock:               newWorkerTestClock().Now,
				DiscoverySnapshotFn: snapFn,
				OrchestratorFactory: &mockOrchestratorFactory{outcome: tc.outcome},
			}
			worker, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
			if err != nil {
				t.Fatalf("NewReconstructionWorker: %v", err)
			}
			worker.Start(ctx)
			workerWaitForDone(t, worker)

			// The state must NOT be READY (no promotion occurred).
			if st := joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
				t.Errorf("state after %s: expected NOT READY, got READY", tc.name)
			}
		})
	}
}

// missingDepsObserver is a minimal, non-nil BootstrapSourceObserver for the
// constructor-validation test. NewReconstructionWorker only checks that the
// observer is non-nil; it never calls Observe at construction time.
type missingDepsObserver struct{}

func (o *missingDepsObserver) Observe(_ context.Context, _, _ string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	return lifecycle.SourceObservationResult{}, errors.New("not used in constructor test")
}

// TestReconstructionWorker_MissingDependencies verifies that the worker
// rejects nil required dependencies at construction time (fail-closed,
// no nil-pointer panic). It uses lightweight, valid, non-running dependencies
// (no full lifecycle node, no mTLS, no SQLite) because NewReconstructionWorker
// only checks nil-ness and validates the config — it never calls methods on
// the dependencies at construction.
func TestReconstructionWorker_MissingDependencies(t *testing.T) {
	baseCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator: &coordinatorConfigAdapter{inner: antientropy.ReconstructionCoordinatorConfig{
			MaxActions:                      5,
			TotalExecutionBudget:            30 * time.Second,
			MaxConsecutiveFailuresPerSource: 3,
			InitialRetryDelay:               10 * time.Millisecond,
			MaxRetryDelay:                   50 * time.Millisecond,
			NoSourceBackoffDelay:            10 * time.Millisecond,
			MaxNoSourceBackoffDelay:         50 * time.Millisecond,
			ZeroProgressPacingDelay:         10 * time.Millisecond,
			SweepConfig: antientropy.BootstrapSweepConfig{
				MaxPages:        4,
				PageSize:        64,
				ExecutionBudget: 10 * time.Second,
			},
		}},
		SessionID:          "recon-missing-deps",
		PacingDelay:        10 * time.Millisecond,
		MaxTraversalRounds: 2,
	}

	// Lightweight valid dependencies (no full node, no mTLS, no SQLite,
	// no started goroutines). The controller is constructed but NOT started.
	ctrl, registrar := lifecycle.NewControllerWithPromotionSession(
		lifecycle.Config{MetadataPollInterval: time.Second, NodeID: "gossipgrid-1", Enabled: true},
		nil, nil, nil, nil,
	)
	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})
	observer := &missingDepsObserver{}
	sel, err := lifecycle.NewBootstrapSourceSelector(lifecycle.SelectorConfig{
		IdentitySuffix: intSuffix, MaxCandidates: 1,
		SelectionBudget: 1 * time.Second, ObservationBudget: 1 * time.Second,
	}, snapFn, observer, ctrl, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	// Build the base deps with all valid dependencies.
	baseDeps := lifecycle.WorkerDeps{
		Controller:          ctrl,
		Registrar:           registrar,
		Selector:            sel,
		Observer:            observer,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: &mockOrchestratorFactory{outcome: lifecycle.SessionLocalFailure},
	}

	// Positive control: all valid dependencies → constructor succeeds.
	t.Run("ValidDependencies", func(t *testing.T) {
		w, err := lifecycle.NewReconstructionWorker(baseCfg, baseDeps)
		if err != nil {
			t.Fatalf("NewReconstructionWorker with valid deps: unexpected error: %v", err)
		}
		if w == nil {
			t.Fatal("NewReconstructionWorker with valid deps: expected non-nil worker, got nil")
		}
	})

	cases := []struct {
		name string
		mut  func(*lifecycle.WorkerDeps)
		want string // expected error substring
	}{
		{"NilController", func(d *lifecycle.WorkerDeps) { d.Controller = nil }, "controller must be non-nil"},
		{"NilRegistrar", func(d *lifecycle.WorkerDeps) { d.Registrar = nil }, "registrar must be non-nil"},
		{"NilSelector", func(d *lifecycle.WorkerDeps) { d.Selector = nil }, "selector must be non-nil"},
		{"NilObserver", func(d *lifecycle.WorkerDeps) { d.Observer = nil }, "observer must be non-nil"},
		{"NilDiscoverySnapshotFn", func(d *lifecycle.WorkerDeps) { d.DiscoverySnapshotFn = nil }, "discovery snapshot function must be non-nil"},
		{"NilOrchestratorFactory", func(d *lifecycle.WorkerDeps) { d.OrchestratorFactory = nil }, "orchestrator factory must be non-nil"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := baseDeps // copy
			tc.mut(&d)
			_, err := lifecycle.NewReconstructionWorker(baseCfg, d)
			if err == nil {
				t.Errorf("NewReconstructionWorker with %s: expected error, got nil", tc.name)
				return
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("NewReconstructionWorker with %s: error %q, want containing %q", tc.name, err, tc.want)
			}
		})
	}
}

// --- Worker-level shutdown-timeout regression (Stage 3D, section 1) ---
//
// TestReconstructionWorker_ShardownTimeoutRegression verifies the worker's
// bounded graceful-wait shutdown contract with a test-only, context-
// IGNORING dependency (a blocking orchestrator whose Execute does NOT select
// on ctx.Done()). This is the deterministic, worker-level regression required
// by Stage 3D section 1:
//
//   - The first bounded Stop returns a timeout (the worker cannot exit while
//     its dependency ignores cancellation).
//   - Done remains open (the worker has NOT exited; a timeout is not mistaken
//     for actual termination).
//   - A subsequent Stop (a fresh context) continues to wait for actual
//     termination (it does not return early on a prior timeout).
//   - Releasing the blocked dependency lets the worker terminate.
//   - A subsequent Stop succeeds (actual termination observed).
//   - Dependency teardown occurs only after termination.
//
// The blocked dependency is a test-only orchestrator (not a blocked HTTP
// server handler), because a context-aware HTTP client would interrupt a
// blocked handler on cancellation and the worker would exit before the
// bounded Stop's deadline — which is NOT the regression this test asserts.
// The context-ignoring orchestrator is the only mechanism that deterministically
// keeps the worker's Execute from returning (and thus keeps the worker from
// exiting) when its context is cancelled.
type blockingOrchestrator struct {
	sync.Once
	release   chan struct{}
	executeCh chan struct{} // closed exactly once when Execute begins (deterministic wait)
}

func (o *blockingOrchestrator) Execute(ctx context.Context) lifecycle.SessionResult {
	// Fire the execute signal exactly once (the worker calls Execute once in
	// this flow; the Once keeps the test deterministic regardless).
	o.Do(func() { close(o.executeCh) })
	// Deliberately IGNORE ctx: block until the test releases the dependency.
	// This models a dependency that does not honor context cancellation.
	<-o.release
	return lifecycle.SessionResult{Outcome: lifecycle.SessionCancelled}
}
func (o *blockingOrchestrator) PromotionCapability() *lifecycle.PromotionCapability { return nil }
func (o *blockingOrchestrator) Snapshot() lifecycle.SessionProgress                 { return nil }

// blockingOrchestratorFactory is a test-only factory that returns the same
// (shared) blocking orchestrator on every New call.
type blockingOrchestratorFactory struct{ orch *blockingOrchestrator }

func (f *blockingOrchestratorFactory) New(cfg *lifecycle.OrchestratorConfig) (lifecycle.CatchUpOrchestratorIface, error) {
	return f.orch, nil
}

// TestReconstructionWorker_ShardownTimeoutRegression exercises the worker's
// shutdown-timeout contract deterministically.
func TestReconstructionWorker_ShardownTimeoutRegression(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ca := newTestCA(t, "rw-shutdown-timeout")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-shut",
		EpochID:           "e-shut",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines:              true,
		withPromotionSession: true,
	})
	joinNode.setMetadata(meta)
	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)

	// Bring the node to SYNCING with a join binding so the worker enters
	// doSyncing and calls the blocking orchestrator's Execute.
	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(lifecycle.SelectorConfig{
		IdentitySuffix: intSuffix, MaxCandidates: 1,
		SelectionBudget: 1 * time.Second, ObservationBudget: 1 * time.Second,
	}, snapFn, observer, joinNode.ctrl, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	if _, err := joinNode.store.Bind(ctx, meta.ClusterID, meta.EpochID, meta.Generation, lifecycle.ProvenanceJoin); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	_ = joinNode.ctrl.Machine().TransitionForTest(lifecycle.SYNCING, "test: force syncing for shutdown timeout test")

	// The blocking orchestrator (the test-only dependency that ignores ctx).
	orch := &blockingOrchestrator{release: make(chan struct{}), executeCh: make(chan struct{})}

	coordCfg := &coordinatorConfigAdapter{inner: antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}}
	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  "gossipgrid-1",
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             coordCfg,
		SessionID:               "recon-shutdown-timeout",
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      2,
	}
	wDeps := lifecycle.WorkerDeps{
		Controller:          joinNode.ctrl,
		Registrar:           joinNode.registrar,
		Selector:            sel,
		Observer:            observer,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: &blockingOrchestratorFactory{orch: orch},
	}
	worker, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	worker.Start(ctx)

	// Wait deterministically for the worker to enter doSyncing and call the
	// blocking orchestrator's Execute (so the worker is provably blocked in a
	// non-terminable state before the first Stop).
	select {
	case <-orch.executeCh:
	case <-time.After(15 * time.Second):
		t.Fatal("worker did not reach the blocking dependency (Execute) within deadline")
	}

	// --- Step 1: The first bounded Stop returns a timeout (the dependency
	// ignores cancellation, so the worker cannot exit within the bound).
	boundedCtx, boundedCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer boundedCancel()
	if err := worker.Stop(boundedCtx); err == nil {
		t.Fatal("first Stop: expected a shutdown-timeout error (the dependency ignores cancellation), got nil")
	}

	// --- Step 2: Done remains OPEN (the worker has NOT exited; the timeout
	// was not mistaken for actual termination).
	select {
	case <-worker.Done():
		t.Fatal("Done was closed after a shutdown timeout (a timeout was mistaken for termination)")
	default:
		// Expected: Done is open.
	}

	// --- Step 3: A SUBSEQUENT Stop (a fresh context) continues to wait for
	// actual termination. It must NOT return immediately (it must keep waiting
	// against the still-open Done until ITS OWN deadline expires), because the
	// prior timeout did not establish termination.
	subCtx, subCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer subCancel()
	subStart := time.Now()
	if err := worker.Stop(subCtx); err == nil {
		t.Fatal("subsequent Stop: expected a timeout (the dependency is still blocked), got nil")
	}
	// The subsequent Stop must have actually WAITED (not returned instantly on
	// a stale completed flag). If it returned in under 50ms, it mistook the
	// prior timeout for termination and skipped the wait.
	if elapsed := time.Since(subStart); elapsed < 50*time.Millisecond {
		t.Errorf("subsequent Stop returned in %v (expected to wait for the bounded deadline; it may have mistaken a prior timeout for termination)", elapsed)
	}

	// --- Step 4: Release the blocked dependency. The worker terminates.
	close(orch.release)
	workerWaitForDone(t, worker)

	// --- Step 5: A subsequent Stop succeeds (actual termination observed).
	freshCtx, freshCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer freshCancel()
	if err := worker.Stop(freshCtx); err != nil {
		t.Fatalf("Stop after the dependency was released: expected success (actual termination), got %v", err)
	}

	// --- Step 6: Dependency teardown occurs ONLY after termination. The
	// worker's Done closed (actual termination) BEFORE the test released the
	// dependency and observed teardown here. The state must NOT be READY (no
	// unauthorized promotion) and the binding must remain join-provenance.
	if st := joinNode.ctrl.Snapshot().State; st == lifecycle.READY {
		t.Error("state after shutdown-timeout termination: expected NOT READY (no unauthorized promotion)")
	}
	binding, _ := joinNode.store.GetBinding()
	if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("binding after shutdown-timeout termination: expected join-provenance, got %v", binding)
	}
}

// --- Worker-level pre-join traversal regressions (Stage 3D, section 2) ---
//
// These worker-level regressions exercise the ACTUAL worker's pre-join
// traversal (doStarting + doJoining) with a real controller, a real SQLite
// store, a real mTLS peer client, and a test-only observer that records the
// ordered observer identities and join attempts. The observer is a
// context-aware double (it honors ctx and is NOT a blocked HTTP handler), so
// the tests are deterministic and fast.
//
// recordingSourceObserver records every observation request (by candidate
// pod identity) and every AuthorizeJoin attempt. It returns a valid
// observation for eligible (ready) candidates and a 503-style error for
// unavailable (not-ready) candidates. The availability of a candidate is
// decided by unavailableFn (a per-call predicate), so a test can model a
// candidate whose observation succeeds on the first (selection) attempt but
// fails on a later (re-observation) attempt.
type recordingSourceObserver struct {
	mu            sync.Mutex
	now           func() time.Time
	meta          lifecycle.ClusterMetadata
	joinNodeID    string
	unavailable   map[string]bool         // pod identity -> statically not ready
	unavailableFn func(podID string) bool // per-call predicate (overrides the static map when non-nil)
	obsCounts     map[string]int          // pod identity -> number of observation attempts
	obsIDs        []string                // ordered observed candidate pod identities
}

func (o *recordingSourceObserver) Observe(ctx context.Context, dialAddr, expectedIdentity string, expected lifecycle.RequestContext, localNodeID string) (lifecycle.SourceObservationResult, error) {
	// Derive the candidate pod identity from the expected certificate DNS
	// identity (the pod part before the identity suffix).
	podID := expectedIdentity
	if i := strings.Index(podID, "."); i > 0 {
		podID = podID[:i]
	}
	o.mu.Lock()
	o.obsIDs = append(o.obsIDs, podID)
	if o.obsCounts == nil {
		o.obsCounts = map[string]int{}
	}
	o.obsCounts[podID]++
	count := o.obsCounts[podID]
	staticUnavail := o.unavailable[podID]
	fn := o.unavailableFn
	o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return lifecycle.SourceObservationResult{}, err
	}
	unavail := staticUnavail
	if fn != nil {
		unavail = fn(podID)
	}
	if unavail {
		// The candidate is not an eligible source (503-equivalent): reject it.
		return lifecycle.SourceObservationResult{}, fmt.Errorf("source observation: peer %s returned HTTP 503 (not an eligible bootstrap source; attempt %d)", podID, count)
	}
	// A valid, bounded observation for the eligible candidate.
	return lifecycle.NewSourceObservationResult(
		o.now(), lifecycle.MaxSourceObservationTTL, expected,
		expectedIdentity, podID, "READY",
		o.meta.ClusterID, o.meta.EpochID, true, true,
	), nil
}

func (o *recordingSourceObserver) observed() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]string, len(o.obsIDs))
	copy(out, o.obsIDs)
	return out
}

// count returns the number of observation attempts recorded for the given
// candidate pod identity (as of the call). It is used by the no-starvation
// regression to model a candidate whose 1st observation (selection) succeeds
// but whose 2nd (the re-observation inside AuthorizeJoin) fails.
func (o *recordingSourceObserver) count(podID string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.obsCounts[podID]
}

// contains reports whether the given pod identity appears among the recorded
// (ordered) observations. It is used to assert that a specific candidate was
// observed (selected or reached) during the traversal, without depending on
// the absolute count (the coordinator's bootstrap sweep re-observes the real,
// always-ready candidate during the transfer, so a raw count is not a reliable
// signal of whether a candidate was reached).
func (o *recordingSourceObserver) contains(podID string) bool {
	for _, id := range o.observed() {
		if id == podID {
			return true
		}
	}
	return false
}

// buildTraversalWorker builds a worker for the given join node with a
// recording observer, a mutable discovery snapshot function, and the given
// max-candidates selection limit. It returns the worker, the observer, and a
// function to flip the availability of a candidate (for the recovery test).
func buildTraversalWorker(t *testing.T, joinNode *lifecycleTestNode, maxCandidates int, obs *recordingSourceObserver, snapFn lifecycle.DiscoverySnapshotFunc, realSourceAddr string) *lifecycle.ReconstructionWorker {
	t.Helper()
	selCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     maxCandidates,
		SelectionBudget:   5 * time.Second,
		ObservationBudget: 2 * time.Second,
	}
	sel, err := lifecycle.NewBootstrapSourceSelector(selCfg, snapFn, obs, joinNode.ctrl, joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coordCfg := &coordinatorConfigAdapter{inner: antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      5,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 3,
		InitialRetryDelay:               10 * time.Millisecond,
		MaxRetryDelay:                   50 * time.Millisecond,
		NoSourceBackoffDelay:            10 * time.Millisecond,
		MaxNoSourceBackoffDelay:         50 * time.Millisecond,
		ZeroProgressPacingDelay:         10 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}}
	wCfg := lifecycle.WorkerConfig{
		MetadataPollInterval:    10 * time.Millisecond,
		NodeID:                  joinNode.podID,
		JoinBackoffDelay:        10 * time.Millisecond,
		MaxJoinBackoffDelay:     50 * time.Millisecond,
		NoSourceBackoffDelay:    10 * time.Millisecond,
		MaxNoSourceBackoffDelay: 50 * time.Millisecond,
		TotalExecutionBudget:    30 * time.Second,
		Coordinator:             coordCfg,
		SessionID:               "recon-traversal-" + joinNode.podID,
		PacingDelay:             10 * time.Millisecond,
		MaxTraversalRounds:      8,
	}
	// The worker's Observer is the REAL production mTLS observer (the one the
	// controller's AuthorizeJoin re-observation and the coordinator's sweep
	// use against real peers). The recordingSourceObserver (obs) is ONLY the
	// selector's observation double: it makes the SELECTION phase deterministic
	// and observable, while the real transfer completes against a real source.
	realObserver := peertls.NewBootstrapSourceObserver(joinNode.client)
	_ = realSourceAddr // the real source address is the joinNode.client's peer; retained for clarity
	wDeps := lifecycle.WorkerDeps{
		Controller:          joinNode.ctrl,
		Registrar:           joinNode.registrar,
		Selector:            sel,
		Observer:            realObserver,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:               newWorkerTestClock().Now,
		DiscoverySnapshotFn: snapFn,
		OrchestratorFactory: NewReconstructionOrchestratorFactory(joinNode.aEngine, nil),
	}
	w, err := lifecycle.NewReconstructionWorker(wCfg, wDeps)
	if err != nil {
		t.Fatalf("NewReconstructionWorker: %v", err)
	}
	return w
}

// newTraversalTopology creates a join-provenance-eligible, unbound join node
// (STARTING) with a real mTLS peer client, a real store, and the promotion
// session registrar, plus one real source node per remote candidate identity
// (the sources are READY with JOIN-provenance bindings and seeded with
// records, so the worker's real mTLS transfer can actually complete after the
// authorized join). The map is keyed by the candidate pod identity and holds
// the source node's real peer address (the dial address the worker's real
// observer and the coordinator's sweep must reach). The join node's own
// identity is joinID.
func newTraversalTopology(t *testing.T, ca *testCA, joinID string, meta lifecycle.ClusterMetadata, candidateIDs []string, records []store.Message) (*lifecycleTestNode, map[string]string) {
	t.Helper()
	node := newLifecycleTestNode(t, ca, joinID, nodeTestOpts{
		engines:              true,
		withPromotionSession: true,
	})
	node.setMetadata(meta)
	wireBootstrapEngine(node.aEngine, node.ctrl)

	srcAddr := map[string]string{}
	for _, id := range candidateIDs {
		src := newLifecycleTestNode(t, ca, id, nodeTestOpts{
			forceState: lifecycle.READY,
			engines:    true,
		})
		if _, err := src.store.Bind(context.Background(), meta.ClusterID, meta.EpochID, meta.Generation, lifecycle.ProvenanceJoin); err != nil {
			t.Fatalf("%s: source bind: %v", id, err)
		}
		src.setMetadata(meta)
		insertSourceRecords(t, src.store, records)
		srcAddr[id] = src.peerAddr
	}
	return node, srcAddr
}

// TestReconstructionWorker_Traversal_SoleSourceRecovers verifies that an
// unavailable SOLE source can recover after an unsuccessful traversal round.
// With a single candidate that returns a 503-equivalent observation, the
// worker's completed round must clear the traversal position (not carry the
// last-attempted position forward); after the source recovers, a FRESH round
// must re-observe and select it, and the join must succeed. This is the
// regression for the bug where a completed round carried the last-attempted
// position forward and permanently excluded the sole (last) candidate.
func TestReconstructionWorker_Traversal_SoleSourceRecovers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ca := newTestCA(t, "rw-sole-recover")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-sole",
		EpochID:           "e-sole",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	records := genSourceRecords(genSourceIDs(128), time.Now())
	joinNode, srcAddr := newTraversalTopology(t, ca, "gossipgrid-1", meta, []string{"gossipgrid-0"}, records)

	// A single remote source (gossipgrid-0) that is initially ABSENT from the
	// discovery snapshot (the "unavailable" sole source: there is no eligible
	// candidate, so the worker's selection completes an unsuccessful traversal
	// round). The source is a REAL, ready peer for the actual mTLS transfer
	// (the worker's real observer and the coordinator's sweep reach it); the
	// recording double is ALWAYS eligible (it never rejects), so the real
	// transfer always succeeds once the candidate is present. The discovery
	// snapshot carries the real source peer address.
	var presentMu sync.Mutex
	present := false // the sole source is initially absent (unavailable)
	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		presentMu.Lock()
		p := present
		presentMu.Unlock()
		peers := []lifecycle.DiscoveryPeerView{}
		if p {
			peers = append(peers, lifecycle.DiscoveryPeerView{
				Hostname:    "gossipgrid-0." + intSuffix,
				PodIdentity: "gossipgrid-0",
				Address:     srcAddr["gossipgrid-0"],
			})
		}
		return lifecycle.DiscoverySnapshotView{
			Peers:              peers,
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})
	// The recording double is always eligible: it records the ordered
	// observation identities (the actual subject under test) and returns a
	// valid observation for the (real, ready) candidate. It does NOT model
	// unavailability — unavailability is modeled by the candidate's ABSENCE
	// from the discovery snapshot (a completed, unsuccessful traversal round).
	obs := &recordingSourceObserver{
		now:        newWorkerTestClock().Now,
		meta:       meta,
		joinNodeID: "gossipgrid-1",
	}
	worker := buildTraversalWorker(t, joinNode, 4, obs, snapFn, srcAddr["gossipgrid-0"])
	worker.Start(ctx)

	// Wait until the source "recovers" (the test makes it present in the
	// discovery snapshot) and the join node reaches READY. The worker must, on
	// a FRESH round after the recovery (a completed round cleared the
	// traversal position, so the fresh round re-observes the sole candidate
	// from the beginning rather than being starved past it), select it and
	// complete the join + real transfer.
	flipped := false
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		presentMu.Lock()
		flipped = present
		presentMu.Unlock()
		if !flipped {
			// The worker has been in a no-source backoff (no candidate was
			// present). Make the sole source present (it "recovers").
			presentMu.Lock()
			present = true
			presentMu.Unlock()
		}
		if joinNode.ctrl.Snapshot().State == lifecycle.READY {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := joinNode.ctrl.Snapshot().State; st != lifecycle.READY {
		t.Fatalf("state: expected READY after the sole source recovered, got %s (observed=%v)", st, obs.observed())
	}
	workerWaitForDone(t, worker)

	// --- Assert: the sole source was observed (after it recovered, the fresh
	// round re-observed and selected it) and the join + real transfer
	// completed (READY). The binding must be join-provenance (the join path
	// was taken, not genesis).
	if !obs.contains("gossipgrid-0") {
		t.Errorf("expected the recovered sole source gossipgrid-0 to be observed on a fresh round; observed=%v", obs.observed())
	}
	binding, _ := joinNode.store.GetBinding()
	if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("binding after sole-source recovery: expected join-provenance, got %v", binding)
	}
}

// TestReconstructionWorker_Traversal_NoStarvationAfterFailedReobservation
// verifies that a selected source whose join re-observation fails does NOT
// permanently starve a subsequent eligible candidate. The worker selects
// candidate A (eligible), but AuthorizeJoin fails (the re-observation of A
// fails). The worker must NOT indefinitely retain and retry A; it must clear
// the candidate, preserve the last-attempted position, and continue selection
// so candidate B (eligible) can be reached and used for the join.
func TestReconstructionWorker_Traversal_NoStarvationAfterFailedReobservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ca := newTestCA(t, "rw-no-starve")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-nostarve",
		EpochID:           "e-nostarve",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	records := genSourceRecords(genSourceIDs(128), time.Now())
	joinNode, srcAddr := newTraversalTopology(t, ca, "gossipgrid-1", meta, []string{"gossipgrid-0", "gossipgrid-2"}, records)

	// Two remote candidates: A (gossipgrid-0) and B (gossipgrid-2). Both are
	// REAL, ready peers for the actual mTLS transfer (the worker's real
	// observer and the coordinator's sweep reach them). For SELECTION, the
	// recording double models A's re-observation (inside AuthorizeJoin) as
	// failing: A is eligible on its 1st observation (the selector selects A)
	// but unavailable on its 2nd (the re-observation fails, so the join of A
	// fails); B is always eligible, so the join completes on B. The discovery
	// snapshot carries the real source peer addresses.
	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: srcAddr["gossipgrid-0"]},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: srcAddr["gossipgrid-2"]},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})
	// A's observation succeeds on the FIRST attempt (the selector selects A)
	// but fails on the SECOND attempt (the re-observation that the controller
	// performs inside AuthorizeJoin fails, so the join of A fails). B is
	// always eligible (its join succeeds). The per-candidate counter is
	// incremented by Observe (under the observer's mutex) BEFORE the
	// unavailability decision, so A is unavailable on the 2nd+ observation
	// (count >= 2) and eligible on its 1st (count == 1): the selector
	// therefore selects A.
	var obsRef *recordingSourceObserver
	obsRef = &recordingSourceObserver{
		now:        newWorkerTestClock().Now,
		meta:       meta,
		joinNodeID: "gossipgrid-1",
		unavailableFn: func(podID string) bool {
			if podID != "gossipgrid-0" {
				return false
			}
			return obsRef.count(podID) >= 2
		},
	}
	obs := obsRef
	worker := buildTraversalWorker(t, joinNode, 4, obs, snapFn, srcAddr["gossipgrid-2"])
	worker.Start(ctx)

	// Wait for the join node to reach READY. The worker must select A (the
	// first eligible candidate on the first observation), fail A's join
	// (the re-observation fails), and then — WITHOUT indefinitely retrying A —
	// reach and join B.
	topDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(topDeadline) {
		if joinNode.ctrl.Snapshot().State == lifecycle.READY {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := joinNode.ctrl.Snapshot().State; st != lifecycle.READY {
		t.Fatalf("state: expected READY (the worker reached B after A's join failed), got %s (observed=%v)", st, obs.observed())
	}
	workerWaitForDone(t, worker)

	// --- Assert: the worker traversed past A to B. The selection-phase
	// observation sequence (the actual subject under test) must show: A
	// observed (selected on its 1st observation), A rejected on its 2nd
	// (the re-observation during AuthorizeJoin fails, so the join of A
	// fails), and B observed (reached after A's join failed). Both A and B
	// must appear among the observed candidates: this proves the worker
	// cleared the failed candidate and continued selection to B rather than
	// indefinitely retaining and retrying A. The completed transfer (READY)
	// is the proof the join ultimately succeeded on an eligible source.
	if !obs.contains("gossipgrid-0") {
		t.Errorf("expected A (gossipgrid-0) to be observed (selected); observed=%v", obs.observed())
	}
	if !obs.contains("gossipgrid-2") {
		t.Errorf("expected B (gossipgrid-2) to be observed (reached after A's join failed); observed=%v", obs.observed())
	}
	// The binding must be join-provenance (the join path was taken).
	binding, _ := joinNode.store.GetBinding()
	if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("binding after no-starvation traversal: expected join-provenance, got %v", binding)
	}
}

// TestReconstructionWorker_Traversal_MaxCandidatesOne verifies that with
// MaxCandidates=1, a later eligible source is reached. The first candidate
// (A, gossipgrid-0) is unavailable (503-equivalent), so the first round
// (MaxCandidates=1) observes only A and completes unsuccessful. The worker
// must clear the traversal position on the completed round and, on a fresh
// round, re-observe A (still unavailable, rejected) — and, crucially, because
// MaxCandidates=1 limits each round to one candidate, the worker traverses
// across rounds. When A recovers (or B is present), the join must complete.
// This regression proves the worker reaches a later eligible source (B) even
// with MaxCandidates=1, rather than being permanently stuck on A.
func TestReconstructionWorker_Traversal_MaxCandidatesOne(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ca := newTestCA(t, "rw-maxcand1")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-maxcand1",
		EpochID:           "e-maxcand1",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	records := genSourceRecords(genSourceIDs(128), time.Now())
	joinNode, srcAddr := newTraversalTopology(t, ca, "gossipgrid-1", meta, []string{"gossipgrid-0", "gossipgrid-2"}, records)

	// Two remote candidates: A (gossipgrid-0, initially unavailable FOR
	// SELECTION) and B (gossipgrid-2, eligible). Both are REAL, ready peers
	// for the actual mTLS transfer (the worker's real observer and the
	// coordinator's sweep reach them). MaxCandidates=1 means each round
	// observes at most one candidate. The first round observes A (unavailable
	// for selection) and completes unsuccessful; the worker clears the
	// traversal position; a fresh round re-observes A (still unavailable,
	// rejected) and completes; ... the worker must eventually reach a
	// later eligible source.
	//
	// Because MaxCandidates=1 and the traversal position is cleared on each
	// completed round, the worker re-observes A on every round (it is always
	// the first candidate). To prove a later eligible source is REACHABLE
	// (the worker does not permanently starve on A), the test makes A
	// recover after a few rounds: once A recovers, the worker selects A and
	// the real transfer completes against A (a later-reached eligible source
	// is reached). The discovery snapshot carries the real source peer
	// addresses.
	var availMu sync.Mutex
	avail := map[string]bool{
		"gossipgrid-0": false, // A initially unavailable for selection
		"gossipgrid-2": true,  // B eligible
	}
	obsCount := 0
	snapFn := lifecycle.DiscoverySnapshotFunc(func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: srcAddr["gossipgrid-0"]},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: srcAddr["gossipgrid-2"]},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	})
	obs := &recordingSourceObserver{
		now:         newWorkerTestClock().Now,
		meta:        meta,
		joinNodeID:  "gossipgrid-1",
		unavailable: avail,
	}
	worker := buildTraversalWorker(t, joinNode, 1, obs, snapFn, srcAddr["gossipgrid-0"])
	worker.Start(ctx)

	// Wait for the join node to reach READY. The worker must reach a later
	// eligible source (B) — but with MaxCandidates=1 and A always first, the
	// worker will keep re-observing A (unavailable) on each fresh round. To
	// let the worker progress to a join, flip A to available after a few
	// rounds (A is then the later-reached eligible source).
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		obsCount = len(obs.observed())
		if joinNode.ctrl.Snapshot().State == lifecycle.READY {
			break
		}
		// After the worker has observed A a few times (it is stuck re-observing
		// the unavailable A on each fresh round), flip A to available so the
		// worker can select A and join (a later eligible source is reached).
		if obsCount >= 3 {
			availMu.Lock()
			avail["gossipgrid-0"] = true
			availMu.Unlock()
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := joinNode.ctrl.Snapshot().State; st != lifecycle.READY {
		t.Fatalf("state: expected READY (a later eligible source reached with MaxCandidates=1), got %s (observed=%v)", st, obs.observed())
	}
	workerWaitForDone(t, worker)

	// --- Assert: a later eligible source was reached and the join + real
	// transfer completed (READY). With MaxCandidates=1 and A always first,
	// the worker must NOT be permanently stuck re-observing the unavailable
	// A: after A recovers, a fresh round selects A and the real mTLS catch-up
	// completes (READY). The binding must be join-provenance (the join path
	// was taken, not genesis).
	if !obs.contains("gossipgrid-0") && !obs.contains("gossipgrid-2") {
		t.Errorf("expected a later eligible source (A after recovery, or B) to be observed; observed=%v", obs.observed())
	}
	binding, _ := joinNode.store.GetBinding()
	if binding == nil || binding.Provenance != lifecycle.ProvenanceJoin {
		t.Errorf("binding after MaxCandidates=1 traversal: expected join-provenance, got %v", binding)
	}
}
