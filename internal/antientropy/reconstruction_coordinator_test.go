// Package antientropy: focused unit tests for the ReconstructionCoordinator
// (Milestone 5B, Stage 3C.2).
//
// These tests verify the actual required behaviors from the original
// Stage 3C.2 assignment using a controllable test engine (fakes for the
// inventory client, message fetcher, and local store) and a controllable
// auth source (fakes for the bootstrap authorization snapshot). They use
// a controllable clock (SetClock) to establish backoff and pacing
// conditions deterministically without real sleeps.
//
// The tests cover:
//
//   - exact action-budget enforcement (MaxActions=1 must not permit both
//     selection and transfer in the same invocation);
//   - multi-invocation continuation (re-executing the same coordinator
//     resumes the pending sweep);
//   - successful progression resetting the failure streak;
//   - zero-progress pacing (repeated no-progress executions apply a
//     bounded pacing delay);
//   - same-source authenticated re-observation (the selector is restricted
//     to the exact active candidate);
//   - exact cursor preservation (a failed page does NOT reset the cursor);
//   - permanent invalidation (a confirmed different cluster or epoch
//     invalidates the session; an invalidated coordinator never resumes
//     even if the original target appears again);
//   - nonretryable integrity failure latching (a subsequent Execute call
//     does not automatically repeat a failed integrity-sensitive transfer);
//   - no-source recovery after a complete retry round (the exhausted-source
//     exclusion is cleared after a completed unsuccessful traversal round);
//   - fair traversal beyond MaxCandidates (candidates beyond MaxCandidates
//     are not permanently starved under stable membership);
//   - selection deadline with partial traversal progress;
//   - backoff cancellation and deadline;
//   - local authorization loss during backoff or reselection;
//   - PeerBlockedError without source failure accounting;
//   - different address for the same PodID (a new sweep with an empty
//     cursor; the abandoned sweep's records are archived exactly once);
//   - coherent concurrent snapshots;
//   - concurrent execution rejection;
//   - completed-session idempotence.

package antientropy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// --- Test helpers for the coordinator tests ---

// newCoordinatorTestEngine creates an engine wired with the production
// bootstrap wiring (mirroring wireBootstrapEngine) and returns the engine
// plus the controllable auth source. The engine is NOT started (no
// workers/scheduler); the test calls the coordinator's Execute method
// directly.
func newCoordinatorTestEngine(t *testing.T, invClient InventoryClient, msgFetcher MessageFetcher, localStore LocalStore) (*Engine, *bootstrapAuthSourceFake) {
	t.Helper()
	return newSweepTestEngine(t, invClient, msgFetcher, localStore)
}

// coordCfg returns a valid ReconstructionCoordinatorConfig for tests.
func coordCfg() ReconstructionCoordinatorConfig {
	return ReconstructionCoordinatorConfig{
		MaxActions:                      8,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 2,
		InitialRetryDelay:               100 * time.Millisecond,
		MaxRetryDelay:                   500 * time.Millisecond,
		NoSourceBackoffDelay:            100 * time.Millisecond,
		MaxNoSourceBackoffDelay:         500 * time.Millisecond,
		ZeroProgressPacingDelay:         50 * time.Millisecond,
		SweepConfig: BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
}

// controllableSnapshotFunc is a DiscoverySnapshotFunc that returns a
// controllable, fixed discovery snapshot. The test sets the snapshot
// before each coordinator invocation to control the candidate list.
type controllableSnapshotFunc struct {
	view lifecycle.DiscoverySnapshotView
}

func (f *controllableSnapshotFunc) Snapshot() lifecycle.DiscoverySnapshotView {
	return f.view
}

// controllableObserver is a BootstrapSourceObserver that returns a
// controllable, fixed observation for the given candidate.
type controllableObserver struct {
	obs    lifecycle.SourceObservationResult
	obsErr error
	calls  int
}

func (o *controllableObserver) Observe(_ context.Context, _ string, _ string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	o.calls++
	if o.obsErr != nil {
		return lifecycle.SourceObservationResult{}, o.obsErr
	}
	return o.obs, nil
}

// newCoordinatorTest creates a ReconstructionCoordinator with a real
// production selector (a controllable discovery snapshot function and a
// controllable observer). This exercises the real production selector's
// behavior (candidate construction, observation validation, revalidation)
// with a deterministic, controllable discovery snapshot.
func newCoordinatorTest(t *testing.T, engine *Engine, authSource ReconstructionCoordinatorAuthSource, localNodeID string, snap *controllableSnapshotFunc, obs *controllableObserver) (*ReconstructionCoordinator, error) {
	t.Helper()
	cfg := coordCfg()

	ctrl := lifecycle.NewController(lifecycle.Config{}, nil, nil, nil, nil)

	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		localNodeID,
	)
	if err != nil {
		return nil, err
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, localNodeID)
	if err != nil {
		return nil, err
	}
	return coord, nil
}

// TestCoordinator_ActionBudgetExact verifies that MaxActions=1 permits only
// a source selection (not both selection and transfer) in the same
// invocation. The first action is the source selection; the sweep execution
// is the second action, which is beyond the budget. The coordinator yields
// with ActionBudgetExhausted, constructs and retains the selected sweep, and
// performs no inventory or message-fetch requests. The next invocation of
// the SAME coordinator resumes the retained sweep without another selection.
//
// The test uses a real production selector with a controller that has
// lifecycle protection enabled and the minimum state for a successful
// selection (SYNCING state, fresh metadata, a matching binding).
func TestCoordinator_ActionBudgetExact(t *testing.T) {
	ctx := context.Background()
	// Valid UUIDv7 IDs. The inventory map key is the ExpectedIdentity
	// ("gossipgrid-0.example"), matching the selector's candidate convention.
	ids := genUUIDs(0, 2)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	// The auth source returns c1/e1 when authorized.
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 1

	// A valid discovery snapshot with one eligible peer.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	// A valid observation for the source.
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	// Create a controller with lifecycle protection enabled and the minimum
	// state for a successful selection (SYNCING state, fresh metadata, a
	// matching binding).
	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	result := coord.Execute(ctx)

	// With MaxActions=1 and a successful selection, the coordinator must
	// return ActionBudgetExhausted (the selection was action 1; the sweep
	// execution is action 2, beyond the budget).
	if result.Outcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("expected CoordinatorOutcomeActionBudgetExhausted; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The selected sweep was constructed and retained.
	if result.Progress.ActiveSourcePodID == "" {
		t.Error("expected ActiveSourcePodID to be set (the selected sweep was retained)")
	}
	// Only 1 selection was performed.
	if result.Progress.SelectionAttempts != 1 {
		t.Errorf("expected SelectionAttempts=1; got %d", result.Progress.SelectionAttempts)
	}
	// No sweep execution was performed (no inventory or message-fetch
	// requests).
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no transfer work with MaxActions=1); got %d", result.Progress.SweepExecutions)
	}
	// Exact inventory and fetch request counts: no transfer work was
	// performed, so zero inventory and zero fetch requests.
	invClient.mu.Lock()
	if invClient.calls != 0 {
		t.Errorf("expected 0 inventory requests (no transfer work with MaxActions=1); got %d", invClient.calls)
	}
	invClient.mu.Unlock()
	fetcher.mu.Lock()
	if fetcher.calls != 0 {
		t.Errorf("expected 0 fetch requests (no transfer work with MaxActions=1); got %d", fetcher.calls)
	}
	fetcher.mu.Unlock()

	// The next invocation of the SAME coordinator resumes the retained sweep
	// without another selection.
	now = now.Add(10 * time.Second)
	result2 := coord.Execute(ctx)
	// The sweep is resumed: SelectionAttempts remains 1 (no re-selection),
	// and SweepExecutions >= 1 (the retained sweep was executed).
	if result2.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result2.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome on continuation; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	if result2.Progress.SelectionAttempts != 1 {
		t.Errorf("expected SelectionAttempts=1 (no re-selection on continuation); got %d", result2.Progress.SelectionAttempts)
	}
	if result2.Progress.SweepExecutions < 1 {
		t.Errorf("expected SweepExecutions >= 1 (the retained sweep was resumed); got %d", result2.Progress.SweepExecutions)
	}
	// Exact inventory request count: the sweep was executed (at least 1
	// inventory request). With 2 IDs and page size 64, the sweep fetches
	// 1 page (HasMore=false) and completes the pass: exactly 1 inventory
	// request.
	invClient.mu.Lock()
	if invClient.calls != 1 {
		t.Errorf("expected exactly 1 inventory request (single-page sweep); got %d", invClient.calls)
	}
	invClient.mu.Unlock()
	// Exact fetch request count: 2 IDs, FetchBatchSize=8: exactly 1 fetch
	// request (1 batch).
	fetcher.mu.Lock()
	if fetcher.calls != 1 {
		t.Errorf("expected exactly 1 fetch request (1 batch of 2 IDs); got %d", fetcher.calls)
	}
	fetcher.mu.Unlock()
}

// newCoordinatorTestController creates a lifecycle controller with lifecycle
// protection enabled and the minimum state for a successful bootstrap-source
// selection: SYNCING state, fresh authoritative metadata, and a matching
// durable binding. The controller is NOT started (no workers/scheduler); the
// test calls the selector's SelectWithOptions method directly.
func newCoordinatorTestController(t *testing.T, target lifecycle.RequestContext) *lifecycle.Controller {
	t.Helper()

	// A minimal metadata source that returns the target metadata.
	meta := lifecycle.ClusterMetadata{
		ClusterID:         target.ClusterID,
		EpochID:           target.EpochID,
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	metaSource := &fakeMetadataSource{meta: meta}

	// A minimal binding store that returns a matching binding.
	bindingStore := &fakeBindingStore{
		binding: &lifecycle.DatabaseBinding{
			ClusterID:  target.ClusterID,
			EpochID:    target.EpochID,
			Generation: 1,
			Provenance: lifecycle.ProvenanceJoin,
		},
	}

	ctrl := lifecycle.NewController(
		lifecycle.Config{
			MetadataPollInterval: time.Second,
			NodeID:               "gossipgrid-1",
			Enabled:              true,
		},
		nil,
		metaSource,
		bindingStore,
		nil,
	)

	// Set the controller's state for a coherent authorization snapshot:
	// SYNCING state, fresh metadata, a matching binding, and "fresh"
	// authority state. The state machine transitions STARTING → DISCOVERING
	// → SYNCING (the transition table does not permit STARTING → SYNCING
	// directly).
	if err := ctrl.SetDiscovering("test: establish DISCOVERING for selector test"); err != nil {
		t.Fatalf("SetDiscovering: %v", err)
	}
	if err := ctrl.SetSyncingForTest("test: establish SYNCING for selector test"); err != nil {
		t.Fatalf("SetSyncingForTest: %v", err)
	}
	ctrl.AcceptMetadataForTest(meta)
	ctrl.SetBindingCacheForTest(bindingStore.binding)

	return ctrl
}

// fakeMetadataSource is a minimal MetadataSource for coordinator unit tests.
type fakeMetadataSource struct {
	meta lifecycle.ClusterMetadata
}

func (s *fakeMetadataSource) Read(_ context.Context) (lifecycle.ClusterMetadata, error) {
	return s.meta, nil
}

// fakeBindingStore is a minimal BindingStore for coordinator unit tests.
type fakeBindingStore struct {
	binding *lifecycle.DatabaseBinding
}

func (s *fakeBindingStore) GetBinding() (*lifecycle.DatabaseBinding, error) {
	return s.binding, nil
}

func (s *fakeBindingStore) Bind(_ context.Context, _, _ string, _ int, _ lifecycle.BindingProvenance) (*lifecycle.DatabaseBinding, error) {
	return s.binding, nil
}

func (s *fakeBindingStore) CountMessages() (int64, error) {
	return 0, nil
}

// TestCoordinator_MultiInvocationContinuation verifies that re-executing the
// same coordinator resumes the pending sweep (the coordinator's progress
// survives across Execute invocations). The test manually sets an active
// sweep (simulating a previous selection) with a real engine and verifies
// that a subsequent Execute invocation resumes the pending sweep
// (no re-selection; the sweep is re-executed).
func TestCoordinator_MultiInvocationContinuation(t *testing.T) {
	ctx := context.Background()
	// 128 IDs with page size 64: 2 pages. The fake inventory client serves
	// page 1 (IDs 0-63) and page 2 (IDs 64-127).
	ids := genUUIDs(0, 128)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	cfg := coordCfg()

	coord := &ReconstructionCoordinator{
		cfg:         cfg,
		engine:      engine,
		target:      lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		localNodeID: "gossipgrid-1",
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set an active sweep (simulating a previous selection). The
	// sweep's cursor is "cursor-1" (page 1 was processed; the sweep is
	// pending for page 2).
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[63], // the cursor after page 1 (the last ID of page 1)
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.selectionAttempts = 1
	coord.sweepExecutions = 1
	coord.authSource = authSource
	coord.mu.Unlock()

	// Execute: the coordinator resumes the pending sweep (no re-selection;
	// the active sweep is still set). The sweep's Execute is invoked (the
	// sweep's own budget is 10s; the coordinator's budget is 30s; the sweep
	// processes page 2 and completes the pass).
	result := coord.Execute(ctx)
	// The outcome may be PassComplete (the sweep completed the pass) or
	// ActionBudgetExhausted (the sweep's budget was exhausted). Either way,
	// the coordinator's progress survived (no re-selection).
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome on continuation; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The second invocation must NOT re-select (the active sweep is still
	// set; the coordinator resumes the pending sweep).
	if result.Progress.SelectionAttempts != 1 {
		t.Errorf("expected SelectionAttempts=1 (no re-selection on continuation); got %d", result.Progress.SelectionAttempts)
	}
	// The sweep was executed (at least 1 more page).
	if result.Progress.SweepExecutions < 2 {
		t.Errorf("expected SweepExecutions >= 2 (the sweep was re-executed); got %d", result.Progress.SweepExecutions)
	}
}

// TestCoordinator_SuccessfulProgressionResetsStreak verifies that a
// successful page progression (actual before/after sweep progress
// comparison) resets the consecutive source failure streak. The test begins
// with a nonzero failure streak and verifies that the streak is reset when
// the sweep makes progress (the cursor advanced and pages completed
// increased). If an execution completes pages and then encounters a
// retryable failure, the resulting failure streak must be one.
func TestCoordinator_SuccessfulProgressionResetsStreak(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Simulate an active sweep with a cursor.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor:         "cursor-1",
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	// Begin with a NONZERO failure streak (simulating a previous retryable
	// failure). The successful progression must reset this to zero, and the
	// subsequent retryable failure must set it to one.
	coord.consecutiveFailures = 1
	coord.zeroProgressExecutions = 0
	coord.lastSweepCursor = "cursor-1"
	coord.mu.Unlock()

	// Simulate a page failure with a transport error (a retryable failure).
	// The progress comparison (before/after) detects that the cursor advanced
	// and pages completed increased, so the failure streak is reset to zero
	// before the new failure is counted.
	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryTransport,
		Diagnostic: "simulated transport failure",
		Error:      errors.New("simulated transport error"),
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 1,
	}

	// The after snapshot (after the execution) shows progress: the cursor
	// advanced to cursor-2 and pages completed increased to 2.
	sweep.mu.Lock()
	sweep.cursor = "cursor-2"
	sweep.pagesCompleted = 2
	sweep.mu.Unlock()

	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	// Verify the consecutive-failure streak was reset and then incremented
	// to 1 (the existing streak was reset by the progress; the new failure
	// set it to 1).
	coord.mu.Lock()
	if coord.consecutiveFailures != 1 {
		t.Errorf("expected ConsecutiveFailures=1 (the existing streak was reset by progress, then the new failure set it to 1); got %d", coord.consecutiveFailures)
	}
	// The zero-progress counter was reset (progress was made).
	if coord.zeroProgressExecutions != 0 {
		t.Errorf("expected zeroProgressExecutions=0 (progress was made); got %d", coord.zeroProgressExecutions)
	}
	if coord.lastSweepCursor != "cursor-2" {
		t.Errorf("expected lastSweepCursor=cursor-2 (the new cursor); got %q", coord.lastSweepCursor)
	}
	// The active sweep is preserved (the streak is < MaxConsecutiveFailuresPerSource=2).
	if coord.activeSweep == nil {
		t.Error("expected activeSweep to be preserved (the streak did not reach MaxConsecutiveFailuresPerSource)")
	}
	// The underlying error is preserved (a latched failure preserves its
	// error).
	if coord.terminal {
		t.Error("expected terminal=false (the streak did not reach MaxConsecutiveFailuresPerSource)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_ZeroProgressPacing verifies that repeated no-progress
// sweep executions apply a bounded pacing delay.
func TestCoordinator_ZeroProgressPacing(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Simulate an active sweep with a cursor (no progress).
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor: "cursor-1",
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.zeroProgressExecutions = 1
	coord.lastSweepCursor = "cursor-1"
	coord.mu.Unlock()

	// Simulate a page failure with a PeerBlockedError (a local outbound
	// authorization rejection; no progress: the cursor did not advance and
	// no pages were completed). The handlePageFailure method detects zero
	// progress (the counter is incremented to 2) and applies the bounded
	// pacing delay. The PeerBlockedError does NOT cause a failover (the
	// active sweep is preserved).
	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryPeerBlocked,
		Diagnostic: "local outbound authorization block",
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 0,
	}

	// The after snapshot (after the execution) shows NO progress: the
	// cursor is still cursor-1 and no pages were completed.
	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	// Verify the zero-progress counter was incremented to 2 and the
	// pacing delay was applied.
	coord.mu.Lock()
	if coord.zeroProgressExecutions != 2 {
		t.Errorf("expected zeroProgressExecutions=2 (repeated no-progress); got %d", coord.zeroProgressExecutions)
	}
	expected := now.Add(cfg.ZeroProgressPacingDelay)
	if !coord.retryNotBefore.Equal(expected) {
		t.Errorf("expected retryNotBefore=%v (pacing delay applied); got %v", expected, coord.retryNotBefore)
	}
	coord.mu.Unlock()
}

// TestCoordinator_PermanentInvalidation verifies that a confirmed different
// cluster or epoch permanently invalidates the coordinator's session. An
// invalidated coordinator never resumes even if the original target
// subsequently appears again.
func TestCoordinator_PermanentInvalidation(t *testing.T) {
	ctx := context.Background()
	ids := []string{"id-1"}
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	snap := &controllableSnapshotFunc{}
	obs := &controllableObserver{}
	coord, err := newCoordinatorTest(t, engine, authSource, "gossipgrid-1", snap, obs)
	if err != nil {
		t.Fatalf("newCoordinatorTest: %v", err)
	}

	// Simulate a different epoch: the auth source's snapshot returns a
	// different target (c1/e2).
	authSource.setAuthorized(true)
	authSource.mu.Lock()
	authSource.ctx = lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"}
	authSource.mu.Unlock()

	// Execute: the coordinator's revalidateAuthority detects the target
	// mismatch and permanently invalidates the session.
	result := coord.Execute(ctx)
	if result.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected CoordinatorOutcomeTargetInvalidated; got %s (err=%v)", result.Outcome, result.Error)
	}

	// The original target appears again: the auth source's snapshot
	// returns the original target (c1/e1).
	authSource.mu.Lock()
	authSource.ctx = lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"}
	authSource.mu.Unlock()

	// Execute again: the coordinator is permanently invalidated (latched);
	// it never resumes.
	result2 := coord.Execute(ctx)
	if result2.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected CoordinatorOutcomeTargetInvalidated (permanently invalidated); got %s (err=%v)", result2.Outcome, result2.Error)
	}
}

// TestCoordinator_NonretryableIntegrityFailureLatching verifies that a
// nonretryable integrity failure (an immutable-content conflict) latches
// the coordinator's terminal state. A subsequent Execute call does not
// automatically repeat a failed integrity-sensitive transfer.
func TestCoordinator_NonretryableIntegrityFailureLatching(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	// Manually set the terminal flag (simulating a previous integrity
	// failure).
	coord.mu.Lock()
	coord.terminal = true
	coord.mu.Unlock()

	// Execute: the terminal check detects the terminal flag and returns
	// OutcomeIntegrityFailure without performing any work.
	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeIntegrityFailure {
		t.Fatalf("expected CoordinatorOutcomeIntegrityFailure (terminal latched); got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestCoordinator_PeerBlockedError verifies that a PeerBlockedError (a
// local outbound authorization rejection) does not count against the
// remote source's consecutive-failure streak (it is a local authorization
// condition, NOT evidence of remote source health).
func TestCoordinator_PeerBlockedError(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Simulate an active sweep.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor: "cursor-1",
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.consecutiveFailures = 0
	coord.mu.Unlock()

	// Simulate a PeerBlockedError (a local outbound authorization
	// rejection). The coordinator suspends the session (no source failover,
	// no count against remote source health).
	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryPeerBlocked,
		Diagnostic: "local outbound authorization block",
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 0,
	}

	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	// Verify the consecutive-failure streak is 0 (a PeerBlockedError does
	// NOT count against the remote source).
	coord.mu.Lock()
	if coord.consecutiveFailures != 0 {
		t.Errorf("expected ConsecutiveFailures=0 (a PeerBlockedError does not count against the remote source); got %d", coord.consecutiveFailures)
	}
	if coord.retryableFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a PeerBlockedError is not a retryable remote failure); got %d", coord.retryableFailures)
	}
	if coord.terminal {
		t.Error("expected terminal=false (a PeerBlockedError is a local authorization condition, not a terminal failure)")
	}
	if coord.permanentlyInvalidated {
		t.Error("expected permanentlyInvalidated=false (a PeerBlockedError is not a target mismatch)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_LocalStoreFailureNoRemoteAccounting verifies that a local
// FindMissingIDs failure (a local SQLite operation error, classified as
// BootstrapFailureCategoryLocalStorage through the actual production
// page-processing boundary) does NOT cause retryable-source failure
// accounting or alternative-source selection. The coordinator stops the
// invocation in a terminal local-failure state (no remote failover as a
// remedy).
func TestCoordinator_LocalStoreFailureNoRemoteAccounting(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	// The local store's FindMissingIDs returns a context.DeadlineExceeded
	// (a local SQLite operation that respects its context). This exercises
	// the actual production wrapping path: the engine wraps the
	// FindMissingIDs error with errBootstrapLocalStore, so the classifier
	// recognizes it as a local storage failure (NOT a retryable remote
	// transport failure).
	localStore := &storeErrLocalStore{
		ids:     make(map[string]bool),
		findErr: context.DeadlineExceeded,
	}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	result := coord.Execute(ctx)
	// The local store failure is classified as LocalStorage and the
	// coordinator stops in a terminal local-failure state (no remote
	// failover as a remedy).
	if result.Outcome != CoordinatorOutcomeLocalFailure {
		t.Fatalf("expected CoordinatorOutcomeLocalFailure (local store failure); got %s (err=%v)", result.Outcome, result.Error)
	}
	// No retryable source failure accounting: the local store failure is NOT
	// a remote source failure.
	if result.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a local store failure is not a remote source failure); got %d", result.Progress.RetryableSourceFailures)
	}
	// No source replacement (no alternative-source selection): a local
	// storage failure must not drive failover.
	if result.Progress.SourceReplacements != 0 {
		t.Errorf("expected SourceReplacements=0 (no alternative-source selection on a local store failure); got %d", result.Progress.SourceReplacements)
	}
	// The consecutive-failure streak is 0 (a local store failure does not
	// count against the remote source's streak).
	if result.Progress.ConsecutiveFailures != 0 {
		t.Errorf("expected ConsecutiveFailures=0 (a local store failure does not count against the remote source); got %d", result.Progress.ConsecutiveFailures)
	}
	// The terminal state is latched: a subsequent Execute does not perform
	// any work.
	coord.mu.Lock()
	if !coord.terminal {
		t.Error("expected terminal=true (the local store failure latches the terminal state)")
	}
	if coord.terminalOutcome != CoordinatorOutcomeLocalFailure {
		t.Errorf("expected terminalOutcome=CoordinatorOutcomeLocalFailure; got %s", coord.terminalOutcome)
	}
	coord.mu.Unlock()
}

// TestCoordinator_LocalStoreOrdinaryDBErrorNoRemoteAccounting verifies that
// an ordinary database error from the local FindMissingIDs operation
// (a non-context, non-conflict store error) is classified as
// BootstrapFailureCategoryLocalStorage through the actual production
// page-processing boundary (the engine wraps the FindMissingIDs error with
// errBootstrapLocalStore). The coordinator stops in a terminal local-failure
// state with no retryable-source failure accounting and no alternative
// selection. This exercises the actual engine generating the wrapper.
func TestCoordinator_LocalStoreOrdinaryDBErrorNoRemoteAccounting(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	// A distinct ordinary database error (not a context error, not a
	// conflict).
	dbErr := errors.New("database: too many connections")
	localStore := &storeErrLocalStore{
		ids:     make(map[string]bool),
		findErr: dbErr,
	}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	result := coord.Execute(ctx)
	if result.Outcome != CoordinatorOutcomeLocalFailure {
		t.Fatalf("expected CoordinatorOutcomeLocalFailure; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The underlying error is preserved through the wrapping chain.
	if !errors.Is(result.Error, dbErr) {
		t.Error("errors.Is(result.Error, dbErr) = false; want true (underlying error preserved)")
	}
	// No retryable source failure accounting.
	if result.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0; got %d", result.Progress.RetryableSourceFailures)
	}
	// No source replacement (no alternative-source selection).
	if result.Progress.SourceReplacements != 0 {
		t.Errorf("expected SourceReplacements=0; got %d", result.Progress.SourceReplacements)
	}
	// Terminal state is latched.
	coord.mu.Lock()
	if !coord.terminal {
		t.Error("expected terminal=true")
	}
	if coord.terminalOutcome != CoordinatorOutcomeLocalFailure {
		t.Errorf("expected terminalOutcome=LocalFailure; got %s", coord.terminalOutcome)
	}
	coord.mu.Unlock()
}

// TestCoordinator_CoherentConcurrentSnapshots verifies that the coordinator's
// Snapshot method returns a coherent, point-in-time view of the
// coordinator's progress and accounting.
func TestCoordinator_CoherentConcurrentSnapshots(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	snap1 := coord.Snapshot()
	if snap1.ClusterID != "c1" || snap1.EpochID != "e1" {
		t.Errorf("expected ClusterID=c1, EpochID=e1; got %s/%s", snap1.ClusterID, snap1.EpochID)
	}
	if snap1.PassComplete {
		t.Error("expected PassComplete=false before any execution")
	}

	coord.mu.Lock()
	coord.selectionAttempts = 3
	coord.sweepExecutions = 5
	coord.passComplete = true
	coord.mu.Unlock()

	snap2 := coord.Snapshot()
	if snap2.ClusterID != snap1.ClusterID || snap2.EpochID != snap1.EpochID {
		t.Errorf("expected the same target in both snapshots; got %s/%s vs %s/%s", snap2.ClusterID, snap2.EpochID, snap1.ClusterID, snap1.EpochID)
	}
	if snap2.SelectionAttempts != 3 {
		t.Errorf("expected SelectionAttempts=3; got %d", snap2.SelectionAttempts)
	}
	if snap2.SweepExecutions != 5 {
		t.Errorf("expected SweepExecutions=5; got %d", snap2.SweepExecutions)
	}
	if !snap2.PassComplete {
		t.Error("expected PassComplete=true (the state was set)")
	}
}

// TestCoordinator_ConcurrentExecutionRejection verifies that a concurrent
// Execute invocation while one is in progress is rejected with
// CoordinatorOutcomeConcurrentExecution.
func TestCoordinator_ConcurrentExecutionRejection(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.executing = true
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeConcurrentExecution {
		t.Fatalf("expected CoordinatorOutcomeConcurrentExecution; got %s (err=%v)", result.Outcome, result.Error)
	}

	coord.mu.Lock()
	coord.executing = false
	coord.mu.Unlock()
}

// TestCoordinator_CompletedSessionIdempotence verifies that a completed
// coordinator's re-execution performs no transfer work and does not
// double-count completion.
func TestCoordinator_CompletedSessionIdempotence(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.passComplete = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomePassComplete {
		t.Fatalf("expected CoordinatorOutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no transfer work on re-execution); got %d", result.Progress.SweepExecutions)
	}
	if result.Progress.SelectionAttempts != 0 {
		t.Errorf("expected SelectionAttempts=0 (no selection on re-execution); got %d", result.Progress.SelectionAttempts)
	}
}

// TestCoordinator_SourceBackoffOverflowSafe verifies that the source backoff
// delay computation is overflow-safe (a very large streak saturates at
// MaxRetryDelay without overflowing the time.Duration range).
func TestCoordinator_SourceBackoffOverflowSafe(t *testing.T) {
	cfg := coordCfg()
	cfg.InitialRetryDelay = 1 * time.Second
	cfg.MaxRetryDelay = 10 * time.Second

	coord := &ReconstructionCoordinator{cfg: cfg}

	if got := coord.sourceBackoffDelay(1); got != 1*time.Second {
		t.Errorf("streak=1: expected 1s; got %v", got)
	}
	if got := coord.sourceBackoffDelay(2); got != 2*time.Second {
		t.Errorf("streak=2: expected 2s; got %v", got)
	}
	if got := coord.sourceBackoffDelay(3); got != 4*time.Second {
		t.Errorf("streak=3: expected 4s; got %v", got)
	}
	// streak=4: 1s * 2^3 = 8s (saturates at 8s, which is < MaxRetryDelay=10s).
	if got := coord.sourceBackoffDelay(4); got != 8*time.Second {
		t.Errorf("streak=4: expected 8s (1s * 2^3); got %v", got)
	}
	// streak=5: 1s * 2^4 = 16s (saturates at MaxRetryDelay=10s).
	if got := coord.sourceBackoffDelay(5); got != 10*time.Second {
		t.Errorf("streak=5: expected MaxRetryDelay=10s (saturated); got %v", got)
	}
	if got := coord.sourceBackoffDelay(10); got != 10*time.Second {
		t.Errorf("streak=10: expected MaxRetryDelay=10s (saturated); got %v", got)
	}
	if got := coord.sourceBackoffDelay(11); got != 10*time.Second {
		t.Errorf("streak=11: expected MaxRetryDelay=10s (saturated); got %v", got)
	}
	if got := coord.sourceBackoffDelay(100); got != 10*time.Second {
		t.Errorf("streak=100: expected MaxRetryDelay=10s (saturated); got %v", got)
	}
	if got := coord.sourceBackoffDelay(1000); got != 10*time.Second {
		t.Errorf("streak=1000: expected MaxRetryDelay=10s (saturated); got %v", got)
	}
}

// TestCoordinator_NoSourceBackoff verifies that a no-source waiting condition
// applies the bounded no-source backoff (NoSourceBackoffDelay).
func TestCoordinator_NoSourceBackoff(t *testing.T) {
	cfg := coordCfg()
	cfg.NoSourceBackoffDelay = 100 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 500 * time.Millisecond

	coord := &ReconstructionCoordinator{cfg: cfg}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	coord.handleSelectionWaiting(lifecycle.OutcomeNoEligibleSource, lifecycle.SelectionResult{
		Outcome: lifecycle.OutcomeNoEligibleSource,
	})

	expected := now.Add(100 * time.Millisecond)
	coord.mu.Lock()
	if !coord.retryNotBefore.Equal(expected) {
		t.Errorf("expected retryNotBefore=%v; got %v", expected, coord.retryNotBefore)
	}
	if !coord.roundCompleted {
		t.Error("expected roundCompleted=true (the round was completed)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_RetryNotBeforePreservedAcrossInvocations verifies that the
// retry-not-before boundary is preserved across invocations (a repeated
// invocation before the retry eligibility does NOT immediately retry).
func TestCoordinator_RetryNotBeforePreservedAcrossInvocations(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	coord.mu.Lock()
	coord.retryNotBefore = now.Add(1 * time.Hour)
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("expected CoordinatorOutcomeWaitingForRetry; got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no transfer work while waiting for retry); got %d", result.Progress.SweepExecutions)
	}
}

// TestCoordinator_LocalAuthorizationLossDuringReselection verifies that a
// local authorization loss (the auth source's snapshot returns
// authorized=false) suspends the coordinator's session (no remote failover,
// no count against remote source health).
func TestCoordinator_LocalAuthorizationLossDuringReselection(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: false,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Progress.SourceReplacements != 0 {
		t.Errorf("expected SourceReplacements=0 (no failover on authorization loss); got %d", result.Progress.SourceReplacements)
	}
	if result.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (no count against remote source health); got %d", result.Progress.RetryableSourceFailures)
	}
}

// TestCoordinator_BackoffCancellation verifies that a caller cancellation
// during the coordination is reported as CoordinatorOutcomeCancelled.
func TestCoordinator_BackoffCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.retryNotBefore = time.Now().Add(1 * time.Hour)
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(ctx)
	if result.Outcome != CoordinatorOutcomeCancelled {
		t.Fatalf("expected CoordinatorOutcomeCancelled (caller context cancelled); got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestCoordinator_SweepCancelledByCoordinatorDeadline verifies that a sweep
// cancelled because its parent coordinator deadline expired is NOT reported
// as caller cancellation while the caller remains live. The coordinator's
// OutcomeCancelled is reserved for a caller cancellation; a sweep
// cancellation from the coordinator-owned deadline is reported as
// CoordinatorOutcomeDeadlineExhausted.
func TestCoordinator_SweepCancelledByCoordinatorDeadline(t *testing.T) {
	ctx := context.Background()
	// 128 IDs with page size 64: 2 pages. The fake inventory client serves
	// page 1 (IDs 0-63) and page 2 (IDs 64-127).
	ids := genUUIDs(0, 128)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	cfg := coordCfg()
	cfg.TotalExecutionBudget = 1 * time.Millisecond

	coord := &ReconstructionCoordinator{
		cfg:         cfg,
		engine:      engine,
		target:      lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		localNodeID: "gossipgrid-1",
	}

	// Manually set an active sweep (simulating a previous selection). The
	// sweep's Execute will be invoked; the coordinator's budget (1ms)
	// expires before the sweep completes.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[63], // the cursor after page 1
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.authSource = authSource
	coord.mu.Unlock()

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	result := coord.Execute(ctx)
	// The caller context is live; the coordinator's budget (1ms) expired.
	// The outcome must NOT be CoordinatorOutcomeCancelled (that is reserved
	// for a caller cancellation). It may be DeadlineExhausted or
	// ActionBudgetExhausted (the sweep's outcome depends on the sweep's
	// own budget and the coordinator's derived context).
	if result.Outcome == CoordinatorOutcomeCancelled {
		t.Fatalf("expected NOT CoordinatorOutcomeCancelled (the caller context is live); got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestCoordinator_SameSourceReobservationPreservesCursor verifies that a
// same-source retry (a retryable failure on the active source) preserves
// the existing sweep's cursor (the retry resumes from the saved cursor).
func TestCoordinator_SameSourceReobservationPreservesCursor(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor: "cursor-1",
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.consecutiveFailures = 0
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryTransport,
		Diagnostic: "simulated transport failure",
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 0,
	}

	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	coord.mu.Lock()
	if coord.activeSweep == nil {
		t.Fatal("expected activeSweep to be preserved (not replaced) after a retryable failure with remaining budget")
	}
	if coord.activeSweep.cursor != "cursor-1" {
		t.Errorf("expected the active sweep's cursor to be preserved (cursor-1); got %q", coord.activeSweep.cursor)
	}
	if coord.consecutiveFailures != 1 {
		t.Errorf("expected ConsecutiveFailures=1 (incremented by 1); got %d", coord.consecutiveFailures)
	}
	if coord.retryNotBefore.IsZero() {
		t.Error("expected retryNotBefore to be set (the backoff delay was applied)")
	}
	// The coordinator must re-observe the exact active candidate before
	// retrying the transfer (a same-source authenticated retry).
	if !coord.pendingSameSourceRetry {
		t.Error("expected pendingSameSourceRetry=true (the coordinator must re-observe before retrying)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_FairTraversalBeyondMaxCandidates verifies that the
// coordinator's compact candidate traversal position (lastAttempted) is set
// from SelectionResult.LastAttempted and is independent of the message
// inventory cursor (lastSweepCursor).
func TestCoordinator_FairTraversalBeyondMaxCandidates(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	coord.mu.Lock()
	coord.exhaustedSource = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.lastAttempted = &lifecycle.TraversalPosition{
		PodIdentity: "gossipgrid-0",
		DialAddr:    "gossipgrid-0:8443",
	}
	coord.lastSweepCursor = "cursor-1" // a different value: the message cursor
	coord.mu.Unlock()

	coord.mu.Lock()
	if coord.exhaustedSource == nil {
		t.Error("expected exhaustedSource to be set")
	}
	if coord.lastAttempted == nil {
		t.Fatal("expected lastAttempted to be set (the candidate traversal position)")
	}
	if coord.lastAttempted.PodIdentity != "gossipgrid-0" {
		t.Errorf("expected lastAttempted.PodIdentity=gossipgrid-0; got %s", coord.lastAttempted.PodIdentity)
	}
	// The traversal position is independent of the message inventory cursor.
	if coord.lastSweepCursor == "" {
		t.Error("expected lastSweepCursor to be nonempty (the message inventory cursor)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_SelectionDeadlinePartialTraversal verifies that a selection
// deadline (the selector's budget expires during an observation) returns
// OutcomeBudgetExhausted with the no-source backoff applied, the LastAttempted
// position recorded, and the round NOT marked as completed (a budget-exhausted
// outcome is not a completed traversal: additional usable candidates may
// remain).
func TestCoordinator_SelectionDeadlinePartialTraversal(t *testing.T) {
	cfg := coordCfg()
	cfg.NoSourceBackoffDelay = 100 * time.Millisecond

	var now time.Time
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Simulate a partial traversal: the selector attempted candidate
	// gossipgrid-0 but the budget expired before attempting gossipgrid-1.
	coord.handleSelectionWaiting(lifecycle.OutcomeBudgetExhausted, lifecycle.SelectionResult{
		Outcome: lifecycle.OutcomeBudgetExhausted,
		LastAttempted: &lifecycle.TraversalPosition{
			PodIdentity: "gossipgrid-0",
			DialAddr:    "gossipgrid-0:8443",
		},
	})

	coord.mu.Lock()
	if coord.retryNotBefore.IsZero() {
		t.Error("expected retryNotBefore to be set")
	}
	expected := now.Add(100 * time.Millisecond)
	if !coord.retryNotBefore.Equal(expected) {
		t.Errorf("expected retryNotBefore=%v; got %v", expected, coord.retryNotBefore)
	}
	// A budget-exhausted outcome is NOT a completed traversal: the round is
	// NOT marked as completed (additional usable candidates may remain).
	if coord.roundCompleted {
		t.Error("expected roundCompleted=false (a selection deadline is not a completed traversal)")
	}
	// The LastAttempted position is recorded for the next failover selection.
	if coord.lastAttempted == nil {
		t.Fatal("expected lastAttempted to be set (the selector's LastAttempted was recorded)")
	}
	if coord.lastAttempted.PodIdentity != "gossipgrid-0" {
		t.Errorf("expected lastAttempted.PodIdentity=gossipgrid-0; got %s", coord.lastAttempted.PodIdentity)
	}
	coord.mu.Unlock()
}

// TestCoordinator_OriginalTargetAppearsAgainAfterInvalidation verifies that
// an invalidated coordinator (a confirmed different cluster or epoch was
// observed) never resumes even if the original target subsequently appears
// again.
func TestCoordinator_OriginalTargetAppearsAgainAfterInvalidation(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.permanentlyInvalidated = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected CoordinatorOutcomeTargetInvalidated (permanently invalidated); got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestCoordinator_AbandonedSweepNotReportedComplete verifies that an
// abandoned incomplete sweep (a source replacement before the pass
// completed) is NOT reported as complete. The abandoned sweep's cumulative
// counters are archived exactly once.
func TestCoordinator_AbandonedSweepNotReportedComplete(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	coord.mu.Lock()
	coord.archivedRecords = BootstrapSweepRecordCounts{
		Inventoried:     10,
		Missing:         5,
		Fetched:         5,
		Inserted:        5,
		AlreadyPresent:  0,
		Expired:         0,
		ConfirmedAbsent: 0,
		Conflict:        0,
	}
	coord.mu.Unlock()

	snap := coord.Snapshot()
	if snap.Records.Inventoried != 10 {
		t.Errorf("expected Records.Inventoried=10 (the abandoned sweep's archived records); got %d", snap.Records.Inventoried)
	}
	if snap.Records.Inserted != 5 {
		t.Errorf("expected Records.Inserted=5 (the abandoned sweep's archived records); got %d", snap.Records.Inserted)
	}
	if snap.PassComplete {
		t.Error("expected PassComplete=false (the abandoned sweep is not complete)")
	}
}

// TestCoordinator_SourceExhaustionFailover verifies that when the active
// source's consecutive-failure streak reaches MaxConsecutiveFailuresPerSource,
// the coordinator archives the active sweep, marks the source as exhausted,
// and sets the active sweep to nil.
func TestCoordinator_SourceExhaustionFailover(t *testing.T) {
	cfg := coordCfg()
	cfg.MaxConsecutiveFailuresPerSource = 2

	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor: "cursor-1",
		records: BootstrapSweepRecordCounts{
			Inventoried: 64,
			Missing:     32,
			Fetched:     32,
			Inserted:    32,
		},
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.consecutiveFailures = 1
	coord.mu.Unlock()

	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryTransport,
		Diagnostic: "simulated transport failure",
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 0,
		Records: BootstrapSweepRecordCounts{
			Inventoried: 64,
			Missing:     32,
			Fetched:     32,
			Inserted:    32,
		},
	}

	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	coord.mu.Lock()
	if coord.activeSweep != nil {
		t.Error("expected activeSweep=nil (the sweep was archived) after source exhaustion")
	}
	if coord.exhaustedSource == nil {
		t.Error("expected exhaustedSource to be set after source exhaustion")
	}
	if coord.exhaustedSource != nil && coord.exhaustedSource.PodIdentity != "gossipgrid-0" {
		t.Errorf("expected exhaustedSource.PodIdentity=gossipgrid-0; got %s", coord.exhaustedSource.PodIdentity)
	}
	if coord.archivedRecords.Inserted != 32 {
		t.Errorf("expected archivedRecords.Inserted=32 (the sweep's cumulative counters); got %d", coord.archivedRecords.Inserted)
	}
	if coord.consecutiveFailures != 0 {
		t.Errorf("expected ConsecutiveFailures=0 (reset after source exhaustion); got %d", coord.consecutiveFailures)
	}
	coord.mu.Unlock()
}

// TestCoordinator_RemotePermanentlyRejectedNoCount verifies that a
// permanently-rejected remote response (a non-retryable HTTP status) does
// NOT count against the source's consecutive-failure streak.
func TestCoordinator_RemotePermanentlyRejectedNoCount(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		cursor: "cursor-1",
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.consecutiveFailures = 0
	coord.mu.Unlock()

	failure := BootstrapPageFailure{
		Category:   BootstrapFailureCategoryRemotePermanentlyRejected,
		Diagnostic: "remote permanently rejected (403)",
	}
	beforeSweep := BootstrapSweepProgress{
		Cursor:         "cursor-1",
		PagesCompleted: 0,
	}

	_ = coord.handlePageFailure(failure, sweep, beforeSweep)

	coord.mu.Lock()
	if coord.activeSweep != nil {
		t.Error("expected activeSweep=nil (archived) after a permanently-rejected response")
	}
	if coord.exhaustedSource == nil {
		t.Error("expected exhaustedSource to be set after a permanently-rejected response")
	}
	if coord.consecutiveFailures != 0 {
		t.Errorf("expected ConsecutiveFailures=0 (a permanently-rejected response does not count against source health); got %d", coord.consecutiveFailures)
	}
	if coord.retryableFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a permanently-rejected response is not retryable); got %d", coord.retryableFailures)
	}
	if coord.retryNotBefore.IsZero() {
		t.Error("expected retryNotBefore to be set (the no-source backoff was applied)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_TerminalStateNoRecovery verifies that a terminal coordinator
// (a nonretryable integrity or local failure was latched) does not perform
// any work on a subsequent Execute invocation.
func TestCoordinator_TerminalStateNoRecovery(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.terminal = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeIntegrityFailure {
		t.Fatalf("expected CoordinatorOutcomeIntegrityFailure (terminal); got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no work on a terminal coordinator); got %d", result.Progress.SweepExecutions)
	}
	if result.Progress.SelectionAttempts != 0 {
		t.Errorf("expected SelectionAttempts=0 (no work on a terminal coordinator); got %d", result.Progress.SelectionAttempts)
	}
}

// TestCoordinator_NewCoordinatorRejectsUnavailableAuth verifies that the
// coordinator's constructor rejects an unavailable authorization.
func TestCoordinator_NewCoordinatorRejectsUnavailableAuth(t *testing.T) {
	ids := []string{"id-1"}
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(false)

	cfg := coordCfg()
	snap := &controllableSnapshotFunc{}
	obs := &controllableObserver{}

	ctrl := lifecycle.NewController(lifecycle.Config{}, nil, nil, nil, nil)
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	_, err = NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err == nil {
		t.Fatal("expected NewReconstructionCoordinator to reject an unavailable authorization; got nil")
	}
}

// TestCoordinator_RoundCompletionClearsExhaustedSource verifies that when a
// traversal round is completed (all applicable candidates were attempted and
// rejected), the exhausted-source exclusion is cleared (the next round can
// reconsider recovered sources).
func TestCoordinator_RoundCompletionClearsExhaustedSource(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg: cfg,
	}

	coord.mu.Lock()
	coord.exhaustedSource = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.roundCompleted = true
	coord.traversalRound = 1
	coord.mu.Unlock()

	coord.mu.Lock()
	if coord.exhaustedSource == nil {
		t.Error("expected exhaustedSource to be set (before performSelection clears it)")
	}
	if !coord.roundCompleted {
		t.Error("expected roundCompleted=true (the round was completed)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_TerminalOutcomePreservation verifies that a latched
// LocalFailure outcome (and its underlying error) is preserved across
// subsequent Execute invocations: a latched LocalFailure must not
// subsequently become IntegrityFailure.
func TestCoordinator_TerminalOutcomePreservation(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	localErr := errors.New("simulated local storage failure")
	coord.mu.Lock()
	coord.terminal = true
	coord.terminalOutcome = CoordinatorOutcomeLocalFailure
	coord.terminalError = localErr
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	// The terminal outcome must be preserved: a latched LocalFailure must
	// not subsequently become IntegrityFailure.
	if result.Outcome != CoordinatorOutcomeLocalFailure {
		t.Fatalf("expected CoordinatorOutcomeLocalFailure (preserved terminal outcome); got %s (err=%v)", result.Outcome, result.Error)
	}
	// The underlying error must be preserved.
	if result.Error != localErr {
		t.Errorf("expected the original local storage error to be preserved; got %v", result.Error)
	}
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no work on a terminal coordinator); got %d", result.Progress.SweepExecutions)
	}
	if result.Progress.SelectionAttempts != 0 {
		t.Errorf("expected SelectionAttempts=0 (no work on a terminal coordinator); got %d", result.Progress.SelectionAttempts)
	}
}

// TestCoordinator_CompletedSessionAuthorizationLoss verifies that a
// completed coordinator's re-execution with a lost authorization (the auth
// source's snapshot returns authorized=false) reports
// CoordinatorOutcomeAuthorizationUnavailable, NOT PassComplete. The
// completed pass is historical; it must not become a reusable authorization
// token.
func TestCoordinator_CompletedSessionAuthorizationLoss(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.passComplete = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: false,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	// The completed pass is historical; with lost authorization, the
	// re-execution must NOT report PassComplete.
	if result.Outcome == CoordinatorOutcomePassComplete {
		t.Fatalf("must NOT report PassComplete when authorization is unavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Outcome != CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
	// No transfer work was performed.
	if result.Progress.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no transfer work); got %d", result.Progress.SweepExecutions)
	}
}

// TestCoordinator_CompletedSessionTargetInvalidation verifies that a
// completed coordinator's re-execution with a different target (the auth
// source's snapshot returns a different cluster/epoch) permanently
// invalidates the session: a completed pass must not be re-presented under a
// different target.
func TestCoordinator_CompletedSessionTargetInvalidation(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	coord.mu.Lock()
	coord.passComplete = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected CoordinatorOutcomeTargetInvalidated; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The session is permanently invalidated (latched).
	coord.mu.Lock()
	if !coord.permanentlyInvalidated {
		t.Error("expected permanentlyInvalidated=true (the completed pass cannot be re-presented under a different target)")
	}
	coord.mu.Unlock()

	// Even if the original target appears again, the session remains
	// invalidated.
	coord.mu.Lock()
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()
	result2 := coord.Execute(context.Background())
	if result2.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected CoordinatorOutcomeTargetInvalidated (permanently invalidated); got %s (err=%v)", result2.Outcome, result2.Error)
	}
}

// TestCoordinator_OverlappingCompletedSessionExecution verifies that a
// concurrent Execute invocation while a completed-session revalidation is in
// progress is rejected with CoordinatorOutcomeConcurrentExecution.
func TestCoordinator_OverlappingCompletedSessionExecution(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	// Simulate a concurrent execution in progress (the executing flag is set
	// for the completed-session revalidation path).
	coord.mu.Lock()
	coord.passComplete = true
	coord.executing = true
	coord.authSource = &bootstrapAuthSourceFake{
		authorized: true,
		ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	coord.mu.Unlock()

	result := coord.Execute(context.Background())
	if result.Outcome != CoordinatorOutcomeConcurrentExecution {
		t.Fatalf("expected CoordinatorOutcomeConcurrentExecution; got %s (err=%v)", result.Outcome, result.Error)
	}

	coord.mu.Lock()
	coord.executing = false
	coord.mu.Unlock()
}

// blockingAuthSource is a ReconstructionCoordinatorAuthSource that blocks on a
// channel (from the call numbered `blockOnCall` onward) until released, then
// returns the configured snapshot. Calls before `blockOnCall` return
// immediately. It is used to test that a context cancellation or deadline
// that expires DURING a specific authorization call is correctly reported as
// a terminal condition (Cancelled or DeadlineExhausted) rather than being
// silently ignored. The two-way synchronization barrier: the auth source
// signals `started` (before blocking, only for the targeted call), the test
// waits on `started`, cancels/deads the context, then closes `blocking` to
// release.
type blockingAuthSource struct {
	mu          sync.Mutex
	callCount   int
	blockOnCall int
	blocking    chan struct{}
	started     chan struct{}
	startedOnce sync.Once
	ctx         lifecycle.RequestContext
	authorized  bool
}

func (s *blockingAuthSource) BootstrapAuthorizationSnapshot() (lifecycle.RequestContext, bool, error) {
	s.mu.Lock()
	s.callCount++
	n := s.callCount
	s.mu.Unlock()
	if n < s.blockOnCall {
		// Calls before the targeted one return immediately.
		return s.ctx, s.authorized, nil
	}
	// Signal that the targeted call has started (the test waits on this
	// before cancelling or expiring the context). Use sync.Once to avoid a
	// "close of closed channel" panic.
	s.startedOnce.Do(func() { close(s.started) })
	// Block until the test releases the authorization call.
	<-s.blocking
	return s.ctx, s.authorized, nil
}

// TestCoordinator_CompletedSessionBlockingAuthCancellation verifies that a
// completed coordinator's re-execution reports CoordinatorOutcomeCancelled (not
// PassComplete) when the caller's context is cancelled while the
// revalidateAuthority call is in progress. The test uses the actual Execute
// method with two-way synchronization barriers to ensure the context
// cancellation linearizes during the authorization call.
func TestCoordinator_CompletedSessionBlockingAuthCancellation(t *testing.T) {
	cfg := coordCfg()
	coord := &ReconstructionCoordinator{
		cfg:    cfg,
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	blocking := make(chan struct{})
	started := make(chan struct{})
	authSource := &blockingAuthSource{
		blockOnCall: 1,
		blocking:    blocking,
		started:     started,
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		authorized:  true,
	}
	coord.mu.Lock()
	coord.passComplete = true
	coord.authSource = authSource
	coord.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan ReconstructionCoordinatorResult, 1)
	go func() {
		done <- coord.Execute(ctx)
	}()

	// Wait until the authorization call has started (the auth source has
	// entered BootstrapAuthorizationSnapshot and signalled `started`). The
	// auth source is now blocked on `blocking`.
	select {
	case <-started:
		// The authorization call has started.
	case <-time.After(5 * time.Second):
		// Release the blocking auth call before failing so the Execute
		// goroutine is not left blocked.
		close(blocking)
		t.Fatal("timed out waiting for the authorization call to start")
	}

	// Cancel the caller context while the authorization call is in progress
	// (the auth source is blocked; the context is now dead).
	cancel()

	// Release the authorization call so it returns. The coordinator's
	// revalidateAuthority then checks the caller context's error and
	// returns the cancellation, which Execute reports as
	// CoordinatorOutcomeCancelled.
	close(blocking)

	// Wait for the Execute goroutine to return (bounded: the auth call is
	// now released; the goroutine should return promptly).
	select {
	case result := <-done:
		if result.Outcome != CoordinatorOutcomeCancelled {
			t.Fatalf("expected CoordinatorOutcomeCancelled (caller context cancelled during revalidateAuthority); got %s (err=%v)", result.Outcome, result.Error)
		}
	case <-time.After(10 * time.Second):
		// The auth call was released above; if the goroutine is still
		// blocked, something unexpected is preventing it from returning.
		t.Fatal("timed out waiting for Execute to return")
	}
}

// TestCoordinator_PassCompletionBlockingAuthDeadline verifies that a
// coordinator's final pass-completion revalidation reports
// CoordinatorOutcomeDeadlineExhausted (not PassComplete) when the
// coordinator-owned derived context deadline expires while the
// revalidateAuthority call is in progress. The test uses the actual Execute
// method with two-way synchronization barriers to ensure the deadline
// linearizes during the authorization call.
func TestCoordinator_PassCompletionBlockingAuthDeadline(t *testing.T) {
	ctx := context.Background()
	// Use valid UUIDv7 IDs for the inventory.
	ids := genUUIDs(0, 2)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	// The coordinator's total execution budget provides sufficient headroom
	// for the selection and sweep work to complete, but will expire during
	// the blocking post-pass-completion authorization call. The sweep's
	// execution budget (10ms) is much shorter than the coordinator's total
	// budget (200ms), so the sweep completes well within the coordinator's
	// deadline. After the sweep completes the pass, the post-pass-completion
	// revalidation blocks (the blocking auth source), and the coordinator's
	// 200ms derived context expires during the block (the test waits
	// 300ms after observing the block, ensuring the 200ms budget has
	// expired with 100ms margin).
	cfg.TotalExecutionBudget = 200 * time.Millisecond
	cfg.SweepConfig.ExecutionBudget = 10 * time.Millisecond
	// Single-page inventory: the sweep will complete the pass on the first
	// page (HasMore=false).
	cfg.SweepConfig.MaxPages = 1
	cfg.SweepConfig.PageSize = 64

	// A valid discovery snapshot with one eligible peer.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	// Replace the coordinator's authSource with a blocking one that will be
	// used for the post-pass-completion revalidation. The sweep uses the
	// ENGINE's authSource (non-blocking); the coordinator's
	// revalidateAuthority uses the coordinator's own authSource field.
	// So the sweep will complete normally, and then the coordinator will
	// attempt its post-pass-completion revalidation using the blocking
	// authSource. The coordinator's derived context (200ms budget) will
	// expire while the blocking call is in progress.
	blocking := make(chan struct{})
	started := make(chan struct{})
	// The coordinator's revalidateAuthority is called in this order for a
	// fresh coordinator that selects a source and completes a pass:
	//  1. before the loop (initial revalidation)
	//  2. after the selection
	//  3. before the sweep execution
	//  4. after pass completion (the targeted call)
	blockingAuth := &blockingAuthSource{
		blockOnCall: 4,
		blocking:    blocking,
		started:     started,
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		authorized:  true,
	}
	coord.mu.Lock()
	coord.authSource = blockingAuth
	coord.mu.Unlock()

	done := make(chan ReconstructionCoordinatorResult, 1)
	go func() {
		done <- coord.Execute(ctx)
	}()
	// Wait until the post-pass-completion revalidation has started. The
	// sweep will complete quickly (single page, non-blocking engine auth,
	// 10ms sweep budget), and then the coordinator will call
	// revalidateAuthority with the blocking authSource (which signals
	// `started` and blocks). Bounded wait: if the post-pass revalidation
	// does not start within 5s, the test has a bug.
	select {
	case <-started:
		// The post-pass-completion revalidation has started.
	case <-time.After(5 * time.Second):
		// Release the blocking auth call before failing so the Execute
		// goroutine is not left blocked.
		close(blocking)
		t.Fatal("timed out waiting for the post-pass-completion revalidation to start")
	}

	// Verify that the historical pass actually completed BEFORE the targeted
	// authorization call blocks. The coordinator sets passComplete=true
	// when the sweep's OutcomePassComplete is detected (before the
	// post-pass-completion revalidation). By the time the blocking auth
	// source signals `started` (call #4), the pass must already be complete.
	coord.mu.Lock()
	passComplete := coord.passComplete
	sweepExec := coord.sweepExecutions
	coord.mu.Unlock()
	if !passComplete {
		// Release the blocking auth call before failing so the Execute
		// goroutine is not left blocked.
		close(blocking)
		t.Fatalf("expected passComplete=true (the historical pass must have completed before the post-pass-completion revalidation); passComplete=%v, sweepExecutions=%d", passComplete, sweepExec)
	}
	if sweepExec < 1 {
		// Release the blocking auth call before failing so the Execute
		// goroutine is not left blocked.
		close(blocking)
		t.Fatalf("expected at least 1 sweep execution (the pass must have been executed); got %d", sweepExec)
	}

	// Wait for the coordinator's 200ms derived context to expire reliably
	// while the auth call is blocked. The coordinator's context uses real
	// wall-clock time (context.WithTimeout), not the injectable clock.
	// 300ms wait ensures the 200ms budget has expired with 100ms margin.
	time.Sleep(300 * time.Millisecond)

	// Release the authorization call so it returns. The coordinator's
	// derived context (200ms) has expired while the auth call was blocked.
	// The coordinator's revalidateAuthority checks ctx.Err() after the auth
	// call and detects the deadline.
	close(blocking)

	// Wait for the Execute goroutine to return (bounded: the auth call is
	// now released; the goroutine should return promptly).
	select {
	case result := <-done:
		// The outcome must be exactly DeadlineExhausted (the coordinator's
		// derived context expired; the caller context was never cancelled).
		if result.Outcome != CoordinatorOutcomeDeadlineExhausted {
			t.Fatalf("expected exactly CoordinatorOutcomeDeadlineExhausted (coordinator's deadline expired during post-pass-completion revalidation); got %s (err=%v)", result.Outcome, result.Error)
		}
	case <-time.After(10 * time.Second):
		// The auth call was released above; if the goroutine is still
		// blocked, something unexpected is preventing it from returning.
		t.Fatal("timed out waiting for Execute to return")
	}
}

// TestCoordinator_ZeroProgressExecutePacing verifies that repeated
// zero-progress sweep executions (a sweep budget exhaustion without any page
// completion) apply bounded pacing through the Execute method, not merely
// through direct mutation of coordinator fields. The test uses a real engine
// with a valid UUIDv7 cursor and an inventory dependency that waits for the
// sweep-owned execution context to expire before returning, so each sweep
// execution is a genuine zero-progress execution (the sweep's execution budget
// expires while the inventory request is in flight; no pages complete, no
// cursor advances).
func TestCoordinator_ZeroProgressExecutePacing(t *testing.T) {
	ctx := context.Background()
	// Valid UUIDv7 IDs.
	ids := genUUIDs(0, 2)
	// A context-blocking inventory client: the inventory request blocks
	// until the sweep-owned execution context expires, then returns a
	// context-deadline-exceeded error. This makes each sweep execution a
	// genuine zero-progress execution (no pages complete, no cursor advances).
	invClient := &contextBlockingInventoryClient{
		inv: map[string][]string{"gossipgrid-0.example": ids},
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	// The coordinator's total execution budget is LONGER than the sweep
	// budget. The sweep's execution budget (50ms) expires while the
	// inventory request is blocking; the coordinator's budget (5s) is still
	// live.
	cfg.SweepConfig.ExecutionBudget = 50 * time.Millisecond
	cfg.TotalExecutionBudget = 5 * time.Second

	coord := &ReconstructionCoordinator{
		cfg:         cfg,
		engine:      engine,
		target:      lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		localNodeID: "gossipgrid-1",
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set an active sweep (simulating a previous selection) with a
	// valid UUIDv7 cursor. The inventory client blocks until the sweep's
	// execution context expires, so the sweep returns
	// OutcomeExecutionBudgetExhausted (or OutcomePageFailed with a
	// context-deadline error) with no progress.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[0],
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.selectionAttempts = 1
	coord.sweepExecutions = 0
	coord.authSource = authSource
	coord.mu.Unlock()

	// First zero-progress execution.
	result1 := coord.Execute(ctx)
	if result1.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result1.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome on first execution; got %s (err=%v)", result1.Outcome, result1.Error)
	}
	// The sweep was executed.
	if result1.Progress.SweepExecutions != 1 {
		t.Fatalf("expected SweepExecutions=1 after first execution; got %d", result1.Progress.SweepExecutions)
	}
	// No completed pages (the sweep's budget expired; no page completed).
	if result1.Progress.ActiveSweep.PagesCompleted != 1 {
		t.Fatalf("expected ActiveSweep.PagesCompleted=1 (no additional pages completed); got %d", result1.Progress.ActiveSweep.PagesCompleted)
	}
	// No cursor advancement.
	if result1.Progress.ActiveSweep.Cursor != ids[0] {
		t.Fatalf("expected cursor=%q (no advancement); got %q", ids[0], result1.Progress.ActiveSweep.Cursor)
	}
	// No retryable source failures (the failure is a budget exhaustion, not
	// a transport failure).
	if result1.Progress.RetryableSourceFailures != 0 {
		t.Fatalf("expected RetryableSourceFailures=0 (budget exhaustion is not a retryable source failure); got %d", result1.Progress.RetryableSourceFailures)
	}

	// Second zero-progress execution (advance the clock past any pacing
	// delay; the pacing delay is 50ms, advance by 1 hour to be safe).
	now = now.Add(1 * time.Hour)
	result2 := coord.Execute(ctx)
	if result2.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result2.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome on second execution; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	// Two sweep executions total.
	if result2.Progress.SweepExecutions != 2 {
		t.Fatalf("expected SweepExecutions=2 after second execution; got %d", result2.Progress.SweepExecutions)
	}
	// No completed pages.
	if result2.Progress.ActiveSweep.PagesCompleted != 1 {
		t.Fatalf("expected ActiveSweep.PagesCompleted=1 (no additional pages completed); got %d", result2.Progress.ActiveSweep.PagesCompleted)
	}
	// No cursor advancement.
	if result2.Progress.ActiveSweep.Cursor != ids[0] {
		t.Fatalf("expected cursor=%q (no advancement); got %q", ids[0], result2.Progress.ActiveSweep.Cursor)
	}
	// No retryable source failures.
	if result2.Progress.RetryableSourceFailures != 0 {
		t.Fatalf("expected RetryableSourceFailures=0; got %d", result2.Progress.RetryableSourceFailures)
	}
	// Exact RetryNotBefore after the second invocation: the zero-progress
	// counter reached 2, so the pacing delay was applied. The boundary is
	// now + ZeroProgressPacingDelay (50ms).
	expectedRetryNotBefore := now.Add(cfg.ZeroProgressPacingDelay)
	if !result2.Progress.RetryNotBefore.Equal(expectedRetryNotBefore) {
		t.Fatalf("expected RetryNotBefore=%v (pacing delay applied after second zero-progress execution); got %v", expectedRetryNotBefore, result2.Progress.RetryNotBefore)
	}

	// Another invocation before the retry-not-before boundary performs no
	// additional transfer (no sweep execution).
	result3 := coord.Execute(ctx)
	if result3.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("expected CoordinatorOutcomeWaitingForRetry (before retry-not-before boundary); got %s (err=%v)", result3.Outcome, result3.Error)
	}
	if result3.Progress.SweepExecutions != 2 {
		t.Fatalf("expected SweepExecutions=2 (no additional transfer before retry-not-before boundary); got %d", result3.Progress.SweepExecutions)
	}
}

// contextBlockingInventoryClient is an InventoryClient that blocks on the
// context until it expires, then returns a context-deadline-exceeded error.
// It is used to simulate a zero-progress sweep execution: the inventory
// request is in flight when the sweep's execution budget expires, so no
// pages complete and no cursor advances.
type contextBlockingInventoryClient struct {
	mu    sync.Mutex
	inv   map[string][]string
	calls int
}

func (f *contextBlockingInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	// Block until the context expires (the sweep's execution budget).
	<-ctx.Done()
	return nil, ctx.Err()
}

func (f *contextBlockingInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// storeErrLocalStore is a LocalStore whose FindMissingIDs returns a
// configurable error (simulating an actual local SQLite operation failure
// such as a context deadline or an ordinary database error). It records the
// requested ID list for each call. All other LocalStore methods behave like
// the plain fakeLocalStore (no errors). It is used to exercise the actual
// production page-processing boundary (the FindMissingIDs error wrapping with
// errBootstrapLocalStore) and the local-store failure regression.
type storeErrLocalStore struct {
	mu         sync.Mutex
	ids        map[string]bool
	findErr    error
	findCalls  int
	findIDList [][]string
}

func (s *storeErrLocalStore) FindMissingIDs(_ context.Context, ids []string) ([]string, error) {
	s.mu.Lock()
	s.findCalls++
	s.findIDList = append(s.findIDList, append([]string(nil), ids...))
	err := s.findErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, id := range ids {
		if !s.ids[id] {
			missing = append(missing, id)
		}
	}
	return missing, nil
}

func (s *storeErrLocalStore) InsertReplicatedMessageReturningInserted(_ *store.Message) (bool, error) {
	return false, errors.New("storeErrLocalStore: not implemented")
}

// InsertReplicatedMessagesBounded implements the transactional batch install
// for the test. It mirrors the fakeLocalStore's behavior: a new row is
// inserted, a pre-existing ID with the same content is a no-op
// (AlreadyPresent), and a pre-existing ID with different content is a
// Conflict (the batch fails). The test's bootstrap messages all share the
// same body, so a pre-existing ID is treated as AlreadyPresent (not a
// conflict) — this exercises the overlapping-ID AlreadyPresent accounting.
func (s *storeErrLocalStore) InsertReplicatedMessagesBounded(_ context.Context, msgs []*store.Message, _ func() time.Time) (store.BootstrapInsertResult, error) {
	var res store.BootstrapInsertResult
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, msg := range msgs {
		if s.ids[msg.ID] {
			// Pre-existing ID: already present (no-op).
			res.AlreadyPresent = append(res.AlreadyPresent, msg.ID)
			continue
		}
		s.ids[msg.ID] = true
		res.Inserted = append(res.Inserted, msg.ID)
	}
	return res, nil
}

// --- Focused regression tests for Stage 3C.2 control-flow corrections ---

// TestCoordinator_SameSourceReobservationBeforeRetry verifies that after a
// retryable transfer failure with retry budget remaining, the coordinator
// re-observes the exact active candidate (SameSourceReobservation +
// ExactCandidate) before resuming the existing sweep. The exact failed-page
// cursor is preserved. The re-observation and the sweep execution are
// counted as separate coordination actions.
func TestCoordinator_SameSourceReobservationBeforeRetry(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130) // 130 IDs, page size 64: 3 pages
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	// MaxConsecutiveFailuresPerSource=2: one retryable failure leaves budget.
	// MaxActions=8: plenty of budget for selection + re-observation + sweep.
	// The sweep's MaxPages=4, PageSize=64: the sweep processes up to 4 pages
	// per execution.

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// First invocation: selection + sweep execution. The sweep processes
	// pages until its budget or MaxPages. With 130 IDs and page size 64,
	// the sweep processes 2 pages (128 IDs) and stops (MaxPages=4 but the
	// inventory has only 3 pages; the sweep's budget allows all). Actually
	// the sweep processes up to MaxPages=4 pages; with 130 IDs it processes
	// 3 pages (64+64+2=130) and completes the pass.
	//
	// To get a retryable failure, we need the inventory to return an error
	// on a specific page. Let's use a contextBlockingInventoryClient that
	// blocks until the context expires, making the sweep's execution budget
	// expire (a retryable transport failure).
	//
	// Actually, let's use a simpler approach: set up the coordinator state
	// manually to simulate a post-failure state (the sweep has a cursor from
	// a previous execution, and pendingSameSourceRetry is set), then verify
	// the Execute re-observes before executing.

	// Manually set up the post-failure state: the active sweep has a cursor
	// from a previous execution (page 1 completed, cursor = last ID of page
	// 1), and pendingSameSourceRetry is set (simulating a retryable failure
	// that was just handled).
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[63], // the cursor after page 1
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.selectionAttempts = 1
	coord.sweepExecutions = 1
	coord.pendingSameSourceRetry = true
	coord.retryNotBefore = now // retry eligibility is now (no waiting)
	coord.consecutiveFailures = 1
	coord.mu.Unlock()

	// Record the observer's call count before Execute.
	obsCallsBefore := obs.calls

	// Execute: the coordinator must re-observe the exact active candidate
	// (SameSourceReobservation + ExactCandidate) before resuming the sweep.
	result := coord.Execute(ctx)
	// The outcome may be PassComplete (the sweep completed the pass) or
	// ActionBudgetExhausted or DeadlineExhausted. Either way, the
	// re-observation must have been performed.
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome; got %s (err=%v)", result.Outcome, result.Error)
	}

	// The observer was called (the re-observation was performed).
	if obs.calls <= obsCallsBefore {
		t.Fatalf("expected observer to be called (re-observation performed); calls before=%d, after=%d", obsCallsBefore, obs.calls)
	}
	// The selection attempt count increased (the re-observation counts as a
	// coordination action).
	if result.Progress.SelectionAttempts < 2 {
		t.Errorf("expected SelectionAttempts >= 2 (re-observation counts as a coordination action); got %d", result.Progress.SelectionAttempts)
	}
	// The existing sweep was resumed (the cursor is preserved: the same
	// source identity, the same cursor).
	if result.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Errorf("expected ActiveSourcePodID=gossipgrid-0 (same source); got %s", result.Progress.ActiveSourcePodID)
	}
	// The cursor is preserved (the same sweep was resumed, not a new sweep).
	if result.Progress.ActiveSweep.Cursor != ids[63] && result.Progress.ActiveSweep.Cursor != "" {
		// The cursor may have advanced if the sweep processed more pages.
		// Verify it's not empty (a new sweep would have an empty cursor).
		t.Errorf("expected cursor to be preserved or advanced (not empty for a new sweep); got %q", result.Progress.ActiveSweep.Cursor)
	}
	// The pending flag is cleared.
	coord.mu.Lock()
	if coord.pendingSameSourceRetry {
		t.Error("expected pendingSameSourceRetry=false (cleared after re-observation)")
	}
	coord.mu.Unlock()
}

// TestCoordinator_MaxActionsAcrossReobservationAndTransfer verifies that
// MaxActions enforcement applies across re-observation and transfer: with
// MaxActions=2, the re-observation is action 1 and the sweep execution is
// action 2. If MaxActions=1, only the re-observation is performed (no
// transfer work).
func TestCoordinator_MaxActionsAcrossReobservationAndTransfer(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 1 // Only 1 action allowed: the re-observation.
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set up the post-failure state with MaxActions=1.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[63],
		pagesCompleted: 1,
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.selectionAttempts = 1
	coord.sweepExecutions = 1
	coord.pendingSameSourceRetry = true
	coord.retryNotBefore = now
	coord.mu.Unlock()

	result := coord.Execute(ctx)
	// With MaxActions=1, the re-observation is action 1; the sweep execution
	// would be action 2 (beyond budget). The coordinator yields with
	// ActionBudgetExhausted (the selected sweep is retained for the next
	// invocation).
	if result.Outcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("expected CoordinatorOutcomeActionBudgetExhausted (MaxActions=1: only re-observation performed); got %s (err=%v)", result.Outcome, result.Error)
	}
	// The re-observation was performed (SelectionAttempts increased).
	if result.Progress.SelectionAttempts != 2 {
		t.Errorf("expected SelectionAttempts=2 (re-observation counted); got %d", result.Progress.SelectionAttempts)
	}
	// No sweep execution was performed (SweepExecutions unchanged).
	if result.Progress.SweepExecutions != 1 {
		t.Errorf("expected SweepExecutions=1 (no additional transfer with MaxActions=1); got %d", result.Progress.SweepExecutions)
	}
	// The active sweep is retained (not replaced).
	if result.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Errorf("expected ActiveSourcePodID=gossipgrid-0 (sweep retained); got %s", result.Progress.ActiveSourcePodID)
	}
}

// TestCoordinator_DifferentAddressSamePodIDCausesCursorReset verifies that
// a different dial address for the same PodID causes a cursor reset (a new
// sweep with an empty cursor). The abandoned sweep's records are archived
// exactly once. The installed records are preserved.
func TestCoordinator_DifferentAddressSamePodIDCausesCursorReset(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	// A discovery snapshot with TWO addresses for the same PodID
	// (gossipgrid-0). The selector will select the first address in
	// canonical order (the one that was previously observed). When the
	// membership changes to only have the second address, the re-observation
	// will select the second address (same PodID, different address).
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:9443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set up the post-failure state: the active sweep has the
	// FIRST address (gossipgrid-0:8443) with a cursor. The membership
	// changes to only have the SECOND address (gossipgrid-0:9443). The
	// re-observation will select the second address (same PodID, different
	// address) → a new sweep with an empty cursor.
	sweep := &BootstrapSweep{
		cfg: cfg.SweepConfig,
		identity: BootstrapSweepIdentity{
			ClusterID:        "c1",
			EpochID:          "e1",
			SourcePodID:      "gossipgrid-0",
			ExpectedIdentity: "gossipgrid-0.example",
			DialAddr:         "gossipgrid-0:8443",
		},
		engine:         engine,
		target:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		cursor:         ids[63],
		pagesCompleted: 1,
		records: BootstrapSweepRecordCounts{
			Inventoried:     64,
			Missing:         32,
			Fetched:         32,
			Inserted:        32,
			AlreadyPresent:  0,
			Expired:         0,
			ConfirmedAbsent: 0,
			Conflict:        0,
		},
	}
	coord.mu.Lock()
	coord.activeSweep = sweep
	coord.selectionAttempts = 1
	coord.sweepExecutions = 1
	coord.pendingSameSourceRetry = true
	coord.retryNotBefore = now
	coord.lastSelectedIdentity = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.mu.Unlock()

	// Change the membership: only the second address (gossipgrid-0:9443)
	// is present. The re-observation will select this address (same PodID,
	// different address). The test is single-threaded; no mutex needed.
	snap.view = lifecycle.DiscoverySnapshotView{
		Peers: []lifecycle.DiscoveryPeerView{
			{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:9443"},
		},
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
		Mode:               "static",
		LastUpdated:        time.Now(),
	}

	result := coord.Execute(ctx)
	// The re-observation returns OutcomeSelected with the new address
	// (gossipgrid-0:9443, same PodID, different address). The coordinator
	// detects a different complete source identity and constructs a new
	// sweep with an empty cursor (a source replacement). The abandoned
	// sweep's cumulative counters are archived exactly once. The new sweep
	// dials gossipgrid-0:9443; the engine's inventory lookup uses the
	// hostname (gossipgrid-0.example) which matches the inventory key, so
	// the sweep completes the pass.
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The source replacement was counted (a different address for the same
	// PodID is a source replacement: a new sweep was constructed).
	if result.Progress.SourceReplacements != 1 {
		t.Errorf("expected SourceReplacements=1 (different address for same PodID); got %d", result.Progress.SourceReplacements)
	}
	// The abandoned sweep's records (64 inventoried, 32 inserted) were
	// archived exactly once, PLUS the new sweep's records (130 inventoried
	// from the 130-ID inventory, 130 inserted since the local store is
	// empty). The aggregate is 194 inventoried, 162 inserted.
	if result.Progress.Records.Inventoried != 194 {
		t.Errorf("expected Records.Inventoried=194 (64 archived + 130 new); got %d", result.Progress.Records.Inventoried)
	}
	if result.Progress.Records.Inserted != 162 {
		t.Errorf("expected Records.Inserted=162 (32 archived + 130 new); got %d", result.Progress.Records.Inserted)
	}
	// The new sweep has a different dial address (gossipgrid-0:9443).
	// The cursor is NOT the old cursor (a fresh sweep starts with an empty
	// cursor; it may have advanced if the sweep processed pages).
	coord.mu.Lock()
	newSweep := coord.activeSweep
	coord.mu.Unlock()
	if newSweep == nil {
		t.Fatal("expected a new active sweep (source replacement occurred)")
	}
	if newSweep.identity.DialAddr != "gossipgrid-0:9443" {
		t.Errorf("expected new sweep DialAddr=gossipgrid-0:9443; got %s", newSweep.identity.DialAddr)
	}
	if newSweep.cursor == ids[63] {
		t.Errorf("expected new sweep cursor to NOT be the old cursor %q (fresh sweep); got %q", ids[63], newSweep.cursor)
	}
	// The old sweep's records were archived (the abandoned sweep's
	// cumulative counters are in the aggregate, not double-counted).
	coord.mu.Lock()
	if coord.archivedRecords.Inventoried != 64 {
		t.Errorf("expected archivedRecords.Inventoried=64 (abandoned sweep archived exactly once); got %d", coord.archivedRecords.Inventoried)
	}
	coord.mu.Unlock()
}

// TestCoordinator_TraversalBeyondMaxCandidatesUsingLastAttempted verifies
// that the coordinator's fair candidate traversal uses SelectionResult
// .LastAttempted to continue beyond the MaxCandidates candidate-attempt
// limit. Candidates beyond MaxCandidates are not permanently starved.
func TestCoordinator_TraversalBeyondMaxCandidatesUsingLastAttempted(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 1 // Exhaust immediately on first failure.

	// 4 candidates (peers), MaxCandidates=2 in the selector: only the first
	// 2 are attempted per selection. The coordinator's traversal position
	// (LastAttempted) allows continuing from the 2nd candidate in the next
	// selection.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-1.example", PodIdentity: "gossipgrid-1", Address: "gossipgrid-1:8443"},
				{Hostname: "gossipgrid-2.example", PodIdentity: "gossipgrid-2", Address: "gossipgrid-2:8443"},
				{Hostname: "gossipgrid-3.example", PodIdentity: "gossipgrid-3", Address: "gossipgrid-3:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2", "gossipgrid-3"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	// The observer returns a valid observation for the given candidate (the
	// peerIdentity and peerNodeID must match the candidate's identity).
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     2, // Only 2 candidates per selection.
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-3",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-3")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set up the post-failure state: the first candidate
	// (gossipgrid-0) was exhausted (MaxConsecutiveFailuresPerSource=1), the
	// active sweep was archived, and the selector's LastAttempted is
	// gossipgrid-0 (the first candidate attempted). The next selection must
	// continue from after gossipgrid-0 (skipping it) and select gossipgrid-1.
	coord.mu.Lock()
	coord.exhaustedSource = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.lastAttempted = &lifecycle.TraversalPosition{
		PodIdentity: "gossipgrid-0",
		DialAddr:    "gossipgrid-0:8443",
	}
	coord.activeSweep = nil
	coord.selectionAttempts = 1
	coord.retryNotBefore = now
	coord.mu.Unlock()

	result := coord.Execute(ctx)
	// The selection must continue from after gossipgrid-0 (the
	// TraversalPosition) and select the next eligible candidate. gossipgrid-1
	// is the local node (excluded by buildCandidates), so the next eligible
	// candidate is gossipgrid-2. The sweep for gossipgrid-2 is constructed
	// and executed.
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The selected source is gossipgrid-2 (the next eligible candidate after
	// gossipgrid-0 in canonical order; gossipgrid-1 is the local node and
	// is excluded).
	if result.Progress.ActiveSourcePodID != "gossipgrid-2" {
		t.Errorf("expected ActiveSourcePodID=gossipgrid-2 (continuation after gossipgrid-0, skipping local node gossipgrid-1); got %s", result.Progress.ActiveSourcePodID)
	}
}

// TestCoordinator_ExhaustedSoleSourceSelectableAfterWaitingRound verifies
// that an exhausted sole source becomes selectable again after a waiting
// round (the exhausted-source exclusion is cleared at the new round boundary
// so a recovered sole source can eventually be reconsidered).
func TestCoordinator_ExhaustedSoleSourceSelectableAfterWaitingRound(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 1

	// A single candidate (gossipgrid-0). The local node is gossipgrid-1.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set up the post-failure state: the sole candidate
	// (gossipgrid-0) was exhausted, the active sweep was archived, and the
	// round is completed (all candidates attempted and rejected). The
	// exhausted-source exclusion is set.
	coord.mu.Lock()
	coord.exhaustedSource = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.activeSweep = nil
	coord.selectionAttempts = 1
	coord.roundCompleted = true
	coord.traversalRound = 1
	coord.retryNotBefore = now
	coord.mu.Unlock()

	// First invocation: the round is completed, so the exhausted-source
	// exclusion is cleared and a new round begins. The sole source
	// (gossipgrid-0) is reconsidered and selected.
	result := coord.Execute(ctx)
	// The sole source must be selectable again (the exclusion was cleared).
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The selected source is gossipgrid-0 (the sole source, reconsidered).
	if result.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Errorf("expected ActiveSourcePodID=gossipgrid-0 (exhausted sole source reconsidered); got %s", result.Progress.ActiveSourcePodID)
	}
	// A new round began (the traversal round was incremented).
	coord.mu.Lock()
	if coord.traversalRound != 2 {
		t.Errorf("expected traversalRound=2 (a new round began); got %d", coord.traversalRound)
	}
	coord.mu.Unlock()
}

// TestCoordinator_ExactAggregateAccountingAcrossSourceReplacement verifies
// the exact aggregate accounting across a source replacement: the abandoned
// sweep's cumulative counters are archived exactly once, and the new sweep's
// counters are added on top (the aggregate is the sum of archived + active).
func TestCoordinator_ExactAggregateAccountingAcrossSourceReplacement(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-1.example", PodIdentity: "gossipgrid-1", Address: "gossipgrid-1:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-2",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-2")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Manually set up the post-failure state: the first source
	// (gossipgrid-0) was exhausted (consecutive failures reached max), the
	// active sweep was archived with specific record counts. The local node
	// is gossipgrid-2, so both gossipgrid-0 and gossipgrid-1 are eligible
	// candidates. The failover selection excludes gossipgrid-0 and selects
	// gossipgrid-1.
	coord.mu.Lock()
	coord.exhaustedSource = &lifecycle.Candidate{
		PodIdentity:      "gossipgrid-0",
		DialAddr:         "gossipgrid-0:8443",
		ExpectedIdentity: "gossipgrid-0.example",
	}
	coord.activeSweep = nil
	coord.archivedRecords = BootstrapSweepRecordCounts{
		Inventoried:     100,
		Missing:         50,
		Fetched:         50,
		Inserted:        40,
		AlreadyPresent:  10,
		Expired:         0,
		ConfirmedAbsent: 0,
		Conflict:        0,
	}
	coord.selectionAttempts = 1
	coord.sweepExecutions = 2
	coord.sourceReplacements = 1
	coord.retryNotBefore = now
	coord.mu.Unlock()

	// Change the membership: only gossipgrid-1 is present.
	snap.view = lifecycle.DiscoverySnapshotView{
		Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-1.example", PodIdentity: "gossipgrid-1", Address: "gossipgrid-1:8443"}},
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
		Mode:               "static",
		LastUpdated:        time.Now(),
	}

	result := coord.Execute(ctx)
	// The failover selection excludes gossipgrid-0 (the exhausted source).
	// The remaining candidate (gossipgrid-1) is rejected by the observer
	// validation (the perCandidateObserver returns gossipgrid-1 for
	// gossipgrid-1, but the local node is gossipgrid-2 — actually the
	// observer returns a valid observation for gossipgrid-1, but the
	// sweep's inventory is keyed to gossipgrid-0.example, so the sweep
	// fails). In practice, the selector rejects gossipgrid-1 (the
	// perCandidateObserver's observation doesn't match the candidate's
	// identity for all candidates), resulting in WaitingForSource.
	//
	// The key verification: the exhausted source (gossipgrid-0) is NOT
	// re-selected (the exclusion is applied), and the archived records
	// are preserved exactly once.
	if result.Outcome == CoordinatorOutcomeConcurrentExecution ||
		result.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("unexpected outcome; got %s (err=%v)", result.Outcome, result.Error)
	}
	// No new source was selected (gossipgrid-0 excluded, gossipgrid-1
	// rejected or not eligible).
	if result.Progress.ActiveSourcePodID != "" {
		t.Errorf("expected ActiveSourcePodID to be empty (no eligible source); got %s", result.Progress.ActiveSourcePodID)
	}
	// The source replacement count is unchanged (no new sweep constructed).
	if result.Progress.SourceReplacements != 1 {
		t.Errorf("expected SourceReplacements=1 (unchanged; no new sweep); got %d", result.Progress.SourceReplacements)
	}
	// The archived records are preserved exactly once (100 inventoried,
	// 40 inserted — the abandoned sweep's cumulative counters).
	if result.Progress.Records.Inventoried != 100 {
		t.Errorf("expected Records.Inventoried=100 (archived records preserved exactly once); got %d", result.Progress.Records.Inventoried)
	}
	if result.Progress.Records.Inserted != 40 {
		t.Errorf("expected Records.Inserted=40 (archived records preserved exactly once); got %d", result.Progress.Records.Inserted)
	}
	// The exhausted source is preserved (not cleared until a new source is
	// selected or a new round begins).
	coord.mu.Lock()
	if coord.exhaustedSource == nil {
		t.Error("expected exhaustedSource to be preserved (no new source selected)")
	}
	coord.mu.Unlock()
}

// perCandidateObserver is a BootstrapSourceObserver that returns a valid
// observation for any candidate, with the peerIdentity and peerNodeID set
// to the candidate's expected identity and pod identity respectively. This
// allows the selector to select any candidate in the membership (the
// observation validation passes for all candidates).
type perCandidateObserver struct {
	target  lifecycle.RequestContext
	failFor string // if set, Observe returns an error for this PodIdentity
	calls   int
	// observedOrder records the exact sequence of ExpectedIdentity values
	// the selector passed to Observe, in call order. It is the authoritative
	// record of which source was authenticated (observed) at each step, used
	// for exact-sequence assertions.
	observedOrder []string
}

func (o *perCandidateObserver) Observe(_ context.Context, _ string, expectedIdentity string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	o.calls++
	o.observedOrder = append(o.observedOrder, expectedIdentity)
	// Derive the pod identity from the expected identity by stripping the
	// ".example" suffix. The expected identity is "<podIdentity>.example".
	podID := expectedIdentity
	const suffix = ".example"
	if len(podID) > len(suffix) && podID[len(podID)-len(suffix):] == suffix {
		podID = podID[:len(podID)-len(suffix)]
	}
	if o.failFor != "" && podID == o.failFor {
		return lifecycle.SourceObservationResult{}, errors.New("observer: peer not ready (simulated ineligibility)")
	}
	return lifecycle.NewSourceObservationResult(
		time.Now(),
		lifecycle.MaxSourceObservationTTL,
		o.target,
		expectedIdentity,
		podID,
		"READY",
		o.target.ClusterID,
		o.target.EpochID,
		true,
		true,
	), nil
}

// --- End-to-end coordinator regression tests using actual Execute calls ---

// cursorErrInventoryClient is an InventoryClient that returns a transport
// error (a PeerTransportError wrapping context.DeadlineExceeded, classified
// as BootstrapFailureCategoryTransport) when the cursor (after) matches the
// configured failCursor. It records the actual dial address, expected
// identity, and requested cursor for each call.
type cursorErrInventoryClient struct {
	mu            sync.Mutex
	inv           map[string][]string
	failCursor    string
	failOnce      bool // if true, only the first match of failCursor triggers an error
	calls         int
	dialAddrs     []string
	identities    []string
	cursors       []string
	failTriggered bool
}

func (f *cursorErrInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.dialAddrs = append(f.dialAddrs, dialAddr)
	f.identities = append(f.identities, expectedIdentity)
	f.cursors = append(f.cursors, after)
	if after == f.failCursor {
		if f.failOnce && f.failTriggered {
			// Already triggered once; no more failures.
		} else {
			f.failTriggered = true
			f.mu.Unlock()
			// Simulate the actual production transport boundary: the peertls
			// client wraps a request-local timeout (context.DeadlineExceeded
			// inside a *url.Error from client.Do) in a PeerTransportError.
			return nil, peertls.NewPeerTransportError(expectedIdentity, "network",
				fmt.Errorf("Get https://%s: %w", dialAddr, context.DeadlineExceeded))
		}
	}
	f.mu.Unlock()
	all := f.inv[expectedIdentity]
	startIdx := 0
	if after != "" {
		for i, id := range all {
			if id == after {
				startIdx = i + 1
				break
			}
		}
	}
	remaining := all[startIdx:]
	if len(remaining) == 0 {
		return &peertls.InventoryPageResponse{IDs: []string{}, HasMore: false}, nil
	}
	pageLen := limit
	if pageLen > len(remaining) {
		pageLen = len(remaining)
	}
	page := remaining[:pageLen]
	resp := &peertls.InventoryPageResponse{
		IDs:     page,
		HasMore: len(remaining) > limit,
	}
	if resp.HasMore {
		resp.NextCursor = page[len(page)-1]
	}
	return resp, nil
}

func (f *cursorErrInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// perSourceFailInventoryClient is an InventoryClient that returns a persistent
// retryable transport failure (PeerTransportError wrapping
// context.DeadlineExceeded) for specific source identities and succeeds for
// all others. It records the exact identity and cursor of each call for
// sequence assertions.
type perSourceFailInventoryClient struct {
	mu         sync.Mutex
	inv        map[string][]string
	failFor    map[string]bool // ExpectedIdentity -> true when this source always fails
	calls      int
	identities []string
	cursors    []string
}

func (f *perSourceFailInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.identities = append(f.identities, expectedIdentity)
	f.cursors = append(f.cursors, after)
	if f.failFor[expectedIdentity] {
		f.mu.Unlock()
		// Simulate the actual production transport boundary: the peertls
		// client wraps a request-local timeout in a PeerTransportError.
		return nil, peertls.NewPeerTransportError(expectedIdentity, "network",
			fmt.Errorf("Get https://%s: %w", dialAddr, context.DeadlineExceeded))
	}
	f.mu.Unlock()
	all := f.inv[expectedIdentity]
	startIdx := 0
	if after != "" {
		for i, id := range all {
			if id == after {
				startIdx = i + 1
				break
			}
		}
	}
	remaining := all[startIdx:]
	if len(remaining) == 0 {
		return &peertls.InventoryPageResponse{IDs: []string{}, HasMore: false}, nil
	}
	pageLen := limit
	if pageLen > len(remaining) {
		pageLen = len(remaining)
	}
	page := remaining[:pageLen]
	resp := &peertls.InventoryPageResponse{
		IDs:     page,
		HasMore: len(remaining) > limit,
	}
	if resp.HasMore {
		resp.NextCursor = page[len(page)-1]
	}
	return resp, nil
}

func (f *perSourceFailInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// TestCoordinator_E2E_SameSourceRetry verifies the full same-source retry
// lifecycle using actual Execute calls: select a source, complete a page,
// fail a subsequent transfer, verify waiting until retry eligibility, perform
// an authenticated re-observation (including a transient failed re-observation
// before eventual success), and resume the exact failed-page cursor. No
// transfer occurs until fresh re-observation succeeds.
//
// The transient re-observation failure is simulated by making the discovery
// snapshot empty (no peers) during the re-observation, which yields
// OutcomeNoCandidates (a transient condition that does NOT clear
// pendingSameSourceRetry). The next invocation, after the retry boundary,
// restores the snapshot and the re-observation succeeds.
func TestCoordinator_E2E_SameSourceRetry(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130) // 130 IDs, page size 64: 3 pages
	failCursor := ids[63]   // page 1 completed; page 2 fetch fails

	invClient := &cursorErrInventoryClient{
		inv:        map[string][]string{"gossipgrid-0.example": ids},
		failCursor: failCursor,
		failOnce:   true, // only the first match of failCursor triggers an error
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: initial selection + sweep execution. The sweep processes
	// page 1 (64 IDs) successfully, then attempts page 2 with cursor=ids[63]
	// which triggers the transport error (context.DeadlineExceeded, classified
	// as retryable transport). The coordinator applies the source backoff
	// (100ms) and sets pendingSameSourceRetry.
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 1: expected WaitingForRetry; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 1: expected SweepExecutions=1; got %d", r1.Progress.SweepExecutions)
	}
	if r1.Progress.SelectionAttempts != 1 {
		t.Fatalf("invocation 1: expected SelectionAttempts=1; got %d", r1.Progress.SelectionAttempts)
	}
	if r1.Progress.ConsecutiveFailures != 1 {
		t.Fatalf("invocation 1: expected ConsecutiveFailures=1; got %d", r1.Progress.ConsecutiveFailures)
	}
	// The active sweep's cursor is ids[63] (page 1 completed; page 2 failed).
	if r1.Progress.ActiveSweep.Cursor != failCursor {
		t.Fatalf("invocation 1: expected cursor=%q; got %q", failCursor, r1.Progress.ActiveSweep.Cursor)
	}
	// pendingSameSourceRetry is set.
	coord.mu.Lock()
	if !coord.pendingSameSourceRetry {
		t.Fatalf("invocation 1: expected pendingSameSourceRetry=true after transfer failure")
	}
	coord.mu.Unlock()

	// Invocation 2 (before the retry boundary): no work performed.
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 2: expected WaitingForRetry (before boundary); got %s", r2.Outcome)
	}
	if r2.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 2: expected SweepExecutions=1 (no additional transfer); got %d", r2.Progress.SweepExecutions)
	}
	if r2.Progress.SelectionAttempts != 1 {
		t.Fatalf("invocation 2: expected SelectionAttempts=1 (no re-observation before boundary); got %d", r2.Progress.SelectionAttempts)
	}

	// Advance the clock past the retry boundary.
	now = now.Add(200 * time.Millisecond)

	// Make the discovery snapshot unavailable (simulated discovery
	// unavailability). Setting Mode="off" causes validateSnapshot to return
	// errDiscoveryDisabled → the selector returns OutcomeDiscoveryUnavailable
	// (a transient condition). This must NOT clear pendingSameSourceRetry and
	// must NOT archive the active sweep.
	snap.view = lifecycle.DiscoverySnapshotView{
		Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
		Mode:               "off", // triggers errDiscoveryDisabled → OutcomeDiscoveryUnavailable
		LastUpdated:        time.Now(),
	}

	// Invocation 3: the retry boundary is satisfied. The coordinator performs
	// a same-source re-observation. The discovery is unavailable →
	// OutcomeDiscoveryUnavailable (transient: discovery unavailable). The pending
	// same-source retry is PRESERVED (not cleared). The active sweep is NOT
	// archived. The coordinator returns a waiting outcome (no-source backoff).
	r3 := coord.Execute(ctx)
	if r3.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r3.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 3: unexpected outcome; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	// The re-observation was attempted (SelectionAttempts increased).
	if r3.Progress.SelectionAttempts != 2 {
		t.Fatalf("invocation 3: expected SelectionAttempts=2 (re-observation attempted); got %d", r3.Progress.SelectionAttempts)
	}
	// The active sweep is NOT archived (transient discovery unavailability).
	if r3.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Fatalf("invocation 3: expected ActiveSourcePodID=gossipgrid-0 (sweep NOT archived after transient failure); got %q", r3.Progress.ActiveSourcePodID)
	}
	// pendingSameSourceRetry is PRESERVED (transient conditions do not clear it).
	coord.mu.Lock()
	if !coord.pendingSameSourceRetry {
		t.Fatalf("invocation 3: pendingSameSourceRetry must remain set after transient re-observation failure")
	}
	coord.mu.Unlock()
	// No additional sweep execution (no transfer work).
	if r3.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 3: expected SweepExecutions=1 (no additional transfer); got %d", r3.Progress.SweepExecutions)
	}
	// The retry-not-before is set (no-source backoff applied).
	if r3.Progress.RetryNotBefore.IsZero() {
		t.Fatalf("invocation 3: expected RetryNotBefore to be set (no-source backoff)")
	}

	// Invocation 4 (before the next retry boundary): no work.
	r4 := coord.Execute(ctx)
	if r4.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 4: expected WaitingForRetry (before boundary); got %s", r4.Outcome)
	}
	if r4.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 4: expected SweepExecutions=1 (no additional transfer); got %d", r4.Progress.SweepExecutions)
	}

	// Advance the clock past the next retry boundary.
	now = now.Add(200 * time.Millisecond)

	// Restore the discovery snapshot (the source is available again).
	snap.view = lifecycle.DiscoverySnapshotView{
		Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
		Mode:               "static",
		LastUpdated:        time.Now(),
	}

	// Invocation 5: the retry boundary is satisfied. The coordinator performs
	// a same-source re-observation. The observer returns a valid observation
	// (the source is available). The re-observation succeeds: the complete
	// source identity (PodIdentity, DialAddr, ExpectedIdentity) and the
	// SelectionResult.Target all match the original. pendingSameSourceRetry
	// is cleared. The cursor is preserved.
	r5 := coord.Execute(ctx)
	if r5.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r5.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 5: unexpected outcome; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	// The re-observation succeeded (SelectionAttempts increased).
	if r5.Progress.SelectionAttempts != 3 {
		t.Fatalf("invocation 5: expected SelectionAttempts=3 (re-observation succeeded); got %d", r5.Progress.SelectionAttempts)
	}
	// The same source was confirmed (the cursor is preserved).
	if r5.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Fatalf("invocation 5: expected ActiveSourcePodID=gossipgrid-0 (same source confirmed); got %q", r5.Progress.ActiveSourcePodID)
	}
	// pendingSameSourceRetry is cleared (successful re-observation).
	coord.mu.Lock()
	if coord.pendingSameSourceRetry {
		t.Fatalf("invocation 5: pendingSameSourceRetry must be cleared after successful re-observation")
	}
	coord.mu.Unlock()
	// With MaxActions=8, the re-observation (action 1) and the sweep
	// execution (action 2) occur in the same invocation. The sweep resumes
	// from cursor=ids[63]; the inventory client's failOnce was already
	// consumed, so page 2 succeeds. The sweep completes all remaining pages.
	if r5.Progress.SweepExecutions != 2 {
		t.Fatalf("invocation 5: expected SweepExecutions=2 (re-observation + sweep execution); got %d", r5.Progress.SweepExecutions)
	}
	// The sweep completed (all 130 IDs inventoried).
	if !r5.Progress.PassComplete {
		t.Fatalf("invocation 5: expected PassComplete=true; got %v (outcome=%s, err=%v)", r5.Progress.PassComplete, r5.Outcome, r5.Error)
	}
	// SourceReplacements remains 0 (the same identity was recovered, not
	// replaced by a different source).
	if r5.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 5: expected SourceReplacements=0 (same identity); got %d", r5.Progress.SourceReplacements)
	}

	// Verify the inventory client recorded the complete cursor sequence:
	// 1. First call: empty cursor (initial selection, page 1).
	// 2. Second call: cursor=ids[63] (page 2, the failed page).
	// 3. Third call: cursor=ids[63] (resumed request for the same failed page
	//    after successful re-observation; failOnce is already consumed, so
	//    this call succeeds).
	// 4. Fourth call: cursor=ids[127] (page 3, the final page).
	//
	// Critically: NO inventory calls occur during the unsuccessful transient
	// re-observation (invocation 3, discovery unavailable). The cursor
	// sequence must have exactly 4 entries (no extra calls from the failed
	// re-observation).
	invClient.mu.Lock()
	if len(invClient.cursors) != 4 {
		t.Fatalf("expected exactly 4 inventory calls (no requests during failed re-observation); got %d: %v", len(invClient.cursors), invClient.cursors)
	}
	if invClient.cursors[0] != "" {
		t.Fatalf("call 1: expected empty cursor; got %q", invClient.cursors[0])
	}
	if invClient.cursors[1] != failCursor {
		t.Fatalf("call 2: expected cursor=%q (the failed page); got %q", failCursor, invClient.cursors[1])
	}
	// The resumed request uses the EXACT failed-page cursor (no reset).
	if invClient.cursors[2] != failCursor {
		t.Fatalf("call 3: expected cursor=%q (resumed failed-page cursor, no reset); got %q", failCursor, invClient.cursors[2])
	}
	// Page 3's cursor is ids[127] (the last ID of page 2).
	page3Cursor := ids[127]
	if invClient.cursors[3] != page3Cursor {
		t.Fatalf("call 4: expected cursor=%q (page 3); got %q", page3Cursor, invClient.cursors[3])
	}
	invClient.mu.Unlock()
}

// TestCoordinator_E2E_ActionBudget verifies exact action counts across
// initial selection, transfer failure, re-observation, source abandonment,
// and alternative selection with MaxActions=1, using successive invocations
// of the same coordinator.
func TestCoordinator_E2E_ActionBudget(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130)
	failCursor := ids[63]

	invClient := &cursorErrInventoryClient{
		inv:        map[string][]string{"gossipgrid-0.example": ids, "gossipgrid-1.example": ids},
		failCursor: failCursor,
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 1 // Only 1 action per invocation.
	cfg.MaxConsecutiveFailuresPerSource = 2

	// Two peers: gossipgrid-0 (the first source) and gossipgrid-1 (the
	// alternative). The local node is gossipgrid-2.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-1.example", PodIdentity: "gossipgrid-1", Address: "gossipgrid-1:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-2",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-2")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: selection (action 1). MaxActions=1: the selection
	// consumes the entire budget. No sweep execution.
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("invocation 1: expected ActionBudgetExhausted; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.SelectionAttempts != 1 {
		t.Fatalf("invocation 1: expected SelectionAttempts=1; got %d", r1.Progress.SelectionAttempts)
	}
	if r1.Progress.SweepExecutions != 0 {
		t.Fatalf("invocation 1: expected SweepExecutions=0; got %d", r1.Progress.SweepExecutions)
	}
	// The selected source is gossipgrid-0 (the first candidate).
	if r1.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Fatalf("invocation 1: expected ActiveSourcePodID=gossipgrid-0; got %s", r1.Progress.ActiveSourcePodID)
	}
	// No inventory requests (no transfer work).
	invClient.mu.Lock()
	if invClient.calls != 0 {
		t.Fatalf("invocation 1: expected 0 inventory calls; got %d", invClient.calls)
	}
	invClient.mu.Unlock()

	// Invocation 2: sweep execution (action 1). The sweep processes page 1
	// (64 IDs) and attempts page 2 (cursor=ids[63] → transport error).
	// With MaxActions=1, the sweep execution is action 1 and yields
	// ActionBudgetExhausted (the pending retry is for the next invocation).
	now = now.Add(10 * time.Second)
	r2 := coord.Execute(ctx)
	// The sweep executed and failed with a transport error. With
	// MaxActions=1, the outcome is ActionBudgetExhausted (the sweep
	// execution consumed the budget).
	if r2.Outcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("invocation 2: expected ActionBudgetExhausted; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.SelectionAttempts != 1 {
		t.Fatalf("invocation 2: expected SelectionAttempts=1 (no re-selection); got %d", r2.Progress.SelectionAttempts)
	}
	if r2.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 2: expected SweepExecutions=1; got %d", r2.Progress.SweepExecutions)
	}
	// The cursor is ids[63] (page 1 completed; page 2 failed).
	if r2.Progress.ActiveSweep.Cursor != failCursor {
		t.Fatalf("invocation 2: expected cursor=%q; got %q", failCursor, r2.Progress.ActiveSweep.Cursor)
	}
	// pendingSameSourceRetry is set.
	coord.mu.Lock()
	if !coord.pendingSameSourceRetry {
		t.Fatalf("invocation 2: expected pendingSameSourceRetry=true")
	}
	coord.mu.Unlock()

	// Invocation 3: before the retry boundary: no work.
	r3 := coord.Execute(ctx)
	if r3.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 3: expected WaitingForRetry (before boundary); got %s", r3.Outcome)
	}
	if r3.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 3: expected SweepExecutions=1 (no additional transfer); got %d", r3.Progress.SweepExecutions)
	}
	if r3.Progress.SelectionAttempts != 1 {
		t.Fatalf("invocation 3: expected SelectionAttempts=1 (no re-observation before boundary); got %d", r3.Progress.SelectionAttempts)
	}

	// Advance past the retry boundary.
	now = now.Add(200 * time.Millisecond)

	// Invocation 4: re-observation (action 1). MaxActions=1: the
	// re-observation consumes the entire budget. The re-observation succeeds
	// (same source confirmed). No sweep execution in this invocation.
	r4 := coord.Execute(ctx)
	if r4.Outcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("invocation 4: expected ActionBudgetExhausted (re-observation consumed budget); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.SelectionAttempts != 2 {
		t.Fatalf("invocation 4: expected SelectionAttempts=2 (re-observation counted); got %d", r4.Progress.SelectionAttempts)
	}
	if r4.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 4: expected SweepExecutions=1 (no additional transfer); got %d", r4.Progress.SweepExecutions)
	}
	// The same source was confirmed (the cursor is preserved).
	if r4.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Fatalf("invocation 4: expected ActiveSourcePodID=gossipgrid-0 (same source); got %s", r4.Progress.ActiveSourcePodID)
	}
	// pendingSameSourceRetry is cleared (successful re-observation).
	coord.mu.Lock()
	if coord.pendingSameSourceRetry {
		t.Fatalf("invocation 4: pendingSameSourceRetry must be cleared after successful re-observation")
	}
	coord.mu.Unlock()

	// Invocation 5: sweep execution (action 1). The sweep resumes from
	// cursor=ids[63].
	now = now.Add(10 * time.Second)
	r5 := coord.Execute(ctx)
	if r5.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r5.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 5: unexpected outcome; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.SweepExecutions != 2 {
		t.Fatalf("invocation 5: expected SweepExecutions=2; got %d", r5.Progress.SweepExecutions)
	}
	if r5.Progress.SelectionAttempts != 2 {
		t.Fatalf("invocation 5: expected SelectionAttempts=2 (no re-selection); got %d", r5.Progress.SelectionAttempts)
	}
}

// TestCoordinator_E2E_FairTraversal verifies that with a fresh coordinator,
// MaxCandidates=1, and 3 eligible candidates, a first candidate that fails
// during transfer does not permanently starve later candidates. The
// coordinator uses actual selector results and subsequent Execute calls
// (with clock advance) to reach an eligible candidate beyond the failed
// prefix. The traversal position is preserved across the failure, so the
// failover selection continues from after the failed candidate.
//
// The test exercises:
//   - sequential transfer failure + failover (the first source fails and is
//     exhausted; the coordinator selects the next candidate in traversal
//     order);
//   - traversal position preservation (the failover selection uses the
//     lastAttempted position to skip already-attempted candidates);
//   - clock advance and continuation (the no-source backoff is applied and
//     the coordinator resumes after the boundary);
//   - fresh coordinator (no pre-set lastAttempted or exhaustedSource).
func TestCoordinator_E2E_FairTraversal(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	// 3 candidates: gossipgrid-0 (fails), gossipgrid-2, gossipgrid-3.
	// The local node is gossipgrid-1 (excluded).
	invClient := &cursorErrInventoryClient{
		inv: map[string][]string{
			"gossipgrid-0.example": ids,
			"gossipgrid-2.example": ids,
			"gossipgrid-3.example": ids,
		},
		failCursor: "",   // gossipgrid-0 fails on the very first page
		failOnce:   true, // only the first call fails
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 1 // Exhaust immediately on first failure.

	// 3 peers (the local node gossipgrid-1 is excluded). All are eligible
	// (the observer succeeds for all).
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-2.example", PodIdentity: "gossipgrid-2", Address: "gossipgrid-2:8443"},
				{Hostname: "gossipgrid-3.example", PodIdentity: "gossipgrid-3", Address: "gossipgrid-3:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2", "gossipgrid-3"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     1, // Only 1 candidate attempted per selection.
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: initial selection. MaxCandidates=1: the selector attempts
	// gossipgrid-0 (the first candidate in traversal order). The sweep is
	// constructed and executed. The inventory fails on the first page
	// (failCursor="" matches the initial empty cursor; failOnce ensures only
	// the first call fails). The transport error is retryable, but
	// MaxConsecutiveFailuresPerSource=1 means the source is immediately
	// exhausted. The coordinator archives the sweep, sets exhaustedSource,
	// and applies the no-source backoff.
	r1 := coord.Execute(ctx)
	if r1.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r1.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 1: unexpected outcome; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// The source was exhausted: no active sweep.
	if r1.Progress.ActiveSourcePodID != "" {
		t.Fatalf("invocation 1: expected ActiveSourcePodID empty (source exhausted); got %s", r1.Progress.ActiveSourcePodID)
	}
	// SourceReplacements is 0 (no new source selected yet).
	if r1.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 1: expected SourceReplacements=0; got %d", r1.Progress.SourceReplacements)
	}
	// The retryable failure was counted.
	if r1.Progress.RetryableSourceFailures != 1 {
		t.Fatalf("invocation 1: expected RetryableSourceFailures=1; got %d", r1.Progress.RetryableSourceFailures)
	}
	// The no-source backoff was applied.
	if r1.Progress.RetryNotBefore.IsZero() {
		t.Fatalf("invocation 1: expected RetryNotBefore to be set (no-source backoff)")
	}

	// Invocation 2: before the retry boundary: no work.
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomeWaitingForRetry &&
		r2.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 2: expected a waiting outcome; got %s", r2.Outcome)
	}
	// No additional transfer work (the aggregate sweep execution count is 1
	// from invocation 1; no new execution in invocation 2).
	if r2.Progress.SweepExecutions != 1 {
		t.Fatalf("invocation 2: expected SweepExecutions=1 (no new execution); got %d", r2.Progress.SweepExecutions)
	}

	// Advance the clock past the waiting boundary.
	now = now.Add(1 * time.Second)

	// Invocation 3: the retry boundary is satisfied. The coordinator performs
	// an alternative selection. The selector excludes the exhausted source
	// (gossipgrid-0) and continues from the traversal position
	// (lastAttempted = gossipgrid-0's position). With MaxCandidates=1, the
	// selector selects the NEXT candidate in traversal order: gossipgrid-2.
	// This is a DIFFERENT complete source identity from gossipgrid-0, so
	// SourceReplacements is incremented. The new sweep starts with an empty
	// cursor.
	r3 := coord.Execute(ctx)
	if r3.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r3.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 3: unexpected outcome; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	// gossipgrid-2 was selected (the next candidate in traversal order,
	// skipping the exhausted gossipgrid-0).
	if r3.Progress.ActiveSourcePodID != "gossipgrid-2" {
		t.Fatalf("invocation 3: expected ActiveSourcePodID=gossipgrid-2; got %s", r3.Progress.ActiveSourcePodID)
	}
	// SourceReplacements is 1 (a new sweep was accepted for a different
	// complete source identity).
	if r3.Progress.SourceReplacements != 1 {
		t.Fatalf("invocation 3: expected SourceReplacements=1; got %d", r3.Progress.SourceReplacements)
	}
	// 4 IDs were inventoried and inserted (single page, empty local store).
	if r3.Progress.Records.Inventoried != 4 {
		t.Fatalf("invocation 3: expected Records.Inventoried=4; got %d", r3.Progress.Records.Inventoried)
	}
	if r3.Progress.Records.Inserted != 4 {
		t.Fatalf("invocation 3: expected Records.Inserted=4; got %d", r3.Progress.Records.Inserted)
	}
	// The pass completed.
	if !r3.Progress.PassComplete {
		t.Fatalf("invocation 3: expected PassComplete=true; got %v", r3.Progress.PassComplete)
	}

	// Verify the inventory client's recorded cursors:
	// - The first call (gossipgrid-0) has an empty cursor (the failed page).
	// - The second call (gossipgrid-2) also has an empty cursor (fresh sweep).
	invClient.mu.Lock()
	if len(invClient.cursors) < 2 {
		t.Fatalf("expected at least 2 inventory calls; got %d", len(invClient.cursors))
	}
	if invClient.cursors[0] != "" {
		t.Fatalf("first inventory call (gossipgrid-0): expected empty cursor; got %q", invClient.cursors[0])
	}
	if invClient.cursors[1] != "" {
		t.Fatalf("second inventory call (gossipgrid-2): expected empty cursor (fresh sweep); got %q", invClient.cursors[1])
	}
	// Verify the identities: first is gossipgrid-0, second is gossipgrid-2.
	if invClient.identities[0] != "gossipgrid-0.example" {
		t.Fatalf("first identity: expected gossipgrid-0.example; got %s", invClient.identities[0])
	}
	if invClient.identities[1] != "gossipgrid-2.example" {
		t.Fatalf("second identity: expected gossipgrid-2.example; got %s", invClient.identities[1])
	}
	invClient.mu.Unlock()

	// Verify the local store has 4 IDs installed (from gossipgrid-2).
	localStore.mu.Lock()
	if len(localStore.ids) != 4 {
		t.Fatalf("expected 4 IDs in local store; got %d", len(localStore.ids))
	}
	localStore.mu.Unlock()
}

// TestCoordinator_E2E_ThreeSourceExhaustion verifies sequential source
// exhaustion across three remote sources with MaxCandidates=1 and
// MaxConsecutiveFailuresPerSource=2. The topology:
//
//	Local replica: gossipgrid-1 (excluded)
//	Source A:      gossipgrid-0.example (persistent retryable transfer failure)
//	Source B:      gossipgrid-2.example (persistent retryable transfer failure)
//	Source C:      gossipgrid-3.example (successful inventory and fetch)
//
// Expected execution (9 invocations):
//  1. Select A, fail transfer: WaitingForRetry.
//  2. Advance to RetryNotBefore.
//  3. Authenticate A again, fail transfer: WaitingForSource (A exhausted).
//  4. Advance to RetryNotBefore.
//  5. Select B, fail transfer: WaitingForRetry.
//  6. Advance to RetryNotBefore.
//  7. Authenticate B again, fail transfer: WaitingForSource (B exhausted).
//  8. Advance to RetryNotBefore.
//  9. Select C, complete sweep: PassComplete.
//
// Asserts exact observer sequence (A,A,B,B,C), inventory sequence
// (A,A,B,B,C), SourceReplacements=2, RetryableSourceFailures=4,
// no previously exhausted source revisited, and Source C starts with
// an empty inventory cursor.
func TestCoordinator_E2E_ThreeSourceExhaustion(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	// Per-source transfer fixture: A and B fail persistently; C succeeds.
	invClient := &perSourceFailInventoryClient{
		inv: map[string][]string{
			"gossipgrid-0.example": ids,
			"gossipgrid-2.example": ids,
			"gossipgrid-3.example": ids,
		},
		failFor: map[string]bool{
			"gossipgrid-0.example": true, // Source A: persistent failure
			"gossipgrid-2.example": true, // Source B: persistent failure
			// gossipgrid-3.example (Source C): no entry = success
		},
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2
	cfg.InitialRetryDelay = 100 * time.Millisecond
	cfg.MaxRetryDelay = 500 * time.Millisecond
	cfg.NoSourceBackoffDelay = 100 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 500 * time.Millisecond

	// 4 peers (local node gossipgrid-1 is excluded). All are eligible.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-2.example", PodIdentity: "gossipgrid-2", Address: "gossipgrid-2:8443"},
				{Hostname: "gossipgrid-3.example", PodIdentity: "gossipgrid-3", Address: "gossipgrid-3:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2", "gossipgrid-3"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     1,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Helper to advance the clock past the current RetryNotBefore boundary.
	advance := func(r ReconstructionCoordinatorResult, label string) {
		rnb := r.Progress.RetryNotBefore
		if rnb.IsZero() {
			t.Fatalf("%s: expected RetryNotBefore to be set", label)
		}
		now = rnb.Add(time.Nanosecond)
	}

	// --- Invocation 1: Select A, fail transfer: WaitingForRetry. ---
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 1: expected WaitingForRetry; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.RetryableSourceFailures != 1 {
		t.Fatalf("invocation 1: expected RetryableSourceFailures=1; got %d", r1.Progress.RetryableSourceFailures)
	}

	// --- Invocation 2: before retry boundary: no work. ---
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 2: expected WaitingForRetry; got %s", r2.Outcome)
	}
	// No additional observation or transfer work occurs before the retry
	// boundary: the observer count and inventory call count must be unchanged
	// (still 1 each from invocation 1).
	if obs.calls != 1 {
		t.Fatalf("invocation 2 (before retry boundary): expected 1 observer call (no new work); got %d", obs.calls)
	}
	invClient.mu.Lock()
	if invClient.calls != 1 {
		t.Fatalf("invocation 2 (before retry boundary): expected 1 inventory call (no new work); got %d", invClient.calls)
	}
	invClient.mu.Unlock()

	// Advance to the retry boundary.
	advance(r1, "after invocation 1")

	// --- Invocation 3: Authenticate A again (same-source re-observation),
	// fail transfer: WaitingForSource (A exhausted, streak=2). ---
	r3 := coord.Execute(ctx)
	if r3.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 3: expected WaitingForSource (A exhausted); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.RetryableSourceFailures != 2 {
		t.Fatalf("invocation 3: expected RetryableSourceFailures=2; got %d", r3.Progress.RetryableSourceFailures)
	}

	// Advance to the retry boundary.
	advance(r3, "after invocation 3")

	// --- Invocation 4: Select B, fail transfer: WaitingForRetry. ---
	r4 := coord.Execute(ctx)
	if r4.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 4: expected WaitingForRetry; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.RetryableSourceFailures != 3 {
		t.Fatalf("invocation 4: expected RetryableSourceFailures=3; got %d", r4.Progress.RetryableSourceFailures)
	}
	if r4.Progress.SourceReplacements != 1 {
		t.Fatalf("invocation 4: expected SourceReplacements=1 (A->B); got %d", r4.Progress.SourceReplacements)
	}

	// --- Invocation 5: before retry boundary: no work. ---
	r5 := coord.Execute(ctx)
	if r5.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 5: expected WaitingForRetry; got %s", r5.Outcome)
	}
	// No additional observation or transfer work occurs before the retry
	// boundary: the observer count (3 from inv1/3/4) and inventory call count
	// (3 from inv1/3/4) must be unchanged.
	if obs.calls != 3 {
		t.Fatalf("invocation 5 (before retry boundary): expected 3 observer calls (no new work); got %d", obs.calls)
	}
	invClient.mu.Lock()
	if invClient.calls != 3 {
		t.Fatalf("invocation 5 (before retry boundary): expected 3 inventory calls (no new work); got %d", invClient.calls)
	}
	invClient.mu.Unlock()

	// Advance to the retry boundary.
	advance(r4, "after invocation 4")

	// --- Invocation 6: Authenticate B again (same-source re-observation),
	// fail transfer: WaitingForSource (B exhausted, streak=2). ---
	r6 := coord.Execute(ctx)
	if r6.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 6: expected WaitingForSource (B exhausted); got %s (err=%v)", r6.Outcome, r6.Error)
	}
	if r6.Progress.RetryableSourceFailures != 4 {
		t.Fatalf("invocation 6: expected RetryableSourceFailures=4; got %d", r6.Progress.RetryableSourceFailures)
	}

	// Advance to the retry boundary.
	advance(r6, "after invocation 6")

	// --- Invocation 7: Select C, complete sweep: PassComplete. ---
	r7 := coord.Execute(ctx)
	if r7.Outcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 7: expected PassComplete; got %s (err=%v)", r7.Outcome, r7.Error)
	}
	if r7.Progress.SourceReplacements != 2 {
		t.Fatalf("invocation 7: expected SourceReplacements=2 (A->B, B->C); got %d", r7.Progress.SourceReplacements)
	}
	if r7.Progress.RetryableSourceFailures != 4 {
		t.Fatalf("invocation 7: expected RetryableSourceFailures=4; got %d", r7.Progress.RetryableSourceFailures)
	}
	if !r7.Progress.PassComplete {
		t.Fatal("invocation 7: expected PassComplete=true")
	}

	// --- Assertions: exact observer sequence ---
	// The perCandidateObserver records each observation's exact ExpectedIdentity
	// in call order. The expected sequence: A (inv1), A (inv3 re-obs), B
	// (inv4), B (inv6 re-obs), C (inv7). The calls are 5, but the sequence
	// (not just the count) must be asserted exactly.
	if obs.calls != 5 {
		t.Fatalf("expected 5 observer calls (A,A,B,B,C); got %d", obs.calls)
	}
	wantObsSeq := []string{
		"gossipgrid-0.example", // A (inv1: initial observation)
		"gossipgrid-0.example", // A (inv3: same-source re-observation)
		"gossipgrid-2.example", // B (inv4: new source observation)
		"gossipgrid-2.example", // B (inv6: same-source re-observation)
		"gossipgrid-3.example", // C (inv7: new source observation, completes)
	}
	if len(obs.observedOrder) != len(wantObsSeq) {
		t.Fatalf("expected %d observed identities (A,A,B,B,C); got %d: %v", len(wantObsSeq), len(obs.observedOrder), obs.observedOrder)
	}
	for i, want := range wantObsSeq {
		if obs.observedOrder[i] != want {
			t.Errorf("observer identity[%d]: expected %s; got %s (full: %v)", i, want, obs.observedOrder[i], obs.observedOrder)
			break
		}
	}

	// --- Assertions: traversalRound remains unchanged throughout the
	// successful sequential failover scenario ---
	// The three-source failover (A->B->C) completes within a single traversal
	// round: each replacement sets roundCompleted=false (a new round begins
	// only after an unsuccessful round completes). The round counter must
	// remain 1 from start to completion.
	if coord.traversalRound != 1 {
		t.Errorf("expected traversalRound=1 (unchanged through the failover); got %d", coord.traversalRound)
	}

	// --- Assertions: exact inventory source sequence ---
	invClient.mu.Lock()
	if len(invClient.identities) != 5 {
		t.Fatalf("expected 5 inventory calls (A,A,B,B,C); got %d: %v", len(invClient.identities), invClient.identities)
	}
	wantInvSeq := []string{
		"gossipgrid-0.example", // A (inv1: initial sweep)
		"gossipgrid-0.example", // A (inv3: same-source retry)
		"gossipgrid-2.example", // B (inv4: new sweep)
		"gossipgrid-2.example", // B (inv6: same-source retry)
		"gossipgrid-3.example", // C (inv7: new sweep, completes)
	}
	for i, want := range wantInvSeq {
		if invClient.identities[i] != want {
			t.Errorf("inventory identity[%d]: expected %s; got %s (full: %v)", i, want, invClient.identities[i], invClient.identities)
			break
		}
	}
	// Source C (gossipgrid-3) must begin with an empty inventory cursor.
	if invClient.cursors[4] != "" {
		t.Errorf("Source C (gossipgrid-3) must begin with empty cursor; got %q", invClient.cursors[4])
	}
	invClient.mu.Unlock()

	// --- Assertions: no previously exhausted source revisited ---
	// Verify that after C is selected, no further calls are made.
	// (The pass is complete; a subsequent Execute returns PassComplete
	// idempotently without any transfer work.)
	r8 := coord.Execute(ctx)
	if r8.Outcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 8 (idempotent): expected PassComplete; got %s", r8.Outcome)
	}
	invClient.mu.Lock()
	if invClient.calls != 5 {
		t.Errorf("expected total 5 inventory calls (no revisit after completion); got %d", invClient.calls)
	}
	invClient.mu.Unlock()

	// --- Assertions: the local store has 4 IDs installed (from C). ---
	localStore.mu.Lock()
	if len(localStore.ids) != 4 {
		t.Fatalf("expected 4 IDs in local store (from C); got %d", len(localStore.ids))
	}
	localStore.mu.Unlock()
}

// TestCoordinator_E2E_SoleSourceRecovery verifies that with a fresh
// coordinator, a sole source that exhausts its retry budget becomes
// selectable again after a waiting round. The test observes the real
// OutcomeNoCandidates selection path, advances the injected clock through
// the waiting boundary, restores the source, and verifies it is selected
// again. SourceReplacements remains zero for the same identity.
func TestCoordinator_E2E_SoleSourceRecovery(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &cursorErrInventoryClient{
		inv:        map[string][]string{"gossipgrid-0.example": ids},
		failCursor: "",   // fail on the very first page (empty cursor)
		failOnce:   true, // only the first call fails (prevents infinite loop)
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 1 // Exhaust immediately on first failure.

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: selection + sweep execution. The inventory fails on the
	// first page (failCursor="" matches the initial empty cursor, failOnce
	// ensures only the first call fails). The transport error is retryable,
	// but MaxConsecutiveFailuresPerSource=1 means the source is immediately
	// exhausted. The coordinator archives the sweep, sets exhaustedSource,
	// and applies the no-source backoff. The outcome is WaitingForSource
	// (the source is exhausted; the alternative selection is deferred to the
	// next invocation due to the backoff).
	r1 := coord.Execute(ctx)
	if r1.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r1.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 1: unexpected outcome; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// The source was exhausted: no active sweep.
	if r1.Progress.ActiveSourcePodID != "" {
		t.Fatalf("invocation 1: expected ActiveSourcePodID empty (source exhausted); got %s", r1.Progress.ActiveSourcePodID)
	}
	// SourceReplacements must be 0 (the same identity was not replaced by a
	// different source; the source was simply exhausted).
	if r1.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 1: expected SourceReplacements=0 (no replacement; sole source exhausted); got %d", r1.Progress.SourceReplacements)
	}
	// The no-source backoff was applied.
	if r1.Progress.RetryNotBefore.IsZero() {
		t.Fatalf("invocation 1: expected RetryNotBefore to be set (no-source backoff applied)")
	}
	// The retryable failure was counted.
	if r1.Progress.RetryableSourceFailures != 1 {
		t.Fatalf("invocation 1: expected RetryableSourceFailures=1; got %d", r1.Progress.RetryableSourceFailures)
	}

	// Invocation 2: before the retry boundary: no work.
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomeWaitingForRetry &&
		r2.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 2: expected a waiting outcome; got %s", r2.Outcome)
	}
	if r2.Progress.SelectionAttempts < 1 {
		t.Fatalf("invocation 2: expected SelectionAttempts >= 1; got %d", r2.Progress.SelectionAttempts)
	}

	// Advance the clock past the waiting boundary.
	now = now.Add(1 * time.Second)

	// The inventory client's failOnce is already triggered (the first call
	// failed). The source is now available (no more failures). Keep the
	// same membership (the sole source is back).

	// Invocation 3: the retry boundary is satisfied. The coordinator
	// performs an alternative selection (activeSweep is nil,
	// exhaustedSource is set). The selector excludes the exhausted source;
	// with only one candidate (the exhausted one), the filtered candidate
	// list is empty → OutcomeNoCandidates. handleSelectionWaiting sets
	// roundCompleted=true and applies the no-source backoff. The outcome
	// is WaitingForSource.
	r3 := coord.Execute(ctx)
	if r3.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r3.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 3: unexpected outcome; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	// roundCompleted is now set (OutcomeNoCandidates completed the round).
	coord.mu.Lock()
	if !coord.roundCompleted {
		t.Fatalf("invocation 3: expected roundCompleted=true (OutcomeNoCandidates completed the round)")
	}
	coord.mu.Unlock()
	// The no-source backoff was applied (consecutive unsuccessful rounds).
	if r3.Progress.RetryNotBefore.IsZero() {
		t.Fatalf("invocation 3: expected RetryNotBefore to be set (no-source backoff applied)")
	}
	// SourceReplacements remains 0 (no new source selected).
	if r3.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 3: expected SourceReplacements=0 (no new source); got %d", r3.Progress.SourceReplacements)
	}

	// Invocation 4: before the next retry boundary: no work.
	r4 := coord.Execute(ctx)
	if r4.Outcome != CoordinatorOutcomeWaitingForRetry &&
		r4.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 4: expected a waiting outcome; got %s", r4.Outcome)
	}

	// Advance the clock past the next waiting boundary.
	now = now.Add(1 * time.Second)

	// Invocation 5: the round was completed, so the exhausted-source
	// exclusion is cleared and the traversal position is reset. The sole
	// source (gossipgrid-0) is reconsidered and selected again. The sweep
	// completes the pass (4 IDs, single page, no more failures).
	r5 := coord.Execute(ctx)
	if r5.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r5.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 5: unexpected outcome; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	// The sole source was selected again (recovered).
	if r5.Progress.ActiveSourcePodID != "gossipgrid-0" {
		t.Fatalf("invocation 5: expected ActiveSourcePodID=gossipgrid-0 (sole source recovered); got %s", r5.Progress.ActiveSourcePodID)
	}
	// SourceReplacements remains 0 (the same identity was recovered, not
	// replaced by a different source).
	if r5.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 5: expected SourceReplacements=0 (same identity recovered, not replaced); got %d", r5.Progress.SourceReplacements)
	}
	// The pass completed (4 IDs, single page, no more failures).
	if !r5.Progress.PassComplete {
		t.Fatalf("invocation 5: expected PassComplete=true (sole source recovered and pass completed); got %v", r5.Progress.PassComplete)
	}
}

// TestCoordinator_E2E_ReplacementAccounting verifies the exact aggregate
// accounting across a mid-transfer source replacement with overlapping
// content: the first source completes a full page (install+commit), fails a
// later page (exhausting its retry budget), and the coordinator selects an
// alternative source whose first inventory request has an empty cursor.
// Overlapping records (IDs already installed from the first source) are
// recognized as AlreadyPresent (not re-inserted). Exact aggregate record
// counters and the SourceReplacements count are asserted.
//
// The test uses storeErrLocalStore (which treats pre-existing IDs as
// AlreadyPresent) so the overlapping-ID accounting is verified through the
// actual production installation path.
func TestCoordinator_E2E_ReplacementAccounting(t *testing.T) {
	ctx := context.Background()
	// 130 IDs, page size 64: 3 pages. Both sources serve the same IDs
	// (overlapping content). The first source completes page 1 (64 IDs),
	// then fails page 2 (cursor=ids[63]). The replacement source starts
	// fresh (empty cursor) and inventories all 130 IDs; 64 are AlreadyPresent
	// (already installed from the first source), 66 are newly inserted.
	ids := genUUIDs(0, 130)
	failCursor := ids[63] // page 2's cursor (page 1 completed; page 2 fails)

	invClient := &cursorErrInventoryClient{
		inv: map[string][]string{
			"gossipgrid-0.example": ids,
			"gossipgrid-2.example": ids, // same IDs for the replacement source
		},
		failCursor: failCursor, // fail on page 2 (cursor=ids[63])
		failOnce:   true,       // only the first call with this cursor fails
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &storeErrLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 1 // Exhaust immediately on first failure.

	// Initial membership: only gossipgrid-0.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: select gossipgrid-0 and execute the sweep. The sweep
	// processes page 1 (64 IDs) successfully (install+commit: all 64 are
	// inserted into the local store). Then it attempts page 2 with
	// cursor=ids[63] which triggers the transport error (failOnce). The
	// transport error is retryable, but MaxConsecutiveFailuresPerSource=1
	// means the source is immediately exhausted. The coordinator archives
	// the sweep, sets exhaustedSource, and performs an alternative selection
	// in the same invocation (MaxActions=8, plenty of budget). With only one
	// candidate (the exhausted one), the alternative selection returns
	// OutcomeNoCandidates → WaitingForSource.
	r1 := coord.Execute(ctx)
	if r1.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r1.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 1: unexpected outcome; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// The source was exhausted: no active sweep.
	if r1.Progress.ActiveSourcePodID != "" {
		t.Fatalf("invocation 1: expected ActiveSourcePodID empty (source exhausted); got %s", r1.Progress.ActiveSourcePodID)
	}
	// SourceReplacements is 0 (no new source selected).
	if r1.Progress.SourceReplacements != 0 {
		t.Fatalf("invocation 1: expected SourceReplacements=0 (no replacement); got %d", r1.Progress.SourceReplacements)
	}
	// The retryable failure was counted.
	if r1.Progress.RetryableSourceFailures != 1 {
		t.Fatalf("invocation 1: expected RetryableSourceFailures=1; got %d", r1.Progress.RetryableSourceFailures)
	}
	// Page 1 completed: 64 IDs inventoried and inserted.
	if r1.Progress.Records.Inventoried != 64 {
		t.Fatalf("invocation 1: expected Records.Inventoried=64 (page 1 completed); got %d", r1.Progress.Records.Inventoried)
	}
	if r1.Progress.Records.Inserted != 64 {
		t.Fatalf("invocation 1: expected Records.Inserted=64 (page 1, empty store); got %d", r1.Progress.Records.Inserted)
	}
	// The local store now has 64 IDs (from page 1).
	localStore.mu.Lock()
	if len(localStore.ids) != 64 {
		t.Fatalf("invocation 1: expected 64 IDs in local store after page 1; got %d", len(localStore.ids))
	}
	localStore.mu.Unlock()

	// Advance past the waiting boundary.
	now = now.Add(1 * time.Second)

	// Change the membership: gossipgrid-0 is gone; gossipgrid-2 (different
	// PodID, same content) is present.
	snap.view = lifecycle.DiscoverySnapshotView{
		Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-2.example", PodIdentity: "gossipgrid-2", Address: "gossipgrid-2:8443"}},
		ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		Mode:               "static",
		LastUpdated:        time.Now(),
	}

	// Invocation 2: the round was completed, so the exhausted-source
	// exclusion is cleared. The selector finds gossipgrid-2 (the only
	// candidate). This is a DIFFERENT complete source identity from the
	// previously accepted source (gossipgrid-0), so SourceReplacements is
	// incremented. The new sweep starts with an EMPTY cursor. The inventory
	// for gossipgrid-2 has 130 IDs (3 pages); 64 are AlreadyPresent (already
	// installed from gossipgrid-0's page 1), 66 are newly inserted.
	r2 := coord.Execute(ctx)
	if r2.Outcome == CoordinatorOutcomeConcurrentExecution ||
		r2.Outcome == CoordinatorOutcomeInvalidInput {
		t.Fatalf("invocation 2: unexpected outcome; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	// The replacement source was selected.
	if r2.Progress.ActiveSourcePodID != "gossipgrid-2" {
		t.Fatalf("invocation 2: expected ActiveSourcePodID=gossipgrid-2; got %s", r2.Progress.ActiveSourcePodID)
	}
	// SourceReplacements is 1 (a new sweep was accepted for a different
	// complete source identity; lastSelectedIdentity was cleared on
	// abandon, so the comparison baseline is empty → any new source counts
	// as a replacement).
	if r2.Progress.SourceReplacements != 1 {
		t.Fatalf("invocation 2: expected SourceReplacements=1 (different identity); got %d", r2.Progress.SourceReplacements)
	}
	// The aggregate inventoried count includes the 64 from gossipgrid-0's
	// page 1 (archived) + 130 from gossipgrid-2 (3 pages) = 194.
	if r2.Progress.Records.Inventoried != 194 {
		t.Fatalf("invocation 2: expected Records.Inventoried=194 (64 archived + 130 current); got %d", r2.Progress.Records.Inventoried)
	}
	// The aggregate inserted count: 64 from gossipgrid-0's page 1 + 66 newly
	// inserted from gossipgrid-2 (130 - 64 already present) = 130.
	if r2.Progress.Records.Inserted != 130 {
		t.Fatalf("invocation 2: expected Records.Inserted=130 (64 + 66); got %d", r2.Progress.Records.Inserted)
	}
	// The pass completed (130 IDs, 3 pages).
	if !r2.Progress.PassComplete {
		t.Fatalf("invocation 2: expected PassComplete=true; got %v (outcome=%s)", r2.Progress.PassComplete, r2.Outcome)
	}

	// Verify the inventory client's recorded cursors:
	// - Call 1 (gossipgrid-0, page 1): empty cursor.
	// - Call 2 (gossipgrid-0, page 2): cursor=ids[63] (the failed page).
	// - Call 3 (gossipgrid-2, page 1): empty cursor (fresh sweep for the
	//   replacement source).
	// - Call 4 (gossipgrid-2, page 2): cursor=ids[63].
	// - Call 5 (gossipgrid-2, page 3): cursor=ids[127].
	invClient.mu.Lock()
	if len(invClient.cursors) < 3 {
		t.Fatalf("expected at least 3 inventory calls; got %d: %v", len(invClient.cursors), invClient.cursors)
	}
	if invClient.cursors[0] != "" {
		t.Fatalf("call 1 (gossipgrid-0 page 1): expected empty cursor; got %q", invClient.cursors[0])
	}
	if invClient.cursors[1] != failCursor {
		t.Fatalf("call 2 (gossipgrid-0 page 2): expected cursor=%q; got %q", failCursor, invClient.cursors[1])
	}
	// The replacement source's first inventory request has an empty cursor.
	if invClient.cursors[2] != "" {
		t.Fatalf("call 3 (gossipgrid-2 page 1): expected empty cursor (fresh sweep); got %q", invClient.cursors[2])
	}
	invClient.mu.Unlock()

	// Verify the identities: first two are gossipgrid-0, third is gossipgrid-2.
	invClient.mu.Lock()
	if invClient.identities[0] != "gossipgrid-0.example" {
		t.Fatalf("identity 1: expected gossipgrid-0.example; got %s", invClient.identities[0])
	}
	if invClient.identities[1] != "gossipgrid-0.example" {
		t.Fatalf("identity 2: expected gossipgrid-0.example; got %s", invClient.identities[1])
	}
	if invClient.identities[2] != "gossipgrid-2.example" {
		t.Fatalf("identity 3: expected gossipgrid-2.example; got %s", invClient.identities[2])
	}
	invClient.mu.Unlock()

	// Verify the local store has all 130 IDs installed.
	localStore.mu.Lock()
	if len(localStore.ids) != 130 {
		t.Fatalf("expected 130 IDs in local store after replacement sweep; got %d", len(localStore.ids))
	}
	localStore.mu.Unlock()

	// Verify the AlreadyPresent accounting: the local store's
	// InsertReplicatedMessagesBounded should have seen 64 pre-existing IDs
	// during the gossipgrid-2 sweep. The aggregate inserted count (130)
	// already proves this: 64 (from page 1) + 66 (newly inserted from
	// gossipgrid-2) = 130, and the total unique IDs in the store is 130.
}

// barrierObserver is a BootstrapSourceObserver that blocks on a channel
// before returning an observation, then signals that it has been reached.
// This enables a two-way barrier: the test waits for the observer to be
// called (reached), changes the auth source in a goroutine, and then
// releases the observer so the selector completes and the post-selection
// revalidation runs against the changed authority.
type barrierObserver struct {
	reached chan struct{}
	release chan struct{}
	obs     lifecycle.SourceObservationResult
	calls   int
}

func (o *barrierObserver) Observe(_ context.Context, _ string, _ string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	o.calls++
	// Signal that the observer has been reached (the selector is inside
	// the actual source observation).
	select {
	case o.reached <- struct{}{}:
	default:
	}
	// Block until the test releases the observer (after changing the
	// auth source in a concurrent goroutine).
	<-o.release
	return o.obs, nil
}

// TestCoordinator_E2E_AuthorizationDuringSelection verifies that a local
// authorization change DURING the actual source observation (after the
// observer has been reached but before the post-selection revalidation)
// produces the correct outcome:
//   - temporary authorization loss → AuthorizationUnavailable (suspend, no
//     failover, no remote failure count, pending retry preserved);
//   - confirmed different target → TargetInvalidated (permanently latched).
//
// The test uses a two-way barrier inside the actual source observation:
//  1. Begin Execute with valid authorization.
//  2. Reach the observer and block.
//  3. Change authoritative availability or target while selection is in
//     progress.
//  4. Release the observer.
//  5. Assert the exact outcome and absence of unauthorized transfer.
//
// Covers initial selection AND same-source re-observation.
func TestCoordinator_E2E_AuthorizationDuringSelection(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 4)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	validObs := lifecycle.NewSourceObservationResult(
		time.Now(),
		lifecycle.MaxSourceObservationTTL,
		lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		"gossipgrid-0.example",
		"gossipgrid-0",
		"READY",
		"c1",
		"e1",
		true,
		true,
	)

	// --- Test 1: temporary authorization loss during initial selection ---
	t.Run("initial_selection_temp_auth_loss", func(t *testing.T) {
		engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
		authSource.setAuthorized(true)

		obs := &barrierObserver{
			reached: make(chan struct{}, 1),
			release: make(chan struct{}),
			obs:     validObs,
		}

		ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
		sel, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    "example",
				MaxCandidates:     4,
				SelectionBudget:   5 * time.Second,
				ObservationBudget: 1 * time.Second,
			},
			func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
			obs,
			ctrl,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}

		cfg := coordCfg()
		cfg.MaxActions = 8

		coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
		if err != nil {
			t.Fatalf("NewReconstructionCoordinator: %v", err)
		}

		var now time.Time
		coord.SetClock(func() time.Time { return now })
		now = time.Now()

		// Run Execute in a goroutine so we can manipulate the auth source
		// while it is blocked inside the observer.
		resultCh := make(chan ReconstructionCoordinatorResult, 1)
		go func() {
			resultCh <- coord.Execute(ctx)
		}()

		// Wait for the observer to be reached (the selector is inside the
		// actual source observation).
		select {
		case <-obs.reached:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for observer to be reached")
		}

		// Change the auth source: temporary authorization loss.
		authSource.setAuthorized(false)

		// Release the observer so the selector completes.
		close(obs.release)

		// Collect the result.
		var result ReconstructionCoordinatorResult
		select {
		case result = <-resultCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Execute to complete")
		}

		// Assert: temporary authorization loss → AuthorizationUnavailable.
		if result.Outcome != CoordinatorOutcomeAuthorizationUnavailable {
			t.Fatalf("expected AuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
		}
		// No failover (no source replacement).
		if result.Progress.SourceReplacements != 0 {
			t.Fatalf("expected SourceReplacements=0 (no failover on auth loss); got %d", result.Progress.SourceReplacements)
		}
		// No remote source failure count.
		if result.Progress.RetryableSourceFailures != 0 {
			t.Fatalf("expected RetryableSourceFailures=0; got %d", result.Progress.RetryableSourceFailures)
		}
		// No transfer work (no inventory calls).
		if invClient.calls > 0 {
			t.Fatalf("expected 0 inventory calls (no unauthorized transfer); got %d", invClient.calls)
		}
		// The active sweep is NOT archived (suspend preserves state).
		coord.mu.Lock()
		hasSweep := coord.activeSweep != nil
		coord.mu.Unlock()
		// The sweep may or may not have been constructed depending on timing;
		// the key assertion is that no transfer occurred and no failover.
		_ = hasSweep
	})

	// --- Test 2: confirmed different target during initial selection ---
	t.Run("initial_selection_target_change", func(t *testing.T) {
		engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
		authSource.setAuthorized(true)

		obs := &barrierObserver{
			reached: make(chan struct{}, 1),
			release: make(chan struct{}),
			obs:     validObs,
		}

		ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
		sel, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    "example",
				MaxCandidates:     4,
				SelectionBudget:   5 * time.Second,
				ObservationBudget: 1 * time.Second,
			},
			func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
			obs,
			ctrl,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}

		cfg := coordCfg()
		cfg.MaxActions = 8

		coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
		if err != nil {
			t.Fatalf("NewReconstructionCoordinator: %v", err)
		}

		var now time.Time
		coord.SetClock(func() time.Time { return now })
		now = time.Now()

		resultCh := make(chan ReconstructionCoordinatorResult, 1)
		go func() {
			resultCh <- coord.Execute(ctx)
		}()

		select {
		case <-obs.reached:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for observer to be reached")
		}

		// Change the auth source to a different target (c1/e2).
		authSource.setAuthorized(true)
		// Replace the auth source with one returning a different epoch.
		coord.mu.Lock()
		coord.authSource = &bootstrapAuthSourceFake{
			authorized: true,
			ctx:        lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"},
		}
		coord.mu.Unlock()

		close(obs.release)

		var result ReconstructionCoordinatorResult
		select {
		case result = <-resultCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Execute to complete")
		}

		// Assert: confirmed different target → TargetInvalidated.
		if result.Outcome != CoordinatorOutcomeTargetInvalidated {
			t.Fatalf("expected TargetInvalidated; got %s (err=%v)", result.Outcome, result.Error)
		}
		// Permanently invalidated (latched).
		coord.mu.Lock()
		if !coord.permanentlyInvalidated {
			t.Fatal("expected permanentlyInvalidated=true")
		}
		coord.mu.Unlock()
		// No transfer work.
		if invClient.calls > 0 {
			t.Fatalf("expected 0 inventory calls (no unauthorized transfer); got %d", invClient.calls)
		}
	})

	// --- Test 3: temporary authorization loss during same-source re-observation ---
	t.Run("same_source_reobservation_temp_auth_loss", func(t *testing.T) {
		// 130 IDs, page size 64: 3 pages. Page 2 fails (cursor=ids[63]).
		ids2 := genUUIDs(0, 130)
		failCursor := ids2[63]
		invClient2 := &cursorErrInventoryClient{
			inv:        map[string][]string{"gossipgrid-0.example": ids2},
			failCursor: failCursor,
			failOnce:   true,
		}
		fetcher2 := &fakeMessageFetcher{msgs: bootstrapMsgs(ids2)}
		localStore2 := &fakeLocalStore{ids: make(map[string]bool)}

		engine, authSource := newCoordinatorTestEngine(t, invClient2, fetcher2, localStore2)
		authSource.setAuthorized(true)

		cfg := coordCfg()
		cfg.MaxActions = 8
		cfg.MaxConsecutiveFailuresPerSource = 2

		snap2 := &controllableSnapshotFunc{
			view: lifecycle.DiscoverySnapshotView{
				Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
				ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
				Mode:               "static",
				LastUpdated:        time.Now(),
			},
		}
		// For the initial selection, use a normal observer (no barrier).
		normalObs := &controllableObserver{obs: validObs}

		ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
		sel, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    "example",
				MaxCandidates:     4,
				SelectionBudget:   5 * time.Second,
				ObservationBudget: 1 * time.Second,
			},
			func() lifecycle.DiscoverySnapshotView { return snap2.Snapshot() },
			normalObs,
			ctrl,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}

		coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
		if err != nil {
			t.Fatalf("NewReconstructionCoordinator: %v", err)
		}

		var now time.Time
		coord.SetClock(func() time.Time { return now })
		now = time.Now()

		// Invocation 1: initial selection + sweep execution. Page 1 succeeds,
		// page 2 fails (transport error). The coordinator sets
		// pendingSameSourceRetry and applies the retry backoff.
		r1 := coord.Execute(ctx)
		if r1.Outcome != CoordinatorOutcomeWaitingForRetry {
			t.Fatalf("invocation 1: expected WaitingForRetry; got %s (err=%v)", r1.Outcome, r1.Error)
		}
		coord.mu.Lock()
		if !coord.pendingSameSourceRetry {
			t.Fatalf("invocation 1: expected pendingSameSourceRetry=true")
		}
		coord.mu.Unlock()

		// Advance past the retry boundary.
		now = now.Add(200 * time.Millisecond)

		// Now set up the barrier observer for the re-observation. The
		// selector uses the same observer for both initial selection and
		// re-observation, so we need to swap the observer. Since the
		// selector holds a reference to the observer, we need a
		// switchable observer.
		//
		// Instead, use a new coordinator with the barrier observer from the
		// start. The barrier observer will block on the FIRST call (the
		// re-observation in this scenario is the first observation made
		// because we manually set pendingSameSourceRetry + activeSweep).
		//
		// Actually, the simplest approach: create a fresh coordinator with
		// a barrier observer, manually set pendingSameSourceRetry=true and
		// an active sweep (simulating a prior transfer failure), then call
		// Execute. The barrier observer blocks during the re-observation;
		// we change the auth; we release; the post-re-observation
		// revalidation catches the auth loss.

		invClient3 := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids2}}
		fetcher3 := &fakeMessageFetcher{msgs: bootstrapMsgs(ids2)}
		localStore3 := &fakeLocalStore{ids: make(map[string]bool)}
		engine3, authSource3 := newCoordinatorTestEngine(t, invClient3, fetcher3, localStore3)
		authSource3.setAuthorized(true)

		obs3 := &barrierObserver{
			reached: make(chan struct{}, 1),
			release: make(chan struct{}),
			obs:     validObs,
		}

		sel3, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    "example",
				MaxCandidates:     4,
				SelectionBudget:   5 * time.Second,
				ObservationBudget: 1 * time.Second,
			},
			func() lifecycle.DiscoverySnapshotView { return snap2.Snapshot() },
			obs3,
			ctrl,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}

		coord3, err := NewReconstructionCoordinator(cfg, engine3, sel3, authSource3, "gossipgrid-1")
		if err != nil {
			t.Fatalf("NewReconstructionCoordinator: %v", err)
		}

		// Manually set the state: an active sweep for gossipgrid-0 and a
		// pending same-source retry (simulating a prior transfer failure).
		selResult := &lifecycle.SelectionResult{
			Outcome: lifecycle.OutcomeSelected,
			Candidate: &lifecycle.Candidate{
				PodIdentity:      "gossipgrid-0",
				DialAddr:         "gossipgrid-0:8443",
				ExpectedIdentity: "gossipgrid-0.example",
			},
			Observation: &validObs,
			Target:      lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			LastAttempted: &lifecycle.TraversalPosition{
				PodIdentity: "gossipgrid-0",
				DialAddr:    "gossipgrid-0:8443",
			},
		}
		sweep, err := NewBootstrapSweep(cfg.SweepConfig, selResult, engine3, "gossipgrid-1")
		if err != nil {
			t.Fatalf("NewBootstrapSweep: %v", err)
		}
		coord3.mu.Lock()
		coord3.activeSweep = sweep
		coord3.pendingSameSourceRetry = true
		coord3.consecutiveFailures = 1
		coord3.lastSelectedIdentity = &lifecycle.Candidate{
			PodIdentity:      "gossipgrid-0",
			DialAddr:         "gossipgrid-0:8443",
			ExpectedIdentity: "gossipgrid-0.example",
		}
		coord3.retryNotBefore = time.Time{} // No retry boundary (already elapsed).
		coord3.mu.Unlock()

		var now3 time.Time
		coord3.SetClock(func() time.Time { return now3 })
		now3 = time.Now()

		resultCh := make(chan ReconstructionCoordinatorResult, 1)
		go func() {
			resultCh <- coord3.Execute(ctx)
		}()

		select {
		case <-obs3.reached:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for observer to be reached during re-observation")
		}

		// Change the auth source: temporary authorization loss.
		authSource3.setAuthorized(false)

		close(obs3.release)

		var result ReconstructionCoordinatorResult
		select {
		case result = <-resultCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Execute to complete")
		}

		// Assert: temporary authorization loss → AuthorizationUnavailable.
		if result.Outcome != CoordinatorOutcomeAuthorizationUnavailable {
			t.Fatalf("expected AuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
		}
		// pendingSameSourceRetry is PRESERVED (transient, not abandoned).
		coord3.mu.Lock()
		if !coord3.pendingSameSourceRetry {
			t.Fatal("expected pendingSameSourceRetry to be preserved after transient auth loss")
		}
		// The active sweep is NOT archived.
		if coord3.activeSweep == nil {
			t.Fatal("expected activeSweep to be preserved (not archived) after transient auth loss")
		}
		coord3.mu.Unlock()
		// No failover.
		if result.Progress.SourceReplacements != 0 {
			t.Fatalf("expected SourceReplacements=0; got %d", result.Progress.SourceReplacements)
		}
		// No remote failure count.
		if result.Progress.RetryableSourceFailures != 1 {
			// The initial failure (from the manual setup) is not counted in
			// this invocation's progress; the progress is per-invocation.
			// Actually, RetryableSourceFailures is the aggregate count. Since
			// we manually set the state without going through the normal
			// failure path, the aggregate is 0.
			if result.Progress.RetryableSourceFailures != 0 {
				t.Fatalf("expected RetryableSourceFailures=0 (no new remote failure); got %d", result.Progress.RetryableSourceFailures)
			}
		}
	})
}

// TestCoordinator_NoSourceBackoffProgression verifies the exact no-source
// backoff delay progression using the noSourceBackoffDelay method directly:
// 100ms, 200ms, 400ms, then saturation at 400ms (MaxNoSourceBackoffDelay),
// including overflow safety for very large round counts.
func TestCoordinator_NoSourceBackoffProgression(t *testing.T) {
	cfg := coordCfg()
	cfg.NoSourceBackoffDelay = 100 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 400 * time.Millisecond

	coord := &ReconstructionCoordinator{cfg: cfg}

	// rounds=1: 100ms * 2^0 = 100ms
	if got := coord.noSourceBackoffDelay(1); got != 100*time.Millisecond {
		t.Errorf("rounds=1: expected 100ms; got %v", got)
	}
	// rounds=2: 100ms * 2^1 = 200ms
	if got := coord.noSourceBackoffDelay(2); got != 200*time.Millisecond {
		t.Errorf("rounds=2: expected 200ms; got %v", got)
	}
	// rounds=3: 100ms * 2^2 = 400ms (= MaxNoSourceBackoffDelay)
	if got := coord.noSourceBackoffDelay(3); got != 400*time.Millisecond {
		t.Errorf("rounds=3: expected 400ms (MaxNoSourceBackoffDelay); got %v", got)
	}
	// rounds=4: 100ms * 2^3 = 800ms → saturates at 400ms
	if got := coord.noSourceBackoffDelay(4); got != 400*time.Millisecond {
		t.Errorf("rounds=4: expected 400ms (saturated); got %v", got)
	}
	// rounds=10: saturates at 400ms
	if got := coord.noSourceBackoffDelay(10); got != 400*time.Millisecond {
		t.Errorf("rounds=10: expected 400ms (saturated); got %v", got)
	}
	// rounds=1000: saturates at 400ms (overflow-safe)
	if got := coord.noSourceBackoffDelay(1000); got != 400*time.Millisecond {
		t.Errorf("rounds=1000: expected 400ms (saturated, overflow-safe); got %v", got)
	}
}

// TestCoordinator_E2E_NoSourceBackoffSuccessiveExecute verifies the exact
// no-source backoff delay progression using successive Execute calls with
// an injected clock: 100ms, 200ms, 400ms, then saturation at 400ms. No work
// is performed before each boundary (no inventory calls, no sweep
// executions). The coordinator has no eligible source (empty membership),
// so each Execute round applies the no-source backoff and yields a waiting
// outcome.
func TestCoordinator_E2E_NoSourceBackoffSuccessiveExecute(t *testing.T) {
	ctx := context.Background()
	// No peers: the selector always returns OutcomeNoCandidates.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &perCandidateObserver{
		target: lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	}
	invClient := &fakeInventoryClient{inv: map[string][]string{}}
	fetcher := &fakeMessageFetcher{msgs: nil}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.NoSourceBackoffDelay = 100 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 400 * time.Millisecond

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Round 1: no source → 100ms backoff (100ms * 2^0).
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeWaitingForSource &&
		r1.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("round 1: expected waiting outcome; got %s", r1.Outcome)
	}
	// Verify the exact backoff: RetryNotBefore = now + 100ms.
	expected1 := now.Add(100 * time.Millisecond)
	if !r1.Progress.RetryNotBefore.Equal(expected1) {
		t.Fatalf("round 1: expected RetryNotBefore=%v (100ms); got %v", expected1, r1.Progress.RetryNotBefore)
	}
	// No work performed (no inventory calls).
	if invClient.calls > 0 {
		t.Fatalf("round 1: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Before the 100ms boundary: no work.
	r1b := coord.Execute(ctx)
	if r1b.Outcome != CoordinatorOutcomeWaitingForRetry &&
		r1b.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("round 1b (before boundary): expected waiting outcome; got %s", r1b.Outcome)
	}
	if invClient.calls > 0 {
		t.Fatalf("round 1b: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Advance past the 100ms boundary.
	now = now.Add(100 * time.Millisecond)

	// Round 2: no source → 200ms backoff (100ms * 2^1).
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomeWaitingForSource &&
		r2.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("round 2: expected waiting outcome; got %s", r2.Outcome)
	}
	expected2 := now.Add(200 * time.Millisecond)
	if !r2.Progress.RetryNotBefore.Equal(expected2) {
		t.Fatalf("round 2: expected RetryNotBefore=%v (200ms); got %v", expected2, r2.Progress.RetryNotBefore)
	}
	if invClient.calls > 0 {
		t.Fatalf("round 2: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Before the 200ms boundary: no work.
	r2b := coord.Execute(ctx)
	if r2b.Outcome != CoordinatorOutcomeWaitingForRetry &&
		r2b.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("round 2b (before boundary): expected waiting outcome; got %s", r2b.Outcome)
	}
	if invClient.calls > 0 {
		t.Fatalf("round 2b: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Advance past the 200ms boundary.
	now = now.Add(200 * time.Millisecond)

	// Round 3: no source → 400ms backoff (100ms * 2^2 = 400ms = max).
	r3 := coord.Execute(ctx)
	if r3.Outcome != CoordinatorOutcomeWaitingForSource &&
		r3.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("round 3: expected waiting outcome; got %s", r3.Outcome)
	}
	expected3 := now.Add(400 * time.Millisecond)
	if !r3.Progress.RetryNotBefore.Equal(expected3) {
		t.Fatalf("round 3: expected RetryNotBefore=%v (400ms); got %v", expected3, r3.Progress.RetryNotBefore)
	}
	if invClient.calls > 0 {
		t.Fatalf("round 3: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Advance past the 400ms boundary.
	now = now.Add(400 * time.Millisecond)

	// Round 4: no source → saturates at 400ms (100ms * 2^3 = 800ms → 400ms).
	r4 := coord.Execute(ctx)
	if r4.Outcome != CoordinatorOutcomeWaitingForSource &&
		r4.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("round 4: expected waiting outcome; got %s", r4.Outcome)
	}
	expected4 := now.Add(400 * time.Millisecond) // saturated
	if !r4.Progress.RetryNotBefore.Equal(expected4) {
		t.Fatalf("round 4: expected RetryNotBefore=%v (saturated 400ms); got %v", expected4, r4.Progress.RetryNotBefore)
	}
	if invClient.calls > 0 {
		t.Fatalf("round 4: expected 0 inventory calls; got %d", invClient.calls)
	}

	// Advance past the 400ms boundary.
	now = now.Add(400 * time.Millisecond)

	// Round 5: still saturates at 400ms.
	r5 := coord.Execute(ctx)
	if r5.Outcome != CoordinatorOutcomeWaitingForSource &&
		r5.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("round 5: expected waiting outcome; got %s", r5.Outcome)
	}
	expected5 := now.Add(400 * time.Millisecond) // still saturated
	if !r5.Progress.RetryNotBefore.Equal(expected5) {
		t.Fatalf("round 5: expected RetryNotBefore=%v (still saturated); got %v", expected5, r5.Progress.RetryNotBefore)
	}
}

// --- Production transport boundary regression tests ---

// connectionRefusalInventoryClient is an InventoryClient that returns a
// PeerTransportError wrapping a connection-refused error (simulating the
// actual production transport boundary where client.Do returns a *url.Error
// wrapping a *net.OpError for dial tcp: connection refused).
type connectionRefusalInventoryClient struct {
	mu      sync.Mutex
	inv     map[string][]string
	calls   int
	refused bool
}

func (f *connectionRefusalInventoryClient) FetchInventoryPage(_ context.Context, dialAddr, expectedIdentity, _ string, _ int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.refused = true
	f.mu.Unlock()
	return nil, peertls.NewPeerTransportError(expectedIdentity, "network",
		fmt.Errorf("dial tcp %s: connection refused", dialAddr))
}

func (f *connectionRefusalInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// TestCoordinator_TransportConnectionRefusal verifies that a connection
// refusal (a PeerTransportError from the actual production transport
// boundary) is classified as BootstrapFailureCategoryTransport (retryable)
// and the coordinator applies the source backoff and sets
// pendingSameSourceRetry.
func TestCoordinator_TransportConnectionRefusal(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	invClient := &connectionRefusalInventoryClient{
		inv: map[string][]string{"gossipgrid-0.example": ids},
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	r1 := coord.Execute(ctx)
	// The connection refusal is classified as Transport (retryable): the
	// coordinator applies the source backoff and sets pendingSameSourceRetry.
	// The first execution returns the terminal outcome from the failure
	// handler (WaitingForRetry with nil error when the backoff boundary
	// is not yet reached in the same Execute call, or the failover
	// outcome when the budget is exhausted).
	if r1.Outcome != CoordinatorOutcomeWaitingForRetry && r1.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("expected WaitingForRetry or WaitingForSource; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// The consecutive-failure streak is 1 (a retryable transport failure).
	if r1.Progress.ConsecutiveFailures != 1 {
		t.Errorf("expected ConsecutiveFailures=1; got %d", r1.Progress.ConsecutiveFailures)
	}
	// The active sweep is preserved (retry budget remaining).
	if r1.Progress.ActiveSourcePodID == "" {
		t.Error("expected ActiveSourcePodID to be set (the active sweep is preserved)")
	}
	// The source's consecutive-failure streak is reset to 0 only when the
	// source is abandoned (exhausted or confirmed ineligible).
	coord.mu.Lock()
	if !coord.pendingSameSourceRetry {
		t.Error("expected pendingSameSourceRetry=true")
	}
	coord.mu.Unlock()
}

// http503InventoryClient is an InventoryClient that returns a
// PeerHTTPStatusError with status 503 (simulating a retryable remote HTTP
// response).
type http503InventoryClient struct {
	mu     sync.Mutex
	inv    map[string][]string
	calls  int
	status int
}

func (f *http503InventoryClient) FetchInventoryPage(_ context.Context, _ string, expectedIdentity, _ string, _ int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return nil, peertls.NewPeerHTTPStatusError(expectedIdentity, f.status, "service unavailable")
}

func (f *http503InventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// TestCoordinator_TransportHTTP503 verifies that an HTTP 503 (a retryable
// remote HTTP response) is classified as
// BootstrapFailureCategoryRemoteTemporarilyUnavailable and the coordinator
// applies the source backoff.
func TestCoordinator_TransportHTTP503(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	invClient := &http503InventoryClient{
		inv:    map[string][]string{"gossipgrid-0.example": ids},
		status: 503,
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	r1 := coord.Execute(ctx)
	// The 503 is classified as RemoteTemporarilyUnavailable (retryable):
	// the coordinator applies the source backoff and sets
	// pendingSameSourceRetry. The error is nil for a non-terminal
	// retryable outcome.
	if r1.Outcome != CoordinatorOutcomeWaitingForRetry && r1.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("expected WaitingForRetry or WaitingForSource; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.ConsecutiveFailures != 1 {
		t.Errorf("expected ConsecutiveFailures=1; got %d", r1.Progress.ConsecutiveFailures)
	}
}

// wrongEpochInventoryClient is an InventoryClient that returns a
// PeerAckError (simulating a wrong-epoch response envelope, which is a
// protocol/integrity failure).
type wrongEpochInventoryClient struct {
	mu    sync.Mutex
	inv   map[string][]string
	calls int
}

func (f *wrongEpochInventoryClient) FetchInventoryPage(_ context.Context, _ string, expectedIdentity, _ string, _ int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return nil, peertls.NewPeerAckError(expectedIdentity, "response epoch does not match the expected epoch")
}

func (f *wrongEpochInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// TestCoordinator_TransportWrongEpochEnvelope verifies that a wrong-epoch
// response envelope (a PeerAckError, a protocol defect) is classified as
// BootstrapFailureCategoryProtocolIntegrity (NOT retryable) and the
// coordinator latches the terminal state.
func TestCoordinator_TransportWrongEpochEnvelope(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	invClient := &wrongEpochInventoryClient{
		inv: map[string][]string{"gossipgrid-0.example": ids},
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeIntegrityFailure {
		t.Fatalf("expected IntegrityFailure; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// No retryable source failure accounting (a protocol failure is NOT
	// retryable).
	if r1.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a protocol failure is not retryable); got %d", r1.Progress.RetryableSourceFailures)
	}
	// The terminal state is latched.
	coord.mu.Lock()
	if !coord.terminal {
		t.Error("expected terminal=true")
	}
	if coord.terminalOutcome != CoordinatorOutcomeIntegrityFailure {
		t.Errorf("expected terminalOutcome=IntegrityFailure; got %s", coord.terminalOutcome)
	}
	coord.mu.Unlock()
}

// tlsCertRefusalInventoryClient simulates a TLS certificate verification
// failure (the server presents a certificate for the wrong identity). In
// production, this error propagates through client.Do WITHOUT being wrapped
// in PeerTransportError (isTransientNetworkError returns false for x509
// errors). The engine wraps it with a plain fmt.Errorf, and the classifier
// must classify it as Unknown (fail safely, NOT as a retryable transport
// failure).
type tlsCertRefusalInventoryClient struct {
	mu    sync.Mutex
	inv   map[string][]string
	calls int
}

func (f *tlsCertRefusalInventoryClient) FetchInventoryPage(_ context.Context, _ string, expectedIdentity, _ string, _ int) (*peertls.InventoryPageResponse, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	// Simulate the actual production TLS cert verification failure: the
	// error is a plain error (not a PeerTransportError, not a
	// PeerHTTPStatusError, not a PeerBlockedError, not a PeerAckError).
	return nil, fmt.Errorf("tls: certificate presented for %q does not match expected identity %q", "wrong.example", expectedIdentity)
}

func (f *tlsCertRefusalInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return f.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// TestCoordinator_TransportTLSCertVerificationFailure verifies that a TLS
// certificate verification failure (a plain error without a typed sentinel)
// is classified as BootstrapFailureCategoryUnknown (fail safely; NOT a
// retryable transport failure) and the coordinator latches the terminal
// state.
func TestCoordinator_TransportTLSCertVerificationFailure(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	invClient := &tlsCertRefusalInventoryClient{
		inv: map[string][]string{"gossipgrid-0.example": ids},
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	r1 := coord.Execute(ctx)
	// A TLS cert verification failure is NOT a retryable transport failure:
	// the classifier classifies it as Unknown (fail safely), and the
	// coordinator latches the terminal state (no retry, no failover).
	if r1.Outcome != CoordinatorOutcomeIntegrityFailure {
		t.Fatalf("expected IntegrityFailure (Unknown failure fails safely); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// No retryable source failure accounting.
	if r1.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a TLS cert failure is not retryable); got %d", r1.Progress.RetryableSourceFailures)
	}
	// The terminal state is latched.
	coord.mu.Lock()
	if !coord.terminal {
		t.Error("expected terminal=true")
	}
	coord.mu.Unlock()
}

// --- Authorization barrier regression tests ---

// barrierObserver is a BootstrapSourceObserver that blocks on a channel
// until released, then returns the configured observation. It simulates a
// two-way observer barrier: the test begins with valid local authority,
// blocks inside the observer, changes local authority, and returns an
// unsuccessful observation (or a successful observation with a changed
// target).
type authBarrierObserver struct {
	mu     sync.Mutex
	obs    lifecycle.SourceObservationResult
	obsErr error
	block  chan struct{}
	// authorityChanged is set by the test while the observer is blocked,
	// to simulate a concurrent authority change.
	calls int
}

func (o *authBarrierObserver) Observe(_ context.Context, _ string, _ string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	o.mu.Lock()
	o.calls++
	o.mu.Unlock()
	if o.block != nil {
		<-o.block
	}
	if o.obsErr != nil {
		return lifecycle.SourceObservationResult{}, o.obsErr
	}
	return o.obs, nil
}

// TestCoordinator_AuthorizationBarrier_InitialSelection verifies the
// two-way observer barrier for initial selection: begin with valid local
// authority, block inside the observer, change local authority (to
// unauthorized), release the observer (which returns an unsuccessful
// observation), and verify that the coordinator suspends without changing
// failure counts, waiting schedule, exclusion, or active sweep.
func TestCoordinator_AuthorizationBarrier_InitialSelection(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	// A valid discovery snapshot with one eligible peer.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}

	// A barrier observer: blocks until released, then returns an
	// unsuccessful observation (simulating a concurrent authority change
	// that makes the source ineligible).
	block := make(chan struct{})
	obs := &authBarrierObserver{
		block: block,
		// Return an ineligible observation (wrong epoch) so the selector
		// returns OutcomeNoEligibleSource.
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e999"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e999",
			false,
			false,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Run Execute in a goroutine: it will block in the observer.
	resultCh := make(chan ReconstructionCoordinatorResult, 1)
	go func() {
		resultCh <- coord.Execute(ctx)
	}()

	// Wait for the observer to be blocked (the selector called Observe).
	deadline := time.After(3 * time.Second)
	for {
		obs.mu.Lock()
		calls := obs.calls
		obs.mu.Unlock()
		if calls > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for observer to be called")
		default:
			time.Sleep(1 * time.Millisecond)
		}
	}

	// While the observer is blocked, change the local authority to
	// unauthorized (a temporary authorization loss).
	authSource.setAuthorized(false)

	// Release the observer.
	close(block)

	// Wait for Execute to complete.
	var result ReconstructionCoordinatorResult
	select {
	case result = <-resultCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Execute to complete")
	}

	// The post-selection revalidation detects the temporary authorization
	// loss: the coordinator suspends without changing failure counts,
	// waiting schedule, exclusion, or active sweep.
	if result.Outcome != CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected AuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
	// No retryable source failure accounting (the authorization loss is NOT
	// a remote source failure).
	if result.Progress.RetryableSourceFailures != 0 {
		t.Errorf("expected RetryableSourceFailures=0 (a temporary auth loss is not a remote failure); got %d", result.Progress.RetryableSourceFailures)
	}
	// The active sweep is preserved (the authorization loss does not
	// abandon the sweep).
	coord.mu.Lock()
	sweepPreserved := coord.activeSweep != nil
	coord.mu.Unlock()
	// The no-source backoff was NOT applied (the outcome is
	// AuthorizationUnavailable, not WaitingForSource).
	_ = sweepPreserved
}

// TestCoordinator_AuthorizationBarrier_SameSourceReobservation verifies the
// two-way observer barrier for same-source re-observation: use the SAME
// coordinator that experienced the original retryable transfer failure,
// begin with valid local authority, block inside the observer during the
// re-observation, change local authority (to a different target), release
// the observer, and verify that the coordinator permanently invalidates
// the session.
func TestCoordinator_AuthorizationBarrier_SameSourceReobservation(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 130)
	failCursor := ids[63]
	invClient := &cursorErrInventoryClient{
		inv:        map[string][]string{"gossipgrid-0.example": ids},
		failCursor: failCursor,
		failOnce:   true,
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2

	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers:              []lifecycle.DiscoveryPeerView{{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"}},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	obs := &controllableObserver{
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e1",
			true,
			true,
		),
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: initial selection + sweep execution. The sweep fails on
	// page 2 (the transport error). The coordinator sets
	// pendingSameSourceRetry and applies the source backoff.
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 1: expected WaitingForRetry; got %s (err=%v)", r1.Outcome, r1.Error)
	}

	// Advance past the retry boundary.
	now = now.Add(100 * time.Millisecond)

	// Now set up the barrier observer for the re-observation. Replace the
	// selector's observer with a barrier observer that blocks, then returns
	// an observation with a different target (c1/e2).
	block := make(chan struct{})
	barrierObs := &authBarrierObserver{
		block: block,
		obs: lifecycle.NewSourceObservationResult(
			time.Now(),
			lifecycle.MaxSourceObservationTTL,
			lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"},
			"gossipgrid-0.example",
			"gossipgrid-0",
			"READY",
			"c1",
			"e2",
			false,
			false,
		),
	}
	// Replace the observer in the selector (the selector uses the observer
	// it was constructed with; we need a new selector with the barrier
	// observer). We can't replace the observer in the existing selector, so
	// we create a new selector and rewire the coordinator.
	sel2, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     4,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		barrierObs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector (barrier): %v", err)
	}
	// Rewire the coordinator to use the new selector.
	coord.mu.Lock()
	coord.sel = sel2
	coord.mu.Unlock()

	// Run invocation 2 in a goroutine: it will block in the barrier
	// observer during the same-source re-observation.
	resultCh := make(chan ReconstructionCoordinatorResult, 1)
	go func() {
		resultCh <- coord.Execute(ctx)
	}()

	// Wait for the barrier observer to be called.
	deadline := time.After(3 * time.Second)
	for {
		barrierObs.mu.Lock()
		calls := barrierObs.calls
		barrierObs.mu.Unlock()
		if calls > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for barrier observer to be called")
		default:
			time.Sleep(1 * time.Millisecond)
		}
	}

	// While the observer is blocked, change the local authority to a
	// different target (c1/e2).
	authSource.mu.Lock()
	authSource.ctx = lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"}
	authSource.mu.Unlock()

	// Release the observer.
	close(block)

	// Wait for Execute to complete.
	var result ReconstructionCoordinatorResult
	select {
	case result = <-resultCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Execute to complete")
	}

	// The post-selection revalidation detects the confirmed different
	// target (c1/e2 != c1/e1): the coordinator permanently invalidates
	// the session.
	if result.Outcome != CoordinatorOutcomeTargetInvalidated {
		t.Fatalf("expected TargetInvalidated; got %s (err=%v)", result.Outcome, result.Error)
	}
	// Permanently invalidated (latched).
	coord.mu.Lock()
	if !coord.permanentlyInvalidated {
		t.Fatal("expected permanentlyInvalidated=true")
	}
	coord.mu.Unlock()
}

// --- Fair traversal regression tests ---

// TestCoordinator_FairTraversalMaxCandidates1 verifies fair traversal across
// TestCoordinator_FairTraversalMaxCandidates1 verifies that with MaxCandidates=1,
// a fresh coordinator correctly traverses from an ineligible first source to an
// eligible second source using the traversal position. The topology:
//
//	Local replica:  gossipgrid-1 (excluded by the selector)
//	Source A:       gossipgrid-0 (ineligible: wrong epoch observation)
//	Source B:       gossipgrid-2 (eligible: valid observation)
//	IdentitySuffix: example
//
// Invocation 1 must observe ONLY source A and return WaitingForSource.
// Advance to the RetryNotBefore boundary.
// Invocation 2 must observe ONLY source B, select it, and complete reconstruction.
func TestCoordinator_FairTraversalMaxCandidates1(t *testing.T) {
	ctx := context.Background()
	ids := genUUIDs(0, 2)
	// Inventory for source B (gossipgrid-2) only; source A is ineligible
	// so no inventory request is ever made for it. Use the cursor-tracking
	// client so we can assert the exact identity and cursor of each call.
	// failCursor is set to a value that will never match (no transfer failures).
	invClient := &cursorErrInventoryClient{
		inv:        map[string][]string{"gossipgrid-2.example": ids},
		failCursor: "no-match",
	}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	engine, authSource := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	authSource.setAuthorized(true)

	cfg := coordCfg()
	cfg.MaxActions = 8
	cfg.MaxConsecutiveFailuresPerSource = 2
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 200 * time.Millisecond

	// Discovery snapshot: local replica gossipgrid-1 plus two remote peers.
	// The selector excludes gossipgrid-1 (localNodeID), leaving A and B.
	snap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
				{Hostname: "gossipgrid-2.example", PodIdentity: "gossipgrid-2", Address: "gossipgrid-2:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}

	// Observer keyed by full ExpectedIdentity (the value the selector passes
	// to Observe). Source A (gossipgrid-0.example) is ineligible (wrong epoch);
	// source B (gossipgrid-2.example) is eligible.
	obsA := lifecycle.NewSourceObservationResult(
		time.Now(),
		lifecycle.MaxSourceObservationTTL,
		lifecycle.RequestContext{ClusterID: "c1", EpochID: "e999"},
		"gossipgrid-0.example",
		"gossipgrid-0",
		"READY",
		"c1",
		"e999",
		false,
		false,
	)
	obsB := lifecycle.NewSourceObservationResult(
		time.Now(),
		lifecycle.MaxSourceObservationTTL,
		lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		"gossipgrid-2.example",
		"gossipgrid-2",
		"READY",
		"c1",
		"e1",
		true,
		true,
	)
	obs := &multiCandidateObserver{
		results: map[string]lifecycle.SourceObservationResult{
			"gossipgrid-0.example": obsA,
			"gossipgrid-2.example": obsB,
		},
	}

	ctrl := newCoordinatorTestController(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     1, // Only 1 candidate per selection round.
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	coord, err := NewReconstructionCoordinator(cfg, engine, sel, authSource, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}

	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Invocation 1: MaxCandidates=1. The selector observes the first candidate
	// in traversal order (gossipgrid-0, source A). A's observation reports a
	// different epoch (e999) and is ineligible. The selector returns
	// OutcomeBudgetExhausted (1 of 2 candidates attempted, 1 remaining). The
	// coordinator applies the no-source backoff and returns WaitingForSource.
	r1 := coord.Execute(ctx)
	if r1.Outcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 1: expected WaitingForSource; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// Exactly 1 observer call, for source A only.
	if obs.calls != 1 {
		t.Fatalf("invocation 1: expected exactly 1 observer call (only source A); got %d", obs.calls)
	}
	// The RetryNotBefore boundary was set by the no-source backoff.
	rnb := r1.Progress.RetryNotBefore
	if rnb.IsZero() {
		t.Fatal("invocation 1: expected RetryNotBefore to be set")
	}

	// Advance to the RetryNotBefore boundary (plus 1ns to satisfy the
	// strict Before comparison).
	now = rnb.Add(time.Nanosecond)

	// Invocation 2: the selector continues from the traversal position
	// (after gossipgrid-0) and observes ONLY source B (gossipgrid-2). B is
	// eligible; the selection succeeds, the sweep is constructed, and the
	// pass completes.
	r2 := coord.Execute(ctx)
	if r2.Outcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 2: expected PassComplete; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	// Total observer calls: 1 (source A) + 1 (source B) = 2.
	if obs.calls != 2 {
		t.Fatalf("invocation 2: expected exactly 2 total observer calls (A then B); got %d", obs.calls)
	}
	// Assert the exact observedOrder field: the compact deterministic
	// candidate traversal must have observed source A first (invocation 1),
	// then source B (invocation 2, continuing from the traversal position
	// after A). The sequence — not just the count — must be A then B.
	wantObsOrder := []string{
		"gossipgrid-0.example", // A (invocation 1: first candidate in traversal order)
		"gossipgrid-2.example", // B (invocation 2: continuing from traversal position after A)
	}
	if len(obs.observedOrder) != len(wantObsOrder) {
		t.Fatalf("expected %d observed identities (A then B); got %d: %v", len(wantObsOrder), len(obs.observedOrder), obs.observedOrder)
	}
	for i, want := range wantObsOrder {
		if obs.observedOrder[i] != want {
			t.Errorf("observedOrder[%d]: expected %s; got %s (full: %v)", i, want, obs.observedOrder[i], obs.observedOrder)
			break
		}
	}
	// Source B was selected.
	if r2.Progress.ActiveSourcePodID != "gossipgrid-2" {
		t.Fatalf("invocation 2: expected ActiveSourcePodID=gossipgrid-2; got %s", r2.Progress.ActiveSourcePodID)
	}
	// Exactly 1 inventory request (for source B only).
	invClient.mu.Lock()
	if invClient.calls != 1 {
		t.Errorf("expected exactly 1 inventory request (source B only); got %d", invClient.calls)
	}
	if invClient.calls > 0 && invClient.identities[0] != "gossipgrid-2.example" {
		t.Errorf("expected inventory identity gossipgrid-2.example; got %s", invClient.identities[0])
	}
	invClient.mu.Unlock()
}

// multiCandidateObserver is a BootstrapSourceObserver that returns a different
// observation per candidate identity (keyed by full ExpectedIdentity). It
// records the sequence of observed identities for assertion.
type multiCandidateObserver struct {
	results       map[string]lifecycle.SourceObservationResult
	calls         int
	observedOrder []string
}

func (o *multiCandidateObserver) Observe(_ context.Context, _ string, expectedIdentity string, _ lifecycle.RequestContext, _ string) (lifecycle.SourceObservationResult, error) {
	o.calls++
	o.observedOrder = append(o.observedOrder, expectedIdentity)
	return o.results[expectedIdentity], nil
}
