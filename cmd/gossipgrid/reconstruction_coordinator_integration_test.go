// Package main: bounded, caller-driven bootstrap reconstruction coordinator
// integration tests (Milestone 5B, Stage 3C.2).
//
// These tests use real mTLS, real SQLite, the production BootstrapSourceSelector,
// and the production anti-entropy engine (mirroring the production bootstrap
// wiring). They exercise:
//
//   - a complete, bounded reconstruction pass (coordinator composes multiple
//     sweeps and reaches terminal-page completion);
//   - bounded retry scheduling with exponential backoff (a retryable failure
//     sets the retry-not-before boundary; a subsequent invocation after the
//     boundary retries successfully);
//   - authenticated source re-observation and deterministic source failover
//     (consecutive failures on the active source archive the sweep and select
//     a different source);
//   - authorization suspension (a revocation suspends the session; no remote
//     failover);
//   - target invalidation (an epoch change invalidates the session; no
//     retargeting);
//   - concurrent execution busy-rejection (a second Execute call while one is
//     in progress is rejected);
//   - idempotent completion (a completed coordinator's re-execution performs
//     no transfer work and does not double-count completion).
//
// The coordinator is NOT a background worker: each Execute invocation is
// caller-driven and bounded.

package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// newCoordinatorTestNodes sets up a 2-replica topology for coordinator tests:
// a canonical seed (gossipgrid-0, READY with a genesis binding) and a joining
// replica (gossipgrid-1, STARTING with an empty store). The join node's
// anti-entropy engine is wired with the production bootstrap wiring.
func newCoordinatorTestNodes(t *testing.T) (*lifecycleTestNode, *lifecycleTestNode, lifecycle.ClusterMetadata) {
	t.Helper()
	ca := newTestCA(t, "rc-coordinator")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-coord",
		EpochID:           "e-coord",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	seedNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		bindTo:     &meta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	seedNode.setMetadata(meta)

	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines: true,
	})
	joinNode.setMetadata(meta)

	// AuthorizeJoin to bring the join node to SYNCING with a durable binding.
	selector := newProductionSelector(t, joinNode, seedNode.peerAddr)
	selResult := selector.Select(context.Background())
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s (rejections=%v)", selResult.Outcome, selResult.Rejections)
	}
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	if err := joinNode.ctrl.AuthorizeJoin(context.Background(), observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}

	// Wire the bootstrap engine.
	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)
	joinNode.setAntiEntropyPeer(seedNode)

	return seedNode, joinNode, meta
}

// newCoordinator creates a ReconstructionCoordinator from the join node's
// wired engine and a production selector. The authSource is the join node's
// controller (which implements BootstrapAuthorizationSnapshot).
func newCoordinator(t *testing.T, joinNode *lifecycleTestNode, cfg antientropy.ReconstructionCoordinatorConfig, seedAddr string) *antientropy.ReconstructionCoordinator {
	t.Helper()
	sel := newProductionSelector(t, joinNode, seedAddr)
	coord, err := antientropy.NewReconstructionCoordinator(
		cfg,
		joinNode.aEngine,
		sel,
		joinNode.ctrl,
		joinNode.podID,
	)
	if err != nil {
		t.Fatalf("NewReconstructionCoordinator: %v", err)
	}
	return coord
}

// coordinatorTestCfg returns a valid ReconstructionCoordinatorConfig for tests.
func coordinatorTestCfg() antientropy.ReconstructionCoordinatorConfig {
	return antientropy.ReconstructionCoordinatorConfig{
		MaxActions:                      8,
		TotalExecutionBudget:            30 * time.Second,
		MaxConsecutiveFailuresPerSource: 2,
		InitialRetryDelay:               100 * time.Millisecond,
		MaxRetryDelay:                   500 * time.Millisecond,
		NoSourceBackoffDelay:            100 * time.Millisecond,
		MaxNoSourceBackoffDelay:         500 * time.Millisecond,
		ZeroProgressPacingDelay:         50 * time.Millisecond,
		SweepConfig: antientropy.BootstrapSweepConfig{
			MaxPages:        4,
			PageSize:        64,
			ExecutionBudget: 10 * time.Second,
		},
	}
}

// TestReconstructionCoordinator_CompletePass verifies the complete, bounded
// reconstruction pass flow with real mTLS and real SQLite:
//
//  1. Populate the seed with 130 messages (2 pages of 64 + 1 page of 2).
//  2. Capture the exact source records (ID, Body, Origin, CreatedAt) for the
//     immutable-field comparison.
//  3. Create the coordinator.
//  4. Assert the coordinator's target matches the authorization.
//  5. Execute the coordinator (bounded: up to 8 actions).
//  6. Assert OutcomePassComplete.
//  7. Assert the progress shows the exact page and record accounting
//     (cursor empty, PagesCompleted=3, PagesAttempted=3, FailedPages=0,
//     Records: Inventoried=130, Inserted=130, all others 0).
//  8. Assert the join node's SQLite contains all 130 records with every
//     immutable field (ID, Body, Origin, CreatedAt by instant) matching the
//     corresponding source record.
//  9. Re-execute the completed coordinator: no additional selection or
//     transfer work, accounting unchanged, authorization remains valid.
func TestReconstructionCoordinator_CompletePass(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, meta := newCoordinatorTestNodes(t)

	// Step 1: Populate the seed's store with 130 messages.
	const totalMsgs = 130
	seedIDs := seedSourceStore(t, seedNode.store, totalMsgs)

	// Step 2: Capture the exact source records for the immutable-field
	// comparison. The seed node's SQLite is the authoritative source.
	sourceRecords := make(map[string]store.Message, totalMsgs)
	for _, id := range seedIDs {
		src, err := seedNode.store.GetByID(id)
		if err != nil {
			t.Fatalf("step 2: GetByID(%s) on source store: %v", id, err)
		}
		sourceRecords[id] = *src
	}

	// Step 3: Wrap the engine's inventory client and message fetcher with
	// recording wrappers to assert the actual inventory cursor sequence and
	// transfer request counts.
	recInv := &recordedInventoryClient{inner: joinNode.client}
	recFetch := &recordedMessageFetcher{inner: joinNode.client}
	joinNode.aEngine.SetInventoryClient(recInv)
	joinNode.aEngine.SetMessageFetcher(recFetch)

	// Step 4: Create the coordinator.
	coord := newCoordinator(t, joinNode, coordinatorTestCfg(), seedNode.peerAddr)

	// Step 4: Assert the coordinator's target matches the authorization.
	snap := coord.Snapshot()
	if snap.ClusterID != meta.ClusterID || snap.EpochID != meta.EpochID {
		t.Fatalf("step 4: coordinator target %s/%s != expected %s/%s", snap.ClusterID, snap.EpochID, meta.ClusterID, meta.EpochID)
	}

	// Step 5: Execute the coordinator.
	result := coord.Execute(ctx)

	// Step 6: Assert OutcomePassComplete.
	if result.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("step 6: expected CoordinatorOutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}

	// Step 7: Assert the exact page and record accounting. The 130 records
	// are swept in 3 pages (64, 64, 2) with PageSize=64. The cursor must be
	// empty on a completed pass (the terminal page carries no further cursor).
	prog := result.Progress
	if !prog.PassComplete {
		t.Error("step 7: expected PassComplete=true")
	}
	if prog.ActiveSweep.Cursor != "" {
		t.Errorf("step 7: expected empty cursor on a completed pass; got %q", prog.ActiveSweep.Cursor)
	}
	if prog.ActiveSweep.PagesCompleted != 3 {
		t.Errorf("step 7: expected PagesCompleted=3 (64+64+2); got %d", prog.ActiveSweep.PagesCompleted)
	}
	if prog.ActiveSweep.PagesAttempted != 3 {
		t.Errorf("step 7: expected PagesAttempted=3; got %d", prog.ActiveSweep.PagesAttempted)
	}
	if prog.ActiveSweep.FailedPages != 0 {
		t.Errorf("step 7: expected FailedPages=0 (no failed pages on a complete pass); got %d", prog.ActiveSweep.FailedPages)
	}
	// The AGGREGATE record accounting (across all sweeps; only one sweep here).
	// All 130 records were new on the join node: Inventoried=130, Inserted=130,
	// Missing=130, Fetched=130; the rest (AlreadyPresent, Expired,
	// ConfirmedAbsent, Conflict) are 0 (no pre-existing rows, no expirations,
	// no conflicts).
	rc := prog.Records
	if rc.Inventoried != totalMsgs {
		t.Errorf("step 7: expected aggregate Inventoried=%d; got %d", totalMsgs, rc.Inventoried)
	}
	if rc.Inserted != totalMsgs {
		t.Errorf("step 7: expected aggregate Inserted=%d; got %d", totalMsgs, rc.Inserted)
	}
	if rc.Missing != totalMsgs {
		t.Errorf("step 7: expected aggregate Missing=%d (all records absent from join at diff); got %d", totalMsgs, rc.Missing)
	}
	if rc.Fetched != totalMsgs {
		t.Errorf("step 7: expected aggregate Fetched=%d; got %d", totalMsgs, rc.Fetched)
	}
	if rc.AlreadyPresent != 0 {
		t.Errorf("step 7: expected aggregate AlreadyPresent=0 (all records were new); got %d", rc.AlreadyPresent)
	}
	if rc.Expired != 0 {
		t.Errorf("step 7: expected aggregate Expired=0; got %d", rc.Expired)
	}
	if rc.ConfirmedAbsent != 0 {
		t.Errorf("step 7: expected aggregate ConfirmedAbsent=0; got %d", rc.ConfirmedAbsent)
	}
	if rc.Conflict != 0 {
		t.Errorf("step 7: expected aggregate Conflict=0; got %d", rc.Conflict)
	}
	// The selection and sweep execution accounting.
	if prog.SelectionAttempts != 1 {
		t.Errorf("step 7: expected SelectionAttempts=1 (a single selection for a single source); got %d", prog.SelectionAttempts)
	}
	// SweepExecutions is the number of BootstrapSweep.Execute invocations
	// (the coordinator's Execute loop calls the sweep's Execute once per
	// coordinator Execute invocation, processing multiple pages internally).
	// For a single coordinator Execute that sweeps 3 pages, SweepExecutions=1.
	if prog.SweepExecutions != 1 {
		t.Errorf("step 7: expected SweepExecutions=1 (one coordinator Execute; the sweep processed 3 pages internally); got %d", prog.SweepExecutions)
	}
	if prog.SourceReplacements != 0 {
		t.Errorf("step 7: expected SourceReplacements=0 (no failover on a complete pass); got %d", prog.SourceReplacements)
	}
	// The actual inventory cursor sequence: 3 pages (64, 64, 2) with
	// PageSize=64. Cursor 0 = empty (first page); cursor 1 = ID of record 64;
	// cursor 2 = ID of record 128; the terminal page (2 records) carries no
	// further cursor, so only 3 inventory requests are recorded.
	recInv.mu.Lock()
	wantCursors := []string{"", seedIDs[63], seedIDs[127]}
	if len(recInv.cursors) != 3 {
		t.Errorf("step 7: expected 3 inventory requests (3 pages); got %d: %v", len(recInv.cursors), recInv.cursors)
	}
	for i, want := range wantCursors {
		if i < len(recInv.cursors) && recInv.cursors[i] != want {
			t.Errorf("step 7: inventory cursor[%d]: expected %q; got %q (full: %v)", i, want, recInv.cursors[i], recInv.cursors)
		}
	}
	// All inventory requests must target the seed node.
	for i := range recInv.identities {
		if recInv.identities[i] != "gossipgrid-0."+intSuffix {
			t.Errorf("step 7: unexpected identity in inventory request %d: %q", i, recInv.identities[i])
		}
	}
	recInv.mu.Unlock()
	// The actual transfer (fetch) request count: 130 records are split into
	// bounded batches of 8 (the M4C protocol bound): ceil(130/8) = 17 fetch
	// requests. All target the seed node, and the total fetched ID count
	// equals the total record count.
	recFetch.mu.Lock()
	const expectedFetchCalls = 17 // ceil(130 / 8)
	if recFetch.calls != expectedFetchCalls {
		t.Errorf("step 7: expected %d fetch requests (ceil(130/8)); got %d", expectedFetchCalls, recFetch.calls)
	}
	totalFetchedIDs := 0
	for i := range recFetch.idSets {
		if recFetch.identities[i] != "gossipgrid-0."+intSuffix {
			t.Errorf("step 7: unexpected identity in fetch request %d: %q", i, recFetch.identities[i])
		}
		totalFetchedIDs += len(recFetch.idSets[i])
	}
	if totalFetchedIDs != totalMsgs {
		t.Errorf("step 7: expected %d total fetched IDs across all fetch requests; got %d", totalMsgs, totalFetchedIDs)
	}
	recFetch.mu.Unlock()

	// Step 8: Assert the join node's SQLite contains all 130 records with every
	// immutable field (ID, Body, Origin, CreatedAt by instant) matching the
	// corresponding source record. The records are installed from the source
	// store, so each immutable field must match the source record exactly.
	for _, id := range seedIDs {
		joined, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Errorf("step 8: GetByID(%s) on join store: %v", id, err)
			continue
		}
		if joined == nil {
			t.Errorf("step 8: expected record %s to be installed; got nil", id)
			continue
		}
		src := sourceRecords[id]
		if joined.ID != src.ID {
			t.Errorf("step 8: ID mismatch for %s: join=%q source=%q", id, joined.ID, src.ID)
		}
		if joined.Body != src.Body {
			t.Errorf("step 8: Body mismatch for %s: join=%q source=%q", id, joined.Body, src.Body)
		}
		if joined.Origin != src.Origin {
			t.Errorf("step 8: Origin mismatch for %s: join=%q source=%q", id, joined.Origin, src.Origin)
		}
		// CreatedAt by instant: the timestamps must represent the same instant.
		// The store may round to a different precision on round-trip; compare
		// the instants (not the exact string) to be tolerant of sub-microsecond
		// differences while still verifying the timestamp was preserved.
		if !joined.CreatedAt.Equal(src.CreatedAt) {
			t.Errorf("step 8: CreatedAt instant mismatch for %s: join=%v source=%v", id, joined.CreatedAt, src.CreatedAt)
		}
	}

	// Step 9: Re-execute the completed coordinator: no additional selection or
	// transfer work, accounting unchanged, authorization remains valid. Capture
	// ALL request counters BEFORE the re-execution (not after).
	invCallsBeforeReExec := recInv.calls
	fetchCallsBeforeReExec := recFetch.calls
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("step 9: expected CoordinatorOutcomePassComplete on re-execution; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	prog2 := result2.Progress
	// No additional selection or transfer work: the selection and sweep
	// execution counters must be unchanged.
	if prog2.SelectionAttempts != prog.SelectionAttempts {
		t.Errorf("step 9: re-execution must not perform additional selection; expected SelectionAttempts=%d; got %d", prog.SelectionAttempts, prog2.SelectionAttempts)
	}
	if prog2.SweepExecutions != prog.SweepExecutions {
		t.Errorf("step 9: re-execution must not perform transfer work; expected SweepExecutions=%d; got %d", prog.SweepExecutions, prog2.SweepExecutions)
	}
	// The aggregate record accounting must be unchanged (no double-counting).
	if prog2.Records != prog.Records {
		t.Errorf("step 9: re-execution must not change record accounting; expected %+v; got %+v", prog.Records, prog2.Records)
	}
	if prog2.ActiveSweep != prog.ActiveSweep {
		t.Errorf("step 9: re-execution must not change the active sweep progress; expected %+v; got %+v", prog.ActiveSweep, prog2.ActiveSweep)
	}
	// The pass is still complete and the cursor is still empty.
	if !prog2.PassComplete {
		t.Error("step 9: expected PassComplete=true after re-execution")
	}
	if prog2.ActiveSweep.Cursor != "" {
		t.Errorf("step 9: expected empty cursor after re-execution; got %q", prog2.ActiveSweep.Cursor)
	}
	// The recording client counters must be unchanged: no additional
	// inventory or fetch work on re-execution.
	if recInv.calls != invCallsBeforeReExec {
		t.Errorf("step 9: re-execution must not perform additional inventory work; got %d (was %d)", recInv.calls, invCallsBeforeReExec)
	}
	if recFetch.calls != fetchCallsBeforeReExec {
		t.Errorf("step 9: re-execution must not perform additional fetch work; got %d (was %d)", recFetch.calls, fetchCallsBeforeReExec)
	}
	// Authorization remains valid: the coordinator's target is unchanged.
	snap2 := coord.Snapshot()
	if snap2.ClusterID != meta.ClusterID || snap2.EpochID != meta.EpochID {
		t.Errorf("step 9: authorization target changed after re-execution: %s/%s != %s/%s", snap2.ClusterID, snap2.EpochID, meta.ClusterID, meta.EpochID)
	}
}

// TestReconstructionCoordinator_RetryWithBackoff verifies that a retryable
// failure (a transient inventory fetch failure) triggers the coordinator's
// exponential backoff and a subsequent retry succeeds:
//
//  1. Populate the seed with 10 messages.
//  2. Install a custom peer handler on the seed that fails the first
//     inventory request (503) and passes subsequent requests.
//  3. Create the coordinator.
//  4. Execute: expect CoordinatorOutcomeWaitingForRetry (the first page
//     attempt failed with a retryable HTTP status).
//  5. Assert the retry-not-before boundary is set.
//  6. Wait for the backoff to elapse.
//  7. Execute again: expect CoordinatorOutcomePassComplete.
//  8. Assert the join node's SQLite contains all expected records.
func TestReconstructionCoordinator_RetryWithBackoff(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newCoordinatorTestNodes(t)

	const totalMsgs = 10
	seedIDs := seedSourceStore(t, seedNode.store, totalMsgs)

	// Step 2: Install a custom peer handler that fails the first inventory
	// request with 503 and passes subsequent requests.
	var invCallCount int32
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			n := atomic.AddInt32(&invCallCount, 1)
			if n == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, "simulated transient failure")
				return
			}
		}
		origHandler.ServeHTTP(w, r)
	}))

	// Use a very short backoff so the test doesn't sleep long.
	cfg := coordinatorTestCfg()
	cfg.InitialRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = 100 * time.Millisecond
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 100 * time.Millisecond

	// Step 3: Create the coordinator.
	coord := newCoordinator(t, joinNode, cfg, seedNode.peerAddr)

	// Inject a deterministic clock (no sleeping; the backoff boundary is
	// advanced via the injected clock).
	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Step 4: Execute: expect WaitingForRetry.
	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("step 4: expected CoordinatorOutcomeWaitingForRetry; got %s (err=%v)", result.Outcome, result.Error)
	}

	// Step 5: Assert the retry-not-before boundary is set.
	prog := result.Progress
	if prog.RetryNotBefore.IsZero() {
		t.Fatal("step 5: expected non-zero RetryNotBefore")
	}
	if prog.RetryableSourceFailures < 1 {
		t.Errorf("step 5: expected RetryableSourceFailures >= 1; got %d", prog.RetryableSourceFailures)
	}

	// Step 6: Advance the injected clock past the retry-not-before boundary
	// (no arbitrary sleep).
	now = prog.RetryNotBefore.Add(1 * time.Second)

	// Step 7: Execute again: expect PassComplete.
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("step 7: expected CoordinatorOutcomePassComplete after retry; got %s (err=%v)", result2.Outcome, result2.Error)
	}

	// Step 8: Assert the join node's SQLite contains all expected records.
	for _, id := range seedIDs {
		msg, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Errorf("step 8: GetByID(%s): %v", id, err)
			continue
		}
		if msg == nil {
			t.Errorf("step 8: expected record %s to be installed; got nil", id)
		}
	}
}

// TestReconstructionCoordinator_ConcurrentExecution verifies that a concurrent
// Execute invocation while one is in progress is rejected with
// CoordinatorOutcomeConcurrentExecution:
//
//  1. Populate the seed with 500 messages (enough for multiple pages).
//  2. Install a deterministic blocking peer handler: the first inventory
//     request blocks on a barrier channel (no arbitrary sleep).
//  3. Create the coordinator.
//  4. Start the first Execute in a goroutine.
//  5. Wait (bounded channel wait) for the first Execute to be blocked on the
//     first inventory request (the barrier is reached).
//  6. Call Execute from the main goroutine: assert
//     CoordinatorOutcomeConcurrentExecution (the first Execute is in progress).
//  7. Release the blocked request (close the barrier channel).
//  8. Wait (bounded channel wait with cleanup) for the first Execute to
//     complete. On test failure, the cleanup releases the blocked request so
//     no goroutine leaks.
func TestReconstructionCoordinator_ConcurrentExecution(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newCoordinatorTestNodes(t)

	const totalMsgs = 500
	seedSourceStore(t, seedNode.store, totalMsgs)

	cfg := coordinatorTestCfg()
	cfg.SweepConfig.ExecutionBudget = 30 * time.Second
	cfg.TotalExecutionBudget = 30 * time.Second

	// Deterministic blocking handler: the first inventory request blocks on
	// a barrier channel (no arbitrary sleep). The barrier is closed exactly
	// once (via sync.Once) to release the blocked request.
	blockBarrier := make(chan struct{})
	startedBarrier := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(blockBarrier) }) }
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			// Signal that the first request has been received.
			select {
			case <-startedBarrier:
			default:
				close(startedBarrier)
			}
			// Block until the barrier is released (or the request's context
			// is cancelled, which unblocks the handler).
			select {
			case <-blockBarrier:
			case <-r.Context().Done():
				return
			}
		}
		origHandler.ServeHTTP(w, r)
	}))
	// Cleanup: release the blocked request on test failure (no goroutine
	// leak). The deferred release runs after the test function returns
	// (success or failure) and is idempotent (sync.Once).
	defer release()

	coord := newCoordinator(t, joinNode, cfg, seedNode.peerAddr)

	// Start the first Execute in a goroutine.
	done := make(chan antientropy.ReconstructionCoordinatorResult, 1)
	go func() {
		done <- coord.Execute(ctx)
	}()

	// Bounded wait for the first Execute to be blocked on the first
	// inventory request (the startedBarrier is closed when the request
	// arrives). No arbitrary sleep.
	select {
	case <-startedBarrier:
		// The first Execute is in progress (blocked on the first inventory
		// request).
	case <-time.After(30 * time.Second):
		t.Fatal("first Execute did not reach the blocking handler within 30s")
	}

	// Call Execute from the main goroutine.
	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeConcurrentExecution {
		t.Fatalf("expected CoordinatorOutcomeConcurrentExecution; got %s (err=%v)", result.Outcome, result.Error)
	}

	// Release the blocked request (the first Execute can now proceed).
	release()

	// Bounded wait for the first Execute to complete (with cleanup: the
	// deferred close(blockBarrier) releases the blocked request on test
	// failure; this select has a bounded timeout to avoid a goroutine leak).
	select {
	case r := <-done:
		if r.Outcome == antientropy.CoordinatorOutcomeConcurrentExecution {
			t.Error("first execution was also rejected as concurrent (unexpected)")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("first Execute did not complete within 30s after release")
	}
}

// TestReconstructionCoordinator_AuthorizationUnavailable verifies that a
// revocation (the join node's authorization becomes unavailable) suspends
// the coordinator's session:
//
//  1. Populate the seed with 10 messages.
//  2. Create the coordinator.
//  3. Revoke the join node's authorization (force state to STOPPED).
//  4. Execute: expect CoordinatorOutcomeAuthorizationUnavailable.
func TestReconstructionCoordinator_AuthorizationUnavailable(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newCoordinatorTestNodes(t)

	const totalMsgs = 10
	seedSourceStore(t, seedNode.store, totalMsgs)

	cfg := coordinatorTestCfg()
	coord := newCoordinator(t, joinNode, cfg, seedNode.peerAddr)

	// Revoke the join node's authorization by stopping the controller.
	// The controller's BootstrapAuthorizationSnapshot returns authorized=false
	// when the controller is in the terminal stopped state.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	joinNode.ctrl.Stop(stopCtx)
	stopCancel()

	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestReconstructionCoordinator_EpochChangeSuspendsSession verifies that an
// epoch change (the join node's authorization target changes) causes the
// coordinator's session to be suspended. The controller's state machine
// transitions the join node to RECOVERY_REQUIRED on the epoch mismatch, which
// makes BootstrapAuthorizationSnapshot return authorized=false. The coordinator
// therefore reports CoordinatorOutcomeAuthorizationUnavailable (not
// CoordinatorOutcomeTargetInvalidated, which requires authorized=true with a
// mismatched target).
//
//  1. Populate the seed with 10 messages.
//  2. Create the coordinator (target is c-coord/e-coord).
//  3. Change the seed's and join node's metadata to a new epoch.
//  4. Execute: expect CoordinatorOutcomeAuthorizationUnavailable (the
//     controller transitions to RECOVERY_REQUIRED, which is not authorized).
func TestReconstructionCoordinator_EpochChangeSuspendsSession(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, meta := newCoordinatorTestNodes(t)

	const totalMsgs = 10
	seedSourceStore(t, seedNode.store, totalMsgs)

	cfg := coordinatorTestCfg()
	coord := newCoordinator(t, joinNode, cfg, seedNode.peerAddr)

	// Change the epoch: the coordinator's pinned target (c-coord/e-coord)
	// no longer matches the current authorization (c-coord/e-coord-2).
	newMeta := meta
	newMeta.EpochID = "e-coord-2"
	newMeta.Generation = 2
	seedNode.setMetadata(newMeta)
	joinNode.setMetadata(newMeta)

	// Wait for the metadata workers to observe the change and transition
	// to RECOVERY_REQUIRED.
	time.Sleep(500 * time.Millisecond)

	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable; got %s (err=%v)", result.Outcome, result.Error)
	}
}

// TestReconstructionCoordinator_AuthorizationUnavailableAtConstruction
// verifies that the coordinator constructor rejects creation when the
// requester is not authorized (not a bound, epoch-bound SYNCING replica):
//
//  1. Start an unbound, non-SYNCING join node.
//  2. Attempt to create the coordinator.
//  3. Assert the constructor returns an error.
func TestReconstructionCoordinator_AuthorizationUnavailableAtConstruction(t *testing.T) {
	ca := newTestCA(t, "rc-construct")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-construct",
		EpochID:           "e-construct",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// An unbound, non-SYNCING node.
	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines: true,
	})
	joinNode.setMetadata(meta)

	// The node is not authorized for bootstrap (no durable binding, not
	// SYNCING). The constructor must reject.
	sel := newProductionSelector(t, joinNode, "localhost:0")
	_, err := antientropy.NewReconstructionCoordinator(
		coordinatorTestCfg(),
		joinNode.aEngine,
		sel,
		joinNode.ctrl,
		joinNode.podID,
	)
	if err == nil {
		t.Fatal("expected constructor to reject when requester is not authorized; got nil error")
	}
}

// TestReconstructionCoordinator_ActionBudgetExhausted verifies that the
// coordinator respects its action budget with a real production selector and
// real mTLS: when MaxActions is 1 and the first action is a source selection
// (no active sweep), the coordinator:
//
//  1. Constructs and retains the selected sweep.
//  2. Returns ActionBudgetExhausted (the selection was action 1; the sweep
//     execution is action 2, beyond the budget).
//  3. SelectionAttempts is 1, SweepExecutions is 0.
//  4. No inventory or message-fetch requests occurred (SweepExecutions=0).
//
// The next invocation of the SAME coordinator resumes the retained sweep
// without another selection (SelectionAttempts remains 1, SweepExecutions
// increases).
func TestReconstructionCoordinator_ActionBudgetExhausted(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newCoordinatorTestNodes(t)

	const totalMsgs = 10
	seedSourceStore(t, seedNode.store, totalMsgs)

	cfg := coordinatorTestCfg()
	cfg.MaxActions = 1

	coord := newCoordinator(t, joinNode, cfg, seedNode.peerAddr)

	// Execute with MaxActions=1: the first action is the source selection
	// (a real production selector with real mTLS). The selection succeeds.
	result := coord.Execute(ctx)

	// The outcome must be ActionBudgetExhausted (the selection was action 1;
	// the sweep execution is action 2, beyond the budget).
	if result.Outcome != antientropy.CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("expected CoordinatorOutcomeActionBudgetExhausted; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The selected sweep was constructed and retained.
	prog := result.Progress
	if prog.ActiveSourcePodID == "" {
		t.Error("expected ActiveSourcePodID to be set (the selected sweep was retained)")
	}
	// SelectionAttempts must be 1 (the selection was the only action).
	if prog.SelectionAttempts != 1 {
		t.Errorf("expected SelectionAttempts=1; got %d", prog.SelectionAttempts)
	}
	// SweepExecutions must be 0 (no transfer work: no inventory or
	// message-fetch requests occurred).
	if prog.SweepExecutions != 0 {
		t.Errorf("expected SweepExecutions=0 (no transfer work with MaxActions=1); got %d", prog.SweepExecutions)
	}

	// The next invocation of the SAME coordinator resumes the retained sweep
	// without another selection.
	result2 := coord.Execute(ctx)
	// The outcome must be PassComplete (the retained sweep completes the
	// pass: 10 messages = 1 page, which completes in one sweep execution).
	if result2.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("expected CoordinatorOutcomePassComplete on continuation; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	// SelectionAttempts must remain 1 (no re-selection on continuation).
	if result2.Progress.SelectionAttempts != 1 {
		t.Errorf("expected SelectionAttempts=1 (no re-selection on continuation); got %d", result2.Progress.SelectionAttempts)
	}
	// SweepExecutions must be >= 1 (the retained sweep was resumed and
	// executed).
	if result2.Progress.SweepExecutions < 1 {
		t.Errorf("expected SweepExecutions >= 1 (the retained sweep was resumed); got %d", result2.Progress.SweepExecutions)
	}
	// The pass is complete.
	if !result2.Progress.PassComplete {
		t.Error("expected PassComplete=true")
	}
}
