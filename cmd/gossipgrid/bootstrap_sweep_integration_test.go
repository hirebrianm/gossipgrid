// Package main: real end-to-end bootstrap sweep integration test
// (Milestone 5B, Stage 3C.1). These tests use independent SQLite stores,
// distinct workload certificates, real TLS 1.3 mTLS, the production peer
// handlers, the production peer client, the production anti-entropy engine,
// the production bootstrap wiring (wireBootstrapEngine), the production
// lifecycle controller, the production BootstrapSourceSelector (Stage 3A+3B+
// 3C.1 composition), and an injected deterministic authoritative metadata
// source.
//
// The tests verify the full bounded sweep flow: a SYNCING requester (bound
// to the same cluster/epoch as a READY source) performs a caller-driven,
// bounded, resumable bootstrap sweep using the production BootstrapSweep
// (internal/antientropy) with the production wiring. The sweep composes
// multiple Stage 2 page transfers into a bounded sweep pinned to a fixed
// source and authoritative target.
//
// The tests use the production BootstrapSourceSelector (not a manually
// constructed SelectionResult) with the join node's production peer client
// (joinNode.client, with its normal lifecycle-aware providers) and a
// deterministic discovery snapshot. Request counters are local to each test
// (not package-global). No auto-retries, failover, or forced
// SYNCING/READY promotion are performed.

package main

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// discoverySnapshotFor builds a deterministic, valid discovery snapshot that
// lists the seed as the only expected peer (the join node is excluded by the
// selector's self-exclusion). The mode is "static" (validateSnapshot permits
// static and dns; static requires no initial-refresh tracking).
func discoverySnapshotFor(seedAddr, seedPod string) lifecycle.DiscoverySnapshotFunc {
	return func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{
					Hostname:    seedPod + "." + intSuffix,
					PodIdentity: seedPod,
					Address:     seedAddr,
				},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
}

// newProductionSelector builds the production BootstrapSourceSelector with a
// deterministic discovery snapshot, the production peertls observer (real
// mTLS), the join node's controller, and the join node's production peer
// client (joinNode.client, with its lifecycle-aware providers).
func newProductionSelector(t *testing.T, joinNode *lifecycleTestNode, seedAddr, seedPod string) *lifecycle.BootstrapSourceSelector {
	t.Helper()
	cfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(
		cfg,
		discoverySnapshotFor(seedAddr, seedPod),
		observer,
		joinNode.ctrl,
		joinNode.podID,
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	return sel
}

// TestBootstrapSweep_RealTLS_BoundedResumable verifies the complete bounded
// bootstrap sweep flow with real mTLS and real SQLite, using the production
// BootstrapSourceSelector (Stage 3A+3B+3C.1 composition) and the join node's
// production peer client.
//
// 18-step test:
//  1. Assert the requester SQLite is unbound.
//  2. Invoke the production BootstrapSourceSelector.
//  3. Assert a successful, authenticated selection.
//  4. Assert the selection alone leaves the DB unbound + state unchanged.
//  5. AuthorizeJoin using the selected candidate.
//  6. Assert the durable join binding matches the original cluster/epoch.
//  7. Populate the source with enough retained records for multiple pages.
//  8. Get a fresh actual selector result for sweep construction.
//  9. Execute the first bounded invocation.
//  10. Assert the exact exclusive cursor.
//  11. Verify intermediate requester SQLite contents (records installed).
//  12. Resume from the saved cursor.
//  13. Verify terminal-pass completion + exact page accounting.
//  14. Verify every expected retained record's immutable fields.
//  15. Verify record-level sweep accounting.
//  16. Verify all requester admission restrictions + bootstrap-fetch permission.
//  17. Verify premature SetReady rejection + unchanged SYNCING.
//  18. Verify completed-sweep re-execution doesn't repeat requests or
//     double-count progress.
func TestBootstrapSweep_RealTLS_BoundedResumable(t *testing.T) {
	ctx := context.Background()
	ca := newTestCA(t, "bs-1")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-canonical",
		EpochID:           "e-canonical",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// Step 1: Start the canonical seed (gossipgrid-0) with a genesis binding
	// (real SQLite) and force it to READY.
	seedNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		bindTo:     &meta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	seedNode.setMetadata(meta)

	// Start the joining replica (gossipgrid-1) with an empty, unbound
	// database (real SQLite). Its state is STARTING.
	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines: true,
	})
	joinNode.setMetadata(meta)

	// Step 1 (assert): the requester SQLite is unbound.
	if b, err := joinNode.store.GetBinding(); err != nil {
		t.Fatalf("step 1: GetBinding on join node: %v", err)
	} else if b != nil {
		t.Fatalf("step 1: expected unbound requester; got binding %+v", b)
	}

	// Step 2: Invoke the production BootstrapSourceSelector.
	selector := newProductionSelector(t, joinNode, seedNode.peerAddr, "gossipgrid-0")
	selResult := selector.Select(ctx)

	// Step 3: Assert a successful, authenticated selection.
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("step 3: expected OutcomeSelected; got %s (rejections=%v)", selResult.Outcome, selResult.Rejections)
	}
	if selResult.Candidate == nil || selResult.Observation == nil {
		t.Fatal("step 3: selection has no candidate or observation")
	}

	// Step 4: Assert the selection alone leaves the DB unbound + state
	// unchanged (selection is advisory; it does not bind or transition).
	if b, err := joinNode.store.GetBinding(); err != nil {
		t.Fatalf("step 4: GetBinding after selection: %v", err)
	} else if b != nil {
		t.Fatalf("step 4: selection must not bind the DB; got binding %+v", b)
	}
	if st := joinNode.ctrl.State(); st != lifecycle.STARTING && st != lifecycle.DISCOVERING {
		t.Errorf("step 4: selection must not transition state; got %s", st.String())
	}

	// Step 5: AuthorizeJoin using the selected candidate.
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	if err := joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("step 5: AuthorizeJoin: %v", err)
	}

	// Step 6: Assert the durable join binding matches the original
	// cluster/epoch.
	joinBinding, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("step 6: GetBinding on join node: %v", err)
	}
	if joinBinding == nil || joinBinding.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("step 6: expected join provenance binding; got %v", joinBinding)
	}
	if joinBinding.ClusterID != meta.ClusterID || joinBinding.EpochID != meta.EpochID {
		t.Fatalf("step 6: binding cluster/epoch %s/%s != target %s/%s", joinBinding.ClusterID, joinBinding.EpochID, meta.ClusterID, meta.EpochID)
	}

	// Wire the requester's anti-entropy engine with the production bootstrap
	// wiring and the peer source.
	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)
	joinNode.setAntiEntropyPeer(seedNode)

	// Step 7: Populate the seed's store with 200 messages (enough for
	// multiple pages).
	const totalMsgs = 200
	seedIDs := seedSourceStore(t, seedNode.store, totalMsgs)

	// Request counter for the sweep (local to this test, not package-global).
	// The production inventory endpoint is /internal/sync/ids (NOT
	// /internal/sync/inventory). Capture ALL inventory requests' after query
	// parameter (including the empty first-page cursor) to verify the exact
	// ordered cursor sequence.
	var invCount, fetchCount int32
	var invCursors []string
	var invMu sync.Mutex
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/sync/ids":
			atomic.AddInt32(&invCount, 1)
			invMu.Lock()
			invCursors = append(invCursors, r.URL.Query().Get("after"))
			invMu.Unlock()
		case "/internal/sync/messages":
			atomic.AddInt32(&fetchCount, 1)
		}
		origHandler.ServeHTTP(w, r)
	}))

	// Step 8: Get a fresh actual selector result for sweep construction.
	// The observation must be fresh (the selector's bounded-lifetime
	// contract); a new selection produces a new observation.
	selResult2 := selector.Select(ctx)
	if selResult2.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("step 8: expected OutcomeSelected; got %s (rejections=%v)", selResult2.Outcome, selResult2.Rejections)
	}
	sel := &selResult2
	sweepCfg := antientropy.BootstrapSweepConfig{
		MaxPages:        2,
		PageSize:        64,
		ExecutionBudget: 10 * time.Second,
	}

	// Step 9: Create the sweep and execute the first bounded invocation.
	sweep, err := antientropy.NewBootstrapSweep(sweepCfg, sel, joinNode.aEngine, joinNode.podID)
	if err != nil {
		t.Fatalf("step 9: NewBootstrapSweep: %v", err)
	}
	result1 := sweep.Execute(ctx)
	if result1.Outcome != antientropy.OutcomePageBudgetExhausted {
		t.Fatalf("step 9: first invocation: expected OutcomePageBudgetExhausted; got %s (err=%v)", result1.Outcome, result1.Error)
	}
	if result1.Progress.PassComplete {
		t.Fatal("step 9: PassComplete must be false after page budget exhaustion")
	}

	// Step 10: Assert the exact exclusive cursor (the 128th ID in the
	// sorted source inventory, the page-3 boundary).
	cursorAfter1 := result1.Progress.Cursor
	expectedCursor := seedIDs[127] // The 128th ID (0-indexed 127).
	if cursorAfter1 != expectedCursor {
		t.Errorf("step 10: expected exact cursor %q (the 128th ID); got %q", expectedCursor, cursorAfter1)
	}
	if result1.Progress.PagesCompleted != 2 {
		t.Errorf("step 10: expected PagesCompleted=2; got %d", result1.Progress.PagesCompleted)
	}
	// Verify the request counters are demonstrably nonzero during the
	// successful sweep before testing idempotent re-execution.
	if atomic.LoadInt32(&invCount) == 0 {
		t.Error("step 10: expected nonzero inventory request count during the sweep")
	}
	if atomic.LoadInt32(&fetchCount) == 0 {
		t.Error("step 10: expected nonzero fetch request count during the sweep")
	}

	// Step 11: Verify intermediate requester SQLite contents: the first 128
	// IDs are installed (first 2 pages); the remaining 72 are NOT yet
	// installed (pages 3 and 4 not yet processed).
	for i, id := range seedIDs {
		msg, err := joinNode.store.GetByID(id)
		if i < 128 {
			// First 2 pages = 128 IDs (installed).
			if err != nil || msg == nil {
				t.Fatalf("step 11: requester store missing record %s (should be installed by the first 2 pages): %v", id, err)
			}
		} else {
			// Pages 3-4 = 72 IDs (not yet installed).
			if err == nil && msg != nil {
				t.Errorf("step 11: requester store has record %s (should NOT be installed before pages 3-4)", id)
			}
		}
	}

	// Step 12: Resume from the saved cursor.
	result2 := sweep.Execute(ctx)
	if result2.Outcome != antientropy.OutcomePassComplete {
		t.Fatalf("step 12: resumption: expected OutcomePassComplete; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	if !result2.Progress.PassComplete {
		t.Fatal("step 12: expected PassComplete=true after resumption")
	}

	// Step 13: Verify terminal-pass completion + exact page accounting +
	// exact ordered cursor sequence.
	if result2.Progress.PagesCompleted != 4 {
		t.Errorf("step 13: expected PagesCompleted=4 (2 + 2); got %d", result2.Progress.PagesCompleted)
	}
	if result2.Progress.PagesAttempted != 4 {
		t.Errorf("step 13: expected PagesAttempted=4; got %d", result2.Progress.PagesAttempted)
	}
	if result2.Progress.Cursor != "" {
		t.Errorf("step 13: expected empty cursor (terminal) after pass completion; got %q", result2.Progress.Cursor)
	}
	// Verify the exact ordered cursor sequence: the first page used an empty
	// cursor (""), and pages 2-4 used the previous page's NextCursor (the
	// 64th, 128th, and 192nd IDs in the sorted source inventory).
	invMu.Lock()
	gotCursors := append([]string{}, invCursors...)
	invMu.Unlock()
	// The cursor sequence should be: ["", seedIDs[63], seedIDs[127], seedIDs[191]]
	// (the empty first-page cursor + the 64th, 128th, and 192nd IDs).
	expectedCursorSeq := []string{"", seedIDs[63], seedIDs[127], seedIDs[191]}
	if len(gotCursors) != len(expectedCursorSeq) {
		t.Errorf("step 13: expected %d cursor values in the sequence; got %d: %v", len(expectedCursorSeq), len(gotCursors), gotCursors)
	} else {
		for i, c := range gotCursors {
			if c != expectedCursorSeq[i] {
				t.Errorf("step 13: cursor sequence[%d] = %q; expected %q", i, c, expectedCursorSeq[i])
			}
		}
	}
	// Verify the nonempty cursor subsequence is sorted (ascending UUIDv7 order).
	nonempty := gotCursors[1:] // Skip the empty first cursor.
	if !slices.IsSorted(nonempty) {
		t.Errorf("step 13: nonempty cursor sequence is not sorted: %v", nonempty)
	}

	// Step 14: Verify every expected retained record's immutable fields
	// (ID, body, origin, creation timestamp using time.Time.Equal).
	for _, id := range seedIDs {
		msg, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Fatalf("step 14: GetByID(%s): %v", id, err)
		}
		if msg == nil {
			t.Fatalf("step 14: requester store missing record %s", id)
		}
		// Verify the immutable fields match the source's record.
		srcMsg, err := seedNode.store.GetByID(id)
		if err != nil {
			t.Fatalf("step 14: source GetByID(%s): %v", id, err)
		}
		if srcMsg == nil {
			t.Fatalf("step 14: source store missing record %s", id)
		}
		if msg.Body != srcMsg.Body || msg.Origin != srcMsg.Origin {
			t.Errorf("step 14: record %s: immutable fields mismatch (body=%q origin=%q vs source body=%q origin=%q)", id, msg.Body, msg.Origin, srcMsg.Body, srcMsg.Origin)
		}
		// Verify the creation timestamp using time.Time.Equal (not a
		// nonzero assertion).
		if !msg.CreatedAt.Equal(srcMsg.CreatedAt) {
			t.Errorf("step 14: record %s: CreatedAt mismatch (%v vs source %v)", id, msg.CreatedAt, srcMsg.CreatedAt)
		}
	}

	// Step 15: Verify exact record-level sweep accounting (cumulative
	// counters are exact, not merely nonzero).
	rec := result2.Progress.Records
	if rec.Inventoried != 200 {
		t.Errorf("step 15: expected Inventoried=200 (all IDs inventoried across 4 pages); got %d", rec.Inventoried)
	}
	if rec.Missing != 200 {
		t.Errorf("step 15: expected Missing=200 (all IDs missing at the diff); got %d", rec.Missing)
	}
	if rec.Fetched != 200 {
		t.Errorf("step 15: expected Fetched=200 (all IDs fetched); got %d", rec.Fetched)
	}
	if rec.Inserted != 200 {
		t.Errorf("step 15: expected Inserted=200 (all IDs inserted); got %d", rec.Inserted)
	}
	if rec.AlreadyPresent != 0 {
		t.Errorf("step 15: expected AlreadyPresent=0; got %d", rec.AlreadyPresent)
	}
	if rec.Expired != 0 {
		t.Errorf("step 15: expected Expired=0; got %d", rec.Expired)
	}
	if rec.ConfirmedAbsent != 0 {
		t.Errorf("step 15: expected ConfirmedAbsent=0; got %d", rec.ConfirmedAbsent)
	}
	if rec.Conflict != 0 {
		t.Errorf("step 15: expected Conflict=0; got %d", rec.Conflict)
	}
	// Complete BootstrapSweepProgress equality assertion (all fields).
	expectedProgress := antientropy.BootstrapSweepProgress{
		ClusterID:      meta.ClusterID,
		EpochID:        meta.EpochID,
		SourcePodID:    "gossipgrid-0",
		Cursor:         "",
		PagesAttempted: 4,
		PagesCompleted: 4,
		FailedPages:    0,
		PassComplete:   true,
		Records: antientropy.BootstrapSweepRecordCounts{
			Inventoried:     200,
			Missing:         200,
			Fetched:         200,
			Inserted:        200,
			AlreadyPresent:  0,
			Expired:         0,
			ConfirmedAbsent: 0,
			Conflict:        0,
		},
		LastError: "",
	}
	if result2.Progress != expectedProgress {
		t.Errorf("step 15: complete progress equality failed:\n got  %+v\n want %+v", result2.Progress, expectedProgress)
	}

	// Step 16: Verify all requester admission restrictions + the dedicated
	// bootstrap-fetch permission + CheckReplicationInbound and
	// CheckBootstrapSourceInbound denial.
	admission := joinNode.ctrl.Admission()
	reqCtx := lifecycle.RequestContext{ClusterID: meta.ClusterID, EpochID: meta.EpochID}
	if d := admission.CheckReplicationOutbound(ctx); d.Allowed {
		t.Error("step 16: SYNCING requester should NOT be allowed to perform ordinary replication")
	}
	if d := admission.CheckWrite(ctx); d.Allowed {
		t.Error("step 16: SYNCING requester should NOT be allowed to perform public writes")
	}
	// The dedicated bootstrap-fetch admission is allowed (the requester is
	// a bound, epoch-bound SYNCING replica).
	if d := admission.CheckBootstrapFetch(ctx, reqCtx); !d.Allowed {
		t.Errorf("step 16: SYNCING requester should be allowed to perform bootstrap fetch; got reason=%s", d.Reason)
	}
	// CheckReplicationInbound: the SYNCING requester should NOT be allowed
	// to accept inbound replication (only READY/DEGRADED replicas do).
	if d := admission.CheckReplicationInbound(ctx, reqCtx); d.Allowed {
		t.Error("step 16: SYNCING requester should NOT be allowed to accept inbound replication")
	}
	// CheckBootstrapSourceInbound: the SYNCING requester should NOT be
	// allowed to serve as a bootstrap source (only READY/DEGRADED replicas do).
	if d := admission.CheckBootstrapSourceInbound(ctx, reqCtx); d.Allowed {
		t.Error("step 16: SYNCING requester should NOT be allowed to serve as a bootstrap source")
	}

	// Step 17: Verify premature SetReady rejection + unchanged SYNCING.
	if err := joinNode.ctrl.SetReady("premature readiness check"); err == nil {
		t.Error("step 17: expected SetReady to be rejected for SYNCING + join provenance; got nil")
	}
	if st := joinNode.ctrl.State(); st != lifecycle.SYNCING {
		t.Errorf("step 17: state after rejected SetReady = %s, want SYNCING", st.String())
	}

	// Step 18: Verify completed-sweep re-execution doesn't repeat requests or
	// double-count progress.
	// The request counters were already verified nonzero in Step 10; here we
	// verify they don't increase on idempotent re-execution.
	invBefore := atomic.LoadInt32(&invCount)
	fetchBefore := atomic.LoadInt32(&fetchCount)
	result3 := sweep.Execute(ctx)
	if result3.Outcome != antientropy.OutcomePassComplete {
		t.Fatalf("step 18: idempotent re-execution: expected OutcomePassComplete; got %s", result3.Outcome)
	}
	if atomic.LoadInt32(&invCount) != invBefore {
		t.Errorf("step 18: re-execution repeated inventory requests: %d -> %d", invBefore, atomic.LoadInt32(&invCount))
	}
	if atomic.LoadInt32(&fetchCount) != fetchBefore {
		t.Errorf("step 18: re-execution repeated fetch requests: %d -> %d", fetchBefore, atomic.LoadInt32(&fetchCount))
	}
	if result3.Progress != result2.Progress {
		t.Errorf("step 18: complete progress equality failed on idempotent re-execution:\n got  %+v\n want %+v", result3.Progress, result2.Progress)
	}

	t.Logf("bootstrap sweep complete: %d records verified in %d pages, requester remains SYNCING", totalMsgs, result2.Progress.PagesCompleted)
}

// TestBootstrapSweep_RealTLS_FailureAndResume verifies the failure-and-resume
// scenario: at least one complete page successfully installs + commits
// progress BEFORE a subsequent page fails; the failed page does not advance
// the cursor; a subsequent invocation resumes from the failed page's original
// input cursor and completes the pass.
//
// The source has 128 messages (2 pages of 64). The sweep config uses
// PageSize=64 and MaxPages=4. A custom handler on the source's peer server
// fails the SECOND /internal/sync/messages request (the second page's first
// fetch batch, returning a 500 error) and passes through all other requests.
// Page 1 (the first 64 IDs) succeeds and commits progress (the cursor advances
// to the page-2 boundary). Page 2's first fetch batch fails (500); the page
// is failed; the cursor is NOT advanced past the page-2 boundary. The second
// invocation resumes from the page-2 boundary (the failed page's original
// input cursor), and all 128 records are installed; the pass completes.
func TestBootstrapSweep_RealTLS_FailureAndResume(t *testing.T) {
	ctx := context.Background()
	ca := newTestCA(t, "bs-2")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-canonical",
		EpochID:           "e-canonical",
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

	// Select a source via the production selector (pre-join), then
	// AuthorizeJoin.
	selector := newProductionSelector(t, joinNode, seedNode.peerAddr, "gossipgrid-0")
	selResult := selector.Select(ctx)
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s (rejections=%v)", selResult.Outcome, selResult.Rejections)
	}
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	if err := joinNode.ctrl.AuthorizeJoin(ctx, observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}
	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)
	joinNode.setAntiEntropyPeer(seedNode)

	// Seed the source with 128 messages (2 pages of 64).
	seedIDs := seedSourceStore(t, seedNode.store, 128)

	// Install a custom handler that fails the NINTH /internal/sync/messages
	// request (500) and passes through all others. Page 1 has 64 IDs with
	// batch size 8 = 8 fetch requests (the 1st-8th); page 2's first batch is
	// the 9th (fails). This simulates a transient source failure that occurs
	// AFTER page 1 has committed (at least one complete page installs +
	// commits progress before a subsequent page fails).
	//
	// Capture ALL inventory requests' after query parameter (including the
	// empty first-page cursor) to verify the exact ordered cursor sequence
	// across both invocations.
	var fetchCount int32
	var invCursors []string
	var invMu sync.Mutex
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/sync/ids":
			invMu.Lock()
			invCursors = append(invCursors, r.URL.Query().Get("after"))
			invMu.Unlock()
		case "/internal/sync/messages":
			if atomic.AddInt32(&fetchCount, 1) == 9 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}
		origHandler.ServeHTTP(w, r)
	}))

	// Get a fresh selector result for sweep construction.
	selResult2 := selector.Select(ctx)
	if selResult2.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s (rejections=%v)", selResult2.Outcome, selResult2.Rejections)
	}
	sel := &selResult2
	sweepCfg := antientropy.BootstrapSweepConfig{
		MaxPages:        4,
		PageSize:        64,
		ExecutionBudget: 10 * time.Second,
	}
	sweep, err := antientropy.NewBootstrapSweep(sweepCfg, sel, joinNode.aEngine, joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSweep: %v", err)
	}

	// First invocation: page 1 succeeds (64 IDs installed + committed; the
	// cursor advances to the page-2 boundary). Page 2's first fetch batch
	// fails (500); the page is failed; the cursor is NOT advanced past the
	// page-2 boundary.
	result1 := sweep.Execute(ctx)
	if result1.Outcome != antientropy.OutcomePageFailed {
		t.Fatalf("first invocation: expected OutcomePageFailed; got %s (err=%v)", result1.Outcome, result1.Error)
	}
	if result1.Progress.PassComplete {
		t.Fatal("a failed page must NOT complete the pass")
	}
	// Page 1 committed: the cursor is the page-2 boundary (the 64th ID in
	// the sorted source inventory), and PagesCompleted is 1 (page 1 only).
	expectedCursor := seedIDs[63] // The 64th ID (0-indexed 63).
	if result1.Progress.Cursor != expectedCursor {
		t.Errorf("expected exact cursor %q (the 64th ID); got %q", expectedCursor, result1.Progress.Cursor)
	}
	if result1.Progress.PagesCompleted != 1 {
		t.Errorf("expected PagesCompleted=1 (page 1 committed, page 2 failed); got %d", result1.Progress.PagesCompleted)
	}

	// Verify the actual SQLite contents from the prior successful page (page
	// 1's 64 IDs are installed; page 2's 64 IDs are not yet installed).
	for i, id := range seedIDs {
		msg, err := joinNode.store.GetByID(id)
		if i < 64 {
			// Page 1's IDs (installed by the first successful page).
			if err != nil || msg == nil {
				t.Fatalf("requester store missing record %s (page 1's ID, should be installed): %v", id, err)
			}
		} else {
			// Page 2's IDs (not yet installed; the page failed). An absent
			// record is expected (GetByID returns gorm.ErrRecordNotFound).
			if err == nil && msg != nil {
				t.Errorf("requester store has record %s (page 2's ID, should NOT be installed before the page 2 failure)", id)
			}
		}
	}

	// Verify the exact record-level counters for the first (failed) invocation:
	// Page 1: 64 inventoried, 64 missing, 64 fetched, 64 inserted.
	// Page 2: 64 inventoried (the inventory fetch succeeded), 64 missing,
	// but the fetch batch failed (0 fetched, 0 inserted for page 2).
	rec1 := result1.Progress.Records
	if rec1.Inventoried != 128 {
		t.Errorf("first invocation: expected Inventoried=128 (64 per page × 2); got %d", rec1.Inventoried)
	}
	if rec1.Inserted != 64 {
		t.Errorf("first invocation: expected Inserted=64 (page 1's 64 records); got %d", rec1.Inserted)
	}

	// Second invocation: resumes from the saved cursor (the page-2 boundary,
	// the failed page's original input cursor). The handler now passes
	// through (the 500 was only on the 9th fetch request, which has already
	// been consumed). All 128 records are installed (page 2's 64 IDs); the
	// pass completes.
	result2 := sweep.Execute(ctx)
	if result2.Outcome != antientropy.OutcomePassComplete {
		t.Fatalf("second invocation: expected OutcomePassComplete; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	if !result2.Progress.PassComplete {
		t.Fatal("expected PassComplete=true after resumption")
	}
	// Verify the cursor is now terminal (empty, the pass is complete).
	if result2.Progress.Cursor != "" {
		t.Errorf("expected an empty cursor (terminal) after the pass completes; got %q", result2.Progress.Cursor)
	}
	// Verify the exact ordered cursor sequence: the second invocation's
	// page used the failed page's input cursor (the 64th ID) as its "after"
	// parameter.
	// (The cursor sequence is verified in the first test; here we verify the
	// second invocation resumed from the correct cursor.)

	// Verify all 128 records (including their immutable contents and
	// creation timestamps using time.Time.Equal) are in the requester's
	// store.
	for _, id := range seedIDs {
		msg, err := joinNode.store.GetByID(id)
		if err != nil || msg == nil {
			t.Fatalf("requester store missing record %s after resumption: %v", id, err)
		}
		srcMsg, err := seedNode.store.GetByID(id)
		if err != nil || srcMsg == nil {
			t.Fatalf("source store missing record %s: %v", id, err)
		}
		if msg.Body != srcMsg.Body || msg.Origin != srcMsg.Origin {
			t.Errorf("record %s: immutable fields mismatch (body=%q origin=%q vs source body=%q origin=%q)", id, msg.Body, msg.Origin, srcMsg.Body, srcMsg.Origin)
		}
		if !msg.CreatedAt.Equal(srcMsg.CreatedAt) {
			t.Errorf("record %s: CreatedAt mismatch (%v vs source %v)", id, msg.CreatedAt, srcMsg.CreatedAt)
		}
	}

	// Verify exact record-level counters for the cumulative sweep (both
	// invocations): 128 inventoried, 128 inserted (64 from page 1 + 64 from
	// page 2 on resumption).
	rec2 := result2.Progress.Records
	if rec2.Inventoried != 192 {
		// Cumulative: 128 (first invocation: 2 pages × 64) + 64 (second
		// invocation: 1 page × 64) = 192.
		t.Errorf("expected cumulative Inventoried=192 (128 first + 64 second); got %d", rec2.Inventoried)
	}
	if rec2.Inserted != 128 {
		t.Errorf("expected cumulative Inserted=128 (64 first + 64 second); got %d", rec2.Inserted)
	}
	// Verify the exact ordered cursor sequence across both invocations:
	// First invocation: ["", seedIDs[63]] (page 1 empty, page 2 uses page-1's
	// NextCursor). Second invocation: [seedIDs[63]] (resumes from the failed
	// page's original input cursor). Total: ["", seedIDs[63], seedIDs[63]].
	invMu.Lock()
	gotCursors := append([]string{}, invCursors...)
	invMu.Unlock()
	expectedCursorSeq := []string{"", seedIDs[63], seedIDs[63]}
	if len(gotCursors) != len(expectedCursorSeq) {
		t.Errorf("expected %d cursor values in the sequence; got %d: %v", len(expectedCursorSeq), len(gotCursors), gotCursors)
	} else {
		for i, c := range gotCursors {
			if c != expectedCursorSeq[i] {
				t.Errorf("cursor sequence[%d] = %q; expected %q", i, c, expectedCursorSeq[i])
			}
		}
	}
	// Complete BootstrapSweepProgress equality assertion (all fields).
	expectedProgress := antientropy.BootstrapSweepProgress{
		ClusterID:      meta.ClusterID,
		EpochID:        meta.EpochID,
		SourcePodID:    "gossipgrid-0",
		Cursor:         "",
		PagesAttempted: 3,
		PagesCompleted: 2,
		FailedPages:    1,
		PassComplete:   true,
		Records: antientropy.BootstrapSweepRecordCounts{
			Inventoried:     192,
			Missing:         192,
			Fetched:         128,
			Inserted:        128,
			AlreadyPresent:  0,
			Expired:         0,
			ConfirmedAbsent: 0,
			Conflict:        0,
		},
		LastError: "",
	}
	if result2.Progress != expectedProgress {
		t.Errorf("complete progress equality failed:\n got  %+v\n want %+v", result2.Progress, expectedProgress)
	}

	// The replica remains SYNCING (no promotion).
	if st := joinNode.ctrl.State(); st != lifecycle.SYNCING {
		t.Errorf("requester state after failure-and-resume sweep = %s, want SYNCING", st.String())
	}

	t.Logf("failure-and-resume sweep complete: %d records verified, requester remains SYNCING", len(seedIDs))
}

// ensure the store import is used (the tests reference store.Message through
// the joinNode.store GetByID return). This prevents an "imported and not used"
// build error if the store package is referenced indirectly.
var _ = store.Message{}
