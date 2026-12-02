// Package main: 3-replica real-mTLS/SQLite catch-up orchestrator integration
// test (Milestone 5B, Stage 3C.3, section 3).
//
// These tests verify the complete bounded, caller-driven catch-up orchestration
// flow with real mTLS and real SQLite, using three replicas:
//
//   - gossipgrid-0: the canonical seed (READY with a genesis binding, the
//     first source candidate in lexicographic order);
//   - gossipgrid-1: the joining replica (SYNCING, the catch-up orchestrator
//     requester);
//   - gossipgrid-2: an additional source (READY with a join binding, the
//     second source candidate in lexicographic order).
//
// The tests reuse the accepted reconstruction integration infrastructure
// (real production selector, lifecycle controller, peer client, handlers,
// SQLite store, bootstrap authorization wiring). They do NOT duplicate the
// transfer algorithm.
//
// Scenarios:
//
//  A. Behind-cursor arrival during baseline (≥128 authoritative records;
//     one extra record inserted into the source during the 2nd baseline
//     inventory request; the fresh catch-up coordinator with an empty cursor
//     recovers it; 129 final records; separate aggregate counters;
//     guarded evidence publication).
//
//  B. Catch-up interruption and failover (retryable failure during catch-up
//     after a completed page; inherited retry scheduling; failed-page cursor
//     preservation; source exhaustion; replacement with empty cursor;
//     injected clock; no completion evidence while incomplete; installed
//     records survive replacement; exact final accounting).
//
//  C. Authorization and privilege isolation (durable binding captured via
//     GetBinding before baseline; after catch-up + evidence the replica
//     remains SYNCING; writes/replication/bootstrap-source denied; premature
//     SetReady rejected; durable binding identical; revocation →
//     AuthorizationUnavailable with no further work; historical evidence and
//     installed records preserved; completed-session re-execution performs no
//     additional transfer).

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// newCatchupOrchestratorWithRecording wraps the join node's engine inventory
// and message-fetch clients with recording wrappers, creates a production
// bootstrap-source selector with a recording observer, and constructs a
// CatchUpOrchestrator. It returns the orchestrator, the recording clients,
// and the injected clock.
func newCatchupOrchestratorWithRecording(
	t *testing.T,
	joinNode *lifecycleTestNode,
	cfg antientropy.ReconstructionCoordinatorConfig,
	snapFn lifecycle.DiscoverySnapshotFunc,
) (*antientropy.CatchUpOrchestrator, *recordedInventoryClient, *recordedMessageFetcher, *recordingBootstrapSourceObserver, *catchupClockSource) {
	t.Helper()
	recInv := &recordedInventoryClient{inner: joinNode.client}
	recFetch := &recordedMessageFetcher{inner: joinNode.client}
	joinNode.aEngine.SetInventoryClient(recInv)
	joinNode.aEngine.SetMessageFetcher(recFetch)

	recObs := &recordingBootstrapSourceObserver{inner: peertls.NewBootstrapSourceObserver(joinNode.client)}
	selectorCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	sel, err := lifecycle.NewBootstrapSourceSelector(selectorCfg, snapFn, recObs, joinNode.ctrl, joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	// Wire the promotion session handle (Stage 3D) into the orchestrator's
	// config. The join node was constructed through the production
	// composition function (NewControllerWithPromotionSession), which returns
	// a restricted ReconstructionSessionRegistrar. The test harness acts as
	// the trusted composition root: it registers the reconstruction session
	// and obtains the session handle. In production, the trusted composition
	// root performs the same registration.
	const sessionID = "session-int"
	if joinNode.registrar == nil {
		t.Fatal("join node was not constructed with a promotion session registrar (withPromotionSession must be true)")
	}
	target := lifecycle.RequestContext{
		ClusterID: "c-3replica",
		EpochID:   "e-3replica",
	}
	sess := joinNode.registrar.Register(joinNode.podID, sessionID, target)
	if sess == nil {
		t.Fatal("registrar.Register returned nil (invalid arguments)")
	}
	sessionHandle := sess.Handle()

	var now time.Time
	orch, err := antientropy.NewCatchUpOrchestrator(
		antientropy.CatchUpOrchestratorConfig{
			Coordinator:   cfg,
			Engine:        joinNode.aEngine,
			Selector:      sel,
			AuthSource:    joinNode.ctrl,
			LocalNodeID:   joinNode.podID,
			SessionID:     sessionID,
			SessionHandle: sessionHandle,
			// The concrete controller identity binds the session to the
			// actual controller used by the orchestrator's reconstruction
			// dependencies (Stage 3D, section 1). The join node's engine
			// bootstrap dependencies (authorization source, guard) and the
			// selector are all wired to joinNode.ctrl, so the identity is
			// for joinNode.ctrl.
			ControllerIdentity: lifecycle.NewControllerIdentity(joinNode.ctrl),
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}
	clock := &catchupClockSource{now: &now}
	orch.SetClock(clock.Now)
	now = time.Now()
	return orch, recInv, recFetch, recObs, clock
}

// catchupClockSource is an injectable clock for the catch-up orchestrator
// integration tests. It provides deterministic, controllable time for backoff
// and pacing boundaries.
type catchupClockSource struct {
	mu  sync.Mutex
	now *time.Time
}

func (c *catchupClockSource) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return *c.now
}

// advancePastRetry advances the injected clock past the given RetryNotBefore
// boundary plus a small margin.
func (c *catchupClockSource) advancePastRetry(retryNotBefore time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	*c.now = retryNotBefore.Add(1 * time.Second)
}

// executeUntilCatchUpComplete drives the orchestrator through all phases
// (baseline + catch-up + evidence) until the session reaches CatchUpComplete.
// It advances the injected clock past retry boundaries between invocations.
// It handles both baseline-in-flight and catch-up-in-flight outcomes.
func executeUntilCatchUpComplete(t *testing.T, ctx context.Context, orch *antientropy.CatchUpOrchestrator, clock *catchupClockSource) antientropy.CatchUpSessionResult {
	t.Helper()
	for i := 0; i < 30; i++ {
		r := orch.Execute(ctx)
		if r.Outcome == antientropy.SessionOutcomeCatchUpComplete {
			return r
		}
		if r.Outcome != antientropy.SessionOutcomeCatchUpInFlight && r.Outcome != antientropy.SessionOutcomeBaselineInFlight {
			t.Fatalf("executeUntilCatchUpComplete: unexpected outcome %s (err=%v) at iteration %d", r.Outcome, r.Error, i)
		}
		// Advance past the retry boundary if a retry is pending.
		rn := r.Progress.CatchUp.RetryNotBefore
		if rn.IsZero() {
			rn = r.Progress.Baseline.RetryNotBefore
		}
		if !rn.IsZero() {
			clock.advancePastRetry(rn)
		}
	}
	t.Fatal("executeUntilCatchUpComplete: did not reach CatchUpComplete within 30 invocations")
	return antientropy.CatchUpSessionResult{}
}

// --- Scenario A: Behind-cursor arrival during baseline ---

// TestCatchupOrchestrator_Integration_BehindCursorArrival verifies the
// behind-cursor arrival scenario with real mTLS and real SQLite:
//
//  1. Source A (gossipgrid-0) has 128 authoritative canonical UUIDv7 records
//     (PageSize=64 → 2 pages).
//
//  2. Source B (gossipgrid-2) has the same 128 records.
//
//  3. One extra valid UUIDv7 record (ordinal 129) sorting before the first
//     committed baseline cursor is inserted into source A's store when the
//     2nd baseline inventory request arrives.
//
//  4. The baseline misses the extra record (it arrived after page 1).
//
//  5. No completion evidence after baseline (the session is in catch-up
//     phase, not complete).
//
//  6. The fresh catch-up coordinator starts with an empty cursor and
//     recovers the extra record (and re-verifies the 128 baseline records).
//
//  7. The join store contains exactly 129 records.
//
//  8. Separate baseline and catch-up aggregate counters are verified.
//
//  9. Evidence is published through the real production authorization guard;
//     it carries the original cluster/epoch/session ID.
func TestCatchupOrchestrator_Integration_BehindCursorArrival(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// --- Authoritative record collection (128 ascending UUIDv7 records) ---
	createdAt := time.Now()
	authIDs := genSourceIDs(128) // ordinals 1..128, ascending
	authRecords := genSourceRecords(authIDs, createdAt)

	// Install exact copies into both source stores.
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Create the orchestrator with a recording wrapper ---
	cfg := coordinatorTestCfg()
	cfg.InitialRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = 100 * time.Millisecond
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 100 * time.Millisecond

	snapFn := func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: seedNode.peerAddr},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
	orch, recInv, recFetch, recObs, _ := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- The extra record: the previously accepted distinct UUIDv7, which
	// sorts BEFORE all 128 baseline records (0199ffff-... < 019a0000-...).
	// It arrives behind the committed baseline cursor (record 64) — the
	// baseline's second page starts from that cursor and misses it.
	extraID := "0199ffff-ffff-7000-8000-000000000001"

	// Assert canonical UUIDv7 validity, uniqueness, and ordering.
	extraUUID, err := uuid.Parse(extraID)
	if err != nil {
		t.Fatalf("extra ID must parse as a UUID: %v", err)
	}
	if extraUUID.String() != extraID {
		t.Fatalf("extra ID must be in canonical form: parsed %q; expected %q", extraUUID.String(), extraID)
	}
	if extraUUID.Version() != 7 {
		t.Fatalf("extra ID must be UUIDv7 (got version %d)", extraUUID.Version())
	}
	if extraUUID.Variant() != uuid.RFC4122 {
		t.Fatalf("extra ID must have the RFC 4122 variant (got %v)", extraUUID.Variant())
	}
	for _, id := range authIDs {
		if id == extraID {
			t.Fatal("the extra ID must be distinct from the 128 baseline IDs")
		}
	}
	extraB := extraUUID[:]
	firstB, _ := uuid.Parse(authIDs[0])
	firstBytes := firstB[:]
	extraBeforeFirst := false
	for i := range extraB {
		if extraB[i] != firstBytes[i] {
			extraBeforeFirst = extraB[i] < firstBytes[i]
			break
		}
	}
	if !extraBeforeFirst {
		t.Fatalf("the extra ID (%s) must sort before the first baseline ID (%s)", extraID, authIDs[0])
	}

	extraRecord := store.Message{
		ID:        extraID,
		Body:      "body-extra",
		Origin:    "gossipgrid-0",
		CreatedAt: createdAt,
	}

	// --- Install a custom peer handler on source A that, when the 2nd
	// baseline inventory request (after != "") arrives, verifies exactly 64
	// records are installed in the join store, inserts the extra record,
	// and then continues serving the page (the extra record sorts before
	// the committed cursor, so the served page is unchanged).
	var (
		insertOnce          sync.Once
		secondReqCursor     string
		secondReqCursorSeen bool
		secondReqErr        error
	)
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			after := r.URL.Query().Get("after")
			if after != "" {
				insertOnce.Do(func() {
					secondReqCursor = after
					secondReqCursorSeen = true
					// Verify exactly 64 records are installed in the join
					// store at this boundary (page 1 fully committed).
					cnt, cntErr := joinNode.store.CountMessages()
					if cntErr != nil || cnt != 64 {
						secondReqErr = fmt.Errorf("expected 64 join records at the 2nd baseline inventory request; got %d (err=%v)", cnt, cntErr)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					// Verify the first 64 immutable records (authIDs[0..63])
					// are individually present in the join store at this
					// boundary (before inserting the extra record). Compare
					// each record's ID, Body, Origin, and CreatedAt against
					// the authoritative fixture.
					for i := 0; i < 64; i++ {
						joined, getErr := joinNode.store.GetByID(authIDs[i])
						if getErr != nil || joined == nil {
							secondReqErr = fmt.Errorf("expected record %s (authIDs[%d]) to be installed at the 2nd baseline inventory request; err=%v", authIDs[i], i, getErr)
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
						assertImmutableFieldsMatch(t, joined, authRecords[i], "2nd baseline inventory request record")
					}
					// Insert the extra record into source A's store
					// BEFORE serving the page (it sorts before the
					// committed cursor, so the page is unchanged).
					if _, insErr := seedNode.store.InsertReplicatedMessageReturningInserted(&extraRecord); insErr != nil {
						secondReqErr = fmt.Errorf("inserting extra record into source store: %v", insErr)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				})
			}
		}
		origHandler.ServeHTTP(w, r)
	}))

	// --- Invocation 1: baseline page 1 (the baseline's MaxActions=5 budget
	// bounds this invocation to the source selection + one page: page 1's
	// 64 records are installed and committed; the 2nd baseline inventory
	// request (cursor authIDs[63]) arrives at the handler, verifies exactly
	// 64 records are installed, and injects the extra record into source A
	// before serving the page; page 2 does not fit in the budget and is
	// deferred).
	// --- Invocation 1: baseline (2 pages within one bounded invocation —
	// the sweep's page loop is unbounded within one sweep execution; the
	// coordinator's MaxActions budget bounds the overall invocation, and the
	// selection + 2-page sweep fits). The 2nd baseline inventory request
	// (cursor authIDs[63]) arrives at the handler at the page-1/page-2
	// boundary; the handler verifies exactly 64 records are installed in the
	// join store at that moment, inserts the extra record into source A
	// before serving page 2, and continues serving the page (the extra
	// record sorts before the committed cursor, so the page is unchanged).
	r1 := orch.Execute(ctx)
	if r1.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline complete, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if secondReqErr != nil {
		t.Fatalf("2nd baseline inventory request: %v", secondReqErr)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("the baseline pass must be complete")
	}
	if !r1.Progress.Delegated || r1.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 1: expected Delegated=true and DelegatedOutcome=PassComplete; got delegated=%v outcome=%s", r1.Progress.Delegated, r1.Progress.DelegatedOutcome)
	}
	if r1.Progress.Evidence != nil {
		t.Fatal("no completion evidence after baseline (the catch-up phase has not completed)")
	}

	// --- At the baseline/catch-up boundary: verify the actual requested
	// cursor of the 2nd baseline inventory request equals authIDs[63]
	// (record 64, the last ID of page 1). The handler already verified
	// exactly 64 records were installed at that moment (the injection
	// occurred after page 1 committed and before page 2 was served).
	if !secondReqCursorSeen {
		t.Fatal("the 2nd baseline inventory request was not observed")
	}
	if secondReqCursor != authIDs[63] {
		t.Fatalf("the 2nd baseline inventory request cursor: expected %q (record 64); got %q", authIDs[63], secondReqCursor)
	}
	// The baseline's second page missed the extra record (it sorted before
	// the committed cursor; the page started from the cursor). The extra
	// record is NOT installed after the baseline pass.
	if _, getErr := joinNode.store.GetByID(extraID); !errors.Is(getErr, store.ErrNotFound) {
		t.Fatalf("the baseline must miss the extra record (it arrived behind the committed cursor); err=%v", getErr)
	}
	// All 128 original baseline records are installed (128 in the join store;
	// the extra record is not one of them).
	cnt128, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages after the baseline pass: %v", err)
	}
	if cnt128 != 128 {
		t.Fatalf("expected exactly 128 installed records after the baseline pass; got %d", cnt128)
	}
	for _, rec := range authRecords {
		joined, getErr := joinNode.store.GetByID(rec.ID)
		if getErr != nil || joined == nil {
			t.Fatalf("expected record %s to be installed after the baseline pass; err=%v", rec.ID, getErr)
		}
		assertImmutableFieldsMatch(t, joined, rec, "baseline pass record")
	}

	// --- Invocation 2: catch-up coordinator construction (a fresh
	// coordinator with an empty inventory cursor and independent
	// accounting; no transfer; no delegation).
	r2 := orch.Execute(ctx)
	if r2.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 2: expected CatchUpInFlight (catch-up coordinator constructed); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.Evidence != nil {
		t.Fatal("no completion evidence after catch-up construction")
	}
	if r2.Progress.Delegated {
		t.Fatal("the catch-up coordinator construction performs no delegation")
	}
	if r2.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 2: expected DelegatedOutcome=0 (no delegation); got %s", r2.Progress.DelegatedOutcome)
	}
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Fatalf("the catch-up coordinator must start with an empty cursor; got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}
	if r2.Progress.CatchUp.Records.Inventoried != 0 {
		t.Fatalf("the catch-up coordinator must have independent, zeroed accounting; got %d inventoried", r2.Progress.CatchUp.Records.Inventoried)
	}

	// --- Invocation 3: catch-up execution (the fresh catch-up coordinator
	// traverses the entire current inventory, which includes the extra
	// record; it recovers the extra record and re-verifies the 128
	// baseline records as already present; the pass completes; the
	// evidence phase is established).
	r3 := orch.Execute(ctx)
	if r3.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight (catch-up pass complete, evidence phase established); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if !r3.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete")
	}
	if !r3.Progress.Delegated || r3.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 3: expected Delegated=true and DelegatedOutcome=PassComplete; got delegated=%v outcome=%s", r3.Progress.Delegated, r3.Progress.DelegatedOutcome)
	}
	if r3.Progress.Evidence != nil {
		t.Fatal("no completion evidence until the evidence publication invocation")
	}
	if r3.Progress.Phase != antientropy.PhaseEvidence {
		t.Fatalf("expected PhaseEvidence after the catch-up pass completes; got %s", r3.Progress.Phase)
	}

	// --- At the catch-up boundary: exactly 129 installed records; the
	// extra record is present and matches its fixture; the 128 baseline
	// records are present and match their fixtures.
	cnt129, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages at catch-up boundary: %v", err)
	}
	if cnt129 != 129 {
		t.Fatalf("expected exactly 129 installed records at the catch-up boundary; got %d", cnt129)
	}
	joinedExtra, getErr := joinNode.store.GetByID(extraID)
	if getErr != nil || joinedExtra == nil {
		t.Fatalf("the catch-up must recover the extra record %s; err=%v", extraID, getErr)
	}
	assertImmutableFieldsMatch(t, joinedExtra, extraRecord, "catch-up recovered extra record")
	for _, rec := range authRecords {
		joined, getErr := joinNode.store.GetByID(rec.ID)
		if getErr != nil || joined == nil {
			t.Fatalf("expected record %s to be installed after catch-up; err=%v", rec.ID, getErr)
		}
		assertImmutableFieldsMatch(t, joined, rec, "final baseline record")
	}

	// --- Exact inventory sequences. Baseline: [empty, authIDs[63]].
	// Catch-up: [empty, authIDs[62], authIDs[126]] (the additional earlier
	// extra record shifts the catch-up's page boundaries by one: page 1
	// covers records 1-63 (authIDs[0..62]) and page 2 covers records 64-128
	// plus the extra record (authIDs[63..126] + extra)).
	recInv.mu.Lock()
	invCursors := append([]string{}, recInv.cursors...)
	invIdentities := append([]string{}, recInv.identities...)
	invDialAddrs := append([]string{}, recInv.dialAddrs...)
	recInv.mu.Unlock()
	if len(invCursors) != 5 {
		t.Fatalf("expected exactly 5 inventory requests (2 baseline + 3 catch-up); got %d: %v", len(invCursors), invCursors)
	}
	expectedInvCursors := []string{"", authIDs[63], "", authIDs[62], authIDs[126]}
	wantInvIdentity := "gossipgrid-0." + intSuffix
	expectedInvIdentities := []string{
		wantInvIdentity, wantInvIdentity,
		wantInvIdentity, wantInvIdentity, wantInvIdentity,
	}
	for i := range expectedInvCursors {
		if invCursors[i] != expectedInvCursors[i] {
			t.Fatalf("inventory request %d: expected cursor %q; got %q (identity %q)", i+1, expectedInvCursors[i], invCursors[i], invIdentities[i])
		}
		if invIdentities[i] != expectedInvIdentities[i] {
			t.Fatalf("inventory request %d: expected identity %q; got %q", i+1, expectedInvIdentities[i], invIdentities[i])
		}
	}
	// Actual dial addresses: every request dials source A's real peer
	// address.
	for i := range invDialAddrs {
		if invDialAddrs[i] != seedNode.peerAddr {
			t.Fatalf("inventory request %d: expected dial address %q (source A); got %q", i+1, seedNode.peerAddr, invDialAddrs[i])
		}
	}

	// --- Exact record accounting.
	baselineRecs := r3.Progress.Baseline.Records
	catchUpRecs := r3.Progress.CatchUp.Records
	type expectedRecs struct {
		inventoried, missing, fetched, inserted, present, expired, absent, conflict int
	}
	expBaseline := expectedRecs{128, 128, 128, 128, 0, 0, 0, 0}
	expCatchUp := expectedRecs{129, 1, 1, 1, 128, 0, 0, 0}
	check := func(label string, got antientropy.BootstrapSweepRecordCounts, exp expectedRecs) {
		if got.Inventoried != exp.inventoried {
			t.Errorf("%s: expected Inventoried=%d; got %d", label, exp.inventoried, got.Inventoried)
		}
		if got.Missing != exp.missing {
			t.Errorf("%s: expected Missing=%d; got %d", label, exp.missing, got.Missing)
		}
		if got.Fetched != exp.fetched {
			t.Errorf("%s: expected Fetched=%d; got %d", label, exp.fetched, got.Fetched)
		}
		if got.Inserted != exp.inserted {
			t.Errorf("%s: expected Inserted=%d; got %d", label, exp.inserted, got.Inserted)
		}
		if got.AlreadyPresent != exp.present {
			t.Errorf("%s: expected AlreadyPresent=%d; got %d", label, exp.present, got.AlreadyPresent)
		}
		if got.Expired != exp.expired {
			t.Errorf("%s: expected Expired=%d; got %d", label, exp.expired, got.Expired)
		}
		if got.ConfirmedAbsent != exp.absent {
			t.Errorf("%s: expected ConfirmedAbsent=%d; got %d", label, exp.absent, got.ConfirmedAbsent)
		}
		if got.Conflict != exp.conflict {
			t.Errorf("%s: expected Conflict=%d; got %d", label, exp.conflict, got.Conflict)
		}
	}
	check("baseline", baselineRecs, expBaseline)
	check("catch-up", catchUpRecs, expCatchUp)

	// --- Exact authenticated observation counts: exactly one in each
	// phase (the selector selects source A once in the baseline and once
	// in the catch-up; no re-observation occurs because no retry or
	// failover occurs).
	recObs.mu.Lock()
	obsIdentities := append([]string{}, recObs.identities...)
	obsDialAddrs := append([]string{}, recObs.dialAddrs...)
	recObs.mu.Unlock()
	if len(obsIdentities) != 2 {
		t.Fatalf("expected exactly 2 authenticated observations (1 baseline + 1 catch-up); got %d: %v", len(obsIdentities), obsIdentities)
	}
	wantObsIdentity := "gossipgrid-0." + intSuffix
	if obsIdentities[0] != wantObsIdentity || obsIdentities[1] != wantObsIdentity {
		t.Fatalf("expected both observations of source A (%s); got %v", wantObsIdentity, obsIdentities)
	}
	if obsDialAddrs[0] != seedNode.peerAddr || obsDialAddrs[1] != seedNode.peerAddr {
		t.Fatalf("expected both observations to dial source A (%q); got %v", seedNode.peerAddr, obsDialAddrs)
	}

	// --- Exact fetched-ID sets: the baseline fetches exactly the original
	// 128 IDs (no duplicates, no refetching), and the catch-up fetches
	// exactly the extra ID (all 128 baseline records are already present;
	// no refetching of existing records).
	recFetch.mu.Lock()
	baselineFetched := map[string]int{}
	catchUpFetched := map[string]int{}
	fetchSplit := 16 // baseline: ceil(128/8) = 16 fetch requests
	for i, idSet := range recFetch.idSets {
		for _, id := range idSet {
			if i < fetchSplit {
				baselineFetched[id]++
			} else {
				catchUpFetched[id]++
			}
		}
	}
	recFetch.mu.Unlock()
	if len(baselineFetched) != 128 {
		t.Fatalf("baseline: expected exactly 128 distinct fetched IDs; got %d", len(baselineFetched))
	}
	for _, id := range authIDs {
		if baselineFetched[id] != 1 {
			t.Fatalf("baseline: expected exactly 1 fetch of %s; got %d", id, baselineFetched[id])
		}
	}
	if _, dup := baselineFetched[extraID]; dup {
		t.Fatal("baseline: the extra ID must NOT be fetched by the baseline (it arrived behind the cursor)")
	}
	if len(catchUpFetched) != 1 {
		t.Fatalf("catch-up: expected exactly 1 distinct fetched ID; got %d: %v", len(catchUpFetched), catchUpFetched)
	}
	if catchUpFetched[extraID] != 1 {
		t.Fatalf("catch-up: expected exactly 1 fetch of the extra ID; got %d", catchUpFetched[extraID])
	}
	for _, id := range authIDs {
		if n := catchUpFetched[id]; n != 0 {
			t.Fatalf("catch-up: the baseline records must NOT be refetched (no refetching of existing records); %s fetched %d times", id, n)
		}
	}

	// --- Invocation 4: guarded evidence publication (the real production
	// authorization guard; advances to PhaseCatchUpCompleted).
	r4 := orch.Execute(ctx)
	if r4.Outcome != antientropy.SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 4: expected CatchUpComplete (evidence published); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.Phase != antientropy.PhaseCatchUpCompleted {
		t.Fatalf("invocation 4: expected PhaseCatchUpCompleted; got %s", r4.Progress.Phase)
	}
	if r4.Progress.Delegated {
		t.Fatal("the evidence publication performs no delegation")
	}
	ev := r4.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after evidence publication")
	}
	if ev.ClusterID != "c-3replica" {
		t.Errorf("evidence: expected ClusterID=c-3replica; got %q", ev.ClusterID)
	}
	if ev.EpochID != "e-3replica" {
		t.Errorf("evidence: expected EpochID=e-3replica; got %q", ev.EpochID)
	}
	if ev.SessionID != "session-int" {
		t.Errorf("evidence: expected SessionID=session-int; got %q", ev.SessionID)
	}
	if ev.BaselineSourcePodID != "gossipgrid-0" || ev.CatchUpSourcePodID != "gossipgrid-0" {
		t.Errorf("evidence: expected both phases to complete from source A (gossipgrid-0); got baseline=%q catch-up=%q", ev.BaselineSourcePodID, ev.CatchUpSourcePodID)
	}

	// --- Evidence identity is stable on re-presentation (the same
	// historical evidence is re-presented, not a new one; no additional
	// transfer).
	r5 := orch.Execute(ctx)
	if r5.Outcome != antientropy.SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5: expected CatchUpComplete (re-presentation); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.Evidence == nil || *r5.Progress.Evidence != *ev {
		t.Fatalf("the same completion evidence must be re-presented; before=%+v after=%v", *ev, r5.Progress.Evidence)
	}
	// No additional transfer work on re-presentation (the inventory and
	// fetch request counts are unchanged).
	recInv.mu.Lock()
	invAfter := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	fetchAfter := recFetch.calls
	recFetch.mu.Unlock()
	if invAfter != 5 {
		t.Fatalf("re-presentation: expected no additional inventory requests (5 total); got %d", invAfter)
	}
	if fetchAfter != 17 {
		t.Fatalf("re-presentation: expected no additional fetch requests (16 baseline + 1 catch-up); got %d", fetchAfter)
	}
}

// --- Scenario B: Catch-up interruption and failover ---

// TestCatchupOrchestrator_Integration_CatchUpFailover verifies the catch-up
// interruption and failover scenario with real mTLS and real SQLite:
//
//  1. Source A (gossipgrid-0) has 128 authoritative records (baseline).
//
//  2. Source B (gossipgrid-2) has the same 128 records (catch-up).
//
//  3. A real retryable HTTP failure (503) is injected into source B's peer
//     handler during the catch-up phase, after a completed page.
//
//  4. The catch-up coordinator yields with WaitingForRetry (inherited retry
//     scheduling).
//
//  5. Authenticated re-observation of the active source occurs.
//
//  6. The failed-page cursor is preserved (the retry resumes from the saved
//     cursor, not from the beginning).
//
//  7. The source exhausts its retry budget and is replaced with an empty
//     cursor.
//
//  8. No completion evidence while incomplete.
//
//  9. Installed immutable records survive the replacement.
//
// 10. Exact final accounting.
func TestCatchupOrchestrator_Integration_CatchUpFailover(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// --- Authoritative record collection (128 ascending UUIDv7 records) ---
	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	// Install exact copies into both source stores.
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Create the orchestrator with a recording wrapper ---
	cfg := coordinatorTestCfg()
	cfg.MaxConsecutiveFailuresPerSource = 2
	cfg.InitialRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = 100 * time.Millisecond
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 100 * time.Millisecond

	snapFn := func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: seedNode.peerAddr},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
	orch, recInv, recFetch, recObs, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Invocation 1: baseline (source A, 128 records, 2 pages; the 503
	// handler is NOT yet installed, so the baseline completes normally in
	// one bounded invocation; the catch-up phase is established).
	r1 := orch.Execute(ctx)
	if r1.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline complete, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("the baseline pass must be complete")
	}
	if !r1.Progress.Delegated || r1.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 1: expected Delegated=true and DelegatedOutcome=PassComplete; got delegated=%v outcome=%s", r1.Progress.Delegated, r1.Progress.DelegatedOutcome)
	}
	if r1.Progress.Evidence != nil {
		t.Fatal("no completion evidence while the catch-up is incomplete")
	}
	// Capture the request counters at the baseline/catch-up boundary (the
	// catch-up phase's requests are the requests made after this point).
	recInv.mu.Lock()
	boundaryInvCalls := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	boundaryFetchCalls := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	boundaryObsCount := len(recObs.identities)
	recObs.mu.Unlock()

	// --- Install a custom peer handler on source A (gossipgrid-0) that
	// fails the 2nd inventory request (after != "") with 503. Page 1
	// (after="") succeeds. The production selector picks source A first
	// (lexicographic order), so the catch-up phase encounters the 503 on
	// source A. This simulates a retryable failure during the catch-up
	// phase after a completed page; the coordinator exhausts source A's
	// retry budget and fails over to source B (empty cursor).
	origHandlerA := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			after := r.URL.Query().Get("after")
			if after != "" {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, "source unavailable (page 2+)")
				return
			}
		}
		origHandlerA.ServeHTTP(w, r)
	}))

	// --- Invocation 2: catch-up coordinator construction (a fresh
	// coordinator with an empty inventory cursor and independent
	// accounting; no transfer; no delegation).
	r2 := orch.Execute(ctx)
	if r2.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 2: expected CatchUpInFlight (catch-up coordinator constructed); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.Delegated {
		t.Fatal("the catch-up coordinator construction performs no delegation")
	}
	if r2.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 2: expected DelegatedOutcome=0 (no delegation); got %s", r2.Progress.DelegatedOutcome)
	}
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Fatalf("the catch-up coordinator must start with an empty cursor; got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}

	// --- Invocation 3: catch-up page 1 (the catch-up coordinator selects
	// source A, fetches page 1 — all 64 records already present (installed
	// by the baseline); then attempts page 2, which fails with 503). The
	// coordinator sets RetryNotBefore and yields WaitingForRetry.
	r3 := orch.Execute(ctx)
	if r3.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight (page 1 complete, page 2 failed); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if !r3.Progress.Delegated || r3.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 3: expected Delegated=true and DelegatedOutcome=WaitingForRetry; got delegated=%v outcome=%s", r3.Progress.Delegated, r3.Progress.DelegatedOutcome)
	}
	if r3.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must NOT be complete (page 2 failed)")
	}
	cuProg3 := r3.Progress.CatchUp
	if cuProg3.RetryNotBefore.IsZero() {
		t.Fatal("the catch-up coordinator must set RetryNotBefore after a retryable failure")
	}
	// The failed page's cursor is preserved (page 1's cursor).
	page1Cursor := cuProg3.ActiveSweep.Cursor
	if page1Cursor != authIDs[63] {
		t.Fatalf("the failed page must preserve the page-1 cursor %q (record 64); got %q", authIDs[63], page1Cursor)
	}
	if cuProg3.RetryableSourceFailures != 1 {
		t.Fatalf("expected RetryableSourceFailures=1 after the first catch-up failure; got %d", cuProg3.RetryableSourceFailures)
	}
	if r3.Progress.Evidence != nil {
		t.Fatal("no completion evidence while the catch-up is incomplete")
	}

	// --- Capture the request counters BEFORE the pre-retry Execute
	// invocation (the actual catch-up inventory client counters, not the
	// retired baseline client's counters). The catch-up inventory client
	// is the recordedInventoryClient (recInv).
	recInv.mu.Lock()
	boundaryInvCalls3 := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	boundaryFetchCalls3 := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	boundaryObsCount3 := len(recObs.identities)
	recObs.mu.Unlock()

	// --- Pre-retry Execute (invocation 3b): BEFORE advancing the injected
	// clock, invoke Execute once. The catchupClockSource is deterministic
	// (it does not advance on its own), so the clock is still before the
	// retry-not-before boundary. The coordinator must yield
	// WaitingForRetry WITHOUT performing any observation, inventory, or
	// fetch work (the "no additional work before eligibility" property).
	// Wall-clock advancement does not justify skipping this assertion.
	r3b := orch.Execute(ctx)
	if r3b.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3b (pre-retry): expected CatchUpInFlight (WaitingForRetry before eligibility); got %s (err=%v)", r3b.Outcome, r3b.Error)
	}
	if !r3b.Progress.Delegated || r3b.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 3b: expected Delegated=true and DelegatedOutcome=WaitingForRetry (before eligibility); got delegated=%v outcome=%s", r3b.Progress.Delegated, r3b.Progress.DelegatedOutcome)
	}
	// No additional observation, inventory, or fetch: the counters are
	// unchanged from invocation 3.
	recInv.mu.Lock()
	invAfter3b := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	fetchAfter3b := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	obsAfter3b := len(recObs.identities)
	recObs.mu.Unlock()
	if invAfter3b != boundaryInvCalls3 {
		t.Fatalf("pre-retry: no additional inventory requests expected: expected %d; got %d", boundaryInvCalls3, invAfter3b)
	}
	if fetchAfter3b != boundaryFetchCalls3 {
		t.Fatalf("pre-retry: no additional fetch requests expected: expected %d; got %d", boundaryFetchCalls3, fetchAfter3b)
	}
	if obsAfter3b != boundaryObsCount3 {
		t.Fatalf("pre-retry: no additional observations expected: expected %d; got %d", boundaryObsCount3, obsAfter3b)
	}

	// --- Advance the injected clock to the retry boundary. (The coordinator
	// gates a retry on RetryNotBefore at the start of the next Execute
	// invocation; while the clock is before that boundary the coordinator
	// yields WaitingForRetry without performing any work. The pre-retry
	// Execute above verified this property deterministically using the
	// injected clock.)
	clock.advancePastRetry(cuProg3.RetryNotBefore)

	// --- Invocation 4: after the retry boundary: an authenticated
	// re-observation of source A occurs (a distinct coordination action) and
	// the retry of the exact failed-page cursor (authIDs[63]) is attempted,
	// which fails again with 503. The consecutive failure streak reaches 2
	// (the retry budget is exhausted); the coordinator archives source A's
	// sweep and yields WaitingForSource (the no-source backoff boundary is
	// set).
	r5 := orch.Execute(ctx)
	if r5.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 4: expected CatchUpInFlight (re-observation + retry failed, source exhausted); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if !r5.Progress.Delegated || r5.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 4: expected Delegated=true and DelegatedOutcome=WaitingForSource (after exhaustion); got delegated=%v outcome=%s", r5.Progress.Delegated, r5.Progress.DelegatedOutcome)
	}
	cuProg5 := r5.Progress.CatchUp
	if cuProg5.ConsecutiveFailures != 0 {
		t.Fatalf("expected ConsecutiveFailures=0 (reset on source exhaustion); got %d", cuProg5.ConsecutiveFailures)
	}
	if cuProg5.RetryableSourceFailures != 2 {
		t.Fatalf("expected RetryableSourceFailures=2 (two failed page 2 attempts); got %d", cuProg5.RetryableSourceFailures)
	}
	if cuProg5.PassComplete {
		t.Fatal("the catch-up pass must NOT be complete (source A is exhausted; the pass is incomplete)")
	}
	if r5.Progress.Evidence != nil {
		t.Fatal("no completion evidence while the catch-up is incomplete")
	}

	// --- Advance to the next retry boundary (the no-source backoff).
	if !cuProg5.RetryNotBefore.IsZero() {
		clock.advancePastRetry(cuProg5.RetryNotBefore)
	}

	// --- Invocation 5: after the no-source backoff: the catch-up coordinator
	// starts a new traversal round and selects source B (gossipgrid-2) with
	// an empty cursor. The replacement sweep completes (all 128 records
	// already present; 2 pages in one bounded invocation); the pass
	// completes; the evidence phase is established.
	r6 := orch.Execute(ctx)
	if r6.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 5: expected CatchUpInFlight (source B selected, pass complete, evidence phase established); got %s (err=%v)", r6.Outcome, r6.Error)
	}
	if !r6.Progress.Delegated || r6.Progress.DelegatedOutcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 5: expected Delegated=true and DelegatedOutcome=PassComplete; got delegated=%v outcome=%s", r6.Progress.Delegated, r6.Progress.DelegatedOutcome)
	}
	cuProg6 := r6.Progress.CatchUp
	if !cuProg6.PassComplete {
		t.Fatal("the catch-up pass must be complete (source B's sweep finished)")
	}
	if cuProg6.ActiveSourcePodID != "gossipgrid-2" {
		t.Fatalf("expected ActiveSourcePodID=gossipgrid-2 after failover; got %q", cuProg6.ActiveSourcePodID)
	}
	if cuProg6.SourceReplacements != 1 {
		t.Fatalf("expected SourceReplacements=1 (source A -> source B); got %d", cuProg6.SourceReplacements)
	}
	if r6.Progress.Phase != antientropy.PhaseEvidence {
		t.Fatalf("expected PhaseEvidence after the catch-up pass completes; got %s", r6.Progress.Phase)
	}
	if r6.Progress.Evidence != nil {
		t.Fatal("no completion evidence until the evidence publication invocation")
	}

	// --- The join store contains exactly 128 records (all installed by
	// baseline; the catch-up re-verified them as AlreadyPresent).
	cnt, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if cnt != 128 {
		t.Fatalf("expected exactly 128 final join-store records; got %d", cnt)
	}

	// --- Installed immutable records survive the replacement: verify all
	// 128 records match the fixture.
	for _, rec := range authRecords {
		joined, err := joinNode.store.GetByID(rec.ID)
		if err != nil || joined == nil {
			t.Fatalf("expected record %s to be installed; err=%v", rec.ID, err)
		}
		assertImmutableFieldsMatch(t, joined, rec, "final after failover")
	}

	// --- Exact catch-up observer sequence: A, A, B (source A initial, source
	// A re-observation on retry, source B failover).
	recObs.mu.Lock()
	allObsIdentities := append([]string{}, recObs.identities...)
	allObsDialAddrs := append([]string{}, recObs.dialAddrs...)
	recObs.mu.Unlock()
	catchUpObs := allObsIdentities[boundaryObsCount:]
	wantA := "gossipgrid-0." + intSuffix
	wantB := "gossipgrid-2." + intSuffix
	expectedCatchUpObs := []string{wantA, wantA, wantB}
	if len(catchUpObs) != len(expectedCatchUpObs) {
		t.Fatalf("expected exactly %d catch-up observations (A, A, B); got %d: %v", len(expectedCatchUpObs), len(catchUpObs), catchUpObs)
	}
	for i, expected := range expectedCatchUpObs {
		if catchUpObs[i] != expected {
			t.Fatalf("catch-up observation %d: expected %q (A, A, B); got %q (full order: %v)", i+1, expected, catchUpObs[i], allObsIdentities)
		}
	}
	// Actual dial addresses for the catch-up observations.
	catchUpObsAddrs := allObsDialAddrs[boundaryObsCount:]
	if catchUpObsAddrs[0] != seedNode.peerAddr || catchUpObsAddrs[1] != seedNode.peerAddr || catchUpObsAddrs[2] != source2.peerAddr {
		t.Fatalf("expected catch-up observation dial addresses [A, A, B] (%q, %q, %q); got %v", seedNode.peerAddr, seedNode.peerAddr, source2.peerAddr, catchUpObsAddrs)
	}

	// --- Exact catch-up inventory sequence: A/empty, A/authIDs[63],
	// A/authIDs[63] (retry of the exact failed-page cursor), B/empty,
	// B/authIDs[63] (the replacement's page 2).
	recInv.mu.Lock()
	allInvCursors := append([]string{}, recInv.cursors...)
	allInvIdentities := append([]string{}, recInv.identities...)
	allInvAddrs := append([]string{}, recInv.dialAddrs...)
	recInv.mu.Unlock()
	catchUpInvCursors := allInvCursors[boundaryInvCalls:]
	catchUpInvIdentities := allInvIdentities[boundaryInvCalls:]
	catchUpInvAddrs := allInvAddrs[boundaryInvCalls:]
	expectedCatchUpInvCursors := []string{"", authIDs[63], authIDs[63], "", authIDs[63]}
	expectedCatchUpInvIdentities := []string{wantA, wantA, wantA, wantB, wantB}
	if len(catchUpInvCursors) != len(expectedCatchUpInvCursors) {
		t.Fatalf("expected exactly 5 catch-up inventory requests; got %d: %v", len(catchUpInvCursors), catchUpInvCursors)
	}
	for i := range expectedCatchUpInvCursors {
		if catchUpInvCursors[i] != expectedCatchUpInvCursors[i] {
			t.Fatalf("catch-up inventory request %d: expected cursor %q; got %q (identity %q)", i+1, expectedCatchUpInvCursors[i], catchUpInvCursors[i], catchUpInvIdentities[i])
		}
		if catchUpInvIdentities[i] != expectedCatchUpInvIdentities[i] {
			t.Fatalf("catch-up inventory request %d: expected identity %q; got %q", i+1, expectedCatchUpInvIdentities[i], catchUpInvIdentities[i])
		}
	}
	// Actual dial addresses for the catch-up inventory requests.
	expectedCatchUpInvAddrs := []string{seedNode.peerAddr, seedNode.peerAddr, seedNode.peerAddr, source2.peerAddr, source2.peerAddr}
	for i := range expectedCatchUpInvAddrs {
		if catchUpInvAddrs[i] != expectedCatchUpInvAddrs[i] {
			t.Fatalf("catch-up inventory request %d: expected dial address %q; got %q", i+1, expectedCatchUpInvAddrs[i], catchUpInvAddrs[i])
		}
	}

	// --- Exact catch-up record accounting: 192 inventoried (128 from the
	// abandoned source A sweep + 128 from the replacement source B sweep),
	// 192 already present (all installed by the baseline), with every other
	// record counter zero (no missing, fetched, inserted, expired,
	// confirmed-absent, or conflicts).
	cuRecs := r6.Progress.CatchUp.Records
	type expectedRecs struct {
		inventoried, missing, fetched, inserted, present, expired, absent, conflict int
	}
	expCatchUp := expectedRecs{192, 0, 0, 0, 192, 0, 0, 0}
	check := func(label string, got antientropy.BootstrapSweepRecordCounts, exp expectedRecs) {
		if got.Inventoried != exp.inventoried {
			t.Errorf("%s: expected Inventoried=%d; got %d", label, exp.inventoried, got.Inventoried)
		}
		if got.Missing != exp.missing {
			t.Errorf("%s: expected Missing=%d; got %d", label, exp.missing, got.Missing)
		}
		if got.Fetched != exp.fetched {
			t.Errorf("%s: expected Fetched=%d; got %d", label, exp.fetched, got.Fetched)
		}
		if got.Inserted != exp.inserted {
			t.Errorf("%s: expected Inserted=%d; got %d", label, exp.inserted, got.Inserted)
		}
		if got.AlreadyPresent != exp.present {
			t.Errorf("%s: expected AlreadyPresent=%d; got %d", label, exp.present, got.AlreadyPresent)
		}
		if got.Expired != exp.expired {
			t.Errorf("%s: expected Expired=%d; got %d", label, exp.expired, got.Expired)
		}
		if got.ConfirmedAbsent != exp.absent {
			t.Errorf("%s: expected ConfirmedAbsent=%d; got %d", label, exp.absent, got.ConfirmedAbsent)
		}
		if got.Conflict != exp.conflict {
			t.Errorf("%s: expected Conflict=%d; got %d", label, exp.conflict, got.Conflict)
		}
	}
	check("catch-up", cuRecs, expCatchUp)
	// Two retryable failures (page 2 failed twice) and one source
	// replacement (source A -> source B) in the catch-up phase.
	if cuProg6.RetryableSourceFailures != 2 {
		t.Errorf("catch-up: expected RetryableSourceFailures=2; got %d", cuProg6.RetryableSourceFailures)
	}
	if cuProg6.SourceReplacements != 1 {
		t.Errorf("catch-up: expected SourceReplacements=1; got %d", cuProg6.SourceReplacements)
	}

	// --- No catch-up fetch requests (all 128 records were installed by the
	// baseline; the catch-up re-verified them as already present; no
	// missing/fetched/inserted).
	recFetch.mu.Lock()
	catchUpFetchCalls := recFetch.calls - boundaryFetchCalls
	recFetch.mu.Unlock()
	if catchUpFetchCalls != 0 {
		t.Fatalf("expected no catch-up fetch requests (all 128 records installed by the baseline); got %d", catchUpFetchCalls)
	}

	// --- Invocation 6: guarded evidence publication (the real production
	// authorization guard; advances to PhaseCatchUpCompleted).
	r7 := orch.Execute(ctx)
	if r7.Outcome != antientropy.SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 6: expected CatchUpComplete (evidence published); got %s (err=%v)", r7.Outcome, r7.Error)
	}
	if r7.Progress.Phase != antientropy.PhaseCatchUpCompleted {
		t.Fatalf("invocation 6: expected PhaseCatchUpCompleted; got %s", r7.Progress.Phase)
	}
	if r7.Progress.Delegated {
		t.Fatal("the evidence publication performs no delegation")
	}
	ev := r7.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after evidence publication")
	}
	if ev.ClusterID != "c-3replica" {
		t.Errorf("evidence: expected ClusterID=c-3replica; got %q", ev.ClusterID)
	}
	if ev.EpochID != "e-3replica" {
		t.Errorf("evidence: expected EpochID=e-3replica; got %q", ev.EpochID)
	}
	if ev.SessionID != "session-int" {
		t.Errorf("evidence: expected SessionID=session-int; got %q", ev.SessionID)
	}
	if ev.BaselineSourcePodID != "gossipgrid-0" {
		t.Errorf("evidence: expected baseline source gossipgrid-0; got %q", ev.BaselineSourcePodID)
	}
	if ev.CatchUpSourcePodID != "gossipgrid-2" {
		t.Errorf("evidence: expected catch-up source gossipgrid-2 (the replacement); got %q", ev.CatchUpSourcePodID)
	}
}

// --- Scenario C: Authorization and privilege isolation ---

// TestCatchupOrchestrator_Integration_AuthPrivilegeIsolation verifies the
// authorization and privilege isolation scenario with real mTLS and real
// SQLite:
//
//  1. Capture the durable SQLite binding via GetBinding before baseline.
//
//  2. Complete the catch-up session (baseline + catch-up + evidence).
//
//  3. Verify the replica remains SYNCING (no promotion to READY).
//
//  4. Verify ordinary application writes are denied.
//
//  5. Verify ordinary replication inbound and outbound are denied.
//
//  6. Verify bootstrap-source serving is denied.
//
//  7. Verify premature SetReady is rejected.
//
//  8. Verify the durable binding is identical (unchanged).
//
//  9. Revoke the actual local authorization (stop the controller) →
//     AuthorizationUnavailable with no further observation/selection/
//     inventory/fetch.
//
// 10. Historical evidence and installed immutable records are preserved.
//
//  11. Completed-session re-execution under valid authorization performs no
//     additional transfer.
func TestCatchupOrchestrator_Integration_AuthPrivilegeIsolation(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// --- Authoritative record collection (128 ascending UUIDv7 records) ---
	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	// Install exact copies into both source stores.
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Capture the durable SQLite binding via GetBinding before baseline.
	bindingBefore, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding before baseline: %v", err)
	}
	if bindingBefore == nil {
		t.Fatal("expected a durable join binding before baseline")
	}

	// --- Create the orchestrator with a recording wrapper ---
	cfg := coordinatorTestCfg()
	cfg.InitialRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = 100 * time.Millisecond
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 100 * time.Millisecond

	snapFn := func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: seedNode.peerAddr},
				{Hostname: "gossipgrid-2." + intSuffix, PodIdentity: "gossipgrid-2", Address: source2.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
	orch, recInv, recFetch, recObs, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Drive the session to completion (baseline + catch-up + evidence).
	// The injected clock starts at wall time, so every retry/backoff boundary
	// (set from the injected clock) is in the past at the next Execute
	// invocation; the bounded drive loop never needs to advance the clock,
	// but it does so defensively to avoid a wall-time race.
	r1 := orch.Execute(ctx) // baseline
	if !r1.Progress.Baseline.RetryNotBefore.IsZero() {
		clock.advancePastRetry(r1.Progress.Baseline.RetryNotBefore)
	}
	r3 := executeUntilCatchUpComplete(t, ctx, orch, clock)
	ev := r3.Progress.Evidence
	if ev == nil {
		t.Fatal("expected evidence to be published")
	}

	// --- Verify the replica remains SYNCING (no promotion to READY).
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Fatalf("the replica must remain SYNCING after catch-up completion; got %s", joinNode.ctrl.State())
	}
	if joinNode.ctrl.State().IsReady() {
		t.Fatal("the replica must not be READY (catch-up completion does not promote)")
	}

	// --- Verify ordinary application writes are denied.
	admission := joinNode.ctrl.Admission()
	if admission.CheckWrite(ctx).Allowed {
		t.Fatal("ordinary application writes must be denied for a SYNCING replica")
	}

	// --- Verify ordinary replication inbound and outbound are denied.
	reqCtx := lifecycle.RequestContext{
		ClusterID: seedNode.ctrl.LocalBinding().ClusterID,
		EpochID:   seedNode.ctrl.LocalBinding().EpochID,
	}
	if admission.CheckReplicationInbound(ctx, reqCtx).Allowed {
		t.Fatal("ordinary replication inbound must be denied for a SYNCING replica")
	}
	if admission.CheckReplicationOutbound(ctx).Allowed {
		t.Fatal("ordinary replication outbound must be denied for a SYNCING replica")
	}

	// --- Verify bootstrap-source serving is denied.
	if admission.CheckBootstrapSourceInbound(ctx, reqCtx).Allowed {
		t.Fatal("bootstrap-source serving must be denied for a SYNCING replica")
	}

	// --- Verify premature SetReady is rejected.
	if err := joinNode.ctrl.SetReady("premature promotion test"); err == nil {
		t.Fatal("SetReady must reject premature promotion for a join-provenance binding in SYNCING")
	}

	// --- Capture the request counters at the moment the session is complete
	// (before any revocation or re-execution). The completed-session
	// re-execution below must leave every counter unchanged.
	recInv.mu.Lock()
	boundaryInvCalls := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	boundaryFetchCalls := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	boundaryObsCount := len(recObs.identities)
	recObs.mu.Unlock()

	// --- Completed-session re-execution BEFORE stopping the controller (the
	// controller is still running, so the phase-boundary revalidation
	// succeeds): a completed session re-presented under valid authorization
	// performs no additional transfer — no new observation, selection,
	// inventory, or fetch.
	rRe := orch.Execute(ctx)
	if rRe.Outcome != antientropy.SessionOutcomeCatchUpComplete {
		t.Fatalf("completed-session re-execution: expected CatchUpComplete; got %s (err=%v)", rRe.Outcome, rRe.Error)
	}
	if rRe.Progress.Phase != antientropy.PhaseCatchUpCompleted {
		t.Fatalf("completed-session re-execution: expected PhaseCatchUpCompleted; got %s", rRe.Progress.Phase)
	}
	if rRe.Progress.Delegated {
		t.Fatal("a completed-session re-execution performs no delegation")
	}
	if rRe.Progress.Evidence == nil {
		t.Fatal("the completed session must re-present its completion evidence")
	}
	if *rRe.Progress.Evidence != *ev {
		t.Errorf("re-presented evidence changed: before=%+v after=%+v", *ev, *rRe.Progress.Evidence)
	}
	recInv.mu.Lock()
	invAfterRe := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	fetchAfterRe := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	obsAfterRe := len(recObs.identities)
	recObs.mu.Unlock()
	if invAfterRe != boundaryInvCalls {
		t.Fatalf("completed-session re-execution must perform no inventory requests: expected %d; got %d", boundaryInvCalls, invAfterRe)
	}
	if fetchAfterRe != boundaryFetchCalls {
		t.Fatalf("completed-session re-execution must perform no fetch requests: expected %d; got %d", boundaryFetchCalls, fetchAfterRe)
	}
	if obsAfterRe != boundaryObsCount {
		t.Fatalf("completed-session re-execution must perform no observations: expected %d; got %d", boundaryObsCount, obsAfterRe)
	}

	// --- Verify the durable binding is identical (unchanged after the
	// completed session and its re-execution).
	bindingAfter, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after catch-up: %v", err)
	}
	if bindingAfter == nil {
		t.Fatal("expected a durable join binding after catch-up")
	}
	if *bindingAfter != *bindingBefore {
		t.Errorf("binding changed: before=%+v after=%+v", *bindingBefore, *bindingAfter)
	}

	// --- Revoke the actual local authorization (stop the controller).
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	joinNode.ctrl.Stop(stopCtx)
	stopCancel()

	// --- After revocation: the phase-boundary revalidation fails and the
	// session yields AuthorizationUnavailable with no further observation,
	// selection, inventory, or fetch — the request counters are unchanged
	// from the completed-session state (the re-execution performed no work).
	r4 := orch.Execute(ctx)
	if r4.Outcome != antientropy.SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("expected AuthorizationUnavailable after revocation; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	recInv.mu.Lock()
	invAfterRevoke := recInv.calls
	recInv.mu.Unlock()
	recFetch.mu.Lock()
	fetchAfterRevoke := recFetch.calls
	recFetch.mu.Unlock()
	recObs.mu.Lock()
	obsAfterRevoke := len(recObs.identities)
	recObs.mu.Unlock()
	if invAfterRevoke != boundaryInvCalls {
		t.Errorf("no additional inventory requests after revocation expected: expected %d; got %d", boundaryInvCalls, invAfterRevoke)
	}
	if fetchAfterRevoke != boundaryFetchCalls {
		t.Errorf("no additional fetch requests after revocation expected: expected %d; got %d", boundaryFetchCalls, fetchAfterRevoke)
	}
	if obsAfterRevoke != boundaryObsCount {
		t.Errorf("no additional observations after revocation expected: expected %d; got %d", boundaryObsCount, obsAfterRevoke)
	}

	// --- The durable binding is identical again after revocation (the
	// revocation does not rewrite the binding).
	bindingAfterRevoke, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after revocation: %v", err)
	}
	if bindingAfterRevoke == nil {
		t.Fatal("expected a durable join binding after revocation")
	}
	if *bindingAfterRevoke != *bindingBefore {
		t.Errorf("binding changed after revocation: before=%+v after=%+v", *bindingBefore, *bindingAfterRevoke)
	}

	// --- Historical evidence and installed immutable records are preserved.
	snap := orch.Snapshot()
	if snap.Evidence == nil {
		t.Fatal("historical evidence must be preserved after revocation")
	}
	if snap.Evidence.ClusterID != ev.ClusterID || snap.Evidence.EpochID != ev.EpochID || snap.Evidence.SessionID != ev.SessionID {
		t.Errorf("historical evidence changed: before=%+v after=%+v", *ev, *snap.Evidence)
	}
	for _, rec := range authRecords {
		joined, err := joinNode.store.GetByID(rec.ID)
		if err != nil || joined == nil {
			t.Errorf("expected record %s to be preserved after revocation; err=%v", rec.ID, err)
			continue
		}
		assertImmutableFieldsMatch(t, joined, rec, "after revocation")
	}
}

// Suppress unused variable warnings for the errors import (used in
// store.ErrNotFound checks in other tests in the same package).
var _ = errors.Is
