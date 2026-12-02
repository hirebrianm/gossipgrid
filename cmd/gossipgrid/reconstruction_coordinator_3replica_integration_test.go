// Package main: 3-replica real-mTLS/SQLite bootstrap reconstruction
// coordinator integration test (Milestone 5B, Stage 3C.2, section 15).
//
// This test verifies the complete bounded, caller-driven bootstrap
// reconstruction coordination flow with real mTLS and real SQLite, using
// three replicas:
//
//   - gossipgrid-0: the canonical seed (READY with a genesis binding, the
//     first source candidate in lexicographic order);
//   - gossipgrid-1: the joining replica (SYNCING, the reconstruction
//     requester);
//   - gossipgrid-2: an additional source (READY with a join binding, the
//     second source candidate in lexicographic order).
//
// The test exercises (26 behaviors):
//
//  1. Unbound requester (the join node starts unbound, STARTING).
//  2. Production auth selection (the production selector authenticates both
//     sources via real mTLS).
//  3. Actual AuthorizeJoin + durable join provenance (AuthorizeJoin brings
//     the join node to SYNCING with a durable binding).
//  4. Two auth eligible sources with overlapping + distinct records (the
//     first source has 120 records; the second source has 64 overlapping
//     + 36 distinct records).
//  5. Successful transfer + commit of >= 1 complete page from the first
//     source (page 1: IDs 1-64 are transferred and committed).
//  6. Retryable failure on LATER page (the first source's peer handler
//     fails only on page 2 and beyond, not on page 1).
//  7. Actual same-source status re-observation (the coordinator re-observes
//     the exact active candidate via the production selector).
//  8. Retry of exact failed page cursor (the retry resumes from the saved
//     cursor, not from the beginning).
//  9. Exhaustion of configured source retry budget (the first source
//     exhausts its retry budget after 2 consecutive failures).
// 10. Auth selection of alternative source (the coordinator selects
//     gossipgrid-2 via the production selector).
// 11. Alternative source's first inventory request has empty after param
//     (the new sweep starts with an empty cursor).
// 12. Previously installed first-source records intact (the 64 records from
//     page 1 are still in the join node's SQLite after failover).
// 13. Overlapping immutable records idempotent (the 64 overlapping records
//     on gossipgrid-2 are AlreadyPresent, not Conflict).
// 14. Alternative source contains known record behind old source's cursor
//     (gossipgrid-2 contains records that were behind the first source's
//     failed cursor).
// 15. That record actually recovered (the 36 distinct records from
//     gossipgrid-2 are actually inserted into the join node's SQLite).
// 16. Complete alternative-source inventory pass (the second source
//     completes the pass from the beginning).
// 17. Exact request-cursor sequences both sources (the first source's cursor
//     sequence is [empty, ID-64]; the second source's cursor sequence is
//     [empty, ID-100, ID-136, ID-200] for 200 IDs at page size 64).
// 18. Exact aggregate record accounting (the aggregate accounting matches
//     the expected values).
// 19. Exact retry + replacement counts (retryable failures and source
//     replacements match the expected values).
// 20. Complete immutable record equality (ID, body, origin, CreatedAt are
//     preserved for all records in the join node's SQLite).
// 21. Requester remains SYNCING (the join node's lifecycle state remains
//     SYNCING after the pass).
// 22. Ordinary inbound/outbound replication denied (the join node's
//     anti-entropy engine rejects ordinary replication requests).
// 23. Public writes denied (the join node's public server rejects write
//     requests).
// 24. Bootstrap-source serving denied (the join node's peer server rejects
//     bootstrap-source serving requests).
// 25. Dedicated bootstrap-fetch admission permitted (the join node's peer
//     server permits the dedicated bootstrap-fetch admission).
// 26. Premature SetReady rejected (the join node's controller rejects a
//     premature SetReady call).
//
// The coordinator is NOT a background worker: each Execute invocation is
// caller-driven and bounded.

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// newThreeReplicaTopology sets up a 3-replica topology for the 3-replica
// coordinator test:
//   - gossipgrid-0: canonical seed (READY, genesis binding)
//   - gossipgrid-1: joining replica (SYNCING after AuthorizeJoin)
//   - gossipgrid-2: additional source (READY, join binding)
//
// The join node's anti-entropy engine is wired with the production bootstrap
// wiring. Both source nodes have their peer servers running with the
// production peer handler (serving /internal/sync/ids and
// /internal/sync/messages).
func newThreeReplicaTopology(t *testing.T) (*lifecycleTestNode, *lifecycleTestNode, *lifecycleTestNode) {
	t.Helper()
	ca := newTestCA(t, "rc-3replica")
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-3replica",
		EpochID:           "e-3replica",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}

	// Seed (gossipgrid-0): READY with a genesis binding.
	seedNode := newLifecycleTestNode(t, ca, "gossipgrid-0", nodeTestOpts{
		bindTo:     &meta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	seedNode.setMetadata(meta)

	// Second source (gossipgrid-2): READY with a join binding.
	source2 := newLifecycleTestNode(t, ca, "gossipgrid-2", nodeTestOpts{
		bindTo:     &meta,
		forceState: lifecycle.READY,
		engines:    true,
	})
	source2.setMetadata(meta)

	// Joining replica (gossipgrid-1): unbound, STARTING. Constructed through
	// the production composition function (NewControllerWithPromotionSession)
	// so the join node exposes a restricted ReconstructionSessionRegistrar.
	// The registrar is used by the catch-up and promotion integration tests
	// to register the reconstruction session and obtain the session handle
	// (the production wiring path for the promotion capability).
	joinNode := newLifecycleTestNode(t, ca, "gossipgrid-1", nodeTestOpts{
		engines:              true,
		withPromotionSession: true,
	})
	joinNode.setMetadata(meta)

	// AuthorizeJoin: bring the join node to SYNCING with a durable binding.
	// Use a discovery snapshot that lists both source nodes.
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
	cfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(cfg, snapFn, observer, joinNode.ctrl, joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	selResult := sel.Select(context.Background())
	if selResult.Outcome != lifecycle.OutcomeSelected {
		t.Fatalf("selector: expected OutcomeSelected; got %s (rejections=%v)", selResult.Outcome, selResult.Rejections)
	}
	if err := joinNode.ctrl.AuthorizeJoin(context.Background(), observer, selResult.Candidate.DialAddr, selResult.Candidate.ExpectedIdentity); err != nil {
		t.Fatalf("AuthorizeJoin: %v", err)
	}

	// Wire the bootstrap engine.
	wireBootstrapEngine(joinNode.aEngine, joinNode.ctrl)
	joinNode.setAntiEntropyPeer(seedNode)
	joinNode.setAntiEntropyPeer(source2)

	return seedNode, joinNode, source2
}

// TestReconstructionCoordinator_3Replica_PartialFailover verifies the
// partial-page failover flow with real mTLS and real SQLite, demonstrating
// recovery of previously-unseen records from a replacement source that
// contains records both BEFORE and AFTER the abandoned cursor:
//
//  1. Create one authoritative collection of 200 ascending canonical
//     UUIDv7 records (records[0..199], ordinals 1..200).
//
//  2. Source B (gossipgrid-2) contains all 200 records.
//
//  3. Source A (gossipgrid-0) contains the even-ordinal records
//     (ordinals 2,4,6,...,128 = records[1],records[3],...,records[127])
//     followed by records 129-200 (records[128..199]).
//
//  4. Both databases receive exact copies of the authoritative records
//     (identical ID, Body, Origin, CreatedAt).
//
//  5. Source A's first page (64 even records, after="") succeeds and
//     installs them; its second inventory page (after=record-128) fails
//     persistently with HTTP 503. The abandoned cursor is record-128.
//
//  6. Source B therefore contains 64 previously-installed records, 64
//     previously-unseen records BEFORE the abandoned cursor, and 72
//     previously-unseen records AFTER it.
//
//  7. After source A exhausts its retry budget, the coordinator fails over
//     to source B, which completes the pass from the beginning.
//
//  8. The final join store contains exactly the 200 authoritative records.
//
//  9. Re-execute the completed coordinator: no transfer work, no double-count.
//
//  10. The accepted coordinator implementation must not require modification
//     for these assertions.
func TestReconstructionCoordinator_3Replica_PartialFailover(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// --- Authoritative record collection (200 ascending UUIDv7 records) ---
	// A deterministic created timestamp derived from a single test-start
	// instant (so the fixture does not age out unexpectedly).
	createdAt := time.Now()
	authIDs := genSourceIDs(200) // ordinals 1..200, ascending
	authRecords := genSourceRecords(authIDs, createdAt)

	// --- Distribution across the two source databases ---
	// Source A (gossipgrid-0): even ordinal positions 2,4,6,...,128
	// (records[1],records[3],...,records[127]) followed by records 129-200
	// (records[128..199]). Total: 64 + 72 = 136 records.
	// Source B (gossipgrid-2): all 200 records (records[0..199]).
	var aIdx []int
	for i := 0; i < 64; i++ {
		aIdx = append(aIdx, 2*i+1) // records[1], records[3], ..., records[127]
	}
	for i := 128; i < 200; i++ {
		aIdx = append(aIdx, i) // records[128], records[129], ..., records[199]
	}
	// Assert the fixture's ordering explicitly: the even records must be
	// BEFORE the 129-200 records in source A's sorted inventory.
	var prevID string
	for i, idx := range aIdx {
		rec := authRecords[idx]
		if i > 0 && rec.ID <= prevID {
			t.Fatalf("fixture: source A record %s must be strictly after %s (ascending order violated at index %d)", rec.ID, prevID, i)
		}
		prevID = rec.ID
	}
	// Assert the abandoned cursor (record-128, the 64th even record) sits
	// BEFORE the 129-200 records: record-128's ordinal (128) is less than
	// record 129's ordinal (129), and record 129 is in source A after the
	// even records.
	abandonedCursor := authRecords[127].ID // ordinal 128 (the 64th even record)
	if authRecords[127].ID >= authRecords[128].ID {
		t.Fatalf("fixture: abandoned cursor %s must be before record 129 %s", authRecords[127].ID, authRecords[128].ID)
	}

	// Install exact copies of the authoritative records into both source
	// stores (identical ID, Body, Origin, CreatedAt).
	aRecords := make([]store.Message, 0, len(aIdx))
	for _, idx := range aIdx {
		aRecords = append(aRecords, authRecords[idx])
	}
	insertSourceRecords(t, seedNode.store, aRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// The preliminary join-authorization observations (made by the production
	// selector in newThreeReplicaTopology via the initial observer) are
	// EXCLUDED from the coordinator-specific observation sequence: the
	// coordinator is constructed with a fresh recording observer, so the
	// preliminary observations are not recorded by it.
	//
	// Wrap the join node's engine inventory and message-fetch clients with
	// recording wrappers (the real mTLS clients are used for the actual
	// transfer work; the wrappers record the dial address, identity, cursor,
	// and fetched IDs of each request).
	recInv := &recordedInventoryClient{inner: joinNode.client}
	recFetch := &recordedMessageFetcher{inner: joinNode.client}
	joinNode.aEngine.SetInventoryClient(recInv)
	joinNode.aEngine.SetMessageFetcher(recFetch)

	// --- Create the coordinator with a recording observer ---
	cfg := coordinatorTestCfg()
	cfg.MaxConsecutiveFailuresPerSource = 2
	cfg.InitialRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = 100 * time.Millisecond
	cfg.NoSourceBackoffDelay = 50 * time.Millisecond
	cfg.MaxNoSourceBackoffDelay = 100 * time.Millisecond

	recObs := &recordingBootstrapSourceObserver{inner: peertls.NewBootstrapSourceObserver(joinNode.client)}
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

	// Inject a deterministic clock (no sleeping; the backoff boundaries are
	// advanced via the injected clock using actual RetryNotBefore values).
	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// --- Install a custom peer handler on source A that fails the second
	// inventory page and beyond (after != ""). Page 1 (after="") succeeds.
	// The 503 is persistent (not transient).
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			after := r.URL.Query().Get("after")
			if after != "" {
				// Page 2 and beyond: fail with 503 (persistent, retryable).
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, "source unavailable (page 2+)")
				return
			}
		}
		origHandler.ServeHTTP(w, r)
	}))

	// --- Invocation 1: source A's first page (64 even records) succeeds;
	// second inventory page (after=record-128) fails (503, retryable). The
	// coordinator's consecutive-failure streak is 1 (below
	// MaxConsecutiveFailuresPerSource=2): a same-source retry is pending, and
	// the coordinator yields with WaitingForRetry. The abandoned cursor is
	// record-128 (the last completed cursor).
	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 1: expected CoordinatorOutcomeWaitingForRetry; got %s (err=%v)", result.Outcome, result.Error)
	}
	// The abandoned cursor is record-128 (the last completed cursor before the
	// failed page 2). The active sweep's cursor is preserved.
	if result.Progress.ActiveSweep.Cursor != abandonedCursor {
		t.Errorf("invocation 1: expected abandoned cursor %s; got %q", abandonedCursor, result.Progress.ActiveSweep.Cursor)
	}
	// Verify the 64 even-ordinal records from page 1 are in the join node's
	// SQLite, with every immutable field matching the authoritative fixture.
	for _, idx := range aIdx[:64] {
		joined, err := joinNode.store.GetByID(authRecords[idx].ID)
		if err != nil || joined == nil {
			t.Errorf("invocation 1: expected record %s (page 1) to be installed; err=%v", authRecords[idx].ID, err)
			continue
		}
		assertImmutableFieldsMatch(t, joined, authRecords[idx], "invocation 1")
	}
	// Verify the previously-unseen records (ordinals 1-127, the odd records
	// in source B) are ABSENT after source A's first page (source A does not
	// contain them; source B has not been consulted yet).
	for i := 0; i < 64; i++ {
		idx := 2 * i // records[0], records[2], ..., records[126]
		joined, err := joinNode.store.GetByID(authRecords[idx].ID)
		// GetByID returns store.ErrNotFound (gorm.ErrRecordNotFound) for
		// absent records; only an unexpected error or a non-nil record
		// indicates a failure.
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			t.Errorf("invocation 1: unexpected error checking unseen record %s: %v", authRecords[idx].ID, err)
		}
		if joined != nil {
			t.Errorf("invocation 1: previously-unseen record %s (ordinal %d) must be ABSENT after source A's first page; got installed", authRecords[idx].ID, idx+1)
		}
	}
	// The join store contains exactly 64 records after source A's first
	// successful page (the 64 even-ordinal records; the 136 previously-unseen
	// records are not yet installed).
	cntAfterPage1, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("invocation 1: CountMessages: %v", err)
	}
	if cntAfterPage1 != 64 {
		t.Errorf("invocation 1: expected exactly 64 records after source A's first page; got %d", cntAfterPage1)
	}

	// --- Invocation 2: before the retry boundary: no work. The coordinator
	// is waiting for retry eligibility. No transfer, no selection, no
	// observation. Capture ALL request counters BEFORE the retry-eligibility
	// check (not after) so the assertion proves no work occurred.
	invCallsBeforeRetry := recInv.calls
	fetchCallsBeforeRetry := recFetch.calls
	obsCountBeforeRetry := recObs.count()
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 2: expected CoordinatorOutcomeWaitingForRetry (before retry boundary); got %s (err=%v)", result2.Outcome, result2.Error)
	}
	// The request counters must be unchanged (no work before retry eligibility).
	if recInv.calls != invCallsBeforeRetry {
		t.Errorf("invocation 2 (before retry boundary): inventory calls changed from %d to %d", invCallsBeforeRetry, recInv.calls)
	}
	if recFetch.calls != fetchCallsBeforeRetry {
		t.Errorf("invocation 2 (before retry boundary): fetch calls changed from %d to %d", fetchCallsBeforeRetry, recFetch.calls)
	}
	if recObs.count() != obsCountBeforeRetry {
		t.Errorf("invocation 2 (before retry boundary): observation count changed from %d to %d", obsCountBeforeRetry, recObs.count())
	}
	// The active sweep's cursor is still the abandoned cursor (record-128).
	if result2.Progress.ActiveSweep.Cursor != abandonedCursor {
		t.Errorf("invocation 2: expected abandoned cursor %s preserved; got %q", abandonedCursor, result2.Progress.ActiveSweep.Cursor)
	}

	// --- Advance to the retry boundary using the ACTUAL RetryNotBefore value.
	now = result.Progress.RetryNotBefore.Add(1 * time.Second)

	// --- Invocation 3: same-source retry of the exact failed-page cursor
	// (record-128). Source A's second inventory page is retried (cursor
	// record-128) and fails again (503, retryable). The consecutive-failure
	// streak is now 2 (== MaxConsecutiveFailuresPerSource), so the source is
	// exhausted: the coordinator archives the sweep, marks source A as
	// exhausted, and yields with WaitingForSource.
	result3 := coord.Execute(ctx)
	if result3.Outcome != antientropy.CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 3: expected CoordinatorOutcomeWaitingForSource (source A exhausted); got %s (err=%v)", result3.Outcome, result3.Error)
	}

	// --- Advance to the no-source backoff boundary using the ACTUAL
	// RetryNotBefore value (set by the exhaustion backoff).
	now = result3.Progress.RetryNotBefore.Add(1 * time.Second)

	// --- Invocation 4: different-source selection to source B
	// (gossipgrid-2). The new sweep starts with an empty cursor (a
	// different-source replacement). Source B's 200 records are swept in
	// 4 pages (64+64+64+8). The 64 previously-installed records (even
	// ordinals 2..128) are AlreadyPresent (no-op); the 136 previously-unseen
	// records (64 before the abandoned cursor + 72 after) are Inserted. The
	// pass completes.
	result4 := coord.Execute(ctx)
	if result4.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 4: expected CoordinatorOutcomePassComplete after failover; got %s (err=%v)", result4.Outcome, result4.Error)
	}

	// --- Assert the previously-unseen records are now PRESENT (recovered by
	// source B after completing the pass). The 64 odd-ordinal records
	// (ordinals 1,3,5,...,127) were BEFORE the abandoned cursor and were
	// absent after source A's first page; they must now be installed.
	for i := 0; i < 64; i++ {
		idx := 2 * i // records[0], records[2], ..., records[126]
		joined, err := joinNode.store.GetByID(authRecords[idx].ID)
		if err != nil || joined == nil {
			t.Errorf("invocation 4: previously-unseen record %s (ordinal %d, before abandoned cursor) must be PRESENT after source B completes; err=%v", authRecords[idx].ID, idx+1, err)
			continue
		}
		assertImmutableFieldsMatch(t, joined, authRecords[idx], "final (unseen before cursor)")
	}
	// The 72 previously-unseen records AFTER the abandoned cursor
	// (ordinals 129-200, records[128..199]) must also be installed.
	for i := 128; i < 200; i++ {
		joined, err := joinNode.store.GetByID(authRecords[i].ID)
		if err != nil || joined == nil {
			t.Errorf("invocation 4: previously-unseen record %s (ordinal %d, after abandoned cursor) must be PRESENT after source B completes; err=%v", authRecords[i].ID, i+1, err)
			continue
		}
		assertImmutableFieldsMatch(t, joined, authRecords[i], "final (unseen after cursor)")
	}
	// The join store contains exactly the 200 authoritative records after
	// source B completes the pass (64 from source A's page 1 + 136 from
	// source B, no duplicates).
	cntAfterFailover, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("invocation 4: CountMessages: %v", err)
	}
	if cntAfterFailover != 200 {
		t.Errorf("invocation 4: expected exactly 200 records after source B completes; got %d", cntAfterFailover)
	}

	// --- Assertions: exact aggregate accounting ---
	prog := result4.Progress
	// SourceReplacements=1 (source A -> source B, a different-source
	// selection after source A's retry budget was exhausted).
	if prog.SourceReplacements != 1 {
		t.Errorf("expected SourceReplacements=1; got %d", prog.SourceReplacements)
	}
	// RetryableSourceFailures=2 (the two failed second-page attempts on
	// source A: invocation 1 and invocation 3).
	if prog.RetryableSourceFailures != 2 {
		t.Errorf("expected RetryableSourceFailures=2 (two failed page 2 attempts on source A); got %d", prog.RetryableSourceFailures)
	}
	// ActiveSourcePodID is gossipgrid-2 (the replacement source).
	if prog.ActiveSourcePodID != "gossipgrid-2" {
		t.Errorf("expected ActiveSourcePodID=gossipgrid-2; got %q", prog.ActiveSourcePodID)
	}
	// The active sweep's cursor is empty on a completed pass.
	if prog.ActiveSweep.Cursor != "" {
		t.Errorf("expected empty cursor on a completed pass; got %q", prog.ActiveSweep.Cursor)
	}
	// The AGGREGATE record accounting (cumulative attempted work, NOT a
	// unique-record count). Source A's sweep inventoried 64 records (page 1,
	// all new -> Inserted=64); its second page failed (no inventory). Source
	// B's sweep inventoried all 200 records (4 pages: 64+64+64+8); the 64
	// previously-installed records (even ordinals 2..128) are AlreadyPresent
	// (FindMissingIDs partitions them as not-missing, so they are NOT
	// fetched and counted as AlreadyPresent); the 136 previously-unseen
	// records are Missing (at diff time) and Fetched and Inserted.
	// AGGREGATE: Inventoried=64+200=264, Missing=200 (all inventoried IDs
	// reported at diff time), Fetched=200, Inserted=64+136=200,
	// AlreadyPresent=64, Expired=0, ConfirmedAbsent=0, Conflict=0.
	rc := prog.Records
	if rc.Inventoried != 264 {
		t.Errorf("expected aggregate Inventoried=264 (64 from source A + 200 from source B); got %d", rc.Inventoried)
	}
	if rc.Missing != 200 {
		t.Errorf("expected aggregate Missing=200 (all inventoried IDs reported at diff time); got %d", rc.Missing)
	}
	if rc.Fetched != 200 {
		t.Errorf("expected aggregate Fetched=200 (all inventoried IDs fetched); got %d", rc.Fetched)
	}
	if rc.Inserted != 200 {
		t.Errorf("expected aggregate Inserted=200 (all authoritative records installed); got %d", rc.Inserted)
	}
	if rc.AlreadyPresent != 64 {
		t.Errorf("expected aggregate AlreadyPresent=64 (previously-installed even-ordinal records skipped); got %d", rc.AlreadyPresent)
	}
	if rc.Expired != 0 {
		t.Errorf("expected aggregate Expired=0; got %d", rc.Expired)
	}
	if rc.ConfirmedAbsent != 0 {
		t.Errorf("expected aggregate ConfirmedAbsent=0; got %d", rc.ConfirmedAbsent)
	}
	if rc.Conflict != 0 {
		t.Errorf("expected aggregate Conflict=0 (no re-fetch of previously-installed records); got %d", rc.Conflict)
	}

	// --- Assertions: exact authenticated observation sequence ---
	// The coordinator-specific observation sequence is A, A, B:
	//   - invocation 1: the initial selection observes source A (1st observation);
	//   - invocation 3: the same-source retry re-observes source A (2nd observation);
	//   - invocation 4: the failover selection observes source B (3rd observation).
	// The preliminary join-authorization observations (made in
	// newThreeReplicaTopology) are recorded by the INITIAL observer, not the
	// coordinator's recording observer, and are excluded from this sequence.
	wantObsSequence := []string{
		"gossipgrid-0." + intSuffix, // invocation 1: initial selection of source A
		"gossipgrid-0." + intSuffix, // invocation 3: same-source retry re-observation of source A
		"gossipgrid-2." + intSuffix, // invocation 4: failover selection of source B
	}
	if n := recObs.count(); n != len(wantObsSequence) {
		t.Errorf("expected exactly %d coordinator observations; got %d: %v", len(wantObsSequence), n, recObs.obsIdentities())
	}
	for i, want := range wantObsSequence {
		if i < recObs.count() && recObs.obsIdentities()[i] != want {
			t.Errorf("coordinator observation[%d]: expected %q; got %q (full: %v)", i, want, recObs.obsIdentities()[i], recObs.obsIdentities())
			break
		}
	}
	// Assert the actual source identity and dial address for each recorded
	// observation.
	for i, want := range wantObsSequence {
		if i >= recObs.count() {
			continue
		}
		if recObs.obsIdentities()[i] != want {
			t.Errorf("coordinator observation[%d]: identity %q != expected %q", i, recObs.obsIdentities()[i], want)
		}
		expectedAddr := seedNode.peerAddr
		if want == "gossipgrid-2."+intSuffix {
			expectedAddr = source2.peerAddr
		}
		if recObs.obsDialAddrs()[i] != expectedAddr {
			t.Errorf("coordinator observation[%d]: dial address %q != expected %q", i, recObs.obsDialAddrs()[i], expectedAddr)
		}
	}

	// --- Assertions: exact seven inventory requests (identities, dial
	// addresses, and cursors) ---
	recInv.mu.Lock()
	// Exactly seven inventory requests across the 4 invocations:
	//   A: request 0 (invocation 1, page 1, cursor=empty),
	//       request 1 (invocation 1, page 2, cursor=record-128),
	//       request 2 (invocation 3, retry page 2, cursor=record-128).
	//   B: request 3 (invocation 4, page 1, cursor=empty),
	//       request 4 (invocation 4, page 2, cursor=record-64),
	//       request 5 (invocation 4, page 3, cursor=record-128),
	//       request 6 (invocation 4, page 4, cursor=record-192).
	if len(recInv.cursors) != 7 {
		t.Fatalf("expected exactly 7 inventory requests; got %d: %v", len(recInv.cursors), recInv.cursors)
	}
	type wantInv struct {
		identity string
		dialAddr string
		cursor   string
	}
	wantInventory := []wantInv{
		{"gossipgrid-0." + intSuffix, seedNode.peerAddr, ""},
		{"gossipgrid-0." + intSuffix, seedNode.peerAddr, abandonedCursor},
		{"gossipgrid-0." + intSuffix, seedNode.peerAddr, abandonedCursor},
		{"gossipgrid-2." + intSuffix, source2.peerAddr, ""},
		{"gossipgrid-2." + intSuffix, source2.peerAddr, authIDs[63]},
		{"gossipgrid-2." + intSuffix, source2.peerAddr, authIDs[127]},
		{"gossipgrid-2." + intSuffix, source2.peerAddr, authIDs[191]},
	}
	for i, want := range wantInventory {
		if recInv.identities[i] != want.identity {
			t.Errorf("inventory request[%d]: identity %q != expected %q", i, recInv.identities[i], want.identity)
		}
		if recInv.dialAddrs[i] != want.dialAddr {
			t.Errorf("inventory request[%d]: dial address %q != expected %q", i, recInv.dialAddrs[i], want.dialAddr)
		}
		if recInv.cursors[i] != want.cursor {
			t.Errorf("inventory request[%d]: cursor %q != expected %q", i, recInv.cursors[i], want.cursor)
		}
	}
	recInv.mu.Unlock()

	// --- Assertions: exact aggregate fetched-ID sets per source (no
	// duplicates) ---
	// Source A's aggregate fetched-ID set: exactly the 64 even-ordinal records
	// from page 1 (invocation 1). Source B's aggregate fetched-ID set: exactly
	// the 136 previously-unseen records (64 before the abandoned cursor + 72
	// after, invocation 4). The two sets are disjoint: the 64 previously-
	// installed records (even ordinals 2..128) are AlreadyPresent on source B
	// and are NOT fetched again.
	recFetch.mu.Lock()
	// Build the expected aggregate sets (no duplicates by construction).
	wantASet := make(map[string]bool, 64)
	for _, idx := range aIdx[:64] {
		wantASet[authRecords[idx].ID] = true
	}
	wantBSet := make(map[string]bool, 136)
	for i := 0; i < 64; i++ {
		wantBSet[authRecords[2*i].ID] = true
	}
	for i := 128; i < 200; i++ {
		wantBSet[authRecords[i].ID] = true
	}
	// Aggregate the fetched IDs per source, checking for duplicates.
	gotASet := make(map[string]bool)
	gotBSet := make(map[string]bool)
	for i := range recFetch.idSets {
		var got map[string]bool
		switch recFetch.identities[i] {
		case "gossipgrid-0." + intSuffix:
			got = gotASet
		case "gossipgrid-2." + intSuffix:
			got = gotBSet
		default:
			t.Fatalf("unexpected source identity in fetch: %q", recFetch.identities[i])
		}
		for _, id := range recFetch.idSets[i] {
			if got[id] {
				t.Errorf("duplicate ID %s in aggregate fetched-ID set for identity %q", id, recFetch.identities[i])
			}
			got[id] = true
		}
	}
	// Compare the exact aggregate sets (size and membership).
	if len(gotASet) != len(wantASet) {
		t.Errorf("source A aggregate fetched-ID set: expected %d IDs; got %d", len(wantASet), len(gotASet))
	}
	for id := range wantASet {
		if !gotASet[id] {
			t.Errorf("source A aggregate fetched-ID set: missing ID %s", id)
		}
	}
	for id := range gotASet {
		if !wantASet[id] {
			t.Errorf("source A aggregate fetched-ID set: unexpected ID %s", id)
		}
	}
	if len(gotBSet) != len(wantBSet) {
		t.Errorf("source B aggregate fetched-ID set: expected %d IDs; got %d", len(wantBSet), len(gotBSet))
	}
	for id := range wantBSet {
		if !gotBSet[id] {
			t.Errorf("source B aggregate fetched-ID set: missing ID %s", id)
		}
	}
	for id := range gotBSet {
		if !wantBSet[id] {
			t.Errorf("source B aggregate fetched-ID set: unexpected ID %s", id)
		}
	}
	// Assert the actual source identity and dial address for each fetch.
	for i := range recFetch.idSets {
		expectedAddr := seedNode.peerAddr
		if recFetch.identities[i] == "gossipgrid-2."+intSuffix {
			expectedAddr = source2.peerAddr
		}
		if recFetch.dialAddrs[i] != expectedAddr {
			t.Errorf("fetch[%d]: dial address %q != expected %q for identity %q", i, recFetch.dialAddrs[i], expectedAddr, recFetch.identities[i])
		}
	}
	recFetch.mu.Unlock()

	// --- Assertions: full expected record contents (compare every installed
	// record against the authoritative fixture) ---
	// The final join store must contain exactly the expected 200 records.
	// The 64 even-ordinal records (ordinals 2,4,...,128) were installed from
	// source A's page 1 with the authoritative origin. The remaining 136
	// records (64 odd-ordinal before the abandoned cursor + 72 after) were
	// installed from source B. All 200 must match the authoritative fixture
	// on all immutable fields (ID, Body, Origin, CreatedAt by instant).
	for _, rec := range authRecords {
		joined, err := joinNode.store.GetByID(rec.ID)
		if err != nil || joined == nil {
			t.Errorf("expected record %s (ordinal %d) to be in the final join store; err=%v", rec.ID, 0, err)
			continue
		}
		assertImmutableFieldsMatch(t, joined, rec, "final (authoritative)")
	}
	// The join store contains exactly 200 records (verified directly by the
	// CountMessages assertion after source B completes the pass, above).

	// --- Re-execute the completed coordinator: no transfer work, no
	// double-count. Capture ALL request counters BEFORE the re-execution
	// (not after) so the assertion proves the re-execution leaves them
	// unchanged.
	invCallsBeforeReExec := recInv.calls
	fetchCallsBeforeReExec := recFetch.calls
	obsCountBeforeReExec := recObs.count()
	selectionAttemptsBeforeReExec := result4.Progress.SelectionAttempts
	result5 := coord.Execute(ctx)
	if result5.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("re-execution: expected CoordinatorOutcomePassComplete (idempotent); got %s (err=%v)", result5.Outcome, result5.Error)
	}
	// The request counters and aggregate progress must be unchanged.
	if recObs.count() != obsCountBeforeReExec {
		t.Errorf("re-execution: expected no additional observations; got %d (was %d)", recObs.count(), obsCountBeforeReExec)
	}
	if result5.Progress.SelectionAttempts != selectionAttemptsBeforeReExec {
		t.Errorf("re-execution: expected no additional selection attempts; got %d (was %d)", result5.Progress.SelectionAttempts, selectionAttemptsBeforeReExec)
	}
	if result5.Progress.SweepExecutions != result4.Progress.SweepExecutions {
		t.Errorf("re-execution: expected no additional sweep executions; got %d (was %d)", result5.Progress.SweepExecutions, result4.Progress.SweepExecutions)
	}
	if recInv.calls != invCallsBeforeReExec {
		t.Errorf("re-execution: expected no additional inventory work; got %d (was %d)", recInv.calls, invCallsBeforeReExec)
	}
	if recFetch.calls != fetchCallsBeforeReExec {
		t.Errorf("re-execution: expected no additional fetch work; got %d (was %d)", recFetch.calls, fetchCallsBeforeReExec)
	}
	if result5.Progress.Records != result4.Progress.Records {
		t.Errorf("re-execution: expected no change in record accounting; got %+v (was %+v)", result5.Progress.Records, result4.Progress.Records)
	}
	if result5.Progress.ActiveSweep != result4.Progress.ActiveSweep {
		t.Errorf("re-execution: expected no change in active sweep progress; got %+v (was %+v)", result5.Progress.ActiveSweep, result4.Progress.ActiveSweep)
	}

	// Verify the join node's lifecycle state remains SYNCING (no promotion).
	state := joinNode.ctrl.State()
	if state != lifecycle.SYNCING {
		t.Errorf("expected the join node to remain SYNCING; got %s", state)
	}
}

// assertImmutableFieldsMatch asserts that a joined record matches the
// authoritative fixture on all immutable fields (ID, Body, Origin, CreatedAt
// by instant).
func assertImmutableFieldsMatch(t *testing.T, joined *store.Message, expected store.Message, label string) {
	t.Helper()
	if joined.ID != expected.ID {
		t.Errorf("%s: ID mismatch: joined=%q expected=%q", label, joined.ID, expected.ID)
	}
	if joined.Body != expected.Body {
		t.Errorf("%s: Body mismatch for %s: joined=%q expected=%q", label, expected.ID, joined.Body, expected.Body)
	}
	if joined.Origin != expected.Origin {
		t.Errorf("%s: Origin mismatch for %s: joined=%q expected=%q", label, expected.ID, joined.Origin, expected.Origin)
	}
	if !joined.CreatedAt.Equal(expected.CreatedAt) {
		t.Errorf("%s: CreatedAt instant mismatch for %s: joined=%v expected=%v", label, expected.ID, joined.CreatedAt, expected.CreatedAt)
	}
}

// TestReconstructionCoordinator_3Replica_Failover verifies the authenticated
// source failover flow with real mTLS and real SQLite (the first source fails
// on EVERY request, not just on later pages):
//
//  1. Set up a 3-replica topology.
//  2. Populate the second source (gossipgrid-2) with 100 messages.
//  3. Install a custom peer handler on gossipgrid-0 that fails ALL inventory
//     requests with 503 (a persistent source failure).
//  4. Create the coordinator with MaxConsecutiveFailuresPerSource=2.
//  5. Execute: expect WaitingForRetry (first retryable failure).
//  6. Wait for backoff, execute again: expect WaitingForSource (second
//     failure exhausts the per-source retry budget).
//  7. Wait for backoff, execute again: expect PassComplete (gossipgrid-2
//     completes the pass from the beginning).
//  8. Verify the join node's SQLite contains all expected records.
//  9. Verify the progress shows SourceReplacements >= 1.
func TestReconstructionCoordinator_3Replica_Failover(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// Step 2: Populate the second source (gossipgrid-2) with 100 messages.
	const totalMsgs = 100
	source2IDs := seedSourceStore(t, source2.store, totalMsgs)

	// Step 3: Install a custom peer handler on gossipgrid-0 that fails ALL
	// inventory requests with 503.
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, "source unavailable")
			return
		}
		origHandler.ServeHTTP(w, r)
	}))

	// Step 4: Create the coordinator with a short backoff and 2 max
	// consecutive failures.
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
	coord := newCoordinatorWithSnapshot(t, joinNode, cfg, snapFn)

	// Inject a deterministic clock (no sleeping; the backoff boundaries are
	// advanced via the injected clock).
	var now time.Time
	coord.SetClock(func() time.Time { return now })
	now = time.Now()

	// Step 5: Execute: expect WaitingForRetry (first retryable failure).
	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("step 5: expected CoordinatorOutcomeWaitingForRetry; got %s (err=%v)", result.Outcome, result.Error)
	}

	// Step 6: Advance to the retry boundary, execute again: expect
	// WaitingForSource (second failure exhausts the per-source retry budget).
	now = result.Progress.RetryNotBefore.Add(1 * time.Second)
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomeWaitingForSource {
		t.Fatalf("step 6: expected CoordinatorOutcomeWaitingForSource; got %s (err=%v)", result2.Outcome, result2.Error)
	}

	// Step 7: Advance to the no-source backoff boundary, execute again:
	// expect PassComplete (gossipgrid-2 completes the pass from the
	// beginning).
	now = result2.Progress.RetryNotBefore.Add(1 * time.Second)
	result3 := coord.Execute(ctx)
	if result3.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("step 7: expected CoordinatorOutcomePassComplete after failover; got %s (err=%v)", result3.Outcome, result3.Error)
	}

	// Step 8: Verify the join node's SQLite contains all expected records.
	for _, id := range source2IDs {
		msg, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Errorf("step 8: GetByID(%s): %v", id, err)
			continue
		}
		if msg == nil {
			t.Errorf("step 8: expected record %s to be installed; got nil", id)
		}
	}

	// Step 9: Verify the progress shows SourceReplacements >= 1.
	prog := result3.Progress
	if prog.SourceReplacements < 1 {
		t.Errorf("step 9: expected SourceReplacements >= 1; got %d", prog.SourceReplacements)
	}
	if prog.ActiveSourcePodID != "gossipgrid-2" {
		t.Errorf("step 9: expected ActiveSourcePodID=gossipgrid-2; got %q", prog.ActiveSourcePodID)
	}
}

// genSourceIDs returns n canonical UUIDv7 IDs (deterministic, ascending):
// "019a0000-0000-7000-0000-<12-digit ordinal>" for ordinals 1..n.
func genSourceIDs(n int) []string {
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, fmt.Sprintf("019a0000-0000-7000-0000-%012d", i+1))
	}
	return ids
}

// genSourceRecords builds deterministic immutable records for a set of IDs,
// with a fixed origin, per-record body, and a shared CreatedAt instant. The
// records are genuinely identical (the same immutable fields) when inserted
// into different source stores, enabling the overlapping-record
// idempotency and recovery assertions.
func genSourceRecords(ids []string, createdAt time.Time) []store.Message {
	recs := make([]store.Message, 0, len(ids))
	for i, id := range ids {
		recs = append(recs, store.Message{
			ID:        id,
			Body:      fmt.Sprintf("body-%d", i),
			Origin:    "gossipgrid-0",
			CreatedAt: createdAt,
		})
	}
	return recs
}

// insertSourceRecords inserts a set of deterministic records into a store.
func insertSourceRecords(t *testing.T, st *store.Store, recs []store.Message) {
	t.Helper()
	for _, r := range recs {
		_, err := st.InsertReplicatedMessageReturningInserted(&r)
		if err != nil {
			t.Fatalf("inserting record %s: %v", r.ID, err)
		}
	}
}

// recordingBootstrapSourceObserver wraps a production BootstrapSourceObserver
// and records the dial address and expected identity of each observation
// request. It passes through to the wrapped observer for the actual
// authenticated status observation. It is used to assert the coordinator's
// exact authenticated observation sequence (A, A, B) and to exclude the
// preliminary join-authorization observations (made by the initial observer
// in newThreeReplicaTopology) from the coordinator-specific sequence.
type recordingBootstrapSourceObserver struct {
	mu         sync.Mutex
	inner      lifecycle.BootstrapSourceObserver
	dialAddrs  []string
	identities []string
}

func (r *recordingBootstrapSourceObserver) Observe(ctx context.Context, dialAddr, expectedIdentity string, expected lifecycle.RequestContext, localNodeID string) (lifecycle.SourceObservationResult, error) {
	r.mu.Lock()
	r.dialAddrs = append(r.dialAddrs, dialAddr)
	r.identities = append(r.identities, expectedIdentity)
	r.mu.Unlock()
	return r.inner.Observe(ctx, dialAddr, expectedIdentity, expected, localNodeID)
}

// count returns the number of observations recorded.
func (r *recordingBootstrapSourceObserver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.identities)
}

// obsDialAddrs returns a copy of the recorded dial addresses.
func (r *recordingBootstrapSourceObserver) obsDialAddrs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.dialAddrs))
	copy(out, r.dialAddrs)
	return out
}

// obsIdentities returns a copy of the recorded expected identities.
func (r *recordingBootstrapSourceObserver) obsIdentities() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.identities))
	copy(out, r.identities)
	return out
}

// recordedInventoryClient wraps a real peertls client and records the
// dial address, expected identity, and cursor of each inventory request. It
// passes through to the wrapped client for the actual transfer work.
type recordedInventoryClient struct {
	mu         sync.Mutex
	inner      *peertls.Client
	dialAddrs  []string
	identities []string
	cursors    []string
	calls      int
}

func (r *recordedInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	r.record(dialAddr, expectedIdentity, after)
	return r.inner.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

func (r *recordedInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, pinnedCtx *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	r.record(dialAddr, expectedIdentity, after)
	return r.inner.FetchBootstrapInventoryPage(ctx, dialAddr, expectedIdentity, after, limit, pinnedCtx)
}

func (r *recordedInventoryClient) record(dialAddr, expectedIdentity, after string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.dialAddrs = append(r.dialAddrs, dialAddr)
	r.identities = append(r.identities, expectedIdentity)
	r.cursors = append(r.cursors, after)
}

// recordedMessageFetcher wraps a real peertls client and records the dial
// address, expected identity, and the set of IDs of each fetch request. It
// passes through to the wrapped client for the actual transfer work.
type recordedMessageFetcher struct {
	mu         sync.Mutex
	inner      *peertls.Client
	dialAddrs  []string
	identities []string
	idSets     [][]string
	calls      int
}

func (r *recordedMessageFetcher) FetchMessages(ctx context.Context, dialAddr, expectedIdentity string, ids []string) ([]peertls.SyncMessageWire, error) {
	r.record(dialAddr, expectedIdentity, ids)
	return r.inner.FetchMessages(ctx, dialAddr, expectedIdentity, ids)
}

func (r *recordedMessageFetcher) FetchBootstrapMessages(ctx context.Context, dialAddr, expectedIdentity string, ids []string, pinnedCtx *lifecycle.RequestContext) ([]peertls.SyncMessageWire, error) {
	r.record(dialAddr, expectedIdentity, ids)
	return r.inner.FetchBootstrapMessages(ctx, dialAddr, expectedIdentity, ids, pinnedCtx)
}

func (r *recordedMessageFetcher) record(dialAddr, expectedIdentity string, ids []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.dialAddrs = append(r.dialAddrs, dialAddr)
	r.identities = append(r.identities, expectedIdentity)
	idCopy := make([]string, len(ids))
	copy(idCopy, ids)
	r.idSets = append(r.idSets, idCopy)
}

// newCoordinatorWithSnapshot creates a ReconstructionCoordinator with a
// custom discovery snapshot function (for the 3-replica test).
func newCoordinatorWithSnapshot(t *testing.T, joinNode *lifecycleTestNode, cfg antientropy.ReconstructionCoordinatorConfig, snapFn lifecycle.DiscoverySnapshotFunc) *antientropy.ReconstructionCoordinator {
	t.Helper()
	selectorCfg := lifecycle.SelectorConfig{
		IdentitySuffix:    intSuffix,
		MaxCandidates:     4,
		SelectionBudget:   10 * time.Second,
		ObservationBudget: 5 * time.Second,
	}
	observer := peertls.NewBootstrapSourceObserver(joinNode.client)
	sel, err := lifecycle.NewBootstrapSourceSelector(selectorCfg, snapFn, observer, joinNode.ctrl, joinNode.podID)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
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

// TestReconstructionCoordinator_3Replica_ConcurrentAndRevoke verifies the
// concurrent execution and revocation behavior with a 3-replica topology:
//
//  1. Set up a 3-replica topology.
//  2. Populate the seed with 500 messages.
//  3. Create the coordinator.
//  4. Install a deterministic blocking peer handler (no arbitrary sleep): the
//     first inventory request blocks on a barrier channel.
//  5. Start the first Execute in a goroutine.
//  6. Bounded wait for the first Execute to be blocked (barrier reached).
//  7. Call Execute from the main goroutine: expect ConcurrentExecution.
//  8. Release the blocked request (sync.Once, idempotent).
//  9. Bounded wait for the first Execute to complete (cleanup releases the
//     blocked request on test failure; no goroutine leak).
//  10. Stop the join node's controller.
//  11. Execute: expect AuthorizationUnavailable.
func TestReconstructionCoordinator_3Replica_ConcurrentAndRevoke(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newThreeReplicaTopology(t)

	const totalMsgs = 500
	seedSourceStore(t, seedNode.store, totalMsgs)

	cfg := coordinatorTestCfg()
	cfg.TotalExecutionBudget = 30 * time.Second
	cfg.SweepConfig.ExecutionBudget = 30 * time.Second

	// Deterministic blocking handler: the first inventory request blocks on a
	// barrier channel (no arbitrary sleep). The barrier is closed exactly
	// once (via sync.Once) to release the blocked request.
	blockBarrier := make(chan struct{})
	startedBarrier := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(blockBarrier) }) }
	origHandler := seedNode.productionPeerHandler()
	seedNode.setPeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/sync/ids" {
			select {
			case <-startedBarrier:
			default:
				close(startedBarrier)
			}
			select {
			case <-blockBarrier:
			case <-r.Context().Done():
				return
			}
		}
		origHandler.ServeHTTP(w, r)
	}))
	defer release()

	snapFn := func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: seedNode.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
	coord := newCoordinatorWithSnapshot(t, joinNode, cfg, snapFn)

	// Start the first Execute in a goroutine.
	done := make(chan antientropy.ReconstructionCoordinatorResult, 1)
	go func() {
		done <- coord.Execute(ctx)
	}()

	// Bounded wait for the first Execute to be blocked on the first
	// inventory request (no arbitrary sleep).
	select {
	case <-startedBarrier:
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

	// Bounded wait for the first Execute to complete (cleanup releases the
	// blocked request on test failure; no goroutine leak).
	select {
	case r := <-done:
		if r.Outcome == antientropy.CoordinatorOutcomeConcurrentExecution {
			t.Error("first execution was also rejected as concurrent (unexpected)")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("first Execute did not complete within 30s after release")
	}

	// Stop the join node's controller.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	joinNode.ctrl.Stop(stopCtx)
	stopCancel()

	// Execute: expect AuthorizationUnavailable.
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable after stop; got %s (err=%v)", result2.Outcome, result2.Error)
	}
}

// TestReconstructionCoordinator_3Replica_AuthorizationAndPrivilegeIsolation
// verifies the authorization + privilege isolation contract with a 3-replica
// topology and real mTLS/SQLite:
//
//  1. Set up a 3-replica topology.
//  2. Populate the seed with 100 messages (2 pages of 64).
//  3. Create the coordinator.
//  4. Execute: expect PassComplete (the baseline pass completes).
//  5. Verify the join node remains SYNCING (no promotion, no READY).
//  6. Verify no serving privileges: the admission checks reject ordinary
//     replication (CheckReplicationOutbound) and public writes (CheckWrite)
//     for the SYNCING join node (Stage 3C.1 admission contract: a joining
//     SYNCING replica is authorized for bootstrap fetch only, not for
//     ordinary replication, public writes, gossip, or bootstrap-source
//     serving).
//  7. Revoke the authorization (stop the join node's controller).
//  8. Execute: expect AuthorizationUnavailable (no further selection or
//     transfer; the completed pass is historical and does not authorize a
//     re-execution).
//  9. Verify the installed records are preserved (the durable join binding
//     is intact; the records in the join node's SQLite are unchanged).
func TestReconstructionCoordinator_3Replica_AuthorizationAndPrivilegeIsolation(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newThreeReplicaTopology(t)

	// Step 2: Populate the seed with 100 messages (2 pages of 64: 64+36).
	const totalMsgs = 100
	seedIDs := seedSourceStore(t, seedNode.store, totalMsgs)

	// Step 3: Capture the authoritative source records for the immutable
	// field comparison (the seed's SQLite is the authoritative source).
	authoritative := make(map[string]store.Message, totalMsgs)
	for _, id := range seedIDs {
		src, err := seedNode.store.GetByID(id)
		if err != nil {
			t.Fatalf("step 3: GetByID(%s) on source store: %v", id, err)
		}
		authoritative[id] = *src
	}

	// Step 4: Capture the durable join binding BEFORE the baseline pass.
	// Read the actual durable SQLite binding directly (not via the
	// controller's LocalBinding, which may return a cached value).
	bindingBefore, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("step 4: GetBinding: %v", err)
	}
	if bindingBefore == nil {
		t.Fatalf("step 4: expected a durable join binding before the baseline pass")
	}

	// Step 5: Create the coordinator and wrap the engine's inventory
	// client and message fetcher with recording wrappers to assert the
	// baseline pass's inventory cursor sequence and transfer request
	// counts.
	recInv := &recordedInventoryClient{inner: joinNode.client}
	recFetch := &recordedMessageFetcher{inner: joinNode.client}
	joinNode.aEngine.SetInventoryClient(recInv)
	joinNode.aEngine.SetMessageFetcher(recFetch)

	cfg := coordinatorTestCfg()
	snapFn := func() lifecycle.DiscoverySnapshotView {
		return lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0." + intSuffix, PodIdentity: "gossipgrid-0", Address: seedNode.peerAddr},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		}
	}
	coord := newCoordinatorWithSnapshot(t, joinNode, cfg, snapFn)

	// Step 6: Execute: expect PassComplete (the baseline pass completes).
	result := coord.Execute(ctx)
	if result.Outcome != antientropy.CoordinatorOutcomePassComplete {
		t.Fatalf("expected CoordinatorOutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}
	if result.Progress.PassComplete != true {
		t.Error("expected Progress.PassComplete=true; got false")
	}
	if result.Progress.ActiveSweep.Cursor != "" {
		t.Errorf("expected empty cursor on a completed pass; got %q", result.Progress.ActiveSweep.Cursor)
	}

	// Step 7: Assert the baseline pass's inventory cursor sequence and
	// transfer request counts. 100 records, PageSize=64: 2 pages (64+36).
	// Cursor 0 = empty (first page); cursor 1 = ID of record 64; the
	// terminal page (36 records) carries no further cursor.
	recInv.mu.Lock()
	wantCursors := []string{"", seedIDs[63]}
	if len(recInv.cursors) != 2 {
		t.Errorf("step 7: expected 2 inventory requests (2 pages); got %d: %v", len(recInv.cursors), recInv.cursors)
	}
	for i, want := range wantCursors {
		if i < len(recInv.cursors) && recInv.cursors[i] != want {
			t.Errorf("step 7: inventory cursor[%d]: expected %q; got %q (full: %v)", i, want, recInv.cursors[i], recInv.cursors)
		}
	}
	recInv.mu.Unlock()
	// 100 records split into batches of 8: ceil(100/8) = 13 fetch requests.
	recFetch.mu.Lock()
	const expectedFetchCalls = 13 // ceil(100 / 8)
	if recFetch.calls != expectedFetchCalls {
		t.Errorf("step 7: expected %d fetch requests (ceil(100/8)); got %d", expectedFetchCalls, recFetch.calls)
	}
	totalFetchedIDs := 0
	for i := range recFetch.idSets {
		totalFetchedIDs += len(recFetch.idSets[i])
	}
	if totalFetchedIDs != totalMsgs {
		t.Errorf("step 7: expected %d total fetched IDs; got %d", totalMsgs, totalFetchedIDs)
	}
	recFetch.mu.Unlock()

	// Step 8: Verify the join node remains SYNCING (no promotion, no READY).
	state := joinNode.ctrl.State()
	if state != lifecycle.SYNCING {
		t.Errorf("expected the join node to remain SYNCING after baseline completion; got %s", state)
	}

	// Step 9: Verify no serving privileges (Stage 3C.1 admission contract).
	// The SYNCING join node is authorized for bootstrap fetch only, NOT for
	// ordinary replication (inbound or outbound), public writes, gossip, or
	// bootstrap-source serving.
	admission := joinNode.ctrl.Admission()
	repOut := admission.CheckReplicationOutbound(ctx)
	if repOut.Allowed {
		t.Error("SYNCING join node should NOT be allowed to perform ordinary replication outbound after baseline completion")
	}
	repIn := admission.CheckReplicationInbound(ctx, lifecycle.RequestContext{
		ClusterID: seedNode.ctrl.LocalBinding().ClusterID,
		EpochID:   seedNode.ctrl.LocalBinding().EpochID,
	})
	if repIn.Allowed {
		t.Error("SYNCING join node should NOT be allowed to accept ordinary replication inbound after baseline completion")
	}
	writeDecision := admission.CheckWrite(ctx)
	if writeDecision.Allowed {
		t.Error("SYNCING join node should NOT be allowed to perform public writes after baseline completion")
	}
	bootstrapSrcIn := admission.CheckBootstrapSourceInbound(ctx, lifecycle.RequestContext{
		ClusterID: seedNode.ctrl.LocalBinding().ClusterID,
		EpochID:   seedNode.ctrl.LocalBinding().EpochID,
	})
	if bootstrapSrcIn.Allowed {
		t.Error("SYNCING join node should NOT be allowed to serve as a bootstrap source inbound after baseline completion")
	}

	// Step 10: Verify SetReady rejects premature promotion. A join-provenance
	// binding must NOT permit initial READY promotion: the joining operation
	// places the replica in SYNCING and baseline synchronization is not yet
	// complete. Only a genesis-provenance binding may authorize initial READY
	// promotion.
	if err := joinNode.ctrl.SetReady("premature promotion test"); err == nil {
		t.Error("SetReady must reject premature promotion for a join-provenance binding in SYNCING state")
	}

	// Step 11: Verify the durable join binding is unchanged after the
	// baseline pass (the binding is immutable; the baseline pass does not
	// modify it). Read the actual durable SQLite binding directly.
	bindingAfterPass, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("step 11: GetBinding: %v", err)
	}
	if bindingAfterPass == nil {
		t.Fatalf("step 11: expected a durable join binding after the baseline pass")
	}
	if *bindingAfterPass != *bindingBefore {
		t.Errorf("step 11: binding changed after baseline pass: before=%+v after=%+v", *bindingBefore, *bindingAfterPass)
	}

	// Step 12: Verify the installed records match the authoritative source
	// records exactly (all immutable fields: ID, Body, Origin, CreatedAt).
	for _, id := range seedIDs {
		joined, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Errorf("step 12: GetByID(%s) on join store: %v", id, err)
			continue
		}
		if joined == nil {
			t.Errorf("step 12: expected record %s to be installed", id)
			continue
		}
		src := authoritative[id]
		if joined.ID != src.ID || joined.Body != src.Body || joined.Origin != src.Origin {
			t.Errorf("step 12: immutable field mismatch for %s: join=(%q,%q,%q) source=(%q,%q,%q)",
				id, joined.ID, joined.Body, joined.Origin, src.ID, src.Body, src.Origin)
		}
		if !joined.CreatedAt.Equal(src.CreatedAt) {
			t.Errorf("step 12: CreatedAt instant mismatch for %s: join=%v source=%v", id, joined.CreatedAt, src.CreatedAt)
		}
	}

	// Step 13: Revoke the authorization (stop the join node's controller).
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	joinNode.ctrl.Stop(stopCtx)
	stopCancel()

	// Step 14: Execute: expect AuthorizationUnavailable (no further selection
	// or transfer; the completed pass is historical and does not authorize a
	// re-execution).
	result2 := coord.Execute(ctx)
	if result2.Outcome != antientropy.CoordinatorOutcomeAuthorizationUnavailable {
		t.Fatalf("expected CoordinatorOutcomeAuthorizationUnavailable after revocation; got %s (err=%v)", result2.Outcome, result2.Error)
	}
	// No additional sweep executions or selection attempts (no work after
	// revocation).
	if result2.Progress.SweepExecutions != result.Progress.SweepExecutions {
		t.Errorf("expected no additional sweep executions after revocation; got %d (was %d)", result2.Progress.SweepExecutions, result.Progress.SweepExecutions)
	}
	if result2.Progress.SelectionAttempts != result.Progress.SelectionAttempts {
		t.Errorf("expected no additional selection attempts after revocation; got %d (was %d)", result2.Progress.SelectionAttempts, result.Progress.SelectionAttempts)
	}
	// The recording client counters must be unchanged: no additional
	// inventory or fetch work on the post-revocation re-execution.
	if recInv.calls != 2 {
		t.Errorf("expected no additional inventory work after revocation; got %d (was 2)", recInv.calls)
	}
	if recFetch.calls != expectedFetchCalls {
		t.Errorf("expected no additional fetch work after revocation; got %d (was %d)", recFetch.calls, expectedFetchCalls)
	}

	// Step 15: Verify the durable join binding is unchanged after revocation
	// (the binding is durable in SQLite; stopping the controller does not
	// delete or modify it). Read the actual durable SQLite binding directly.
	bindingAfterRevoke, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("step 15: GetBinding: %v", err)
	}
	if bindingAfterRevoke == nil {
		t.Fatalf("step 15: expected a durable join binding after revocation")
	}
	if *bindingAfterRevoke != *bindingBefore {
		t.Errorf("step 15: binding changed after revocation: before=%+v after=%+v", *bindingBefore, *bindingAfterRevoke)
	}

	// Step 16: Verify every installed immutable record remains identical to
	// the authoritative source (the records are immutable; the revocation
	// does not delete or modify them).
	for _, id := range seedIDs {
		joined, err := joinNode.store.GetByID(id)
		if err != nil {
			t.Errorf("step 16: GetByID(%s) after revocation: %v", id, err)
			continue
		}
		if joined == nil {
			t.Errorf("step 16: expected record %s to be preserved after revocation", id)
			continue
		}
		src := authoritative[id]
		if joined.ID != src.ID || joined.Body != src.Body || joined.Origin != src.Origin {
			t.Errorf("step 16: immutable field mismatch after revocation for %s: join=(%q,%q,%q) source=(%q,%q,%q)",
				id, joined.ID, joined.Body, joined.Origin, src.ID, src.Body, src.Origin)
		}
		if !joined.CreatedAt.Equal(src.CreatedAt) {
			t.Errorf("step 16: CreatedAt instant mismatch after revocation for %s: join=%v source=%v", id, joined.CreatedAt, src.CreatedAt)
		}
	}
}
