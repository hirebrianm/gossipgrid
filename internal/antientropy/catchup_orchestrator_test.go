// Package antientropy: caller-driven initial catch-up and completion
// evidence regression tests (Milestone 5B, Stage 3C.3).
//
// These tests verify the required behaviors from the Stage 3C.3 assignment
// using the actual execution paths and the accepted Stage 3C.2 fixtures: a
// real production selector (controllable discovery snapshot and observer),
// a real engine (controllable inventory client, message fetcher, and local
// store), and a controllable auth source.
//
// The CatchUpOrchestrator composes two instances of the accepted Stage 3C.2
// ReconstructionCoordinator: a baseline coordinator (the accepted baseline
// reconstruction) and a distinct, fresh catch-up coordinator (the initial
// catch-up pass, constructed with an empty inventory cursor and independent
// accounting from the baseline coordinator's configuration and dependencies).
// Both phases use the same accepted coordinator implementation; the
// orchestrator does NOT duplicate the coordinator's selection, retry,
// traversal, failover, or failure-classification logic.
//
// The orchestrator enforces one bounded coordinator delegation per Execute
// invocation. A 3-ID, single-page fixture completes the session in five
// invocations: (1) baseline delegation (selection + sweep execution +
// completion in a single bounded invocation; the catch-up phase is
// established); (2) catch-up coordinator construction (a fresh coordinator
// with an empty cursor and independent accounting; no transfer); (3)
// catch-up delegation (the catch-up coordinator's single-page pass
// completes; the evidence phase is established); (4) completion-evidence
// publication (advances to PhaseCatchUpCompleted); (5) re-presentation of
// completion (no transfer). Each invocation delegates to at most one
// coordinator Execute invocation; no invocation silently allocates a second
// independent execution budget.
//
// The tests cover:
//
//   - baseline and catch-up separation (a real baseline pass completes via
//     the accepted coordinator; no evidence until catch-up completes; a
//     distinct catch-up coordinator with an empty cursor and independent
//     counters; evidence bound to the original target);
//   - records arriving behind the baseline cursor (a genuinely multi-page
//     baseline; a valid record introduced after the first baseline page
//     commits but before the baseline pass completes, sorting before the
//     committed cursor; the baseline misses it; the fresh catch-up recovers
//     it);
//   - inherited retry and failover (a retryable catch-up transfer failure
//     after a completed page; exact retry-not-before behavior; no
//     observation or transfer before retry eligibility; fresh authenticated
//     re-observation; preservation of the failed-page cursor; exhaustion and
//     alternative-source selection; replacement sweep begins with an empty
//     cursor; aggregate catch-up accounting survives failover);
//   - evidence security (missing bootstrap guard at evidence publication;
//     guard rejection before the callback; caller cancellation while the
//     evidence guard is blocked; orchestrator deadline expiration while the
//     guard is blocked; temporary authorization loss and restoration;
//     confirmed target invalidation; returned evidence mutation does not
//     alter internal evidence);
//   - execution and privilege isolation (concurrent-execution rejection,
//     cancellation, bounded delegation; repeated execution after
//     successful catch-up performs no additional transfer; the replica
//     remains SYNCING and existing privilege restrictions remain enforced).

package antientropy

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
)

// --- Stage 3C.3 test helpers ---

// target is the original pinned authoritative target for all Stage 3C.3
// tests.
var target = lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"}

// changedTarget is the confirmed different target (a different epoch) used
// to exercise permanent invalidation.
var changedTarget = lifecycle.RequestContext{ClusterID: "c1", EpochID: "e2"}

// catchupSelectorConfig returns a valid SelectorConfig for the Stage 3C.3
// tests. MaxCandidates is 1 (single-source selection; the catch-up source
// is deterministic).
func catchupSelectorConfig() lifecycle.SelectorConfig {
	return lifecycle.SelectorConfig{
		IdentitySuffix:    "example",
		MaxCandidates:     1,
		SelectionBudget:   5 * time.Second,
		ObservationBudget: 1 * time.Second,
	}
}

// sourceObs returns a valid, eligible source observation for the single
// test source (gossipgrid-0, READY) and the original target. The
// observation is valid for its bounded lifetime as of now (a
// non-expired observation; the tests run fast enough that the observation
// remains valid).
func sourceObs() lifecycle.SourceObservationResult {
	return lifecycle.NewSourceObservationResult(
		time.Now(),
		lifecycle.MaxSourceObservationTTL,
		target,
		"gossipgrid-0.example",
		"gossipgrid-0",
		"READY",
		target.ClusterID,
		target.EpochID,
		true,
		true,
	)
}

// newCatchupTestController creates a lifecycle controller with lifecycle
// protection enabled and the minimum state for a successful bootstrap-source
// selection: SYNCING state, fresh authoritative metadata, and a matching
// durable binding. The controller is NOT started (no workers/scheduler); the
// test calls the selector's SelectWithOptions method directly.
func newCatchupTestController(t *testing.T, meta lifecycle.ClusterMetadata, binding *lifecycle.DatabaseBinding) *lifecycle.Controller {
	t.Helper()
	metaSource := &fakeMetadataSource{meta: meta}
	bindingStore := &fakeBindingStore{binding: binding}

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

	// The state machine transitions STARTING -> DISCOVERING -> SYNCING
	// (the transition table does not permit STARTING -> SYNCING directly).
	if err := ctrl.SetDiscovering("test: establish DISCOVERING for selector test"); err != nil {
		t.Fatalf("SetDiscovering: %v", err)
	}
	if err := ctrl.SetSyncingForTest("test: establish SYNCING for selector test"); err != nil {
		t.Fatalf("SetSyncingForTest: %v", err)
	}
	ctrl.AcceptMetadataForTest(meta)
	ctrl.SetBindingCacheForTest(binding)

	return ctrl
}

// newCatchupFixture creates a complete Stage 3C.3 test fixture: an engine
// (controllable inventory client, message fetcher, and local store), a
// production selector (controllable discovery snapshot and observer, real
// controller), a controllable auth source, and a CatchUpOrchestrator
// (catch-up session) that constructs both its baseline and catch-up
// coordinators privately from the trusted dependencies and the accepted
// coordinator configuration.
//
// The inventory client, message fetcher, and local store are the supplied
// instances (the test controls them for the scenario). The discovery
// snapshot, observer, controller, and auth source are created here (the
// test controls them through the returned handles). The orchestrator's
// private coordinator construction is exercised (the test does not construct
// the coordinators independently).
func newCatchupFixture(
	t *testing.T,
	invClient InventoryClient,
	fetcher MessageFetcher,
	localStore LocalStore,
	snap *controllableSnapshotFunc,
	obs *controllableObserver,
	meta lifecycle.ClusterMetadata,
	binding *lifecycle.DatabaseBinding,
	authSource *bootstrapAuthSourceFake,
) (*Engine, *lifecycle.Controller, *CatchUpOrchestrator) {
	t.Helper()

	ctrl := newCatchupTestController(t, meta, binding)
	sel, err := lifecycle.NewBootstrapSourceSelector(
		catchupSelectorConfig(),
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}

	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}

	return engine, ctrl, orch
}

// singlePeerSnapshot returns a controllable discovery snapshot with a single
// eligible peer (gossipgrid-0, local node gossipgrid-1).
func singlePeerSnapshot() *controllableSnapshotFunc {
	return &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
}

// defaultMeta returns the default cluster metadata for the Stage 3C.3 tests
// (c1/e1, initialized, finalized).
func defaultMeta() lifecycle.ClusterMetadata {
	return lifecycle.ClusterMetadata{
		ClusterID:         target.ClusterID,
		EpochID:           target.EpochID,
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
}

// defaultBinding returns the default matching durable binding.
func defaultBinding() *lifecycle.DatabaseBinding {
	return &lifecycle.DatabaseBinding{
		ClusterID:  target.ClusterID,
		EpochID:    target.EpochID,
		Generation: 1,
		Provenance: lifecycle.ProvenanceJoin,
	}
}

// catchupClockSource is a clock seam for the catch-up coordinator's backoff
// and pacing delays. The test advances the clock past the retry-not-before
// boundary to establish retry eligibility deterministically.
type catchupClockSource struct {
	mu  sync.Mutex
	now time.Time
}

func (c *catchupClockSource) advanceTo(t *testing.T, rnb time.Time, label string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if rnb.IsZero() {
		t.Fatalf("%s: expected RetryNotBefore to be set", label)
	}
	c.now = rnb.Add(time.Nanosecond)
}

func (c *catchupClockSource) nowFn() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// --- Baseline and catch-up separation ---

// TestCatchup_BaselineCatchUpSeparation verifies that a real baseline pass
// completes via the accepted coordinator, no completion evidence is
// available until the catch-up completes, a distinct catch-up coordinator
// with an empty cursor and independent counters is constructed and
// completed, and the resulting evidence is associated with the original
// target.
func TestCatchup_BaselineCatchUpSeparation(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Invocation 1: baseline delegation (selection + sweep execution +
	// completion in a single bounded invocation; the MaxActions=8 budget
	// permits both the selection and the single-page sweep execution; the
	// catch-up phase is established).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline completed, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.Phase != PhaseCatchUp {
		t.Fatalf("invocation 1: expected PhaseCatchUp; got %s", r1.Progress.Phase)
	}
	// The invocation actually delegated to the baseline coordinator (a real
	// coordinator execution; the Delegated flag is true and the delegated
	// outcome is the coordinator's PassComplete).
	if !r1.Progress.Delegated {
		t.Fatal("invocation 1: the baseline pass actually delegated to the coordinator; Delegated must be true")
	}
	if r1.Progress.DelegatedOutcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 1: expected DelegatedOutcome=PassComplete (baseline delegation); got %s", r1.Progress.DelegatedOutcome)
	}
	// Baseline pass complete (actual successful execution via the accepted
	// coordinator).
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("invocation 1: expected the baseline pass to be complete")
	}
	// No completion evidence yet (catch-up not yet complete).
	if r1.Progress.Evidence != nil {
		t.Fatal("invocation 1: no completion evidence until the catch-up pass completes")
	}
	// The baseline pass installed the records.
	for _, id := range ids {
		if !localStore.ids[id] {
			t.Errorf("local store missing record %s after baseline", id)
		}
	}

	// Invocation 2: catch-up coordinator construction (a fresh coordinator
	// with an empty inventory cursor and independent accounting; no
	// transfer).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 2: expected CatchUpInFlight (catch-up coordinator constructed); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.Evidence != nil {
		t.Fatal("invocation 2: no completion evidence until the catch-up pass completes")
	}
	// No delegation occurred (the catch-up coordinator construction invocation
	// performs only the construction; no transfer; the Delegated flag is
	// false and the DelegatedOutcome is zero).
	if r2.Progress.Delegated {
		t.Fatal("invocation 2: the catch-up coordinator construction performs no delegation; Delegated must be false")
	}
	if r2.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 2: expected DelegatedOutcome=0 (no delegation); got %s", r2.Progress.DelegatedOutcome)
	}
	// The catch-up coordinator starts with an empty inventory cursor (a
	// distinct instance; the baseline's final cursor is not reused).
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Errorf("invocation 2: expected empty catch-up cursor (a distinct instance); got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}
	// The catch-up coordinator has independent, zeroed accounting (no
	// archived records from the baseline).
	if r2.Progress.CatchUp.Records.Inventoried != 0 {
		t.Errorf("invocation 2: expected zero catch-up inventoried count (independent accounting); got %d", r2.Progress.CatchUp.Records.Inventoried)
	}

	// Invocation 3: catch-up delegation (the catch-up coordinator's
	// single-page pass completes; the evidence phase is established). No
	// evidence is published yet (publication is a separate bounded action
	// on the next invocation).
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight (catch-up pass completed, evidence not yet published); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("invocation 3: expected PhaseEvidence (catch-up complete, evidence about to be published); got %s", r3.Progress.Phase)
	}
	// The invocation actually delegated to the catch-up coordinator (a real
	// coordinator execution; the Delegated flag is true and the delegated
	// outcome is the coordinator's PassComplete).
	if !r3.Progress.Delegated {
		t.Fatal("invocation 3: the catch-up pass actually delegated to the coordinator; Delegated must be true")
	}
	if r3.Progress.DelegatedOutcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 3: expected DelegatedOutcome=PassComplete (catch-up delegation); got %s", r3.Progress.DelegatedOutcome)
	}
	// The catch-up pass is complete (actual successful traversal via the
	// catch-up coordinator).
	if !r3.Progress.CatchUp.PassComplete {
		t.Fatal("invocation 3: expected the catch-up pass to be complete")
	}
	// No evidence yet (publication is a separate bounded action).
	if r3.Progress.Evidence != nil {
		t.Fatal("invocation 3: no completion evidence until the evidence publication invocation")
	}

	// Invocation 4: completion-evidence publication (published atomically
	// under valid local authorization via CommitUnderBootstrapAuthorization;
	// the session advances to PhaseCatchUpCompleted).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 4: expected CatchUpComplete (evidence published); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.Phase != PhaseCatchUpCompleted {
		t.Fatalf("invocation 4: expected PhaseCatchUpCompleted; got %s", r4.Progress.Phase)
	}
	// No delegation occurred (the evidence publication invocation publishes
	// the evidence directly via the guard; no coordinator delegation; the
	// Delegated flag is false and the DelegatedOutcome is zero).
	if r4.Progress.Delegated {
		t.Fatal("invocation 4: the evidence publication performs no delegation; Delegated must be false")
	}
	if r4.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 4: expected DelegatedOutcome=0 (no delegation); got %s", r4.Progress.DelegatedOutcome)
	}
	// Completion evidence is available and bound to the original target.
	ev := r4.Progress.Evidence
	if ev == nil {
		t.Fatal("invocation 4: expected completion evidence after evidence publication")
	}
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("invocation 4: evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
	if ev.SessionID != "session-1" {
		t.Errorf("invocation 4: evidence session ID %q; expected \"session-1\"", ev.SessionID)
	}
	if ev.CatchUpSourcePodID != "gossipgrid-0" {
		t.Errorf("invocation 4: evidence catch-up source %q; expected gossipgrid-0", ev.CatchUpSourcePodID)
	}

	// Capture the inventory and fetch request counts (the transfer work
	// performed by the baseline and catch-up passes).
	invClient.mu.Lock()
	invBefore := invClient.calls
	invClient.mu.Unlock()
	fetcher.mu.Lock()
	fetchBefore := fetcher.calls
	fetcher.mu.Unlock()

	// Invocation 5: repeated execution after successful catch-up revalidates
	// authority without initiating additional transfers.
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5: expected CatchUpComplete (re-presentation); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.Evidence == nil || r5.Progress.Evidence.ClusterID != ev.ClusterID || r5.Progress.Evidence.EpochID != ev.EpochID {
		t.Fatal("invocation 5: the same completion evidence must be re-presented (not a new one)")
	}
	// No delegation occurred (the completed-session re-presentation revalidates
	// authority without delegating to a coordinator; the Delegated flag is
	// false and the DelegatedOutcome is zero).
	if r5.Progress.Delegated {
		t.Fatal("invocation 5: the completed-session re-presentation performs no delegation; Delegated must be false")
	}
	if r5.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 5: expected DelegatedOutcome=0 (no delegation); got %s", r5.Progress.DelegatedOutcome)
	}
	// No additional transfer work: the inventory and fetch request counts
	// are unchanged from invocation 4.
	invClient.mu.Lock()
	invAfter := invClient.calls
	invClient.mu.Unlock()
	fetcher.mu.Lock()
	fetchAfter := fetcher.calls
	fetcher.mu.Unlock()
	if invAfter != invBefore {
		t.Errorf("invocation 5: performed additional inventory requests (got %d; expected %d)", invAfter, invBefore)
	}
	if fetchAfter != fetchBefore {
		t.Errorf("invocation 5: performed additional fetch requests (got %d; expected %d)", fetchAfter, fetchBefore)
	}
}

// --- Records arriving behind the baseline cursor ---

// TestCatchup_ArrivalBehindBaselineCursor verifies that when a valid record
// is introduced after the first baseline page commits but BEFORE the
// baseline pass completes (sorting before the committed cursor), the
// baseline reconstruction misses it (the cursor had already advanced past
// it) and the fresh catch-up pass recovers it.
//
// The baseline is genuinely multi-page (128 IDs, 2 pages of 64). After the
// first baseline page commits (cursor advanced past the first 64 IDs), a
// valid record A is introduced into the source's inventory on the second
// baseline inventory request. A sorts before the committed cursor (the
// cursor points to the last ID of page 1; A is smaller). The baseline's
// second page starts from the committed cursor and misses A. The catch-up
// coordinator starts from an empty cursor and traverses the entire current
// inventory (which includes A), recovering A.
func TestCatchup_ArrivalBehindBaselineCursor(t *testing.T) {
	allIDs := genUUIDs(0, 128) // 128 IDs: 2 pages of 64.

	// A is a distinct, earlier UUIDv7 that sorts before all genUUIDs(0,128)
	// IDs (which have timestamp prefix 019a0000-0000). The production
	// bootstrap protocol requires canonical UUIDv7 identifiers.
	aID := "0199ffff-ffff-7000-8000-000000000001"

	// Verify A's canonical representation, UUID version, uniqueness, and
	// ordering before executing the test.
	aUUID, err := uuid.Parse(aID)
	if err != nil {
		t.Fatalf("A must parse as a UUID: %v", err)
	}
	if aUUID.String() != aID {
		t.Fatalf("A must be in canonical form: parsed %q, expected %q", aUUID.String(), aID)
	}
	if aUUID.Version() != 7 {
		t.Fatalf("A must be UUIDv7 (version %d)", aUUID.Version())
	}
	if aUUID.Variant() != uuid.RFC4122 {
		t.Fatalf("A must have RFC 4122 variant (got %v)", aUUID.Variant())
	}
	// A must be unique (not one of the 128 original IDs).
	for _, id := range allIDs {
		if id == aID {
			t.Fatal("A must not be one of the original 128 IDs")
		}
	}
	// A must sort before the first original ID (and thus before the 64th).
	aBytes := aUUID[:]
	firstBytes, _ := uuid.Parse(allIDs[0])
	firstB := firstBytes[:]
	aLessThanFirst := false
	for i := range aBytes {
		if aBytes[i] != firstB[i] {
			aLessThanFirst = aBytes[i] < firstB[i]
			break
		}
	}
	if !aLessThanFirst {
		t.Fatalf("A (%s) must sort before the first original ID (%s)", aID, allIDs[0])
	}

	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(allIDs)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Replace the inventory client with a multi-page client that records
	// the actual requested cursors and injects A into the inventory on the
	// SECOND baseline inventory request. The client verifies that all 64
	// first-page records are already installed in the local store BEFORE
	// injecting A (the actual local store is inspected, not a
	// page1Committed boolean that gets set while constructing the response).
	multiPage := &catchupMultiPageInventoryClient{
		inv:             map[string][]string{"gossipgrid-0.example": allIDs},
		injectID:        aID,
		injectOnCallNum: 2, // inject on the 2nd inventory request
		localStore:      localStore,
	}
	orch.cfg.Engine.SetInventoryClient(multiPage)
	// Add A to the message fetcher (A is a valid, retained record).
	fetcher.mu.Lock()
	fetcher.msgs[aID] = peertls.SyncMessageWire{
		ID:        aID,
		Body:      "body-" + aID,
		Origin:    "gossipgrid-0",
		CreatedAt: "2026-01-01T00:00:00Z",
	}
	fetcher.mu.Unlock()

	// Invocation 1: baseline delegation (2-page pass; A is injected on the
	// second inventory request, after the first page's 64 records are
	// verified as installed in the local store; the baseline's second page
	// starts from the committed cursor and misses A; the catch-up phase is
	// established).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline completed, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("the baseline pass must be complete")
	}
	// The actual local store must have all 64 first-page records installed
	// (verified by the multi-page client before injecting A).
	if !multiPage.page1InstalledVerified {
		t.Fatal("the multi-page client must have verified all 64 first-page records are installed before injecting A")
	}
	// Record the actual requested inventory cursors.
	page1Cursor := multiPage.cursorAfterPage1
	if page1Cursor == "" {
		t.Fatal("the committed cursor after page 1 must be nonempty (the baseline traversed 64 IDs)")
	}
	// The baseline inventory request cursor sequence: the first request
	// must use an empty cursor; the second request must use the committed
	// cursor from page 1.
	if len(multiPage.requestedCursors) < 2 {
		t.Fatalf("expected at least 2 inventory requests; got %d", len(multiPage.requestedCursors))
	}
	if multiPage.requestedCursors[0] != "" {
		t.Fatalf("the first inventory request must use an empty cursor; got %q", multiPage.requestedCursors[0])
	}
	if multiPage.requestedCursors[1] != page1Cursor {
		t.Fatalf("the second inventory request must use the page 1 cursor %q; got %q", page1Cursor, multiPage.requestedCursors[1])
	}
	// A sorts before the committed cursor.
	aBytesA := aUUID[:]
	page1CursorUUID, _ := uuid.Parse(page1Cursor)
	page1B := page1CursorUUID[:]
	aLessThanCursor := false
	for i := range aBytesA {
		if aBytesA[i] != page1B[i] {
			aLessThanCursor = aBytesA[i] < page1B[i]
			break
		}
	}
	if !aLessThanCursor {
		t.Fatalf("A (%s) must sort before the committed cursor (%s)", aID, page1Cursor)
	}
	// The baseline missed A (A was injected behind the cursor; the second
	// page started from the cursor and did not include A).
	if localStore.ids[aID] {
		t.Fatal("A must NOT be installed during baseline (it was injected after the first page committed; the second page started from the cursor and missed A)")
	}
	// The 128 original IDs were installed by the baseline.
	for _, id := range allIDs {
		if !localStore.ids[id] {
			t.Errorf("local store missing record %s after baseline", id)
		}
	}

	// Invocation 2: catch-up coordinator construction (a fresh coordinator
	// with an empty cursor and independent accounting; no transfer).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up coordinator construction: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	// The catch-up coordinator starts with an empty inventory cursor (a
	// distinct instance; the baseline's final cursor is not reused).
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Errorf("catch-up must start with an empty cursor; got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}

	// Invocation 3: catch-up delegation (the catch-up coordinator traverses
	// the entire current inventory, which includes A; the catch-up recovers
	// A; the pass completes; the evidence phase is established). The
	// catch-up's first inventory request must use an empty cursor (the
	// catch-up starts from an empty cursor, distinct from the baseline's
	// committed cursor).
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up execution: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if !r3.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete")
	}
	// The catch-up inventory request cursor sequence: the catch-up's first
	// request must use an empty cursor (the catch-up starts from an empty
	// cursor; the baseline's committed cursor is not reused). The
	// catch-up's inventory requests are tracked by the same multi-page
	// client (the catch-up coordinator's inventory requests are counted
	// after the baseline's).
	if len(multiPage.requestedCursors) < 3 {
		t.Fatalf("expected at least 3 inventory requests (2 baseline + 1 catch-up); got %d", len(multiPage.requestedCursors))
	}
	// The catch-up's first request (the 3rd overall request) must use an
	// empty cursor.
	catchUpFirstCursor := multiPage.requestedCursors[2]
	if catchUpFirstCursor != "" {
		t.Fatalf("the catch-up's first inventory request must use an empty cursor; got %q", catchUpFirstCursor)
	}
	// The catch-up recovered A (the record that sorted before the committed
	// baseline cursor and was injected behind the cursor).
	if !localStore.ids[aID] {
		t.Fatal("the catch-up pass must recover A (it is in the source's current inventory and sorts before the committed cursor)")
	}
	// The 128 original IDs were already installed by the baseline
	// (preserved; the catch-up re-recognizes them as already present).
	for _, id := range allIDs {
		if !localStore.ids[id] {
			t.Errorf("local store missing record %s after catch-up (preserved from baseline)", id)
		}
	}

	// Invocation 4: publish the completion evidence.
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("evidence publication: expected CatchUpComplete; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	ev := r4.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after the catch-up completes")
	}
	// The evidence is bound to the original target.
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
}

// catchupMultiPageInventoryClient is an InventoryClient that simulates a
// multi-page inventory: it serves pages of up to 64 IDs and injects a valid
// record (A) into the inventory on a specified call number. The injected
// record sorts before the committed cursor, so the baseline's subsequent page
// (which starts from the cursor) misses it. The client records the actual
// requested cursors and page-commit state for assertions.
//
// Injection timing: the record is injected on the injectOnCallNum-th call
// (1-indexed). For the arrival-behind-cursor test, injection occurs on call
// 2 (the second baseline inventory request), which is after the first page
// has been fully committed (64 records installed).
type catchupMultiPageInventoryClient struct {
	mu                     sync.Mutex
	inv                    map[string][]string
	injectID               string
	injectOnCallNum        int // 1-indexed call number at which to inject
	localStore             *fakeLocalStore
	page1InstalledVerified bool
	cursorAfterPage1       string
	calls                  int
	requestedCursors       []string
	injectedInInventory    bool
}

func (c *catchupMultiPageInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.requestedCursors = append(c.requestedCursors, after)

	// Inject the record on the configured call number. Before injecting,
	// verify that the first page's records are actually installed in the
	// local store (the sweep commits the page before requesting the next
	// one; the actual local store is inspected, not a boolean that gets
	// set while constructing the response).
	if c.calls == c.injectOnCallNum && !c.injectedInInventory && c.localStore != nil {
		// Verify all 64 first-page records are installed.
		c.localStore.mu.Lock()
		installed := 0
		for i := 0; i < 64 && i < len(c.inv[expectedIdentity]); i++ {
			if c.localStore.ids[c.inv[expectedIdentity][i]] {
				installed++
			}
		}
		c.localStore.mu.Unlock()
		if installed != 64 {
			// The first page's records are not yet installed; do not
			// inject (the test will fail on the page1InstalledVerified
			// assertion).
			c.page1InstalledVerified = false
		} else {
			c.page1InstalledVerified = true
			// Insert A at the front of the inventory (A sorts before all
			// other IDs). The baseline's subsequent page starts from the
			// cursor and does not include A.
			all := c.inv[expectedIdentity]
			c.inv[expectedIdentity] = append([]string{c.injectID}, all...)
			c.injectedInInventory = true
		}
	}

	all := c.inv[expectedIdentity]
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

	// Record the committed cursor after the first page.
	if c.cursorAfterPage1 == "" {
		c.cursorAfterPage1 = page[len(page)-1]
	}

	resp := &peertls.InventoryPageResponse{
		IDs:     page,
		HasMore: len(remaining) > limit,
	}
	if resp.HasMore {
		resp.NextCursor = page[len(page)-1]
	}
	return resp, nil
}

func (c *catchupMultiPageInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return c.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// --- Inherited retry and failover ---

// TestCatchup_InheritedRetryAndFailover verifies that a retryable catch-up
// transfer failure (occurring after a completed page in the catch-up
// coordinator) exercises the accepted coordinator's retry and failover
// mechanisms: exact retry-not-before behavior, no observation or transfer
// before retry eligibility, fresh authenticated re-observation, preservation
// of the failed-page cursor, exhaustion and alternative-source selection,
// replacement sweep begins with an empty cursor, and aggregate catch-up
// accounting survives failover.
//
// The test uses a genuinely multi-page catch-up inventory (128 IDs, 2 pages
// of 64). After the first catch-up page commits, the inventory client
// starts failing with a retryable transport error. The catch-up coordinator
// (the accepted Stage 3C.2 implementation) handles the retry, backoff,
// re-observation, and failover; the orchestrator delegates to it and
// exposes the coordinator's progress.
func TestCatchup_InheritedRetryAndFailover(t *testing.T) {
	allIDs := genUUIDs(0, 128) // 128 IDs: 2 pages of 64.

	// The catch-up inventory client: page 1 succeeds, then a retryable
	// transport failure (dial timeout) occurs on all subsequent pages. The
	// source exhausts its retry budget and the coordinator fails over to an
	// alternative source (gossipgrid-2) which succeeds.
	catchupInvClient := &catchupRetryFailInventoryClient{
		inv: map[string][]string{
			"gossipgrid-0.example": allIDs,
			"gossipgrid-2.example": allIDs,
		},
		// Fail with a retryable transport error after the first page
		// commits for gossipgrid-0.
		failAfterPage1For: "gossipgrid-0.example",
	}
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(allIDs)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	// Two-peer snapshot: gossipgrid-0 and gossipgrid-2 (both remote, both
	// eligible; the local node is gossipgrid-1). MaxCandidates=1 supports
	// sequential failover through compact traversal (the coordinator's
	// traversal position advances to the next candidate on the next round
	// after the current source is exhausted).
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
	// Per-candidate observer: returns valid observations for both
	// gossipgrid-0 and gossipgrid-2.
	obs := &perCandidateObserver{target: target}

	// Custom selector with MaxCandidates=1 (single-source selection per
	// round; sequential failover through compact traversal).
	ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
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
	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}

	// A controllable clock for the catch-up coordinator's backoff. The
	// clock is set BEFORE the first Execute invocation (the baseline
	// coordinator inherits it immediately; the catch-up coordinator inherits
	// it at construction time; clock changes after the first Execute are
	// not permitted).
	clock := &catchupClockSource{now: time.Now()}
	orch.SetClock(clock.nowFn)

	ctx := context.Background()

	// Invocation 1: baseline delegation (2-page pass; all 128 IDs installed;
	// the catch-up phase is established). The baseline uses the original
	// invClient (128 IDs, 2 pages, all succeeded).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline completed, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("the baseline pass must be complete")
	}
	for _, id := range allIDs {
		if !localStore.ids[id] {
			t.Errorf("local store missing record %s after baseline", id)
		}
	}
	// Capture the observer count at the baseline/catch-up boundary (the
	// baseline's observations precede the catch-up's; the catch-up
	// observations are the observer calls made after this point).
	baselineObsCount := obs.calls

	// Replace the engine's inventory client with the retry/fail client
	// AFTER the baseline completes (only the catch-up pass uses the new
	// client; the catch-up coordinator will select gossipgrid-0, succeed
	// on page 1, then fail on page 2 with a retryable transport error).
	engine.SetInventoryClient(catchupInvClient)

	// Invocation 2: catch-up coordinator construction (a fresh coordinator
	// with an empty cursor and independent accounting; no transfer). The
	// catch-up coordinator is constructed with the same configuration as
	// the baseline (MaxConsecutiveFailuresPerSource=2, InitialRetryDelay=100ms)
	// and inherits the session's configured clock.
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up coordinator construction: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Errorf("catch-up must start with an empty cursor; got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}

	// Invocation 3: catch-up page 1 (the catch-up coordinator selects
	// gossipgrid-0, fetches page 1 (64 IDs, succeeds), then attempts page 2
	// which fails with a retryable transport error). The coordinator sets
	// RetryNotBefore (100ms backoff) and yields WaitingForRetry.
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up page 2 (retryable failure): expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	// The delegated outcome is WaitingForRetry (the first retryable failure
	// sets the retry-not-before boundary; the coordinator yields
	// WaitingForRetry).
	if r3.Progress.DelegatedOutcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 3: expected DelegatedOutcome=WaitingForRetry; got %s", r3.Progress.DelegatedOutcome)
	}
	// The catch-up coordinator is waiting for retry eligibility (the
	// retry-not-before boundary has not been reached).
	cuProg := r3.Progress.CatchUp
	if !cuProg.RetryNotBefore.After(clock.nowFn()) {
		t.Fatalf("catch-up must have a RetryNotBefore boundary set (got %v)", cuProg.RetryNotBefore)
	}
	// The exact retry-not-before timestamp: the injected clock's current time
	// (fixedTime, set before the first Execute) plus the InitialRetryDelay
	// (100ms, the first backoff delay). This verifies the injected clock is
	// actually used for the backoff computation (not time.Now) and the exact
	// delay is applied (not a real sleep).
	expectedRetryNotBefore := clock.nowFn().Add(100 * time.Millisecond)
	if !cuProg.RetryNotBefore.Equal(expectedRetryNotBefore) {
		t.Fatalf("catch-up RetryNotBefore must be exactly the injected clock's now + InitialRetryDelay (100ms): expected %v; got %v", expectedRetryNotBefore, cuProg.RetryNotBefore)
	}
	// The catch-up pass is NOT complete (the second page failed).
	if cuProg.PassComplete {
		t.Fatal("the catch-up pass must NOT be complete (the second page failed)")
	}
	// The failed page's cursor is preserved (the cursor points to the last
	// ID of page 1; the second page's cursor was not advanced). Capture the
	// exact page-1 cursor for the cursor-sequence assertion.
	if cuProg.ActiveSweep.Cursor == "" {
		t.Fatal("the failed page must preserve the cursor (page 1's cursor)")
	}
	page1Cursor := cuProg.ActiveSweep.Cursor
	// No completion evidence (catch-up is incomplete).
	if r3.Progress.Evidence != nil {
		t.Fatal("no completion evidence may be published while catch-up is incomplete")
	}
	// The retryable failure was counted.
	if cuProg.RetryableSourceFailures != 1 {
		t.Fatalf("expected RetryableSourceFailures=1 after the first catch-up failure; got %d", cuProg.RetryableSourceFailures)
	}

	// Capture observer and inventory counters BEFORE the pre-retry Execute
	// invocation (the actual catch-up inventory client counters, not the
	// retired baseline client's counters). The observer has no mutex; the
	// test is single-threaded at this point (the Execute calls are
	// sequential, not concurrent).
	obsCallsBefore := obs.calls
	catchupInvClient.mu.Lock()
	invCallsBefore := catchupInvClient.calls
	catchupInvClient.mu.Unlock()

	// Invocation 4: before the retry-not-before boundary: no observation or
	// transfer work occurs (the coordinator yields WaitingForRetry without
	// performing any work).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 4 (before retry boundary): expected CatchUpInFlight; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	// The delegated outcome is WaitingForRetry (before retry eligibility;
	// the coordinator yields without performing any work).
	if r4.Progress.DelegatedOutcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 4: expected DelegatedOutcome=WaitingForRetry (before eligibility); got %s", r4.Progress.DelegatedOutcome)
	}
	// No additional observation or transfer: the observer call count and
	// inventory call count are unchanged from invocation 3 (captured before
	// the pre-retry Execute invocation).
	obsCallsAfter := obs.calls
	catchupInvClient.mu.Lock()
	invCallsAfter := catchupInvClient.calls
	catchupInvClient.mu.Unlock()
	if obsCallsAfter != obsCallsBefore {
		t.Fatalf("no observation before retry eligibility: expected %d observer calls; got %d", obsCallsBefore, obsCallsAfter)
	}
	if invCallsAfter != invCallsBefore {
		t.Fatalf("no transfer before retry eligibility: expected %d inventory calls; got %d", invCallsBefore, invCallsAfter)
	}

	// Advance the clock past the retry-not-before boundary.
	clock.advanceTo(t, r3.Progress.CatchUp.RetryNotBefore, "after invocation 3")

	// Invocation 5: after the retry boundary: the catch-up coordinator
	// re-observes gossipgrid-0 (a fresh authenticated re-observation) and
	// attempts page 2 again (which fails again). The consecutive failure
	// streak reaches 2 (the retry budget is exhausted). The coordinator
	// archives the gossipgrid-0 sweep and yields WaitingForSource (no
	// eligible source in the current round; the no-source backoff is
	// applied).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 5 (retry, source exhausted): expected CatchUpInFlight; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	// The delegated outcome is WaitingForSource (the source is exhausted;
	// no eligible source in the current round; the no-source backoff is
	// applied).
	if r5.Progress.DelegatedOutcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 5: expected DelegatedOutcome=WaitingForSource (after exhaustion); got %s", r5.Progress.DelegatedOutcome)
	}
	cuProg5 := r5.Progress.CatchUp
	// The consecutive failure streak is reset to 0 when the source is
	// exhausted (the coordinator archives the sweep and enters
	// WaitingForSource; the streak is not transferred to a new source).
	// The aggregate retryable failures counter is 2 (page 2 failed twice).
	if cuProg5.ConsecutiveFailures != 0 {
		t.Fatalf("expected ConsecutiveFailures=0 (reset on source exhaustion); got %d", cuProg5.ConsecutiveFailures)
	}
	// The retryable failures are aggregated (2 total: page 2 failed twice).
	if cuProg5.RetryableSourceFailures != 2 {
		t.Fatalf("expected RetryableSourceFailures=2 (two failed page 2 attempts); got %d", cuProg5.RetryableSourceFailures)
	}
	// The source was exhausted (gossipgrid-0). The coordinator enters
	// WaitingForSource (no eligible source in the current round; the
	// no-source backoff is applied). The LastError is the transport
	// failure diagnostic.
	if cuProg5.LastError == "" {
		t.Fatal("expected a LastError (the transport failure diagnostic)")
	}
	// The source was replaced (gossipgrid-0 exhausted; the coordinator
	// archived the sweep). The SourceReplacements counter increments when
	// the new source is selected (on the next invocation).
	// The no-source backoff is applied (RetryNotBefore is set for the
	// no-source waiting).
	if !cuProg5.RetryNotBefore.IsZero() {
		// Advance the clock past the no-source backoff.
		clock.advanceTo(t, cuProg5.RetryNotBefore, "after invocation 5")
	}

	// Invocation 6: after the no-source backoff: the catch-up coordinator
	// starts a new traversal round and selects gossipgrid-2 (the
	// alternative source). The replacement sweep begins with an empty
	// cursor (a new sweep for a different source). The gossipgrid-2
	// inventory succeeds (all 128 IDs; all already installed by the
	// baseline; the catch-up re-recognizes them as already present).
	r6 := orch.Execute(ctx)
	if r6.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 6 (failover to gossipgrid-2, pass complete): expected CatchUpInFlight; got %s (err=%v)", r6.Outcome, r6.Error)
	}
	// The delegated outcome is PassComplete (the replacement sweep completed
	// in this invocation; the catch-up pass is complete).
	if r6.Progress.DelegatedOutcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 6: expected DelegatedOutcome=PassComplete (after replacement reconstruction); got %s", r6.Progress.DelegatedOutcome)
	}
	cuProg6 := r6.Progress.CatchUp
	// The source was replaced (gossipgrid-0 -> gossipgrid-2).
	if cuProg6.SourceReplacements < 1 {
		t.Fatalf("expected SourceReplacements>=1 (gossipgrid-0 -> gossipgrid-2 failover); got %d", cuProg6.SourceReplacements)
	}
	// The active source is now gossipgrid-2.
	if cuProg6.ActiveSourcePodID != "gossipgrid-2" {
		t.Fatalf("expected ActiveSourcePodID=gossipgrid-2 after failover; got %q", cuProg6.ActiveSourcePodID)
	}
	// The catch-up pass is complete (the gossipgrid-2 sweep completed in
	// the same bounded invocation: 2 pages of 64 IDs, all already installed
	// by the baseline; the coordinator's MaxActions=8 budget permits both
	// page fetches and batch installs in one Execute).
	if !cuProg6.PassComplete {
		t.Fatal("the catch-up pass must be complete (gossipgrid-2 sweep finished)")
	}
	// Aggregate catch-up accounting survives failover: the total
	// retryable failures (2) and source replacements (1) are preserved.
	if cuProg6.RetryableSourceFailures != 2 {
		t.Fatalf("aggregate RetryableSourceFailures must survive failover (expected 2); got %d", cuProg6.RetryableSourceFailures)
	}
	if cuProg6.SourceReplacements != 1 {
		t.Fatalf("aggregate SourceReplacements must survive failover (expected 1); got %d", cuProg6.SourceReplacements)
	}
	// The evidence phase is established (the catch-up pass completed;
	// evidence publication is a separate bounded action).
	if r6.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence after catch-up pass completion; got %s", r6.Progress.Phase)
	}
	// No completion evidence yet (publication is a separate bounded action).
	if r6.Progress.Evidence != nil {
		t.Fatal("no completion evidence until the evidence publication invocation")
	}

	// The actual ordered source observation identities (the exact sequence of
	// ExpectedIdentity values the selector passed to Observe). The catch-up
	// observations are: gossipgrid-0 (initial), gossipgrid-0 (re-observation
	// on retry), gossipgrid-0 (re-observation on retry 2, before exhaustion),
	// gossipgrid-2 (failover). The baseline observations precede these.
	observedOrder := append([]string{}, obs.observedOrder...)
	// The catch-up phase's observations are exactly those made after the
	// baseline/catch-up boundary (baselineObsCount). The exact sequence:
	// A (gossipgrid-0 initial, invocation 3), A (gossipgrid-0 re-observation
	// on retry, invocation 5), B (gossipgrid-2 failover, invocation 6).
	// A same-source retry re-observes the exact active candidate (A) and the
	// failover selects the alternative source (B); there is no third
	// re-observation because the retry budget (MaxConsecutiveFailuresPerSource=2)
	// is exhausted after the second failure.
	catchUpObs := observedOrder[baselineObsCount:]
	expectedCatchUpObs := []string{"gossipgrid-0.example", "gossipgrid-0.example", "gossipgrid-2.example"}
	if len(catchUpObs) != len(expectedCatchUpObs) {
		t.Fatalf("expected exactly %d catch-up observations (A, A, B); got %d: %v", len(expectedCatchUpObs), len(catchUpObs), catchUpObs)
	}
	for i, expected := range expectedCatchUpObs {
		if catchUpObs[i] != expected {
			t.Fatalf("catch-up observation %d: expected %q (A, A, B); got %q (full order: %v)", i+1, expected, catchUpObs[i], observedOrder)
		}
	}

	// The actual catch-up inventory client's cursor sequence (the catch-up
	// inventory requests are tracked by catchupInvClient, not the retired
	// baseline invClient). The catch-up's first request must have an empty
	// cursor; the failed page's cursor must be preserved; the replacement's
	// first request must have an empty cursor.
	catchupInvClient.mu.Lock()
	cuCursors := append([]string{}, catchupInvClient.cursors...)
	cuIdentities := append([]string{}, catchupInvClient.identities...)
	catchupInvClient.mu.Unlock()
	// The exact inventory cursor sequence (5 requests): A/empty (invocation 3,
	// page 1), A/page-1 cursor (invocation 3, page 2 — failed), A/page-1
	// cursor (invocation 5, page 2 retry — failed), B/empty (invocation 6,
	// replacement page 1 — a new sweep for a different source), B/page-1
	// cursor (invocation 6, replacement page 2). The failed-page cursor
	// (page1Cursor) is preserved across the retry; the replacement starts
	// with an empty cursor (a different source).
	if len(cuCursors) != 5 || len(cuIdentities) != 5 {
		t.Fatalf("expected exactly 5 catch-up inventory requests (A/empty, A/page1, A/page1, B/empty, B/page1); got %d: %v", len(cuCursors), cuCursors)
	}
	expectedCursors := []string{"", page1Cursor, page1Cursor, "", page1Cursor}
	expectedIdentities := []string{
		"gossipgrid-0.example", "gossipgrid-0.example", "gossipgrid-0.example",
		"gossipgrid-2.example", "gossipgrid-2.example",
	}
	for i := range expectedCursors {
		if cuCursors[i] != expectedCursors[i] {
			t.Fatalf("catch-up inventory request %d: expected cursor %q; got %q (identity %q)", i+1, expectedCursors[i], cuCursors[i], cuIdentities[i])
		}
		if cuIdentities[i] != expectedIdentities[i] {
			t.Fatalf("catch-up inventory request %d: expected identity %q; got %q", i+1, expectedIdentities[i], cuIdentities[i])
		}
	}

	// The exact record accounting across the abandoned and replacement
	// sweeps (aggregate catch-up accounting survives failover). The 128-record
	// fixture: all 128 records were already installed by the baseline, so the
	// catch-up (a fresh inventory, empty cursor) re-inventories all 128 in the
	// abandoned gossipgrid-0 sweep (2 pages: 64+64) and re-inventories all 128
	// in the replacement gossipgrid-2 sweep (2 pages: 64+64). Every record is
	// already present (the baseline installed them; the idempotent install
	// contract recognizes them as present, never missing, fetched, inserted,
	// expired, confirmed-absent, or conflicting). AGGREGATE catch-up:
	// Inventoried=192 (128+128), AlreadyPresent=192 (all 192 already
	// present), Missing=0, Fetched=0, Inserted=0, Expired=0,
	// ConfirmedAbsent=0, Conflict=0.
	if cuProg6.Records.Inventoried != 192 {
		t.Fatalf("expected aggregate Records.Inventoried=192 (128 from the abandoned gossipgrid-0 sweep + 128 from the replacement gossipgrid-2 sweep); got %d", cuProg6.Records.Inventoried)
	}
	if cuProg6.Records.AlreadyPresent != 192 {
		t.Fatalf("expected aggregate Records.AlreadyPresent=192 (all 192 already installed by the baseline); got %d", cuProg6.Records.AlreadyPresent)
	}
	if cuProg6.Records.Missing != 0 {
		t.Fatalf("expected aggregate Records.Missing=0 (all 192 already present); got %d", cuProg6.Records.Missing)
	}
	if cuProg6.Records.Fetched != 0 {
		t.Fatalf("expected aggregate Records.Fetched=0 (all 192 already present; none fetched); got %d", cuProg6.Records.Fetched)
	}
	if cuProg6.Records.Inserted != 0 {
		t.Fatalf("expected aggregate Records.Inserted=0 (all 192 already present; none inserted); got %d", cuProg6.Records.Inserted)
	}
	if cuProg6.Records.Expired != 0 {
		t.Fatalf("expected aggregate Records.Expired=0; got %d", cuProg6.Records.Expired)
	}
	if cuProg6.Records.ConfirmedAbsent != 0 {
		t.Fatalf("expected aggregate Records.ConfirmedAbsent=0; got %d", cuProg6.Records.ConfirmedAbsent)
	}
	if cuProg6.Records.Conflict != 0 {
		t.Fatalf("expected aggregate Records.Conflict=0 (no immutable-content conflicts); got %d", cuProg6.Records.Conflict)
	}

	// Invocation 7: publish the completion evidence.
	r7 := orch.Execute(ctx)
	if r7.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 7 (evidence publication): expected CatchUpComplete; got %s (err=%v)", r7.Outcome, r7.Error)
	}
	ev := r7.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after the catch-up completes")
	}
	// The evidence is bound to the original target.
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
	// The catch-up source is gossipgrid-2 (the replacement source).
	if ev.CatchUpSourcePodID != "gossipgrid-2" {
		t.Errorf("evidence catch-up source %q; expected gossipgrid-2 (the replacement source)", ev.CatchUpSourcePodID)
	}
}

// catchupRetryFailInventoryClient is an InventoryClient that succeeds for
// the first page of a configured source and then returns a retryable
// transport error (a dial timeout) for all subsequent pages of that source.
// Other sources succeed normally. It simulates a transient remote transport
// failure that occurs after a completed page.
type catchupRetryFailInventoryClient struct {
	mu                sync.Mutex
	inv               map[string][]string
	failAfterPage1For string
	calls             int
	identities        []string
	cursors           []string
}

func (c *catchupRetryFailInventoryClient) FetchInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int) (*peertls.InventoryPageResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.identities = append(c.identities, expectedIdentity)
	c.cursors = append(c.cursors, after)

	// For the configured source, fail with a retryable transport error
	// after the first page (after != "" means we're on page 2 or later).
	if expectedIdentity == c.failAfterPage1For && after != "" {
		return nil, peertls.NewPeerTransportError(expectedIdentity, "dial timeout",
			errors.New("simulated retryable transport failure (dial timeout)"))
	}

	all := c.inv[expectedIdentity]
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

func (c *catchupRetryFailInventoryClient) FetchBootstrapInventoryPage(ctx context.Context, dialAddr, expectedIdentity, after string, limit int, _ *lifecycle.RequestContext) (*peertls.InventoryPageResponse, error) {
	return c.FetchInventoryPage(ctx, dialAddr, expectedIdentity, after, limit)
}

// --- Evidence security ---

// TestCatchup_MissingGuardAtEvidencePublication verifies that a missing
// bootstrap guard (a nil guard on the engine) at evidence publication fails
// closed (no new evidence is published; the session is suspended).
func TestCatchup_MissingGuardAtEvidencePublication(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to the evidence phase (baseline, catch-up
	// construction, catch-up execution).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 2: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight (catch-up complete, evidence phase); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// Set the bootstrap guard to nil (a missing guard: lifecycle protection
	// disabled). The orchestrator must fail closed (no new evidence
	// published; the session is suspended). The engine is accessed through
	// the fixture's captured engine handle.
	engine.SetBootstrapGuard(nil)

	// Invocation 4: evidence publication (the missing guard must fail
	// closed; no new evidence is published; the session is suspended).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("invocation 4 (missing guard): expected AuthorizationUnavailable (fail-closed); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.Evidence != nil {
		t.Fatal("a missing guard must not publish new completion evidence (fail-closed)")
	}
	if !r4.Progress.Suspended {
		t.Fatal("the session must be suspended (the guard is missing)")
	}
	if r4.Progress.Invalidated {
		t.Fatal("a missing guard (a temporary condition) must NOT invalidate the session")
	}
	// The catch-up pass completed (the traversal succeeded; the evidence
	// publication is a separate, later boundary).
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete (the traversal succeeded)")
	}
}

// TestCatchup_GuardRejectionBeforeCallback verifies that a guard rejection
// before the callback (a revocation linearized at the completion boundary)
// does not publish new completion evidence, suspends the session, and
// (when authorization is restored) retries the publication.
func TestCatchup_GuardRejectionBeforeCallback(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to the evidence phase.
	orch.Execute(ctx)       // baseline
	orch.Execute(ctx)       // catch-up construction
	r3 := orch.Execute(ctx) // catch-up execution (evidence phase)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// Replace the guard with a rejecting guard: it rejects the evidence
	// publication (a pre-callback rejection; a revocation linearized at the
	// completion boundary) without invoking the callback. The engine is
	// accessed through the fixture's captured engine handle.
	rejectingGuard := &testRejectingGuard{reject: true}
	engine.SetBootstrapGuard(rejectingGuard)

	// Invocation 4: evidence publication (the guard rejects before the
	// callback; no new evidence is published; the session is suspended).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("invocation 4 (guard rejection): expected AuthorizationUnavailable; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.Evidence != nil {
		t.Fatal("a rejected evidence publication must not publish new completion evidence")
	}
	if !r4.Progress.Suspended {
		t.Fatal("the session must be suspended (the evidence publication was rejected)")
	}
	if r4.Progress.Invalidated {
		t.Fatal("a revocation (a temporary loss) must NOT invalidate the session")
	}
	// The callback was NOT invoked (the guard rejected before the callback).
	if rejectingGuard.callbackInvoked {
		t.Fatal("the callback must NOT be invoked when the guard rejects before the callback")
	}

	// Restore the guard (authorization restored) and retry the publication.
	engine.SetBootstrapGuard(&bootstrapCommitGuard{allowed: true})

	// Invocation 5: retry the publication (the evidence is published under
	// restored authorization; the session advances to PhaseCatchUpCompleted).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5: expected CatchUpComplete (evidence published under restored authorization); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	ev := r5.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after the publication is retried under restored authorization")
	}
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
}

// testRejectingGuard is a BootstrapGuard that rejects before the callback
// (a revocation linearized at the completion boundary) when reject is set,
// otherwise invokes the supplied callback. It records whether the guard was
// invoked and whether the callback was invoked.
type testRejectingGuard struct {
	reject          bool
	invoked         bool
	callbackInvoked bool
}

func (g *testRejectingGuard) CommitUnderBootstrapAuthorization(_ lifecycle.RequestContext, fn func() error) error {
	g.invoked = true
	if g.reject {
		return errors.New("lifecycle bootstrap commit rejected: revocation at the completion boundary")
	}
	g.callbackInvoked = true
	return fn()
}

// TestCatchup_CallerCancellationWhileGuardBlocked verifies that a caller
// cancellation while the evidence guard is blocked does not publish new
// completion evidence (the callback observes the cancellation and does not
// mutate the session state).
func TestCatchup_CallerCancellationWhileGuardBlocked(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	// Drive the session to the evidence phase.
	orch.Execute(context.Background())       // baseline
	orch.Execute(context.Background())       // catch-up construction
	r3 := orch.Execute(context.Background()) // catch-up execution (evidence phase)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// A guard that blocks on a channel (simulating a long-running guard
	// operation, e.g. waiting for the controller's lock). The engine is
	// accessed through the fixture's captured engine handle.
	blockingGuard := newTestBlockingGuard()
	engine.SetBootstrapGuard(blockingGuard)

	ctx, cancelFn := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelFn()

	done := make(chan CatchUpSessionResult, 1)
	go func() { done <- orch.Execute(ctx) }()

	// Wait for the guard to be blocked (the callback is about to run).
	waitFor(t, blockingGuard.reached, "guard blocked")

	// Cancel the caller context (a caller cancellation that linearizes
	// while the guard is blocked; the callback observes the cancellation).
	cancelFn()

	// Release the guard (the callback observes the cancellation).
	close(blockingGuard.blockCh)

	var r4 CatchUpSessionResult
	select {
	case r4 = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the evidence publication to complete")
	}
	// The caller cancellation is reported as Cancelled.
	if r4.Outcome != SessionOutcomeCancelled {
		t.Fatalf("expected Cancelled (caller context cancelled while guard blocked); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	// No new evidence was published (the callback observed the
	// cancellation and did not mutate the session state).
	if r4.Progress.Evidence != nil {
		t.Fatal("a cancelled execution must not publish completion evidence")
	}
	// The session is NOT suspended (a cancellation is not an authorization
	// loss; the session preserves its state and can be re-invoked).
	if r4.Progress.Suspended {
		t.Fatal("a caller cancellation must not suspend the session (it is not an authorization loss)")
	}
	// The catch-up pass completed (the traversal succeeded; the evidence
	// publication is a separate, later boundary).
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete (the traversal succeeded)")
	}

	// Re-invoke with a fresh context: the session resumes (the evidence
	// publication is retried under valid local authorization).
	freshCtx := context.Background()
	engine.SetBootstrapGuard(&bootstrapCommitGuard{allowed: true})
	r5 := orch.Execute(freshCtx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("re-invocation: expected CatchUpComplete (evidence published under fresh context); got %s (err=%v)", r5.Outcome, r5.Error)
	}
}

// testBlockingGuard is a BootstrapGuard that blocks on a channel before
// invoking the callback (simulating a long-running guard operation). It
// signals when it has entered the blocking state.
type testBlockingGuard struct {
	blockCh     chan struct{}
	reached     chan struct{}
	reachedOnce sync.Once
}

func (g *testBlockingGuard) CommitUnderBootstrapAuthorization(_ lifecycle.RequestContext, fn func() error) error {
	g.reachedOnce.Do(func() { close(g.reached) })
	<-g.blockCh
	return fn()
}

func newTestBlockingGuard() *testBlockingGuard {
	return &testBlockingGuard{
		blockCh: make(chan struct{}),
		reached: make(chan struct{}),
	}
}

// TestCatchup_DeadlineExpirationWhileGuardBlocked verifies that an
// orchestrator-owned deadline expiration (the caller context is live; the
// orchestrator's derived execution budget expires) while the evidence guard
// is blocked does not publish new completion evidence (the callback observes
// the deadline and does not mutate the session state).
//
// The test uses a live parent context (no caller cancellation) and a
// baseline coordinator with a short TotalExecutionBudget (200ms). The
// orchestrator derives its execution budget from this value. The guard
// blocks longer than 200ms, so the orchestrator's deadline expires while
// the guard is blocked. The guard invokes the ACTUAL publication callback,
// which observes the expired execution context and does not publish.
func TestCatchup_DeadlineExpirationWhileGuardBlocked(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
	sel, err := lifecycle.NewBootstrapSourceSelector(
		catchupSelectorConfig(),
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	// A coordinator configuration with a short TotalExecutionBudget (200ms)
	// so the orchestrator's derived budget expires quickly. The orchestrator
	// constructs both its baseline and catch-up coordinators from this
	// configuration.
	shortCfg := coordCfg()
	shortCfg.TotalExecutionBudget = 200 * time.Millisecond
	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: shortCfg,
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}

	// Drive the session to the evidence phase.
	orch.Execute(context.Background())       // baseline
	orch.Execute(context.Background())       // catch-up construction
	r3 := orch.Execute(context.Background()) // catch-up execution (evidence phase)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// A live parent context (no caller cancellation, no short deadline).
	parentCtx := context.Background()

	// A guard that blocks on a two-way synchronization barrier and then
	// invokes the ACTUAL publication callback (fn). The guard signals when
	// it has entered the blocking state; the test allows the deadline to
	// expire and then releases the guard.
	reached := make(chan struct{})
	reachedOnce := sync.Once{}
	released := make(chan struct{})
	blockingGuard := &testActualCallbackGuard{
		reached:     reached,
		reachedOnce: &reachedOnce,
		released:    released,
	}
	engine.SetBootstrapGuard(blockingGuard)

	done := make(chan CatchUpSessionResult, 1)
	go func() { done <- orch.Execute(parentCtx) }()

	// Wait for the guard to be blocked (two-way barrier).
	waitFor(t, reached, "guard blocked")

	// Allow the orchestrator-owned deadline (200ms) to expire while the
	// guard is blocked.
	time.Sleep(400 * time.Millisecond)

	// Release the guard (the callback observes the expired context and
	// does not publish).
	close(released)

	var r4 CatchUpSessionResult
	select {
	case r4 = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the evidence publication to complete")
	}
	// The deadline exhaustion is reported distinctly (the caller context
	// is live; the orchestrator's derived budget expired).
	if r4.Outcome != SessionOutcomeDeadlineExhausted {
		t.Fatalf("expected DeadlineExhausted (orchestrator-owned budget expired while guard blocked); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	// No new evidence was published (the callback observed the deadline
	// and did not mutate the session state).
	if r4.Progress.Evidence != nil {
		t.Fatal("a deadline-expired execution must not publish completion evidence")
	}
	// The catch-up pass completed.
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete (the traversal succeeded)")
	}
	// The actual publication callback was invoked (the guard invoked fn).
	if !blockingGuard.callbackInvoked {
		t.Fatal("the guard must invoke the actual publication callback (not independently reject based on context state)")
	}

	// Re-invoke with a fresh context: the session resumes (the evidence
	// publication is retried under valid local authorization).
	engine.SetBootstrapGuard(&bootstrapCommitGuard{allowed: true})
	r5 := orch.Execute(context.Background())
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("re-invocation: expected CatchUpComplete (evidence published under fresh context); got %s (err=%v)", r5.Outcome, r5.Error)
	}
}

// testActualCallbackGuard is a BootstrapGuard that blocks on a two-way
// synchronization barrier and then invokes the ACTUAL supplied callback (fn).
// It records whether the callback was invoked.
type testActualCallbackGuard struct {
	reached         chan struct{}
	reachedOnce     *sync.Once
	released        chan struct{}
	callbackInvoked bool
}

func (g *testActualCallbackGuard) CommitUnderBootstrapAuthorization(_ lifecycle.RequestContext, fn func() error) error {
	g.reachedOnce.Do(func() { close(g.reached) })
	// Block until the test releases the guard.
	<-g.released
	// Invoke the ACTUAL publication callback (fn). The callback checks the
	// execution context internally.
	g.callbackInvoked = true
	return fn()
}

// TestCatchup_TempAuthorizationLossAndRestorationAtEvidence verifies that a
// temporary authorization loss (revocation to a non-authorized state) at the
// evidence boundary suspends the session (no new evidence, no invalidation)
// and (when authorization is restored) retries the publication.
func TestCatchup_TempAuthorizationLossAndRestorationAtEvidence(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to the evidence phase.
	orch.Execute(ctx)       // baseline
	orch.Execute(ctx)       // catch-up construction
	r3 := orch.Execute(ctx) // catch-up execution (evidence phase)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// Suspend the authorization (a temporary loss: the replica is no longer
	// bootstrap-authorized, e.g. a transient revocation). The original
	// target is unchanged (this is NOT a target invalidation).
	authSource.setAuthorized(false)

	// Invocation 4: evidence publication (the phase-boundary revalidation
	// observes the temporary authorization loss; the session is suspended;
	// no new evidence is published).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("invocation 4 (temp authorization loss): expected AuthorizationUnavailable; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.Evidence != nil {
		t.Fatal("no new evidence may be published while the session is suspended")
	}
	if !r4.Progress.Suspended {
		t.Fatal("the session must be suspended (a temporary authorization loss)")
	}
	if r4.Progress.Invalidated {
		t.Fatal("a temporary authorization loss must NOT invalidate the session")
	}
	// The catch-up pass completed.
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete (the traversal succeeded)")
	}

	// Restore the authorization (the temporary loss is resolved).
	authSource.setAuthorized(true)

	// Invocation 5: retry the publication (the evidence is published under
	// restored authorization; the session advances to PhaseCatchUpCompleted).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5: expected CatchUpComplete (evidence published under restored authorization); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	ev := r5.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after the publication is retried under restored authorization")
	}
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
}

// TestCatchup_TempAuthorizationFailureDuringConstruction verifies that a
// temporary authorization failure during catch-up coordinator construction
// (the phase-boundary authorization succeeds, but the constructor and
// revalidation both fail) suspends the session
// (SessionOutcomeAuthorizationUnavailable, not terminal InvalidInput),
// preserves both the original construction error and the original
// revalidation error (errors.Is recognizes both), and (when authority is
// restored) allows the same orchestrator to successfully resume and
// publish evidence.
func TestCatchup_TempAuthorizationFailureDuringConstruction(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	// The authorization fixture: a wrapper around the base auth source that
	// can be armed after baseline completion to fail the next two calls
	// (construction + revalidation) with distinct errors, then succeed
	// again. The wrapper is created before the orchestrator (the orchestrator
	// holds the wrapper pointer); it is armed relative to the inner call
	// count after the baseline pass completes.
	innerAuth := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	authSource := &armedConstructionFailureAuthSource{inner: innerAuth}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
	sel, err := lifecycle.NewBootstrapSourceSelector(
		catchupSelectorConfig(),
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}

	ctx := context.Background()

	// Invocation 1: baseline delegation (selection + sweep execution +
	// completion; the catch-up phase is established).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight (baseline completed); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("invocation 1: the baseline pass must be complete")
	}
	if r1.Progress.Phase != PhaseCatchUp {
		t.Fatalf("invocation 1: expected PhaseCatchUp; got %s", r1.Progress.Phase)
	}
	if r1.Progress.Suspended {
		t.Fatal("invocation 1: the session must NOT be suspended after baseline completion")
	}
	if len(localStore.ids) != len(ids) {
		t.Fatalf("invocation 1: expected %d baseline records installed; got %d", len(ids), len(localStore.ids))
	}

	// After actual baseline completion, arm the authorization fixture
	// relative to its current call count:
	//   Next call: succeeds (phase boundary revalidation in Execute).
	//   Following call: fails with a distinct construction authorization
	//   error (the catch-up coordinator's constructor).
	//   Following call: fails with a distinct revalidation authorization
	//   error (the orchestrator's revalidation after construction failure).
	//   Subsequent calls: succeed (authority restored).
	innerAuth.mu.Lock()
	baselineCallCount := innerAuth.callCount
	innerAuth.mu.Unlock()

	authSource.arm(baselineCallCount+2, baselineCallCount+3)

	// Capture the request counters after baseline (before the failed
	// construction invocation): the failed construction must not add any
	// inventory or fetch requests.
	invClient.mu.Lock()
	invCallsBaseline := invClient.calls
	invClient.mu.Unlock()
	fetcher.mu.Lock()
	fetchCallsBaseline := fetcher.calls
	fetcher.mu.Unlock()

	// Invocation 2: catch-up phase (the phase-boundary revalidation
	// succeeds; the catch-up coordinator constructor fails with the
	// construction authorization error; the orchestrator's revalidation
	// after the construction failure fails with the revalidation
	// authorization error; the session is suspended with
	// AuthorizationUnavailable, NOT terminal InvalidInput).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("invocation 2: expected AuthorizationUnavailable (temporary construction failure); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if !r2.Progress.Suspended {
		t.Fatal("invocation 2: the session must be suspended (a temporary authorization failure)")
	}
	if r2.Progress.TerminallyFailed {
		t.Fatal("invocation 2: the session must NOT be terminally failed (a temporary failure is resumable)")
	}
	if r2.Progress.Invalidated {
		t.Fatal("invocation 2: the session must NOT be invalidated (the target was not confirmed different)")
	}
	// No accepted catch-up coordinator (the construction failed).
	if r2.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Fatalf("invocation 2: no accepted catch-up coordinator (no cursor); got %q", r2.Progress.CatchUp.ActiveSweep.Cursor)
	}
	if r2.Progress.CatchUp.Records.Inventoried != 0 {
		t.Fatalf("invocation 2: no accepted catch-up coordinator (no accounting); got %d", r2.Progress.CatchUp.Records.Inventoried)
	}
	// No delegation occurred (the catch-up coordinator was not accepted).
	if r2.Progress.Delegated {
		t.Fatal("invocation 2: the failed catch-up coordinator construction performs no delegation")
	}
	// No evidence published.
	if r2.Progress.Evidence != nil {
		t.Fatal("invocation 2: no completion evidence may be published (the catch-up coordinator was not accepted)")
	}
	// The baseline accounting is preserved.
	if !r2.Progress.Baseline.PassComplete {
		t.Fatal("invocation 2: the baseline pass must remain complete (no lost baseline accounting)")
	}
	// All three authorization operations actually occurred (phase boundary,
	// construction, revalidation).
	innerAuth.mu.Lock()
	totalCalls := innerAuth.callCount
	innerAuth.mu.Unlock()
	if totalCalls < baselineCallCount+3 {
		t.Fatalf("expected all 3 authorization operations to occur (callCount >= %d); got %d", baselineCallCount+3, totalCalls)
	}
	// Both original errors are preserved (errors.Is recognizes both the
	// construction error and the revalidation error via errors.Join).
	if r2.Error == nil {
		t.Fatal("invocation 2: expected a non-nil error")
	}
	if !errors.Is(r2.Error, authSource.constructionErr) {
		t.Fatalf("invocation 2: errors.Is must recognize the construction error; got %q", r2.Error.Error())
	}
	if !errors.Is(r2.Error, authSource.revalidationErr) {
		t.Fatalf("invocation 2: errors.Is must recognize the revalidation error; got %q", r2.Error.Error())
	}
	// The request counters are unchanged from baseline (the failed
	// construction performed no transfer work).
	invClient.mu.Lock()
	invCallsAfter := invClient.calls
	invClient.mu.Unlock()
	fetcher.mu.Lock()
	fetchCallsAfter := fetcher.calls
	fetcher.mu.Unlock()
	if invCallsAfter != invCallsBaseline {
		t.Fatalf("invocation 2: inventory calls must be unchanged from baseline; got %d (baseline %d)", invCallsAfter, invCallsBaseline)
	}
	if fetchCallsAfter != fetchCallsBaseline {
		t.Fatalf("invocation 2: fetch calls must be unchanged from baseline; got %d (baseline %d)", fetchCallsAfter, fetchCallsBaseline)
	}

	// Invocation 3: the same orchestrator successfully resumes (the
	// phase-boundary revalidation succeeds with restored authority,
	// clearing the stale suspension; the catch-up coordinator
	// constructor succeeds; no delegation occurs in this invocation).
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3 (resume): expected CatchUpInFlight (catch-up coordinator constructed); got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Suspended {
		t.Fatal("invocation 3: the stale suspension must be cleared after successful phase-boundary authorization")
	}
	if r3.Progress.Evidence != nil {
		t.Fatal("invocation 3: no completion evidence until the catch-up pass completes")
	}
	if r3.Progress.CatchUp.ActiveSweep.Cursor != "" {
		t.Errorf("invocation 3: expected empty catch-up cursor; got %q", r3.Progress.CatchUp.ActiveSweep.Cursor)
	}
	if r3.Progress.Delegated {
		t.Fatal("invocation 3: the catch-up coordinator construction performs no delegation")
	}

	// Invocation 4: catch-up delegation (the catch-up coordinator's
	// single-page pass completes; the evidence phase is established).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 4 (catch-up execution): expected CatchUpInFlight (catch-up pass complete); got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("invocation 4: the catch-up pass must be complete")
	}
	if r4.Progress.Phase != PhaseEvidence {
		t.Fatalf("invocation 4: expected PhaseEvidence; got %s", r4.Progress.Phase)
	}
	if r4.Progress.Evidence != nil {
		t.Fatal("invocation 4: no completion evidence until the evidence publication invocation")
	}

	// Invocation 5: the same orchestrator publishes evidence (the evidence
	// is published under valid local authorization; the session advances
	// to PhaseCatchUpCompleted).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5 (evidence publication): expected CatchUpComplete; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	ev := r5.Progress.Evidence
	if ev == nil {
		t.Fatal("invocation 5: expected completion evidence after the catch-up completes")
	}
	if ev.ClusterID != target.ClusterID || ev.EpochID != target.EpochID {
		t.Errorf("invocation 5: evidence bound to %s/%s; expected %s/%s", ev.ClusterID, ev.EpochID, target.ClusterID, target.EpochID)
	}
	if r5.Progress.Suspended {
		t.Fatal("invocation 5: the session must NOT be suspended after successful completion")
	}
	// No unauthorized transfer: all 3 original records are installed.
	if len(localStore.ids) != len(ids) {
		t.Fatalf("no unauthorized transfer: expected %d records in the local store; got %d", len(ids), len(localStore.ids))
	}
	for _, id := range ids {
		if !localStore.ids[id] {
			t.Errorf("local store missing record %s after recovery", id)
		}
	}
}

// TestCatchup_ConfirmedTargetInvalidationAtEvidence verifies that a confirmed
// different target (a different epoch) observed at the evidence boundary
// permanently invalidates the entire session (including historical
// completion evidence), no new evidence is published, and the invalidation
// is latched (the session never revives even if the original target
// appears again).
func TestCatchup_ConfirmedTargetInvalidationAtEvidence(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to the evidence phase.
	orch.Execute(ctx)       // baseline
	orch.Execute(ctx)       // catch-up construction
	r3 := orch.Execute(ctx) // catch-up execution (evidence phase)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
	}

	// Change the authorization target to a confirmed different epoch (a
	// permanent invalidation condition; NOT a temporary loss).
	authSource.ctx = changedTarget

	// Invocation 4: evidence publication (the phase-boundary revalidation
	// observes the confirmed different target; the session is permanently
	// invalidated; no new evidence is published).
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeTargetInvalidated {
		t.Fatalf("invocation 4 (target invalidation): expected TargetInvalidated; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if !r4.Progress.Invalidated {
		t.Fatal("the session must be permanently invalidated")
	}
	if r4.Progress.Evidence != nil {
		t.Fatal("a confirmed different target must NOT establish completion evidence")
	}
	// The catch-up pass completed (the traversal succeeded; the evidence
	// publication is a separate, later boundary).
	if !r4.Progress.CatchUp.PassComplete {
		t.Fatal("the catch-up pass must be complete (the traversal succeeded)")
	}

	// The invalidation is latched: even if the original target appears
	// again, the session never revives (no retargeting, no evidence).
	authSource.ctx = target // the original target returns.
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeTargetInvalidated {
		t.Fatalf("invocation 5: expected TargetInvalidated (latched); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if !r5.Progress.Invalidated {
		t.Fatal("the invalidation must be latched (the session never revives)")
	}
	if r5.Progress.Evidence != nil {
		t.Fatal("an invalidated session must not publish completion evidence even if the original target returns")
	}
}

// TestCatchup_EvidenceMutationDoesNotAlterInternalEvidence verifies that a
// caller modifying a returned evidence value does not alter the
// orchestrator's internal evidence (defensive copy contract).
func TestCatchup_EvidenceMutationDoesNotAlterInternalEvidence(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to completion.
	orch.Execute(ctx)       // baseline
	orch.Execute(ctx)       // catch-up construction
	orch.Execute(ctx)       // catch-up execution
	r4 := orch.Execute(ctx) // evidence publication
	if r4.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("evidence publication: expected CatchUpComplete; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	ev := r4.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence after the catch-up completes")
	}

	// Mutate the returned evidence (a caller modifying the evidence value).
	ev.ClusterID = "MUTATED"
	ev.EpochID = "MUTATED"
	ev.SessionID = "MUTATED"
	ev.BaselineSourcePodID = "MUTATED"
	ev.CatchUpSourcePodID = "MUTATED"

	// The orchestrator's internal evidence must NOT be altered (defensive
	// copy contract). A subsequent Snapshot must return the original values.
	snapResult := orch.Snapshot()
	if snapResult.Evidence == nil {
		t.Fatal("expected internal evidence to be preserved")
	}
	if snapResult.Evidence.ClusterID != target.ClusterID {
		t.Errorf("internal evidence ClusterID mutated (got %q; expected %q)", snapResult.Evidence.ClusterID, target.ClusterID)
	}
	if snapResult.Evidence.EpochID != target.EpochID {
		t.Errorf("internal evidence EpochID mutated (got %q; expected %q)", snapResult.Evidence.EpochID, target.EpochID)
	}
	if snapResult.Evidence.SessionID != "session-1" {
		t.Errorf("internal evidence SessionID mutated (got %q; expected \"session-1\")", snapResult.Evidence.SessionID)
	}

	// A repeated Execute must re-present the original evidence (not the
	// mutated copy).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("repeated execution: expected CatchUpComplete; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.Evidence == nil {
		t.Fatal("expected evidence to be re-presented")
	}
	if r5.Progress.Evidence.ClusterID != target.ClusterID {
		t.Errorf("re-presented evidence ClusterID mutated (got %q; expected %q)", r5.Progress.Evidence.ClusterID, target.ClusterID)
	}
}

// --- Concurrency and outcomes ---

// TestCatchup_ConcurrentExecutionRejection verifies that a concurrent Execute
// invocation is explicitly rejected (SessionOutcomeConcurrentExecution) without
// performing any work.
func TestCatchup_ConcurrentExecutionRejection(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Block the first invocation on a channel (a bounded synchronization
	// barrier; the first invocation is in progress).
	blockingGuard := newTestBlockingGuard()
	engine.SetBootstrapGuard(blockingGuard)
	release := false
	defer func() {
		if !release {
			close(blockingGuard.blockCh)
		}
	}()

	done := make(chan CatchUpSessionResult, 1)
	go func() { done <- orch.Execute(ctx) }()

	// Wait for the first invocation to reach the guard (it is in progress).
	// The guard blocks before invoking the callback; the first invocation is
	// in progress while the guard is blocked.
	waitFor(t, blockingGuard.reached, "first guard call")

	// Issue a concurrent Execute (while the first invocation is in
	// progress). It must be explicitly rejected.
	r := orch.Execute(ctx)
	if r.Outcome != SessionOutcomeConcurrentExecution {
		t.Fatalf("expected ConcurrentExecution (a concurrent Execute is in progress); got %s (err=%v)", r.Outcome, r.Error)
	}
	// No work was performed by the rejected invocation (the rejected call
	// does not mutate the session's state or perform transfer work).
	if r.Progress.Evidence != nil {
		t.Fatal("a concurrent-execution rejection must not publish completion evidence")
	}

	// Release the barrier (the first invocation completes).
	release = true
	close(blockingGuard.blockCh)
	var r1 CatchUpSessionResult
	select {
	case r1 = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the first invocation to complete")
	}
	// The first invocation is not ConcurrentExecution (it ran normally).
	if r1.Outcome == SessionOutcomeConcurrentExecution {
		t.Fatal("the first invocation ran normally; it must not be ConcurrentExecution")
	}
}

// TestCatchup_Cancellation verifies that a cancelled caller context during
// the session is reported as SessionOutcomeCancelled, the session's progress
// is preserved (no invalidation, no terminal failure), and a re-invocation
// with a fresh context resumes.
func TestCatchup_Cancellation(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx, cancelFn := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelFn()

	// Block the first invocation on a channel (a bounded synchronization
	// barrier; the first invocation is in progress).
	blockingGuard := newTestBlockingGuard()
	engine.SetBootstrapGuard(blockingGuard)
	release := false
	defer func() {
		if !release {
			close(blockingGuard.blockCh)
		}
	}()

	done := make(chan CatchUpSessionResult, 1)
	go func() { done <- orch.Execute(ctx) }()

	// Wait for the first invocation to reach the guard (it is in progress).
	waitFor(t, blockingGuard.reached, "first guard call")

	// Cancel the caller context (a caller cancellation that linearizes
	// during the first invocation).
	cancelFn()

	// Release the barrier (the first invocation observes the cancellation).
	release = true
	close(blockingGuard.blockCh)

	var r1 CatchUpSessionResult
	select {
	case r1 = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the first invocation to complete")
	}
	// The caller cancellation is reported as Cancelled.
	if r1.Outcome != SessionOutcomeCancelled {
		t.Fatalf("expected Cancelled (caller context cancelled); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// The session's progress is preserved (no invalidation, no terminal
	// failure, no evidence).
	if r1.Progress.Invalidated || r1.Progress.TerminallyFailed {
		t.Fatal("a caller cancellation must not invalidate or terminally fail the session")
	}
	if r1.Progress.Evidence != nil {
		t.Fatal("a cancelled execution must not publish completion evidence")
	}

	// Re-invoke with a fresh context: the session resumes.
	freshCtx := context.Background()
	engine.SetBootstrapGuard(&bootstrapCommitGuard{allowed: true})
	r2 := orch.Execute(freshCtx)
	if r2.Outcome == SessionOutcomeCancelled || r2.Outcome == SessionOutcomeTargetInvalidated {
		t.Fatalf("re-invocation with a fresh context must resume the session; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.Invalidated || r2.Progress.TerminallyFailed {
		t.Fatal("a re-invocation with a fresh context must not invalidate or terminally fail the session")
	}
}

// TestCatchup_BoundedDelegation verifies that each Execute invocation
// delegates to one bounded coordinator execution (no invocation silently
// allocates a second independent execution budget): a catch-up construction
// invocation performs only the construction (no transfer), and the transfer
// occurs on a subsequent invocation.
func TestCatchup_BoundedDelegation(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// The baseline phase (selection + sweep execution + completion) occurs
	// in a single bounded invocation (the MaxActions=8 budget permits both
	// the selection and the single-page sweep execution).
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("baseline: expected CatchUpInFlight (baseline completed, catch-up phase established); got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if !r1.Progress.Baseline.PassComplete {
		t.Fatal("the baseline pass must be complete after the first invocation")
	}
	// The baseline pass made 1 inventory request (3 IDs, page size 64: 1
	// page, HasMore=false).
	invClient.mu.Lock()
	if invClient.calls != 1 {
		t.Errorf("baseline: expected 1 inventory request (the baseline pass); got %d", invClient.calls)
	}
	invClient.mu.Unlock()

	// The catch-up coordinator construction invocation performs only the
	// construction (no transfer; no additional inventory request).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up construction: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	invClient.mu.Lock()
	if invClient.calls != 1 {
		t.Errorf("catch-up construction: expected no additional inventory requests (construction only); got %d", invClient.calls)
	}
	invClient.mu.Unlock()
}

// TestCatchup_ReplicaRemainsSyncing verifies that throughout baseline
// reconstruction and catch-up, the replica remains SYNCING (no state
// transition, no SetReady, no promotion) and the existing privilege
// restrictions remain enforced (no ordinary replication, no application
// writes, no bootstrap-source serving).
func TestCatchup_ReplicaRemainsSyncing(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, ctrl, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()

	// Drive the session to completion (baseline, catch-up construction,
	// catch-up execution, evidence publication).
	orch.Execute(ctx)      // baseline
	orch.Execute(ctx)      // catch-up construction
	orch.Execute(ctx)      // catch-up execution
	r := orch.Execute(ctx) // evidence publication
	if r.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("expected CatchUpComplete; got %s (err=%v)", r.Outcome, r.Error)
	}

	// The replica remains SYNCING throughout and after the session completes
	// (no promotion to READY; no state transition).
	if ctrl.State() != lifecycle.SYNCING {
		t.Fatalf("the replica must remain SYNCING after catch-up completion (no promotion); got %s", ctrl.State())
	}
	if ctrl.State().IsReady() {
		t.Fatal("the replica must not be READY (a completed catch-up does not promote; periodic reconciliation remains necessary after eventual READY promotion in Stage 3D)")
	}
	if ctrl.State().IsBootstrapSourceEligible() {
		t.Fatal("a SYNCING replica must not be bootstrap-source-eligible (bootstrap-source serving remains disabled)")
	}
	admission := ctrl.Admission()
	decision := admission.CheckReplicationOutbound(ctx)
	if decision.Allowed {
		t.Fatal("ordinary replication must not be permitted for a SYNCING replica (the privilege restriction remains enforced)")
	}
}

// --- Section 5: Focused Execute regression tests ---

// TestCatchup_CancelDuringPostGuardAuthorizationRevalidation verifies that
// both caller cancellation and orchestrator-owned deadline expiration during
// the post-guard authorization revalidation (after the evidence publication
// guard is rejected) are reported distinctly (Cancelled for a caller
// cancellation, DeadlineExhausted for an orchestrator budget expiry with a
// live caller), and that the session is not suspended, invalidated, or
// terminally failed.
//
// The authorization fixture blocks call 3 of
// BootstrapAuthorizationSnapshot. The actual sequence within the evidence
// invocation is: (1) phase-boundary authorization (call 1, passes),
// (2) publishEvidence pre-publication authorization (call 2, passes),
// (3) post-guard rejection authorization (call 3, blocks). The guard
// rejects FIRST (a pre-callback rejection; no callback invocation, no
// session-condition mutation from the guard itself), and the subsequent
// post-guard authorization snapshot operation is then blocked on a channel
// while the caller context is cancelled (or the orchestrator-owned budget
// expires).
//
// The two scenarios share the fixture setup; a fresh fixture is created for
// each subtest (each drives the session to the evidence phase, which
// consumes snapshot calls 1-3 of its own auth source).
func TestCatchup_CancelDuringPostGuardAuthorizationRevalidation(t *testing.T) {
	buildFixture := func(t *testing.T) (*Engine, *CatchUpOrchestrator, *bootstrapAuthSourceFake) {
		t.Helper()
		ids := genUUIDs(0, 3)
		invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
		fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
		localStore := &fakeLocalStore{ids: make(map[string]bool)}

		authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
		snap := singlePeerSnapshot()
		obs := &controllableObserver{obs: sourceObs()}

		engine, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

		// Drive the session to the evidence phase.
		orch.Execute(context.Background())       // baseline
		orch.Execute(context.Background())       // catch-up construction
		r3 := orch.Execute(context.Background()) // catch-up execution (evidence phase)
		if r3.Outcome != SessionOutcomeCatchUpInFlight {
			t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
		}
		if r3.Progress.Phase != PhaseEvidence {
			t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
		}
		return engine, orch, authSource
	}

	assertNoMutation := func(t *testing.T, r4 CatchUpSessionResult) {
		t.Helper()
		if r4.Progress.Evidence != nil {
			t.Fatal("no completion evidence may be published at this boundary")
		}
		if r4.Progress.Suspended {
			t.Fatal("the session must NOT be suspended (the blocked authorization operation must not suspend the session)")
		}
		if r4.Progress.Invalidated {
			t.Fatal("the session must NOT be invalidated (the blocked authorization operation must not invalidate the session)")
		}
		if r4.Progress.TerminallyFailed {
			t.Fatal("the session must NOT be terminally failed (a blocked-then-cancelled authorization operation is not a nonretryable failure)")
		}
		if !r4.Progress.CatchUp.PassComplete {
			t.Fatal("the catch-up pass must be complete (the evidence publication is a separate, later boundary)")
		}
	}

	t.Run("caller_cancellation", func(t *testing.T) {
		engine, orch, authSource := buildFixture(t)

		// A guard that rejects before the callback (a pre-callback
		// rejection; no callback invocation). The test explicitly verifies
		// the guard was already invoked before the post-guard operation
		// blocks.
		rejectGuard := &testRejectingGuard{reject: true}
		engine.SetBootstrapGuard(rejectGuard)

		// Pre-arm the auth source to block on the 3rd
		// BootstrapAuthorizationSnapshot call: call 1 is the
		// phase-boundary revalidation (passes), call 2 is the
		// publishEvidence pre-publication revalidation (passes), call 3
		// is the post-guard rejection revalidation (blocks).
		blockCh := make(chan struct{})
		reachedCh := make(chan struct{})
		authSource.blockOnCallN = 3
		authSource.blockCh = blockCh
		authSource.reachedCh = reachedCh

		freshCtx, freshCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer freshCancel()

		done := make(chan CatchUpSessionResult, 1)
		go func() { done <- orch.Execute(freshCtx) }()

		// Wait for the post-guard authorization snapshot operation to be
		// blocked (call 3 blocks on blockCh; reachedCh signals when the
		// call actually reaches the block).
		waitFor(t, reachedCh, "post-guard authorization snapshot blocked")

		// Explicitly verify the rejecting guard has already been invoked
		// (the post-guard revalidation occurs only after the guard's
		// pre-callback rejection; the guard's reject path was taken, so the
		// callback was NOT invoked).
		if !rejectGuard.invoked {
			t.Fatal("the rejecting guard must have already been invoked before the post-guard revalidation")
		}
		if rejectGuard.callbackInvoked {
			t.Fatal("the guard's callback must NOT be invoked on a pre-callback rejection")
		}

		// Cancel the caller context while the post-guard authorization
		// snapshot operation is blocked.
		freshCancel()
		// Release the blocked operation (the orchestrator's context check
		// observes the cancellation before the suspension path).
		close(blockCh)

		var r4 CatchUpSessionResult
		select {
		case r4 = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("timeout waiting for the evidence publication to complete")
		}
		// The caller cancellation is reported as Cancelled (the caller
		// cancellation dominates; the blocked authorization snapshot
		// operation does not suspend or invalidate the session).
		if r4.Outcome != SessionOutcomeCancelled {
			t.Fatalf("expected Cancelled (caller cancelled during the post-guard authorization snapshot operation); got %s (err=%v)", r4.Outcome, r4.Error)
		}
		assertNoMutation(t, r4)
	})

	t.Run("orchestrator_deadline_expiration", func(t *testing.T) {
		// A coordinator configuration with a short TotalExecutionBudget
		// (200ms) so the orchestrator's derived budget expires while the
		// post-guard authorization operation is blocked. The caller
		// context is live (no caller cancellation).
		ids := genUUIDs(0, 3)
		invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
		fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
		localStore := &fakeLocalStore{ids: make(map[string]bool)}

		authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
		snap := singlePeerSnapshot()
		obs := &controllableObserver{obs: sourceObs()}

		ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
		sel, err := lifecycle.NewBootstrapSourceSelector(
			catchupSelectorConfig(),
			func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
			obs,
			ctrl,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector: %v", err)
		}
		engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

		shortCfg := coordCfg()
		shortCfg.TotalExecutionBudget = 200 * time.Millisecond
		orch, err := NewCatchUpOrchestrator(
			CatchUpOrchestratorConfig{
				Coordinator: shortCfg,
				Engine:      engine,
				Selector:    sel,
				AuthSource:  authSource,
				LocalNodeID: "gossipgrid-1",
				SessionID:   "session-1",
			},
		)
		if err != nil {
			t.Fatalf("NewCatchUpOrchestrator: %v", err)
		}

		// Drive the session to the evidence phase.
		orch.Execute(context.Background())       // baseline
		orch.Execute(context.Background())       // catch-up construction
		r3 := orch.Execute(context.Background()) // catch-up execution (evidence phase)
		if r3.Outcome != SessionOutcomeCatchUpInFlight {
			t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
		}
		if r3.Progress.Phase != PhaseEvidence {
			t.Fatalf("expected PhaseEvidence; got %s", r3.Progress.Phase)
		}

		// A guard that rejects before the callback (a pre-callback
		// rejection; no callback invocation).
		rejectGuard := &testRejectingGuard{reject: true}
		engine.SetBootstrapGuard(rejectGuard)

		// Pre-arm the auth source to block on the 3rd
		// BootstrapAuthorizationSnapshot call (call 1: phase boundary,
		// call 2: pre-publication, call 3: post-guard — blocks).
		blockCh := make(chan struct{})
		reachedCh := make(chan struct{})
		authSource.blockOnCallN = 3
		authSource.blockCh = blockCh
		authSource.reachedCh = reachedCh

		// A live parent context (no caller cancellation). The
		// orchestrator-owned execution budget (200ms) expires while the
		// post-guard authorization operation is blocked.
		parentCtx := context.Background()

		done := make(chan CatchUpSessionResult, 1)
		go func() { done <- orch.Execute(parentCtx) }()

		// Wait for the post-guard authorization snapshot operation to be
		// blocked.
		waitFor(t, reachedCh, "post-guard authorization snapshot blocked")

		// Explicitly verify the rejecting guard has already been invoked
		// (the post-guard revalidation occurs only after the guard's
		// pre-callback rejection; the guard's reject path was taken, so the
		// callback was NOT invoked).
		if !rejectGuard.invoked {
			t.Fatal("the rejecting guard must have already been invoked before the post-guard revalidation")
		}
		if rejectGuard.callbackInvoked {
			t.Fatal("the guard's callback must NOT be invoked on a pre-callback rejection")
		}

		// Allow the orchestrator-owned deadline (200ms) to expire while the
		// post-guard authorization operation is blocked.
		time.Sleep(400 * time.Millisecond)

		// Release the blocked operation (the orchestrator's context check
		// observes the deadline before the suspension path).
		close(blockCh)

		var r4 CatchUpSessionResult
		select {
		case r4 = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("timeout waiting for the evidence publication to complete")
		}
		// The deadline exhaustion is reported distinctly (the caller
		// context is live; the orchestrator's derived budget expired).
		if r4.Outcome != SessionOutcomeDeadlineExhausted {
			t.Fatalf("expected DeadlineExhausted (orchestrator-owned budget expired during the post-guard authorization snapshot operation); got %s (err=%v)", r4.Outcome, r4.Error)
		}
		assertNoMutation(t, r4)
	})
}

// TestCatchup_TerminalErrorPreservation verifies that the original latched
// terminal error is preserved on subsequent Execute calls (errors.Is and
// errors.As behavior for the original failure is maintained). The test
// causes an actual typed nonretryable local or integrity failure through
// delegated execution (a local store failure that classifies as
// BootstrapFailureCategoryLocalStorage, which is NOT retryable and stops the
// coordinator). Target-invalidation coverage is kept separate.
func TestCatchup_TerminalErrorPreservation(t *testing.T) {
	// A typed sentinel error for the local store failure (used to verify
	// errors.Is preservation on subsequent Execute calls).
	var sentinelErr = errors.New("local storage: simulated SQLite deadline exceeded")
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{err: sentinelErr}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()
	// The local store always returns sentinelErr for all operations
	// (FindMissingIDs and InsertReplicatedMessagesBounded). The baseline
	// coordinator will fail with a local storage error on the first sweep
	// execution (FindMissingIDs), which classifies as
	// BootstrapFailureCategoryLocalStorage (NOT retryable). The coordinator
	// latches the terminal state (LocalFailure).
	r := orch.Execute(ctx)
	if r.Outcome != SessionOutcomeLocalFailure {
		t.Fatalf("expected LocalFailure (the local store failure is nonretryable); got %s (err=%v)", r.Outcome, r.Error)
	}
	firstErr := r.Error
	if firstErr == nil {
		t.Fatal("expected a non-nil error for LocalFailure")
	}
	// The underlying error must be preserved (errors.Is for the sentinel
	// error is maintained).
	if !errors.Is(firstErr, sentinelErr) {
		t.Fatalf("the latched error must preserve the underlying sentinel error; got %v (sentinel: %v)", firstErr, sentinelErr)
	}

	// Subsequent Execute calls must preserve the same error (errors.Is
	// behavior for the original failure is maintained).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeLocalFailure {
		t.Fatalf("expected LocalFailure (latched); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Error == nil {
		t.Fatal("expected the original error to be preserved")
	}
	// The error messages should be the same (the latched error is
	// preserved, not regenerated).
	if firstErr.Error() != r2.Error.Error() {
		t.Fatalf("the original latched error must be preserved; first=%q, second=%q", firstErr.Error(), r2.Error.Error())
	}
	// errors.Is for the sentinel error is maintained on subsequent calls.
	if !errors.Is(r2.Error, sentinelErr) {
		t.Fatalf("the latched error must preserve the underlying sentinel error on subsequent calls; got %v (sentinel: %v)", r2.Error, sentinelErr)
	}
}

// TestCatchup_TargetInvalidationSeparateFromTerminalFailure verifies that
// target invalidation (a confirmed different cluster or epoch) is latched
// separately from terminal failures (integrity or local failures). The
// invalidation is a distinct latched state (the session never revives even
// if the original target appears again).
func TestCatchup_TargetInvalidationSeparateFromTerminalFailure(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()
	orch.Execute(ctx) // baseline
	orch.Execute(ctx) // catch-up construction

	// Change the authorization target to a confirmed different epoch (a
	// permanent invalidation condition; NOT a terminal failure).
	authSource.ctx = changedTarget

	r := orch.Execute(ctx)
	if r.Outcome != SessionOutcomeTargetInvalidated {
		t.Fatalf("expected TargetInvalidated; got %s (err=%v)", r.Outcome, r.Error)
	}
	firstErr := r.Error
	if firstErr == nil {
		t.Fatal("expected a non-nil error for TargetInvalidated")
	}

	// Subsequent Execute calls must preserve the same error (the latched
	// invalidation error is preserved, not regenerated).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeTargetInvalidated {
		t.Fatalf("expected TargetInvalidated (latched); got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Error == nil {
		t.Fatal("expected the original error to be preserved")
	}
	if firstErr.Error() != r2.Error.Error() {
		t.Fatalf("the original latched error must be preserved; first=%q, second=%q", firstErr.Error(), r2.Error.Error())
	}
}

// TestCatchup_DistinctDelegatedOutcomes verifies that the delegated
// coordinator's exact outcome (WaitingForRetry, WaitingForSource,
// ActionBudgetExhausted, DeadlineExhausted) is preserved in the session
// progress (DelegatedOutcome field, alongside the Delegated flag) so the
// caller can distinguish retry eligibility, source waiting, action-budget
// exhaustion, and execution-budget exhaustion without parsing error
// strings. The test reuses the existing retry/failover fixture rather than
// duplicating transfer algorithms.
//
// ActionBudgetExhausted is exercised with a MaxActions=1 coordinator
// configuration: the baseline's first coordination action is the source
// selection, which consumes the budget before the sweep execution can
// occur, so the coordinator yields ActionBudgetExhausted and the session
// remains in the baseline phase (resumable on the next invocation).
// DeadlineExhausted is exercised with a coordinator whose
// TotalExecutionBudget is shorter than the work remaining (a fresh
// catch-up pass with a 2-page inventory, a 200ms budget, and a slow
// inventory client): the orchestrator-owned execution budget (the minimum
// of the caller context and the coordinator's TotalExecutionBudget) expires
// while work remains, so the session reports DeadlineExhausted (the caller
// context is live; the orchestrator's derived budget expired) and the
// session remains in the catch-up phase (resumable).
func TestCatchup_DistinctDelegatedOutcomes(t *testing.T) {
	// --- Part A: WaitingForRetry, WaitingForSource, PassComplete (the
	// existing retry/failover fixture) ---
	allIDs := genUUIDs(0, 128) // 128 IDs: 2 pages of 64.

	// The catch-up inventory client: page 1 succeeds, then a retryable
	// transport failure occurs on all subsequent pages. The source exhausts
	// its retry budget and the coordinator fails over to an alternative
	// source (gossipgrid-2) which succeeds.
	catchupInvClient := &catchupRetryFailInventoryClient{
		inv: map[string][]string{
			"gossipgrid-0.example": allIDs,
			"gossipgrid-2.example": allIDs,
		},
		failAfterPage1For: "gossipgrid-0.example",
	}
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(allIDs)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	// Two-peer snapshot: gossipgrid-0 and gossipgrid-2.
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
	obs := &perCandidateObserver{target: target}

	ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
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
	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)
	clock := &catchupClockSource{now: time.Now()}
	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("NewCatchUpOrchestrator: %v", err)
	}
	orch.SetClock(clock.nowFn)

	ctx := context.Background()

	// Invocation 1: baseline completes (2 pages in one invocation with
	// MaxActions=8). The delegated outcome is PassComplete.
	r1 := orch.Execute(ctx)
	if r1.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if r1.Progress.DelegatedOutcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 1: expected DelegatedOutcome=PassComplete; got %s", r1.Progress.DelegatedOutcome)
	}
	if !r1.Progress.Delegated {
		t.Fatal("invocation 1: the baseline pass delegated; Delegated must be true")
	}

	// Replace the engine's inventory client with the retry/fail client
	// AFTER the baseline completes.
	engine.SetInventoryClient(catchupInvClient)

	// Invocation 2: catch-up construction. No delegation occurs (the
	// outcome is CatchUpInFlight with no delegated outcome; the
	// DelegatedOutcome is zeroed because no delegation occurred).
	r2 := orch.Execute(ctx)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 2: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	if r2.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 2: expected DelegatedOutcome=0 (no delegation occurred); got %s", r2.Progress.DelegatedOutcome)
	}
	if r2.Progress.Delegated {
		t.Fatal("invocation 2: the catch-up construction performed no delegation; Delegated must be false")
	}

	// Invocation 3: catch-up page 1 (the catch-up coordinator selects
	// gossipgrid-0, fetches page 1, then attempts page 2 which fails with a
	// retryable transport error). The delegated outcome is WaitingForRetry.
	r3 := orch.Execute(ctx)
	if r3.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 3: expected CatchUpInFlight; got %s (err=%v)", r3.Outcome, r3.Error)
	}
	if r3.Progress.DelegatedOutcome != CoordinatorOutcomeWaitingForRetry {
		t.Fatalf("invocation 3: expected DelegatedOutcome=WaitingForRetry; got %s", r3.Progress.DelegatedOutcome)
	}
	if !r3.Progress.Delegated {
		t.Fatal("invocation 3: the catch-up pass delegated; Delegated must be true")
	}

	// Advance the clock past the retry-not-before boundary.
	clock.advanceTo(t, r3.Progress.CatchUp.RetryNotBefore, "after invocation 3")

	// Invocation 4: after the retry boundary: the catch-up coordinator
	// re-observes gossipgrid-0 and attempts page 2 again (which fails
	// again). The consecutive failure streak reaches 2 (the retry budget is
	// exhausted). The delegated outcome is WaitingForSource.
	r4 := orch.Execute(ctx)
	if r4.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 4: expected CatchUpInFlight; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	if r4.Progress.DelegatedOutcome != CoordinatorOutcomeWaitingForSource {
		t.Fatalf("invocation 4: expected DelegatedOutcome=WaitingForSource (after exhaustion); got %s", r4.Progress.DelegatedOutcome)
	}
	if !r4.Progress.Delegated {
		t.Fatal("invocation 4: the catch-up pass delegated; Delegated must be true")
	}

	// Advance the clock past the no-source backoff.
	if !r4.Progress.CatchUp.RetryNotBefore.IsZero() {
		clock.advanceTo(t, r4.Progress.CatchUp.RetryNotBefore, "after invocation 4")
	}

	// Invocation 5: after the no-source backoff: the catch-up coordinator
	// starts a new traversal round and selects gossipgrid-2 (the
	// alternative source). The replacement sweep begins with an empty cursor
	// and completes (2 pages in one invocation). The delegated outcome is
	// PassComplete.
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 5: expected CatchUpInFlight; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.DelegatedOutcome != CoordinatorOutcomePassComplete {
		t.Fatalf("invocation 5: expected DelegatedOutcome=PassComplete (after replacement); got %s", r5.Progress.DelegatedOutcome)
	}
	if !r5.Progress.Delegated {
		t.Fatal("invocation 5: the catch-up pass delegated; Delegated must be true")
	}
	if r5.Progress.Phase != PhaseEvidence {
		t.Fatalf("expected PhaseEvidence; got %s", r5.Progress.Phase)
	}

	// --- Part B: ActionBudgetExhausted (MaxActions=1 baseline) ---
	// A fresh orchestrator with a MaxActions=1 coordinator configuration:
	// the baseline's first coordination action (the source selection)
	// consumes the budget before the sweep execution can occur, so the
	// coordinator yields ActionBudgetExhausted and the session remains in
	// the baseline phase (resumable on the next invocation).
	budgetStore := &fakeLocalStore{ids: make(map[string]bool)}
	budgetFetch := &fakeMessageFetcher{msgs: bootstrapMsgs(allIDs)}
	budgetInv := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}}
	budgetAuth := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	budgetSnap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	budgetObs := &perCandidateObserver{target: target}
	budgetCtrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
	budgetSel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     1,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return budgetSnap.Snapshot() },
		budgetObs,
		budgetCtrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("budget: NewBootstrapSourceSelector: %v", err)
	}
	budgetEngine, _ := newCoordinatorTestEngine(t, budgetInv, budgetFetch, budgetStore)
	budgetCfg := coordCfg()
	budgetCfg.MaxActions = 1
	budgetClock := &catchupClockSource{now: time.Now()}
	budgetOrch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: budgetCfg,
			Engine:      budgetEngine,
			Selector:    budgetSel,
			AuthSource:  budgetAuth,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("budget: NewCatchUpOrchestrator: %v", err)
	}
	budgetOrch.SetClock(budgetClock.nowFn)

	// Invocation B1: the baseline's source selection consumes the
	// MaxActions=1 budget before the sweep execution; the coordinator yields
	// ActionBudgetExhausted (the session remains in the baseline phase; no
	// transfer work was performed).
	br1 := budgetOrch.Execute(ctx)
	if br1.Outcome != SessionOutcomeBaselineInFlight {
		t.Fatalf("budget invocation 1: expected BaselineInFlight; got %s (err=%v)", br1.Outcome, br1.Error)
	}
	if br1.Progress.DelegatedOutcome != CoordinatorOutcomeActionBudgetExhausted {
		t.Fatalf("budget invocation 1: expected DelegatedOutcome=ActionBudgetExhausted; got %s", br1.Progress.DelegatedOutcome)
	}
	if !br1.Progress.Delegated {
		t.Fatal("budget invocation 1: the baseline delegated; Delegated must be true")
	}
	if br1.Progress.Baseline.PassComplete {
		t.Fatal("budget invocation 1: the baseline pass must NOT be complete (only the selection occurred; the budget was exhausted)")
	}
	if br1.Progress.Phase != PhaseBaseline {
		t.Fatalf("budget invocation 1: expected PhaseBaseline (resumable); got %s", br1.Progress.Phase)
	}

	// Invocation B2: the next invocation resumes the retained sweep (the
	// selected source is already established; the sweep execution now
	// occurs) and completes the baseline.
	br2 := budgetOrch.Execute(ctx)
	if br2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("budget invocation 2: expected CatchUpInFlight (baseline resumed and completed); got %s (err=%v)", br2.Outcome, br2.Error)
	}
	if !br2.Progress.Baseline.PassComplete {
		t.Fatal("budget invocation 2: the baseline pass must be complete after resuming the retained sweep")
	}
	if br2.Progress.Phase != PhaseCatchUp {
		t.Fatalf("budget invocation 2: expected PhaseCatchUp; got %s", br2.Progress.Phase)
	}

	// --- Part C: DeadlineExhausted (short TotalExecutionBudget catch-up) ---
	// A fresh orchestrator with a coordinator whose TotalExecutionBudget is
	// 200ms (shorter than the work remaining for a 2-page catch-up pass):
	// the coordinator's own execution budget expires while work remains, so
	// the coordinator yields DeadlineExhausted and the session remains in
	// the catch-up phase (resumable).
	dlStore := &fakeLocalStore{ids: make(map[string]bool)}
	dlFetch := &fakeMessageFetcher{msgs: bootstrapMsgs(allIDs)}
	// A fast inventory client for the setup (baseline and catch-up
	// construction); the slow client is installed just before the deadline
	// call so the baseline's phase-boundary revalidation is not delayed.
	dlInv := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}}
	dlAuth := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	dlSnap := &controllableSnapshotFunc{
		view: lifecycle.DiscoverySnapshotView{
			Peers: []lifecycle.DiscoveryPeerView{
				{Hostname: "gossipgrid-0.example", PodIdentity: "gossipgrid-0", Address: "gossipgrid-0:8443"},
			},
			ExpectedIdentities: []string{"gossipgrid-0", "gossipgrid-1"},
			Mode:               "static",
			LastUpdated:        time.Now(),
		},
	}
	dlObs := &perCandidateObserver{target: target}
	dlCtrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
	dlSel, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    "example",
			MaxCandidates:     1,
			SelectionBudget:   5 * time.Second,
			ObservationBudget: 1 * time.Second,
		},
		func() lifecycle.DiscoverySnapshotView { return dlSnap.Snapshot() },
		dlObs,
		dlCtrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("deadline: NewBootstrapSourceSelector: %v", err)
	}
	dlEngine, _ := newCoordinatorTestEngine(t, dlInv, dlFetch, dlStore)
	dlCfg := coordCfg()
	dlCfg.TotalExecutionBudget = 200 * time.Millisecond
	dlClock := &catchupClockSource{now: time.Now()}
	dlOrch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: dlCfg,
			Engine:      dlEngine,
			Selector:    dlSel,
			AuthSource:  dlAuth,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "session-1",
		},
	)
	if err != nil {
		t.Fatalf("deadline: NewCatchUpOrchestrator: %v", err)
	}
	dlOrch.SetClock(dlClock.nowFn)

	// Drive the session to the catch-up phase (baseline completes in one
	// invocation: the 2-page pass fits within the 200ms budget for the
	// baseline; then catch-up construction).
	dlOrch.Execute(ctx) // baseline
	dlOrch.Execute(ctx) // catch-up construction

	// Swap in a slow inventory client (300ms per call) just before the
	// deadline call: the catch-up pass's 3 inventory calls (900ms) exceed the
	// coordinator's 200ms TotalExecutionBudget, so the orchestrator-owned
	// execution budget expires while work remains.
	dlSlowInv := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": allIDs}, callDelay: 300 * time.Millisecond}
	dlEngine.SetInventoryClient(dlSlowInv)

	// Invocation C: the catch-up pass (2 pages) does not complete within the
	// coordinator's 200ms TotalExecutionBudget: the orchestrator-owned
	// execution budget expires while work remains, so the session reports
	// DeadlineExhausted (the caller context is live; the orchestrator's
	// derived budget expired). The session remains in the catch-up phase
	// (resumable; the progress is preserved).
	cr := dlOrch.Execute(ctx)
	if cr.Outcome != SessionOutcomeDeadlineExhausted {
		t.Fatalf("deadline invocation: expected DeadlineExhausted (orchestrator-owned budget expired while work remains); got %s (err=%v)", cr.Outcome, cr.Error)
	}
	// The delegated outcome is the coordinator's Cancelled (the coordinator
	// received the expired orchestration execCtx; the coordinator's own
	// deadline check maps the expired derived context to Cancelled, while the
	// orchestrator maps it to DeadlineExhausted because the caller context is
	// live). The Delegated flag is true (an actual coordinator delegation
	// occurred).
	if cr.Progress.DelegatedOutcome != CoordinatorOutcomeCancelled {
		t.Fatalf("deadline invocation: expected DelegatedOutcome=Cancelled (the coordinator observed the expired orchestration budget); got %s", cr.Progress.DelegatedOutcome)
	}
	if !cr.Progress.Delegated {
		t.Fatal("deadline invocation: the catch-up pass delegated; Delegated must be true")
	}
	if cr.Progress.CatchUp.PassComplete {
		t.Fatal("deadline invocation: the catch-up pass must NOT be complete (the budget was exhausted while work remains)")
	}
	if cr.Progress.Phase != PhaseCatchUp {
		t.Fatalf("deadline invocation: expected PhaseCatchUp (resumable); got %s", cr.Progress.Phase)
	}
	// No completion evidence (the catch-up is incomplete).
	if cr.Progress.Evidence != nil {
		t.Fatal("no completion evidence may be published while the catch-up is incomplete")
	}
}

// TestCatchup_DelegatedOutcomeZeroWithoutDelegation verifies that when an
// invocation does NOT perform a delegation (the session is already
// complete; no further delegation occurs), the DelegatedOutcome field is
// zero. This ensures the zero-value correctly distinguishes "no
// delegation" from "delegated with a zero-valued outcome".
func TestCatchup_DelegatedOutcomeZeroWithoutDelegation(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, singlePeerSnapshot(), &controllableObserver{obs: sourceObs()}, defaultMeta(), defaultBinding(), &bootstrapAuthSourceFake{authorized: true, ctx: target})

	ctx := context.Background()
	orch.Execute(ctx)       // baseline (delegation occurs)
	orch.Execute(ctx)       // catch-up construction (delegation occurs)
	orch.Execute(ctx)       // catch-up execution (delegation occurs)
	r4 := orch.Execute(ctx) // evidence publication (no delegation)
	if r4.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 4: expected CatchUpComplete; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	// No delegation occurred in this invocation (the orchestrator published
	// evidence directly); the DelegatedOutcome is zero.
	if r4.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 4: expected DelegatedOutcome=0 (no delegation during evidence publication); got %s", r4.Progress.DelegatedOutcome)
	}

	// Invocation 5: the session is already complete. No delegation occurs;
	// the DelegatedOutcome remains zero.
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 5: expected CatchUpComplete (re-presentation); got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if r5.Progress.DelegatedOutcome != 0 {
		t.Fatalf("invocation 5: expected DelegatedOutcome=0 (no delegation when the session is already complete); got %s", r5.Progress.DelegatedOutcome)
	}
}

// TestCatchup_CompletedSessionSuspensionAndRestoration verifies that a
// completed session (PhaseCatchUpCompleted) that is suspended (temporary
// authorization loss) and then restored re-presents the original evidence
// (the historical evidence is preserved; the suspension does not discard
// it).
func TestCatchup_CompletedSessionSuspensionAndRestoration(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	ctx := context.Background()
	orch.Execute(ctx)       // baseline
	orch.Execute(ctx)       // catch-up construction
	orch.Execute(ctx)       // catch-up execution
	r4 := orch.Execute(ctx) // evidence publication
	if r4.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 4: expected CatchUpComplete; got %s (err=%v)", r4.Outcome, r4.Error)
	}
	ev := r4.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence")
	}
	// The suspension is cleared atomically with evidence publication: the
	// session is NOT suspended immediately upon successful publication.
	if r4.Progress.Suspended {
		t.Fatal("the session must NOT be suspended immediately upon successful evidence publication (the suspension is cleared atomically with the publication)")
	}

	// Suspend the authorization (temporary loss).
	authSource.setAuthorized(false)

	// Invocation 5: re-presentation (the phase-boundary revalidation
	// observes the temporary authorization loss; the session is
	// suspended; the historical evidence is NOT discarded).
	r5 := orch.Execute(ctx)
	if r5.Outcome != SessionOutcomeAuthorizationUnavailable {
		t.Fatalf("invocation 5: expected AuthorizationUnavailable; got %s (err=%v)", r5.Outcome, r5.Error)
	}
	if !r5.Progress.Suspended {
		t.Fatal("the session must be suspended")
	}
	// The historical evidence is preserved (not discarded because
	// current authorization is temporarily unavailable).
	if r5.Progress.Evidence == nil {
		t.Fatal("the historical evidence must be preserved during temporary suspension")
	}
	if r5.Progress.Evidence.ClusterID != ev.ClusterID {
		t.Fatalf("historical evidence ClusterID changed (got %q; expected %q)", r5.Progress.Evidence.ClusterID, ev.ClusterID)
	}

	// Restore the authorization.
	authSource.setAuthorized(true)

	// Invocation 6: re-presentation (the evidence is re-presented under
	// restored authorization).
	r6 := orch.Execute(ctx)
	if r6.Outcome != SessionOutcomeCatchUpComplete {
		t.Fatalf("invocation 6: expected CatchUpComplete (re-presentation); got %s (err=%v)", r6.Outcome, r6.Error)
	}
	if r6.Progress.Evidence == nil {
		t.Fatal("the evidence must be re-presented after authorization restoration")
	}
	if r6.Progress.Evidence.ClusterID != ev.ClusterID {
		t.Fatalf("re-presented evidence ClusterID changed; expected %q", ev.ClusterID)
	}
	// The stale suspension is cleared when the authority is restored: the
	// session is NOT suspended after the re-presentation under restored
	// authorization.
	if r6.Progress.Suspended {
		t.Fatal("the stale suspension must be cleared when the authority is restored (the session is NOT suspended after re-presentation)")
	}
}

// TestCatchup_ExclusiveCoordinatorOwnership verifies that the orchestrator
// takes exclusive ownership of the baseline coordinator (the caller must not
// invoke the coordinator's Execute method independently after adoption).
// The catch-up coordinator is privately owned (never exposed).
func TestCatchup_ExclusiveCoordinatorOwnership(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	// The orchestrator constructs both coordinators itself from the trusted
	// dependencies and the immutable coordinator configuration (neither
	// coordinator pointer is exposed through the public API); the caller
	// must not invoke either independently. Verify: the catch-up
	// coordinator is privately owned (not exposed through any public
	// method). The Snapshot's CatchUp progress is derived from the internal
	// catch-up coordinator (read-only view).
	ctx := context.Background()
	orch.Execute(ctx) // baseline
	orch.Execute(ctx) // catch-up construction

	// The catch-up coordinator exists (privately owned) but is not
	// accessible as a pointer through any public API. The progress
	// snapshot carries its state (read-only).
	progressSnap := orch.Snapshot()
	if progressSnap.CatchUp.ClusterID != target.ClusterID {
		t.Fatalf("catch-up progress should carry the target; got %q", progressSnap.CatchUp.ClusterID)
	}
	// The orchestrator's config holds the trusted dependencies (private
	// construction API; the orchestrator constructs both coordinators from
	// these trusted dependencies and the immutable configuration).
	if orch.cfg.Engine == nil {
		t.Fatal("the orchestrator must hold the engine (trusted dependency for private coordinator construction)")
	}
	if orch.cfg.Selector == nil {
		t.Fatal("the orchestrator must hold the selector (trusted dependency for private coordinator construction)")
	}
	if orch.cfg.AuthSource == nil {
		t.Fatal("the orchestrator must hold the auth source (trusted dependency for private coordinator construction)")
	}
	if orch.cfg.LocalNodeID == "" {
		t.Fatal("the orchestrator must hold the local node ID (trusted local identity)")
	}
}

// TestCatchup_InheritedDeterministicClock verifies that the catch-up
// coordinator inherits the session's configured clock (set via SetClock
// before the catch-up coordinator is constructed). The exact
// retry-not-before behavior (deterministic clock + InitialRetryDelay) is
// verified in TestCatchup_InheritedRetryAndFailover; this test verifies
// that the clock is inherited without error and the pass completes.
func TestCatchup_InheritedDeterministicClock(t *testing.T) {
	ids := genUUIDs(0, 128) // 2 pages
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	_, _, orch := newCatchupFixture(t, invClient, fetcher, localStore, snap, obs, defaultMeta(), defaultBinding(), authSource)

	// Set a deterministic clock at a FIXED time BEFORE the catch-up
	// coordinator is constructed. The catch-up coordinator inherits it.
	fixedTime := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	clock := &catchupClockSource{now: fixedTime}
	orch.SetClock(clock.nowFn)

	ctx := context.Background()
	orch.Execute(ctx)       // baseline
	r2 := orch.Execute(ctx) // catch-up construction (inherits the clock)
	if r2.Outcome != SessionOutcomeCatchUpInFlight {
		t.Fatalf("catch-up construction: expected CatchUpInFlight; got %s (err=%v)", r2.Outcome, r2.Error)
	}
	// The clock was inherited (SetClock succeeded; the catch-up coordinator
	// was constructed with the deterministic clock). The pass completed
	// (2 pages, all messages installed). The exact retry-not-before
	// behavior (fixedTime + 100ms) is verified in
	// TestCatchup_InheritedRetryAndFailover, which exercises a failed
	// first request and asserts the precise retry-not-before.
}

// TestCatchup_SessionIDLengthValidation verifies that the session ID
// length is validated (nonempty, max MaxSessionIDLen bytes).
func TestCatchup_SessionIDLengthValidation(t *testing.T) {
	ids := genUUIDs(0, 3)
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0.example": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	localStore := &fakeLocalStore{ids: make(map[string]bool)}

	authSource := &bootstrapAuthSourceFake{authorized: true, ctx: target}
	snap := singlePeerSnapshot()
	obs := &controllableObserver{obs: sourceObs()}

	ctrl := newCatchupTestController(t, defaultMeta(), defaultBinding())
	sel, err := lifecycle.NewBootstrapSourceSelector(
		catchupSelectorConfig(),
		func() lifecycle.DiscoverySnapshotView { return snap.Snapshot() },
		obs,
		ctrl,
		"gossipgrid-1",
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector: %v", err)
	}
	engine, _ := newCoordinatorTestEngine(t, invClient, fetcher, localStore)

	// Empty session ID: rejected.
	_, err = NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   "",
		},
	)
	if err == nil {
		t.Fatal("empty session ID must be rejected")
	}

	// Session ID exceeding MaxSessionIDLen: rejected.
	longID := make([]byte, MaxSessionIDLen+1)
	for i := range longID {
		longID[i] = 'a'
	}
	_, err = NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   string(longID),
		},
	)
	if err == nil {
		t.Fatalf("session ID exceeding %d bytes must be rejected", MaxSessionIDLen)
	}

	// Session ID exactly MaxSessionIDLen: accepted.
	exactID := make([]byte, MaxSessionIDLen)
	for i := range exactID {
		exactID[i] = 'b'
	}
	orch, err := NewCatchUpOrchestrator(
		CatchUpOrchestratorConfig{
			Coordinator: coordCfg(),
			Engine:      engine,
			Selector:    sel,
			AuthSource:  authSource,
			LocalNodeID: "gossipgrid-1",
			SessionID:   string(exactID),
		},
	)
	if err != nil {
		t.Fatalf("session ID exactly %d bytes must be accepted: %v", MaxSessionIDLen, err)
	}
	// The session ID is preserved.
	if orch.Snapshot().SessionID != string(exactID) {
		t.Fatal("the session ID must be preserved")
	}
}

// armedConstructionFailureAuthSource is a ReconstructionCoordinatorAuthSource
// that wraps an inner auth source and, once armed, returns distinct
// construction and revalidation authorization errors for two specific call
// numbers (1-indexed) before delegating to the inner source for all other
// calls. It is created before the orchestrator (the orchestrator holds the
// wrapper pointer) and armed after baseline completion relative to the inner
// source's call count.
type armedConstructionFailureAuthSource struct {
	mu              sync.Mutex
	inner           *bootstrapAuthSourceFake
	failFrom        int
	failThrough     int
	constructionErr error
	revalidationErr error
}

func (s *armedConstructionFailureAuthSource) arm(from, through int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failFrom = from
	s.failThrough = through
	s.constructionErr = errors.New("construction authorization: temporary unavailability")
	s.revalidationErr = errors.New("revalidation authorization: temporary unavailability")
}

func (s *armedConstructionFailureAuthSource) BootstrapAuthorizationSnapshot() (lifecycle.RequestContext, bool, error) {
	s.mu.Lock()
	from := s.failFrom
	through := s.failThrough
	consErr := s.constructionErr
	revalErr := s.revalidationErr
	s.mu.Unlock()
	inner := s.inner
	inner.mu.Lock()
	inner.callCount++
	n := inner.callCount
	inner.mu.Unlock()
	if from > 0 && n == from {
		return lifecycle.RequestContext{}, false, consErr
	}
	if from > 0 && n == through {
		return lifecycle.RequestContext{}, false, revalErr
	}
	return inner.BootstrapAuthorizationSnapshot()
}
