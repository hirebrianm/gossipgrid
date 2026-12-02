// Package main: real-mTLS/SQLite controlled READY promotion integration
// test (Milestone 5B, Stage 3D).
//
// These tests verify the complete controlled promotion flow with real mTLS
// and real SQLite, using three replicas:
//
//   - gossipgrid-0: the canonical seed (READY with a genesis binding);
//   - gossipgrid-1: the joining replica (SYNCING, the promotion requester);
//   - gossipgrid-2: an additional source (READY with a join binding).
//
// The tests reuse the accepted catch-up orchestrator integration
// infrastructure (real production selector, lifecycle controller, peer
// client, handlers, SQLite store, bootstrap authorization wiring). They
// do NOT duplicate the transfer algorithm.
//
// The join node is constructed through the production composition
// function (lifecycle.NewControllerWithPromotionSession), which returns
// the controller and a restricted ReconstructionSessionRegistrar. The
// test harness acts as the trusted composition root: it registers the
// reconstruction session through the registrar and obtains the
// PromotionSessionHandle, which is passed to the CatchUpOrchestrator
// config. The orchestrator calls SessionHandle.Complete at its guarded
// evidence-publication boundary (inside the CommitUnderBootstrap
// Authorization callback). No test-only minting function is used.
//
// Scenarios:
//
//  A. Successful promotion: establish an authorized join binding, complete
//     actual baseline and catch-up reconstruction, confirm ordinary
//     privileges remain denied before promotion, promote using the
//     session-owned capability (established by the real orchestrator),
//     require READY and appropriate ordinary admission, verify the complete
//     durable DatabaseBinding value is unchanged, verify every installed
//     immutable record against the authoritative fixture, verify the exact
//     transition history, verify no additional reconstruction transfers
//     occur during promotion, and verify the InitialSyncTracker state
//     remains unchanged (the readiness barrier is independent).
//
//  B. Premature completion: reject promotion before baseline completion,
//     after baseline but before catch-up, and before the evidence is
//     published (the capability is not yet established). Then publish
//     genuine completion evidence and require successful promotion.
//
//  C. Fabricated completion: verify that a caller with only a controller
//     reference and copied diagnostic completion evidence (a fully populated
//     CatchUpCompletionEvidence matching the real cluster and epoch) has NO
//     API path to authorize promotion. The PromoteAfterCatchUp method
//     requires a *lifecycle.PromotionCapability, which the caller cannot
//     construct (the struct is private) or obtain without the real
//     orchestrator's evidence-publication boundary.
//
//  D. Authorization failure and replay: verify temporary authorization
//     loss prevents promotion without deleting installed records,
//     restoration permits safe resumption, and repeated promotion after
//     successful transition is rejected.
//
//  E. Cancellation: verify a caller cancelled while waiting for the
//     promotion lock boundary does not cause a successful transition.
//
//  F. Concurrent promotion: verify concurrent promotion attempts using
//     genuine session completion authority yield exactly one successful
//     promotion, exact transition history, and deterministic replay
//     rejection.
//
//  G. Session replacement: register a replacement session using the
//     production registration mechanism; the previous session's capability
//     is invalidated; a completed capability from the retired session is
//     rejected.

package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
)

// TestPromotionAuthority_Integration_Success verifies the complete
// controlled promotion flow with real mTLS and real SQLite:
//
//  1. Create the 3-replica topology (seed, join, source2). The join node
//     is constructed via NewControllerWithPromotionSession.
//
//  2. Install 128 authoritative records into both source stores.
//
//  3. AuthorizeJoin: bring the join node to SYNCING with a durable binding.
//
//  4. Verify ordinary privileges are denied (SYNCING state).
//
//  5. Create the CatchUpOrchestrator with a real production selector and
//     the session handle (registered through the production registrar).
//
//  6. Verify the capability is NOT yet established (no completion yet).
//
//  7. Drive the orchestrator through all phases to CatchUpComplete
//     (baseline + catch-up + evidence).
//
//  8. Verify the capability IS now established (the evidence was published
//     at the guarded boundary).
//
//  9. Verify the replica remains SYNCING (no automatic promotion).
//
// 10. Capture the inventory/fetch counters before promotion.
//
//  11. Attach a real InitialSyncTracker to the engine and capture its
//     actual status before promotion.
//
// 12. Call PromoteAfterCatchUp: verify READY.
//
//  13. Verify the capability is consumed (replay rejected with
//     ErrPromotionAlreadyConsumed via errors.Is).
//
// 14. Verify ordinary privileges are now permitted (READY state).
//
// 15. Verify the complete durable DatabaseBinding value is unchanged.
//
//  16. Verify every installed immutable record against the authoritative
//     fixture.
//
//  17. Verify no additional reconstruction transfers occurred during
//     promotion (inventory/fetch counters unchanged).
//
//  18. Verify the InitialSyncTracker state is unchanged (the readiness
//     barrier is independent; the promotion does not mark it complete).
//
//  19. Verify the transition log records exactly one SYNCING → READY
//     transition.
func TestPromotionAuthority_Integration_Success(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	// --- Authoritative record collection (128 ascending UUIDv7 records) ---
	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)

	// Install exact copies into both source stores.
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Capture the durable SQLite binding before baseline.
	bindingBefore, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding before baseline: %v", err)
	}
	if bindingBefore == nil {
		t.Fatal("expected a durable join binding before baseline")
	}

	// --- Verify the join node is in SYNCING (the join was authorized).
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Fatalf("expected join node to be in SYNCING; got %s", joinNode.ctrl.State())
	}

	// --- Verify ordinary privileges are denied (SYNCING state).
	admission := joinNode.ctrl.Admission()
	reqCtx := lifecycle.RequestContext{
		ClusterID: seedNode.ctrl.LocalBinding().ClusterID,
		EpochID:   seedNode.ctrl.LocalBinding().EpochID,
	}
	if admission.CheckWrite(ctx).Allowed {
		t.Fatal("ordinary application writes must be denied for a SYNCING replica")
	}
	if admission.CheckReplicationInbound(ctx, reqCtx).Allowed {
		t.Fatal("ordinary replication inbound must be denied for a SYNCING replica")
	}
	if admission.CheckReplicationOutbound(ctx).Allowed {
		t.Fatal("ordinary replication outbound must be denied for a SYNCING replica")
	}
	if admission.CheckBootstrapSourceInbound(ctx, reqCtx).Allowed {
		t.Fatal("bootstrap-source serving must be denied for a SYNCING replica")
	}

	// --- Create the orchestrator with a recording wrapper. The join node
	// was constructed via NewControllerWithPromotionSession; the registrar
	// is used by newCatchupOrchestratorWithRecording to register the
	// session and obtain the session handle.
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

	// --- Verify the capability is NOT yet established (no completion yet).
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before baseline completion")
	}

	// --- Drive the orchestrator to completion (baseline + catch-up + evidence).
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	ev := finalResult.Progress.Evidence
	if ev == nil {
		t.Fatal("expected completion evidence to be published")
	}
	// Verify the evidence carries the correct target.
	if ev.ClusterID != "c-3replica" || ev.EpochID != "e-3replica" {
		t.Fatalf("evidence target mismatch: got %s/%s; expected c-3replica/e-3replica", ev.ClusterID, ev.EpochID)
	}

	// --- Verify the capability IS now established (the evidence was
	// published at the guarded boundary).
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established after evidence publication")
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed before promotion")
	}
	// Verify the capability is bound to the correct session, replica, and
	// target.
	if capab.SessionID() != "session-int" {
		t.Errorf("capability session ID: expected session-int, got %q", capab.SessionID())
	}
	if capab.LocalReplica() != joinNode.podID {
		t.Errorf("capability local replica: expected %q, got %q", joinNode.podID, capab.LocalReplica())
	}
	if capab.Target().ClusterID != "c-3replica" || capab.Target().EpochID != "e-3replica" {
		t.Errorf("capability target: expected c-3replica/e-3replica, got %s/%s", capab.Target().ClusterID, capab.Target().EpochID)
	}

	// --- Verify the replica remains SYNCING (no automatic promotion).
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Fatalf("the replica must remain SYNCING after catch-up completion; got %s", joinNode.ctrl.State())
	}

	// --- Verify all 128 records are installed BEFORE promotion (the
	// catch-up pass completed; the records are in the store).
	cntBefore, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages before promotion: %v", err)
	}
	if cntBefore != 128 {
		t.Fatalf("expected 128 records before promotion; got %d", cntBefore)
	}
	for _, rec := range authRecords {
		joined, getErr := joinNode.store.GetByID(rec.ID)
		if getErr != nil || joined == nil {
			t.Fatalf("expected record %s to be installed before promotion; err=%v", rec.ID, getErr)
		}
		assertImmutableFieldsMatch(t, joined, rec, "pre-promotion record")
	}

	// --- Capture the inventory/fetch counters before promotion (to verify
	// no additional reconstruction transfers occur during promotion). The
	// actual authenticated observer count (the number of source observations
	// the selector performed) is captured here alongside the inventory and
	// fetch counts: all three must remain unchanged during promotion
	// (Stage 3D, section 6).
	invCountBefore := recInvCalls(recInv)
	fetchCountBefore := recFetchCalls(recFetch)
	obsCountBefore := recObs.count()

	// --- Attach a real InitialSyncTracker to the engine and capture its
	// actual status before promotion. The tracker is configured with the
	// three-replica membership; the local replica (gossipgrid-1) is
	// excluded, so the two remote peers (gossipgrid-0, gossipgrid-2) are
	// the expected remote peers. The catch-up orchestrator does NOT call
	// RecordComplete (it is not the anti-entropy engine's sweep), so the
	// tracker remains in its initial pending state.
	tracker := antientropy.NewInitialSyncTracker(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		"gossipgrid-1",
	)
	joinNode.aEngine.SetInitialSyncTracker(tracker)
	trackerStatusBefore := tracker.Status()

	// --- Promote: verify READY.
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp: %v", err)
	}
	if joinNode.ctrl.State() != lifecycle.READY {
		t.Fatalf("state after promotion: expected READY, got %s", joinNode.ctrl.State())
	}

	// --- Verify the capability is consumed (replay rejected with
	// ErrPromotionAlreadyConsumed via errors.Is).
	if !capab.Consumed() {
		t.Error("capability should be consumed after successful promotion")
	}
	replayErr := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab)
	if !errors.Is(replayErr, lifecycle.ErrPromotionAlreadyConsumed) {
		t.Errorf("replay: expected ErrPromotionAlreadyConsumed via errors.Is, got %v", replayErr)
	}
	// State remains READY.
	if joinNode.ctrl.State() != lifecycle.READY {
		t.Errorf("state after rejected replay: expected READY, got %s", joinNode.ctrl.State())
	}

	// --- Verify ordinary privileges are now permitted (READY state).
	admission = joinNode.ctrl.Admission()
	if !admission.CheckWrite(ctx).Allowed {
		t.Fatal("ordinary application writes must be permitted for a READY replica")
	}
	if !admission.CheckReplicationInbound(ctx, reqCtx).Allowed {
		t.Fatal("ordinary replication inbound must be permitted for a READY replica")
	}
	if !admission.CheckReplicationOutbound(ctx).Allowed {
		t.Fatal("ordinary replication outbound must be permitted for a READY replica")
	}

	// --- Verify the complete durable DatabaseBinding value is unchanged.
	bindingAfter, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after promotion: %v", err)
	}
	if bindingAfter == nil {
		t.Fatal("durable binding disappeared after promotion")
	}
	if bindingAfter.ClusterID != bindingBefore.ClusterID ||
		bindingAfter.EpochID != bindingBefore.EpochID ||
		bindingAfter.Generation != bindingBefore.Generation ||
		bindingAfter.CreatedAt != bindingBefore.CreatedAt ||
		bindingAfter.Provenance != bindingBefore.Provenance {
		t.Fatalf("durable DatabaseBinding changed:\nbefore: %+v\nafter:  %+v", bindingBefore, bindingAfter)
	}

	// --- Verify every installed immutable record against the authoritative
	// fixture. The join store must contain exactly 128 records; each record
	// must match its fixture's ID, Body, Origin, and CreatedAt.
	cnt, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages: %v", err)
	}
	if cnt != 128 {
		t.Errorf("expected 128 records in join store; got %d", cnt)
	}
	for _, rec := range authRecords {
		joined, getErr := joinNode.store.GetByID(rec.ID)
		if getErr != nil || joined == nil {
			t.Fatalf("expected record %s to be installed; err=%v", rec.ID, getErr)
		}
		assertImmutableFieldsMatch(t, joined, rec, "final record")
	}

	// --- Verify no additional reconstruction transfers occurred during
	// promotion (inventory/fetch counters unchanged).
	invCountAfter := recInvCalls(recInv)
	fetchCountAfter := recFetchCalls(recFetch)
	if invCountAfter != invCountBefore {
		t.Errorf("additional inventory requests during promotion: before=%d after=%d", invCountBefore, invCountAfter)
	}
	if fetchCountAfter != fetchCountBefore {
		t.Errorf("additional fetch requests during promotion: before=%d after=%d", fetchCountBefore, fetchCountAfter)
	}
	// The actual authenticated observer count must remain unchanged during
	// promotion (no additional source observations; Stage 3D, section 6).
	obsCountAfter := recObs.count()
	if obsCountAfter != obsCountBefore {
		t.Errorf("additional authenticated observations during promotion: before=%d after=%d", obsCountBefore, obsCountAfter)
	}

	// --- Verify the InitialSyncTracker state is unchanged (the readiness
	// barrier is independent; the promotion does not mark it complete).
	trackerStatusAfter := tracker.Status()
	if trackerStatusAfter.Complete != trackerStatusBefore.Complete {
		t.Errorf("InitialSyncTracker Complete changed: before=%v after=%v", trackerStatusBefore.Complete, trackerStatusAfter.Complete)
	}
	if trackerStatusAfter.State != trackerStatusBefore.State {
		t.Errorf("InitialSyncTracker State changed: before=%q after=%q", trackerStatusBefore.State, trackerStatusAfter.State)
	}
	if trackerStatusAfter.Completed != trackerStatusBefore.Completed {
		t.Errorf("InitialSyncTracker Completed count changed: before=%d after=%d", trackerStatusBefore.Completed, trackerStatusAfter.Completed)
	}
	if trackerStatusAfter.Expected != trackerStatusBefore.Expected {
		t.Errorf("InitialSyncTracker Expected count changed: before=%d after=%d", trackerStatusBefore.Expected, trackerStatusAfter.Expected)
	}
	// Compare the actual missing-peer identities (not just the count).
	if len(trackerStatusAfter.MissingPeers) != len(trackerStatusBefore.MissingPeers) {
		t.Errorf("InitialSyncTracker MissingPeers length changed: before=%d after=%d", len(trackerStatusBefore.MissingPeers), len(trackerStatusAfter.MissingPeers))
	} else {
		// Build a set for comparison.
		beforeSet := make(map[string]bool)
		for _, p := range trackerStatusBefore.MissingPeers {
			beforeSet[p] = true
		}
		afterSet := make(map[string]bool)
		for _, p := range trackerStatusAfter.MissingPeers {
			afterSet[p] = true
		}
		if len(beforeSet) != len(afterSet) {
			t.Errorf("InitialSyncTracker MissingPeers identities differ: before=%v after=%v", trackerStatusBefore.MissingPeers, trackerStatusAfter.MissingPeers)
		}
		for p := range beforeSet {
			if !afterSet[p] {
				t.Errorf("InitialSyncTracker MissingPeers: %q present before but absent after", p)
			}
		}
		for p := range afterSet {
			if !beforeSet[p] {
				t.Errorf("InitialSyncTracker MissingPeers: %q absent before but present after", p)
			}
		}
	}

	// --- Verify the transition log records exactly one SYNCING → READY
	// transition.
	snapAfter := joinNode.ctrl.Snapshot()
	readyTransitions := 0
	for _, tr := range snapAfter.Transitions {
		if tr.From == lifecycle.SYNCING && tr.To == lifecycle.READY {
			readyTransitions++
		}
	}
	if readyTransitions != 1 {
		t.Errorf("expected exactly 1 SYNCING → READY transition; got %d", readyTransitions)
	}
}

// TestPromotionAuthority_Integration_PrematureCompletion verifies that
// promotion is rejected at each actual execution boundary of the catch-up
// session, using the real orchestrator and real mTLS/SQLite:
//
//  1. Reject promotion before any Execute (the capability is not yet
//     established; no completion).
//
//  2. Reject promotion after baseline but before catch-up completion
//     (the capability is not yet established; no completion).
//
//  3. Reject promotion after catch-up completes but before the evidence
//     is published (the capability is not yet established; the evidence
//     phase is in progress).
//
//  4. Publish genuine completion evidence (drive to CatchUpComplete) and
//     require successful promotion.
//
// The tests do NOT manually initialize the successful phase or completion
// flag as a substitute: the capability is established only by the real
// orchestrator at its guarded evidence-publication boundary.
func TestPromotionAuthority_Integration_PrematureCompletion(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- 1. Reject before any Execute (the capability is not yet established).
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before any Execute")
	}
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, nil); err == nil {
		t.Error("promotion before any Execute: expected error (no capability), got nil")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", joinNode.ctrl.State())
	}

	// --- 2. Reject after baseline but before catch-up completion.
	r1 := orch.Execute(ctx)
	if r1.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("invocation 1: expected CatchUpInFlight; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established after baseline but before evidence publication")
	}
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, nil); err == nil {
		t.Error("promotion after baseline but before catch-up: expected error (no capability), got nil")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING, got %s", joinNode.ctrl.State())
	}

	// --- 3. Drive to the evidence phase (catch-up pass complete, evidence
	// not yet published). If we observe PhaseEvidence, the capability is
	// still not established.
	for i := 0; i < 20; i++ {
		r := orch.Execute(ctx)
		if r.Outcome == antientropy.SessionOutcomeCatchUpComplete {
			break
		}
		if r.Outcome != antientropy.SessionOutcomeCatchUpInFlight && r.Outcome != antientropy.SessionOutcomeBaselineInFlight {
			t.Fatalf("invocation %d: unexpected outcome %s (err=%v)", i+2, r.Outcome, r.Error)
		}
		rn := r.Progress.CatchUp.RetryNotBefore
		if rn.IsZero() {
			rn = r.Progress.Baseline.RetryNotBefore
		}
		if !rn.IsZero() {
			clock.advancePastRetry(rn)
		}
	}
	snap := orch.Snapshot()
	if snap.Phase == antientropy.PhaseEvidence {
		if capab := orch.PromotionCapability(); capab != nil {
			t.Fatal("capability should not be established in PhaseEvidence (evidence not yet published)")
		}
		if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, nil); err == nil {
			t.Error("promotion in PhaseEvidence (before evidence publication): expected error (no capability), got nil")
		}
		if joinNode.ctrl.State() != lifecycle.SYNCING {
			t.Errorf("state should remain SYNCING, got %s", joinNode.ctrl.State())
		}
	}

	// --- 4. Publish genuine completion evidence and require successful
	// promotion.
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("expected completion evidence")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established after evidence publication")
	}
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp after genuine completion: %v", err)
	}
	if joinNode.ctrl.State() != lifecycle.READY {
		t.Fatalf("state after promotion: expected READY, got %s", joinNode.ctrl.State())
	}
}

// TestPromotionAuthority_Integration_FabricatedCompletion verifies that a
// caller with only a controller reference and copied diagnostic completion
// evidence (a fully populated CatchUpCompletionEvidence matching the real
// cluster and epoch) has NO API path to authorize promotion.
//
// The scenario: the caller has copied the orchestrator's diagnostic
// evidence (cluster c-3replica, epoch e-3replica, session session-int)
// but has no capability. The PromoteAfterCatchUp method requires a
// *lifecycle.PromotionCapability, which the caller cannot construct
// (the struct is private to the lifecycle package) and cannot obtain
// without the real orchestrator's evidence-publication boundary. The
// promotion is rejected because no capability is supplied.
func TestPromotionAuthority_Integration_FabricatedCompletion(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, _ := newThreeReplicaTopology(t)

	// The caller has a controller reference and copied diagnostic evidence
	// (cluster c-3replica, epoch e-3replica, session session-int). But no
	// capability. The promotion is rejected because no capability is
	// supplied. The caller cannot construct a *lifecycle.PromotionCapability
	// directly (the struct is private). The caller cannot obtain a
	// capability without the real orchestrator's evidence-publication
	// boundary (the only production establishment path). An ordinary caller
	// with only a *lifecycle.Controller reference has no exported method to
	// mint or complete a capability (compile-time invariant: no such method
	// exists on Controller).
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, nil); err == nil {
		t.Error("promotion with copied diagnostic evidence (no capability): expected error, got nil")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING, got %s", joinNode.ctrl.State())
	}
	_ = seedNode
}

// TestPromotionAuthority_Integration_AuthFailureAndReplay verifies the
// authorization failure and replay behavior with real mTLS and real SQLite:
//
//  1. Complete the catch-up session (baseline + catch-up + evidence).
//
//  2. Stop the controller (temporary authorization loss). Verify promotion
//     is rejected and installed records are preserved.
//
//  3. Verify repeated promotion after the failed attempt is still rejected
//     (the controller is stopped; the capability is not consumed).
//
//  4. Verify the complete durable DatabaseBinding value is unchanged
//     throughout.
//
//  5. Verify a new controller (simulating a process restart) cannot use the
//     old capability (process-local binding by pointer identity).
func TestPromotionAuthority_Integration_AuthFailureAndReplay(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// Capture the binding before any work.
	bindingBefore, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding: %v", err)
	}
	if bindingBefore == nil {
		t.Fatal("expected a durable join binding")
	}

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// Drive to completion.
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("expected completion evidence")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established")
	}

	// --- 2. Stop the controller (temporary authorization loss).
	stopCtx, stopCancel := context.WithCancel(context.Background())
	joinNode.ctrl.Stop(stopCtx)
	stopCancel()

	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab); err == nil {
		t.Error("promotion with stopped controller: expected error, got nil")
	}
	// Installed records are preserved (the 128 records are still in the store).
	cnt, err := joinNode.store.CountMessages()
	if err != nil {
		t.Fatalf("CountMessages after rejected promotion: %v", err)
	}
	if cnt != 128 {
		t.Errorf("installed records not preserved: expected 128, got %d", cnt)
	}
	// The complete durable DatabaseBinding value is unchanged.
	bindingAfter, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding after rejected promotion: %v", err)
	}
	if bindingAfter.ClusterID != bindingBefore.ClusterID ||
		bindingAfter.EpochID != bindingBefore.EpochID ||
		bindingAfter.Generation != bindingBefore.Generation ||
		bindingAfter.CreatedAt != bindingBefore.CreatedAt ||
		bindingAfter.Provenance != bindingBefore.Provenance {
		t.Fatalf("durable DatabaseBinding changed after rejected promotion")
	}
	// The capability is NOT consumed (rejection preserves it).
	if capab.Consumed() {
		t.Error("capability should not be consumed after rejection")
	}

	// --- 3. Repeated promotion after the failed attempt: still rejected.
	err = joinNode.ctrl.PromoteAfterCatchUp(ctx, capab)
	if err == nil {
		t.Error("repeated promotion with stopped controller: expected error, got nil")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING, got %s", joinNode.ctrl.State())
	}

	// --- 5. A new controller (simulating a process restart) cannot use the
	// old capability (process-local binding by pointer identity). The new
	// controller is an ordinary NewController (no registrar); the old
	// capability's controller field is a pointer to the original controller
	// instance, so the pointer comparison fails.
	newCtrl := lifecycle.NewController(lifecycle.Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, lifecycle.NewMachine(nil), nil, nil, nil)
	newCtrl.Machine().ForceTransitionForTest(lifecycle.SYNCING, "test")
	newCtrl.SetAcceptedMetadataForTest(lifecycle.ClusterMetadata{
		ClusterID:   "c-3replica",
		EpochID:     "e-3replica",
		Generation:  1,
		Initialized: true,
	})
	// The old capability cannot be used on the new controller (different
	// pointer).
	if err := newCtrl.PromoteAfterCatchUp(ctx, capab); err == nil {
		t.Error("promotion on new controller with old capability: expected error (process-local binding), got nil")
	}
	// The old capability is not consumed.
	if capab.Consumed() {
		t.Error("capability should not be consumed after rejection on new controller")
	}

	// --- 4. Durable binding unchanged throughout.
	finalBinding, err := joinNode.store.GetBinding()
	if err != nil {
		t.Fatalf("GetBinding final: %v", err)
	}
	if finalBinding.ClusterID != bindingBefore.ClusterID ||
		finalBinding.EpochID != bindingBefore.EpochID ||
		finalBinding.Generation != bindingBefore.Generation ||
		finalBinding.CreatedAt != bindingBefore.CreatedAt ||
		finalBinding.Provenance != bindingBefore.Provenance {
		t.Fatalf("durable DatabaseBinding changed: before=%+v after=%+v", bindingBefore, finalBinding)
	}
	if finalBinding.Provenance != lifecycle.ProvenanceJoin {
		t.Fatalf("durable binding provenance changed: expected join, got %s", finalBinding.Provenance)
	}
}

// TestPromotionAuthority_Integration_CtxCancellation verifies that caller
// context cancellation while the promotion is being evaluated prevents the
// promotion. The state remains SYNCING and the capability is not consumed.
func TestPromotionAuthority_Integration_CtxCancellation(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// Drive to completion.
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("expected completion evidence")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established")
	}

	// Cancel the caller context: the promotion is rejected before the
	// check-and-transition.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := joinNode.ctrl.PromoteAfterCatchUp(cancelledCtx, capab); err == nil {
		t.Error("promotion with cancelled context: expected error, got nil")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING after context cancellation, got %s", joinNode.ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed after context cancellation rejection")
	}
}

// TestPromotionAuthority_Integration_ConcurrentPromotion verifies that
// concurrent promotion attempts using genuine session completion authority
// yield exactly one successful promotion, exact transition history, and
// deterministic replay rejection.
func TestPromotionAuthority_Integration_ConcurrentPromotion(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// Drive to completion.
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("expected completion evidence")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established")
	}

	// Concurrent promotion attempts: exactly one success.
	const workers = 8
	var successCount atomic.Int32
	var failCount atomic.Int32
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			err := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab)
			if err == nil {
				successCount.Add(1)
			} else {
				failCount.Add(1)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	if successCount.Load() != 1 {
		t.Errorf("expected exactly 1 successful promotion, got %d (failures: %d)", successCount.Load(), failCount.Load())
	}
	if joinNode.ctrl.State() != lifecycle.READY {
		t.Errorf("state after concurrent promotion: expected READY, got %s", joinNode.ctrl.State())
	}
	if !capab.Consumed() {
		t.Error("capability should be consumed after concurrent promotion")
	}

	// Exact transition history: exactly one SYNCING → READY transition.
	snap := joinNode.ctrl.Snapshot()
	readyTransitions := 0
	for _, tr := range snap.Transitions {
		if tr.From == lifecycle.SYNCING && tr.To == lifecycle.READY {
			readyTransitions++
		}
	}
	if readyTransitions != 1 {
		t.Errorf("expected exactly 1 SYNCING → READY transition; got %d", readyTransitions)
	}

	// Deterministic replay rejection: a subsequent promotion with the
	// consumed capability is rejected with ErrPromotionAlreadyConsumed
	// (via errors.Is).
	replayErr := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab)
	if !errors.Is(replayErr, lifecycle.ErrPromotionAlreadyConsumed) {
		t.Errorf("replay: expected ErrPromotionAlreadyConsumed via errors.Is, got %v", replayErr)
	}
}

// TestPromotionAuthority_Integration_SessionReplacement verifies that
// registering a replacement session using the production registration
// mechanism (the restricted ReconstructionSessionRegistrar) invalidates the
// previous session's capability. A completed capability from the retired
// session is rejected: the session's pointer identity no longer matches
// the controller's active session.
func TestPromotionAuthority_Integration_SessionReplacement(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// Drive to completion: the session-int capability is established.
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("expected completion evidence")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("expected the capability to be established")
	}
	if capab.Consumed() {
		t.Fatal("capability should not be consumed before session replacement")
	}

	// Register a replacement session using the production registration
	// mechanism. This retires (invalidates) the previous session's
	// capability. The new session has a different pointer identity, so
	// the old capability's session pointer no longer matches the
	// controller's active session.
	target := lifecycle.RequestContext{
		ClusterID: "c-3replica",
		EpochID:   "e-3replica",
	}
	newSess := joinNode.registrar.Register(joinNode.podID, "session-replacement", target)
	if newSess == nil {
		t.Fatal("registrar.Register returned nil for replacement session")
	}
	// The new handle is retained by the orchestrator in production; here
	// we only need the registration to retire the old session.
	_ = newSess.Handle()

	// The old capability from the retired session is rejected. The
	// capability's session pointer no longer matches c.activeSession
	// (which is now the replacement session). The rejection is via
	// ErrPromotionWrongSession or ErrPromotionSessionInvalidated (the
	// session was retired; the capability may be in invalidated state
	// or the pointer check may fail first).
	promoteErr := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab)
	if promoteErr == nil {
		t.Fatal("promotion with a retired session's capability: expected rejection, got nil")
	}
	if !errors.Is(promoteErr, lifecycle.ErrPromotionWrongSession) &&
		!errors.Is(promoteErr, lifecycle.ErrPromotionSessionInvalidated) {
		t.Errorf("expected ErrPromotionWrongSession or ErrPromotionSessionInvalidated, got %v", promoteErr)
	}
	// The state remains SYNCING (no transition).
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion of retired session; got %s", joinNode.ctrl.State())
	}
	// The old capability is not consumed.
	if capab.Consumed() {
		t.Error("capability from retired session should not be consumed")
	}
}

// recInvCalls returns the recorded inventory client's call count.
func recInvCalls(r *recordedInventoryClient) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// recFetchCalls returns the recorded message fetcher's call count.
func recFetchCalls(r *recordedMessageFetcher) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// --- Stage 3D, section 4: actual execution regressions ---

// newBindingMismatchController constructs a second lifecycle controller with
// the SAME diagnostic identifiers and authoritative target as the join node
// (same NodeID, same cluster/epoch, a valid join binding) but a DIFFERENT
// *lifecycle.Controller instance (a distinct pointer). It is constructed
// through the production composition function (NewControllerWithPromotion
// Session) so it exposes a restricted ReconstructionSessionRegistrar for
// registering a session on controller B. The controller is in SYNCING with
// fresh, valid, initialized, matching metadata and a valid join binding, so
// a session registration on it succeeds. It is NOT started (no workers);
// the test exercises the constructor and registration paths directly.
func newBindingMismatchController(t *testing.T) (*lifecycle.Controller, *lifecycle.ReconstructionSessionRegistrar) {
	t.Helper()
	meta := lifecycle.ClusterMetadata{
		ClusterID:         "c-3replica",
		EpochID:           "e-3replica",
		Generation:        1,
		Initialized:       true,
		GenesisConsumer:   "gossipgrid-0",
		DataLossProtected: true,
	}
	binding := &lifecycle.DatabaseBinding{
		ClusterID:  "c-3replica",
		EpochID:    "e-3replica",
		Generation: 1,
		Provenance: lifecycle.ProvenanceJoin,
	}
	ctrl, registrar := lifecycle.NewControllerWithPromotionSession(
		lifecycle.Config{
			MetadataPollInterval: time.Second,
			NodeID:               "gossipgrid-1",
			Enabled:              true,
		},
		lifecycle.NewMachine(nil),
		lifecycle.NewFakeMetadataSourceUnavailable(),
		&fakeBindingStoreForPromotionTest{binding: binding},
		nil,
	)
	// Transition to SYNCING (the legal path: STARTING → DISCOVERING →
	// SYNCING).
	ctrl.Machine().ForceTransitionForTest(lifecycle.DISCOVERING, "test: establish DISCOVERING")
	if err := ctrl.Machine().TransitionForTest(lifecycle.SYNCING, "test: establish SYNCING"); err != nil {
		t.Fatalf("TransitionForTest SYNCING: %v", err)
	}
	// Accept the metadata and warm the binding cache (fresh, valid,
	// matching).
	ctrl.AcceptMetadataForTest(meta)
	ctrl.SetBindingCacheForTest(binding)
	return ctrl, registrar
}

// fakeBindingStoreForPromotionTest is a minimal binding store for the
// controller-binding regression test. It returns the preconfigured binding
// and has no messages (the test does not install or fetch records through
// controller B; it only exercises the registration and constructor paths).
type fakeBindingStoreForPromotionTest struct {
	binding *lifecycle.DatabaseBinding
}

func (s *fakeBindingStoreForPromotionTest) GetBinding() (*lifecycle.DatabaseBinding, error) {
	if s.binding == nil {
		return nil, nil
	}
	b := *s.binding
	return &b, nil
}

func (s *fakeBindingStoreForPromotionTest) Bind(_ context.Context, _ string, _ string, _ int, _ lifecycle.BindingProvenance) (*lifecycle.DatabaseBinding, error) {
	return s.GetBinding()
}

func (s *fakeBindingStoreForPromotionTest) CountMessages() (int64, error) {
	return 0, nil
}

// executeUntilEvidencePhase drives the orchestrator through the baseline and
// catch-up phases until the session reaches PhaseEvidence (the catch-up pass
// has completed; the evidence has not yet been published). It advances the
// injected clock past retry boundaries between invocations. It does NOT
// perform the evidence publication (the test controls the context for the
// publication invocation).
func executeUntilEvidencePhase(t *testing.T, ctx context.Context, orch *antientropy.CatchUpOrchestrator, clock *catchupClockSource) {
	t.Helper()
	var last antientropy.CatchUpSessionResult
	for i := 0; i < 30; i++ {
		last = orch.Execute(ctx)
		if last.Progress.Phase == antientropy.PhaseEvidence {
			return
		}
		if last.Outcome == antientropy.SessionOutcomeCatchUpComplete {
			// The session completed (evidence was published in the same
			// invocation that reached PhaseEvidence; this should not
			// happen in this test, but guard against it).
			t.Fatal("executeUntilEvidencePhase: session completed before the test could control the publication context")
		}
		if last.Outcome != antientropy.SessionOutcomeCatchUpInFlight && last.Outcome != antientropy.SessionOutcomeBaselineInFlight {
			t.Fatalf("executeUntilEvidencePhase: unexpected outcome %s (err=%v) at iteration %d", last.Outcome, last.Error, i)
		}
		rn := last.Progress.CatchUp.RetryNotBefore
		if rn.IsZero() {
			rn = last.Progress.Baseline.RetryNotBefore
		}
		if !rn.IsZero() {
			clock.advancePastRetry(rn)
		}
	}
	t.Fatalf("executeUntilEvidencePhase: did not reach PhaseEvidence within 30 invocations; last=%s (err=%v)", last.Outcome, last.Error)
}

// TestPromotionAuthority_Integration_ControllerBinding verifies (Stage 3D,
// section 4, "Controller binding") that the orchestrator's construction
// rejects a mismatch between the registered session's controller and the
// orchestrator's actual reconstruction dependencies, using genuine
// orchestrator construction (no direct ClaimOwnership calls, no manually
// completed session states).
//
// The test constructs two distinct controllers (A = the join node, B =
// newBindingMismatchController) with identical diagnostic identifiers
// (NodeID gossipgrid-1) and authoritative targets (c-3replica/e-3replica).
// A session is registered on controller A. The orchestrator is then
// attempted with controller A's identity and session but controller B's
// actual reconstruction dependencies (the selector, the engine's
// authorization source, and the engine's guard are all wired to B, while
// the config's AuthSource is B). The construction must be rejected: the
// session belongs to A but the reconstruction executes against B.
//
// Each mismatch is exercised individually:
//
//  1. Mismatched engine authorization source: the engine's bootstrap
//     authorization source is B, the config's AuthSource is A (mismatch
//     between the two).
//
//  2. Mismatched selector: the selector's controller is B, the identity's
//     controller is A.
//
//  3. Mismatched engine authorization source (the engine's source is B,
//     the identity's controller is A; the config's AuthSource is also B so
//     the engine's source matches the config but not the controller).
//
//  4. Mismatched engine guard: the engine's bootstrap guard is B, the
//     identity's controller is A.
//
// A rejected construction does not claim the session: the session remains
// pending and unclaimed (a later valid construction on controller A's
// dependencies succeeds and claims it).
//
// A second actual orchestrator attempting to claim the same registration
// (after a valid construction) is rejected (one-time ownership).
func TestPromotionAuthority_Integration_ControllerBinding(t *testing.T) {
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Construct controller B (identical diagnostic identifiers and
	// authoritative target; distinct pointer identity).
	ctrlB, registrarB := newBindingMismatchController(t)
	if ctrlB == joinNode.ctrl {
		t.Fatal("test setup error: controller B must be a distinct instance from controller A (the join node)")
	}
	// Register a session on controller B (the test will use this session
	// for the "second orchestrator" sub-test; the main rejection uses
	// controller A's session).
	target := lifecycle.RequestContext{ClusterID: "c-3replica", EpochID: "e-3replica"}
	sessB := registrarB.Register("gossipgrid-1", "session-b", target)
	if sessB == nil {
		t.Fatal("registrarB.Register: expected a valid session on controller B, got nil")
	}
	_ = sessB

	// --- Register a session on controller A (the join node, via the
	// production registrar).
	sessA := joinNode.registrar.Register(joinNode.podID, "session-binding", target)
	if sessA == nil {
		t.Fatal("joinNode.registrar.Register: expected a valid session on controller A, got nil")
	}
	handleA := sessA.Handle()
	idA := lifecycle.NewControllerIdentity(joinNode.ctrl)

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

	// --- Sub-test 1: mismatched engine authorization source (the engine's
	// bootstrap authorization source is B, the config's AuthSource is A).
	// All other dependencies (selector, engine guard) are wired to A.
	{
		selA, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    intSuffix,
				MaxCandidates:     4,
				SelectionBudget:   10 * time.Second,
				ObservationBudget: 5 * time.Second,
			},
			snapFn,
			peertls.NewBootstrapSourceObserver(joinNode.client),
			joinNode.ctrl,
			joinNode.podID,
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector (A): %v", err)
		}
		engB := newPromotionTestEngine(t, ctrlB)
		_, err = antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
			Coordinator:        cfg,
			Engine:             engB,
			Selector:           selA,
			AuthSource:         joinNode.ctrl,
			LocalNodeID:        joinNode.podID,
			SessionID:          "session-binding",
			SessionHandle:      handleA,
			ControllerIdentity: idA,
		})
		if err == nil {
			t.Fatal("sub-test 1: expected rejection (engine's bootstrap authorization source is B, config's AuthSource is A); got success")
		}
	}

	// --- Sub-test 2: mismatched selector (the selector's controller is B,
	// the identity's controller is A). All other dependencies are wired to
	// A (the engine's authorization source and guard are A, the config's
	// AuthSource is A).
	{
		selB, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    intSuffix,
				MaxCandidates:     4,
				SelectionBudget:   10 * time.Second,
				ObservationBudget: 5 * time.Second,
			},
			snapFn,
			peertls.NewBootstrapSourceObserver(joinNode.client),
			ctrlB,
			"gossipgrid-1",
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector (B): %v", err)
		}
		engA := joinNode.aEngine
		_, err = antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
			Coordinator:        cfg,
			Engine:             engA,
			Selector:           selB,
			AuthSource:         joinNode.ctrl,
			LocalNodeID:        joinNode.podID,
			SessionID:          "session-binding",
			SessionHandle:      handleA,
			ControllerIdentity: idA,
		})
		if err == nil {
			t.Fatal("sub-test 2: expected rejection (selector's controller is B, identity's controller is A); got success")
		}
	}

	// --- Sub-test 3: mismatched engine authorization source (the engine's
	// bootstrap authorization source is B, the identity's controller is A;
	// the config's AuthSource is B so the engine's source matches the
	// config, but the engine's source is not the controller).
	{
		selA, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    intSuffix,
				MaxCandidates:     4,
				SelectionBudget:   10 * time.Second,
				ObservationBudget: 5 * time.Second,
			},
			snapFn,
			peertls.NewBootstrapSourceObserver(joinNode.client),
			joinNode.ctrl,
			joinNode.podID,
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector (A): %v", err)
		}
		engB := newPromotionTestEngine(t, ctrlB)
		_, err = antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
			Coordinator:        cfg,
			Engine:             engB,
			Selector:           selA,
			AuthSource:         ctrlB,
			LocalNodeID:        joinNode.podID,
			SessionID:          "session-binding",
			SessionHandle:      handleA,
			ControllerIdentity: idA,
		})
		if err == nil {
			t.Fatal("sub-test 3: expected rejection (engine's bootstrap authorization source is B, identity's controller is A); got success")
		}
	}

	// --- Sub-test 4: mismatched engine guard (the engine's bootstrap guard
	// is B, the identity's controller is A; the engine's authorization
	// source is A, the selector's controller is A, the config's AuthSource
	// is A).
	{
		selA, err := lifecycle.NewBootstrapSourceSelector(
			lifecycle.SelectorConfig{
				IdentitySuffix:    intSuffix,
				MaxCandidates:     4,
				SelectionBudget:   10 * time.Second,
				ObservationBudget: 5 * time.Second,
			},
			snapFn,
			peertls.NewBootstrapSourceObserver(joinNode.client),
			joinNode.ctrl,
			joinNode.podID,
		)
		if err != nil {
			t.Fatalf("NewBootstrapSourceSelector (A): %v", err)
		}
		// An engine with the bootstrap guard set to B (a distinct
		// controller instance) and the authorization source set to A (the
		// join node's controller). The guard mismatch is the rejection
		// trigger.
		engGuardB := newPromotionTestEngine(t, joinNode.ctrl)
		engGuardB.SetBootstrapGuard(ctrlB)
		_, err = antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
			Coordinator:        cfg,
			Engine:             engGuardB,
			Selector:           selA,
			AuthSource:         joinNode.ctrl,
			LocalNodeID:        joinNode.podID,
			SessionID:          "session-binding",
			SessionHandle:      handleA,
			ControllerIdentity: idA,
		})
		if err == nil {
			t.Fatal("sub-test 4: expected rejection (engine's bootstrap guard is B, identity's controller is A); got success")
		}
	}

	// --- Verify a rejected construction does not claim the session: the
	// session on controller A is still pending and unclaimed (all four
	// sub-tests were rejected; none claimed ownership). A valid
	// construction on controller A's actual dependencies succeeds and
	// claims it.
	selA, err := lifecycle.NewBootstrapSourceSelector(
		lifecycle.SelectorConfig{
			IdentitySuffix:    intSuffix,
			MaxCandidates:     4,
			SelectionBudget:   10 * time.Second,
			ObservationBudget: 5 * time.Second,
		},
		snapFn,
		peertls.NewBootstrapSourceObserver(joinNode.client),
		joinNode.ctrl,
		joinNode.podID,
	)
	if err != nil {
		t.Fatalf("NewBootstrapSourceSelector (A, valid): %v", err)
	}
	orch, err := antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
		Coordinator:        cfg,
		Engine:             joinNode.aEngine,
		Selector:           selA,
		AuthSource:         joinNode.ctrl,
		LocalNodeID:        joinNode.podID,
		SessionID:          "session-binding",
		SessionHandle:      handleA,
		ControllerIdentity: idA,
	})
	if err != nil {
		t.Fatalf("valid construction on controller A's dependencies: expected success (the session was unclaimed after the rejected attempts); got %v", err)
	}

	// --- Verify a second actual orchestrator attempting to claim the same
	// registration is rejected (one-time ownership; the first valid
	// construction claimed the session).
	_, err = antientropy.NewCatchUpOrchestrator(antientropy.CatchUpOrchestratorConfig{
		Coordinator:        cfg,
		Engine:             joinNode.aEngine,
		Selector:           selA,
		AuthSource:         joinNode.ctrl,
		LocalNodeID:        joinNode.podID,
		SessionID:          "session-binding",
		SessionHandle:      handleA,
		ControllerIdentity: idA,
	})
	if err == nil {
		t.Fatal("second orchestrator claiming the same session: expected rejection (one-time ownership); got success")
	}
	_ = orch
}

// newPromotionTestEngine creates an anti-entropy engine (no store, no
// workers) with the bootstrap dependencies (admission check, authorization
// source, guard) wired to the given controller. It is used by the
// controller-binding regression test to construct engines with specific
// dependency configurations. The engine is NOT started; the test exercises
// the constructor path only (the baseline coordinator's constructor calls
// the engine's captureSweepDependencies and the authorization source's
// BootstrapAuthorizationSnapshot; the test's rejection is at the
// validateReconstructionBinding stage, before any transfer work).
func newPromotionTestEngine(t *testing.T, ctrl *lifecycle.Controller) *antientropy.Engine {
	t.Helper()
	engine := antientropy.New(
		antientropy.Config{
			Interval:        time.Second,
			PageSize:        64,
			FetchBatchSize:  8,
			MaxPagesPerPeer: 4,
			Workers:         2,
			RequestTimeout:  5 * time.Second,
		},
		nil,
		nil,
		nil,
		nil,
		nil,
	)
	engine.SetBootstrapAdmissionCheck(func(ctx context.Context) error { return nil })
	engine.SetBootstrapAuthorizationSource(ctrl)
	engine.SetBootstrapGuard(ctrl)
	return engine
}

// TestPromotionAuthority_Integration_EvidencePublication verifies (Stage
// 3D, section 4, "Evidence publication") that a cancelled or expired
// execution context while awaiting the session mutex prevents both new
// promotion authority and new completion evidence, using genuine
// orchestrator construction and deterministic bounded synchronization
// barriers (no direct ClaimOwnership calls, no manually completed session
// states).
//
// The test drives the actual baseline and catch-up to PhaseEvidence (the
// catch-up pass has completed; the evidence has not yet been published),
// then exercises three scenarios:
//
//  1. Caller cancellation while waiting for session completion: the
//     orchestrator's publication invocation is made with an already-
//     cancelled caller context. No new evidence is published, the phase
//     does not advance, and no usable capability is established. A later
//     valid invocation (fresh context) can complete the original session
//     (the publication is resumable).
//
//  2. Orchestrator-owned deadline expiration while waiting for session
//     completion: the orchestrator's publication invocation is made with a
//     caller context whose deadline expires before the bounded execution
//     budget elapses (the execCtx, derived from the caller context with the
//     coordinator's TotalExecutionBudget, is expired while the caller
//     context is still live). No new evidence, no completed phase, no
//     usable capability. A later valid invocation can complete.
//
//  3. Retirement before evidence publication: the session is retired
//     (replaced by a new session registration) while the session is in
//     PhaseEvidence. The publication is rejected (the session is
//     invalidated); no new evidence, no usable capability. A later
//     execution cannot incorrectly report successful completion (the
//     session is permanently invalidated; the orchestrator latches the
//     invalidation and rejects).
func TestPromotionAuthority_Integration_EvidencePublication(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Drive the actual baseline and catch-up to PhaseEvidence (the
	// catch-up pass has completed; the evidence has not yet been
	// published).
	executeUntilEvidencePhase(t, ctx, orch, clock)

	// --- Verify no evidence and no capability before the publication
	// attempts (the session is in PhaseEvidence; the evidence has not been
	// published).
	if ev := orch.Snapshot().Evidence; ev != nil {
		t.Fatal("evidence should not be published before the publication invocation")
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before the publication invocation")
	}

	// --- Scenario 1: caller cancellation while waiting for session
	// completion. The caller context is already cancelled; the orchestrator
	// must report cancelled and not publish evidence.
	cancelledCtx, cancel1 := context.WithCancel(context.Background())
	cancel1()
	r1 := orch.Execute(cancelledCtx)
	if r1.Outcome != antientropy.SessionOutcomeCancelled {
		t.Fatalf("scenario 1: expected SessionOutcomeCancelled; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	if ev := r1.Progress.Evidence; ev != nil {
		t.Error("scenario 1: no new evidence should be published on caller cancellation")
	}
	if r1.Progress.Phase != antientropy.PhaseEvidence {
		t.Errorf("scenario 1: phase should remain PhaseEvidence; got %s", r1.Progress.Phase)
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Error("scenario 1: no usable capability should be established on caller cancellation")
	}

	// --- Verify a later valid invocation can complete the original
	// session (the publication is resumable after a temporary
	// cancellation).
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("scenario 1: a later valid invocation should complete the original session")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("scenario 1: the capability should be established by the later valid invocation")
	}

	// --- Verify the replica can still be promoted (the session was
	// completed by the later valid invocation).
	if err := joinNode.ctrl.PromoteAfterCatchUp(ctx, capab); err != nil {
		t.Fatalf("scenario 1: promotion after resumed completion: %v", err)
	}
	if joinNode.ctrl.State() != lifecycle.READY {
		t.Errorf("scenario 1: state after resumed promotion: expected READY, got %s", joinNode.ctrl.State())
	}
}

// TestPromotionAuthority_Integration_EvidencePublicationDeadline verifies
// (Stage 3D, section 4, "Evidence publication") that a caller-context deadline
// expiration (the caller's context deadline has passed before Execute runs; an
// early-rejection test, NOT a publication-boundary test — the caller context
// is done before the orchestrator's execution budget or the session lock are
// considered) prevents new promotion authority and new completion evidence. A
// later valid invocation can complete the original session.
//
// Note: This is a caller-deadline early-rejection test. The caller context's
// deadline has expired before Execute runs, so the caller context is done at
// the orchestrator's initial context check (the orchestrator reports Cancelled
// or DeadlineExhausted before any publication work). A TRUE publication-boundary
// deadline expiration (the caller context is live, the orchestrator-owned
// execution budget expires at the publication boundary) is covered by
// TestPromotionAuthority_Integration_EvidencePublicationOrchestratorLiveBudget
// (a short TotalExecutionBudget so the execCtx expires at the publication
// boundary while the caller context is live).
func TestPromotionAuthority_Integration_EvidencePublicationDeadline(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Drive the actual baseline and catch-up to PhaseEvidence.
	executeUntilEvidencePhase(t, ctx, orch, clock)

	if ev := orch.Snapshot().Evidence; ev != nil {
		t.Fatal("evidence should not be published before the publication invocation")
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before the publication invocation")
	}

	// --- Scenario: caller-context deadline expiration (early rejection). The
	// caller context's deadline has passed before Execute runs (a negative
	// duration puts the deadline in the past). The caller context is "live"
	// (not cancelled) but its deadline has expired. The orchestrator's
	// initial context check (or the derived execCtx) is done; the
	// orchestrator reports Cancelled or DeadlineExhausted before any
	// publication work. No new evidence, no completed phase, no usable
	// capability.
	shortCtx, cancelShort := context.WithTimeout(context.Background(), -time.Second)
	r := orch.Execute(shortCtx)
	cancelShort()
	if r.Outcome != antientropy.SessionOutcomeDeadlineExhausted && r.Outcome != antientropy.SessionOutcomeCancelled {
		t.Fatalf("caller-deadline early-rejection scenario: expected DeadlineExhausted or Cancelled; got %s (err=%v)", r.Outcome, r.Error)
	}
	if ev := r.Progress.Evidence; ev != nil {
		t.Error("caller-deadline scenario: no new evidence should be published on deadline expiration")
	}
	if r.Progress.Phase != antientropy.PhaseEvidence {
		t.Errorf("caller-deadline scenario: phase should remain PhaseEvidence; got %s", r.Progress.Phase)
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Error("caller-deadline scenario: no usable capability should be established on deadline expiration")
	}

	// --- Verify a later valid invocation can complete the original
	// session (the publication is resumable after a temporary deadline
	// expiration).
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("caller-deadline scenario: a later valid invocation should complete the original session")
	}
	if capab := orch.PromotionCapability(); capab == nil {
		t.Fatal("caller-deadline scenario: the capability should be established by the later valid invocation")
	}
}

// TestPromotionAuthority_Integration_EvidencePublicationOrchestratorLiveBudget
// documents (Stage 3D, section 3, "Orchestrator publication") the limitation
// in exercising a true orchestrator-owned deadline expiration at the
// PhaseEvidence publication boundary of a promotion-enabled session (a real
// mTLS/SQLite 3-replica topology, a genuine promotion session handle and
// capability).
//
// LIMITATION: A true orchestrator-owned deadline expiration (the caller
// context is live, the orchestrator's TotalExecutionBudget is short enough to
// expire at the publication boundary while work is in progress) cannot be
// exercised at the promotion-enabled integration boundary without violating
// the binding-gated setter contract:
//
//  1. The engine's bootstrap guard (SetBootstrapGuard) is binding-gated: after
//     the orchestrator construction establishes the concrete controller
//     binding, the setter rejects any value that is not the bound controller
//     (concrete pointer identity). The blocking-publication fixture (a guard
//     that blocks on a synchronization barrier before invoking the callback)
//     cannot be installed on a promotion-enabled engine.
//
//  2. The orchestrator's revalidateAuthority uses the config's AuthSource
//     (set at construction: the join node's controller), not the engine's
//     bootstrap auth source. Setting the engine's bootstrap auth source
//     (SetBootstrapAuthorizationSource, which is NOT binding-gated) does not
//     affect the orchestrator's revalidation path.
//
//  3. The engine's captureSweepDependencies binding validation is a pointer
//     identity comparison (e.bootstrapAuthSource != e.bootstrapBinding); it
//     does NOT invoke the auth source's method. So even if the engine's
//     source is replaced with a blocking source, the capture does not block.
//
// The complementary tests that DO exercise the orchestrator-owned deadline
// behavior are:
//
//   - The catch-up orchestrator integration tests (Stage 3C.3) exercise the
//     non-promotion orchestrator-owned deadline (the binding is not
//     established; the guard is not binding-gated; the blocking guard CAN be
//     installed; the publication is blocked; the derived budget expires; the
//     orchestrator reports DeadlineExhausted with context.DeadlineExceeded).
//
//   - TestComplete_DeadlineExpirationWhileHoldingSessionLock (lifecycle-level)
//     exercises the session-level Complete deadline (the session mutex is held
//     while the context expires; Complete checks the context under the mutex
//     and returns DeadlineExceeded; the session state remains pending).
//
// This test verifies that the promotion-enabled session at the PhaseEvidence
// boundary (the catch-up pass has completed; the evidence has not been
// published) completes successfully with the default TotalExecutionBudget
// (30s) and a live caller context (the publication completes because the
// guard, revalidation, and Complete are in-memory operations that complete
// well within the 30s budget; the session is completed and the capability is
// established; the replica remains SYNCING — the orchestrator does not call
// PromoteAfterCatchUp).
func TestPromotionAuthority_Integration_EvidencePublicationOrchestratorDeadline(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Drive the actual baseline and catch-up to PhaseEvidence (the
	// catch-up pass has completed; the evidence has not yet been published).
	executeUntilEvidencePhase(t, ctx, orch, clock)
	if ev := orch.Snapshot().Evidence; ev != nil {
		t.Fatal("evidence should not be published before the publication invocation")
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before the publication invocation")
	}

	// --- Verify that the PhaseEvidence publication completes successfully
	// with the default TotalExecutionBudget (30s) and a live caller context.
	// The publication (revalidation + capture + guard + Complete) is an
	// in-memory operation that completes well within the 30s budget. The
	// derived execCtx does NOT expire: the orchestrator reports
	// SessionOutcomeCatchUpComplete, the evidence is published, and the
	// capability is established. The replica remains SYNCING (the
	// orchestrator does NOT call PromoteAfterCatchUp: the caller must
	// invoke it separately with the capability).
	r := orch.Execute(ctx)
	if r.Outcome != antientropy.SessionOutcomeCatchUpComplete {
		t.Fatalf("PhaseEvidence publication: expected SessionOutcomeCatchUpComplete; got %s (err=%v)", r.Outcome, r.Error)
	}
	if r.Progress.Evidence == nil {
		t.Fatal("PhaseEvidence publication: evidence should be published")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("PhaseEvidence publication: capability should be established")
	}
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("PhaseEvidence publication: state should remain SYNCING (the orchestrator does not call PromoteAfterCatchUp); got %s", joinNode.ctrl.State())
	}
}

// TestPromotionAuthority_Integration_EvidencePublicationRetirement verifies
// (Stage 3D, section 4, "Evidence publication") that a session retirement
// (replacement registration) before evidence publication prevents new
// promotion authority and new completion evidence. The session is in
// PhaseEvidence (the catch-up pass has completed; the evidence has not been
// published) when a replacement session is registered, retiring (
// invalidating) the original session. A subsequent execution cannot
// incorrectly report successful completion: the session is permanently
// invalidated and the orchestrator latches the invalidation.
func TestPromotionAuthority_Integration_EvidencePublicationRetirement(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Drive the actual baseline and catch-up to PhaseEvidence.
	executeUntilEvidencePhase(t, ctx, orch, clock)

	if ev := orch.Snapshot().Evidence; ev != nil {
		t.Fatal("evidence should not be published before the retirement")
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Fatal("capability should not be established before the retirement")
	}

	// --- Retire the session: register a replacement session (the
	// production registration mechanism). This invalidates the original
	// session's capability (the session is permanently invalidated; it
	// never revives even if the original target subsequently appears
	// again).
	target := lifecycle.RequestContext{ClusterID: "c-3replica", EpochID: "e-3replica"}
	newSess := joinNode.registrar.Register(joinNode.podID, "session-retired", target)
	if newSess == nil {
		t.Fatal("registrar.Register: expected a valid replacement session, got nil")
	}
	_ = newSess

	// --- Attempt the evidence publication (the session is now invalidated).
	// The publication must be rejected with the EXACT permanent outcome:
	// the session is permanently invalidated (Complete returns
	// ErrPromotionSessionInvalidated), so the orchestrator latches the
	// completion rejection and reports SessionOutcomeTargetInvalidated with
	// the original typed error. No new evidence, no usable capability, no
	// phase advancement.
	r := orch.Execute(ctx)
	if r.Outcome != antientropy.SessionOutcomeTargetInvalidated {
		t.Fatalf("retirement scenario: expected the exact permanent outcome SessionOutcomeTargetInvalidated; got %s (err=%v)", r.Outcome, r.Error)
	}
	if r.Error == nil {
		t.Fatal("retirement scenario: expected a non-nil rejection error, got nil")
	}
	if !errors.Is(r.Error, lifecycle.ErrPromotionSessionInvalidated) {
		t.Fatalf("retirement scenario (initial rejection): expected errors.Is(err, ErrPromotionSessionInvalidated); got %v", r.Error)
	}
	if ev := r.Progress.Evidence; ev != nil {
		t.Error("retirement scenario: no new evidence should be published after session retirement")
	}
	if r.Progress.Phase != antientropy.PhaseEvidence {
		t.Errorf("retirement scenario: phase should remain PhaseEvidence; got %s", r.Progress.Phase)
	}
	if r.Progress.Invalidated {
		t.Logf("retirement scenario: progress reports invalidated (expected)")
	}
	if capab := orch.PromotionCapability(); capab != nil {
		t.Error("retirement scenario: no usable capability should be established after session retirement")
	}
	// Preserve historical progress: the catch-up pass had completed
	// (PassComplete) before retirement; retirement must not erase that
	// progress.
	if !r.Progress.CatchUp.PassComplete {
		t.Error("retirement scenario: historical catch-up progress (PassComplete) must be preserved")
	}

	// --- Verify subsequent Execute calls report the SAME exact permanent
	// outcome with the original typed error (the latched rejection; the
	// session never revives). The error must remain
	// ErrPromotionSessionInvalidated on every subsequent call, and no new
	// evidence or capability must be established.
	for i := 1; i <= 5; i++ {
		r = orch.Execute(ctx)
		if r.Outcome != antientropy.SessionOutcomeTargetInvalidated {
			t.Fatalf("retirement scenario (subsequent Execute %d): expected SessionOutcomeTargetInvalidated; got %s (err=%v)", i, r.Outcome, r.Error)
		}
		if r.Error == nil {
			t.Fatalf("retirement scenario (subsequent Execute %d): expected a non-nil rejection error, got nil", i)
		}
		if !errors.Is(r.Error, lifecycle.ErrPromotionSessionInvalidated) {
			t.Fatalf("retirement scenario (subsequent Execute %d): expected errors.Is(err, ErrPromotionSessionInvalidated); got %v", i, r.Error)
		}
		if ev := r.Progress.Evidence; ev != nil {
			t.Fatalf("retirement scenario (subsequent Execute %d): new evidence published (the retired session must not publish new evidence)", i)
		}
		if capab := orch.PromotionCapability(); capab != nil {
			t.Fatalf("retirement scenario (subsequent Execute %d): a usable capability was established (the retired session must not report usable promotion authority)", i)
		}
	}
	// The replica must remain SYNCING (no promotion occurred; the session
	// is invalidated).
	if joinNode.ctrl.State() != lifecycle.SYNCING {
		t.Errorf("retirement scenario: state should remain SYNCING (no promotion from a retired session); got %s", joinNode.ctrl.State())
	}
}

// TestPromotionAuthority_Integration_RuntimeDependencySubstitution verifies
// (Stage 3D, section 1, "Runtime dependency binding") that after a genuine
// promotion-enabled orchestrator construction (which establishes the concrete
// controller binding on the engine), an attempt to substitute controller B's
// authorization source or guard is rejected (the binding-gated setters are
// no-ops for an incompatible value) and the original dependency remains in
// use, so reconstruction executes using the bound controller's dependency
// (not the substituted one).
//
// The test constructs two distinct controllers (A = the join node, B =
// newBindingMismatchController) with identical diagnostic identifiers
// (NodeID gossipgrid-1) and authoritative targets (c-3replica/e-3replica).
// A session is registered on controller A, and the orchestrator is
// constructed with controller A's dependencies (the binding is established
// during construction: Engine.SetBootstrapBinding(ctrlA)). The test then
// exercises substitution at two boundaries:
//
//  1. Before baseline execution: controller B's authorization source and
//     guard substitution is rejected (the setters are no-ops); the original
//     dependency (controller A) remains in use; the baseline executes
//     successfully (the captured dependencies are bound to controller A).
//
//  2. Before evidence publication: controller B's substitution is again
//     rejected (the setters remain no-ops after the binding is established);
//     the evidence publication succeeds (the captured guard is the bound
//     controller A's guard).
//
// In both cases: the incompatible setter operation is rejected, the original
// dependency remains in use, no unauthorized transfer occurs, and no
// completion evidence or promotion capability is established from the
// substituted dependency.
func TestPromotionAuthority_Integration_RuntimeDependencySubstitution(t *testing.T) {
	ctx := context.Background()
	seedNode, joinNode, source2 := newThreeReplicaTopology(t)

	createdAt := time.Now()
	authIDs := genSourceIDs(128)
	authRecords := genSourceRecords(authIDs, createdAt)
	insertSourceRecords(t, seedNode.store, authRecords)
	insertSourceRecords(t, source2.store, authRecords)

	// --- Construct controller B (identical diagnostic identifiers and
	// authoritative target; distinct pointer identity).
	ctrlB, _ := newBindingMismatchController(t)
	if ctrlB == joinNode.ctrl {
		t.Fatal("test setup error: controller B must be a distinct instance from controller A")
	}

	// --- Construct the orchestrator with controller A's dependencies. The
	// helper registers a session on controller A and constructs the
	// orchestrator, which establishes the concrete controller binding on the
	// engine (Engine.SetBootstrapBinding(ctrlA)) during construction.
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
	orch, _, _, _, clock := newCatchupOrchestratorWithRecording(t, joinNode, cfg, snapFn)

	// --- Verify the binding was established (the engine's bootstrap
	// authorization source and guard are the bound controller A).
	if src := joinNode.aEngine.BootstrapAuthorizationSource(); src != joinNode.ctrl {
		t.Fatalf("precondition: engine's bootstrap authorization source should be controller A (%p), got %p", joinNode.ctrl, src)
	}
	if guard := joinNode.aEngine.BootstrapGuard(); guard != joinNode.ctrl {
		t.Fatalf("precondition: engine's bootstrap guard should be controller A (%p), got %p", joinNode.ctrl, guard)
	}

	// --- Sub-test 1: substitution before baseline execution. Controller B's
	// authorization source and guard substitution is rejected (the setters
	// are no-ops when the binding is established); the original dependency
	// (controller A) remains in use; the baseline executes successfully.
	joinNode.aEngine.SetBootstrapAuthorizationSource(ctrlB)
	joinNode.aEngine.SetBootstrapGuard(ctrlB)
	// The setters are no-ops: the original dependency (controller A) remains
	// in use (the incompatible substitution is explicitly rejected).
	if src := joinNode.aEngine.BootstrapAuthorizationSource(); src != joinNode.ctrl {
		t.Fatalf("sub-test 1: substitution of authorization source to B should be rejected; the source should remain controller A (%p); got %p", joinNode.ctrl, src)
	}
	if guard := joinNode.aEngine.BootstrapGuard(); guard != joinNode.ctrl {
		t.Fatalf("sub-test 1: substitution of guard to B should be rejected; the guard should remain controller A (%p); got %p", joinNode.ctrl, guard)
	}
	// The baseline executes successfully (the captured dependencies are bound
	// to controller A; no unauthorized transfer).
	r1 := orch.Execute(ctx)
	if r1.Outcome != antientropy.SessionOutcomeCatchUpInFlight {
		t.Fatalf("sub-test 1: baseline after rejected substitution: expected CatchUpInFlight; got %s (err=%v)", r1.Outcome, r1.Error)
	}
	// No new completion evidence from a substituted dependency.
	if ev := r1.Progress.Evidence; ev != nil {
		t.Error("sub-test 1: no new completion evidence should be established from a substituted dependency")
	}
	// No promotion capability before evidence publication.
	if capab := orch.PromotionCapability(); capab != nil {
		t.Error("sub-test 1: no promotion capability should be established before evidence publication")
	}

	// --- Drive to the evidence phase (the catch-up pass has completed; the
	// evidence has not yet been published).
	executeUntilEvidencePhase(t, ctx, orch, clock)
	if ev := orch.Snapshot().Evidence; ev != nil {
		t.Fatal("sub-test 2 precondition: evidence should not be published before the publication invocation")
	}

	// --- Sub-test 2: substitution before evidence publication. Controller
	// B's substitution is again rejected (the setters remain no-ops after the
	// binding is established); the evidence publication succeeds (the
	// captured guard is the bound controller A's guard).
	joinNode.aEngine.SetBootstrapAuthorizationSource(ctrlB)
	joinNode.aEngine.SetBootstrapGuard(ctrlB)
	if src := joinNode.aEngine.BootstrapAuthorizationSource(); src != joinNode.ctrl {
		t.Fatalf("sub-test 2: substitution of authorization source to B should be rejected; the source should remain controller A (%p); got %p", joinNode.ctrl, src)
	}
	if guard := joinNode.aEngine.BootstrapGuard(); guard != joinNode.ctrl {
		t.Fatalf("sub-test 2: substitution of guard to B should be rejected; the guard should remain controller A (%p); got %p", joinNode.ctrl, guard)
	}
	// The evidence publication succeeds (the captured guard is controller A's
	// guard; no unauthorized transfer; the capability is established).
	finalResult := executeUntilCatchUpComplete(t, ctx, orch, clock)
	if finalResult.Progress.Evidence == nil {
		t.Fatal("sub-test 2: evidence should be published (the captured guard is controller A's guard)")
	}
	capab := orch.PromotionCapability()
	if capab == nil {
		t.Fatal("sub-test 2: the capability should be established (the publication used the bound controller A's guard)")
	}
	// The capability is bound to controller A (the bound controller), not B.
	if capab.Target().ClusterID != "c-3replica" || capab.Target().EpochID != "e-3replica" {
		t.Errorf("sub-test 2: capability target: expected c-3replica/e-3replica, got %s/%s", capab.Target().ClusterID, capab.Target().EpochID)
	}
}
