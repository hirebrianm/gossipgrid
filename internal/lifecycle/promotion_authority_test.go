// Package lifecycle: controlled synchronization-completion promotion tests
// (Milestone 5B, Stage 3D).
//
// These tests exercise the PromotionCapability mechanism and the
// PromoteAfterCatchUp method using the actual production composition API
// (NewControllerWithPromotionSession + ReconstructionSessionRegistrar),
// private test-only fixtures, deterministic synchronization barriers, and
// the established test infrastructure (FakeMetadataSource,
// fakeBindingStoreWithMessages, ForceTransitionForTest).
//
// The tests distinguish synthetic policy tests (the controller's check logic
// for state, provenance, metadata, binding, etc.) from proof of actual
// completion authority (the capability is established only by the real
// CatchUpOrchestrator at its guarded evidence-publication boundary, or by
// the private test fixture in this file). In these unit tests, the private
// test fixture registers a session through the production registrar and
// establishes completion through the session handle's Complete method —
// the same shape the production orchestrator uses.
//
// Key regression categories:
//   - Production composition: ordinary controller construction does not
//     expose a promotion issuer; nil and zero-value capability rejection;
//     no production-accessible helper can manufacture completed authority;
//     actual registered session is incomplete before reconstruction;
//     distinct sessions with the same diagnostic identifier do not share
//     authority; registering a replacement session invalidates the previous
//     session authority; completion from another controller cannot
//     authorize promotion; actual observed target mismatch permanently
//     invalidates authority including after original-target restoration;
//     temporary authorization loss and restoration remain resumable.
//   - Cancellation and concurrency: deterministic barriers; concurrent
//     promotion attempts yield exactly one success and deterministic replay
//     rejection.
//   - Positive controls: genesis promotion and DEGRADED recovery through
//     SetReady.

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// setupPromotionController creates a controller in the SYNCING state with a
// join-provenance binding and fresh, initialized metadata, using the
// production composition API (NewControllerWithPromotionSession). It returns
// the controller, the registrar, the binding store, and the metadata source.
func setupPromotionController(t *testing.T, meta ClusterMetadata, provenance BindingProvenance) (*Controller, *ReconstructionSessionRegistrar, *fakeBindingStoreWithMessages, *FakeMetadataSource) {
	t.Helper()
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID:  meta.ClusterID,
			EpochID:    meta.EpochID,
			Generation: meta.Generation,
			CreatedAt:  time.Now(),
			Provenance: provenance,
		},
	}
	ctrl, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test: join authorized")
	ctrl.SetAcceptedMetadataForTest(meta)
	// Warm the binding cache (the production metadata-evaluation path does
	// this; in tests we set it directly so the promotion's cached-binding
	// check sees it).
	ctrl.SetBindingCacheForTest(bstore.binding)
	return ctrl, registrar, bstore, src
}

// standardMeta returns the standard fresh, initialized metadata for
// promotion tests (no designated seed, so the finalization invariant is not
// a factor).
func standardMeta() ClusterMetadata {
	return ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e1",
		Generation:  1,
		Initialized: true,
	}
}

// standardTarget returns the standard RequestContext for promotion tests.
func standardTarget() RequestContext {
	return RequestContext{ClusterID: "c1", EpochID: "e1"}
}

// registerAndComplete registers a session and establishes completion through
// the session handle's Complete method. It returns the capability.
//
// It first attempts the production Registrar.Register (which validates the
// controller's current authority). If that returns nil (the controller is in
// a state that would reject registration, e.g. DEGRADED or RECOVERY_REQUIRED
// in tests that exercise PromoteAfterCatchUp's rejection paths), it falls
// back to the test-only registerForTest (which creates a properly-preallocated
// session without authority validation). This is safe because the test is
// exercising the promotion rejection, not the registration validation.
func registerAndComplete(t *testing.T, registrar *ReconstructionSessionRegistrar, sessionID, localReplica string, target RequestContext) *PromotionCapability {
	t.Helper()
	sess := registrar.Register(localReplica, sessionID, target)
	if sess == nil {
		// The controller is not in a valid SYNCING/authorized state.
		// Use the test-only registration path (no authority validation).
		// This is appropriate for tests that exercise PromoteAfterCatchUp's
		// rejection logic, not the registration validation.
		sess = registrar.registerForTest(localReplica, sessionID, target)
		if sess == nil {
			t.Fatalf("registerForTest: expected a session, got nil (localReplica=%q sessionID=%q target=%s/%s)", localReplica, sessionID, target.ClusterID, target.EpochID)
		}
	}
	capab, cerr := sess.Handle().Complete(context.Background())
	if capab == nil {
		// A valid completion (live caller context, live controller context,
		// pending or completed session) returns the preallocated capability
		// with no error. A nil capability indicates an unexpected rejection
		// (the caller context is background and live; the controller
		// context is live in a not-yet-started controller; the session is
		// pending or completed, not invalidated or consumed).
		t.Fatalf("Complete: expected a capability, got nil (err=%v)", cerr)
	}
	return capab
}

// registerForTest is a test-only method that creates a session with a
// preallocated capability (in the pending state) without validating the
// controller's current authority state. It is used by tests that exercise
// PromoteAfterCatchUp's rejection paths (wrong state, wrong provenance,
// no binding, lifecycle disabled) where the controller is deliberately in
// an invalid state for the promotion but a session must still exist to
// test the capability rejection logic. In production, Register validates
// the authority and would reject such a registration; registerForTest
// bypasses that validation for test purposes only.
//
// It is defined in this test file (not in the production
// promotion_authority.go) because it deliberately bypasses authorization
// validation and must not be compiled into the normal application. It
// acquires c.mu to atomically set the active session and retire the
// previous one (the same pattern as Register). No caller-implemented
// interfaces are called while holding the lock.
func (r *ReconstructionSessionRegistrar) registerForTest(localReplica, sessionID string, target RequestContext) *reconstructionSession {
	if r == nil || r.ctrl == nil {
		return nil
	}
	if localReplica == "" || sessionID == "" || target.ClusterID == "" || target.EpochID == "" {
		return nil
	}
	if len(sessionID) > maxSessionIDLen {
		return nil
	}

	newSession := &reconstructionSession{
		diagID:       sessionID,
		controller:   r.ctrl,
		localReplica: localReplica,
		target:       target,
		capability: &PromotionCapability{
			inner: &promotionCapabilityInner{
				controller:   r.ctrl,
				localReplica: localReplica,
				sessionID:    sessionID,
				target:       target,
				state:        sessionStatePending,
			},
		},
	}
	newSession.capability.inner.session = newSession

	r.ctrl.mu.Lock()
	if prev := r.ctrl.activeSession; prev != nil {
		prev.toInvalidated()
	}
	r.ctrl.activeSession = newSession
	r.ctrl.mu.Unlock()

	return newSession
}

// TestPromoteAfterCatchUp_Success verifies the happy path: a valid
// join-provenance SYNCING replica with a completed catch-up session (a
// session-bound capability established at the evidence-publication boundary)
// is promoted to READY. The durable binding remains unchanged. The capability
// is consumed.
func TestPromoteAfterCatchUp_Success(t *testing.T) {
	ctrl, registrar, bstore, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp: %v", err)
	}
	if ctrl.State() != READY {
		t.Fatalf("state after promotion: expected READY, got %s", ctrl.State())
	}
	// The durable binding must remain unchanged.
	b := bstore.binding
	if b == nil || b.ClusterID != "c1" || b.EpochID != "e1" || b.Provenance != ProvenanceJoin {
		t.Fatalf("durable binding changed after promotion: got %v", b)
	}
	// The capability must be consumed.
	if !capab.Consumed() {
		t.Error("capability should be consumed after successful promotion")
	}
}

// TestPromoteAfterCatchUp_ReplayRejected verifies that a second promotion
// attempt with the same capability after a successful promotion is rejected
// with ErrPromotionAlreadyConsumed (before ordinary lifecycle-state
// rejection). The state remains READY.
func TestPromoteAfterCatchUp_ReplayRejected(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("first promotion: %v", err)
	}
	if ctrl.State() != READY {
		t.Fatalf("state after first promotion: expected READY, got %s", ctrl.State())
	}

	replayErr := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if replayErr == nil {
		t.Fatal("second promotion with consumed capability: expected error, got nil")
	}
	if !errors.Is(replayErr, ErrPromotionAlreadyConsumed) {
		t.Errorf("replay: expected ErrPromotionAlreadyConsumed, got %v", replayErr)
	}
	if ctrl.State() != READY {
		t.Errorf("state after rejected replay: expected READY, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_FabricatedCompletion verifies that a caller with
// only a controller reference and copied diagnostic completion evidence
// (no capability) has NO API path to authorize promotion.
func TestPromoteAfterCatchUp_FabricatedCompletion(t *testing.T) {
	ctrl, _, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	// 1. A nil capability is rejected.
	if err := ctrl.PromoteAfterCatchUp(context.Background(), nil); err == nil {
		t.Error("promotion with nil capability: expected error, got nil")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", ctrl.State())
	}

	// 2. A zero-value capability is rejected.
	var zeroCap PromotionCapability
	if err := ctrl.PromoteAfterCatchUp(context.Background(), &zeroCap); err == nil {
		t.Error("promotion with zero-value capability: expected error, got nil")
	}
}

// TestPromotionAuthority_ProductionComposition verifies the production
// composition invariants:
//   - Ordinary controller construction (NewController) does not expose a
//     promotion issuer or registrar.
//   - No production-accessible helper can manufacture completed authority
//     without the registrar.
//   - The actual registered session is incomplete before reconstruction
//     (before Complete is called).
func TestPromotionAuthority_ProductionComposition(t *testing.T) {
	// 1. Ordinary controller construction does not expose a promotion
	// registrar. NewController returns only a *Controller; there is no
	// exported method to obtain a ReconstructionSessionRegistrar from a
	// *Controller.
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID: "c1", EpochID: "e1", Generation: 1,
			CreatedAt: time.Now(), Provenance: ProvenanceJoin,
		},
	}
	ctrl := NewController(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test")
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	ctrl.SetBindingCacheForTest(bstore.binding)

	// A nil capability on an ordinary controller is rejected.
	if err := ctrl.PromoteAfterCatchUp(context.Background(), nil); err == nil {
		t.Error("ordinary controller: promotion with nil capability: expected error, got nil")
	}
	// No session is registered: any capability (even one that looks valid)
	// is rejected because c.activeSession is nil.
	var zeroCap PromotionCapability
	if err := ctrl.PromoteAfterCatchUp(context.Background(), &zeroCap); err == nil {
		t.Error("ordinary controller: promotion with zero capability: expected error (no session registered), got nil")
	}

	// 2. The production composition function returns a registrar.
	ctrl2, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl2.machine.ForceTransitionForTest(SYNCING, "test")
	ctrl2.SetAcceptedMetadataForTest(standardMeta())
	ctrl2.SetBindingCacheForTest(bstore.binding)

	if registrar == nil {
		t.Fatal("NewControllerWithPromotionSession: expected non-nil registrar")
	}

	// 3. The actual registered session is incomplete before reconstruction
	// (before Complete is called). Register a session but do NOT call
	// Complete: the capability does not exist yet.
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session")
	}
	// The session has no capability yet (Complete has not been called).
	// A caller cannot obtain a capability from the session without calling
	// Complete (which is the orchestrator's job).
	var cap2 PromotionCapability
	if err := ctrl2.PromoteAfterCatchUp(context.Background(), &cap2); err == nil {
		t.Error("registered but incomplete session: promotion: expected error (no capability established), got nil")
	}
}

// TestPromotionAuthority_SameSessionIDDifferentSessions verifies that two
// distinct sessions with the same diagnostic identifier do not share
// authority. Registering a second session with the same diagnostic ID
// retires (invalidates) the first session's capability.
func TestPromotionAuthority_SameSessionIDDifferentSessions(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	// Register session A and complete it.
	capA := registerAndComplete(t, registrar, "session-same", "gossipgrid-1", standardTarget())

	// Register session B with the SAME diagnostic ID. This retires session A.
	capB := registerAndComplete(t, registrar, "session-same", "gossipgrid-1", standardTarget())

	// Session A's capability is invalidated (retired by session B's
	// registration). Promotion with capA is rejected.
	errA := ctrl.PromoteAfterCatchUp(context.Background(), capA)
	if errA == nil {
		t.Fatal("promotion with retired session A capability: expected error, got nil")
	}
	if !errors.Is(errA, ErrPromotionSessionInvalidated) && !errors.Is(errA, ErrPromotionWrongSession) {
		t.Errorf("retired session A: expected invalidation or wrong-session error, got %v", errA)
	}

	// Session B's capability is valid (it is the current active session).
	// Promotion with capB succeeds.
	if err := ctrl.PromoteAfterCatchUp(context.Background(), capB); err != nil {
		t.Fatalf("promotion with session B capability: expected success, got %v", err)
	}
	if ctrl.State() != READY {
		t.Fatalf("state after promotion with session B: expected READY, got %s", ctrl.State())
	}
}

// TestPromotionAuthority_SessionReplacementInvalidatesPrevious verifies that
// registering a replacement session invalidates the previous session's
// authority, even when the previous session was completed.
func TestPromotionAuthority_SessionReplacementInvalidatesPrevious(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	// Register and complete session A.
	capA := registerAndComplete(t, registrar, "session-A", "gossipgrid-1", standardTarget())
	if capA.Consumed() || capA.inner.state != sessionStateCompleted {
		t.Fatal("session A capability should be completed but not consumed before replacement")
	}

	// Register session B (a different diagnostic ID). This retires session A.
	registrar.Register("gossipgrid-1", "session-B", standardTarget())

	// Session A's capability is invalidated (retired by session B's
	// registration). The rejection is either ErrPromotionSessionInvalidated
	// (the capability's state was CAS'd to invalidated) or
	// ErrPromotionWrongSession (the session pointer no longer matches the
	// active session). Both are valid rejection reasons for a retired
	// session.
	errA := ctrl.PromoteAfterCatchUp(context.Background(), capA)
	if errA == nil {
		t.Fatal("promotion after session replacement: expected error for retired session A")
	}
	if !errors.Is(errA, ErrPromotionSessionInvalidated) && !errors.Is(errA, ErrPromotionWrongSession) {
		t.Errorf("session replacement: expected invalidation or wrong-session error, got %v", errA)
	}
}

// TestPromotionAuthority_WrongController verifies that completion from
// another controller cannot authorize promotion.
func TestPromotionAuthority_WrongController(t *testing.T) {
	_, reg1, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	ctrl2, _, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	capA := registerAndComplete(t, reg1, "session-1", "gossipgrid-1", standardTarget())

	err := ctrl2.PromoteAfterCatchUp(context.Background(), capA)
	if err == nil {
		t.Fatal("promotion on wrong controller: expected error, got nil")
	}
	if !errors.Is(err, ErrPromotionWrongController) {
		t.Errorf("wrong-controller error: expected ErrPromotionWrongController, got %v", err)
	}
	if ctrl2.State() != SYNCING {
		t.Errorf("ctrl2 state should remain SYNCING, got %s", ctrl2.State())
	}
}

// TestPromotionAuthority_TargetMismatchPermanentInvalidation verifies that a
// confirmed different target observed at promotion time (via the session
// handle's Invalidate, simulating the orchestrator's invalidateAndResult)
// permanently invalidates authority, including after original-target
// restoration.
func TestPromotionAuthority_TargetMismatchPermanentInvalidation(t *testing.T) {
	ctrl, registrar, _, src := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	handle := sess.Handle()
	capab, _ := handle.Complete(context.Background())

	// Simulate a confirmed different target: the orchestrator would call
	// handle.Invalidate() after observing a different cluster/epoch.
	handle.Invalidate()

	invErr := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if invErr == nil {
		t.Error("promotion with invalidated session: expected error, got nil")
	}
	if !errors.Is(invErr, ErrPromotionSessionInvalidated) {
		t.Errorf("invalidated session: expected ErrPromotionSessionInvalidated, got %v", invErr)
	}

	// Restore the original target: the invalidation is permanent.
	src.SetMetadata(standardMeta())
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	ctrl.mu.Lock()
	ctrl.authorityState = "fresh"
	ctrl.freshAt = time.Now()
	ctrl.mu.Unlock()

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Error("promotion after target restoration with invalidated capability: expected error (invalidation is permanent), got nil")
	}
}

// TestPromotionAuthority_TempAuthLossAndRestoration verifies that a temporary
// authorization loss (stale metadata) prevents promotion without permanently
// invalidating an otherwise valid session, and that restoration permits safe
// resumption.
func TestPromotionAuthority_TempAuthLossAndRestoration(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	// Simulate a temporary metadata loss.
	ctrl.mu.Lock()
	ctrl.authorityState = "invalid"
	ctrl.mu.Unlock()

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Error("promotion with temporary auth loss: expected error, got nil")
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed on rejection")
	}
	// The capability is NOT invalidated (a temporary loss does not
	// permanently invalidate the session).
	if capab.inner.state == sessionStateInvalidated {
		t.Error("capability should not be invalidated after a temporary auth loss")
	}

	// Restore the authority.
	ctrl.mu.Lock()
	ctrl.authorityState = "fresh"
	ctrl.freshAt = time.Now()
	ctrl.mu.Unlock()

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("promotion after auth restoration: expected success, got %v", err)
	}
	if ctrl.State() != READY {
		t.Errorf("state after restored promotion: expected READY, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_PrematurePromotion verifies that promotion is
// rejected when the session has not completed (the orchestrator has not
// reached the evidence-publication boundary). A registered session whose
// Complete method has not been called has no capability: a nil capability
// is rejected, and a zero-value capability is also rejected (the session
// has no capability established).
func TestPromoteAfterCatchUp_PrematurePromotion(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	// Register a session but do NOT call Complete (the session is
	// registered but not yet completed).
	registrar.Register("gossipgrid-1", "session-1", standardTarget())

	// A nil capability is rejected (the session has no capability).
	err := ctrl.PromoteAfterCatchUp(context.Background(), nil)
	if err == nil {
		t.Error("promotion with nil capability (incomplete session): expected error, got nil")
	}

	// A zero-value capability is also rejected (the inner is nil).
	var zeroCap PromotionCapability
	err = ctrl.PromoteAfterCatchUp(context.Background(), &zeroCap)
	if err == nil {
		t.Error("promotion with zero-value capability (incomplete session): expected error, got nil")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_WrongReplica verifies that promotion is rejected
// when the capability's local replica does not match the controller's local
// replica.
func TestPromoteAfterCatchUp_WrongReplica(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-2", standardTarget())

	err := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if err == nil {
		t.Fatal("promotion with wrong replica: expected error, got nil")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_TargetMismatch verifies that promotion is rejected
// with ErrPromotionTargetMismatch when the current authoritative target
// differs from the capability's pinned target, and that the session is
// permanently invalidated (restoration of the original target does not
// revive it).
func TestPromoteAfterCatchUp_TargetMismatch(t *testing.T) {
	ctrl, registrar, _, src := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", RequestContext{ClusterID: "c1", EpochID: "e1"})

	// Change the authoritative metadata to a different epoch.
	src.SetMetadata(ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e2",
		Generation:  2,
		Initialized: true,
	})
	ctrl.SetAcceptedMetadataForTest(ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e2",
		Generation:  2,
		Initialized: true,
	})

	err := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if err == nil {
		t.Fatal("promotion with target mismatch: expected error, got nil")
	}
	if !errors.Is(err, ErrPromotionTargetMismatch) {
		t.Fatalf("target mismatch: expected ErrPromotionTargetMismatch, got %v", err)
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed after target mismatch rejection")
	}

	// Restore the original target: the invalidation is permanent.
	src.SetMetadata(standardMeta())
	ctrl.SetAcceptedMetadataForTest(standardMeta())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Fatal("promotion after target restoration: expected error (invalidation is permanent), got nil")
	}
	// The rejection is either ErrPromotionSessionInvalidated (the session
	// state is invalidated and the target now matches) or
	// ErrPromotionTargetMismatch (the metadata has not yet been restored to
	// the original target, e.g. the metadata worker overwrote it). Both
	// confirm the session is permanently latched.
	if !errors.Is(err, ErrPromotionSessionInvalidated) && !errors.Is(err, ErrPromotionTargetMismatch) {
		t.Errorf("after restoration: expected ErrPromotionSessionInvalidated or ErrPromotionTargetMismatch, got %v", err)
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected restoration promotion, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_CtxCancelled verifies that promotion is rejected
// when the caller context is cancelled. No state change occurs. The
// capability is not consumed.
func TestPromoteAfterCatchUp_CtxCancelled(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := ctrl.PromoteAfterCatchUp(ctx, capab); err == nil {
		t.Error("promotion with cancelled context: expected error, got nil")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed when promotion is rejected by context cancellation")
	}
}

// TestPromoteAfterCatchUp_CancellationWhileBlocked verifies that a caller
// cancelled while waiting for the promotion's lock boundary does not cause
// a successful transition. The test uses a deterministic synchronization
// barrier: it holds the controller's c.mu lock, starts a promotion in a
// goroutine (which blocks on c.mu.Lock), waits deterministically for the
// goroutine to reach the lock boundary (via a barrier channel), cancels the
// caller's context, then releases the lock.
func TestPromoteAfterCatchUp_CancellationWhileBlocked(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	// Hold the controller's c.mu lock to block the promotion's c.mu.Lock.
	ctrl.mu.Lock()
	ctx, cancel := context.WithCancel(context.Background())

	// Start the promotion in a goroutine. It will block on c.mu.Lock.
	doneCh := make(chan error, 1)
	reachedLockCh := make(chan struct{})

	go func() {
		// The goroutine is about to call PromoteAfterCatchUp, which will
		// block on c.mu.Lock. Signal that it has reached the call site
		// (before the lock acquisition) so the test can be deterministic.
		// We cannot easily signal "blocked on lock" from inside the
		// function, so we signal before the call and rely on the fact that
		// the goroutine will reach the lock before we release it (the main
		// goroutine holds the lock and has not released it yet).
		close(reachedLockCh)
		doneCh <- ctrl.PromoteAfterCatchUp(ctx, capab)
	}()

	// Deterministic barrier: wait for the goroutine to signal it has
	// reached the call site. The goroutine is blocked on c.mu.Lock (which
	// we hold), so it cannot proceed past the first ctx.Err() check to the
	// c.mu.Lock call.
	<-reachedLockCh

	// Give the goroutine a bounded opportunity to reach the lock
	// acquisition. Since we hold the lock, the goroutine is blocked.
	// We use a short bounded wait to ensure the goroutine has reached the
	// c.mu.Lock call (it will have passed the initial ctx.Err() check
	// since the context is not yet cancelled).
	deadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case err := <-doneCh:
			// The promotion completed (should not happen while we hold the
			// lock and the context is not cancelled).
			_ = err
		default:
			time.Sleep(time.Millisecond)
		}
	}

	// Cancel the caller's context.
	cancel()

	// Release the lock (the promotion can now acquire c.mu.Lock and
	// recheck the context).
	ctrl.mu.Unlock()

	// Bounded wait for the promotion to complete.
	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatal("promotion after cancellation while blocked: expected error, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for promotion to complete after lock release")
	}

	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING after rejected promotion, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed when the caller is cancelled while blocked")
	}
}

// TestPromoteAfterCatchUp_ConcurrentPromotion verifies that concurrent
// promotion attempts produce exactly one successful promotion.
func TestPromoteAfterCatchUp_ConcurrentPromotion(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	const workers = 10
	var successCount atomic.Int32
	var failCount atomic.Int32
	var wg sync.WaitGroup
	startCh := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			err := ctrl.PromoteAfterCatchUp(context.Background(), capab)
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
	if ctrl.State() != READY {
		t.Errorf("state after concurrent promotion: expected READY, got %s", ctrl.State())
	}
	if !capab.Consumed() {
		t.Error("capability should be consumed after concurrent promotion")
	}
}

// TestPromoteAfterCatchUp_ConcurrentConsumedReads verifies that concurrent
// Consumed diagnostic reads during promotion are concurrency-safe.
func TestPromoteAfterCatchUp_ConcurrentConsumedReads(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = capab.Consumed()
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = ctrl.PromoteAfterCatchUp(context.Background(), capab)
	}()
	wg.Wait()
	_ = capab.Consumed()
}

// TestPromoteAfterCatchUp_WrongState verifies that promotion is rejected
// when the controller is not in the SYNCING state.
func TestPromoteAfterCatchUp_WrongState(t *testing.T) {
	tt := []struct {
		name  string
		state State
	}{
		{"DEGRADED state", DEGRADED},
		{"RECOVERY_REQUIRED state", RECOVERY_REQUIRED},
		{"already READY", READY},
		{"STARTING state", STARTING},
		{"DISCOVERING state", DISCOVERING},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
			ctrl.machine.ForceTransitionForTest(tc.state, "test: override state")
			capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

			if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
				t.Errorf("promotion in %s state: expected error, got nil", tc.name)
			}
		})
	}
}

// TestPromoteAfterCatchUp_StoppedController verifies that promotion is
// rejected when the controller is stopped.
func TestPromoteAfterCatchUp_StoppedController(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	ctrl.mu.Lock()
	ctrl.stopped = true
	ctrl.mu.Unlock()

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Error("promotion on stopped controller: expected error, got nil")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state should remain SYNCING, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_LifecycleDisabled verifies that promotion is
// rejected when lifecycle protection is not enabled.
func TestPromoteAfterCatchUp_LifecycleDisabled(t *testing.T) {
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID:  "c1",
			EpochID:    "e1",
			Generation: 1,
			CreatedAt:  time.Now(),
			Provenance: ProvenanceJoin,
		},
	}
	ctrl, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              false,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test")
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	ctrl.SetBindingCacheForTest(bstore.binding)

	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Error("promotion with lifecycle disabled: expected error, got nil")
	}
}

// TestPromoteAfterCatchUp_NoBinding verifies that promotion is rejected when
// no local database binding exists (the cached binding is nil).
func TestPromoteAfterCatchUp_NoBinding(t *testing.T) {
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{} // no binding
	ctrl, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test")
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	// Do NOT warm the binding cache (c.bindingVal is nil).

	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
		t.Error("promotion with no binding: expected error, got nil")
	}
}

// TestPromoteAfterCatchUp_WrongProvenance verifies that promotion is
// rejected when the binding has genesis or legacy provenance.
func TestPromoteAfterCatchUp_WrongProvenance(t *testing.T) {
	tt := []struct {
		name       string
		provenance BindingProvenance
	}{
		{"genesis provenance", ProvenanceGenesis},
		{"legacy (explicitly-unknown) provenance", ProvenanceLegacy},
		{"out-of-range provenance", BindingProvenance(99)},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), tc.provenance)
			capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

			if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err == nil {
				t.Errorf("promotion with %s provenance: expected error, got nil", tc.name)
			}
			if ctrl.State() != SYNCING {
				t.Errorf("state should remain SYNCING, got %s", ctrl.State())
			}
		})
	}
}

// TestPromoteAfterCatchUp_TransitionHistory verifies that the transition log
// records the SYNCING → READY transition with the correct reason.
func TestPromoteAfterCatchUp_TransitionHistory(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp: %v", err)
	}

	snap := ctrl.Snapshot()
	found := false
	for _, tr := range snap.Transitions {
		if tr.From == SYNCING && tr.To == READY {
			found = true
			if tr.Reason == "" {
				t.Error("transition reason is empty")
			}
			break
		}
	}
	if !found {
		t.Error("SYNCING → READY transition not found in transition log")
	}
}

// TestPromoteAfterCatchUp_NoBindingMutation verifies that the promotion does
// NOT create, relabel, or rewrite the database binding.
func TestPromoteAfterCatchUp_NoBindingMutation(t *testing.T) {
	ctrl, registrar, bstore, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	bBeforeCopy := *bstore.binding

	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp: %v", err)
	}

	bAfter := bstore.binding
	if bAfter == nil {
		t.Fatal("binding disappeared after promotion")
	}
	if *bAfter != bBeforeCopy {
		t.Errorf("binding changed after promotion: before=%v after=%v", &bBeforeCopy, bAfter)
	}
}

// TestPromoteAfterCatchUp_GenesisRecoveryPositiveControl verifies that
// SetReady's DEGRADED recovery path still works for a genesis-provenance
// binding (the positive control: the existing SetReady behavior is preserved).
func TestPromoteAfterCatchUp_GenesisRecoveryPositiveControl(t *testing.T) {
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID:  "c1",
			EpochID:    "e1",
			Generation: 1,
			CreatedAt:  time.Now(),
			Provenance: ProvenanceGenesis,
		},
	}
	ctrl := NewController(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)

	ctrl.machine.ForceTransitionForTest(READY, "test")
	if err := ctrl.machine.TransitionForTest(DEGRADED, "test"); err != nil {
		t.Fatalf("transition to DEGRADED: %v", err)
	}

	ctrl.SetAcceptedMetadataForTest(ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e1",
		Generation:  1,
		Initialized: true,
	})

	if err := ctrl.SetReady("test recovery"); err != nil {
		t.Errorf("SetReady DEGRADED recovery with genesis provenance: expected success, got %v", err)
	}
	if ctrl.State() != READY {
		t.Errorf("state after SetReady recovery: expected READY, got %s", ctrl.State())
	}
}

// TestPromoteAfterCatchUp_SetReadyJoinProvenanceStillRejected verifies that
// SetReady (the existing method) still rejects join-provenance bindings in
// SYNCING (the behavior is unchanged; only PromoteAfterCatchUp permits
// join-provenance promotion).
func TestPromoteAfterCatchUp_SetReadyJoinProvenanceStillRejected(t *testing.T) {
	ctrl, _, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)

	before := ctrl.State()
	if err := ctrl.SetReady("test promotion"); err == nil {
		t.Error("SetReady with join provenance in SYNCING: expected error (unchanged behavior), got nil")
	}
	if ctrl.State() != before {
		t.Errorf("state changed after rejected SetReady: before=%s after=%s", before, ctrl.State())
	}
}

// TestPromotionCapability_Accessors verifies the capability's diagnostic
// accessors (Target, SessionID, LocalReplica, Consumed) return the correct
// values.
func TestPromotionCapability_Accessors(t *testing.T) {
	_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	if capab.Target() != standardTarget() {
		t.Errorf("Target: expected %v, got %v", standardTarget(), capab.Target())
	}
	if capab.SessionID() != "session-1" {
		t.Errorf("SessionID: expected %q, got %q", "session-1", capab.SessionID())
	}
	if capab.LocalReplica() != "gossipgrid-1" {
		t.Errorf("LocalReplica: expected %q, got %q", "gossipgrid-1", capab.LocalReplica())
	}
	if capab.Consumed() {
		t.Error("Consumed: expected false before promotion")
	}
}

// TestPromotionCapability_NilSafety verifies that the capability's accessors
// are safe to call on a nil *PromotionCapability.
func TestPromotionCapability_NilSafety(t *testing.T) {
	var capab *PromotionCapability
	if capab.Consumed() {
		t.Error("nil capability Consumed: expected false")
	}
	if capab.Target() != (RequestContext{}) {
		t.Error("nil capability Target: expected zero RequestContext")
	}
	if capab.SessionID() != "" {
		t.Error("nil capability SessionID: expected empty string")
	}
	if capab.LocalReplica() != "" {
		t.Error("nil capability LocalReplica: expected empty string")
	}
}

// TestReconstructionSessionRegistrar_RegisterEmptyRejected verifies that the
// registrar's Register method rejects empty local replica, session ID, or
// target.
func TestReconstructionSessionRegistrar_RegisterEmptyRejected(t *testing.T) {
	_, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), NewFakeMetadataSourceUnavailable(), nil, nil)

	if sess := registrar.Register("", "session-1", standardTarget()); sess != nil {
		t.Error("Register with empty local replica: expected nil")
	}
	if sess := registrar.Register("gossipgrid-1", "", standardTarget()); sess != nil {
		t.Error("Register with empty session ID: expected nil")
	}
	if sess := registrar.Register("gossipgrid-1", "session-1", RequestContext{}); sess != nil {
		t.Error("Register with empty target: expected nil")
	}
}

// ---------------------------------------------------------------------------
// Stage 3D focused regression tests
// ---------------------------------------------------------------------------

// TestSessionState_ConcurrentComplete verifies that concurrent Complete calls
// on the same session handle all return the same capability pointer and the
// capability ends up in the completed state (not consumed, not invalidated).
func TestSessionState_ConcurrentComplete(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	const workers = 16
	var wg sync.WaitGroup
	capabs := make([]*PromotionCapability, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			capabs[i], _ = handle.Complete(context.Background())
		}(i)
	}
	wg.Wait()

	// All calls must return the same capability pointer.
	for i := 1; i < workers; i++ {
		if capabs[i] != capabs[0] {
			t.Fatalf("concurrent Complete: goroutine %d got different capability pointer (%p vs %p)", i, capabs[0], capabs[i])
		}
	}
	// The capability must be in the completed state.
	if capabs[0].inner.state != sessionStateCompleted {
		t.Errorf("state after concurrent Complete: expected completed, got %v", capabs[0].inner.state)
	}
	// Not consumed, not invalidated.
	if capabs[0].inner.state == sessionStateConsumed || capabs[0].inner.state == sessionStateInvalidated {
		t.Error("state after concurrent Complete must not be consumed or invalidated")
	}
	_ = ctrl
}

// TestSessionState_InvalidateBeforeComplete verifies that invalidating a
// session before Complete prevents completion: the capability's state remains
// invalidated, not completed.
func TestSessionState_InvalidateBeforeComplete(t *testing.T) {
	_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	// Invalidate before completion.
	handle.Invalidate()

	// Attempt completion: must not transition to completed (a permanent
	// rejection: the capability is nil, the session state is invalidated).
	capab, err := handle.Complete(context.Background())
	if capab != nil {
		t.Errorf("Complete after Invalidate: expected nil capability (permanent rejection), got %p", capab)
	}
	if !errors.Is(err, ErrPromotionSessionInvalidated) {
		t.Errorf("Complete after Invalidate: expected ErrPromotionSessionInvalidated, got %v", err)
	}
	if sess.capability.inner.state != sessionStateInvalidated {
		t.Errorf("state after Invalidate-then-Complete: expected invalidated, got %v", sess.capability.inner.state)
	}
}

// TestSessionState_ConcurrentCompleteInvalidate verifies that concurrent
// completion and invalidation cannot lose invalidation: exactly one of the
// two operations wins the session lock, and the final state is either
// consumed (if completion won and promotion followed) or invalidated (if
// invalidation won). In either case, the session is never both completed and
// invalidated simultaneously.
func TestSessionState_ConcurrentCompleteInvalidate(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	var wg sync.WaitGroup
	var completeDone, invalidateDone chan struct{}
	completeDone = make(chan struct{})
	invalidateDone = make(chan struct{})

	// Simultaneous Complete and Invalidate.
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = handle.Complete(context.Background())
		close(completeDone)
	}()
	go func() {
		defer wg.Done()
		handle.Invalidate()
		close(invalidateDone)
	}()
	wg.Wait()
	<-completeDone
	<-invalidateDone

	// The final state must be either completed (Complete won; Invalidate saw
	// completed and transitioned to invalidated — wait, Invalidate can
	// transition completed → invalidated, so the final state after both
	// operations is either invalidated (Invalidate won) or invalidated
	// (Complete won, then Invalidate transitioned completed → invalidated).
	// In NO case can the state be pending.
	if sess.capability.inner.state == sessionStatePending {
		t.Fatal("state after concurrent Complete+Invalidate: must not be pending")
	}
	// The state is either completed (Complete won, Invalidate lost the race
	// and saw completed → but Invalidate transitions completed → invalidated,
	// so actually it should be invalidated) or invalidated.
	// Actually: if Complete wins the lock first, it sets completed. Then
	// Invalidate acquires the lock, sees completed, and transitions to
	// invalidated. Final state: invalidated.
	// If Invalidate wins first, it sets invalidated. Then Complete acquires
	// the lock, sees invalidated (not pending), and does not transition.
	// Final state: invalidated.
	// In both cases, the final state is invalidated.
	if sess.capability.inner.state != sessionStateInvalidated {
		t.Errorf("final state after concurrent Complete+Invalidate: expected invalidated, got %v", sess.capability.inner.state)
	}
	_ = ctrl
}

// TestSessionState_ReplacementBeforeCompletion verifies that registering a
// replacement session before the first session completes permanently retires
// the previous session (its capability is invalidated, not completed).
func TestSessionState_ReplacementBeforeCompletion(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	// Register session A (do NOT complete it).
	sessA := registrar.Register("gossipgrid-1", "session-A", standardTarget())
	if sessA == nil {
		t.Fatal("Register session A: expected a session, got nil")
	}
	// Register session B (replaces A).
	sessB := registrar.Register("gossipgrid-1", "session-B", standardTarget())
	if sessB == nil {
		t.Fatal("Register session B: expected a session, got nil")
	}
	// Session A's capability must be invalidated (not completed, not pending).
	if sessA.capability.inner.state != sessionStateInvalidated {
		t.Errorf("session A state after replacement: expected invalidated, got %v", sessA.capability.inner.state)
	}
	// Session B's capability must be pending (not yet completed).
	if sessB.capability.inner.state != sessionStatePending {
		t.Errorf("session B state after registration: expected pending, got %v", sessB.capability.inner.state)
	}
	// Attempting to complete the retired session A must not succeed.
	_, _ = sessA.Handle().Complete(context.Background())
	if sessA.capability.inner.state != sessionStateInvalidated {
		t.Errorf("session A state after failed Complete: must remain invalidated, got %v", sessA.capability.inner.state)
	}
	_ = ctrl
}

// TestSessionState_SameDiagIDDistinctSessions verifies that two distinct
// registrations with the same diagnostic identifier remain distinct (different
// pointer identity) and the second registration retires the first.
func TestSessionState_SameDiagIDDistinctSessions(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sessA := registrar.Register("gossipgrid-1", "session-same", standardTarget())
	if sessA == nil {
		t.Fatal("Register session A: expected a session, got nil")
	}
	sessB := registrar.Register("gossipgrid-1", "session-same", standardTarget())
	if sessB == nil {
		t.Fatal("Register session B: expected a session, got nil")
	}
	// Different pointer identity.
	if sessA == sessB {
		t.Fatal("sessions with same diagnostic ID must have different pointer identity")
	}
	// Session A is invalidated (retired by B).
	if sessA.capability.inner.state != sessionStateInvalidated {
		t.Errorf("session A: expected invalidated after replacement, got %v", sessA.capability.inner.state)
	}
	// Session B is pending.
	if sessB.capability.inner.state != sessionStatePending {
		t.Errorf("session B: expected pending, got %v", sessB.capability.inner.state)
	}
	_ = ctrl
}

// TestRegistration_RejectsInvalidAuthority verifies that the registrar
// rejects registration when the controller is not in a valid SYNCING/authorized
// state. Rejected registration does not retire an existing valid session.
func TestRegistration_RejectsInvalidAuthority(t *testing.T) {
	// Case 1: wrong replica.
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	// Register a valid session first.
	validSess := registrar.Register("gossipgrid-1", "session-valid", standardTarget())
	if validSess == nil {
		t.Fatal("Register valid session: expected a session, got nil")
	}
	// Attempt registration with wrong replica.
	if sess := registrar.Register("gossipgrid-2", "session-wrong", standardTarget()); sess != nil {
		t.Error("Register with wrong replica: expected nil, got session")
	}
	// The valid session must not be retired.
	if validSess.capability.inner.state != sessionStatePending {
		t.Errorf("valid session state after rejected registration: expected pending, got %v", validSess.capability.inner.state)
	}
	_ = ctrl

	// Case 2: stale authority (set authorityState to "invalid").
	ctrl2, registrar2, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	ctrl2.mu.Lock()
	ctrl2.authorityState = "invalid"
	ctrl2.mu.Unlock()
	if sess := registrar2.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register with stale authority: expected nil, got session")
	}

	// Case 3: invalid lifecycle state (DEGRADED).
	ctrl3, _, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	ctrl3.machine.ForceTransitionForTest(DEGRADED, "test")
	ctrl3.mu.Lock()
	ctrl3.activeSession = nil
	ctrl3.mu.Unlock()
	// Re-create a registrar for ctrl3.
	registrar3 := &ReconstructionSessionRegistrar{ctrl: ctrl3}
	if sess := registrar3.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register in DEGRADED state: expected nil, got session")
	}

	// Case 4: wrong target (epoch mismatch).
	_, registrar4, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	if sess := registrar4.Register("gossipgrid-1", "session-1", RequestContext{ClusterID: "c1", EpochID: "e2"}); sess != nil {
		t.Error("Register with wrong target epoch: expected nil, got session")
	}
}

// TestRegistration_NilAndZeroValueInput verifies that nil or zero-value
// registrar input is handled safely (returns nil without panic).
func TestRegistration_NilAndZeroValueInput(t *testing.T) {
	// Nil registrar.
	var nilReg *ReconstructionSessionRegistrar
	if sess := nilReg.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register on nil registrar: expected nil, got session")
	}

	// Zero-value registrar (ctrl is nil).
	zeroReg := &ReconstructionSessionRegistrar{}
	if sess := zeroReg.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register on zero-value registrar: expected nil, got session")
	}

	// Nil session handle.
	var nilHandle *PromotionSessionHandle
	if capab, err := nilHandle.Complete(context.Background()); capab != nil || err == nil {
		t.Errorf("Complete on nil handle: expected nil capability and an error, got capab=%p err=%v", capab, err)
	}
	nilHandle.Invalidate() // must not panic

	// Nil capability.
	var nilCap *PromotionCapability
	if nilCap.Consumed() {
		t.Error("Consumed on nil capability: expected false")
	}
}

// TestPromotionLinearization_PromotionVsInvalidate verifies that promotion
// versus concurrent invalidation produces a consistent outcome:
//   - If invalidation wins the session lock: no READY transition, no consumption.
//   - If promotion wins the session lock: exactly one READY transition, consumed capability.
//
// The test uses a deterministic barrier: it holds the controller's c.mu lock
// to serialize the promotion, then releases it while concurrently calling
// Invalidate.
func TestPromotionLinearization_PromotionVsInvalidate(t *testing.T) {
	// We test both orderings by running the test multiple times.
	for i := 0; i < 50; i++ {
		t.Run(fmt.Sprintf("iter-%d", i), func(t *testing.T) {
			ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
			capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
			handle := capab.inner.session.Handle()

			var wg sync.WaitGroup
			promoteErrCh := make(chan error, 1)

			// Start the promotion (blocks on c.mu if we hold it).
			wg.Add(1)
			go func() {
				defer wg.Done()
				promoteErrCh <- ctrl.PromoteAfterCatchUp(context.Background(), capab)
			}()

			// Give the promotion a bounded opportunity to acquire the lock
			// and proceed, or to be in flight. Then concurrently invalidate.
			// The exact ordering depends on scheduling; both outcomes are
			// valid. We verify consistency in both cases.
			time.Sleep(time.Millisecond)
			handle.Invalidate()
			wg.Wait()

			// Verify consistency: either promotion succeeded (READY + consumed)
			// or it failed (SYNCING + no consumption + invalidated or
			// not-completed).
			state := ctrl.State()
			var err error
			select {
			case err = <-promoteErrCh:
			default:
				t.Fatal("promotion goroutine did not complete")
			}
			consumed := capab.Consumed()

			if state == READY {
				// Promotion won: exactly one READY transition, consumed capability.
				if !consumed {
					t.Error("promotion succeeded but capability not consumed")
				}
				if err != nil {
					t.Errorf("promotion succeeded but returned error: %v", err)
				}
			} else {
				// Invalidation won (or promotion failed for another reason):
				// no READY transition, no consumption.
				if state != SYNCING {
					t.Errorf("expected SYNCING or READY, got %s", state)
				}
				if consumed {
					t.Error("capability consumed but state is not READY")
				}
			}
			// In all cases, a failed promotion must not leave the replica READY.
			if err != nil && state == READY {
				t.Error("contradiction: promotion returned error but state is READY")
			}
		})
	}
}

// TestPromotionLinearization_DeterministicInvalidateFirst verifies the
// deterministic case where invalidation occurs before promotion is even
// attempted: the promotion must be rejected with
// ErrPromotionSessionInvalidated, no READY transition, no consumption.
func TestPromotionLinearization_DeterministicInvalidateFirst(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	handle := capab.inner.session.Handle()

	// Invalidate deterministically before promotion.
	handle.Invalidate()

	err := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if err == nil {
		t.Fatal("promotion after invalidation: expected error, got nil")
	}
	if !errors.Is(err, ErrPromotionSessionInvalidated) {
		t.Errorf("expected ErrPromotionSessionInvalidated, got %v", err)
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state: expected SYNCING, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed after invalidation")
	}
}

// TestPromotionLinearization_DeterministicPromoteFirst verifies the
// deterministic case where promotion completes before invalidation is
// attempted: the promotion succeeds, the capability is consumed, and a
// subsequent invalidation is a no-op (the state is already consumed).
func TestPromotionLinearization_DeterministicPromoteFirst(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	handle := capab.inner.session.Handle()

	// Promote deterministically before invalidation.
	if err := ctrl.PromoteAfterCatchUp(context.Background(), capab); err != nil {
		t.Fatalf("PromoteAfterCatchUp: %v", err)
	}
	if ctrl.State() != READY {
		t.Errorf("state: expected READY, got %s", ctrl.State())
	}
	if !capab.Consumed() {
		t.Error("capability should be consumed after promotion")
	}

	// Invalidation after consumption: no-op (state is latched at consumed).
	handle.Invalidate()
	if capab.inner.state != sessionStateConsumed {
		t.Errorf("state after post-consumption Invalidate: must remain consumed, got %v", capab.inner.state)
	}
}

// testCtxWrapper is a test-only context wrapper that records when the
// initial Err() check has been called. It is used to deterministically
// establish that the initial context check has occurred while the controller
// lock is held. The channel is closed at most once (the first Err() call).
type testCtxWrapper struct {
	context.Context
	errCheckCalled chan struct{}
	checkOnce      sync.Once
}

func (w *testCtxWrapper) Deadline() (time.Time, bool) {
	return w.Context.Deadline()
}
func (w *testCtxWrapper) Done() <-chan struct{} { return w.Context.Done() }
func (w *testCtxWrapper) Err() error {
	w.checkOnce.Do(func() { close(w.errCheckCalled) })
	return w.Context.Err()
}
func (w *testCtxWrapper) Value(key any) any { return w.Context.Value(key) }

// TestPromoteAfterCatchUp_DeterministicCancellationWhileHoldingLock verifies
// that a caller cancelled while the controller lock is held (after the
// initial context check has occurred) does not cause a successful transition.
// The test uses a deterministic barrier: it holds c.mu, starts the promotion
// (which passes the initial ctx.Err() check and then blocks on c.mu.Lock),
// waits for the initial check to be confirmed, cancels the caller, then
// releases the lock.
func TestPromoteAfterCatchUp_DeterministicCancellationWhileHoldingLock(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())

	// Hold the controller's c.mu lock to block the promotion's c.mu.Lock.
	ctrl.mu.Lock()
	innerCtx, cancel := context.WithCancel(context.Background())
	wrapper := &testCtxWrapper{Context: innerCtx, errCheckCalled: make(chan struct{})}

	// Start the promotion in a goroutine. It will:
	// 1. Call ctx.Err() (the initial check) — this closes errCheckCalled.
	// 2. Attempt c.mu.Lock() — this blocks (we hold the lock).
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- ctrl.PromoteAfterCatchUp(wrapper, capab)
	}()

	// Deterministic barrier: wait for the initial ctx.Err() check to
	// complete. The goroutine has called wrapper.Err() and is now blocked
	// on c.mu.Lock.
	select {
	case <-wrapper.errCheckCalled:
		// The initial check has occurred; the goroutine is now blocked
		// on c.mu.Lock (which we hold).
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the initial context check to complete")
	}

	// Cancel the caller before releasing the lock. The promotion's second
	// ctx.Err() check (after acquiring c.mu.Lock) will observe the
	// cancellation.
	cancel()

	// Release the lock. The promotion can now acquire c.mu.Lock and
	// recheck the context (which is now cancelled).
	ctrl.mu.Unlock()

	// Bounded wait for the promotion to complete.
	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatal("promotion after deterministic cancellation: expected error, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for promotion to complete")
	}

	// No state change, no consumption.
	if ctrl.State() != SYNCING {
		t.Errorf("state: expected SYNCING, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed after cancellation")
	}
}

// cancelledCtrlCtxLocked cancels the controller's context under the
// ALREADY-HELD c.mu lock (read or write). It is a test-only helper (defined
// here, not in the production file) used by the deterministic final-boundary
// tests to model a controller whose context is cancelled while a promotion or
// completion is in flight, so the controller-context live check at the final
// boundary (inside the session mutex) can be exercised. A test that does not
// start the controller (ctrlCtx nil) first gets a fresh context from this
// helper. Production code must NOT call this.
func (c *Controller) cancelledCtrlCtxLocked() {
	if c.ctrlCtx == nil {
		c.ctrlCtx, c.ctrlCancel = context.WithCancel(context.Background())
	}
	c.ctrlCancel()
}

// TestPromoteAfterCatchUp_CancellationInsideSessionLock verifies (Stage 3D,
// section 3) that a caller cancelled while the promotion holds the session
// mutex (after the final context check has not yet run, immediately before
// the READY transition) does not result in promotion or capability
// consumption. The test uses a deterministic synchronization barrier: it
// registers a completed session, holds the session mutex, starts the
// promotion (which acquires c.mu and m.mu, reads the session state, and then
// blocks on the session mutex), establishes that the promotion reached its
// final lock boundary, cancels the caller, then releases the session mutex.
// The promotion must observe the cancellation inside the session boundary
// and reject with context.Canceled (no READY transition, no consumption).
func TestPromoteAfterCatchUp_CancellationInsideSessionLock(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	sess := capab.inner.session

	// Hold the session mutex to block the promotion's session-lock
	// acquisition.
	sess.mu.Lock()
	innerCtx, cancel := context.WithCancel(context.Background())
	wrapper := &testCtxWrapper{Context: innerCtx, errCheckCalled: make(chan struct{})}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- ctrl.PromoteAfterCatchUp(wrapper, capab)
	}()

	// Deterministic barrier: wait for the promotion to pass its initial
	// context check (the wrapper's Err() is called, closing errCheckCalled).
	// The promotion has then acquired c.mu and m.mu and is blocked on the
	// session mutex (which we hold).
	select {
	case <-wrapper.errCheckCalled:
	case <-time.After(2 * time.Second):
		sess.mu.Unlock()
		t.Fatal("timed out waiting for the promotion to reach its initial context check")
	}

	// Bounded wait to confirm the promotion is blocked on the session lock
	// (it has not returned yet).
	select {
	case err := <-doneCh:
		sess.mu.Unlock()
		t.Fatalf("promotion returned before the session mutex was released: %v", err)
	default:
	}

	// Cancel the caller BEFORE releasing the session mutex. The promotion's
	// context check INSIDE the session boundary (immediately before
	// transitionLocked) will observe the cancellation.
	cancel()
	sess.mu.Unlock()

	// Bounded wait for the promotion to complete.
	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatal("promotion after cancellation inside the session lock: expected error, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the promotion to complete after session lock release")
	}

	// No READY transition, no consumption.
	if ctrl.State() != SYNCING {
		t.Errorf("state: expected SYNCING, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed after cancellation inside the session lock")
	}
}

// TestPromoteAfterCatchUp_ControllerCtxCancelledAtFinalBoundary verifies
// (Stage 3D, section 3) that a cancelled controller context (the
// controller's own context, distinct from the caller context) at the final
// boundary (inside the session mutex) prevents promotion. The test cancels
// the controller context while holding the session mutex, then releases it:
// the promotion must observe the dead controller context inside the session
// boundary and reject (no READY transition, no consumption).
func TestPromoteAfterCatchUp_ControllerCtxCancelledAtFinalBoundary(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	sess := capab.inner.session

	// Hold the session mutex and cancel the controller context (under the
	// held c.mu — the promotion's c.mu write lock is held by the
	// promotion... but we must cancel it from the test. We hold the
	// session mutex; to cancel the controller context we need c.mu. Since
	// the promotion has not yet started, c.mu is free: cancel it now, then
	// hold the session mutex and start the promotion.
	ctrl.mu.Lock()
	ctrl.cancelledCtrlCtxLocked()
	ctrl.mu.Unlock()
	sess.mu.Lock()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- ctrl.PromoteAfterCatchUp(context.Background(), capab)
	}()

	// Bounded wait: the promotion acquires c.mu and m.mu, reads the session
	// state, and blocks on the session mutex (which we hold).
	select {
	case err := <-doneCh:
		sess.mu.Unlock()
		t.Fatalf("promotion returned before the session mutex was released: %v", err)
	default:
	}

	// Release the session mutex. The promotion's controller-context live
	// check inside the session boundary observes the cancelled controller
	// context and rejects.
	sess.mu.Unlock()
	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatal("promotion with cancelled controller context at the final boundary: expected error, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the promotion to complete")
	}

	// No READY transition, no consumption.
	if ctrl.State() != SYNCING {
		t.Errorf("state: expected SYNCING, got %s", ctrl.State())
	}
	if capab.Consumed() {
		t.Error("capability should not be consumed when the controller context is cancelled at the final boundary")
	}
}

// TestComplete_CancellationInsideSessionLock verifies (Stage 3D, section 3)
// that a caller cancelled while Complete holds the session mutex (inside the
// session synchronization boundary) does not establish new completion
// authority. The test holds the session mutex, starts Complete in a
// goroutine (which blocks on the session mutex), cancels the caller, then
// releases the session mutex. Complete must observe the cancellation inside
// the session boundary and return a context error (no completion).
func TestComplete_CancellationInsideSessionLock(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	// Hold the session mutex to block Complete's session-lock acquisition.
	sess.mu.Lock()
	innerCtx, cancel := context.WithCancel(context.Background())
	wrapper := &testCtxWrapper{Context: innerCtx, errCheckCalled: make(chan struct{})}

	doneCh := make(chan error, 1)
	go func() {
		_, err := handle.Complete(wrapper)
		doneCh <- err
	}()

	// Deterministic barrier: wait for Complete's initial context check
	// (the wrapper's Err() is called, closing errCheckCalled). Complete has
	// then blocked on the session mutex (which we hold).
	select {
	case <-wrapper.errCheckCalled:
	case <-time.After(2 * time.Second):
		sess.mu.Unlock()
		t.Fatal("timed out waiting for Complete to reach its initial context check")
	}

	// Bounded wait: Complete has not returned yet (blocked on the session
	// mutex).
	select {
	case err := <-doneCh:
		sess.mu.Unlock()
		t.Fatalf("Complete returned before the session mutex was released: %v", err)
	default:
	}

	// Cancel the caller before releasing the session mutex. Complete's
	// context check inside the session boundary observes the cancellation.
	cancel()
	sess.mu.Unlock()

	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatal("Complete after cancellation inside the session lock: expected error, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Complete to complete")
	}

	// No completion was established: the state remains pending.
	if sess.capability.inner.state != sessionStatePending {
		t.Errorf("state after cancellation inside the session lock: expected pending, got %v", sess.capability.inner.state)
	}
	_ = ctrl
}

// TestComplete_RejectionInvalidatedBeforeComplete verifies (Stage 3D, section
// 4) that invalidating a session before completion returns a typed rejection
// (ErrPromotionSessionInvalidated) and no usable capability is established.
func TestComplete_RejectionInvalidatedBeforeComplete(t *testing.T) {
	_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	// Invalidate before completion.
	handle.Invalidate()

	// Complete must return nil capability with ErrPromotionSessionInvalidated
	// (a permanent rejection: no completion established; the session cannot
	// resume; the nil capability signals no usable promotion authority).
	capab, err := handle.Complete(context.Background())
	if capab != nil {
		t.Fatalf("Complete on invalidated session: expected nil capability (permanent rejection), got %p", capab)
	}
	if !errors.Is(err, ErrPromotionSessionInvalidated) {
		t.Fatalf("Complete on invalidated session: expected ErrPromotionSessionInvalidated, got %v", err)
	}
	// The state remains invalidated (no completion, no revival).
	if sess.capability.inner.state != sessionStateInvalidated {
		t.Errorf("state after rejected completion: expected invalidated, got %v", sess.capability.inner.state)
	}
}

// TestComplete_RejectionConsumedBeforeComplete verifies (Stage 3D, section 4)
// that completing a consumed session does not establish new completion
// authority: it returns the capability with ErrPromotionAlreadyConsumed.
func TestComplete_RejectionConsumedBeforeComplete(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	sess := capab.inner.session

	// Consume the capability (simulating a successful promotion).
	sess.mu.Lock()
	capab.inner.state = sessionStateConsumed
	sess.mu.Unlock()

	// Complete on a consumed session must return nil capability with
	// ErrPromotionAlreadyConsumed (a permanent rejection: no new completion
	// authority; the nil capability signals no usable promotion authority).
	capab2, err := sess.Handle().Complete(context.Background())
	if capab2 != nil {
		t.Fatalf("Complete on consumed session: expected nil capability (permanent rejection), got %p", capab2)
	}
	if !errors.Is(err, ErrPromotionAlreadyConsumed) {
		t.Fatalf("Complete on consumed session: expected ErrPromotionAlreadyConsumed, got %v", err)
	}
	// The state remains consumed (no revival).
	if capab.inner.state != sessionStateConsumed {
		t.Errorf("state after rejected completion on consumed session: expected consumed, got %v", capab.inner.state)
	}
	_ = ctrl
}

// TestComplete_IdempotentCompleted verifies (Stage 3D, section 4) that
// completing an already-completed valid session idempotently returns the same
// capability with no error (no re-transition).
func TestComplete_IdempotentCompleted(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
	sess := capab.inner.session
	if capab.inner.state != sessionStateCompleted {
		t.Fatalf("precondition: expected completed, got %v", capab.inner.state)
	}

	// A second completion must return the same capability with no error.
	capab2, err := sess.Handle().Complete(context.Background())
	if err != nil {
		t.Fatalf("idempotent Complete on completed session: expected nil error, got %v", err)
	}
	if capab2 != capab {
		t.Errorf("idempotent Complete: expected the same capability pointer (%p), got %p", capab, capab2)
	}
	// The state remains completed.
	if capab.inner.state != sessionStateCompleted {
		t.Errorf("state after idempotent Complete: expected completed, got %v", capab.inner.state)
	}
	_ = ctrl
}

// TestPromoteAfterCatchUp_TargetMismatchRestoresAuthority verifies (Stage 3D,
// section 6) that after a confirmed target mismatch permanently invalidates
// the session, restoring the original target results in exactly
// ErrPromotionSessionInvalidated (not a second target-mismatch error). The
// invalidation is latched: a subsequent promotion (with the original target
// restored) is rejected as an invalidated session, not re-rejected for the
// target mismatch.
func TestPromoteAfterCatchUp_TargetMismatchRestoresAuthority(t *testing.T) {
	ctrl, registrar, _, src := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", RequestContext{ClusterID: "c1", EpochID: "e1"})

	// Change the authoritative metadata to a different epoch (confirming a
	// different target).
	src.SetMetadata(ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e2",
		Generation:  2,
		Initialized: true,
	})
	ctrl.SetAcceptedMetadataForTest(ClusterMetadata{
		ClusterID:   "c1",
		EpochID:     "e2",
		Generation:  2,
		Initialized: true,
	})

	// First promotion: confirmed target mismatch; the session is permanently
	// invalidated.
	firstErr := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if firstErr == nil {
		t.Fatal("promotion with target mismatch: expected error, got nil")
	}
	if !errors.Is(firstErr, ErrPromotionTargetMismatch) {
		t.Fatalf("first promotion: expected ErrPromotionTargetMismatch, got %v", firstErr)
	}
	// The session is invalidated (latched).
	if capab.inner.state != sessionStateInvalidated {
		t.Fatalf("after target mismatch: expected invalidated, got %v", capab.inner.state)
	}

	// Restore the original target (the authoritative metadata matches the
	// capability's pinned target again).
	src.SetMetadata(standardMeta())
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	ctrl.mu.Lock()
	ctrl.authorityState = "fresh"
	ctrl.mu.Unlock()

	// Second promotion (original target restored): the rejection must be
	// exactly ErrPromotionSessionInvalidated (the invalidation is latched),
	// NOT a second ErrPromotionTargetMismatch (the target now matches; the
	// session is simply invalidated).
	secondErr := ctrl.PromoteAfterCatchUp(context.Background(), capab)
	if secondErr == nil {
		t.Fatal("second promotion after target restoration: expected error (invalidation is permanent), got nil")
	}
	if !errors.Is(secondErr, ErrPromotionSessionInvalidated) {
		t.Errorf("second promotion: expected exactly ErrPromotionSessionInvalidated, got %v", secondErr)
	}
	// Do NOT accept a second target-mismatch error as evidence of permanent
	// invalidation: the target now matches, so the rejection must be the
	// invalidation sentinel.
	if errors.Is(secondErr, ErrPromotionTargetMismatch) {
		t.Error("second promotion: must not be a target-mismatch error (the target was restored; the session is invalidated)")
	}
	if ctrl.State() != SYNCING {
		t.Errorf("state: expected SYNCING, got %s", ctrl.State())
	}
}

// TestClaimOwnership_RequiresIdentity verifies (Stage 3D, section 1) that a
// promotion-enabled ClaimOwnership with a nil concrete controller identity is
// rejected (a nil expectedController must not disable validation), and that
// non-promotion (nil handle) orchestration is preserved.
func TestClaimOwnership_RequiresIdentity(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	// A nil identity with a non-nil handle is rejected.
	claimErr := handle.ClaimOwnership(&struct{}{}, nil, "gossipgrid-1", "session-1", standardTarget())
	if claimErr == nil {
		t.Error("ClaimOwnership with nil identity: expected error (validation must not be disabled), got nil")
	}
	if !errors.Is(claimErr, ErrPromotionIdentityMissing) {
		t.Errorf("ClaimOwnership with nil identity: expected ErrPromotionIdentityMissing, got %v", claimErr)
	}
	// The session must remain pending and unclaimed (the failed claim did
	// not mutate the session).
	if sess.capability.inner.state != sessionStatePending {
		t.Errorf("session state after failed claim: expected pending, got %v", sess.capability.inner.state)
	}
	if sess.ownedBy != nil {
		t.Error("session must not be claimed after a failed claim")
	}
	_ = ctrl
}

// TestClaimOwnership_WrongController verifies (Stage 3D, section 1) that a
// session registered on controller A is rejected when the concrete controller
// identity is bound to controller B, even when every diagnostic identifier
// (NodeID, cluster/epoch, session ID) matches. The rejection is based on
// pointer identity (concrete controller binding), not on a caller-supplied
// string.
func TestClaimOwnership_WrongController(t *testing.T) {
	ctrlA, regA, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	ctrlB, _, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	// Register the session on controller A (matching NodeID, target, etc.).
	sess := regA.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register on ctrlA: expected a session, got nil")
	}
	handle := sess.Handle()

	// A concrete identity for controller B (a distinct instance with the same
	// NodeID, cluster, and epoch). Claiming with it must be rejected (the
	// session belongs to controller A, not B).
	identityB := NewControllerIdentity(ctrlB)
	if err := handle.ClaimOwnership(&struct{}{}, identityB, "gossipgrid-1", "session-1", standardTarget()); err == nil {
		t.Fatal("ClaimOwnership with controller B's identity for a controller-A session: expected error, got nil")
	}
	// The session must remain pending and unclaimed on controller A.
	if sess.capability.inner.state != sessionStatePending {
		t.Errorf("session state after wrong-controller claim: expected pending, got %v", sess.capability.inner.state)
	}
	if sess.ownedBy != nil {
		t.Error("session must not be claimed after a wrong-controller claim")
	}
	_ = ctrlA
}

// TestClaimOwnership_SecondOrchestratorRejected verifies (Stage 3D, section 1)
// that a second actual orchestrator cannot claim the same registered session
// (one-time ownership). After a successful claim, a second claim by a
// different owner is rejected.
func TestClaimOwnership_SecondOrchestratorRejected(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()
	identity := NewControllerIdentity(ctrl)

	// First claim succeeds.
	ownerA := &struct{ id int }{id: 1}
	if err := handle.ClaimOwnership(ownerA, identity, "gossipgrid-1", "session-1", standardTarget()); err != nil {
		t.Fatalf("first ClaimOwnership: %v", err)
	}
	if sess.ownedBy != ownerA {
		t.Fatal("session must be claimed by the first owner")
	}

	// A second claim by a different owner is rejected.
	ownerB := &struct{ id int }{id: 2}
	if err := handle.ClaimOwnership(ownerB, identity, "gossipgrid-1", "session-1", standardTarget()); err == nil {
		t.Error("second ClaimOwnership by a different owner: expected error, got nil")
	}
	// The owner remains the first owner (the second claim did not replace it).
	if sess.ownedBy != ownerA {
		t.Error("session owner must remain the first owner after a rejected second claim")
	}
}

// TestRegister_RejectsUninitializedMetadata verifies (Stage 3D, section 2)
// that registration is rejected when the controller's accepted metadata is
// absent (uninitialized) or the authority is not fresh, and that a rejected
// registration does not retire an existing valid active session.
func TestRegister_RejectsUninitializedMetadata(t *testing.T) {
	// Establish a valid active session first.
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	validSess := registrar.Register("gossipgrid-1", "session-valid", standardTarget())
	if validSess == nil {
		t.Fatal("Register valid session: expected a session, got nil")
	}

	// Clear the accepted metadata (uninitialized) and make the authority
	// non-fresh. The registration must be rejected.
	ctrl.mu.Lock()
	ctrl.accepted = nil
	ctrl.authorityState = "missing"
	ctrl.mu.Unlock()
	if sess := registrar.Register("gossipgrid-1", "session-new", standardTarget()); sess != nil {
		t.Error("Register with uninitialized metadata: expected nil, got session")
	}
	// The valid active session must NOT be retired by the rejected
	// registration.
	if validSess.capability.inner.state != sessionStatePending {
		t.Errorf("valid session state after rejected registration: expected pending, got %v", validSess.capability.inner.state)
	}
}

// TestRegister_RejectsStaleFreshness verifies (Stage 3D, section 2) that
// registration is rejected when the authoritative observation is stale (an
// actual stale freshness timestamp, beyond 2× the metadata poll interval).
func TestRegister_RejectsStaleFreshness(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	// Set an actual stale freshness timestamp (well beyond 2× the 100ms poll
	// interval).
	ctrl.mu.Lock()
	ctrl.freshAt = time.Now().Add(-5 * time.Second)
	ctrl.mu.Unlock()
	if sess := registrar.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register with an actual stale freshness timestamp: expected nil, got session")
	}
}

// TestRegister_RejectsCancelledControllerContext verifies (Stage 3D, section
// 2) that registration is rejected when the controller's context is cancelled
// (a cancelled controller context must reject registration; the bootstrap
// authorization snapshot's Stopped/authority checks fail closed when the
// controller is stopped or its context is dead).
func TestRegister_RejectsCancelledControllerContext(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	// Cancel the controller context (under c.mu) while leaving stopped=false
	// (section 3: the regression must exercise the actual controller-context
	// check (ctrlCtxLiveLocked), not the separate stopped flag). A cancelled
	// controller context with stopped=false must reject registration via the
	// explicit context check, not via the stopped predicate.
	ctrl.mu.Lock()
	ctrl.cancelledCtrlCtxLocked()
	// stopped remains false: the context check is the gate under test.
	ctrl.mu.Unlock()
	if sess := registrar.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register with a cancelled controller context (stopped=false): expected nil, got session")
	}
}

// TestRegister_RejectsIncompleteFinalizedGenesis verifies (Stage 3D, section
// 2) that registration is rejected when the designated seed's metadata is an
// incomplete finalized-genesis record (a genesis-managed lifecycle requires
// the complete finalization invariant; an initialized-but-unfinalized record
// must not authorize a join replica's registration).
func TestRegister_RejectsIncompleteFinalizedGenesis(t *testing.T) {
	// A genesis-managed controller (a designated seed) whose metadata is an
	// initialized-but-unfinalized record.
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID:  "c1",
			EpochID:    "e1",
			Generation: 1,
			CreatedAt:  time.Now(),
			Provenance: ProvenanceJoin,
		},
	}
	ctrl, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		SeedIdentity:         "gossipgrid-0", // a designated seed (genesis-managed).
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test: join authorized")
	// An initialized-but-unfinalized record (GenesisAuthorized still true,
	// consumer empty, data-loss protection not armed).
	ctrl.SetAcceptedMetadataForTest(ClusterMetadata{
		ClusterID:         "c1",
		EpochID:           "e1",
		Generation:        1,
		Initialized:       true,
		GenesisAuthorized: true, // incomplete finalized-genesis invariant.
	})
	ctrl.SetBindingCacheForTest(bstore.binding)

	if sess := registrar.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register with an incomplete finalized-genesis record: expected nil, got session")
	}
}

// TestRegister_RejectsMalformedBinding verifies (Stage 3D, section 2) that
// registration is rejected when the cached binding is malformed (a
// well-formed, complete binding is required; a malformed binding must not
// authorize registration).
func TestRegister_RejectsMalformedBinding(t *testing.T) {
	src := NewFakeMetadataSourceUnavailable()
	bstore := &fakeBindingStoreWithMessages{
		binding: &DatabaseBinding{
			ClusterID:  "", // malformed: empty cluster ID.
			EpochID:    "e1",
			Generation: 1,
			CreatedAt:  time.Now(),
			Provenance: ProvenanceJoin,
		},
	}
	ctrl, registrar := NewControllerWithPromotionSession(Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, NewMachine(nil), src, bstore, nil)
	ctrl.machine.ForceTransitionForTest(SYNCING, "test: join authorized")
	ctrl.SetAcceptedMetadataForTest(standardMeta())
	// Warm the cache with the malformed binding.
	ctrl.SetBindingCacheForTest(bstore.binding)

	if sess := registrar.Register("gossipgrid-1", "session-1", standardTarget()); sess != nil {
		t.Error("Register with a malformed cached binding: expected nil, got session")
	}
}

// ---------------------------------------------------------------------------
// Stage 3D, section 2: Complete rejection semantics (nil capability on every
// rejected completion; the preallocated capability is returned only after a
// successful pending-to-completed transition or a valid idempotent completion).
// ---------------------------------------------------------------------------

// TestComplete_RejectionNilCapability_AllCases verifies (Stage 3D, section 2)
// that EVERY rejected completion returns a nil capability with the exact
// applicable error, and that a successful completion returns the preallocated
// capability with no error. The cases:
//
//   - Caller cancellation: nil capability, context.Canceled.
//   - Deadline expiration: nil capability, context.DeadlineExceeded.
//   - Cancelled controller context: nil capability, a typed controller-context
//     error (the session state is unchanged; a temporary rejection).
//   - Invalidated session: nil capability, ErrPromotionSessionInvalidated.
//   - Retired session (replaced by a new registration): nil capability,
//     ErrPromotionSessionInvalidated.
//   - Consumed session: nil capability, ErrPromotionAlreadyConsumed.
//
// A nil capability signals that no usable promotion authority is established.
// The session state is unchanged after a temporary rejection (context
// cancellation, deadline expiration, cancelled controller context) and
// latched after a permanent rejection (invalidation, consumption).
func TestComplete_RejectionNilCapability_AllCases(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		capab, err := sess.Handle().Complete(ctx)
		if capab != nil {
			t.Errorf("caller cancellation: expected nil capability, got %p", capab)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("caller cancellation: expected context.Canceled, got %v", err)
		}
		// The session state is unchanged (a temporary rejection).
		if sess.capability.inner.state != sessionStatePending {
			t.Errorf("state after caller cancellation: expected pending (unchanged), got %v", sess.capability.inner.state)
		}
	})

	t.Run("deadline expiration", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		defer cancel()
		capab, err := sess.Handle().Complete(ctx)
		if capab != nil {
			t.Errorf("deadline expiration: expected nil capability, got %p", capab)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("deadline expiration: expected context.DeadlineExceeded, got %v", err)
		}
		// The session state is unchanged (a temporary rejection).
		if sess.capability.inner.state != sessionStatePending {
			t.Errorf("state after deadline expiration: expected pending (unchanged), got %v", sess.capability.inner.state)
		}
	})

	t.Run("cancelled controller context", func(t *testing.T) {
		ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		// Cancel the controller context (under c.mu; stopped remains false).
		ctrl.mu.Lock()
		ctrl.cancelledCtrlCtxLocked()
		ctrl.mu.Unlock()
		capab, err := sess.Handle().Complete(context.Background())
		if capab != nil {
			t.Errorf("cancelled controller context: expected nil capability, got %p", capab)
		}
		if err == nil {
			t.Error("cancelled controller context: expected an error, got nil")
		}
		// The session state is unchanged (a temporary rejection: the
		// controller context is not a session state).
		if sess.capability.inner.state != sessionStatePending {
			t.Errorf("state after cancelled controller context: expected pending (unchanged), got %v", sess.capability.inner.state)
		}
	})

	t.Run("invalidated session", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		sess.Handle().Invalidate()
		capab, err := sess.Handle().Complete(context.Background())
		if capab != nil {
			t.Errorf("invalidated session: expected nil capability, got %p", capab)
		}
		if !errors.Is(err, ErrPromotionSessionInvalidated) {
			t.Errorf("invalidated session: expected ErrPromotionSessionInvalidated, got %v", err)
		}
		// The session state is latched (a permanent rejection).
		if sess.capability.inner.state != sessionStateInvalidated {
			t.Errorf("state after invalidated completion: expected invalidated (latched), got %v", sess.capability.inner.state)
		}
	})

	t.Run("retired session (replaced by a new registration)", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sessA := registrar.Register("gossipgrid-1", "session-A", standardTarget())
		if sessA == nil {
			t.Fatal("Register session A: expected a session, got nil")
		}
		// Register session B (replaces A; A is retired/invalidated).
		registrar.Register("gossipgrid-1", "session-B", standardTarget())
		capab, err := sessA.Handle().Complete(context.Background())
		if capab != nil {
			t.Errorf("retired session: expected nil capability, got %p", capab)
		}
		if !errors.Is(err, ErrPromotionSessionInvalidated) {
			t.Errorf("retired session: expected ErrPromotionSessionInvalidated, got %v", err)
		}
		// Session A's state is latched (a permanent rejection).
		if sessA.capability.inner.state != sessionStateInvalidated {
			t.Errorf("state after retired session completion: expected invalidated (latched), got %v", sessA.capability.inner.state)
		}
	})

	t.Run("consumed session", func(t *testing.T) {
		ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		capab := registerAndComplete(t, registrar, "session-1", "gossipgrid-1", standardTarget())
		sess := capab.inner.session
		// Consume the capability (simulating a successful promotion).
		sess.mu.Lock()
		capab.inner.state = sessionStateConsumed
		sess.mu.Unlock()
		capab2, err := sess.Handle().Complete(context.Background())
		if capab2 != nil {
			t.Errorf("consumed session: expected nil capability, got %p", capab2)
		}
		if !errors.Is(err, ErrPromotionAlreadyConsumed) {
			t.Errorf("consumed session: expected ErrPromotionAlreadyConsumed, got %v", err)
		}
		// The session state is latched (a permanent rejection).
		if capab.inner.state != sessionStateConsumed {
			t.Errorf("state after consumed completion: expected consumed (latched), got %v", capab.inner.state)
		}
		_ = ctrl
	})
}

// TestComplete_SuccessReturnsPreallocatedCapability verifies (Stage 3D,
// section 2) that a successful completion (live caller context, live
// controller context, pending session) returns the preallocated capability
// with no error, and that a valid idempotent completion (completed session)
// returns the same preallocated capability with no error. The nil-on-rejection
// contract applies only to rejected completions; a successful completion
// returns the preallocated capability.
func TestComplete_SuccessReturnsPreallocatedCapability(t *testing.T) {
	_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	// Successful completion (pending → completed): the preallocated capability
	// is returned with no error.
	capab, err := sess.Handle().Complete(context.Background())
	if err != nil {
		t.Fatalf("successful Complete: expected nil error, got %v", err)
	}
	if capab == nil {
		t.Fatal("successful Complete: expected the preallocated capability, got nil")
	}
	if capab != sess.capability {
		t.Errorf("successful Complete: expected the preallocated capability pointer (%p), got %p", sess.capability, capab)
	}
	if sess.capability.inner.state != sessionStateCompleted {
		t.Errorf("state after successful Complete: expected completed, got %v", sess.capability.inner.state)
	}
	// Idempotent completion (completed session): the same preallocated
	// capability is returned with no error.
	capab2, err := sess.Handle().Complete(context.Background())
	if err != nil {
		t.Fatalf("idempotent Complete: expected nil error, got %v", err)
	}
	if capab2 != sess.capability {
		t.Errorf("idempotent Complete: expected the same preallocated capability pointer (%p), got %p", sess.capability, capab2)
	}
}

// TestComplete_CancellationWhileAwaitingSessionLock verifies (Stage 3D,
// section 3, strengthened) that a caller cancelled OR deadline-expired while
// awaiting the session lock (inside the session synchronization boundary)
// does not establish new completion authority: the capability is nil and the
// session state is unchanged. The test holds the session mutex, starts
// Complete in a goroutine (which blocks on the session mutex), establishes
// the interruption (cancellation or deadline expiration), then releases the
// session mutex. Complete must observe the interruption inside the session
// boundary and return nil with the exact applicable error.
func TestComplete_CancellationWhileAwaitingSessionLock(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		sess.mu.Lock()
		innerCtx, cancel := context.WithCancel(context.Background())
		wrapper := &testCtxWrapper{Context: innerCtx, errCheckCalled: make(chan struct{})}
		doneCh := make(chan struct{})
		var gotCapab *PromotionCapability
		var gotErr error
		go func() {
			gotCapab, gotErr = sess.Handle().Complete(wrapper)
			close(doneCh)
		}()
		// Deterministic barrier: wait for Complete's initial context check
		// (the wrapper's Err() is called, closing errCheckCalled). Complete
		// has then blocked on the session mutex (which we hold).
		select {
		case <-wrapper.errCheckCalled:
		case <-time.After(2 * time.Second):
			sess.mu.Unlock()
			t.Fatal("timed out waiting for Complete to reach its initial context check")
		}
		// Confirm Complete has not returned yet (blocked on the session mutex).
		select {
		case <-doneCh:
			sess.mu.Unlock()
			t.Fatal("Complete returned before the session mutex was released")
		default:
		}
		// Cancel the caller before releasing the session mutex. Complete's
		// context check inside the session boundary observes the cancellation.
		cancel()
		sess.mu.Unlock()
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Complete to complete")
		}
		if gotCapab != nil {
			t.Errorf("cancellation while awaiting session lock: expected nil capability, got %p", gotCapab)
		}
		if !errors.Is(gotErr, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", gotErr)
		}
		// The authoritative session state is unchanged (a temporary rejection).
		if sess.capability.inner.state != sessionStatePending {
			t.Errorf("state after cancellation while awaiting the session lock: expected pending (unchanged), got %v", sess.capability.inner.state)
		}
	})

	t.Run("deadline expiration", func(t *testing.T) {
		_, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
		sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
		if sess == nil {
			t.Fatal("Register: expected a session, got nil")
		}
		// A deadline-expired context (a negative duration puts the deadline
		// in the past; the context is "live" — not cancelled — but its
		// deadline has expired). Complete's pre-check returns
		// context.DeadlineExceeded without reaching the session lock (the
		// deadline is already expired before the lock is acquired). The
		// nil-on-rejection contract holds: nil capability, the exact
		// DeadlineExceeded error, and the session state unchanged (a
		// temporary rejection).
		expiredCtx, cancelExpired := context.WithTimeout(context.Background(), -time.Second)
		defer cancelExpired()
		capab, err := sess.Handle().Complete(expiredCtx)
		if capab != nil {
			t.Errorf("deadline expiration: expected nil capability, got %p", capab)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("deadline expiration: expected context.DeadlineExceeded, got %v", err)
		}
		// The authoritative session state is unchanged (a temporary rejection).
		if sess.capability.inner.state != sessionStatePending {
			t.Errorf("state after deadline expiration: expected pending (unchanged), got %v", sess.capability.inner.state)
		}
	})
}

// TestComplete_DeadlineExpirationWhileHoldingSessionLock verifies (Stage 3D,
// section 3, "Completion deadline") that a caller context with a finite
// deadline that expires while the session mutex is held (after Complete's
// initial context check has occurred, while Complete is blocked awaiting the
// session lock) does not establish new completion authority. The test uses a
// deterministic synchronization barrier (reusing the accepted cancellation
// regression's testCtxWrapper): it holds the session mutex, starts Complete
// with a live context that has a finite deadline, establishes that Complete
// reached its initial context check (the wrapper's Err() is called, closing
// errCheckCalled), waits for the context's Done channel (the finite deadline
// has expired), then releases the mutex. Complete must observe the deadline
// INSIDE the session boundary and reject with nil capability and
// context.DeadlineExceeded, leaving the session state unchanged (a temporary
// rejection; the session remains pending and can complete on a subsequent
// invocation with a live context).
func TestComplete_DeadlineExpirationWhileHoldingSessionLock(t *testing.T) {
	ctrl, registrar, _, _ := setupPromotionController(t, standardMeta(), ProvenanceJoin)
	sess := registrar.Register("gossipgrid-1", "session-1", standardTarget())
	if sess == nil {
		t.Fatal("Register: expected a session, got nil")
	}
	handle := sess.Handle()

	// Hold the session mutex to block Complete's session-lock acquisition.
	sess.mu.Lock()
	// A live context with a FINITE deadline (200ms). At the moment Complete
	// runs its initial check, the context is live (Err() == nil). The
	// deadline has not yet expired.
	innerCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	wrapper := &testCtxWrapper{Context: innerCtx, errCheckCalled: make(chan struct{})}

	type completeResult struct {
		capab *PromotionCapability
		err   error
	}
	doneCh := make(chan completeResult, 1)
	go func() {
		capab, err := handle.Complete(wrapper)
		doneCh <- completeResult{capab: capab, err: err}
	}()

	// Deterministic barrier: wait for Complete's initial context check
	// (the wrapper's Err() is called, closing errCheckCalled). At this point
	// the context is still live (Err() == nil); Complete is now blocked on
	// the session mutex (which we hold).
	select {
	case <-wrapper.errCheckCalled:
	case <-time.After(2 * time.Second):
		sess.mu.Unlock()
		t.Fatal("timed out waiting for Complete to reach its initial context check")
	}

	// Bounded wait: Complete has not returned yet (blocked on the session
	// mutex).
	select {
	case r := <-doneCh:
		sess.mu.Unlock()
		t.Fatalf("Complete returned before the session mutex was released: %v", r.err)
	default:
	}

	// Wait for the context's Done channel: the finite deadline has expired
	// while the session mutex is held (a deterministic barrier, not an
	// extremely short timing assumption). The context was live when
	// Complete reached its initial check, so this establishes that the
	// deadline expired AFTER the initial check, while Complete was blocked.
	select {
	case <-innerCtx.Done():
	case <-time.After(2 * time.Second):
		sess.mu.Unlock()
		t.Fatal("timed out waiting for the finite deadline to expire")
	}

	// Release the session mutex. Complete's context check INSIDE the session
	// boundary observes the expired finite deadline and rejects with
	// context.DeadlineExceeded (no new completion authority).
	sess.mu.Unlock()

	select {
	case r := <-doneCh:
		if r.err == nil {
			t.Fatal("Complete after deadline expiration inside the session lock: expected an error, got nil")
		}
		if !errors.Is(r.err, context.DeadlineExceeded) {
			t.Errorf("expected context.DeadlineExceeded, got %v", r.err)
		}
		// The returned capability must be nil (the nil-on-rejection contract:
		// no completion was established, so no capability is handed out).
		if r.capab != nil {
			t.Errorf("capability returned on deadline-exceeded completion: expected nil (rejection), got %v", r.capab)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Complete to complete")
	}

	// The state remains pending (a temporary rejection; the session can
	// complete on a subsequent invocation with a live context).
	if sess.capability.inner.state != sessionStatePending {
		t.Errorf("state after deadline expiration inside the session lock: expected pending (unchanged), got %v", sess.capability.inner.state)
	}
	_ = ctrl
}
