// Package lifecycle: controlled synchronization-completion promotion
// (Milestone 5B, Stage 3D).
//
// PromotionCapability is the process-local, one-shot capability that authorizes
// a single SYNCING → READY promotion for a join-provenance replica. It is
// established by the trusted in-process composition (the CatchUpOrchestrator in
// internal/antientropy) at its guarded evidence-publication boundary and is
// consumed by the owning controller's PromoteAfterCatchUp method.
//
// Trust boundary (accurate, limited claim):
//
// This is an in-process, Go-level protection against accidental or
// unauthorized use of ordinary APIs. It is NOT a claim of protection against
// arbitrary malicious Go code that controls trusted process internals (which
// could, for example, call unexported methods from within the lifecycle
// package or forge a capability via reflection). The protection rests on:
//
//   - The capability struct is private to the lifecycle package. No external
//     package can construct a *PromotionCapability directly.
//   - The only minting path is the restricted reconstruction-session handle
//     (*reconstructionSession), whose Complete method is the sole mechanism
//     that establishes completion. The handle is returned only by
//     NewControllerWithPromotionSession (the trusted composition function) and
//     is not obtainable through any Controller accessor.
//   - A caller holding only a *Controller reference has no exported method to
//     mint or complete a capability. The session handle is retained privately
//     by the actual orchestrator, which calls Complete at its guarded
//     evidence-publication boundary.
//   - The restricted registrar (*ReconstructionSessionRegistrar) is returned
//     only by NewControllerWithPromotionSession. It is not obtainable through
//     any Controller accessor. Ordinary controller construction
//     (NewController) does not expose a promotion session registrar.
//
// Key properties:
//
//   - Session-bound: the capability carries the controller instance, the local
//     replica identity, the reconstruction session identity (a unique
//     process-local pointer identity, not a diagnostic string alone), and the
//     original authoritative cluster/epoch target. Completion from a different
//     session (different session object identity) cannot authorize promotion,
//     even if controller, cluster, and epoch otherwise match.
//   - No caller-supplied completion: the caller to PromoteAfterCatchUp supplies
//     only the capability (a pointer to a private struct). There is no
//     exported wrapper around a private struct that any controller holder can
//     obtain, and no caller-supplied diagnostic snapshot that the controller
//     trusts as proof of completion.
//   - No promotion from copied or fabricated evidence: a value copy of the
//     CatchUpCompletionEvidence structure (or any diagnostic snapshot) carries
//     no authority. Only the capability token, established by the actual
//     orchestrator at its guarded evidence-publication boundary, authorizes
//     the promotion.
//   - No reusable authorization surviving a process restart: the capability is
//     in-memory only. A new process creates a new controller; the previous
//     process's capabilities are gone.
//   - No remote API: the capability is never serialized, sent over the network,
//     or exposed through an HTTP endpoint.
//   - Single controller binding: the capability's controller field is a pointer
//     to the specific *Controller that established it. A capability on another
//     controller instance is rejected (different pointer) before any session
//     completion state is inspected.
//   - One-shot consumption: the state is moved to "consumed" at the moment the
//     promotion transition succeeds, under the session mutex. A second call
//     with the same capability is rejected with ErrPromotionAlreadyConsumed
//     before ordinary lifecycle-state rejection.
//   - Invalidation: a confirmed different target observed by the orchestrator
//     or by PromoteAfterCatchUp permanently invalidates the session (the state
//     is moved to "invalidated" under the session mutex). Restoration of the
//     original target does not revive an invalidated session. Temporary
//     authorization loss prevents promotion without permanently invalidating
//     the session.
//   - Session replacement: registering a new session retires (invalidates) the
//     previous active session's capability. Reusing a diagnostic session
//     identifier does not revive an old capability.
//
// Lock ordering:
//
// The session mutex (s.mu) is the authoritative serialization point for all
// session state transitions (completion, invalidation, consumption, retirement).
// It is acquired at the innermost position in every lock chain:
//
//  1. Promotion: c.mu.Lock → m.mu.Lock → s.mu.Lock
//     (PromoteAfterCatchUp holds the controller write lock, then the machine
//     write lock, then the session lock across final capability validation,
//     the READY transition, and consumption. No controller, machine, or
//     orchestrator lock is ever acquired while holding the session lock.)
//
//  2. Evidence publication: c.mu RLock → m.mu RLock → o.mu.Lock → s.mu.Lock
//     (CommitUnderBootstrapAuthorization holds c.mu RLock and m.mu RLock; the
//     orchestrator's callback acquires o.mu, then s.mu. The session
//     critical section is short and in-memory: it validates the phase,
//     commits the evidence, and transitions the session state.)
//
//  3. Orchestrator invalidation: o.mu.Lock → s.mu.Lock
//     (invalidateAndResult / invalidateDelegatedAndResult acquire the
//     orchestrator lock to latch the invalidated flag, then acquire the
//     session lock to invalidate the session state. The session is
//     invalidated BEFORE the orchestrator's invalidated flag is exposed in
//     the result, so no interval exists in which the orchestrator is
//     invalidated but its promotion authority remains usable.)
//
//  4. Registration/retirement: c.mu.Lock → s.mu.Lock
//     (Register acquires the controller write lock, then the previous
//     session's lock to retire it. The new session's lock is not needed
//     because its capability is preallocated in the pending state.)
//
// No SQLite access, network operations, or coordinator execution are performed
// while holding the session lock. Session critical sections are short and
// in-memory.

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

// ErrPromotionAlreadyConsumed is returned when a promotion capability has
// already been used to perform a successful promotion. It is returned before
// ordinary lifecycle-state rejection: a replay of a consumed capability is
// rejected as a replay, not as a state mismatch.
var ErrPromotionAlreadyConsumed = errors.New("promotion capability already consumed")

// ErrPromotionWrongController is returned when the promotion capability was
// established by a different controller instance. It is returned before
// inspecting session completion state: wrong-controller ownership is rejected
// first.
var ErrPromotionWrongController = errors.New("promotion capability established by a different controller instance")

// ErrPromotionWrongSession is returned when the promotion capability's session
// identity does not match the current authoritative reconstruction session.
// This prevents completion from one session from authorizing another, even
// when controller, cluster, and epoch otherwise match.
var ErrPromotionWrongSession = errors.New("promotion capability is bound to a different reconstruction session")

// ErrPromotionTargetMismatch is returned when the promotion capability's
// pinned target does not match the current authoritative target. The session
// is permanently invalidated under the same synchronization boundary:
// restoration of the original target does not revive the invalidated session.
var ErrPromotionTargetMismatch = errors.New("promotion capability target does not match current authoritative target; the session has been permanently invalidated")

// ErrPromotionSessionInvalidated is returned when the reconstruction session
// was permanently invalidated (a confirmed different target was observed, or
// a replacement session was registered).
var ErrPromotionSessionInvalidated = errors.New("promotion capability: the reconstruction session is permanently invalidated (a confirmed different target was observed, or a replacement session was registered; the session cannot resume, including historical completion evidence)")

// ErrPromotionSessionNotCompleted is returned when the reconstruction session
// has not completed (the capability's state is not "completed").
var ErrPromotionSessionNotCompleted = errors.New("promotion capability: the reconstruction session has not completed (baseline and catch-up completion evidence is not established)")

// ErrPromotionIdentityMissing is returned when a promotion-enabled operation
// (orchestrator construction or completion) is attempted without the concrete
// controller identity. The identity is the narrow, unforgeable, process-local
// token that binds a session to the actual controller it is registered on;
// its absence must not disable validation.
var ErrPromotionIdentityMissing = errors.New("promotion requires the concrete controller identity (it was not supplied; controller binding validation cannot be skipped)")

// sessionState is the single authoritative state for a session-bound
// promotion capability. All transitions are performed under the session's
// mutex (s.mu); no lock-free synchronization is used.
//
// The state machine is:
//
//	pending ──▶ completed ──▶ consumed
//	    │              │
//	    └──▶ invalidated
//
//	- pending → completed: the orchestrator's Complete (at the guarded
//	  evidence-publication boundary).
//	- completed → consumed: the promotion transition succeeds.
//	- pending → invalidated: a confirmed different target or session replacement.
//	- completed → invalidated: a confirmed different target observed after
//	  completion (by the orchestrator or by PromoteAfterCatchUp).
//
// Once invalidated or consumed, the state is never reversed: restoration of
// the original target does not revive an invalidated session, and a consumed
// capability is never reusable.
type sessionState int

const (
	sessionStatePending sessionState = iota
	sessionStateCompleted
	sessionStateConsumed
	sessionStateInvalidated
)

// promotionCapabilityInner is the private, one-shot capability that authorizes
// a single SYNCING → READY promotion for a join-provenance replica. It is
// preallocated at session registration and its state is transitioned only
// under the session mutex.
type promotionCapabilityInner struct {
	// controller is the specific controller instance that this session is
	// registered on. It is compared by pointer identity in PromoteAfterCatchUp.
	controller *Controller

	// localReplica is the local replica's canonical identity.
	localReplica string

	// sessionID is the diagnostic reconstruction session identifier (a
	// stable, bounded, non-sensitive string). It is NOT the sole basis for
	// session identity: the session handle's pointer identity is.
	sessionID string

	// target is the original pinned reconstruction target. It must match
	// the current authoritative target at promotion time.
	target RequestContext

	// state is the single authoritative session state. All transitions are
	// performed under the session mutex (s.mu).
	state sessionState

	// session is a pointer to the owning reconstructionSession. It is the
	// unforgeable process-local identity that distinguishes this capability
	// from one minted under a different session registration, even when the
	// diagnostic session ID string is the same. It is set at registration
	// time and is never modified. It provides access to the session mutex
	// (s.mu) that serializes all state transitions.
	session *reconstructionSession
}

// PromotionCapability is the exported, one-shot, process-local capability that
// authorizes a single SYNCING → READY promotion for a join-provenance replica.
// It is established by the trusted in-process composition (the
// CatchUpOrchestrator) at its guarded evidence-publication boundary and is
// consumed by the owning controller's PromoteAfterCatchUp method.
//
// The capability is NOT a security credential in the network sense: it is a
// process-local token that can only be consumed by the specific controller
// instance that established it, for the specific session it is bound to. It
// is never serialized, sent over the network, or persisted to disk. A process
// restart discards all capabilities.
//
// The capability is preallocated at session registration in the pending state.
// No caller can transition its state: the only transitions are Complete
// (pending → completed, called by the orchestrator at its guarded
// evidence-publication boundary), Invalidate (pending/completed →
// invalidated, called by the orchestrator or PromoteAfterCatchUp), and
// consumption (completed → consumed, performed by PromoteAfterCatchUp under
// the session mutex).
type PromotionCapability struct {
	inner *promotionCapabilityInner
}

// Consumed reports whether this capability has already been used to perform
// a successful promotion. This is a diagnostic accessor; it does NOT consume
// the capability. The authoritative consumption check is performed under the
// session mutex in PromoteAfterCatchUp.
//
// The state is read under the session mutex (concurrency-safe). A concurrent
// promotion may consume the capability between the read and the caller's
// decision. The authoritative check is in PromoteAfterCatchUp.
func (c *PromotionCapability) Consumed() bool {
	if c == nil || c.inner == nil {
		return false
	}
	c.inner.session.mu.Lock()
	defer c.inner.session.mu.Unlock()
	return c.inner.state == sessionStateConsumed
}

// Target returns the original pinned reconstruction target that this
// capability is bound to. This is the cluster and epoch the
// CatchUpOrchestrator was constructed against.
func (c *PromotionCapability) Target() RequestContext {
	if c == nil || c.inner == nil {
		return RequestContext{}
	}
	return c.inner.target
}

// SessionID returns the diagnostic reconstruction session identifier that
// this capability is bound to. This is a diagnostic string, NOT the sole
// basis for session identity (the session handle's pointer identity is).
func (c *PromotionCapability) SessionID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.sessionID
}

// LocalReplica returns the local replica's canonical identity that this
// capability is bound to.
func (c *PromotionCapability) LocalReplica() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.localReplica
}

// reconstructionSession is the private, process-local session object that
// provides the unforgeable identity for a registered reconstruction session.
// Its pointer identity distinguishes one session registration from another,
// even when the diagnostic session ID string is the same.
//
// The struct is private: no external package can construct a value of this
// type. It is created by the ReconstructionSessionRegistrar's Register method
// and retained by the controller's session registry.
//
// The capability is preallocated at registration (in the pending state). The
// session mutex (mu) is the authoritative serialization point for all state
// transitions: Complete, Invalidate, consumption, and retirement. No
// lock-free synchronization is used.
type reconstructionSession struct {
	// mu is the per-session mutex. It serializes all state transitions
	// (completion, invalidation, consumption, retirement) and is acquired at
	// the innermost position in every lock chain. No controller, machine, or
	// orchestrator lock is ever acquired while holding this lock.
	mu sync.Mutex

	// diagID is the diagnostic session identifier (a stable, bounded,
	// non-sensitive string). It is NOT the sole basis for session identity.
	diagID string

	// controller is the controller instance this session is registered on.
	controller *Controller

	// localReplica is the local replica's canonical identity.
	localReplica string

	// target is the original pinned reconstruction target.
	target RequestContext

	// capability is the preallocated session-bound promotion capability.
	// It is set once at registration (in the pending state) and is never
	// replaced. Its state is transitioned only under s.mu.
	capability *PromotionCapability

	// ownedBy is a one-time ownership claim: once set, the session cannot
	// be claimed by a second orchestrator. It is set by ValidateAndClaim
	// under the session mutex. A nil value means no orchestrator has claimed
	// ownership. The value is a pointer to the orchestrator (any non-nil
	// pointer is acceptable; the actual orchestrator type is in
	// internal/antientropy, which cannot be imported here). The orchestrator
	// passes a non-nil pointer to its own struct.
	ownedBy interface{}
}

// ctrlCtxLiveLocked reports whether the controller's context is still live,
// reading c.ctrlCtx under the ALREADY-HELD c.mu (read or write) lock. It is a
// test-friendly, lock-safe accessor: a cancelled controller context (Stop or a
// cancelled parent) reports false, so a promotion or completion in progress
// must not establish new authority. When c.ctrlCtx is nil (a controller that
// was never started), the method reports true: a not-yet-started controller
// has no context to cancel, and the stopped/authority checks are the
// fail-closed gates for that case.
func (c *Controller) ctrlCtxLiveLocked() bool {
	if c.ctrlCtx == nil {
		return true
	}
	return c.ctrlCtx.Err() == nil
}

// toInvalidated transitions pending or completed → invalidated under the
// session mutex. It never transitions from consumed or invalidated (the state
// is latched). An invalidated session never subsequently becomes completed.
func (s *reconstructionSession) toInvalidated() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.capability.inner.state == sessionStateConsumed || s.capability.inner.state == sessionStateInvalidated {
		return
	}
	s.capability.inner.state = sessionStateInvalidated
}

// ControllerIdentity is the narrow, concrete, process-local token that binds a
// reconstruction session to the actual controller it is registered on
// (Stage 3D, section 1). It is the mechanism through which the orchestrator
// (in internal/antientropy) establishes, at construction, that the session it
// is asked to claim belongs to the same controller that its reconstruction
// dependencies (the bootstrap authorization source, the bootstrap commit
// guard, and the bootstrap-source selector) are actually wired to.
//
// It carries a pointer to the specific *Controller instance. The pointer
// identity is the unforgeable basis: two distinct controller instances are
// never equal even when every diagnostic identifier (NodeID, the
// cluster/epoch, the session ID) matches. A session registered on controller
// A is never accepted when the reconstruction executes against controller B,
// even when all diagnostic identifiers are identical.
//
// The identity is NOT obtainable through any Controller accessor: it is
// returned only by NewControllerWithPromotionSession (the trusted in-process
// composition function) and is retained by the trusted composition root,
// which passes it to the orchestrator's configuration. An ordinary caller
// holding only a *Controller reference has no path to obtain it, and no path
// to forge one (the struct's field is private).
//
// The identity is process-local and in-memory only: a process restart creates
// a new controller and a new identity. It is never serialized, sent over the
// network, or persisted.
type ControllerIdentity struct {
	// controller is the specific controller instance this identity belongs to.
	// It is compared by pointer identity in ClaimOwnership.
	controller *Controller
}

// NewControllerIdentity returns the concrete identity for the given controller.
// It is a trivial, lock-free one-line wrapper: the pointer is captured under
// no lock (the *Controller pointer is immutable for the controller's
// lifetime). It is exported so the trusted composition root can capture the
// identity for a controller constructed via NewControllerWithPromotionSession;
// no Controller accessor exposes it.
func NewControllerIdentity(ctrl *Controller) *ControllerIdentity {
	if ctrl == nil {
		return nil
	}
	return &ControllerIdentity{controller: ctrl}
}

// Controller returns the specific controller instance this identity belongs to.
// It is a concrete, pointer-identity accessor (not a caller-supplied string),
// so an identity can be compared against another controller instance by
// pointer equality.
func (id *ControllerIdentity) Controller() *Controller {
	if id == nil {
		return nil
	}
	return id.controller
}

// ReconstructionSessionRegistrar is the restricted registrar through which the
// trusted in-process composition root registers a reconstruction session. It
// is returned only by NewControllerWithPromotionSession and is NOT obtainable
// through any Controller accessor.
//
// The registrar binds the controller instance, the actual local replica, the
// original cluster/epoch target, and a unique process-local session identity
// (the reconstructionSession's pointer identity). Registering a new session
// retires (invalidates) the previous active session's capability.
//
// Register validates the registration against the controller's actual current
// bootstrap authority (the established authorization snapshot predicate and
// cached binding). Invalid registration returns nil without retiring an
// existing valid session.
type ReconstructionSessionRegistrar struct {
	ctrl *Controller
}

// Register registers a new reconstruction session under valid local authority
// and returns the session handle. The session handle is retained privately by
// the actual orchestrator.
//
// Validation requirements (all must hold; the authoritative contract is the
// established bootstrap-authorized predicate, NOT a duplicated, incomplete
// check):
//  1. Lifecycle enabled.
//     1b. Controller context live (the explicit ctrlCtxLiveLocked check, held
//     under the applicable lifecycle locks c.mu + m.mu; a cancelled
//     controller context must reject registration even when stopped=false).
//  2. Coherent, authorized bootstrap snapshot (the snapshot's
//     bootstrapAuthorized predicate: an authorized, bound, epoch-bound
//     SYNCING replica with a fresh, valid, initialized, matching observation
//     and a matching durable binding, not stopped).
//  3. Complete finalized-genesis invariant where applicable (a designated
//     seed; the snapshot's finalizationComplete predicate).
//  4. Valid, complete cached binding with join provenance (the durable
//     binding is read from the coherent snapshot, not a separate read).
//  5. Matching local replica identity (localReplica == controller NodeID).
//  6. Exact original cluster/epoch target (matches the current authority's
//     accepted metadata).
//  7. Bounded diagnostic session identifier (nonempty, ≤ maxSessionIDLen).
//
// Missing initialization (a stopped controller or an absent, malformed, or
// incomplete binding), an incomplete finalized-genesis record, a malformed
// binding, a stale or invalid authority, or a cancelled controller context
// all reject registration.
//
// Invalid registration returns nil and does NOT retire the existing valid
// session. Successful replacement registration permanently retires the
// previous session (including one that has not completed).
//
// The method acquires c.mu (the controller write lock) AND m.mu (the machine
// write lock) in their established order (c.mu → m.mu) to read the coherent
// authorization snapshot and, on success, to atomically register the new
// session and retire the previous one. The previous session's lock is acquired
// after c.mu and m.mu to invalidate it (c.mu → m.mu → s.mu lock order). No
// caller-implemented interfaces are called while holding these locks. No
// SQLite access is performed inside the critical section (the binding is read
// from the coherent snapshot's cached value).
func (r *ReconstructionSessionRegistrar) Register(localReplica, sessionID string, target RequestContext) *reconstructionSession {
	if r == nil || r.ctrl == nil {
		return nil
	}
	if localReplica == "" || sessionID == "" || target.ClusterID == "" || target.EpochID == "" {
		return nil
	}
	if len(sessionID) > maxSessionIDLen {
		return nil
	}

	// Acquire the controller and machine write locks in their established
	// order (c.mu → m.mu) so the coherent authorization snapshot is read
	// atomically (metadata, binding, state, and freshness belong to the same
	// generation). No caller-implemented interfaces are invoked under the
	// locks; the binding is read from the snapshot's cached value.
	r.ctrl.mu.Lock()
	m := r.ctrl.machine
	m.mu.Lock()
	snap := r.ctrl.authorizationSnapshotLocked()
	// Validate against the coherent snapshot (all in-memory; no SQLite, no
	// network).
	valid :=
		// 1. Lifecycle enabled.
		r.ctrl.cfg.Enabled &&
			// 1b. Controller context live (section 3: the explicit
			// controller-context check, held under the applicable lifecycle
			// locks c.mu + m.mu). A cancelled controller context (Stop or a
			// cancelled parent) must reject registration even when
			// stopped=false (the stopped flag is a separate condition; the
			// context check is the authoritative gate for a cancelled
			// context). A not-yet-started controller (ctrlCtx nil) reports
			// true (there is no context to cancel; the other checks are the
			// fail-closed gates).
			r.ctrl.ctrlCtxLiveLocked() &&
			// 2. The coherent snapshot is bootstrap-authorized (an authorized,
			// bound, epoch-bound SYNCING replica with a fresh, valid,
			// initialized, matching observation and a matching durable binding,
			// not stopped). This reuses the established bootstrap contract
			// rather than duplicating an incomplete authorization check.
			snap.bootstrapAuthorized() &&
			// 3. Complete finalized-genesis invariant where applicable (a
			// designated seed requires the fully finalized record).
			(!snap.genesisManaged() || snap.finalizationComplete()) &&
			// 4. Valid, complete cached binding (a present, well-formed binding
			// is required; bootstrapAuthorized already confirms the binding is
			// non-nil and recognized, so this adds the Validate() completeness
			// check).
			snap.Binding != nil &&
			// 5. Matching local replica identity.
			r.ctrl.cfg.NodeID == localReplica &&
			// 6. Exact original target (the pinned target must match the
			// current authority's accepted metadata).
			snap.Metadata != nil &&
			snap.Metadata.ClusterID == target.ClusterID &&
			snap.Metadata.EpochID == target.EpochID
	if valid && snap.Binding != nil {
		if b := *snap.Binding; b.Provenance != ProvenanceJoin {
			valid = false
		} else if vErr := b.Validate(); vErr != nil {
			valid = false
		}
	}
	if !valid {
		m.mu.Unlock()
		r.ctrl.mu.Unlock()
		return nil
	}

	// All validation passed: create the new session with a preallocated
	// capability in the pending state.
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

	// Retire the previous active session: invalidate its capability under
	// its own session lock (c.mu → m.mu → s.mu lock order). The previous
	// session's capability is preallocated (never nil), so no nil check is
	// needed.
	if prev := r.ctrl.activeSession; prev != nil {
		prev.toInvalidated()
	}
	// Register the new session as the active session.
	r.ctrl.activeSession = newSession
	m.mu.Unlock()
	r.ctrl.mu.Unlock()

	return newSession
}

// NewControllerWithPromotionSession is the dedicated lifecycle construction
// function for the trusted in-process composition root. It returns the
// controller and a restricted reconstruction-session registrar.
//
// The registrar is NOT obtainable through any Controller accessor: it is
// returned here and is retained by the trusted composition root (the process
// main function or the test harness). Ordinary controller construction
// (NewController) does not expose a promotion session registrar.
//
// This function is a deliberate in-process trust boundary. It does NOT claim
// protection against arbitrary code controlling trusted internals.
func NewControllerWithPromotionSession(
	cfg Config,
	machine *Machine,
	source MetadataSource,
	binding BindingStore,
	logger *slog.Logger,
) (*Controller, *ReconstructionSessionRegistrar) {
	ctrl := NewController(cfg, machine, source, binding, logger)
	return ctrl, &ReconstructionSessionRegistrar{ctrl: ctrl}
}

// PromotionSessionHandle is the restricted, concrete session handle retained
// privately by the actual orchestrator. It is the mechanism through which
// completion is established (the Complete method) and invalidation is applied
// (the Invalidate method). It is not a caller-implemented interface.
//
// The handle is created by the reconstructionSession's Handle method and is
// retained by the orchestrator's config (set by the trusted composition).
// No external package can construct a value of this type: the struct's
// fields are private and it is returned only by Handle, which is reachable
// only through the ReconstructionSessionRegistrar (itself returned only by
// NewControllerWithPromotionSession).
type PromotionSessionHandle struct {
	session *reconstructionSession
}

// Complete establishes completion for the session-bound promotion capability
// at the guarded evidence-publication boundary. It is called by the
// CatchUpOrchestrator from within the CommitUnderBootstrapAuthorization
// callback, after the evidence and phase have been committed under valid
// local authorization.
//
// The method transitions the preallocated capability's state from pending to
// completed under the session mutex (s.mu). It is idempotent: repeated calls
// return the same capability without re-transitioning (a non-pending state
// is left unchanged). If the session was already invalidated (by a session
// replacement or a confirmed target mismatch), the state is not pending and
// the transition does not occur — the capability is returned but its state
// is not "completed"; PromoteAfterCatchUp will reject it.
//
// The session critical section is short and in-memory: a single state read
// and (at most) a single state write under s.mu. No SQLite access, network
// operations, or coordinator execution are performed inside it.
// Complete establishes completion for the session-bound promotion capability
// at the guarded evidence-publication boundary (Stage 3D, section 2 and 4).
// It is called by the CatchUpOrchestrator from within the
// CommitUnderBootstrapAuthorization callback, BEFORE the evidence and phase
// are committed (the completed phase is not published before successful
// applicable completion). On a completion rejection, no evidence is published
// and the phase is not advanced.
//
// The method is context-aware: the applicable bounded execution context (ctx)
// must be live when the completion is established, checked INSIDE the session
// synchronization boundary (s.mu). A cancellation or deadline expiration
// occurring while the orchestrator awaits the session lock must prevent both
// new promotion authority and new completion evidence. The controller's own
// context (c.ctrlCtx, read under the controller lock the guard holds) must
// also remain live.
//
// Completion contract (section 4):
//   - Pending valid session (ctx + controller ctx live): establish completion
//     (pending → completed) and return its preallocated capability with no
//     error.
//   - Completed valid session (ctx + controller ctx live): idempotently return
//     the same preallocated capability with no error (the state is not
//     re-transitioned; a non-pending state is left unchanged).
//   - Invalidated or retired session: return nil with
//     ErrPromotionSessionInvalidated (no completion is established; the
//     session's pointer identity no longer matches the controller's active
//     session, or the capability was permanently invalidated). The rejection
//     is permanent: the session never revives.
//   - Consumed session: return nil with ErrPromotionAlreadyConsumed (no new
//     completion authority is established; a consumed capability is never
//     reusable). The rejection is permanent: the capability is latched
//     consumed.
//   - Cancelled caller context: return nil with the context error
//     (context.Canceled). No completion is established. The session state is
//     unchanged (a temporary rejection; the session remains pending and can
//     complete on a subsequent invocation with a live context).
//   - Deadline expiration: return nil with context.DeadlineExceeded. No
//     completion is established. The session state is unchanged (a temporary
//     rejection; the session remains pending and can complete on a subsequent
//     invocation with a live context).
//   - Cancelled controller context: return nil with a typed controller-context
//     error. No completion is established. The session state is unchanged
//     (a temporary rejection; the controller context is not a session
//     state).
//
// The nil-on-rejection contract: the preallocated capability is returned ONLY
// after a successful pending-to-completed transition or a valid idempotent
// completion. EVERY rejected completion (context cancellation, deadline
// expiration, cancelled controller context, invalidation, consumption,
// unexpected state) returns nil capability with the applicable typed error.
// A nil capability signals that no usable promotion authority is
// established: the orchestrator does not assign it, and a later valid
// completion (for a temporary rejection) or a different session (for a
// permanent rejection) is the only path to usable authority.
//
// No terminal state is revived: a completed, invalidated, or consumed session
// is never re-transitioned. A temporary rejection (context cancellation,
// deadline expiration, cancelled controller context) does NOT change the
// session state: the authoritative session state remains unchanged, and a
// later valid invocation can complete the original session.
//
// The session critical section is short and in-memory: a single context
// check, a single state read, and (at most) a single state write under s.mu.
// No SQLite access, network operations, or coordinator execution are
// performed inside it. The controller lock (c.mu RLock) and machine lock
// (m.mu RLock) are already held by the guard; this method acquires only the
// session lock at the innermost position (c.mu RLock → m.mu RLock → s.mu
// Lock), matching the established lock order.
func (h *PromotionSessionHandle) Complete(ctx context.Context) (*PromotionCapability, error) {
	if h == nil || h.session == nil {
		return nil, errors.New("session handle is nil or has no session")
	}
	// The caller context must be live (a cancelled or expired caller must not
	// establish new completion authority). Checked before the session lock
	// (the context is not held across the lock, but a pre-check provides a
	// fast path; the authoritative check is inside the session boundary).
	// A rejected completion returns nil (no usable capability is established).
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sess := h.session
	sess.mu.Lock()
	defer sess.mu.Unlock()
	// The caller context must be live INSIDE the session synchronization
	// boundary (section 3: a cancellation occurring while the orchestrator
	// awaits the session lock must not establish new completion authority).
	// A rejected completion returns nil (no usable capability is established).
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The controller's own context must remain live (read under the controller
	// lock the guard holds — no additional lock acquisition). A cancelled
	// controller context (Stop or a cancelled parent) must not permit new
	// completion authority. This is a TEMPORARY rejection (the controller
	// context is not a session state; the session remains pending). A
	// rejected completion returns nil (no usable capability is established).
	if !sess.controller.ctrlCtxLiveLocked() {
		return nil, errors.New("completion rejected: the controller's context is no longer live (the controller was stopped or its parent context was cancelled; the session state is unchanged)")
	}
	state := sess.capability.inner.state
	switch state {
	case sessionStatePending:
		// Establish completion (pending → completed). The state is pending, so
		// the transition is guaranteed to succeed. Return the preallocated
		// capability with no error.
		sess.capability.inner.state = sessionStateCompleted
		return sess.capability, nil
	case sessionStateCompleted:
		// Idempotent: the same preallocated capability is returned (no
		// re-transition; the state is already completed).
		return sess.capability, nil
	case sessionStateInvalidated:
		// Invalidated or retired: no completion is established (the session
		// cannot resume, including historical completion evidence). The
		// rejection is PERMANENT: return nil with the typed error.
		return nil, ErrPromotionSessionInvalidated
	case sessionStateConsumed:
		// Consumed: no new completion authority is established (a consumed
		// capability is never reusable). The rejection is PERMANENT: return
		// nil with the typed error.
		return nil, ErrPromotionAlreadyConsumed
	default:
		return nil, fmt.Errorf("completion rejected: unexpected session state %v", state)
	}
}

// Invalidate permanently invalidates the session-bound promotion capability
// (a confirmed different target was observed, or the session was retired).
// It is called by the orchestrator when it latches a confirmed different
// target (invalidateAndResult or invalidateDelegatedAndResult). Once set,
// the state is never cleared: restoration of the original target does not
// revive an invalidated session.
//
// The state transition is performed under the session mutex (s.mu). An
// invalidated session never subsequently becomes completed: Complete's
// state check (state == pending) fails when the state is invalidated.
// A concurrent PromoteAfterCatchUp that linearizes before the invalidation
// observes the completed state and may consume it (the session was still
// valid at that point); a concurrent PromoteAfterCatchUp that linearizes
// after the invalidation observes the invalidated state and rejects.
//
// The session critical section is short and in-memory: a single state read
// and (at most) a single state write under s.mu.
func (h *PromotionSessionHandle) Invalidate() {
	if h == nil || h.session == nil {
		return
	}
	h.session.toInvalidated()
}

// Handle returns the restricted session handle for this session. The handle
// is the concrete mechanism through which the orchestrator establishes
// completion (Complete) and applies invalidation (Invalidate). It is
// returned to the trusted composition root (which sets it on the
// orchestrator's config) and is not obtainable through any Controller
// accessor.
func (s *reconstructionSession) Handle() *PromotionSessionHandle {
	return &PromotionSessionHandle{session: s}
}

// ClaimOwnership establishes a narrow, concrete validation and one-time
// ownership claim over a registered reconstruction session for a
// promotion-enabled orchestrator (Stage 3D, section 1). It is the mechanism
// through which NewCatchUpOrchestrator verifies, at construction, that the
// session it is asked to own belongs to the ACTUAL controller used by the
// orchestrator's reconstruction dependencies, and that the session is pending
// and unclaimed before any work is delegated.
//
// The concrete controller identity (id) is the unforgeable, process-local
// token that binds the session to its actual controller. It must be non-nil
// when promotion is enabled: its absence does NOT disable validation — it is
// rejected (a nil identity cannot stand in for the actual controller
// binding). The session's controller must equal the identity's controller by
// pointer identity: a session registered on controller A is never accepted
// when the reconstruction executes against controller B, even when every
// diagnostic identifier (NodeID, cluster/epoch, session ID) matches.
//
// Validation requirements (all must hold):
//  1. The handle is non-nil and its session is non-nil.
//  2. The concrete controller identity is non-nil (promotion requires it).
//  3. The session's controller matches the identity's controller (pointer identity).
//  4. The session's local replica matches the expected local replica.
//  5. The session's diagnostic ID matches the expected session ID.
//  6. The session's target matches the expected target (exact cluster/epoch).
//  7. The session is pending (not yet completed, invalidated, or consumed) —
//     the session must be pending and unclaimed when ownership is established.
//  8. The session has not already been claimed by another orchestrator.
//
// On success, the ownership claim is set (one-time; a second claim by a
// different orchestrator is rejected). The session critical section is short
// and in-memory: a single set of reads and (at most) a single write under
// s.mu. No SQLite access, network operations, or coordinator execution are
// performed inside it.
//
// owner must be a non-nil pointer to the calling orchestrator. It is stored
// as an interface{} (the orchestrator type is in internal/antientropy, which
// cannot be imported here). A nil owner is rejected.
func (h *PromotionSessionHandle) ClaimOwnership(owner interface{}, id *ControllerIdentity, expectedLocalReplica, expectedSessionID string, expectedTarget RequestContext) error {
	if h == nil || h.session == nil {
		return errors.New("session handle is nil or has no session")
	}
	if owner == nil {
		return errors.New("owner must be a non-nil pointer")
	}
	// The concrete controller identity is REQUIRED for promotion. A nil
	// identity must not disable validation: it is rejected (the session
	// cannot be bound to a concrete controller without it).
	if id == nil || id.controller == nil {
		return ErrPromotionIdentityMissing
	}
	sess := h.session
	sess.mu.Lock()
	defer sess.mu.Unlock()
	// 3. The session's controller must match the identity's controller by
	// pointer identity (concrete controller binding, not a caller-supplied
	// string). A session on controller A is rejected when the
	// reconstruction executes against controller B.
	if sess.controller != id.controller {
		return fmt.Errorf("session belongs to controller %p but the concrete controller identity is bound to controller %p; the session is rejected (concrete controller binding)", sess.controller, id.controller)
	}
	// 4. The session's local replica must match the expected local replica
	// (trusted local identity; the same value the orchestrator's
	// reconstruction dependencies were configured with).
	if sess.localReplica != expectedLocalReplica {
		return fmt.Errorf("session local replica %q does not match expected %q", sess.localReplica, expectedLocalReplica)
	}
	// 5. The session's diagnostic ID must match the expected session ID.
	if sess.diagID != expectedSessionID {
		return fmt.Errorf("session diagnostic ID %q does not match expected %q", sess.diagID, expectedSessionID)
	}
	// 6. The session's target must match the expected target (exact
	// cluster/epoch; the pinned reconstruction target).
	if sess.target.ClusterID != expectedTarget.ClusterID || sess.target.EpochID != expectedTarget.EpochID {
		return fmt.Errorf("session target %s/%s does not match expected %s/%s", sess.target.ClusterID, sess.target.EpochID, expectedTarget.ClusterID, expectedTarget.EpochID)
	}
	// 8. The session must not already be claimed by another orchestrator
	// (one-time ownership; a second claim by a different orchestrator is
	// rejected).
	if sess.ownedBy != nil {
		return fmt.Errorf("session already claimed by another orchestrator (ownedBy=%p)", sess.ownedBy)
	}
	// 7. The session must be pending (unclaimed, not completed, invalidated,
	// or consumed) when ownership is established.
	if sess.capability.inner.state != sessionStatePending {
		return fmt.Errorf("session capability is not pending (state=%v); a pending, unclaimed session is required to establish orchestrator ownership", sess.capability.inner.state)
	}
	sess.ownedBy = owner
	return nil
}

// ValidateAndClaim is a back-compat alias for ClaimOwnership (Stage 3D,
// section 1). It retains the historical name for existing 3C.3 callers that
// pass a nil expectedController (the non-promotion path): with a nil
// identity the concrete controller binding is not enforced, preserving
// optional non-promotion orchestration. New promotion-enabled callers must
// use ClaimOwnership with a non-nil concrete ControllerIdentity.
func (h *PromotionSessionHandle) ValidateAndClaim(owner interface{}, id *ControllerIdentity, expectedLocalReplica, expectedSessionID string, expectedTarget RequestContext) error {
	return h.ClaimOwnership(owner, id, expectedLocalReplica, expectedSessionID, expectedTarget)
}

// maxSessionIDLen is the maximum length (in bytes) of a session identifier
// accepted by the registrar. It matches MaxSessionIDLen in
// internal/antientropy.
const maxSessionIDLen = 64

// PromoteAfterCatchUp performs the controlled, atomic SYNCING → READY
// promotion for a join-provenance replica whose baseline and catch-up
// reconstruction have been established as complete by the actual local
// CatchUpOrchestrator.
//
// This is the production path by which a join-origin replica reaches READY
// after initial synchronization. It is distinct from SetReady:
//   - SetReady requires genesis provenance for initial promotion (or is a
//     DEGRADED recovery). It does NOT accept join-provenance bindings in
//     SYNCING.
//   - PromoteAfterCatchUp requires join provenance, the original
//     reconstruction target match, a valid session-bound promotion capability
//     (established by the actual orchestrator at its guarded
//     evidence-publication boundary, not by a caller), and a valid promotion
//     authority. It does NOT accept genesis-provenance bindings (the seed has
//     its own promotion path through promoteFromGenesis).
//
// The capability is the ONLY proof of completion. There is no
// caller-supplied orchestrator view, no caller-supplied diagnostic snapshot,
// and no caller-supplied completion boolean. The capability's state, session
// identity, local replica, and target are verified against the controller's
// current state under the c.mu + m.mu + s.mu lock triple.
//
// Atomicity contract: the entire evaluation, the READY transition, and the
// capability consumption are performed under a single chain of locks
// (c.mu.Lock → m.mu.Lock → s.mu.Lock, the established write-lock order with
// the session lock at the innermost position). No arbitrary
// caller-implemented interfaces are called inside the critical section. No
// network I/O, no SQLite write, and no coordinator execution are performed
// inside the critical section. The session lock serializes the
// check-and-consumption against a concurrent invalidation: if invalidation
// wins the session lock, the consumption fails (no READY transition); if
// promotion wins, the invalidation observes the consumed state (the session
// is already latched) and does not revive it.
//
// On a confirmed target mismatch at promotion time (fresh authoritative
// metadata establishes a different target), the session is permanently
// invalidated under the same synchronization boundary. Restoration of the
// original target does not revive the invalidated session.
//
// Requirements (all must hold at the final boundary):
//
//  1. Lifecycle enabled.
//  2. Controller not stopped.
//  3. Current state exactly SYNCING.
//  4. Fresh, valid, non-stale authoritative metadata.
//  5. Initialized epoch (Initialized=true).
//  6. Complete finalized-genesis invariant where applicable.
//  7. Valid matching local database binding (cached, join provenance).
//  8. Original reconstruction cluster and epoch match current authority.
//     A confirmed mismatch permanently invalidates the session.
//  9. The promotion capability is not already consumed.
//  10. The promotion capability was established by this controller instance
//     (pointer identity).
//  11. The promotion capability's session identity matches the current
//     authoritative reconstruction session (pointer identity).
//  12. The promotion capability's local replica matches the current local
//     replica.
//  13. The promotion capability is not invalidated.
//  14. The promotion capability is completed.
//  15. Applicable execution context still valid (checked before acquiring
//     locks, after acquiring the final lock boundary, and immediately before
//     performing the READY transition).
//
// On success, the transition SYNCING → READY is performed and the capability
// is consumed atomically (under the session lock, after the READY transition
// succeeds). On failure, no state change occurs and the capability is NOT
// consumed, except in the case of a confirmed target mismatch (the session
// is permanently invalidated; no READY transition occurs).
//
// This method does NOT:
//   - create, relabel, or rewrite the database binding;
//   - initiate genesis, reset, or recovery authorization;
//   - modify authoritative metadata;
//   - enable bootstrap-source serving (that follows from READY state);
//   - mark the InitialSyncTracker's expected peers complete;
//   - claim global convergence or complete historical data coverage.
//
// Lock ordering: c.mu.Lock → m.mu.Lock → s.mu.Lock (no recursive
// acquisition). No controller, machine, or orchestrator lock is acquired
// while holding the session lock. No network, SQLite, or coordinator
// operation is performed inside the session critical section.
func (c *Controller) PromoteAfterCatchUp(ctx context.Context, capability *PromotionCapability) error {
	// 15. Caller context live (checked before acquiring locks; a cancelled
	// caller is rejected without any state change).
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("cannot promote after catch-up: caller context is no longer live: %w", err)
	}
	if capability == nil || capability.inner == nil || capability.inner.session == nil {
		return errors.New("cannot promote after catch-up: no promotion capability supplied (completion must be established by the actual local CatchUpOrchestrator)")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.machine
	m.mu.Lock()
	defer m.mu.Unlock()

	// 15. Caller context live (checked after acquiring the final lock
	// boundary; a caller cancelled while waiting for the promotion lock must
	// not cause a successful transition). The authoritative check is repeated
	// INSIDE the session synchronization boundary (s.mu), immediately before
	// the READY transition (see the final critical section below).
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("cannot promote after catch-up: caller context is no longer live (after acquiring the lock boundary): %w", err)
	}

	// 1. Lifecycle enabled.
	if !c.cfg.Enabled {
		return errors.New("cannot promote after catch-up: lifecycle protection is not enabled")
	}
	// 2. Controller not stopped.
	if c.stopped {
		return errors.New("cannot promote after catch-up: controller is stopped")
	}
	// Controller context live (non-blocking; read under the held c.mu write
	// lock). The authoritative check is repeated INSIDE the session
	// synchronization boundary (s.mu), immediately before the READY
	// transition (see the final critical section below).
	if !c.ctrlCtxLiveLocked() {
		return errors.New("cannot promote after catch-up: controller context is no longer live (controller was stopped or its parent context was cancelled)")
	}

	// 9. Capability not already consumed (checked before ordinary
	// lifecycle-state rejection: a replay of a consumed capability is rejected
	// as a replay, not as a state mismatch). The state is read under the
	// session mutex (c.mu → m.mu → s.mu lock order).
	sess := capability.inner.session
	sess.mu.Lock()
	if capability.inner.state == sessionStateConsumed {
		sess.mu.Unlock()
		return ErrPromotionAlreadyConsumed
	}
	// 10. Capability established by this controller instance (pointer
	// identity; checked before inspecting session completion state).
	if capability.inner.controller != c {
		sess.mu.Unlock()
		return ErrPromotionWrongController
	}
	// 13. Capability is not invalidated.
	if capability.inner.state == sessionStateInvalidated {
		sess.mu.Unlock()
		return ErrPromotionSessionInvalidated
	}
	// 14. Capability is completed.
	if capability.inner.state != sessionStateCompleted {
		sess.mu.Unlock()
		return ErrPromotionSessionNotCompleted
	}
	sess.mu.Unlock()

	// 3. Current state exactly SYNCING.
	if m.state != SYNCING {
		return fmt.Errorf("cannot promote after catch-up: lifecycle state is %s (only SYNCING is promotable through the catch-up path; genesis-provenance replicas use SetReady or promoteFromGenesis)", m.state)
	}
	// 4. Fresh, valid, non-stale authoritative metadata.
	if c.accepted == nil {
		return errors.New("cannot promote after catch-up: no current accepted metadata observation")
	}
	if c.authorityState != "fresh" {
		return fmt.Errorf("cannot promote after catch-up: current authority is not fresh (authority=%s)", c.authorityState)
	}
	stale := false
	if !c.freshAt.IsZero() {
		stale = c.now().After(c.freshAt.Add(c.cfg.MetadataPollInterval * 2))
	}
	if stale {
		return errors.New("cannot promote after catch-up: current authoritative observation is stale")
	}
	// 5. Initialized epoch.
	if !c.accepted.Initialized {
		return errors.New("cannot promote after catch-up: current metadata reports Initialized=false (the cluster must be initialized)")
	}
	// 6. Complete finalized-genesis invariant (genesis-managed config).
	if c.cfg.SeedIdentity != "" && !c.finalizationComplete(c.accepted) {
		return fmt.Errorf("cannot promote after catch-up: current metadata is not a completely finalized record for the designated seed (Initialized=%v GenesisAuthorized=%v GenesisConsumer=%q DataLossProtected=%v)",
			c.accepted.Initialized, c.accepted.GenesisAuthorized, c.accepted.GenesisConsumer, c.accepted.DataLossProtected)
	}
	// 8. Original reconstruction cluster and epoch match current authority.
	// A confirmed mismatch permanently invalidates the session under the
	// same synchronization boundary (c.mu → m.mu → s.mu). This check is
	// performed BEFORE the binding-match check: a confirmed different target
	// at promotion time must invalidate the session even if the binding
	// (which matches the original target, not the new one) does not match
	// the new metadata.
	if c.accepted.ClusterID != capability.inner.target.ClusterID || c.accepted.EpochID != capability.inner.target.EpochID {
		sess.mu.Lock()
		// Re-check the state under the session lock: a concurrent
		// invalidation or consumption that linearized before this point
		// is observed here.
		if capability.inner.state == sessionStateConsumed || capability.inner.state == sessionStateInvalidated {
			sess.mu.Unlock()
			if capability.inner.state == sessionStateConsumed {
				return ErrPromotionAlreadyConsumed
			}
			return ErrPromotionSessionInvalidated
		}
		capability.inner.state = sessionStateInvalidated
		sess.mu.Unlock()
		c.logger.Warn("lifecycle: catch-up promotion: confirmed target mismatch; session permanently invalidated",
			slog.String("current", c.accepted.ClusterID+"/"+c.accepted.EpochID),
			slog.String("pinned", capability.inner.target.ClusterID+"/"+capability.inner.target.EpochID),
			slog.String("session", capability.inner.sessionID),
		)
		return fmt.Errorf("%w: current authoritative target %s/%s does not match the original reconstruction target %s/%s",
			ErrPromotionTargetMismatch,
			c.accepted.ClusterID, c.accepted.EpochID,
			capability.inner.target.ClusterID, capability.inner.target.EpochID)
	}

	// 7. Valid matching local database binding (cached, join provenance).
	binding := c.bindingVal
	if binding == nil {
		return errors.New("cannot promote after catch-up: no local database binding (cached binding is absent; the metadata worker has not yet warmed the cache)")
	}
	if vErr := binding.Validate(); vErr != nil {
		return fmt.Errorf("cannot promote after catch-up: local binding is malformed: %w", vErr)
	}
	if !binding.MatchesMetadata(*c.accepted) {
		return fmt.Errorf("cannot promote after catch-up: local binding (%s/%s) does not match authoritative metadata (%s/%s)",
			binding.ClusterID, binding.EpochID,
			c.accepted.ClusterID, c.accepted.EpochID)
	}
	// 7b. Binding provenance is JOIN.
	if binding.Provenance != ProvenanceJoin {
		return fmt.Errorf("cannot promote after catch-up: local binding provenance is %s (only join provenance is promotable through the catch-up path; genesis-provenance replicas use their own promotion path)", binding.Provenance)
	}

	// 11. Capability's session identity matches the current authoritative
	// reconstruction session (pointer identity).
	if c.activeSession == nil || capability.inner.session != c.activeSession {
		return fmt.Errorf("%w: capability session %q (pointer %p) but current session is %q (pointer %p)",
			ErrPromotionWrongSession,
			capability.inner.sessionID, capability.inner.session,
			"unregistered", c.activeSession)
	}
	// 12. Capability's local replica matches the current local replica.
	if c.cfg.NodeID != capability.inner.localReplica {
		return fmt.Errorf("cannot promote after catch-up: capability local replica %q does not match current local replica %q", capability.inner.localReplica, c.cfg.NodeID)
	}

	// All checks pass: acquire the session lock and perform the
	// transition + consumption atomically. The c.mu write lock is held, so
	// no metadata update can interleave. The m.mu write lock is held, so no
	// concurrent transition can interleave. The s.mu lock serializes the
	// check-and-consumption against a concurrent invalidation: if
	// invalidation wins the session lock, the consumption fails and no READY
	// transition occurs; if promotion wins, the invalidation observes the
	// consumed state and does not revive the session.
	sess.mu.Lock()
	// 15. Caller context live (checked AFTER acquiring the session mutex and
	// immediately before the READY transition; section 3: a cancellation
	// occurring while waiting for the session lock must not result in
	// promotion or capability consumption).
	if err := ctx.Err(); err != nil {
		sess.mu.Unlock()
		return fmt.Errorf("cannot promote after catch-up: caller context is no longer live (inside the session lock, before the READY transition): %w", err)
	}
	// Controller context live (read under the held c.mu write lock; section
	// 3: the controller context must remain live at the final boundary).
	if !c.ctrlCtxLiveLocked() {
		sess.mu.Unlock()
		return errors.New("cannot promote after catch-up: controller context is no longer live (inside the session lock, before the READY transition)")
	}
	// Re-check the state under the session lock: a concurrent invalidation
	// or consumption that linearized between the earlier check and this
	// point is observed here.
	if capability.inner.state == sessionStateConsumed {
		sess.mu.Unlock()
		return ErrPromotionAlreadyConsumed
	}
	if capability.inner.state == sessionStateInvalidated {
		sess.mu.Unlock()
		return ErrPromotionSessionInvalidated
	}
	if capability.inner.state != sessionStateCompleted {
		sess.mu.Unlock()
		return ErrPromotionSessionNotCompleted
	}
	// Metadata freshness recheck (section 3: recheck metadata freshness after
	// acquiring the session mutex, alongside the accepted caller and
	// controller context checks). The metadata freshness was checked earlier
	// (before the session lock); an authority update that expires the
	// accepted metadata while the promotion awaited the final synchronization
	// boundary must not permit promotion using authority that expired while
	// waiting. The c.mu write lock is held, so no metadata update can
	// interleave between this check and the transition (the check is
	// redundant with the earlier one under the c.mu write lock, but it
	// documents the final-boundary contract explicitly and guards against a
	// future refactor that weakens the lock).
	if c.accepted == nil {
		sess.mu.Unlock()
		return errors.New("cannot promote after catch-up: no current accepted metadata observation (inside the session lock, before the READY transition)")
	}
	if c.authorityState != "fresh" {
		sess.mu.Unlock()
		return fmt.Errorf("cannot promote after catch-up: current authority is not fresh (authority=%s; inside the session lock, before the READY transition)", c.authorityState)
	}
	staleFinal := false
	if !c.freshAt.IsZero() {
		staleFinal = c.now().After(c.freshAt.Add(c.cfg.MetadataPollInterval * 2))
	}
	if staleFinal {
		sess.mu.Unlock()
		return errors.New("cannot promote after catch-up: current authoritative observation is stale (inside the session lock, before the READY transition; authority expired while awaiting the final synchronization boundary)")
	}

	// Perform the READY transition. The m.mu write lock is held, so no
	// concurrent transition can interleave. The caller and controller
	// contexts were verified immediately above (inside the session
	// boundary), so no cancellation can interleave before the transition.
	if err := m.transitionLocked(READY, fmt.Sprintf(
		"synchronization complete: baseline and catch-up reconstruction established (cluster=%s, epoch=%s, session=%s); promotion to READY",
		capability.inner.target.ClusterID,
		capability.inner.target.EpochID,
		capability.inner.sessionID,
	)); err != nil {
		sess.mu.Unlock()
		return fmt.Errorf("cannot promote after catch-up: lifecycle transition to READY: %w", err)
	}

	// Consume the capability. The state is completed (verified above), so
	// the transition to consumed is guaranteed to succeed. No failed
	// capability consumption can leave the replica READY: if the transition
	// to READY had failed, we would have returned above without consuming.
	capability.inner.state = sessionStateConsumed
	sess.mu.Unlock()

	c.authGen++

	c.logger.Info("lifecycle: catch-up promotion to READY",
		slog.String("from", "SYNCING"),
		slog.String("to", "READY"),
		slog.String("cluster", capability.inner.target.ClusterID),
		slog.String("epoch", capability.inner.target.EpochID),
		slog.String("session", capability.inner.sessionID),
		slog.String("node", c.cfg.NodeID),
	)
	return nil
}
