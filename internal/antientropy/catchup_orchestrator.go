// Package antientropy: caller-driven initial catch-up and completion
// evidence (Milestone 5B, Stage 3C.3).
//
// A CatchUpOrchestrator composes two instances of the accepted Stage 3C.2
// ReconstructionCoordinator — a baseline coordinator (the accepted baseline
// reconstruction) and a distinct catch-up coordinator (the initial catch-up
// pass) — into a bounded, caller-driven, resumable reconstruction session
// for an already-authorized SYNCING replica. It is the initial-catch-up
// mechanism; it is NOT a background worker, NOT a
// synchronization-completion authority in the global sense, and NOT a READY
// promotion mechanism (that belongs to Stage 3D).
//
// Key properties:
//
//   - Phased: the orchestrator represents the reconstruction session as
//     explicit phases (baseline, catch-up, evidence, catch-up-completed).
//     Phase progression is driven by the caller: one Execute invocation
//     delegates to at most one coordinator Execute invocation (or
//     re-presents completion). Beginning the next phase on a subsequent
//     invocation is the accepted pattern; a single invocation never
//     silently allocates a second independent execution budget.
//   - Same implementation: both phases use the accepted Stage 3C.2
//     ReconstructionCoordinator. The baseline coordinator is constructed
//     and privately retained by the orchestrator from the accepted
//     coordinator configuration and the trusted engine, selector,
//     authorization source, and local identity. The catch-up coordinator is
//     a second, fresh instance constructed from the same trusted
//     dependencies and immutable configuration with an empty inventory
//     cursor and independent accounting. Neither coordinator pointer is
//     exposed through the orchestrator's public API. The orchestrator does
//     NOT duplicate the coordinator's selection, retry, traversal,
//     failover, or failure-classification logic.
//   - Pinned: the original authoritative cluster/epoch target is immutable
//     for the entire session. It is revalidated against the current local
//     authorization snapshot at phase boundaries and before completion
//     evidence is established. A temporary authorization failure suspends
//     the session (committed records are preserved); a confirmed different
//     target permanently invalidates the entire session, including
//     historical completion evidence, and the session never revives even
//     if the original target subsequently appears again.
//   - Distinct catch-up pass: once baseline reconstruction completes, the
//     orchestrator constructs a fresh catch-up coordinator (a distinct
//     instance with an empty cursor and independent accounting) from the
//     same trusted local replica, engine, selector, authorization source,
//     and original authoritative target as the baseline coordinator. The
//     catch-up source may differ from the baseline source; previously
//     installed records are preserved.
//   - Completion evidence: narrowly scoped, authorization-bound evidence
//     that the baseline reconstruction and the initial catch-up pass both
//     completed successfully under the original target and the local
//     reconstruction session. The evidence is derived from actual
//     successful executions, never from caller assertions; it is published
//     atomically under valid local authorization via
//     CommitUnderBootstrapAuthorization with a short, in-memory callback;
//     a cancelled or expired execution must not publish new evidence; and
//     it is distinguishable from currently valid authorization (it is
//     historical, not a reusable authorization token).
//   - Bounded: each Execute invocation establishes one orchestrator-owned
//     execution budget (the minimum of the caller's context and the
//     coordinator's TotalExecutionBudget) and delegates to one bounded
//     coordinator execution within it. No automatic workers, sleeps, or
//     retry loops outside the accepted execution bounds.
//   - Resumable: the session's phase, coordinator progress, suspension and
//     terminal state survive across Execute invocations (in-memory). A
//     process restart restarts the session from the beginning (already
//     installed records are protected by the idempotent installation
//     contract).
//   - No promotion: throughout baseline reconstruction and catch-up the
//     replica remains SYNCING. The orchestrator does NOT invoke SetReady or
//     any other state transition, does NOT modify binding provenance or
//     durable binding contents, does NOT enable ordinary replication,
//     application writes, or bootstrap-source serving, does NOT modify
//     authoritative metadata, and does NOT trigger genesis, reset, or
//     automatic recovery. It does NOT use the legacy InitialSyncTracker as
//     proof of lifecycle-authorized reconstruction completion.
//
//   - Controller binding (Stage 3D, section 1): when promotion is enabled
//     (SessionHandle is non-nil), the orchestrator establishes the concrete
//     controller binding on the engine during trusted construction
//     (SetBootstrapBinding, after the construction-time binding validation
//     succeeds; a binding-establishment error is returned and the
//     orchestrator is not created). Once established, the engine's bootstrap
//     dependency setters (SetBootstrapGuard, SetBootstrapAuthorizationSource,
//     SetBootstrapAdmissionCheck) reject incompatible values: a guard or
//     source that is not the bound controller is explicitly rejected (the
//     original dependency remains in use), and a different admission check
//     cannot replace the production-wired one. The coherent dependency
//     capture (captureSweepDependencies) validates the captured authorization
//     source and guard against the bound controller (whenever a binding
//     exists) under the engine's mutex before use, in both the bootstrap
//     sweep and the guarded evidence publication. A dependency mismatch fails
//     closed before inventory, fetch, installation, or evidence publication.
//     The same validated bundle is used throughout the applicable execution:
//     the guard used for CommitUnderBootstrapAuthorization is the captured
//     bundle's guard.
//
// A completed catch-up pass establishes successful traversal and
// reconciliation of the observed source inventory. It does NOT prove global
// convergence, complete historical coverage, or the absence of concurrent
// writes elsewhere; periodic reconciliation remains necessary after
// eventual READY promotion (Stage 3D and beyond).

package antientropy

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"gossipgrid/internal/lifecycle"
)

// MaxSessionIDLen is the maximum length (in bytes) of a catch-up session
// identifier. The session ID is a diagnostic identifier, not an
// authorization credential; a bounded length prevents unbounded memory
// allocation from a malformed input.
const MaxSessionIDLen = 64

// CatchUpPhase is the explicit phase of a caller-driven reconstruction
// session (Milestone 5B, Stage 3C.3). The phase progression is
// PhaseBaseline -> PhaseCatchUp -> PhaseEvidence -> PhaseCatchUpCompleted,
// with the temporarily suspended and terminally failed states expressed as
// session conditions (suspended/invalidated/terminal) that gate Execute
// rather than separate phases.
type CatchUpPhase int

// Catch-up session phases.
const (
	// PhaseBaseline: the baseline reconstruction phase (delegation to the
	// accepted Stage 3C.2 ReconstructionCoordinator).
	PhaseBaseline CatchUpPhase = iota

	// PhaseCatchUp: the initial catch-up phase (delegation to a distinct,
	// fresh Stage 3C.2 ReconstructionCoordinator constructed with an empty
	// inventory cursor and independent accounting).
	PhaseCatchUp

	// PhaseEvidence: the catch-up pass has completed successfully and the
	// authorization-bound completion evidence is about to be published (a
	// separate bounded action). The next Execute invocation publishes the
	// evidence under valid local authorization and advances the session to
	// PhaseCatchUpCompleted. The evidence publication is a distinct bounded
	// action (not part of the catch-up transfer) so that a single invocation
	// never silently allocates a second independent execution budget.
	PhaseEvidence

	// PhaseCatchUpCompleted: the catch-up pass has completed successfully
	// and the authorization-bound completion evidence is established for
	// the original target and local reconstruction session. A subsequent
	// Execute revalidates authority and re-presents completion (no
	// additional transfer).
	PhaseCatchUpCompleted
)

// String returns a human-readable name for the phase.
func (p CatchUpPhase) String() string {
	switch p {
	case PhaseBaseline:
		return "baseline"
	case PhaseCatchUp:
		return "catch-up"
	case PhaseEvidence:
		return "evidence"
	case PhaseCatchUpCompleted:
		return "catch-up-completed"
	default:
		return fmt.Sprintf("unknown(%d)", int(p))
	}
}

// CatchUpSessionOutcome is the typed terminal outcome of a single Execute
// invocation of a CatchUpOrchestrator. It distinguishes the different
// conditions so that the caller (the production lifecycle orchestration in
// Stage 3D) can make decisions without parsing error-message strings.
type CatchUpSessionOutcome int

// Catch-up session outcomes.
const (
	// SessionOutcomeCatchUpComplete: the initial catch-up pass is complete
	// and the authorization-bound completion evidence is established (or
	// already established) for the original target. This is NOT global
	// convergence or READY promotion; it is the end of the accepted
	// baseline-plus-catch-up session under the original target. A
	// subsequent Execute revalidates authority without initiating
	// additional transfers.
	SessionOutcomeCatchUpComplete CatchUpSessionOutcome = iota

	// SessionOutcomeBaselineInFlight: the baseline reconstruction phase
	// is in progress (the delegated coordinator yielded with a resumable
	// outcome). The caller may re-invoke to continue the baseline.
	SessionOutcomeBaselineInFlight

	// SessionOutcomeCatchUpInFlight: the catch-up phase is in progress (the
	// delegated coordinator yielded with a resumable outcome, or the
	// catch-up coordinator was constructed). The caller may re-invoke to
	// continue the catch-up.
	SessionOutcomeCatchUpInFlight

	// SessionOutcomeAuthorizationUnavailable: the requester's bootstrap
	// authorization was unavailable at a phase boundary. The session is
	// temporarily suspended (committed records are preserved); the caller
	// may re-invoke once authorization is restored.
	SessionOutcomeAuthorizationUnavailable

	// SessionOutcomeTargetInvalidated: the requester's current
	// authorization target differs from the original pinned target. The
	// entire session is permanently invalidated (including historical
	// completion evidence); the session never revives.
	SessionOutcomeTargetInvalidated

	// SessionOutcomeIntegrityFailure: a nonretryable integrity/protocol
	// failure (an immutable-content conflict, a malformed protocol
	// response, or a wrong epoch envelope) terminated a delegated phase.
	// The session is stopped (no retry, no failover).
	SessionOutcomeIntegrityFailure

	// SessionOutcomeLocalFailure: a local execution failure (a local
	// storage failure, a peer-blocked local outbound authorization, or an
	// invalid internal input) terminated a delegated phase. The session is
	// stopped (no remote failover as a remedy).
	SessionOutcomeLocalFailure

	// SessionOutcomeCancelled: the caller's context was cancelled during
	// the session. The session's progress is preserved; the caller may
	// re-invoke with a fresh context.
	SessionOutcomeCancelled

	// SessionOutcomeDeadlineExhausted: the orchestrator-owned execution
	// budget expired while work remains (the caller's context is still
	// live). The session's progress is preserved; the caller may
	// re-invoke with a fresh context. This is distinct from
	// SessionOutcomeCancelled (caller cancellation) and from a delegated
	// coordinator's budget exhaustion.
	SessionOutcomeDeadlineExhausted

	// SessionOutcomeConcurrentExecution: a concurrent Execute invocation
	// is already in progress for this session. The call is rejected
	// without performing any work (explicit busy-rejection contract).
	SessionOutcomeConcurrentExecution

	// SessionOutcomeInvalidInput: the session input is invalid (a nil or
	// incomplete coordinator, a missing or invalid target, or a failed
	// catch-up coordinator construction). No work is performed.
	SessionOutcomeInvalidInput
)

// String returns a human-readable name for the outcome.
func (o CatchUpSessionOutcome) String() string {
	switch o {
	case SessionOutcomeCatchUpComplete:
		return "catch-up-complete"
	case SessionOutcomeBaselineInFlight:
		return "baseline-in-flight"
	case SessionOutcomeCatchUpInFlight:
		return "catch-up-in-flight"
	case SessionOutcomeAuthorizationUnavailable:
		return "authorization-unavailable"
	case SessionOutcomeTargetInvalidated:
		return "target-invalidated"
	case SessionOutcomeIntegrityFailure:
		return "integrity-failure"
	case SessionOutcomeLocalFailure:
		return "local-failure"
	case SessionOutcomeCancelled:
		return "cancelled"
	case SessionOutcomeDeadlineExhausted:
		return "deadline-exhausted"
	case SessionOutcomeConcurrentExecution:
		return "concurrent-execution"
	case SessionOutcomeInvalidInput:
		return "invalid-input"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// CatchUpCompletionEvidence is the narrowly scoped, authorization-bound
// completion evidence for an initial reconstruction session (Milestone 5B,
// Stage 3C.3). It is derived from actual successful baseline and catch-up
// executions and bound to the original cluster/epoch and local
// reconstruction session.
//
// The evidence is HISTORICAL: it records that the session completed
// successfully at a point in time under a valid local authorization. It is
// NOT a reusable authorization token: it authorizes no fetch, no install,
// no promotion, and no serving. Stage 3D consumes it as input to its own
// promotion decision (which revalidates current authority independently).
// It does NOT prove global convergence, complete historical coverage, or
// the absence of concurrent writes elsewhere; periodic reconciliation
// remains necessary after eventual READY promotion.
type CatchUpCompletionEvidence struct {
	// ClusterID is the original pinned target's cluster ID (the cluster the
	// session completed under).
	ClusterID string

	// EpochID is the original pinned target's epoch ID (the epoch the
	// session completed under).
	EpochID string

	// SessionID is the local reconstruction session identifier (a stable,
	// bounded, non-sensitive identifier that distinguishes this session
	// from others on the same replica). It is NOT an authorization token.
	SessionID string

	// BaselineSourcePodID is the canonical source pod identity of the
	// completed baseline reconstruction (the source the baseline pass
	// completed from; a replacement source differs from the first
	// selected source).
	BaselineSourcePodID string

	// CatchUpSourcePodID is the canonical source pod identity of the
	// completed catch-up pass (the source the catch-up pass completed
	// from). It may differ from BaselineSourcePodID.
	CatchUpSourcePodID string
}

// CatchUpSessionProgress is a concurrency-safe, in-memory, point-in-time
// view of the session's phase and progress. It is returned by Snapshot()
// and carries only bounded, non-sensitive diagnostic data (counts, cursor
// strings, source identities, and phase state). It never carries
// credentials, private keys, or message contents.
//
// The progress distinguishes the baseline and catch-up phases: the baseline
// progress is the baseline coordinator's snapshot (its own aggregate
// accounting); the catch-up progress is the catch-up coordinator's snapshot
// (a distinct, fresh instance with independent accounting). The catch-up
// progress is NOT augmented with the baseline's historical counters: the
// catch-up pass begins with an empty cursor and its own accounting, and the
// completion evidence records the baseline and catch-up separately.
//
// The Evidence field carries a defensive copy of the session's completion
// evidence (nil until the evidence is published). A caller modifying a
// returned evidence value does not alter the orchestrator's internal
// evidence.
type CatchUpSessionProgress struct {
	// Phase is the current session phase.
	Phase CatchUpPhase

	// ClusterID and EpochID are the original pinned session target.
	ClusterID string
	EpochID   string

	// SessionID is the local reconstruction session identifier.
	SessionID string

	// Suspended is true when the session is temporarily suspended (a
	// temporary authorization failure was observed at a phase boundary;
	// the session preserves all committed records and can resume).
	Suspended bool

	// TerminallyFailed is true when the session is stopped due to a
	// nonretryable failure (an integrity failure or a local failure; the
	// session cannot resume).
	TerminallyFailed bool

	// Invalidated is true when the session is permanently invalidated (a
	// confirmed different cluster or epoch was observed; the session
	// cannot resume even if the original target appears again).
	Invalidated bool

	// Baseline is the baseline coordinator's progress snapshot (its
	// aggregate accounting and active sweep). Zero when no baseline
	// progress exists.
	Baseline ReconstructionCoordinatorProgress

	// CatchUp is the catch-up coordinator's progress snapshot (a distinct,
	// fresh instance with independent accounting; its cursor, page
	// counters, and record accounting for the catch-up source). Zero when
	// no catch-up coordinator has been constructed.
	CatchUp ReconstructionCoordinatorProgress

	// Delegated is true when the most recent accepted Execute invocation
	// actually delegated to a coordinator Execute invocation (the baseline
	// or catch-up coordinator). It is false when the invocation performed no
	// delegation (evidence publication, catch-up coordinator construction,
	// or completed-session revalidation). It distinguishes an invocation that
	// actually delegated (DelegatedOutcome is the coordinator's exact outcome)
	// from one that did not (DelegatedOutcome is zero). The zero-valued
	// CoordinatorOutcomePassComplete is NOT, by itself, proof that delegation
	// occurred.
	Delegated bool

	// DelegatedOutcome is the typed outcome of the most recent delegated
	// coordinator execution (0 when the most recent invocation performed no
	// delegation, e.g. the catch-up coordinator construction invocation).
	// It preserves the coordinator's exact outcome (ActionBudgetExhausted,
	// DeadlineExhausted, WaitingForRetry, WaitingForSource, PassComplete,
	// etc.) so the caller can distinguish retry eligibility, source
	// waiting, and execution-budget exhaustion without parsing error
	// strings. The zero-valued CoordinatorOutcomePassComplete is NOT, by
	// itself, proof that delegation occurred; the Delegated flag is.
	DelegatedOutcome ReconstructionCoordinatorOutcome

	// Evidence is the completion evidence (a defensive copy; nil until the
	// catch-up pass completes and the evidence is published under valid
	// authorization). A caller modifying this value does not alter the
	// orchestrator's internal evidence.
	Evidence *CatchUpCompletionEvidence
}

// CatchUpOrchestratorConfig holds the validated configuration for a
// CatchUpOrchestrator.
//
// The configuration accepts the trusted dependencies and the accepted
// coordinator configuration (ReconstructionCoordinatorConfig) rather than a
// baseline coordinator pointer: the orchestrator constructs both coordinators
// itself from these trusted dependencies, so independent execution through an
// externally accessible coordinator pointer is impossible.
type CatchUpOrchestratorConfig struct {
	// Coordinator is the accepted Stage 3C.2 coordinator configuration
	// (the same configuration both the baseline and catch-up coordinators
	// are constructed from; it is immutable for the entire session). It
	// must be valid.
	Coordinator ReconstructionCoordinatorConfig

	// Engine is the existing authorized bootstrap engine. It must be
	// non-nil.
	Engine *Engine

	// Selector is the existing authenticated bootstrap-source selector. It
	// must be non-nil.
	Selector *lifecycle.BootstrapSourceSelector

	// AuthSource is the trusted bootstrap authorization source. It must be
	// non-nil.
	AuthSource ReconstructionCoordinatorAuthSource

	// LocalNodeID is the local replica's canonical identity (trusted local
	// identity for self-exclusion in sweep construction). It must be
	// nonempty.
	LocalNodeID string

	// SessionID is the local reconstruction session identifier (a stable,
	// bounded, non-sensitive string; NOT an authorization token). It must
	// be nonempty and must not exceed MaxSessionIDLen bytes.
	SessionID string

	// SessionHandle is the optional restricted reconstruction-session handle
	// through which the orchestrator establishes completion and applies
	// invalidation for the session-bound promotion capability (Stage 3D).
	// It is nil when promotion is not wired (e.g. lifecycle is disabled or
	// the production composition has not yet set it). When non-nil, the
	// orchestrator's publishEvidence calls
	// SessionHandle.Complete inside the CommitUnderBootstrapAuthorization
	// callback, after the evidence and phase have been committed, and
	// retains the returned capability privately. The capability is exposed
	// through the CatchUpOrchestrator.PromotionCapability method.
	//
	// The handle is set by the trusted in-process composition (the
	// production wiring or the test harness) during the orchestrator's
	// construction, before the first Execute invocation. An ordinary caller
	// holding only a *lifecycle.Controller reference has no path to set this
	// field: the orchestrator is constructed by the trusted composition, and
	// the handle is a concrete struct with private fields (not a
	// caller-implemented interface), returned only by the
	// reconstructionSession's Handle method, which is reachable only through
	// the ReconstructionSessionRegistrar (itself returned only by
	// NewControllerWithPromotionSession).
	SessionHandle *lifecycle.PromotionSessionHandle

	// ControllerIdentity is the concrete, process-local token that binds the
	// session (SessionHandle) to the actual controller used by this
	// orchestrator's reconstruction dependencies (Stage 3D, section 1). It
	// is required when SessionHandle is non-nil (promotion is enabled): the
	// orchestrator's construction verifies, by pointer identity, that the
	// registered session belongs to the ACTUAL controller the bootstrap
	// selector is wired to, that the engine's bootstrap authorization
	// source is the controller, that the engine's bootstrap guard is the
	// controller, and that the engine's bootstrap authorization source
	// equals this config's AuthSource. A nil identity with a non-nil handle
	// is rejected: a nil identity must not disable controller binding
	// validation. It is nil (with a nil handle) when promotion is not wired
	// (the non-promotion orchestration path is preserved).
	ControllerIdentity *lifecycle.ControllerIdentity
}

// Validate checks the orchestrator configuration.
func (c CatchUpOrchestratorConfig) Validate() error {
	if err := c.Coordinator.Validate(); err != nil {
		return fmt.Errorf("orchestrator: coordinator configuration: %w", err)
	}
	if c.Engine == nil {
		return errors.New("orchestrator: engine must be non-nil")
	}
	if c.Selector == nil {
		return errors.New("orchestrator: selector must be non-nil")
	}
	if c.AuthSource == nil {
		return errors.New("orchestrator: authorization source must be non-nil")
	}
	if c.LocalNodeID == "" {
		return errors.New("orchestrator: local node ID must be nonempty (trusted local identity for self-exclusion)")
	}
	if c.SessionID == "" {
		return errors.New("orchestrator: session ID must be nonempty")
	}
	if len(c.SessionID) > MaxSessionIDLen {
		return fmt.Errorf("orchestrator: session ID must not exceed %d bytes (got %d)", MaxSessionIDLen, len(c.SessionID))
	}
	return nil
}

// CatchUpOrchestrator is a bounded, caller-driven, resumable initial
// catch-up orchestrator for an already-authorized SYNCING replica
// (Milestone 5B, Stage 3C.3). It composes two instances of the accepted
// Stage 3C.2 ReconstructionCoordinator (the baseline coordinator and a
// distinct, fresh catch-up coordinator) into a bounded reconstruction
// session pinned to a fixed authoritative target.
//
// The orchestrator is NOT a background worker: the caller invokes Execute
// explicitly, each time for one bounded phase of the session. It is NOT a
// synchronization-completion authority in the global sense (the evidence is
// narrowly scoped and historical), and NOT a READY promotion mechanism
// (Stage 3D).
//
// The orchestrator's responsibilities are phase progression, immutable
// session targeting, bounded delegation (with an orchestrator-owned
// execution budget), separate phase progress, distinct delegated-outcome
// preservation, and secure completion-evidence publication. It does NOT
// duplicate the coordinator's selection, retry, traversal, failover, or
// failure-classification logic: both phases delegate to the accepted
// coordinator implementation.
//
// Private coordinator ownership: the orchestrator constructs both
// coordinators itself — the baseline coordinator at construction and the
// catch-up coordinator after successful baseline completion — from the same
// trusted engine, selector, authorization source, and local identity and
// the same immutable coordinator configuration. Neither coordinator pointer
// is exposed through the orchestrator's public API, so independent
// execution through an externally accessible coordinator pointer is
// impossible. Both coordinators share the same trusted local replica
// identity, engine, selector, authorization source, and original pinned
// target.
//
// Concurrency contract: a single orchestrator does not permit overlapping
// Execute invocations. A concurrent Execute call while one is in progress
// is rejected with SessionOutcomeConcurrentExecution (explicit
// busy-rejection). The progress snapshot is safe to inspect concurrently
// (Snapshot reads under a mutex). The progress mutex is NOT held across
// network requests, delegated coordinator execution, selector calls,
// controller authorization operations, or SQLite operations.
type CatchUpOrchestrator struct {
	cfg    CatchUpOrchestratorConfig
	target lifecycle.RequestContext
	clock  coordinatorClock
	// clockSet is true once the clock has been configured (via SetClock) and
	// the first accepted Execute invocation has occurred; it closes the
	// clock configuration window so a later clock replacement is rejected
	// even while the phase remains PhaseBaseline.
	clockSet bool

	mu                sync.Mutex
	phase             CatchUpPhase
	suspended         bool
	suspensionError   error
	terminal          bool
	termOutcome       CatchUpSessionOutcome
	termError         error
	invalidated       bool
	invalidationError error
	baselineCoord     *ReconstructionCoordinator
	catchUpCoord      *ReconstructionCoordinator
	evidence          *CatchUpCompletionEvidence
	executing         bool
	delegatedOutcome  ReconstructionCoordinatorOutcome
	delegated         bool

	// promotionCapability is the session-bound promotion capability minted
	// at the guarded evidence-publication boundary (Stage 3D). It is nil
	// until the evidence is published (and the issuer is non-nil). It is
	// exposed through the PromotionCapability method. The capability is
	// minted inside the CommitUnderBootstrapAuthorization callback, after
	// the evidence and phase have been committed under valid local
	// authorization. It is retained privately by the orchestrator; no
	// caller can mint a capability without going through the orchestrator's
	// actual baseline and catch-up execution.
	promotionCapability *lifecycle.PromotionCapability

	// completionRejected is latched when the session-bound promotion
	// completion is PERMANENTLY rejected (Stage 3D, section 2: a
	// permanently retired or invalidated session, or a consumed capability).
	// When latched, subsequent Execute invocations do not repeatedly attempt
	// evidence publication for the permanently retired session: the
	// latched rejection (with its original typed error) is returned
	// directly. A TEMPORARY rejection (context cancellation, deadline
	// expiration, temporary authorization loss) does NOT latch this flag:
	// the session remains resumable and a later valid invocation can
	// complete the original session. The flag is set under o.mu in
	// publishEvidence when Complete returns a permanent typed error
	// (ErrPromotionSessionInvalidated or ErrPromotionAlreadyConsumed).
	completionRejected bool
}

// NewCatchUpOrchestrator creates a new catch-up orchestrator from the trusted
// dependencies and the accepted coordinator configuration. The orchestrator
// constructs the baseline coordinator itself and privately retains it (neither
// coordinator pointer is exposed through the public API); the catch-up
// coordinator is constructed from the same trusted dependencies and immutable
// configuration after successful baseline completion.
//
// The orchestrator validates the original authoritative target against the
// actual current bootstrap authorization snapshot at construction (the
// coordinator's constructor requirement): the target must match the current
// authorization snapshot's cluster/epoch, and the authorization must be
// available (the requester must be a bound, epoch-bound SYNCING replica). A
// mismatch or an unavailable authorization at construction is rejected (the
// orchestrator is not created). The original pinned target is immutable for
// the entire session.
//
// The session is created in the PhaseBaseline phase (the baseline
// reconstruction has not necessarily completed; the caller drives
// progression through Execute). The orchestrator does NOT create a database
// binding, does NOT transition the lifecycle state, does NOT modify
// authoritative metadata, and does NOT trigger genesis or
// RECOVERY_REQUIRED.
func NewCatchUpOrchestrator(cfg CatchUpOrchestratorConfig) (*CatchUpOrchestrator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	// Construct the baseline coordinator from the trusted dependencies and
	// immutable configuration. The constructor validates the original
	// authoritative target against the current bootstrap authorization and
	// pins it; the pinned target becomes the session's immutable target.
	baseline, err := NewReconstructionCoordinator(
		cfg.Coordinator,
		cfg.Engine,
		cfg.Selector,
		cfg.AuthSource,
		cfg.LocalNodeID,
	)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: baseline coordinator: %w", err)
	}
	baselineSnap := baseline.Snapshot()
	if baselineSnap.ClusterID == "" || baselineSnap.EpochID == "" {
		return nil, errors.New("orchestrator: baseline coordinator target is incomplete (fail-closed)")
	}

	orch := &CatchUpOrchestrator{
		cfg:           cfg,
		target:        lifecycle.RequestContext{ClusterID: baselineSnap.ClusterID, EpochID: baselineSnap.EpochID},
		baselineCoord: baseline,
		phase:         PhaseBaseline,
	}

	// Establish the concrete controller binding and claim one-time ownership
	// (Stage 3D, section 1). When promotion is enabled (SessionHandle is
	// non-nil), the concrete ControllerIdentity is REQUIRED: the orchestrator
	// verifies, by pointer identity, that the registered session belongs to
	// the actual controller used by this orchestrator's reconstruction
	// dependencies (the bootstrap authorization source, the bootstrap commit
	// guard, and the bootstrap-source selector). A nil identity with a
	// non-nil handle is rejected — a nil identity must not disable controller
	// identity validation. When promotion is not wired (handle is nil), the
	// identity is not required and non-promotion orchestration is preserved.
	//
	// The validation uses concrete pointer-identity checks against the
	// ACTUAL controller instance (not diagnostic identifiers): the session's
	// controller, the selector's controller, the engine's bootstrap
	// authorization source, the engine's bootstrap guard, and the
	// orchestrator's configured AuthSource must all refer to the same
	// *lifecycle.Controller instance. Two distinct controller instances with
	// identical diagnostic identifiers (NodeID, cluster/epoch) are never
	// considered equal: a session registered on controller A is rejected when
	// the reconstruction dependencies are wired to controller B.
	//
	// The engine's dependency setters are mutable, so this validation is
	// performed at construction (before claiming session ownership). In
	// execution, the coherent dependency bundle (captureSweepDependencies)
	// captures the engine's dependencies once under the engine's mutex and is
	// used throughout the entire execution invocation, so a concurrent setter
	// cannot substitute a different guard mid-execution: the guard used for
	// guarded evidence publication is the same captured bundle's guard.
	if cfg.SessionHandle != nil {
		if err := validateReconstructionBinding(
			cfg.ControllerIdentity,
			cfg.Selector,
			cfg.Engine,
			cfg.AuthSource,
		); err != nil {
			return nil, fmt.Errorf("orchestrator: actual reconstruction dependency binding: %w", err)
		}
		// Establish the concrete controller binding on the engine (Stage 3D,
		// section 1). The construction-time binding validation above has
		// confirmed that the engine's actual bootstrap authorization source,
		// bootstrap guard, and the selector's controller all match the
		// expected controller. Setting the binding now:
		//   - Atomically validates the engine's actual dependency bundle
		//     (the authorization source, guard, and bootstrap admission
		//     dependency) against the expected controller under the engine's
		//     mutex, and returns an explicit error when the binding cannot
		//     be established;
		//   - Rejects subsequent incompatible dependency substitutions
		//     (the engine's bootstrap setters explicitly reject a guard or
		//     source that is not the bound controller, and prevent admission-
		//     check replacement);
		//   - Enables the coherent dependency capture
		//     (captureSweepDependencies) to validate the captured
		//     values against the bound controller before use, in both the
		//     bootstrap sweep and the guarded evidence publication.
		// The binding is set AFTER construction-time validation and BEFORE
		// the session ownership claim: a rejected construction (a binding
		// validation or establishment error) does not establish the binding
		// and does not claim the session.
		if err := cfg.Engine.SetBootstrapBinding(cfg.ControllerIdentity.Controller()); err != nil {
			return nil, fmt.Errorf("orchestrator: engine bootstrap binding: %w", err)
		}
		if err := cfg.SessionHandle.ClaimOwnership(
			orch,
			cfg.ControllerIdentity,
			cfg.LocalNodeID,
			cfg.SessionID,
			orch.target,
		); err != nil {
			return nil, fmt.Errorf("orchestrator: controller binding and session claim: %w", err)
		}
	}

	return orch, nil
}

// validateReconstructionBinding verifies, by concrete pointer identity, that
// the orchestrator's actual reconstruction dependencies are all wired to the
// same controller instance that the registered session belongs to
// (Stage 3D, section 1). It is called at orchestrator construction, BEFORE
// the session ownership claim, when promotion is enabled.
//
// The checks (all pointer-identity; diagnostic identifiers are never
// accepted as substitutes for controller identity):
//
//  1. The concrete ControllerIdentity is non-nil and its controller is
//     non-nil (a nil identity cannot stand in for the actual controller
//     binding; it is rejected).
//
//  2. The selector's privately retained controller (the controller that
//     supplies the authorization target for source selection) is the same
//     instance as the identity's controller.
//
//  3. The engine's current bootstrap authorization source is the same
//     instance as the orchestrator's configured AuthSource (the source the
//     coordinator uses to revalidate the original target).
//
//  4. The engine's current bootstrap authorization source is the same
//     instance as the identity's controller (the production wiring: the
//     controller IS the engine's bootstrap authorization source).
//
//  5. The engine's current bootstrap commit guard is the same instance as
//     the identity's controller (the production wiring: the controller IS
//     the engine's bootstrap guard).
//
// The engine's dependency setters are mutable, so these values are read at
// construction. In execution, the coherent dependency bundle
// (captureSweepDependencies) captures the engine's dependencies once under
// the engine's mutex and is used throughout the entire execution invocation;
// the guard used for guarded evidence publication is that captured bundle's
// guard, so a concurrent setter cannot substitute a different, unchecked
// guard mid-execution.
//
// A rejected construction does not claim the session: ClaimOwnership is
// invoked only after this validation succeeds, so a mismatch leaves the
// session unclaimed and the previous session (if any) unretired.
func validateReconstructionBinding(
	id *lifecycle.ControllerIdentity,
	sel *lifecycle.BootstrapSourceSelector,
	engine *Engine,
	authSource ReconstructionCoordinatorAuthSource,
) error {
	if id == nil || id.Controller() == nil {
		return fmt.Errorf("the concrete controller identity is missing (a nil identity must not disable controller binding validation)")
	}
	ctrl := id.Controller()
	// 2. The selector's controller must match (concrete pointer identity).
	if selCtrl := sel.Controller(); selCtrl != ctrl {
		return fmt.Errorf("the bootstrap-source selector is wired to controller %p but the session is registered on controller %p (actual reconstruction dependency mismatch)", selCtrl, ctrl)
	}
	// 3. The engine's bootstrap authorization source must match the
	// orchestrator's configured AuthSource.
	if engSrc := engine.BootstrapAuthorizationSource(); engSrc != authSource {
		return fmt.Errorf("the engine's bootstrap authorization source (%p) does not match the orchestrator's configured authorization source (%p) (actual reconstruction dependency mismatch)", engSrc, authSource)
	}
	// 4. The engine's bootstrap authorization source must be the controller
	// (the production wiring: the controller implements
	// BootstrapAuthorizationSnapshot).
	if engSrc := engine.BootstrapAuthorizationSource(); engSrc != ctrl {
		return fmt.Errorf("the engine's bootstrap authorization source (%p) is not the session's controller (%p) (actual reconstruction dependency mismatch)", engSrc, ctrl)
	}
	// 5. The engine's bootstrap guard must be the controller (the production
	// wiring: the controller implements CommitUnderBootstrapAuthorization).
	if engGuard := engine.BootstrapGuard(); engGuard != ctrl {
		return fmt.Errorf("the engine's bootstrap guard (%p) is not the session's controller (%p) (actual reconstruction dependency mismatch)", engGuard, ctrl)
	}
	return nil
}

// SetClock sets the injectable clock for the backoff and pacing delays of
// both coordinators. It must be configured before the first accepted Execute
// invocation; the baseline coordinator inherits it immediately and the
// catch-up coordinator inherits it at construction time. Clock replacement
// after the first accepted Execute invocation is not permitted (a test that
// mutates the clock during execution would produce unsynchronized backoff
// behavior): even while the phase remains PhaseBaseline (a suspended or
// in-flight baseline session has not yet advanced), a later clock
// replacement is silently rejected. This method is for test use only; the
// production orchestrator uses time.Now.
func (o *CatchUpOrchestrator) SetClock(clock coordinatorClock) {
	if clock == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	// The clock may only be configured before the first accepted Execute
	// invocation. clockSet records whether an accepted Execute has run,
	// independent of the current phase (the phase remains PhaseBaseline for
	// a suspended or in-flight baseline session, which must not reopen the
	// clock configuration window).
	if o.clockSet || o.executing {
		return
	}
	o.clock = clock
	o.clockSet = true
	if o.baselineCoord != nil {
		o.baselineCoord.SetClock(clock)
	}
}

// Execute performs one bounded, caller-driven execution invocation of the
// reconstruction session. It establishes one orchestrator-owned execution
// budget (the minimum of the caller's context and the coordinator's
// TotalExecutionBudget) and delegates to at most one coordinator Execute
// invocation within it:
//
//   - PhaseBaseline: delegates one bounded Execute invocation to the
//     baseline ReconstructionCoordinator. A PassComplete outcome (from
//     actual successful baseline execution) advances the session to
//     PhaseCatchUp; any other outcome is mapped to the corresponding
//     session outcome and the session remains in PhaseBaseline (resumable)
//     or enters a suspended/terminal/invalidated condition.
//
//   - PhaseCatchUp: constructs a fresh catch-up coordinator (from the
//     baseline coordinator's configuration and dependencies, with an empty
//     inventory cursor and independent accounting) if one does not yet
//     exist, then delegates one bounded Execute invocation to the catch-up
//     coordinator. A PassComplete outcome (from actual successful catch-up
//     execution) advances the session to PhaseEvidence; any other outcome
//     is mapped to the corresponding session outcome and the session
//     remains in PhaseCatchUp (resumable) or enters a
//     suspended/terminal/invalidated condition.
//
//   - PhaseEvidence: publishes the authorization-bound completion evidence
//     (under valid local authorization) and advances the session to
//     PhaseCatchUpCompleted.
//
//   - PhaseCatchUpCompleted: revalidates the original authoritative target
//     and re-presents the completion evidence (no additional transfer).
//
// A permanently rejected completion (a retired/invalidated session or a
// consumed capability, latched in publishEvidence) gates the session at the
// top of Execute: subsequent invocations return the latched rejection
// (SessionOutcomeTargetInvalidated with the original typed error) without
// re-entering the publication callback (no repeated evidence publication
// for a permanently retired session).
//
// The method is resumable: a delegated phase that yields a resumable
// outcome (budget exhaustion, waiting) preserves the session's progress for
// the next invocation. A concurrent Execute invocation (while one is in
// progress) is rejected with SessionOutcomeConcurrentExecution.
//
// The method does NOT:
//   - create a database binding;
//   - relabel binding provenance;
//   - transition lifecycle state (no SetReady, no PromoteToReady, no
//     SetSyncingForTest);
//   - enable ordinary replication, public writes, or bootstrap-source
//     serving;
//   - modify authoritative metadata;
//   - trigger genesis;
//   - trigger RECOVERY_REQUIRED;
//   - delete or reset the database;
//   - treat unavailable sources as proof of data loss;
//   - use the legacy InitialSyncTracker as completion evidence.
//
// Throughout baseline reconstruction and catch-up the replica remains
// SYNCING.
func (o *CatchUpOrchestrator) Execute(ctx context.Context) CatchUpSessionResult {
	// Check the caller context first: a cancelled caller dominates all other
	// outcomes.
	if err := ctx.Err(); err != nil {
		return o.result(SessionOutcomeCancelled, err)
	}

	// Check for terminal, invalidated, completion-rejected, and
	// concurrent-execution state (the latched conditions gate the session;
	// no work is performed).
	o.mu.Lock()
	if o.invalidated {
		invErr := o.invalidationError
		if invErr == nil {
			invErr = errors.New("orchestrator: permanently invalidated (a different cluster or epoch was confirmed; the session cannot resume, including historical completion evidence)")
		}
		o.mu.Unlock()
		return o.result(SessionOutcomeTargetInvalidated, invErr)
	}
	if o.terminal {
		termOutcome := o.termOutcome
		termErr := o.termError
		if termOutcome == 0 {
			termOutcome = SessionOutcomeIntegrityFailure
			termErr = errors.New("orchestrator: terminally failed (a nonretryable failure was latched; the session cannot resume)")
		}
		o.mu.Unlock()
		return o.result(termOutcome, termErr)
	}
	// A permanently rejected completion (a retired/invalidated session or a
	// consumed capability, latched in publishEvidence) gates the session:
	// do not repeatedly attempt evidence publication for a permanently
	// retired session. The latched rejection (with its original typed error)
	// is returned directly (a permanent completion rejection is not a
	// temporary suspension: no retry will succeed because the session is
	// permanently retired or the capability is latched consumed).
	if o.completionRejected {
		invErr := o.invalidationError
		if invErr == nil {
			invErr = errors.New("orchestrator: completion permanently rejected (the session is permanently retired or the capability is consumed; no further evidence publication is attempted)")
		}
		o.mu.Unlock()
		return o.result(SessionOutcomeTargetInvalidated, invErr)
	}
	if o.executing {
		o.mu.Unlock()
		return o.result(SessionOutcomeConcurrentExecution, errors.New("orchestrator: a concurrent Execute invocation is already in progress"))
	}
	o.executing = true
	// Mark the clock as set (the first accepted Execute invocation has
	// occurred); the clock configuration window is closed and a later clock
	// replacement is rejected even while the phase remains PhaseBaseline.
	o.clockSet = true
	// Reset the delegation state at the beginning of each accepted Execute
	// invocation: the Delegated flag and DelegatedOutcome accurately report
	// that no delegation occurred until a delegated coordinator execution
	// happens in this invocation. Evidence publication, catch-up coordinator
	// construction, and completed-session revalidation perform no delegation
	// (they must report no delegation, not a stale zero-valued PassComplete
	// from a prior invocation).
	o.delegated = false
	o.delegatedOutcome = 0
	o.mu.Unlock()

	defer func() {
		o.mu.Lock()
		o.executing = false
		o.mu.Unlock()
	}()

	// Establish the orchestrator-owned execution budget: the minimum of the
	// caller's context deadline (or no deadline) and the coordinator's
	// TotalExecutionBudget. The caller context determines caller
	// cancellation; expiration of this derived budget determines deadline
	// exhaustion. A delegated coordinator receiving an expired
	// orchestration context must not cause the orchestrator's deadline to be
	// incorrectly reported as caller cancellation: the caller context is
	// checked before the execution context.
	execCtx, cancel := context.WithTimeout(ctx, o.cfg.Coordinator.TotalExecutionBudget)
	defer cancel()

	// terminalCheck checks the caller context first (cancellation dominates),
	// then the orchestrator-owned execution context (deadline exhaustion).
	// It returns a result if either is done, or a zero result (continue)
	// otherwise.
	terminalCheck := func() (CatchUpSessionResult, bool) {
		if err := ctx.Err(); err != nil {
			return o.result(SessionOutcomeCancelled, err), true
		}
		if err := execCtx.Err(); err != nil {
			return o.result(SessionOutcomeDeadlineExhausted, err), true
		}
		return CatchUpSessionResult{}, false
	}

	// Revalidate the original target against the current authorization
	// snapshot at the phase boundary (before delegating to the phase). The
	// revalidation uses the orchestrator-owned execution context.
	reqCtx, authorized, err := o.revalidateAuthority(execCtx)
	if err != nil {
		if res, done := terminalCheck(); done {
			return res
		}
		return o.suspendAndResult(err)
	}
	if !authorized {
		if res, done := terminalCheck(); done {
			return res
		}
		return o.suspendAndResult(
			errors.New("orchestrator: requester is not authorized for bootstrap reconstruction at the phase boundary"))
	}
	if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
		return o.invalidateAndResult(reqCtx, "at the phase boundary")
	}

	// Check context state after the potentially blocking authorization
	// operation (before committing phase changes).
	if res, done := terminalCheck(); done {
		return res
	}

	// Clear the stale suspension after the phase-boundary authorization
	// succeeds (the session is no longer suspended; ordinary delegation
	// resumes). The suspension flag and the underlying suspension error are
	// cleared atomically under the mutex.
	o.mu.Lock()
	o.suspended = false
	o.suspensionError = nil
	phase := o.phase
	o.mu.Unlock()

	switch phase {
	case PhaseBaseline:
		return o.executeBaseline(execCtx, terminalCheck)
	case PhaseCatchUp:
		return o.executeCatchUp(ctx, execCtx, terminalCheck)
	case PhaseEvidence:
		return o.publishEvidence(ctx, execCtx, terminalCheck)
	case PhaseCatchUpCompleted:
		// Re-present completion: the phase-boundary revalidation above
		// confirmed the original target is valid (authority restored).
		// Clear the suspended condition (the session is no longer
		// suspended; the evidence is re-presented under valid authority).
		o.mu.Lock()
		o.suspended = false
		o.mu.Unlock()
		return o.result(SessionOutcomeCatchUpComplete, nil)
	default:
		o.latchTerminalAndResult(SessionOutcomeInvalidInput, fmt.Errorf("orchestrator: unknown session phase %s", phase))
		return o.result(SessionOutcomeInvalidInput, fmt.Errorf("orchestrator: unknown session phase %s", phase))
	}
}

// terminalFn is the type of the context-state check function passed to
// phase execution methods. It returns a result and a done flag.
type terminalFn func() (CatchUpSessionResult, bool)

// executeBaseline delegates one bounded Execute invocation to the baseline
// reconstruction coordinator and maps the outcome to the session model.
// A PassComplete outcome (from actual successful baseline execution)
// advances the session to PhaseCatchUp.
func (o *CatchUpOrchestrator) executeBaseline(execCtx context.Context, terminalCheck terminalFn) CatchUpSessionResult {
	res := o.baselineCoord.Execute(execCtx)
	o.setDelegatedOutcome(res.Outcome)

	switch res.Outcome {
	case CoordinatorOutcomePassComplete:
		// Baseline reconstruction completed (from actual successful
		// execution of the accepted coordinator). Revalidate the original
		// target at the phase boundary (after baseline completion) before
		// establishing the catch-up phase. A cancelled or expired
		// invocation must not establish a new phase.
		reqCtx, authorized, err := o.revalidateAuthority(execCtx)
		if err != nil {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(err)
		}
		if !authorized {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(
				errors.New("orchestrator: requester is not authorized after baseline completion (the catch-up phase is not established)"))
		}
		if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
			return o.invalidateAndResult(reqCtx, "after baseline completion")
		}
		if r, done := terminalCheck(); done {
			return r
		}
		// Clear any stale suspension when the phase-boundary authorization
		// succeeds and ordinary execution resumes (the baseline pass
		// completed; the session is no longer suspended).
		o.mu.Lock()
		o.phase = PhaseCatchUp
		o.suspended = false
		o.mu.Unlock()
		return o.result(SessionOutcomeCatchUpInFlight, nil)

	case CoordinatorOutcomeActionBudgetExhausted:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeBaselineInFlight, res.Error)

	case CoordinatorOutcomeDeadlineExhausted:
		// The coordinator's own execution budget expired. Distinguish from
		// caller cancellation: the caller context is still live (the
		// terminalCheck above would have caught it). Report the
		// coordinator's deadline exhaustion distinctly.
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeBaselineInFlight, res.Error)

	case CoordinatorOutcomeWaitingForRetry:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeBaselineInFlight, res.Error)

	case CoordinatorOutcomeWaitingForSource:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeBaselineInFlight, res.Error)

	case CoordinatorOutcomeAuthorizationUnavailable:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(res.Error)

	case CoordinatorOutcomeTargetInvalidated:
		// The coordinator has already confirmed a different target (its own
		// revalidation performed the actual authorization read). Latch the
		// delegated invalidation outcome and the original underlying error
		// (no raw BootstrapAuthorizationSnapshot reread, which could report a
		// different target or mask the original failure).
		return o.invalidateDelegatedAndResult(res.Error, "during the baseline phase")

	case CoordinatorOutcomeIntegrityFailure:
		return o.latchTerminalAndResult(SessionOutcomeIntegrityFailure, res.Error)

	case CoordinatorOutcomeLocalFailure:
		return o.latchTerminalAndResult(SessionOutcomeLocalFailure, res.Error)

	case CoordinatorOutcomeCancelled:
		// The coordinator reports cancellation. Distinguish: if the caller
		// context is still live, this is the orchestrator's deadline
		// (the coordinator received the expired execCtx). If the caller
		// context is done, it is a true caller cancellation.
		if r, done := terminalCheck(); done {
			return r
		}
		// Caller context is live: the coordinator observed the
		// orchestrator-owned deadline (execCtx expired). Report it as
		// deadline exhaustion, not caller cancellation.
		return o.result(SessionOutcomeDeadlineExhausted, res.Error)

	case CoordinatorOutcomeConcurrentExecution:
		return o.result(SessionOutcomeConcurrentExecution, res.Error)

	case CoordinatorOutcomeInvalidInput:
		return o.latchTerminalAndResult(SessionOutcomeInvalidInput, res.Error)

	default:
		return o.latchTerminalAndResult(SessionOutcomeIntegrityFailure,
			fmt.Errorf("orchestrator: unknown coordinator outcome %s", res.Outcome))
	}
}

// executeCatchUp constructs a fresh catch-up coordinator (from the baseline
// coordinator's configuration and dependencies, with an empty inventory
// cursor and independent accounting) if one does not yet exist, then
// delegates one bounded Execute invocation to the catch-up coordinator and
// maps the outcome to the session model. A PassComplete outcome advances
// the session to PhaseEvidence.
func (o *CatchUpOrchestrator) executeCatchUp(ctx, execCtx context.Context, terminalCheck terminalFn) CatchUpSessionResult {
	o.mu.Lock()
	cuCoord := o.catchUpCoord
	o.mu.Unlock()

	if cuCoord == nil {
		cuCoord = o.constructCatchUpCoordinator(ctx, execCtx)
		if cuCoord == nil {
			return o.returnLatchedState(terminalCheck)
		}
		// Check context after the potentially blocking construction
		// (before accepting the new catch-up coordinator). A cancelled or
		// expired invocation must not accept a new phase coordinator.
		if r, done := terminalCheck(); done {
			return r
		}
		o.mu.Lock()
		o.catchUpCoord = cuCoord
		o.suspended = false
		o.delegated = false
		o.mu.Unlock()
		// This invocation is complete (catch-up coordinator construction
		// only; no transfer; no delegation occurred). The catch-up
		// transfer begins on the next invocation.
		return o.result(SessionOutcomeCatchUpInFlight, nil)
	}

	return o.delegateCatchUp(execCtx, terminalCheck, cuCoord)
}

// returnLatchedState returns the appropriate session result based on the
// latched state (invalidated, terminal, suspended, or cancelled). The
// underlying suspension error is preserved (not replaced by a generic
// message) so that errors.Is/errors.As behavior for the original failure is
// maintained on subsequent Execute calls.
func (o *CatchUpOrchestrator) returnLatchedState(terminalCheck terminalFn) CatchUpSessionResult {
	o.mu.Lock()
	if o.invalidated {
		invErr := o.invalidationError
		if invErr == nil {
			invErr = errors.New("orchestrator: catch-up coordinator construction observed a confirmed different target")
		}
		o.mu.Unlock()
		return o.result(SessionOutcomeTargetInvalidated, invErr)
	}
	if o.terminal {
		termOutcome := o.termOutcome
		termErr := o.termError
		if termOutcome == 0 {
			termOutcome = SessionOutcomeIntegrityFailure
			termErr = errors.New("orchestrator: catch-up coordinator construction failed")
		}
		o.mu.Unlock()
		return o.result(termOutcome, termErr)
	}
	if o.suspended {
		suspErr := o.suspensionError
		if suspErr == nil {
			suspErr = errors.New("orchestrator: catch-up coordinator construction observed a temporary authorization loss")
		}
		o.mu.Unlock()
		return o.result(SessionOutcomeAuthorizationUnavailable, suspErr)
	}
	o.mu.Unlock()
	// A context cancellation or deadline expiration during construction.
	if r, done := terminalCheck(); done {
		return r
	}
	return o.result(SessionOutcomeInvalidInput, errors.New("orchestrator: catch-up coordinator construction failed"))
}

// constructCatchUpCoordinator constructs a fresh catch-up coordinator from
// the baseline coordinator's configuration and dependencies. It performs a
// current authorization validation (the coordinator's constructor
// requirement) and returns nil (with the appropriate session state latched)
// on a context cancellation, a temporary authorization loss, or a confirmed
// different target. On success, it returns the new coordinator (fresh, with
// an empty cursor and independent accounting). The fresh coordinator
// inherits the session's configured clock (o.clock) so that tests need not
// extract the private catch-up coordinator to replace its clock after
// construction.
func (o *CatchUpOrchestrator) constructCatchUpCoordinator(ctx, execCtx context.Context) *ReconstructionCoordinator {
	if err := execCtx.Err(); err != nil {
		return nil
	}

	// Construct a fresh catch-up coordinator from the same trusted
	// dependencies and immutable configuration as the baseline coordinator.
	// The constructor performs a current authorization validation (the
	// coordinator's constructor requirement) and pins the original target.
	cuCoord, err := NewReconstructionCoordinator(
		o.cfg.Coordinator,
		o.cfg.Engine,
		o.cfg.Selector,
		o.cfg.AuthSource,
		o.cfg.LocalNodeID,
	)
	// Check the caller context immediately after the constructor returns
	// (the constructor's authorization snapshot is a potentially blocking
	// operation): a caller cancellation or deadline expiration that arrives
	// after the constructor must not suspend, terminally fail, or invalidate
	// the session. The caller context is checked first (cancellation
	// dominates), then the orchestrator-owned execution context.
	if err := ctx.Err(); err != nil {
		return nil
	}
	if err := execCtx.Err(); err != nil {
		return nil
	}
	if err != nil {
		// On constructor failure, check both caller and execution contexts
		// before changing session conditions: a caller cancellation
		// dominates, and an expired orchestrator-owned budget must not
		// suspend or invalidate the session (the original construction
		// error is preserved on a subsequent re-invocation).
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil
		}
		if ctxErr := execCtx.Err(); ctxErr != nil {
			return nil
		}
		// Perform a context-aware authority revalidation before changing
		// session conditions. The original construction error is preserved
		// as the suspension's error (not replaced by a generic message).
		reqCtx, authorized, revalErr := o.revalidateAuthority(execCtx)
		if revalErr != nil {
			// The revalidation itself failed (a temporary authorization
			// unavailability, e.g. the controller lock is held or the
			// snapshot read errored). This is a temporary condition:
			// suspend the session (committed records are preserved; both
			// the original construction error and the revalidation error
			// are preserved via errors.Join for the next re-invocation).
			// Do NOT permanently terminate.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil
			}
			if ctxErr := execCtx.Err(); ctxErr != nil {
				return nil
			}
			o.mu.Lock()
			o.suspended = true
			o.suspensionError = errors.Join(err, revalErr)
			o.mu.Unlock()
			return nil
		}
		if !authorized {
			// The revalidation succeeded but the authorization is
			// unavailable (a temporary loss, e.g. a transient revocation).
			// Suspend the session; do NOT permanently terminate.
			o.mu.Lock()
			o.suspended = true
			o.suspensionError = err
			o.mu.Unlock()
			return nil
		}
		if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
			// A confirmed different target: permanently invalidate the
			// session (the session never revives even if the original
			// target subsequently appears again).
			o.invalidateAndResult(reqCtx, "during catch-up coordinator construction")
			return nil
		}
		// The revalidation succeeded with the valid original target, but
		// the construction still failed (e.g. a non-authorization
		// configuration or engine error). Preserve the original
		// construction error as the suspension's error; the session is
		// not terminally failed — a later bounded invocation may retry
		// construction. No evidence is published and no partially
		// constructed coordinator is accepted.
		o.mu.Lock()
		o.suspended = true
		o.suspensionError = err
		o.mu.Unlock()
		return nil
	}

	// The fresh catch-up coordinator inherits the session's configured
	// clock (o.clock). This is the same clock the baseline coordinator
	// uses (or a test-injected clock). The production clock is time.Now;
	// a test clock is set via SetClock before the first Execute
	// invocation.
	if o.clock != nil {
		cuCoord.SetClock(o.clock)
	}

	// Verify the catch-up coordinator's pinned target matches the original
	// session target (a silent retargeting is prevented).
	cuSnap := cuCoord.Snapshot()
	if cuSnap.ClusterID != o.target.ClusterID || cuSnap.EpochID != o.target.EpochID {
		o.invalidateAndResult(
			lifecycle.RequestContext{ClusterID: cuSnap.ClusterID, EpochID: cuSnap.EpochID},
			"catch-up coordinator target mismatch",
		)
		return nil
	}

	return cuCoord
}

// delegateCatchUp delegates one bounded Execute invocation to the catch-up
// coordinator and maps the outcome to the session model. A PassComplete
// outcome advances the session to PhaseEvidence (a separate bounded action:
// the completion-evidence publication on the next invocation).
func (o *CatchUpOrchestrator) delegateCatchUp(execCtx context.Context, terminalCheck terminalFn, cuCoord *ReconstructionCoordinator) CatchUpSessionResult {
	res := cuCoord.Execute(execCtx)
	o.setDelegatedOutcome(res.Outcome)

	switch res.Outcome {
	case CoordinatorOutcomePassComplete:
		// After the delegated catch-up PassComplete, revalidate the
		// current authority and check the applicable contexts before
		// advancing to PhaseEvidence. A cancelled or expired invocation
		// must not establish a new phase.
		reqCtx, authorized, err := o.revalidateAuthority(execCtx)
		if err != nil {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(err)
		}
		if !authorized {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(
				errors.New("orchestrator: requester is not authorized after catch-up completion (the evidence phase is not established)"))
		}
		if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
			return o.invalidateAndResult(reqCtx, "after catch-up completion")
		}
		if r, done := terminalCheck(); done {
			return r
		}
		o.mu.Lock()
		o.phase = PhaseEvidence
		o.suspended = false
		o.mu.Unlock()
		return o.result(SessionOutcomeCatchUpInFlight, nil)

	case CoordinatorOutcomeActionBudgetExhausted:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeCatchUpInFlight, res.Error)

	case CoordinatorOutcomeDeadlineExhausted:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeCatchUpInFlight, res.Error)

	case CoordinatorOutcomeWaitingForRetry:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeCatchUpInFlight, res.Error)

	case CoordinatorOutcomeWaitingForSource:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeCatchUpInFlight, res.Error)

	case CoordinatorOutcomeAuthorizationUnavailable:
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(res.Error)

	case CoordinatorOutcomeTargetInvalidated:
		// The coordinator has already confirmed a different target (its own
		// revalidation performed the actual authorization read). Latch the
		// delegated invalidation outcome and the original underlying error
		// (no raw BootstrapAuthorizationSnapshot reread, which could report a
		// different target or mask the original failure).
		return o.invalidateDelegatedAndResult(res.Error, "during the catch-up phase")

	case CoordinatorOutcomeIntegrityFailure:
		return o.latchTerminalAndResult(SessionOutcomeIntegrityFailure, res.Error)

	case CoordinatorOutcomeLocalFailure:
		return o.latchTerminalAndResult(SessionOutcomeLocalFailure, res.Error)

	case CoordinatorOutcomeCancelled:
		// The coordinator reports cancellation. Distinguish: if the caller
		// context is still live, this is the orchestrator's deadline.
		if r, done := terminalCheck(); done {
			return r
		}
		return o.result(SessionOutcomeDeadlineExhausted, res.Error)

	case CoordinatorOutcomeConcurrentExecution:
		return o.result(SessionOutcomeConcurrentExecution, res.Error)

	case CoordinatorOutcomeInvalidInput:
		return o.latchTerminalAndResult(SessionOutcomeInvalidInput, res.Error)

	default:
		return o.latchTerminalAndResult(SessionOutcomeIntegrityFailure,
			fmt.Errorf("orchestrator: unknown catch-up coordinator outcome %s", res.Outcome))
	}
}

// setDelegatedOutcome records the delegated coordinator's outcome in the
// session state (under the mutex) for inspection via Snapshot. It also sets
// the delegated flag (true) to distinguish an invocation that actually
// delegated to a coordinator from one that performed no delegation (e.g. the
// catch-up coordinator construction invocation). The zero-valued
// CoordinatorOutcomePassComplete is NOT, by itself, proof that delegation
// occurred.
func (o *CatchUpOrchestrator) setDelegatedOutcome(outcome ReconstructionCoordinatorOutcome) {
	o.mu.Lock()
	o.delegatedOutcome = outcome
	o.delegated = true
	o.mu.Unlock()
}

// publishEvidence publishes the authorization-bound completion evidence
// atomically under valid local authorization (via
// CommitUnderBootstrapAuthorization with a short, in-memory callback) and
// advances the session to PhaseCatchUpCompleted. A cancelled or expired
// execution must not publish new completion evidence.
func (o *CatchUpOrchestrator) publishEvidence(ctx context.Context, execCtx context.Context, terminalCheck terminalFn) CatchUpSessionResult {
	if err := ctx.Err(); err != nil {
		return o.result(SessionOutcomeCancelled, err)
	}

	// Revalidate the original target at the completion boundary.
	reqCtx, authorized, err := o.revalidateAuthority(execCtx)
	if err != nil {
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(err)
	}
	if !authorized {
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(
			errors.New("orchestrator: requester is not authorized at the completion boundary (no new evidence is published)"))
	}
	if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
		return o.invalidateAndResult(reqCtx, "at the completion boundary")
	}

	// Check context state after the authorization revalidation.
	if r, done := terminalCheck(); done {
		return r
	}

	// Capture the catch-up and baseline source identities.
	o.mu.Lock()
	cuSource := ""
	if o.catchUpCoord != nil {
		cuSource = o.catchUpCoord.Snapshot().ActiveSourcePodID
	}
	baselineSource := o.baselineCoord.Snapshot().ActiveSourcePodID
	o.mu.Unlock()

	// Capture the engine's bootstrap dependencies (the Stage 3C.1
	// dependency-capture mechanism, unified with Stage 3D section 1: a
	// coherent, immutable bundle captured once under the engine's mutex,
	// used throughout the entire publication invocation). A missing
	// dependency is a fail-closed rejection (the session is suspended — a
	// temporary condition; the guard can be restored and the publication
	// retried). When the engine's bootstrap binding is established
	// (promotion-enabled construction), the capture additionally validates
	// the captured authorization source and guard against the bound
	// controller by concrete pointer identity; a mismatch is a fail-closed
	// rejection before any evidence publication. The same bundle is used for
	// the guarded evidence publication: the guard used for
	// CommitUnderBootstrapAuthorization is the captured bundle's guard, so
	// a concurrent setter cannot substitute a different, unchecked guard
	// mid-execution. A dependency that is PRESENT but incompatible (a
	// different controller) is rejected by the binding-gated setters
	// (SetBootstrapGuard / SetBootstrapAuthorizationSource /
	// SetBootstrapAdmissionCheck are no-ops for an incompatible value when the
	// binding is established), so the captured value is always the bound
	// controller and cannot be an unchecked, incompatible instance.
	deps, err := o.cfg.Engine.captureSweepDependencies()
	if err != nil {
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(err)
	}

	// Publish the evidence atomically under valid local authorization.
	// The promotion capability (Stage 3D) is minted inside this callback,
	// after the evidence and phase have been committed. The callback is
	// short and in-memory; no network I/O, SQLite write, or coordinator
	// execution is performed inside it.
	committed := false
	err = deps.bootstrapGuard.CommitUnderBootstrapAuthorization(o.target, func() error {
		o.mu.Lock()
		// Check the applicable execution context immediately before
		// publication (a cancelled or expired execution must not publish
		// new evidence). The caller context is checked first (cancellation
		// dominates), then the orchestrator-owned execution context.
		if ctxErr := ctx.Err(); ctxErr != nil {
			o.mu.Unlock()
			return ctxErr
		}
		if ctxErr := execCtx.Err(); ctxErr != nil {
			o.mu.Unlock()
			return ctxErr
		}
		if o.phase != PhaseEvidence || o.invalidated || o.terminal {
			o.mu.Unlock()
			return errors.New("orchestrator: evidence-publication callback invoked in an inapplicable phase")
		}
		// Establish the session-bound promotion capability (Stage 3D) at
		// the guarded evidence-publication boundary, BEFORE assigning the
		// evidence or advancing the phase (section 2: do not publish the
		// completed phase before successful applicable completion). The
		// capability is established only when the session handle is non-nil
		// (promotion is wired). It is bound to the controller, the local
		// replica, the session identity (pointer), and the original target.
		// It is retained privately by the orchestrator; no caller can
		// establish a capability without going through the orchestrator's
		// actual baseline and catch-up execution.
		//
		// Completion uses the applicable bounded execution context
		// (execCtx), not the caller context: the session completion
		// operation must use the bounded execution context, and a
		// cancellation or deadline expiration while awaiting the session
		// mutex must prevent both new promotion authority and new
		// completion evidence (Complete checks the context inside the
		// session synchronization boundary, under the session mutex).
		//
		// A completion rejection (a cancelled or expired execution context,
		// an invalidated or retired session, or a consumed capability) does
		// NOT publish evidence or advance the phase: the callback returns
		// the original rejection error and no new evidence is established.
		// Previously valid historical evidence (o.evidence set by a prior
		// successful publication) is preserved, but no new evidence is
		// manufactured on a rejected publication. A temporarily rejected
		// publication (a context cancellation or deadline expiration)
		// remains resumable: a later valid invocation re-enters this
		// callback and can complete the original session. A permanently
		// rejected publication (an invalidated or retired session, or a
		// consumed capability) latches the completion rejection: the
		// orchestrator does not repeatedly attempt evidence publication for
		// a permanently retired session (subsequent Execute invocations
		// return the latched rejection without re-entering the callback).
		if o.cfg.SessionHandle != nil && o.promotionCapability == nil {
			capab, cerr := o.cfg.SessionHandle.Complete(execCtx)
			if cerr != nil {
				// Distinguish permanent from temporary rejection (Stage 3D,
				// section 2): a permanently retired or invalidated session
				// (ErrPromotionSessionInvalidated) or a consumed capability
				// (ErrPromotionAlreadyConsumed) latches the completion
				// rejection (the session never revives; no further evidence
				// publication is attempted). A temporary rejection (a
				// cancelled or expired execution context, a cancelled
				// controller context) does NOT latch: the session remains
				// resumable. The invalidation error is latched (preserved on
				// subsequent Execute calls) alongside the completionRejected
				// flag. The session is invalidated BEFORE the orchestrator's
				// completionRejected flag is exposed (o.mu → s.mu lock order:
				// the callback holds o.mu; Complete acquires s.mu; the
				// session is already invalidated when Complete returns
				// ErrPromotionSessionInvalidated, so no interval exists in
				// which the orchestrator is completion-rejected but its
				// promotion authority remains usable).
				if errors.Is(cerr, lifecycle.ErrPromotionSessionInvalidated) || errors.Is(cerr, lifecycle.ErrPromotionAlreadyConsumed) {
					o.completionRejected = true
					o.invalidationError = fmt.Errorf("orchestrator: completion permanently rejected (the session is permanently retired or the capability is consumed): %w", cerr)
				}
				o.mu.Unlock()
				return cerr
			}
			// Complete returned a non-nil capability (a successful
			// pending-to-completed transition or a valid idempotent
			// completion): assign it (the only path to usable promotion
			// authority; a rejected completion returns nil).
			o.promotionCapability = capab
		}
		// Assign the evidence and advance the phase ONLY after successful
		// completion (or when promotion is not wired). The publication
		// boundary is coherent: the guard (under the controller's and
		// machine's read locks), the orchestration lock (o.mu), and the
		// session lock (s.mu, held by Complete's session critical section
		// for its duration) are the accepted lock ordering, and the
		// evidence and phase are committed under the same guard
		// invocation that established the capability.
		o.evidence = &CatchUpCompletionEvidence{
			ClusterID:           o.target.ClusterID,
			EpochID:             o.target.EpochID,
			SessionID:           o.cfg.SessionID,
			BaselineSourcePodID: baselineSource,
			CatchUpSourcePodID:  cuSource,
		}
		o.phase = PhaseCatchUpCompleted
		// Clear suspension atomically when the guarded callback publishes
		// evidence and advances the phase (a stale suspension from an
		// earlier temporary authorization loss is not carried forward).
		o.suspended = false
		o.mu.Unlock()
		committed = true
		return nil
	})
	if err != nil {
		// Check the latched completion rejection (Stage 3D, section 2): the
		// callback latches the completion rejection (completionRejected) when
		// Complete returns a permanent rejection (ErrPromotionSessionInvalidated
		// or ErrPromotionAlreadyConsumed). The latched rejection gates the
		// session: subsequent Execute calls return the latched result
		// (SessionOutcomeTargetInvalidated with the original typed error)
		// without re-entering the callback. The latched result is returned
		// directly (the original typed error is preserved; the session never
		// revives).
		o.mu.Lock()
		if o.completionRejected {
			invErr := o.invalidationError
			if invErr == nil {
				invErr = errors.New("orchestrator: completion permanently rejected (the session is permanently retired or the capability is consumed; no further evidence publication is attempted)")
			}
			o.mu.Unlock()
			return o.result(SessionOutcomeTargetInvalidated, invErr)
		}
		o.mu.Unlock()
		// Distinguish callback cancellation from pre-callback authorization
		// rejection. Check the caller context first (cancellation dominates).
		if ctxErr := ctx.Err(); ctxErr != nil {
			return o.result(SessionOutcomeCancelled, ctxErr)
		}
		// The caller context is live. Check the orchestrator-owned
		// execution context: a deadline exhaustion is distinct from a
		// caller cancellation.
		if execCtxErr := execCtx.Err(); execCtxErr != nil {
			return o.result(SessionOutcomeDeadlineExhausted, execCtxErr)
		}
		// Authorization rejection: perform a context-aware authority
		// revalidation (not a raw authorization read) to distinguish
		// temporary suspension from confirmed permanent target invalidation,
		// then a terminalCheck before changing session conditions. The
		// original delegated invalidation error is preserved (not replaced by
		// an unnecessary authorization reread that could report a different
		// target or mask the original failure).
		reqCtx, authorized, revalErr := o.revalidateAuthority(execCtx)
		if revalErr != nil {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(fmt.Errorf("orchestrator: completion evidence publication rejected (no new evidence is published): %w", err))
		}
		if !authorized {
			if r, done := terminalCheck(); done {
				return r
			}
			return o.suspendAndResult(fmt.Errorf("orchestrator: completion evidence publication rejected (no new evidence is published): %w", err))
		}
		if reqCtx.ClusterID != o.target.ClusterID || reqCtx.EpochID != o.target.EpochID {
			return o.invalidateAndResult(reqCtx, "after evidence publication rejection")
		}
		if r, done := terminalCheck(); done {
			return r
		}
		return o.suspendAndResult(fmt.Errorf("orchestrator: completion evidence publication rejected (no new evidence is published): %w", err))
	}
	if !committed {
		return o.suspendAndResult(
			errors.New("orchestrator: completion evidence publication was not committed (no new evidence is published)"))
	}

	return o.result(SessionOutcomeCatchUpComplete, nil)
}

// revalidateAuthority revalidates the original target against the actual
// current bootstrap authorization snapshot. It does NOT hold the
// orchestrator's progress mutex across the authorization call.
func (o *CatchUpOrchestrator) revalidateAuthority(ctx context.Context) (lifecycle.RequestContext, bool, error) {
	if err := ctx.Err(); err != nil {
		return lifecycle.RequestContext{}, false, err
	}
	reqCtx, authorized, err := o.cfg.AuthSource.BootstrapAuthorizationSnapshot()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return reqCtx, authorized, ctxErr
	}
	return reqCtx, authorized, err
}

// suspendAndResult latches the session in the temporarily suspended state
// and returns the session result. A suspended session preserves all
// committed records and can resume on the next invocation when
// authorization is restored.
func (o *CatchUpOrchestrator) suspendAndResult(err error) CatchUpSessionResult {
	o.mu.Lock()
	o.suspended = true
	o.mu.Unlock()
	return o.result(SessionOutcomeAuthorizationUnavailable, err)
}

// invalidateAndResult latches the session in the permanently invalidated
// state and returns the session result. An invalidated session never
// resumes, even if the original target subsequently appears again.
// The original invalidation error is latched (preserved on subsequent
// Execute calls).
func (o *CatchUpOrchestrator) invalidateAndResult(reqCtx lifecycle.RequestContext, suffix string) CatchUpSessionResult {
	invErr := fmt.Errorf("orchestrator: current authorization %s/%s does not match original target %s/%s %s",
		reqCtx.ClusterID, reqCtx.EpochID, o.target.ClusterID, o.target.EpochID, suffix)
	// Invalidate the session-bound promotion capability (Stage 3D) BEFORE
	// exposing the orchestrator's invalidated state. The session is
	// invalidated first (o.mu → s.mu lock order), so no interval exists
	// in which the orchestrator is invalidated but its promotion authority
	// remains usable. The session critical section is short and in-memory.
	if o.cfg.SessionHandle != nil {
		o.cfg.SessionHandle.Invalidate()
	}
	o.mu.Lock()
	o.invalidated = true
	o.invalidationError = invErr
	o.suspended = false
	o.mu.Unlock()
	return o.result(SessionOutcomeTargetInvalidated, invErr)
}

// invalidateDelegatedAndResult latches the session in the permanently
// invalidated state after the delegated coordinator reports a confirmed
// different target (CoordinatorOutcomeTargetInvalidated). The coordinator has
// already performed the actual authorization revalidation that confirmed the
// mismatch; the original delegated invalidation error is preserved (no raw
// BootstrapAuthorizationSnapshot reread, which could report a different
// target or mask the original failure). The original error is latched
// (preserved on subsequent Execute calls).
func (o *CatchUpOrchestrator) invalidateDelegatedAndResult(err error, suffix string) CatchUpSessionResult {
	invErr := fmt.Errorf("orchestrator: the delegated coordinator confirmed a different target %s: %w", suffix, err)
	// Invalidate the session-bound promotion capability (Stage 3D) BEFORE
	// exposing the orchestrator's invalidated state (same ordering as
	// invalidateAndResult: session first, then orchestrator flag).
	if o.cfg.SessionHandle != nil {
		o.cfg.SessionHandle.Invalidate()
	}
	o.mu.Lock()
	o.invalidated = true
	o.invalidationError = invErr
	o.suspended = false
	o.mu.Unlock()
	return o.result(SessionOutcomeTargetInvalidated, invErr)
}

// latchTerminalAndResult latches the session in the terminally failed state
// and returns the session result. A terminally failed session cannot resume.
// The underlying error is preserved (errors.Is/errors.As behavior for the
// original failure is maintained on subsequent Execute calls).
func (o *CatchUpOrchestrator) latchTerminalAndResult(outcome CatchUpSessionOutcome, err error) CatchUpSessionResult {
	o.mu.Lock()
	o.terminal = true
	o.termOutcome = outcome
	o.termError = err
	o.suspended = false
	o.mu.Unlock()
	return o.result(outcome, err)
}

// result constructs a CatchUpSessionResult with the current progress
// snapshot.
func (o *CatchUpOrchestrator) result(outcome CatchUpSessionOutcome, err error) CatchUpSessionResult {
	result := CatchUpSessionResult{
		Outcome:  outcome,
		Progress: o.Snapshot(),
	}
	if err != nil {
		result.Error = err
	}
	return result
}

// Snapshot returns a concurrency-safe, point-in-time view of the session's
// phase and progress. The snapshot is safe to inspect concurrently; it
// reads all fields under a single mutex and returns a value copy. The
// Evidence field carries a defensive copy of the session's completion
// evidence (nil until the evidence is published); a caller modifying the
// returned evidence does not alter the orchestrator's internal evidence.
// The Suspended flag is cleared in the snapshot when the session is in a
// non-suspended phase (the flag reflects the current session condition,
// not a historical event).
func (o *CatchUpOrchestrator) Snapshot() CatchUpSessionProgress {
	o.mu.Lock()
	defer o.mu.Unlock()

	var baselineProg ReconstructionCoordinatorProgress
	if o.baselineCoord != nil {
		baselineProg = o.baselineCoord.Snapshot()
	}

	var cuProg ReconstructionCoordinatorProgress
	if o.catchUpCoord != nil {
		cuProg = o.catchUpCoord.Snapshot()
	}

	var evidenceCopy *CatchUpCompletionEvidence
	if o.evidence != nil {
		ev := *o.evidence
		evidenceCopy = &ev
	}

	// The suspended flag reflects the current session condition. It is
	// cleared when the session is invalidated or terminally failed (those
	// are distinct conditions). For a completed session, the suspended flag
	// remains set while authorization is unavailable (the session is
	// suspended at the revalidation boundary) and is cleared when the
	// revalidation succeeds (the PhaseCatchUpCompleted case in Execute
	// returns CatchUpComplete, which implies the revalidation passed).
	suspended := o.suspended
	if o.invalidated || o.terminal {
		suspended = false
	}

	// Delegated and DelegatedOutcome accurately distinguish the most recent
	// actual delegation from invocations that performed no delegation. When
	// no delegation occurred in the most recent invocation (e.g. the catch-up
	// coordinator construction invocation), Delegated is false and the
	// zero-valued CoordinatorOutcomePassComplete is NOT reported (it is not
	// proof that delegation occurred); the field is zeroed instead.
	delegated := o.delegated
	delegatedOutcome := o.delegatedOutcome
	if !delegated {
		delegatedOutcome = 0
	}

	return CatchUpSessionProgress{
		Phase:            o.phase,
		ClusterID:        o.target.ClusterID,
		EpochID:          o.target.EpochID,
		SessionID:        o.cfg.SessionID,
		Suspended:        suspended,
		TerminallyFailed: o.terminal,
		Invalidated:      o.invalidated,
		Baseline:         baselineProg,
		CatchUp:          cuProg,
		Delegated:        delegated,
		DelegatedOutcome: delegatedOutcome,
		Evidence:         evidenceCopy,
	}
}

// PromotionCapability returns the session-bound promotion capability minted
// at the guarded evidence-publication boundary (Stage 3D). It returns nil
// when the evidence has not yet been published or when no promotion issuer
// was wired into the orchestrator's configuration.
//
// The capability is the ONLY proof of completion for the promotion boundary
// (lifecycle.Controller.PromoteAfterCatchUp). It is bound to the controller,
// the local replica, the session ID, and the original target. It is minted
// only by the actual orchestrator at its evidence-publication boundary; no
// caller can mint a capability without going through the orchestrator's
// actual baseline and catch-up execution.
//
// The capability is concurrency-safe: its consumed, completed, and
// invalidated flags are accessed via atomic operations or under the
// controller's lock. The method itself is a simple pointer read (the
// capability is set once, at the evidence-publication boundary, and is not
// modified thereafter).
func (o *CatchUpOrchestrator) PromotionCapability() *lifecycle.PromotionCapability {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.promotionCapability
}

// CatchUpSessionResult is the structured result of a single Execute
// invocation. It carries the typed outcome, the current progress snapshot,
// and an optional error (set when the outcome is a failure or authorization
// outcome).
type CatchUpSessionResult struct {
	// Outcome is the typed terminal outcome of this invocation.
	Outcome CatchUpSessionOutcome

	// Progress is the current point-in-time session progress and phase
	// state.
	Progress CatchUpSessionProgress

	// Error is set when the outcome is a failure or authorization outcome
	// (an integrity failure, a local failure, an authorization
	// unavailability, a target invalidation, a cancellation, a deadline
	// exhaustion, or an invalid input). It is nil for success and in-flight
	// outcomes.
	Error error
}
