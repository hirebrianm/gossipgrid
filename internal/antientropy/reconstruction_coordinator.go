// Package antientropy: bounded, caller-driven bootstrap reconstruction
// coordination (Milestone 5B, Stage 3C.2).
//
// A ReconstructionCoordinator composes multiple Stage 3C.1 BootstrapSweep
// invocations into a bounded, resumable bootstrap reconstruction session for
// an already-authorized SYNCING replica. It is the retry, backoff, and
// failover mechanism for initial bootstrap reconstruction; it is NOT a
// background worker, NOT an automatic retry scheduler that runs without a
// caller, NOT a synchronization-completion authority, and NOT a READY
// promotion mechanism (those belong to Stages 3C.3, 3D, and the production
// lifecycle orchestration).
//
// Key properties:
//
//   - Bounded: each Execute invocation performs at most MaxActions
//     coordination actions (a source selection, a source re-observation, or a
//     sweep execution) within a total execution budget (derived from the
//     caller's context). No unbounded internal loops.
//   - Resumable: the coordinator's progress (active sweep, aggregate
//     accounting, retry state, backoff schedule, traversal position) is
//     in-memory and survives across Execute invocations. A process restart
//     restarts reconstruction from the beginning (already-installed records
//     are protected by the idempotent installation contract).
//   - Pinned: the authoritative cluster/epoch target is fixed at coordinator
//     creation and is revalidated against the current authorization snapshot
//     before each applicable selection, retry, source replacement, or sweep
//     execution. A concurrent epoch change or revocation invalidates the
//     session (no retargeting, no reusing the cursor or baseline-completion
//     result).
//   - Idempotent: the store's ON CONFLICT DO NOTHING insert makes repeated
//     page attempts safe. A completed coordinator's re-execution performs
//     no transfer work and does not double-count completion.
//   - No promotion: a completed inventory pass leaves the requester SYNCING.
//     The coordinator does NOT invoke SetReady, SetSyncingForTest, or any
//     other state transition; it does NOT create a synchronization-completion
//     or promotion authorization.
//   - No binding changes: the coordinator does NOT create, replace, or
//     relabel a durable binding; it does NOT trigger genesis or
//     RECOVERY_REQUIRED; it does NOT modify authoritative metadata.
//   - In-memory: coordinator progress, retry state, backoff schedule, and
//     aggregate accounting are in-memory only. A process restart restarts
//     reconstruction from the beginning.
//
// Retry and failover policy:
//
//   - A retryable failure (a transient transport failure or a retryable
//     remote HTTP response) increments the active source's consecutive
//     failure streak. When the streak reaches MaxConsecutiveFailuresPerSource,
//     the coordinator archives the active sweep, marks the source as
//     exhausted, and performs a bounded alternative selection. A nonretryable
//     failure (an immutable-content conflict, a protocol/integrity failure,
//     a local storage failure, an invalid input, or a permanently-rejected
//     remote response) latches the session in a terminal state (no retry, no
//     failover).
//   - A successful page progression (actual before/after sweep progress
//     comparison) resets the active source's consecutive failure streak. A
//     successful source-status observation alone does NOT reset the
//     transfer-failure streak.
//   - A same-source retry re-observes the exact active candidate through the
//     production selector (a bounded re-observation, not a fresh broader
//     selection). If the candidate is no longer present or eligible, the
//     coordinator proceeds to a bounded alternative selection.
//   - Source replacement (a failover) constructs a new sweep with an empty
//     cursor for a different source identity or dial address. Previously
//     installed records are preserved; the abandoned sweep's cumulative
//     counters are archived exactly once.
//
// Backoff and pacing:
//
//   - A retryable failure sets a retry-not-before boundary using
//     overflow-safe exponential backoff (InitialRetryDelay * 2^(streak-1),
//     capped at MaxRetryDelay). The coordinator waits for retry eligibility
//     (a context-aware wait, not time.Sleep) before another same-source
//     retry; a retry boundary that lies outside the current invocation's
//     execution budget yields a typed waiting-for-retry outcome.
//   - A no-source waiting condition (no eligible source, a repeated
//     selection failure, or a completed unsuccessful traversal round) applies
//     a separate bounded no-source backoff (NoSourceBackoffDelay, capped at
//     MaxNoSourceBackoffDelay).
//   - Repeated sweep executions that make no progress apply a bounded pacing
//     delay before another execution (to prevent an unpaced zero-progress
//     loop).
package antientropy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"gossipgrid/internal/lifecycle"
)

// ReconstructionCoordinatorConfig holds the validated configuration for a
// ReconstructionCoordinator. The limits are finite and positive; they bound
// the work a single Execute invocation may perform.
type ReconstructionCoordinatorConfig struct {
	// MaxActions is the maximum number of coordination actions a single
	// Execute invocation may perform. A coordination action is one of:
	//   - a source selection (a new sweep is constructed from the selection);
	//   - a source re-observation (the exact active candidate is re-observed
	//     before retrying a failed transfer);
	//   - a sweep execution (a BootstrapSweep.Execute invocation).
	//
	// It must be between 1 and 64.
	MaxActions int

	// TotalExecutionBudget is the total execution wall-clock budget for a
	// single Execute invocation. It must be positive and finite. The
	// effective budget is the minimum of this value and the caller's context
	// deadline: a caller context that expires before the budget elapses
	// dominates (a caller cancellation is always reported as cancelled, not
	// budget-exhausted).
	TotalExecutionBudget time.Duration

	// MaxConsecutiveFailuresPerSource is the maximum number of consecutive
	// retryable failures for the same source before the coordinator permits
	// source replacement (failover). It must be between 1 and 8.
	MaxConsecutiveFailuresPerSource int

	// InitialRetryDelay is the initial exponential-backoff delay for a
	// retryable failure. It must be positive and finite.
	InitialRetryDelay time.Duration

	// MaxRetryDelay is the maximum (capped) exponential-backoff delay for a
	// retryable failure. It must be positive and finite and must be >=
	// InitialRetryDelay.
	MaxRetryDelay time.Duration

	// NoSourceBackoffDelay is the bounded backoff delay for no-source waiting
	// and repeated selection failures. It must be positive and finite.
	NoSourceBackoffDelay time.Duration

	// MaxNoSourceBackoffDelay is the maximum (capped) backoff delay for
	// no-source waiting. It must be positive and finite and must be >=
	// NoSourceBackoffDelay.
	MaxNoSourceBackoffDelay time.Duration

	// ZeroProgressPacingDelay is the bounded pacing delay applied when
	// repeated sweep executions make no progress (the same cursor is
	// presented again without any page completion). It must be positive and
	// finite.
	ZeroProgressPacingDelay time.Duration

	// SweepConfig is the BootstrapSweepConfig for the sweeps the coordinator
	// constructs.
	SweepConfig BootstrapSweepConfig
}

// Validate checks the coordinator configuration.
func (c ReconstructionCoordinatorConfig) Validate() error {
	if c.MaxActions < 1 || c.MaxActions > 64 {
		return fmt.Errorf("coordinator max actions must be between 1 and 64 (got %d)", c.MaxActions)
	}
	if c.TotalExecutionBudget <= 0 {
		return fmt.Errorf("coordinator total execution budget must be positive (got %v)", c.TotalExecutionBudget)
	}
	if c.MaxConsecutiveFailuresPerSource < 1 || c.MaxConsecutiveFailuresPerSource > 8 {
		return fmt.Errorf("coordinator max consecutive failures per source must be between 1 and 8 (got %d)", c.MaxConsecutiveFailuresPerSource)
	}
	if c.InitialRetryDelay <= 0 {
		return fmt.Errorf("coordinator initial retry delay must be positive (got %v)", c.InitialRetryDelay)
	}
	if c.MaxRetryDelay <= 0 {
		return fmt.Errorf("coordinator max retry delay must be positive (got %v)", c.MaxRetryDelay)
	}
	if c.MaxRetryDelay < c.InitialRetryDelay {
		return fmt.Errorf("coordinator max retry delay (%v) must be >= initial retry delay (%v)", c.MaxRetryDelay, c.InitialRetryDelay)
	}
	if c.NoSourceBackoffDelay <= 0 {
		return fmt.Errorf("coordinator no-source backoff delay must be positive (got %v)", c.NoSourceBackoffDelay)
	}
	if c.MaxNoSourceBackoffDelay <= 0 {
		return fmt.Errorf("coordinator max no-source backoff delay must be positive (got %v)", c.MaxNoSourceBackoffDelay)
	}
	if c.MaxNoSourceBackoffDelay < c.NoSourceBackoffDelay {
		return fmt.Errorf("coordinator max no-source backoff delay (%v) must be >= no-source backoff delay (%v)", c.MaxNoSourceBackoffDelay, c.NoSourceBackoffDelay)
	}
	if c.ZeroProgressPacingDelay <= 0 {
		return fmt.Errorf("coordinator zero-progress pacing delay must be positive (got %v)", c.ZeroProgressPacingDelay)
	}
	if err := c.SweepConfig.Validate(); err != nil {
		return fmt.Errorf("coordinator sweep config: %w", err)
	}
	return nil
}

// ReconstructionCoordinatorOutcome is the typed terminal outcome of a single
// Execute invocation of a ReconstructionCoordinator. It distinguishes the
// different conditions so that the caller (the production lifecycle
// orchestration in Stage 3D) can make decisions without parsing error-message
// strings.
type ReconstructionCoordinatorOutcome int

// Coordinator outcomes.
const (
	// CoordinatorOutcomePassComplete: the baseline inventory pass is complete
	// (a complete pass from the active or replacement source reached its
	// terminal page). This is NOT synchronization completion (see the
	// package-level doc comment); it is the end of one inventory traversal
	// under the accepted page-processing contract. The coordinator is marked
	// complete; a subsequent Execute invocation performs no transfer work.
	CoordinatorOutcomePassComplete ReconstructionCoordinatorOutcome = iota

	// CoordinatorOutcomeActionBudgetExhausted: the coordination action budget
	// was exhausted while work remains. The coordinator's progress is
	// preserved for the next invocation; this is NOT a completed pass.
	CoordinatorOutcomeActionBudgetExhausted

	// CoordinatorOutcomeDeadlineExhausted: the total execution wall-clock
	// budget expired (or the coordinator-owned derived context deadline was
	// reached) while work remains. The coordinator's progress is preserved
	// for the next invocation.
	CoordinatorOutcomeDeadlineExhausted

	// CoordinatorOutcomeWaitingForRetry: the coordinator is waiting for retry
	// eligibility (the stored retry-not-before boundary has not been
	// reached). No transfer work was performed. The caller may re-invoke
	// after the retry-not-before boundary.
	CoordinatorOutcomeWaitingForRetry

	// CoordinatorOutcomeWaitingForSource: no eligible source is currently
	// available (the selector returned a no-eligible-source or similar
	// waiting outcome). No transfer work was performed. The coordinator
	// applies bounded backoff before another selection round; the caller may
	// re-invoke after the backoff elapses.
	CoordinatorOutcomeWaitingForSource

	// CoordinatorOutcomeAuthorizationUnavailable: the requester's bootstrap
	// authorization was unavailable (not SYNCING, unbound, stale, stopped, or
	// a missing authorization dependency) when the coordinator attempted to
	// revalidate the target. The session is suspended (no remote failover,
	// no count against remote source health).
	CoordinatorOutcomeAuthorizationUnavailable

	// CoordinatorOutcomeTargetInvalidated: the requester's current
	// authorization target differs from the original pinned coordinator
	// target (an epoch or cluster change linearized). The session is
	// invalidated (no retargeting, no reusing the cursor or baseline-
	// completion result).
	CoordinatorOutcomeTargetInvalidated

	// CoordinatorOutcomeIntegrityFailure: a nonretryable integrity/protocol
	// failure (an immutable-content conflict, a malformed protocol response,
	// a wrong epoch envelope, or an unknown failure that fails safely). The
	// session is stopped (no retry, no failover).
	CoordinatorOutcomeIntegrityFailure

	// CoordinatorOutcomeLocalFailure: a local execution failure (a local
	// storage failure, a peer-blocked local outbound authorization, or an
	// invalid internal input). The session is stopped (no remote failover as
	// a remedy).
	CoordinatorOutcomeLocalFailure

	// CoordinatorOutcomeCancelled: the caller's context was cancelled or the
	// caller's deadline expired during the coordination. The coordinator's
	// progress is preserved.
	CoordinatorOutcomeCancelled

	// CoordinatorOutcomeConcurrentExecution: a concurrent Execute invocation
	// is already in progress for this coordinator. The call is rejected
	// without performing any work (explicit busy-rejection contract).
	CoordinatorOutcomeConcurrentExecution

	// CoordinatorOutcomeInvalidInput: the coordinator input is invalid (a nil
	// or incomplete configuration, a nil engine, a nil selector, or a missing
	// or invalid coordinator target). No work is performed.
	CoordinatorOutcomeInvalidInput
)

// String returns a human-readable name for the outcome.
func (o ReconstructionCoordinatorOutcome) String() string {
	switch o {
	case CoordinatorOutcomePassComplete:
		return "pass-complete"
	case CoordinatorOutcomeActionBudgetExhausted:
		return "action-budget-exhausted"
	case CoordinatorOutcomeDeadlineExhausted:
		return "deadline-exhausted"
	case CoordinatorOutcomeWaitingForRetry:
		return "waiting-for-retry"
	case CoordinatorOutcomeWaitingForSource:
		return "waiting-for-source"
	case CoordinatorOutcomeAuthorizationUnavailable:
		return "authorization-unavailable"
	case CoordinatorOutcomeTargetInvalidated:
		return "target-invalidated"
	case CoordinatorOutcomeIntegrityFailure:
		return "integrity-failure"
	case CoordinatorOutcomeLocalFailure:
		return "local-failure"
	case CoordinatorOutcomeCancelled:
		return "cancelled"
	case CoordinatorOutcomeConcurrentExecution:
		return "concurrent-execution"
	case CoordinatorOutcomeInvalidInput:
		return "invalid-input"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// ReconstructionCoordinatorProgress is a concurrency-safe, in-memory,
// point-in-time view of the coordinator's progress and accounting. It is
// returned by Snapshot() and carries only bounded, non-sensitive diagnostic
// data (counts, a cursor string, and a last-error string). It never carries
// credentials, private keys, or message contents.
//
// The aggregate accounting distinguishes:
//   - Total attempted reconstruction work (pages attempted across all sweeps).
//   - Actual committed records (records actually committed locally).
//   - Completed pages on the active source (the active sweep's progress).
//   - Completed baseline inventory pass (the coordinator's completion flag).
//
// These are CUMULATIVE counters, NOT unique-record counts: repeated attempts
// may encounter the same inventoried ID or already-present record more than
// once. They are diagnostic only; they are NOT proof of convergence, complete
// retained-record coverage, or synchronization completion.
type ReconstructionCoordinatorProgress struct {
	// ClusterID and EpochID are the original pinned coordinator target.
	ClusterID string
	EpochID   string

	// ActiveSourcePodID is the canonical source pod identity of the active
	// sweep (empty when no active sweep exists).
	ActiveSourcePodID string

	// ActiveSweep is the active sweep's progress snapshot (the cursor, page
	// counters, and record accounting for the active source). Zero when no
	// active sweep exists.
	ActiveSweep BootstrapSweepProgress

	// Records is the AGGREGATE record-level accounting across all sweeps
	// (the archived cumulative total from abandoned sweeps plus the current
	// active sweep's cumulative snapshot). It is the total attempted
	// reconstruction work, NOT a unique-record count.
	Records BootstrapSweepRecordCounts

	// SelectionAttempts is the total number of source selection invocations
	// (including same-source re-observations and failover selections) across
	// all Execute invocations.
	SelectionAttempts int

	// SweepExecutions is the total number of BootstrapSweep.Execute
	// invocations across all Execute invocations.
	SweepExecutions int

	// RetryableSourceFailures is the total number of retryable source failures
	// (the failures that were classified as transport or
	// remote-temporarily-unavailable) across all sources.
	RetryableSourceFailures int

	// SourceReplacements is the total number of source replacements (failovers)
	// (a new sweep was constructed for a different source identity or dial
	// address).
	SourceReplacements int

	// ConsecutiveFailures is the current consecutive-failure streak for the
	// active source (the number of consecutive retryable failures for the
	// same source since the last meaningful successful page progression).
	ConsecutiveFailures int

	// RetryNotBefore is the time before which the next retry is not eligible
	// (the stored retry-not-before boundary). Zero when no retry is pending.
	RetryNotBefore time.Time

	// PassComplete is true when the baseline inventory pass is complete (a
	// complete pass from the active or replacement source reached its
	// terminal page). A page-budget boundary does NOT set this flag. A
	// completed pass is NOT synchronization completion (see the
	// package-level doc comment).
	PassComplete bool

	// LastError is a short, stable diagnostic string describing the last
	// applicable outcome or error (empty on success).
	LastError string
}

// coordinatorClock is the narrow, injectable clock seam the coordinator uses
// for backoff and pacing delays. The production implementation returns
// time.Now(); a test implementation returns a controllable, deterministic
// time so backoff and pacing behavior can be verified without real sleeps.
type coordinatorClock func() time.Time

// ReconstructionCoordinator is a bounded, caller-driven, resumable bootstrap
// reconstruction coordinator for an already-authorized SYNCING replica
// (Milestone 5B, Stage 3C.2). It composes multiple Stage 3C.1 BootstrapSweep
// invocations into a bounded reconstruction session pinned to a fixed
// authoritative target.
//
// The coordinator is NOT a background worker: the caller invokes Execute
// explicitly, each time for a bounded slice of the reconstruction. It is NOT
// an automatic retry scheduler that runs without a caller, NOT a
// synchronization-completion authority (Stage 3C.3), and NOT a READY
// promotion mechanism (Stage 3D).
//
// Concurrency contract: a single coordinator does not permit overlapping
// Execute invocations. A concurrent Execute call while one is in progress
// is rejected with OutcomeConcurrentExecution (explicit busy-rejection).
// The progress snapshot is safe to inspect concurrently (Snapshot reads
// under a mutex). The progress mutex is NOT held across network requests,
// backoff waits, controller authorization calls, SQLite operations, blocking
// selector calls, or BootstrapSweep.Execute.
//
// Time budget semantics: the total execution budget is enforced through a
// derived context deadline. A blocking dependency that ignores its context
// is not bounded by the coordinator's deadline; the coordinator cannot force
// an uncooperative goroutine to terminate.
type ReconstructionCoordinator struct {
	cfg         ReconstructionCoordinatorConfig
	engine      *Engine
	sel         *lifecycle.BootstrapSourceSelector
	authSource  ReconstructionCoordinatorAuthSource
	localNodeID string
	target      lifecycle.RequestContext
	clock       coordinatorClock

	mu                     sync.Mutex
	activeSweep            *BootstrapSweep
	archivedRecords        BootstrapSweepRecordCounts
	selectionAttempts      int
	sweepExecutions        int
	retryableFailures      int
	sourceReplacements     int
	consecutiveFailures    int
	retryNotBefore         time.Time
	passComplete           bool
	lastError              string
	lastPageFailureOutcome ReconstructionCoordinatorOutcome
	executing              bool
	// permanentlyInvalidated is a latched, terminal state: when true, the
	// coordinator's session is permanently invalidated (a confirmed different
	// cluster or epoch was observed). An invalidated coordinator must never
	// resume even if the original target subsequently appears again. It is
	// set when a target mismatch is confirmed by an actual authorization
	// revalidation (not a selector's OutcomeAuthorizationChanged, which can
	// also represent unavailable authorization).
	permanentlyInvalidated bool
	// terminal is a latched, terminal state: when true, the coordinator's
	// session is stopped due to a nonretryable failure (an integrity
	// failure, a local failure, or an invalid input). A subsequent Execute
	// call must not automatically repeat a failed integrity-sensitive
	// transfer.
	terminal bool
	// terminalOutcome is the actual terminal outcome latched when the
	// coordinator's session was stopped (a LocalFailure must not subsequently
	// become an IntegrityFailure). It is set alongside terminal and is
	// returned by subsequent Execute invocations.
	terminalOutcome ReconstructionCoordinatorOutcome
	// terminalError is the underlying error latched when the coordinator's
	// session was stopped. It is preserved so the actual failure cause is
	// inspectable on subsequent Execute invocations.
	terminalError error
	// exhaustedSource is the canonical identity/dial-address pair of the
	// source that exhausted its retry budget in the most recent failover
	// decision. When set, the coordinator's selection options exclude this
	// candidate so the next selection does not re-select the same exhausted
	// source. It is cleared when a new source completes a pass or when the
	// coordinator is reset.
	exhaustedSource *lifecycle.Candidate
	// zeroProgressExecutions is the number of consecutive sweep executions
	// that made no progress (the same cursor was presented again without any
	// page completion). It is reset when a sweep makes progress.
	zeroProgressExecutions int
	// lastSweepCursor is the cursor of the most recent sweep execution (for
	// zero-progress detection). It is empty when no sweep has been executed.
	lastSweepCursor string
	// traversalRound is the current retry round (1-indexed). Each round
	// traverses the candidate list (bounded by MaxCandidates) and, if no
	// source is found, applies the no-source backoff. After a completed
	// unsuccessful round, the coordinator permits another round that can
	// reconsider recovered sources (the exhausted-source exclusion is
	// cleared).
	traversalRound int
	// roundCompleted is true when the current traversal round has completed
	// (all applicable candidates were attempted and rejected, and the
	// no-source backoff has been applied). When true, the next selection
	// starts a new round (the exhausted-source exclusion is cleared).
	roundCompleted bool
	// lastAttempted is the compact candidate traversal position (the last
	// actually attempted candidate's identity/address pair) from the most
	// recent SelectionResult.LastAttempted. It is independent of the message
	// inventory cursor. It is used for the failover selection's
	// TraversalPosition.
	lastAttempted *lifecycle.TraversalPosition
	// pendingSameSourceRetry is true after a retryable transfer failure with
	// retry budget remaining: the coordinator must re-observe the exact
	// active candidate (SameSourceReobservation + ExactCandidate) before
	// resuming the existing sweep. It is cleared only after a successful
	// authenticated re-observation of the complete active source identity
	// and original target, or upon deliberate abandonment of the sweep
	// following an applicable source failure (confirmed ineligibility or
	// source exhaustion). Discovery unavailability, stale discovery, selector
	// budget exhaustion, and caller cancellation do NOT clear the pending
	// retry requirement.
	pendingSameSourceRetry bool
	// lastSelectedIdentity is the complete source identity (PodIdentity,
	// ExpectedIdentity, DialAddr) of the last successfully selected and
	// accepted source. It is used to compare the previous source against
	// the newly accepted source for replacement accounting (independently
	// of the current exclusion). It is cleared when no source is active.
	lastSelectedIdentity *lifecycle.Candidate
	// noSourceConsecutiveRounds is the number of consecutive unsuccessful
	// source-selection/waiting rounds. It drives the no-source exponential
	// backoff (NoSourceBackoffDelay * 2^(rounds-1), capped at
	// MaxNoSourceBackoffDelay). It is reset to zero after a successful
	// eligible-source selection.
	noSourceConsecutiveRounds int
}

// ReconstructionCoordinatorAuthSource is the narrow interface through which the
// coordinator obtains the current local bootstrap authorization for the
// original target. It is implemented by the production lifecycle controller
// (BootstrapAuthorizationSnapshot) and by test doubles.
type ReconstructionCoordinatorAuthSource interface {
	// BootstrapAuthorizationSnapshot returns the current bootstrap
	// authorization snapshot: the expected RequestContext (the accepted
	// metadata's ClusterID and EpochID), the authorized flag (a bound,
	// epoch-bound SYNCING replica with a fresh, valid, matching observation
	// and a matching durable binding, not stopped), and an error (a
	// snapshot-read error).
	BootstrapAuthorizationSnapshot() (lifecycle.RequestContext, bool, error)
}

// NewReconstructionCoordinator creates a new bootstrap reconstruction
// coordinator. The configuration must be valid; the engine must be non-nil
// (the existing authorized bootstrap engine); the selector must be non-nil
// (the existing authenticated source selector); the authSource must be
// non-nil (the existing authorized bootstrap engine's authorization source,
// used to revalidate the original target before each applicable selection,
// retry, source replacement, or sweep execution); the localNodeID must be
// nonempty (the local replica's canonical identity for self-exclusion in
// sweep construction).
//
// The coordinator's original authoritative target is validated against the
// actual current bootstrap authorization at construction: the target must
// match the current authorization snapshot's cluster/epoch, and the
// authorization must be available (the requester must be a bound, epoch-bound
// SYNCING replica). A mismatch or an unavailable authorization at construction
// is rejected (the coordinator is not created).
//
// The coordinator does NOT create a database binding, does NOT transition
// the lifecycle state, does NOT invoke SetReady or SetSyncingForTest, does
// NOT modify authoritative metadata, and does NOT trigger genesis or
// RECOVERY_REQUIRED.
func NewReconstructionCoordinator(
	cfg ReconstructionCoordinatorConfig,
	engine *Engine,
	sel *lifecycle.BootstrapSourceSelector,
	authSource ReconstructionCoordinatorAuthSource,
	localNodeID string,
) (*ReconstructionCoordinator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if engine == nil {
		return nil, errors.New("coordinator: engine must be non-nil")
	}
	if sel == nil {
		return nil, errors.New("coordinator: selector must be non-nil")
	}
	if authSource == nil {
		return nil, errors.New("coordinator: auth source must be non-nil")
	}
	if localNodeID == "" {
		return nil, errors.New("coordinator: local node ID must be nonempty (trusted local identity for self-exclusion)")
	}

	// Validate the original authoritative target against the actual current
	// bootstrap authorization. The target must match the current authorization
	// snapshot's cluster/epoch, and the authorization must be available.
	reqCtx, authorized, err := authSource.BootstrapAuthorizationSnapshot()
	if err != nil {
		return nil, fmt.Errorf("coordinator: cannot establish current bootstrap authorization: %w", err)
	}
	if !authorized {
		return nil, errors.New("coordinator: requester is not authorized for bootstrap reconstruction (not a bound, epoch-bound SYNCING replica)")
	}
	if reqCtx.ClusterID == "" || reqCtx.EpochID == "" {
		return nil, errors.New("coordinator: current bootstrap authorization returned an empty context (fail-closed)")
	}

	return &ReconstructionCoordinator{
		cfg:            cfg,
		engine:         engine,
		sel:            sel,
		authSource:     authSource,
		localNodeID:    localNodeID,
		target:         reqCtx,
		clock:          time.Now,
		traversalRound: 1,
	}, nil
}

// SetClock sets the injectable clock for the coordinator's backoff and pacing
// delays. The clock must be non-nil and deterministic (a test clock). This
// method is for test use only; the production coordinator uses time.Now.
func (c *ReconstructionCoordinator) SetClock(clock coordinatorClock) {
	if clock == nil {
		return
	}
	c.clock = clock
}

// Execute performs one bounded execution invocation of the coordinator: it
// performs up to cfg.MaxActions coordination actions within the total
// execution budget (the minimum of cfg.TotalExecutionBudget and the caller's
// context deadline) and returns a typed ReconstructionCoordinatorResult
// describing the outcome.
//
// The method is NOT idempotent in the sense of re-executing work: if the
// coordinator is already complete (passComplete is true), Execute returns
// OutcomePassComplete immediately without performing any transfer work or
// double-counting completion. A concurrent Execute invocation (while one is
// in progress) is rejected with OutcomeConcurrentExecution.
//
// The method does NOT:
//   - create a database binding;
//   - relabel binding provenance;
//   - transition lifecycle state;
//   - invoke SetReady, SetSyncingForTest, or any other state transition;
//   - enable ordinary replication, public writes, or bootstrap-source serving;
//   - modify authoritative metadata;
//   - trigger genesis;
//   - trigger RECOVERY_REQUIRED;
//   - delete or reset the database;
//   - create synchronization-completion or promotion authorization.
//
// A completed baseline inventory pass leaves the requester SYNCING (no
// promotion).
func (c *ReconstructionCoordinator) Execute(ctx context.Context) ReconstructionCoordinatorResult {
	// Check the caller context first: a cancelled caller dominates all other
	// outcomes.
	if err := ctx.Err(); err != nil {
		return c.result(CoordinatorOutcomeCancelled, err)
	}

	// Apply the total execution budget as a derived context deadline. The
	// caller's context is the sole authority for the OutcomeCancelled
	// outcome; the coordinator-owned derived context is the sole authority
	// for the OutcomeDeadlineExhausted outcome.
	callerCtx := ctx
	execCtx, cancel := context.WithTimeout(callerCtx, c.cfg.TotalExecutionBudget)
	defer cancel()

	// terminal returns the appropriate terminal outcome for the current
	// context state, or a zero-value ReconstructionCoordinatorResult
	// (Outcome is the zero value, which is OutcomePassComplete but is not a
	// valid "continue" sentinel) when the coordinator may continue. The
	// caller context is checked before the coordinator-owned deadline so
	// that a simultaneous caller cancellation is reported as cancelled
	// rather than budget-exhausted.
	terminal := func() (ReconstructionCoordinatorResult, bool) {
		if err := callerCtx.Err(); err != nil {
			return c.result(CoordinatorOutcomeCancelled, err), true
		}
		if err := execCtx.Err(); err != nil {
			return c.result(CoordinatorOutcomeDeadlineExhausted, err), true
		}
		return ReconstructionCoordinatorResult{}, false
	}

	// Check for terminal and invalidated state (latched; no work performed).
	// The terminal outcome and underlying error are preserved: a latched
	// LocalFailure must not subsequently become IntegrityFailure.
	c.mu.Lock()
	if c.permanentlyInvalidated {
		c.mu.Unlock()
		return c.result(CoordinatorOutcomeTargetInvalidated, errors.New("coordinator: permanently invalidated (a different cluster or epoch was confirmed; the session cannot resume)"))
	}
	if c.terminal {
		terminalOutcome := c.terminalOutcome
		terminalError := c.terminalError
		// If terminalOutcome is the zero value (CoordinatorOutcomePassComplete),
		// fall back to CoordinatorOutcomeIntegrityFailure (the historical
		// terminal outcome for a nonretryable failure). This preserves
		// backwards compatibility for test doubles that set terminal=true
		// without setting terminalOutcome.
		if terminalOutcome == 0 {
			terminalOutcome = CoordinatorOutcomeIntegrityFailure
			terminalError = errors.New("coordinator: terminal (a nonretryable integrity or local failure was latched; the session cannot resume)")
		}
		c.mu.Unlock()
		return c.result(terminalOutcome, terminalError)
	}
	c.mu.Unlock()

	// Check for concurrent execution and the completed-session path (explicit
	// busy-rejection contract). The completed-session revalidation executes
	// under the same concurrency and derived execution-budget contract as
	// ordinary execution: a concurrent call is rejected, and a context
	// cancellation or deadline is reported via the terminal() check.
	c.mu.Lock()
	if c.executing {
		c.mu.Unlock()
		return c.result(CoordinatorOutcomeConcurrentExecution, errors.New("coordinator: a concurrent Execute invocation is already in progress"))
	}
	if c.passComplete {
		// Idempotent: a completed coordinator does not repeat transfer work.
		// Revalidate the current local authority before presenting the
		// completion as currently applicable to the original target (the
		// completed pass is historical; it must not become a reusable
		// authorization token). The revalidation uses the derived execution
		// budget context (execCtx) so the caller context and the
		// coordinator-owned deadline are checked consistently, and the
		// concurrency guard (executing) is set for the duration of the
		// revalidation.
		c.executing = true
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			c.executing = false
			c.mu.Unlock()
		}()
		reqCtx, authorized, err := c.revalidateAuthority(execCtx)
		if err != nil {
			if term, done := terminal(); done {
				return term
			}
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, err)
		}
		if !authorized {
			if term, done := terminal(); done {
				return term
			}
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, errors.New("coordinator: requester is no longer authorized (the completed pass is historical; it does not authorize a re-execution)"))
		}
		if reqCtx.ClusterID != c.target.ClusterID || reqCtx.EpochID != c.target.EpochID {
			// A different target confirmed after completion: permanently
			// invalidate (a completed pass must not be re-presented under a
			// different target).
			c.mu.Lock()
			c.permanentlyInvalidated = true
			c.mu.Unlock()
			return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf("coordinator: current authorization %s/%s does not match original target %s/%s (a completed pass cannot be re-presented under a different target)", reqCtx.ClusterID, reqCtx.EpochID, c.target.ClusterID, c.target.EpochID))
		}
		return c.result(CoordinatorOutcomePassComplete, nil)
	}
	c.executing = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.executing = false
		c.mu.Unlock()
	}()

	actions := 0
	for actions < c.cfg.MaxActions {
		if term, done := terminal(); done {
			return term
		}

		// Revalidate the original target against the current authorization
		// snapshot before each applicable selection, retry, source
		// replacement, or sweep execution. A concurrent epoch change or
		// revocation invalidates or suspends the session.
		reqCtx, authorized, err := c.revalidateAuthority(execCtx)
		if err != nil {
			if term, done := terminal(); done {
				return term
			}
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, err)
		}
		if !authorized {
			if term, done := terminal(); done {
				return term
			}
			// Suspend: no remote failover, no count against remote source
			// health.
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, errors.New("coordinator: requester is not authorized for bootstrap reconstruction"))
		}
		if reqCtx.ClusterID != c.target.ClusterID || reqCtx.EpochID != c.target.EpochID {
			if term, done := terminal(); done {
				return term
			}
			// Invalidate: a confirmed different cluster or epoch. The
			// session is permanently invalidated (latched; no retargeting,
			// no reusing the cursor or baseline-completion result).
			c.mu.Lock()
			c.permanentlyInvalidated = true
			c.mu.Unlock()
			return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf("coordinator: current authorization %s/%s does not match original target %s/%s", reqCtx.ClusterID, reqCtx.EpochID, c.target.ClusterID, c.target.EpochID))
		}

		// Check for a pending retry-not-before boundary. If the current time
		// is before the retry-not-before boundary, the coordinator is
		// waiting for retry eligibility (no transfer work performed).
		now := c.clock()
		if !c.retryNotBefore.IsZero() && now.Before(c.retryNotBefore) {
			// Waiting for retry eligibility.
			return c.result(CoordinatorOutcomeWaitingForRetry, nil)
		}

		// Check for a pending same-source re-observation. After a retryable
		// transfer failure with retry budget remaining, the coordinator must
		// re-observe the exact active candidate (SameSourceReobservation +
		// ExactCandidate) before resuming the existing sweep. The retry-not-
		// before boundary was checked above and is satisfied.
		c.mu.Lock()
		pendingRetry := c.pendingSameSourceRetry
		c.mu.Unlock()

		if pendingRetry {
			// Perform the same-source re-observation. This is a distinct
			// coordination action from the sweep execution that follows.
			_, reobOutcome, reobActions, reobErr := c.performSameSourceReobservation(execCtx, callerCtx, actions)
			actions = reobActions
			// reobOutcome == 0 means "continue the loop" (a confirmed
			// ineligibility that archived the active sweep and set
			// activeSweep to nil; the next iteration performs a failover
			// selection, or a successful same-source re-observation that
			// should proceed to sweep execution). Any non-zero value is a
			// return from Execute.
			if reobOutcome != 0 {
				return c.result(reobOutcome, reobErr)
			}
		}

		// Determine the active sweep. If there is no active sweep, perform a
		// source selection (a failover or a first selection).
		var activeSweep *BootstrapSweep
		c.mu.Lock()
		activeSweep = c.activeSweep
		c.mu.Unlock()

		if activeSweep == nil {
			// No active sweep: perform a source selection. The coordinator
			// uses selection options derived from its state (exclude the
			// last exhausted source if one is set, continue the traversal
			// position if one is set).
			selResult := c.performSelection(execCtx)
			c.mu.Lock()
			c.selectionAttempts++
			c.mu.Unlock()
			actions++

			// Revalidate the original target against the actual current
			// local authorization AFTER the selection and BEFORE branching
			// on the outcome (the selection may have observed a target
			// change that the selector did not flag). An authorization check
			// before the selection cannot establish authority after it. A
			// cancelled or expired execution must not initiate failover; a
			// temporary authorization loss suspends without abandoning the
			// sweep or counting a remote failure; a confirmed different
			// target permanently invalidates.
			if res, done := c.revalidateAfterSelection(execCtx, callerCtx, "after selection"); done {
				return res
			}

			if selResult.Outcome != lifecycle.OutcomeSelected {
				// No eligible source or a waiting outcome: apply bounded
				// backoff and return the appropriate waiting outcome.
				c.handleSelectionWaiting(selResult.Outcome, selResult)
				if term, done := terminal(); done {
					return term
				}
				return c.result(c.selectionWaitingOutcome(selResult.Outcome), nil)
			}

			// A source was selected: construct a new sweep (a new sweep begins
			// with an empty exclusive cursor). The sweep's identity must
			// contain the original coordinator target.
			if selResult.Target.ClusterID != c.target.ClusterID || selResult.Target.EpochID != c.target.EpochID {
				// The selection's target does not match the original
				// coordinator target: this is a silent retargeting. The
				// session is permanently invalidated.
				c.mu.Lock()
				c.permanentlyInvalidated = true
				c.mu.Unlock()
				return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf("coordinator: selection target %s/%s does not match original target %s/%s (silent retargeting prevented)", selResult.Target.ClusterID, selResult.Target.EpochID, c.target.ClusterID, c.target.EpochID))
			}

			sweep, err := NewBootstrapSweep(c.cfg.SweepConfig, &selResult, c.engine, c.localNodeID)
			if err != nil {
				// Invalid input or a malformed selection result: stop safely.
				c.mu.Lock()
				c.terminal = true
				c.terminalOutcome = CoordinatorOutcomeInvalidInput
				c.terminalError = err
				c.mu.Unlock()
				return c.result(CoordinatorOutcomeInvalidInput, err)
			}
			c.mu.Lock()
			// Count a source replacement ONLY when the newly accepted source
			// is a different complete source identity from the previously
			// selected and accepted source. Selecting the same recovered
			// source in a later round must NOT increment SourceReplacements.
			// A different normalized address for the same PodID IS a
			// replacement. The comparison uses lastSelectedIdentity (the
			// previously accepted source's identity), independently of the
			// current exclusion (exhaustedSource may have been cleared at a
			// round boundary).
			newID := &lifecycle.Candidate{
				PodIdentity:      sweep.identity.SourcePodID,
				DialAddr:         sweep.identity.DialAddr,
				ExpectedIdentity: sweep.identity.ExpectedIdentity,
			}
			if c.lastSelectedIdentity != nil {
				if c.lastSelectedIdentity.PodIdentity != newID.PodIdentity ||
					c.lastSelectedIdentity.DialAddr != newID.DialAddr ||
					c.lastSelectedIdentity.ExpectedIdentity != newID.ExpectedIdentity {
					c.sourceReplacements++
				}
			}
			c.lastSelectedIdentity = newID
			c.activeSweep = sweep
			// A new source was selected (whether a first selection or a
			// failover): clear the exhausted source so the next selection
			// (if this new source also fails) does not re-exclude the old
			// exhausted source. Reset the no-source streak (a successful
			// eligible-source selection resets it).
			c.exhaustedSource = nil
			c.roundCompleted = false
			c.noSourceConsecutiveRounds = 0
			// Record traversal progress: the selected candidate's position
			// is the last attempted position. This preserves appropriate
			// traversal progress so repeatedly transfer-failing early
			// candidates cannot indefinitely starve later candidates.
			if selResult.LastAttempted != nil {
				pos := *selResult.LastAttempted
				c.lastAttempted = &pos
			}
			c.mu.Unlock()
			// The sweep construction is NOT counted as a coordination action
			// (it is an in-memory operation; the sweep's first Execute
			// invocation is counted).

			// The action budget is enforced after each coordination action.
			// The selection was one action; if no budget remains, the
			// selected sweep is retained for the next invocation (no
			// inventory or message-fetch requests are made in this
			// invocation). The next invocation resumes the retained sweep
			// without another selection.
			if actions >= c.cfg.MaxActions {
				if term, done := terminal(); done {
					return term
				}
				return c.result(CoordinatorOutcomeActionBudgetExhausted, nil)
			}
		}

		// Execute the active sweep. When a new sweep was constructed in the
		// selection branch above, use the new sweep variable (the
		// activeSweep local was read before the selection and is stale).
		sweepToExecute := activeSweep
		c.mu.Lock()
		if c.activeSweep != nil && c.activeSweep != activeSweep {
			sweepToExecute = c.activeSweep
		}
		c.mu.Unlock()

		// Revalidate the original target against the actual current
		// authorization snapshot BEFORE executing the sweep (a revocation or
		// epoch change that linearized after the selection but before the
		// sweep execution must invalidate or suspend the session).
		reqCtx3, authorized3, err3 := c.revalidateAuthority(execCtx)
		if err3 != nil {
			if term, done := terminal(); done {
				return term
			}
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, err3)
		}
		if !authorized3 {
			if term, done := terminal(); done {
				return term
			}
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, errors.New("coordinator: requester is not authorized before sweep execution"))
		}
		if reqCtx3.ClusterID != c.target.ClusterID || reqCtx3.EpochID != c.target.EpochID {
			if term, done := terminal(); done {
				return term
			}
			c.mu.Lock()
			c.permanentlyInvalidated = true
			c.mu.Unlock()
			return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf("coordinator: current authorization %s/%s does not match original target %s/%s (before sweep execution)", reqCtx3.ClusterID, reqCtx3.EpochID, c.target.ClusterID, c.target.EpochID))
		}

		// Capture the before-sweep progress for zero-progress detection.
		beforeSweep := sweepToExecute.Snapshot()
		sweepResult := sweepToExecute.Execute(execCtx)
		c.mu.Lock()
		c.sweepExecutions++
		c.mu.Unlock()
		actions++

		// Compare the actual before/after sweep progress for every execution
		// outcome. Meaningful successful page progression (the cursor advanced
		// or pages completed increased) resets the consecutive source failure
		// streak. This is applied for every outcome so that a sweep that
		// completed pages and then encountered a retryable failure has its
		// streak reset to one (the new failure on a progressed page).
		afterSweep := sweepToExecute.Snapshot()
		if afterSweep.Cursor != beforeSweep.Cursor || afterSweep.PagesCompleted > beforeSweep.PagesCompleted {
			c.mu.Lock()
			c.consecutiveFailures = 0
			c.zeroProgressExecutions = 0
			c.mu.Unlock()
		}

		// Handle the sweep outcome.
		switch sweepResult.Outcome {
		case OutcomePassComplete:
			// The baseline inventory pass is complete. Clear the last
			// exhausted source (the pass succeeded; no exclusion needed).
			c.mu.Lock()
			c.passComplete = true
			c.lastError = ""
			c.exhaustedSource = nil
			c.consecutiveFailures = 0
			c.zeroProgressExecutions = 0
			c.mu.Unlock()
			// Revalidate the original target after historical pass
			// completion (the completed pass is historical; it must not
			// become a reusable authorization token).
			reqCtx4, authorized4, err4 := c.revalidateAuthority(execCtx)
			if err4 != nil {
				if term, done := terminal(); done {
					return term
				}
				return c.result(CoordinatorOutcomeAuthorizationUnavailable, err4)
			}
			if !authorized4 {
				if term, done := terminal(); done {
					return term
				}
				return c.result(CoordinatorOutcomeAuthorizationUnavailable, errors.New("coordinator: requester is not authorized after pass completion"))
			}
			if reqCtx4.ClusterID != c.target.ClusterID || reqCtx4.EpochID != c.target.EpochID {
				c.mu.Lock()
				c.permanentlyInvalidated = true
				c.mu.Unlock()
				return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf("coordinator: current authorization %s/%s does not match original target %s/%s (after pass completion)", reqCtx4.ClusterID, reqCtx4.EpochID, c.target.ClusterID, c.target.EpochID))
			}
			return c.result(CoordinatorOutcomePassComplete, nil)

		case OutcomePageFailed:
			// Classify the actual typed failure from the sweep's result and
			// apply the coordinator's retry / failover / suspend policy.
			//
			// The sweep's BootstrapSweepResult.Error carries the underlying
			// failure. The coordinator wraps it in a minimal
			// BootstrapPageResult for classification (the sweep does not
			// retain the full BootstrapPageResult; only the error and the
			// progress are exposed).
			pageResult := &BootstrapPageResult{Error: sweepResult.Error}
			failure := BootstrapClassifyPageFailure(pageResult)
			_ = c.handlePageFailure(failure, sweepToExecute, beforeSweep)
			c.mu.Lock()
			lastOutcome := c.lastPageFailureOutcome
			c.lastPageFailureOutcome = 0 // reset for the next round
			// Preserve the underlying error and the actual terminal outcome
			// (a latched LocalFailure must not subsequently become
			// IntegrityFailure).
			if c.terminal {
				c.terminalOutcome = lastOutcome
				c.terminalError = sweepResult.Error
			}
			c.mu.Unlock()
			if lastOutcome != 0 {
				return c.result(lastOutcome, sweepResult.Error)
			}
			// Continue the loop (a retryable failure with remaining budget
			// that was handled by setting the retry-not-before boundary;
			// the next iteration will observe the waiting-for-retry
			// condition).

		case OutcomePageBudgetExhausted, OutcomeExecutionBudgetExhausted:
			// Normal continuation: the sweep's progress is preserved; the
			// coordinator yields (the remaining action budget or deadline
			// is exhausted, or the sweep's own budget is exhausted).
			if term, done := terminal(); done {
				return term
			}
			// Apply bounded pacing for repeated sweep-budget exhaustion
			// without progress (the same cursor is presented again without
			// any page completion; this prevents an unpaced zero-progress
			// loop).
			c.mu.Lock()
			if afterSweep.Cursor == beforeSweep.Cursor && afterSweep.PagesCompleted == beforeSweep.PagesCompleted {
				c.zeroProgressExecutions++
				if c.zeroProgressExecutions >= 2 {
					now := c.clock()
					c.retryNotBefore = now.Add(c.cfg.ZeroProgressPacingDelay)
				}
			} else {
				c.zeroProgressExecutions = 0
			}
			c.lastSweepCursor = afterSweep.Cursor
			c.mu.Unlock()
			// Check the action budget: if actions == MaxActions, yield.
			if actions >= c.cfg.MaxActions {
				return c.result(CoordinatorOutcomeActionBudgetExhausted, nil)
			}
			// The sweep's budget is exhausted (not the coordinator's): yield
			// (the caller may re-invoke to continue). The coordinator's
			// context is still live (the caller has not cancelled and the
			// coordinator-owned deadline has not expired), so this is NOT a
			// DeadlineExhausted outcome.
			return c.result(CoordinatorOutcomeActionBudgetExhausted, nil)

		case OutcomeAuthorizationUnavailable:
			// Suspend: no source failover.
			return c.result(CoordinatorOutcomeAuthorizationUnavailable, sweepResult.Error)

		case OutcomeAuthorizationChanged:
			// Revalidate the original target against the actual current
			// authorization snapshot (the selector's OutcomeAuthorizationChanged
			// can represent unavailable authorization, not just an explicit
			// different epoch; revalidate actual authority before deciding
			// which coordinator outcome applies).
			reqCtx5, authorized5, err5 := c.revalidateAuthority(execCtx)
			if err5 != nil {
				if term, done := terminal(); done {
					return term
				}
				return c.result(CoordinatorOutcomeAuthorizationUnavailable, err5)
			}
			if !authorized5 {
				// A temporary authorization unavailability: a resumable
				// suspension, not a permanent target invalidation.
				return c.result(CoordinatorOutcomeAuthorizationUnavailable, sweepResult.Error)
			}
			if reqCtx5.ClusterID != c.target.ClusterID || reqCtx5.EpochID != c.target.EpochID {
				// A confirmed different cluster or epoch: permanently
				// invalidate.
				c.mu.Lock()
				c.permanentlyInvalidated = true
				c.mu.Unlock()
				return c.result(CoordinatorOutcomeTargetInvalidated, sweepResult.Error)
			}
			// The target still matches (a transient condition): continue.
			if term, done := terminal(); done {
				return term
			}
			if actions >= c.cfg.MaxActions {
				return c.result(CoordinatorOutcomeActionBudgetExhausted, nil)
			}

		case OutcomeCancelled:
			// Distinguish caller cancellation from coordinator-owned deadline.
			// The sweep's OutcomeCancelled is reported when the sweep's caller
			// context (the coordinator's execCtx) was cancelled or the
			// caller's deadline expired. If the caller context (ctx) is still
			// live, the cancellation was from the coordinator-owned deadline
			// (a budget exhaustion, not a caller cancellation).
			if err := ctx.Err(); err != nil {
				return c.result(CoordinatorOutcomeCancelled, sweepResult.Error)
			}
			// The caller context is live; the sweep was cancelled because the
			// coordinator-owned deadline expired. This is a budget exhaustion,
			// not a caller cancellation.
			return c.result(CoordinatorOutcomeDeadlineExhausted, sweepResult.Error)

		case OutcomeInvalidInput:
			// Stop safely: do not retry invalid configuration.
			c.mu.Lock()
			c.terminal = true
			c.terminalOutcome = CoordinatorOutcomeInvalidInput
			c.terminalError = sweepResult.Error
			c.mu.Unlock()
			return c.result(CoordinatorOutcomeInvalidInput, sweepResult.Error)

		case OutcomeConcurrentExecution:
			// Treat it as an internal concurrency failure: do not start
			// another sweep to bypass the existing execution.
			return c.result(CoordinatorOutcomeConcurrentExecution, sweepResult.Error)

		default:
			// Unknown future enum value: fail safely.
			c.mu.Lock()
			c.terminal = true
			c.terminalOutcome = CoordinatorOutcomeLocalFailure
			c.terminalError = fmt.Errorf("coordinator: unknown sweep outcome %s", sweepResult.Outcome)
			c.mu.Unlock()
			return c.result(CoordinatorOutcomeLocalFailure, fmt.Errorf("coordinator: unknown sweep outcome %s", sweepResult.Outcome))
		}
	}

	// Action budget exhausted with more work remaining.
	return c.result(CoordinatorOutcomeActionBudgetExhausted, nil)
}

// revalidateAuthority revalidates the original target against the actual
// current bootstrap authorization snapshot (the auth source's
// BootstrapAuthorizationSnapshot). It does NOT hold the coordinator's
// progress mutex across the authorization call (the authorization call may
// acquire the controller's read locks).
func (c *ReconstructionCoordinator) revalidateAuthority(ctx context.Context) (lifecycle.RequestContext, bool, error) {
	if err := ctx.Err(); err != nil {
		return lifecycle.RequestContext{}, false, err
	}
	reqCtx, authorized, err := c.authSource.BootstrapAuthorizationSnapshot()
	// Check the context again after the authorization operation returns: a
	// caller cancellation or coordinator deadline that expired during the
	// authorization call must be reported as a terminal condition, not
	// silently ignored. This applies when the authorization succeeds (the
	// snapshot was valid at the moment it was read, but the caller is no
	// longer authorized to continue) and when it fails (the context error
	// dominates the classification).
	if ctxErr := ctx.Err(); ctxErr != nil {
		return reqCtx, authorized, ctxErr
	}
	return reqCtx, authorized, err
}

// revalidateAfterSelection revalidates the original coordinator target against
// the actual current local authorization AFTER a selection (or re-observation)
// outcome has been returned, and returns the appropriate coordinator outcome.
// It is the single, shared post-selection authority check.
//
// An authorization check performed BEFORE a selection cannot establish local
// authority AFTER it: the current authorization may have changed while the
// selector was in progress (a concurrent epoch change, revocation, or
// snapshot-read error). This helper therefore re-reads the actual local
// authority and distinguishes:
//
//   - a cancelled or expired execution (the caller context or the
//     coordinator-owned derived context is done): returned so the caller does
//     NOT initiate failover;
//   - a temporary local authorization unavailability (authorized is false or
//     a snapshot-read error): a resumable suspension that preserves the active
//     sweep, the pending same-source retry, and all source/traversal state
//     (no remote failure is counted, the sweep is not abandoned);
//   - a confirmed different target (the current authorization's cluster or
//     epoch differs from the original target): a permanent, latched
//     invalidation.
//
// It does NOT classify a selector OutcomeAuthorizationChanged as permanent
// invalidation: the actual authority is revalidated, and only a confirmed
// different target latches the invalidation.
//
// It returns a (zero-value) result with done=false when the original target
// is still valid, in which case the caller continues.
func (c *ReconstructionCoordinator) revalidateAfterSelection(
	execCtx, callerCtx context.Context,
	suffix string,
) (ReconstructionCoordinatorResult, bool) {
	// A cancelled or expired execution must not initiate failover: return the
	// terminal context outcome without mutating source, exclusion,
	// traversal-round, backoff, or replacement state.
	if err := callerCtx.Err(); err != nil {
		return c.result(CoordinatorOutcomeCancelled, err), true
	}
	if err := execCtx.Err(); err != nil {
		return c.result(CoordinatorOutcomeDeadlineExhausted, err), true
	}

	// Revalidate the actual current local authority for the original
	// coordinator target.
	reqCtx, authorized, err := c.revalidateAuthority(execCtx)
	// A cancellation or deadline that occurs during the authorization
	// operation must dominate its result: the context outcome takes
	// precedence over the authorization outcome.
	if err := callerCtx.Err(); err != nil {
		return c.result(CoordinatorOutcomeCancelled, err), true
	}
	if err := execCtx.Err(); err != nil {
		return c.result(CoordinatorOutcomeDeadlineExhausted, err), true
	}
	if err != nil {
		// A snapshot-read error (not a context error) is a temporary local
		// authorization unavailability: suspend without abandoning the
		// active sweep or counting a remote failure (resumable on the next
		// invocation).
		return c.result(CoordinatorOutcomeAuthorizationUnavailable, err), true
	}
	if !authorized {
		// Temporary authorization loss: suspend. The active sweep, the
		// pending same-source retry, and the source/traversal state are
		// preserved; no remote source failure is counted.
		return c.result(CoordinatorOutcomeAuthorizationUnavailable,
			fmt.Errorf("coordinator: requester is not authorized %s", suffix)), true
	}
	if reqCtx.ClusterID != c.target.ClusterID || reqCtx.EpochID != c.target.EpochID {
		// A confirmed different target: permanently invalidate (latched; no
		// resume even if the original target appears again).
		c.mu.Lock()
		c.permanentlyInvalidated = true
		c.mu.Unlock()
		return c.result(CoordinatorOutcomeTargetInvalidated, fmt.Errorf(
			"coordinator: current authorization %s/%s does not match original target %s/%s %s",
			reqCtx.ClusterID, reqCtx.EpochID, c.target.ClusterID, c.target.EpochID, suffix)), true
	}
	// The original target is still valid: continue.
	return ReconstructionCoordinatorResult{}, false
}

// performSameSourceReobservation performs the same-source authenticated
// re-observation before retrying a failed transfer. It re-observes the exact
// active candidate through the production selector (SameSourceReobservation
// + ExactCandidate) and, on success, revalidates local authorization and
// checks the candidate identity against the active sweep.
//
// It returns:
//   - selResult: the SelectionResult (used only for diagnostics; the caller
//     ignores it when the outcome is 0).
//   - outcome: a coordinator outcome to return from Execute (0 when the
//     caller should continue the loop: a confirmed source ineligibility
//     archived the active sweep and set it to nil, so the next iteration
//     performs a failover selection).
//   - actions: the updated action count (the re-observation counts as one
//     coordination action; a source replacement's sweep construction does
//     NOT add an additional action).
//   - err: an optional error for the outcome.
func (c *ReconstructionCoordinator) performSameSourceReobservation(ctx context.Context, callerCtx context.Context, actions int) (*lifecycle.SelectionResult, ReconstructionCoordinatorOutcome, int, error) {
	terminal := func() (ReconstructionCoordinatorOutcome, error, bool) {
		if err := callerCtx.Err(); err != nil {
			return CoordinatorOutcomeCancelled, err, true
		}
		if err := ctx.Err(); err != nil {
			return CoordinatorOutcomeDeadlineExhausted, err, true
		}
		return 0, nil, false
	}

	selResult := c.performSelection(ctx)
	c.mu.Lock()
	c.selectionAttempts++
	c.mu.Unlock()
	actions++

	// Revalidate the original target against the actual current local
	// authorization AFTER the re-observation and BEFORE branching on the
	// outcome (the selector may have observed a target change that it did
	// not flag). An authorization check before the re-observation cannot
	// establish authority after it. A cancelled or expired execution must
	// not initiate failover; a temporary authorization loss suspends without
	// abandoning the active sweep or counting a remote failure; a confirmed
	// different target permanently invalidates.
	if res, done := c.revalidateAfterSelection(ctx, callerCtx, "after same-source re-observation"); done {
		return &selResult, res.Outcome, actions, res.Error
	}

	// Record the selector's LastAttempted for future traversal continuity
	// (applied for all outcomes; independent of the message inventory cursor).
	if selResult.LastAttempted != nil {
		pos := *selResult.LastAttempted
		c.mu.Lock()
		c.lastAttempted = &pos
		c.mu.Unlock()
	}

	if selResult.Outcome != lifecycle.OutcomeSelected {
		// The source is confirmed absent or ineligible, or a transient
		// condition occurred. A discovery or selection deadline alone must
		// NOT be treated as confirmed source ineligibility.
		if selResult.Outcome == lifecycle.OutcomeMembershipChanged ||
			selResult.Outcome == lifecycle.OutcomeNoEligibleSource {
			// Confirmed source ineligibility: archive the active sweep and
			// proceed to alternative selection. The active sweep's cumulative
			// counters are archived exactly once. Abandoning a sweep is NOT
			// a source replacement (a replacement is counted only when a new
			// sweep is successfully constructed and accepted for a different
			// complete source identity).
			c.archiveActiveSweep()
			// Clear the pending retry and reset the old source's
			// source-specific streak and zero-progress pacing state: the
			// coordinator is deliberately abandoning this source. The
			// lastSelectedIdentity is PRESERVED so the next successful
			// selection can determine whether an actual replacement occurred.
			// Abandoning a sweep is NOT a source replacement (a replacement is
			// counted only when a new sweep is successfully constructed and
			// accepted for a different complete source identity).
			c.mu.Lock()
			c.pendingSameSourceRetry = false
			c.consecutiveFailures = 0
			c.zeroProgressExecutions = 0
			c.mu.Unlock()
			// Check the action budget before performing an alternative
			// selection in the same invocation. The re-observation consumed
			// one action; if no budget remains, yield with
			// ActionBudgetExhausted (the next invocation resumes the
			// alternative selection).
			if actions >= c.cfg.MaxActions {
				return &selResult, CoordinatorOutcomeActionBudgetExhausted, actions, nil
			}
			// Continue the loop (activeSweep is now nil; the next iteration
			// performs a failover selection). Return outcome 0.
			return &selResult, 0, actions, nil
		}
		// A transient condition (not confirmed source ineligibility): retain
		// the active sweep, keep the pending retry set, and yield. The
		// caller may re-invoke to retry the same-source re-observation.
		c.handleSelectionWaiting(selResult.Outcome, selResult)
		if out, err, done := terminal(); done {
			return &selResult, out, actions, err
		}
		// pendingSameSourceRetry remains set: the next invocation must
		// re-observe again before issuing any transfer request.
		return &selResult, c.selectionWaitingOutcome(selResult.Outcome), actions, nil
	}

	// The re-observation succeeded. Validate the selection result against
	// the original coordinator target and the active sweep's identity.
	if selResult.Candidate == nil {
		// Defensive: OutcomeSelected without a candidate is impossible.
		c.mu.Lock()
		c.terminal = true
		c.terminalOutcome = CoordinatorOutcomeInvalidInput
		c.terminalError = errors.New("coordinator: selection returned OutcomeSelected with nil candidate")
		c.mu.Unlock()
		return &selResult, CoordinatorOutcomeInvalidInput, actions, errors.New("coordinator: selection returned OutcomeSelected with nil candidate")
	}

	// Validate SelectionResult.Target against the original coordinator target
	// (a silent retargeting is prevented).
	if selResult.Target.ClusterID != c.target.ClusterID || selResult.Target.EpochID != c.target.EpochID {
		c.mu.Lock()
		c.permanentlyInvalidated = true
		c.mu.Unlock()
		return &selResult, CoordinatorOutcomeTargetInvalidated, actions, fmt.Errorf("coordinator: re-observation target %s/%s does not match original target %s/%s", selResult.Target.ClusterID, selResult.Target.EpochID, c.target.ClusterID, c.target.EpochID)
	}

	c.mu.Lock()
	activeSweep := c.activeSweep
	// Compare ALL identity fields (including ExpectedIdentity) between the
	// selected candidate and the active sweep's identity.
	isSameSource := activeSweep != nil &&
		selResult.Candidate.PodIdentity == activeSweep.identity.SourcePodID &&
		selResult.Candidate.DialAddr == activeSweep.identity.DialAddr &&
		selResult.Candidate.ExpectedIdentity == activeSweep.identity.ExpectedIdentity
	if isSameSource {
		// Same complete identity and original target: resume the existing
		// sweep. No source replacement; the cursor is preserved. The
		// active candidate's traversal position (lastAttempted, recorded
		// from SelectionResult.LastAttempted above) is PRESERVED: it is
		// needed if this source later exhausts its retry budget and a
		// failover selection must continue from after this candidate
		// rather than returning to earlier exhausted candidates within the
		// same traversal round.
		c.pendingSameSourceRetry = false
		c.noSourceConsecutiveRounds = 0
		c.mu.Unlock()
		// The re-observation was one action; if no budget remains, the
		// existing sweep is retained for the next invocation.
		if actions >= c.cfg.MaxActions {
			return &selResult, CoordinatorOutcomeActionBudgetExhausted, actions, nil
		}
		// Continue to execute the existing sweep (the Execute loop's
		// activeSweep != nil path picks it up).
		return &selResult, 0, actions, nil
	}

	// A different complete source identity (same PodID but a different dial
	// address, or a different PodID or ExpectedIdentity): construct a fresh
	// sweep with an empty cursor. The abandoned sweep's cumulative counters
	// are archived exactly once. Previously installed records are preserved.
	oldSnap := activeSweep.Snapshot()
	c.archivedRecords.addSweep(&oldSnap.Records)
	// Clear the pending retry: the sweep is being replaced.
	c.pendingSameSourceRetry = false
	c.activeSweep = nil
	c.noSourceConsecutiveRounds = 0
	// Reset the source-specific streak (the previous source's streak is NOT
	// transferred to a new source) and clear the last accepted identity
	// (it was replaced by a different complete source identity).
	c.consecutiveFailures = 0
	c.lastSelectedIdentity = nil
	c.mu.Unlock()

	// Construct the new sweep from the re-observation result. The new sweep
	// begins with an empty cursor (a fresh sweep). The replacement is
	// counted ONLY after the new sweep is successfully constructed and
	// accepted for a different complete source identity; a construction
	// failure does not increment replacement accounting.
	sweep, err2 := NewBootstrapSweep(c.cfg.SweepConfig, &selResult, c.engine, c.localNodeID)
	if err2 != nil {
		c.mu.Lock()
		c.terminal = true
		c.terminalOutcome = CoordinatorOutcomeInvalidInput
		c.terminalError = err2
		c.mu.Unlock()
		return &selResult, CoordinatorOutcomeInvalidInput, actions, err2
	}
	c.mu.Lock()
	// A different complete source identity was successfully constructed and
	// accepted: count a source replacement.
	c.sourceReplacements++
	c.activeSweep = sweep
	c.lastSelectedIdentity = &lifecycle.Candidate{
		PodIdentity:      sweep.identity.SourcePodID,
		DialAddr:         sweep.identity.DialAddr,
		ExpectedIdentity: sweep.identity.ExpectedIdentity,
	}
	c.exhaustedSource = nil
	c.roundCompleted = false
	c.mu.Unlock()
	// The re-observation was one action; if no budget remains, the new sweep
	// is retained for the next invocation (no transfer work in this
	// invocation).
	if actions >= c.cfg.MaxActions {
		return &selResult, CoordinatorOutcomeActionBudgetExhausted, actions, nil
	}
	// Continue to execute the new sweep (the Execute loop's activeSweep
	// != nil path picks it up).
	return &selResult, 0, actions, nil
}

// archiveActiveSweep archives the active sweep's cumulative counters exactly
// once and sets the active sweep to nil. The abandoned sweep's records are
// preserved in the aggregate accounting; installed records are unaffected.
func (c *ReconstructionCoordinator) archiveActiveSweep() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeSweep != nil {
		snap := c.activeSweep.Snapshot()
		c.archivedRecords.addSweep(&snap.Records)
		c.activeSweep = nil
	}
}

// performSelection performs a source selection using the production selector.
// It has three modes, determined by the coordinator's state:
//
//   - Same-source re-observation (pendingSameSourceRetry is true and
//     activeSweep != nil): the selector is restricted to the exact active
//     candidate (SameSourceReobservation + ExactCandidate). This is invoked
//     after a retryable transfer failure with retry budget remaining, to
//     re-observe the source before retrying the transfer.
//   - Failover (activeSweep == nil and exhaustedSource is set and
//     roundCompleted is false): the selector excludes the exhausted candidate
//     (ExcludeCandidate) and continues from the traversal position
//     (TraversalPosition, the last actually attempted candidate's
//     identity/address pair from SelectionResult.LastAttempted).
//   - New round or first selection (activeSweep == nil and
//     roundCompleted is true or exhaustedSource is nil): no options
//     (a full candidate list; the exhausted-source exclusion is cleared at
//     the round boundary so a recovered sole source can be reconsidered).
//
// The selection's target must match the original coordinator target (a
// silent retargeting is prevented). The caller-supplied ExpectedIdentity is
// NEVER permitted to override the certificate identity derived from trusted
// membership and the selector configuration.
func (c *ReconstructionCoordinator) performSelection(ctx context.Context) lifecycle.SelectionResult {
	// Determine the selection options. Traversal progress is applied
	// independently of whether a source has previously been selected or
	// exhausted: the initial selection must also be able to continue beyond
	// MaxCandidates using the actual SelectionResult.LastAttempted
	// information.
	c.mu.Lock()
	var opts *lifecycle.SelectionOptions
	if c.activeSweep != nil && c.pendingSameSourceRetry {
		// A same-source re-observation: restrict the selector to the exact
		// active candidate. This is only invoked after a retryable transfer
		// failure with retry budget remaining (the Execute loop sets
		// pendingSameSourceRetry in this case).
		exact := &lifecycle.Candidate{
			PodIdentity:      c.activeSweep.identity.SourcePodID,
			DialAddr:         c.activeSweep.identity.DialAddr,
			ExpectedIdentity: c.activeSweep.identity.ExpectedIdentity,
		}
		opts = &lifecycle.SelectionOptions{
			SameSourceReobservation: true,
			ExactCandidate:          exact,
		}
	} else if c.activeSweep == nil && !c.roundCompleted {
		// A failover or continuation selection: exclude the exhausted
		// candidate (if set) and continue from the traversal position (the
		// last actually attempted candidate from SelectionResult.LastAttempted;
		// independent of the message inventory cursor). This applies to both
		// initial selection (continuing beyond MaxCandidates) and failover.
		var excl *lifecycle.Candidate
		if c.exhaustedSource != nil {
			e := *c.exhaustedSource
			excl = &e
		}
		opts = &lifecycle.SelectionOptions{
			ExcludeCandidate: excl,
		}
		if c.lastAttempted != nil {
			pos := *c.lastAttempted
			opts.TraversalPosition = &pos
		}
	}
	// If roundCompleted is true, the exhausted-source exclusion is cleared
	// and the traversal position is reset (a new round can reconsider
	// recovered sources, including a previously exhausted sole source).
	if c.roundCompleted {
		opts = nil
		c.exhaustedSource = nil
		c.lastAttempted = nil
		c.traversalRound++
		c.roundCompleted = false
	}
	c.mu.Unlock()

	return c.sel.SelectWithOptions(ctx, opts)
}

// handleSelectionWaiting handles a selection outcome that is not
// OutcomeSelected (a no-eligible-source or similar waiting outcome). It
// applies bounded backoff before another selection round and tracks the
// traversal round state. It also records the selector's LastAttempted
// position for future failover selections (the compact candidate traversal
// position, independent of the message inventory cursor).
//
// A discovery or selection deadline alone (OutcomeBudgetExhausted) is NOT
// treated as a completed traversal: it may represent an incomplete
// candidate-attempt budget (additional usable candidates remain). Only
// OutcomeNoEligibleSource (all usable candidates were genuinely attempted
// and rejected) marks the round as completed.
func (c *ReconstructionCoordinator) handleSelectionWaiting(outcome lifecycle.SelectionOutcome, selResult lifecycle.SelectionResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Record the selector's LastAttempted for the next selection (the
	// compact candidate traversal position, independent of the message
	// inventory cursor). This is set for all non-selected outcomes that
	// carry a LastAttempted (including partial traversal progress from a
	// selection deadline).
	if selResult.LastAttempted != nil {
		pos := *selResult.LastAttempted
		c.lastAttempted = &pos
	}
	// Apply bounded no-source backoff with overflow-safe exponential
	// progression (NoSourceBackoffDelay * 2^(rounds-1), capped at
	// MaxNoSourceBackoffDelay). The noSourceConsecutiveRounds counter is
	// incremented for each consecutive unsuccessful selection/waiting round.
	c.noSourceConsecutiveRounds++
	delay := c.noSourceBackoffDelay(c.noSourceConsecutiveRounds)
	now := c.clock()
	c.retryNotBefore = now.Add(delay)
	// Mark the round as completed ONLY when the traversal is genuinely
	// finished: all usable candidates were attempted and rejected
	// (OutcomeNoEligibleSource), or the fresh filtered candidate list contains
	// no remaining candidates (OutcomeNoCandidates, which completes the
	// applicable traversal round).
	//
	// OutcomeBudgetExhausted does NOT itself establish traversal completion:
	// a subsequent empty traversal (OutcomeNoCandidates) can establish that
	// the end has been reached.
	//
	// Discovery unavailability and local authorization failure must NOT be
	// mistaken for a completed candidate traversal: the coordinator must not
	// mark the round as complete (recovered sources must remain
	// reconsiderable).
	switch outcome {
	case lifecycle.OutcomeNoEligibleSource,
		lifecycle.OutcomeNoCandidates:
		c.roundCompleted = true
	}
}

// selectionWaitingOutcome maps a non-OutcomeSelected selection outcome to a
// coordinator outcome.
func (c *ReconstructionCoordinator) selectionWaitingOutcome(outcome lifecycle.SelectionOutcome) ReconstructionCoordinatorOutcome {
	switch outcome {
	case lifecycle.OutcomeAuthorizationUnavailable:
		return CoordinatorOutcomeAuthorizationUnavailable
	case lifecycle.OutcomeAuthorizationChanged:
		// The selector's OutcomeAuthorizationChanged can represent
		// unavailable authorization, not just an explicit different epoch.
		// The coordinator's post-selection revalidation (revalidateAfterSelection)
		// checks the actual current authority after the selection; this
		// outcome here is a transient condition (a resumable suspension,
		// not a permanent invalidation).
		return CoordinatorOutcomeAuthorizationUnavailable
	case lifecycle.OutcomeCancelled:
		return CoordinatorOutcomeCancelled
	default:
		// No eligible source, no candidates, discovery unavailable/stale,
		// budget exhausted, membership changed: waiting for source.
		return CoordinatorOutcomeWaitingForSource
	}
}

// handlePageFailure handles a page failure from the active sweep. It
// classifies the failure and applies the coordinator's retry / failover /
// suspend policy. It sets c.lastPageFailureOutcome to the appropriate
// coordinator outcome (0 when the coordinator should continue).
//
// The beforeSweep parameter is the sweep's progress snapshot BEFORE the
// failed execution (for zero-progress detection: if the cursor did not
// advance and no pages were completed, the execution made no progress).
func (c *ReconstructionCoordinator) handlePageFailure(failure BootstrapPageFailure, sweep *BootstrapSweep, beforeSweep BootstrapSweepProgress) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Detect zero progress: if the cursor did not advance and no pages were
	// completed since the before-sweep snapshot, the execution made no
	// progress. This applies the bounded pacing delay before another
	// execution.
	afterSweep := sweep.Snapshot()
	if afterSweep.Cursor == beforeSweep.Cursor && afterSweep.PagesCompleted == beforeSweep.PagesCompleted {
		c.zeroProgressExecutions++
		if c.zeroProgressExecutions >= 2 {
			// Repeated zero-progress executions: apply bounded pacing.
			now := c.clock()
			c.retryNotBefore = now.Add(c.cfg.ZeroProgressPacingDelay)
		}
	} else {
		// Progress was made: reset the zero-progress counter and the
		// consecutive-failure streak (a meaningful successful page
		// progression resets the streak; the next failure on a progressed
		// page starts a new streak of one).
		c.zeroProgressExecutions = 0
		c.consecutiveFailures = 0
	}
	c.lastSweepCursor = afterSweep.Cursor

	switch failure.Category {
	case BootstrapFailureCategoryLocalAuthUnavailable, BootstrapFailureCategoryPeerBlocked:
		// Suspend: no source failover.
		c.lastPageFailureOutcome = CoordinatorOutcomeAuthorizationUnavailable
		c.lastError = failure.Diagnostic
		return nil

	case BootstrapFailureCategoryTargetMismatch:
		// Invalidate: a confirmed different cluster or epoch. The session is
		// permanently invalidated (latched; no retargeting, no reusing the
		// cursor or baseline-completion result).
		c.lastPageFailureOutcome = CoordinatorOutcomeTargetInvalidated
		c.permanentlyInvalidated = true
		c.lastError = failure.Diagnostic
		return nil

	case BootstrapFailureCategoryImmutableConflict, BootstrapFailureCategoryProtocolIntegrity, BootstrapFailureCategoryUnknown:
		// Stop safely: no retry, no failover. Latch the terminal state,
		// preserving the actual outcome and underlying error.
		c.lastPageFailureOutcome = CoordinatorOutcomeIntegrityFailure
		c.terminal = true
		c.terminalOutcome = CoordinatorOutcomeIntegrityFailure
		c.terminalError = failure.Error
		c.lastError = failure.Diagnostic
		return nil

	case BootstrapFailureCategoryLocalStorage, BootstrapFailureCategoryInvalidInput:
		// Stop safely: no remote failover as a remedy. Latch the terminal
		// state, preserving the actual outcome and underlying error (a
		// latched LocalFailure must not subsequently become
		// IntegrityFailure).
		c.lastPageFailureOutcome = CoordinatorOutcomeLocalFailure
		c.terminal = true
		c.terminalOutcome = CoordinatorOutcomeLocalFailure
		c.terminalError = failure.Error
		c.lastError = failure.Diagnostic
		return nil

	case BootstrapFailureCategoryRemotePermanentlyRejected:
		// A non-retryable remote rejection: fail over (or wait) without
		// counting against source health. Do NOT retry the same source
		// (a permanently rejected response is not expected to self-clear).
		// Archive the active sweep and mark the source as exhausted. Reset
		// the source-specific consecutive failure streak (the previous
		// source's streak is NOT transferred to a new source). The
		// lastSelectedIdentity is PRESERVED so that a later selection of a
		// different source is recognized as a replacement.
		oldSnap := sweep.Snapshot()
		c.archivedRecords.addSweep(&oldSnap.Records)
		c.exhaustedSource = &lifecycle.Candidate{
			PodIdentity:      sweep.identity.SourcePodID,
			DialAddr:         sweep.identity.DialAddr,
			ExpectedIdentity: sweep.identity.ExpectedIdentity,
		}
		c.activeSweep = nil
		c.consecutiveFailures = 0
		now := c.clock()
		c.retryNotBefore = now.Add(c.cfg.NoSourceBackoffDelay)
		c.lastPageFailureOutcome = CoordinatorOutcomeWaitingForSource
		c.lastError = failure.Diagnostic
		return nil

	case BootstrapFailureCategoryTransport, BootstrapFailureCategoryRemoteTemporarilyUnavailable:
		// A retryable failure: count against the active source's
		// consecutive-failure streak.
		c.retryableFailures++
		c.consecutiveFailures++
		if c.consecutiveFailures >= c.cfg.MaxConsecutiveFailuresPerSource {
			// The active source has exhausted its retry budget: fail over.
			// Archive the active sweep's cumulative counters, record the
			// exhausted source for exclusion, and reset the active sweep
			// (a new sweep will be constructed for a different source in
			// the next round). Reset the source-specific consecutive
			// failure streak (the previous source's streak is NOT
			// transferred to a new source). The lastSelectedIdentity is
			// PRESERVED so that a later selection of a different source is
			// recognized as a replacement.
			oldSnap := sweep.Snapshot()
			c.archivedRecords.addSweep(&oldSnap.Records)
			// Record the exhausted source so the next selection excludes it.
			c.exhaustedSource = &lifecycle.Candidate{
				PodIdentity:      sweep.identity.SourcePodID,
				DialAddr:         sweep.identity.DialAddr,
				ExpectedIdentity: sweep.identity.ExpectedIdentity,
			}
			c.activeSweep = nil
			c.consecutiveFailures = 0
			now := c.clock()
			c.retryNotBefore = now.Add(c.cfg.NoSourceBackoffDelay)
			c.lastPageFailureOutcome = CoordinatorOutcomeWaitingForSource
			c.lastError = failure.Diagnostic
			return nil
		}
		// A retryable failure with remaining budget: apply bounded backoff
		// and set the retry-not-before boundary. The active sweep and its
		// cursor are preserved. Set pendingSameSourceRetry so the Execute
		// loop re-observes the exact active candidate before resuming the
		// transfer (a same-source authenticated retry).
		c.lastPageFailureOutcome = 0 // continue the loop (re-observe then retry)
		c.lastError = failure.Diagnostic
		c.pendingSameSourceRetry = true
		// The backoff delay is: min(InitialRetryDelay * 2^(streak-1), MaxRetryDelay),
		// computed with overflow-safe arithmetic.
		delay := c.sourceBackoffDelay(c.consecutiveFailures)
		now := c.clock()
		c.retryNotBefore = now.Add(delay)
		return nil
	}

	// Unknown category: fail safely.
	c.lastPageFailureOutcome = CoordinatorOutcomeLocalFailure
	c.terminal = true
	c.terminalOutcome = CoordinatorOutcomeLocalFailure
	c.terminalError = failure.Error
	c.lastError = failure.Diagnostic
	return nil
}

// sourceBackoffDelay computes the source backoff delay for the given
// consecutive-failure streak using overflow-safe exponential backoff:
// min(InitialRetryDelay * 2^(streak-1), MaxRetryDelay). The computation
// saturates at MaxRetryDelay to avoid overflow (a very large streak
// would cause 2^(streak-1) to overflow the time.Duration range).
func (c *ReconstructionCoordinator) sourceBackoffDelay(streak int) time.Duration {
	// streak is >= 1 (the first failure). The delay is:
	//   streak=1: InitialRetryDelay * 2^0 = InitialRetryDelay
	//   streak=2: InitialRetryDelay * 2^1 = InitialRetryDelay * 2
	//   streak=3: InitialRetryDelay * 2^2 = InitialRetryDelay * 4
	//   ...
	// The exponent is streak-1. If streak-1 >= 63, the result would overflow
	// time.Duration (int64 nanoseconds); saturate at MaxRetryDelay.
	exponent := streak - 1
	if exponent >= 63 {
		return c.cfg.MaxRetryDelay
	}
	// Compute 2^exponent as a time.Duration, checking for overflow.
	delay := c.cfg.InitialRetryDelay
	// Multiply by 2^exponent, saturating at MaxRetryDelay.
	for i := 0; i < exponent; i++ {
		if delay > c.cfg.MaxRetryDelay/2 {
			// Multiplying by 2 would exceed MaxRetryDelay: saturate.
			return c.cfg.MaxRetryDelay
		}
		delay *= 2
	}
	if delay > c.cfg.MaxRetryDelay {
		return c.cfg.MaxRetryDelay
	}
	return delay
}

// noSourceBackoffDelay computes the no-source backoff delay for the given
// consecutive unsuccessful selection/waiting round count using overflow-safe
// exponential backoff: min(NoSourceBackoffDelay * 2^(rounds-1),
// MaxNoSourceBackoffDelay). The computation saturates at
// MaxNoSourceBackoffDelay to avoid overflow. This is separate from the
// source retry backoff (sourceBackoffDelay) and the zero-progress pacing
// delay.
func (c *ReconstructionCoordinator) noSourceBackoffDelay(rounds int) time.Duration {
	// rounds is >= 1 (the first unsuccessful round). The delay is:
	//   rounds=1: NoSourceBackoffDelay * 2^0 = NoSourceBackoffDelay
	//   rounds=2: NoSourceBackoffDelay * 2^1 = NoSourceBackoffDelay * 2
	//   rounds=3: NoSourceBackoffDelay * 2^2 = NoSourceBackoffDelay * 4
	//   ...
	// The exponent is rounds-1. If rounds-1 >= 63, the result would overflow
	// time.Duration (int64 nanoseconds); saturate at MaxNoSourceBackoffDelay.
	exponent := rounds - 1
	if exponent >= 63 {
		return c.cfg.MaxNoSourceBackoffDelay
	}
	delay := c.cfg.NoSourceBackoffDelay
	for i := 0; i < exponent; i++ {
		if delay > c.cfg.MaxNoSourceBackoffDelay/2 {
			return c.cfg.MaxNoSourceBackoffDelay
		}
		delay *= 2
	}
	if delay > c.cfg.MaxNoSourceBackoffDelay {
		return c.cfg.MaxNoSourceBackoffDelay
	}
	return delay
}

// result constructs a ReconstructionCoordinatorResult with the current
// progress snapshot.
func (c *ReconstructionCoordinator) result(outcome ReconstructionCoordinatorOutcome, err error) ReconstructionCoordinatorResult {
	progress := c.Snapshot()
	result := ReconstructionCoordinatorResult{
		Outcome:  outcome,
		Progress: progress,
	}
	if err != nil {
		result.Error = err
	}
	return result
}

// Snapshot returns a concurrency-safe, point-in-time view of the coordinator's
// progress and accounting. The snapshot is safe to inspect concurrently; it
// reads all fields under a single mutex and returns a value copy.
//
// Concurrent busy-rejected callers do NOT overwrite the active invocation's
// state: the snapshot is a point-in-time view (a value copy) that reflects
// the state at the moment of the call. The active invocation's state (the
// executing flag, the active sweep, the counters) is mutated only under the
// coordinator's mutex; the snapshot reads the same fields under the same
// mutex, so the snapshot is always coherent with the active invocation's
// state at the moment of the read.
func (c *ReconstructionCoordinator) Snapshot() ReconstructionCoordinatorProgress {
	c.mu.Lock()
	defer c.mu.Unlock()

	var activeSweepProg BootstrapSweepProgress
	archived := c.archivedRecords
	if c.activeSweep != nil {
		activeSweepProg = c.activeSweep.Snapshot()
	}

	// The aggregate record accounting: the archived cumulative total from
	// abandoned sweeps plus the current active sweep's cumulative snapshot.
	aggregate := archived
	aggregate.addSweep(&activeSweepProg.Records)

	return ReconstructionCoordinatorProgress{
		ClusterID:               c.target.ClusterID,
		EpochID:                 c.target.EpochID,
		ActiveSourcePodID:       activeSweepProg.SourcePodID,
		ActiveSweep:             activeSweepProg,
		Records:                 aggregate,
		SelectionAttempts:       c.selectionAttempts,
		SweepExecutions:         c.sweepExecutions,
		RetryableSourceFailures: c.retryableFailures,
		SourceReplacements:      c.sourceReplacements,
		ConsecutiveFailures:     c.consecutiveFailures,
		RetryNotBefore:          c.retryNotBefore,
		PassComplete:            c.passComplete,
		LastError:               c.lastError,
	}
}

// BootstrapSweepRecordCounts.addSweep folds the cumulative record accounting
// for a single sweep into the aggregate counters (a helper for the
// coordinator's aggregate accounting across source replacement).
//
// The archived sweep's cumulative counters are archived exactly once (the
// coordinator holds the mutex while archiving and setting activeSweep to
// nil; a subsequent snapshot does not double-count the archived sweep).
func (c *BootstrapSweepRecordCounts) addSweep(p *BootstrapSweepRecordCounts) {
	if p == nil {
		return
	}
	c.Inventoried += p.Inventoried
	c.Missing += p.Missing
	c.Fetched += p.Fetched
	c.Inserted += p.Inserted
	c.AlreadyPresent += p.AlreadyPresent
	c.Expired += p.Expired
	c.ConfirmedAbsent += p.ConfirmedAbsent
	c.Conflict += p.Conflict
}

// ReconstructionCoordinatorResult is the structured result of a single Execute
// invocation. It carries the typed outcome, the current progress snapshot,
// and an optional error (set when the outcome is a failure or authorization
// outcome).
type ReconstructionCoordinatorResult struct {
	// Outcome is the typed terminal outcome of this invocation.
	Outcome ReconstructionCoordinatorOutcome

	// Progress is the current point-in-time coordinator progress and
	// accounting.
	Progress ReconstructionCoordinatorProgress

	// Error is set when the outcome is a failure or authorization outcome
	// (an integrity failure, a local failure, an authorization unavailability
	// or change, a cancellation, or an invalid input). It is nil for success
	// outcomes (pass-complete, waiting-for-retry, waiting-for-source,
	// action-budget-exhausted, deadline-exhausted).
	Error error
}
