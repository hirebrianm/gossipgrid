// Package lifecycle: production reconstruction worker (Milestone 5B, Stage 3D).
//
// The ReconstructionWorker is a single, context-owned, background goroutine
// responsible for driving the authorized join and reconstruction of a
// join-provenance replica from STARTING/DISCOVERING through SYNCING to
// READY. It is one worker per applicable local replica.
//
// Scheduling contract:
//
// The worker is a single goroutine that drives a state machine of
// phases. It uses a cancellable time.Timer (backed by an injectable
// clock for testability) to pace its waiting: it never busy-loops, never
// uses a goroutine-per-attempt model, and never has overlapping Execute
// calls. The timer is reset on each scheduling decision:
//
//   - STARTING / DISCOVERING: waits for valid authoritative metadata and
//     usable discovery, then attempts source selection. When no source is
//     available, it applies a bounded no-source backoff before the next
//     attempt.
//   - SYNCING (join not yet bound): attempts AuthorizeJoin with the
//     selected candidate. On failure, it applies a join backoff and
//     retries.
//   - SYNCING (join bound, reconstruction in progress): drives successive
//     bounded CatchUpOrchestrator.Execute invocations. It respects the
//     session's RetryNotBefore to schedule subsequent invocations. The same
//     orchestrator is retained across resumable outcomes.
//   - READY: stops reconstruction work for that session. The worker exits.
//
// Ownership contract:
//
// The worker owns one CatchUpOrchestrator per applicable session. The
// orchestrator is constructed once and retained for the lifetime of the
// worker. A process restart creates a new worker and a new orchestrator.
//
// The worker does NOT create a binding through any mechanism other than
// AuthorizeJoin. It does NOT infer data loss from unsuccessful source
// selection. It does NOT call SetReady directly for a join-provenance
// replica: the only promotion path is the controlled PromoteAfterCatchUp.
//
// Shutdown contract:
//
// The worker is cancelled and joined during shutdown before its engine,
// controller, peer manager, and SQLite dependencies are closed. Stop
// cancels the worker's context (independent of the application parent
// context) and waits for the goroutine to exit. It is idempotent and safe
// to call from multiple goroutines. Stop before Start permanently prevents
// later startup.

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// WorkerConfig holds the configuration for the ReconstructionWorker.
type WorkerConfig struct {
	// MetadataPollInterval is the period between metadata re-checks when
	// the worker is waiting for valid authoritative metadata.
	MetadataPollInterval time.Duration

	// NodeID is the local node identity.
	NodeID string

	// JoinBackoffDelay is the initial backoff for join attempts when
	// AuthorizeJoin fails.
	JoinBackoffDelay time.Duration

	// MaxJoinBackoffDelay is the maximum (capped) backoff for join
	// attempts.
	MaxJoinBackoffDelay time.Duration

	// NoSourceBackoffDelay is the initial backoff for no-source waiting.
	NoSourceBackoffDelay time.Duration

	// MaxNoSourceBackoffDelay is the maximum (capped) backoff for
	// no-source waiting.
	MaxNoSourceBackoffDelay time.Duration

	// TotalExecutionBudget is the per-Execute execution budget.
	TotalExecutionBudget time.Duration

	// Coordinator is the accepted reconstruction coordinator configuration.
	Coordinator CoordinatorConfig

	// SessionID is the diagnostic reconstruction session identifier.
	SessionID string

	// PacingDelay is the bounded pacing delay applied when the orchestrator
	// reports an in-flight outcome without a delegation.
	PacingDelay time.Duration

	// MaxTraversalRounds is the maximum number of traversal rounds before
	// the candidate traversal restarts from the beginning.
	MaxTraversalRounds int
}

// maxWorkerSessionIDLen is the maximum length (in bytes) of a session
// identifier accepted by the worker.
const maxWorkerSessionIDLen = 64

// Validate checks the worker configuration.
func (c WorkerConfig) Validate() error {
	if c.MetadataPollInterval <= 0 {
		return errors.New("worker: metadata poll interval must be positive")
	}
	if c.NodeID == "" {
		return errors.New("worker: node ID must be nonempty")
	}
	if c.JoinBackoffDelay <= 0 {
		return errors.New("worker: join backoff delay must be positive")
	}
	if c.MaxJoinBackoffDelay < c.JoinBackoffDelay {
		return errors.New("worker: max join backoff must be >= join backoff")
	}
	if c.NoSourceBackoffDelay <= 0 {
		return errors.New("worker: no-source backoff must be positive")
	}
	if c.MaxNoSourceBackoffDelay < c.NoSourceBackoffDelay {
		return errors.New("worker: max no-source backoff must be >= no-source backoff")
	}
	if c.TotalExecutionBudget <= 0 {
		return errors.New("worker: total execution budget must be positive")
	}
	if c.SessionID == "" || len(c.SessionID) > maxWorkerSessionIDLen {
		return errors.New("worker: session ID must be nonempty and bounded")
	}
	if c.PacingDelay <= 0 {
		return errors.New("worker: pacing delay must be positive")
	}
	if c.Coordinator == nil {
		return errors.New("worker: coordinator configuration must be non-nil")
	}
	return c.Coordinator.Validate()
}

// CoordinatorConfig is the narrow interface the worker uses to access the
// accepted reconstruction coordinator's configuration and validation.
type CoordinatorConfig interface {
	Validate() error
}

// CoordinatorPhaseProgress is the narrow, read-only view of a coordinator
// phase's progress that the worker needs to schedule the next invocation.
type CoordinatorPhaseProgress interface {
	RetryNotBefore() time.Time
	PassComplete() bool
}

// SessionProgress is the narrow, read-only view of the catch-up session's
// progress that the worker needs to drive the next invocation.
type SessionProgress interface {
	Phase() int
	Delegated() bool
	Baseline() CoordinatorPhaseProgress
	CatchUp() CoordinatorPhaseProgress
}

// SessionOutcome is the typed terminal outcome of a single Execute
// invocation of the catch-up orchestrator.
type SessionOutcome int

// Session outcomes.
const (
	CatchUpComplete SessionOutcome = iota
	BaselineInFlight
	CatchUpInFlight
	SessionAuthUnavailable
	SessionTargetInvalidated
	SessionIntegrityFailure
	SessionLocalFailure
	SessionCancelled
	SessionDeadlineExhausted
	SessionConcurrentExecution
	SessionInvalidInput
)

// SessionResult is the structured result of a single Execute invocation.
type SessionResult struct {
	Outcome  SessionOutcome
	Progress SessionProgress
	Error    error
}

// CatchUpOrchestratorIface is the narrow interface the worker uses to drive
// the catch-up orchestrator.
type CatchUpOrchestratorIface interface {
	Execute(ctx context.Context) SessionResult
	PromotionCapability() *PromotionCapability
	Snapshot() SessionProgress
}

// OrchestratorConfig is the typed configuration for the orchestrator factory.
// It replaces the previous string-keyed map to avoid unchecked type
// assertions.
type OrchestratorConfig struct {
	Coordinator        CoordinatorConfig
	Selector           *BootstrapSourceSelector
	AuthSource         interface{}
	LocalNodeID        string
	SessionID          string
	SessionHandle      *PromotionSessionHandle
	ControllerIdentity *ControllerIdentity
	Clock              func() time.Time
}

// OrchestratorFactory is the narrow interface the worker uses to construct
// a catch-up orchestrator.
type OrchestratorFactory interface {
	New(cfg *OrchestratorConfig) (CatchUpOrchestratorIface, error)
}

// WorkerDeps holds the trusted dependencies for the ReconstructionWorker.
type WorkerDeps struct {
	Controller          *Controller
	Registrar           *ReconstructionSessionRegistrar
	Selector            *BootstrapSourceSelector
	Observer            BootstrapSourceObserver
	Logger              *slog.Logger
	Clock               func() time.Time
	DiscoverySnapshotFn DiscoverySnapshotFunc
	OrchestratorFactory OrchestratorFactory
}

// workerState is the internal phase of the reconstruction worker.
type workerState int

const (
	wsStarting workerState = iota
	wsJoining
	wsSyncing
	wsReady
	wsStale
)

// ReconstructionWorker is a single, context-owned background goroutine that
// drives authorized join and reconstruction for a join-provenance replica.
// It is safe to call Stop from multiple goroutines (idempotent).
type ReconstructionWorker struct {
	cfg   WorkerConfig
	deps  WorkerDeps
	clock func() time.Time

	// mu is the single, authoritative synchronization boundary for the
	// worker's lifecycle. It protects the worker's internal state, the
	// running-state transition, and the cancellation function. A single
	// boundary (rather than separate start/stop boundaries) guarantees that
	// a concurrent Start and Stop cannot allow a worker to begin after a
	// successful Stop, and that every Stop returning nil observes actual
	// termination.
	mu sync.Mutex
	// state is the current worker phase.
	state workerState
	// started is true once the worker goroutine has been launched. It is
	// never reset (a natural completion or a Stop prevents restart).
	started bool
	// terminal is true once the worker has reached a terminal state (ready
	// or stale) or been stopped.
	terminal bool
	// disabled is set true by a Stop that linearizes before Start launches
	// the goroutine, permanently preventing later startup.
	disabled bool
	// cancel cancels the worker's context. It is set under mu in Start
	// (atomically with the running state) and is non-nil while the
	// goroutine may be running or has completed.
	cancel context.CancelFunc
	// done is closed when the worker goroutine exits. It is created at
	// construction and closed exactly once.
	done     chan struct{}
	doneOnce sync.Once

	// orch is the retained catch-up orchestrator (nil until constructed).
	orch CatchUpOrchestratorIface

	// session is the registered reconstruction session (nil until registered).
	session *reconstructionSession

	// joinBackoff is the current exponential backoff for join attempts.
	joinBackoff time.Duration
	// noSourceBackoff is the current exponential backoff for no-source waiting.
	noSourceBackoff time.Duration
	// candidate is the last successfully selected bootstrap-source candidate
	// (set by doStarting when the selector returns OutcomeSelected). It is
	// used by doJoining to avoid a redundant re-selection.
	candidate *Candidate
	// traversalPos is the last-attempted traversal position carried from an
	// incomplete pre-join selection (set by doJoining when the stored
	// candidate's AuthorizeJoin fails and the traversal position from the
	// original selection is used to continue to the next candidate).
	traversalPos *TraversalPosition
}

// NewReconstructionWorker creates a ReconstructionWorker. It does NOT start
// the worker; the caller must call Start.
func NewReconstructionWorker(cfg WorkerConfig, deps WorkerDeps) (*ReconstructionWorker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if deps.Controller == nil {
		return nil, errors.New("worker: controller must be non-nil")
	}
	if deps.Registrar == nil {
		return nil, errors.New("worker: registrar must be non-nil")
	}
	if deps.Selector == nil {
		return nil, errors.New("worker: selector must be non-nil")
	}
	if deps.Observer == nil {
		return nil, errors.New("worker: observer must be non-nil")
	}
	if deps.DiscoverySnapshotFn == nil {
		return nil, errors.New("worker: discovery snapshot function must be non-nil")
	}
	if deps.OrchestratorFactory == nil {
		return nil, errors.New("worker: orchestrator factory must be non-nil")
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	clock := deps.Clock
	if clock == nil {
		clock = time.Now
	}
	return &ReconstructionWorker{
		cfg:   cfg,
		deps:  deps,
		clock: clock,
		done:  make(chan struct{}),
	}, nil
}

// Start begins the worker goroutine. It must be called exactly once. The
// worker's context is derived from ctx. Start atomically establishes the
// running state and the cancellation function under the single authoritative
// lock: a concurrent Stop that linearizes before the goroutine is launched
// cancels the context before it is used, and a Stop that linearizes after
// the launch observes the running state and waits for actual termination.
//
// If Stop was called before Start (permanently disabling startup), or the
// worker has already started or reached a terminal state, Start is a no-op.
func (w *ReconstructionWorker) Start(ctx context.Context) {
	w.mu.Lock()
	if w.disabled || w.started || w.terminal {
		w.mu.Unlock()
		return
	}
	w.started = true
	w.state = wsStarting
	wCtx, wCancel := context.WithCancel(ctx)
	w.cancel = wCancel
	w.mu.Unlock()

	go w.run(wCtx)
}

// Stop cancels the worker and waits for the goroutine to exit. It is
// idempotent and safe to call from multiple goroutines.
//
// Stop before Start permanently disables startup and establishes a completed
// termination state (the worker never launches and Done is closed).
//
// For a started worker, Stop cancels the worker's context (independent of
// the application parent context) and waits for the goroutine to exit. The
// wait is bounded by ctx (the caller's shutdown timeout): if ctx's deadline
// expires before the worker exits, Stop reports the timeout explicitly
// (it does NOT mistake a timeout for successful termination). A subsequent
// Stop call with a fresh context continues to wait for actual termination.
func (w *ReconstructionWorker) Stop(ctx context.Context) error {
	// Atomically establish the completed/terminal state and capture the
	// cancellation under the single authoritative lock.
	w.mu.Lock()
	w.terminal = true
	cancel := w.cancel
	if !w.started {
		// Stop before Start: permanently disable startup and establish the
		// completed termination state. No goroutine was launched; the
		// done-once callback below closes Done so its semantics are
		// consistent.
		w.disabled = true
		w.mu.Unlock()
		w.doneOnce.Do(func() { close(w.done) })
		return nil
	}
	w.mu.Unlock()

	// The worker was started: cancel its context (if it has not already
	// exited) and wait for actual termination, bounded by ctx. The wait is
	// against w.done (closed only at actual termination, by the done-once
	// callback). If ctx's deadline expires first, the worker has NOT
	// exited: report the timeout explicitly (a timeout is not mistaken
	// for successful termination), so a subsequent Stop (a fresh context)
	// continues to wait for actual termination.
	if cancel != nil {
		cancel()
	}
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return errors.New("reconstruction worker: shutdown timed out; the worker has not exited")
	}
}

// Done returns a channel that is closed when the worker goroutine exits (or
// when a Stop before Start establishes the completed termination state). It
// is a read-only diagnostic accessor with consistent termination semantics:
// it is closed exactly once, at actual termination.
func (w *ReconstructionWorker) Done() <-chan struct{} {
	return w.done
}

// run is the worker's main loop. It runs until the context is cancelled or
// the worker reaches a terminal state (READY or STALE). On exit it closes the
// done channel (exactly once), so Done and Stop's wait both observe actual
// termination atomically.
func (w *ReconstructionWorker) run(ctx context.Context) {
	defer w.doneOnce.Do(func() {
		close(w.done)
	})

	w.deps.Logger.Info("reconstruction worker started",
		slog.String("node", w.cfg.NodeID),
		slog.String("session", w.cfg.SessionID),
	)

	for {
		// Check for cancellation.
		select {
		case <-ctx.Done():
			w.deps.Logger.Info("reconstruction worker stopped",
				slog.String("node", w.cfg.NodeID),
				slog.Any("reason", ctx.Err()),
			)
			return
		default:
		}

		// Check the controller's lifecycle state at every loop iteration.
		if w.checkTerminalLifecycle() {
			// Terminal state set: exit.
			w.mu.Lock()
			st := w.state
			w.mu.Unlock()
			w.deps.Logger.Info("reconstruction worker stopped (terminal)",
				slog.String("node", w.cfg.NodeID),
				slog.String("state", st.String()),
			)
			return
		}

		w.mu.Lock()
		st := w.state
		w.mu.Unlock()

		switch st {
		case wsStarting:
			if !w.doStarting(ctx) {
				w.checkTerminalOrExit(ctx)
				return
			}
		case wsJoining:
			if !w.doJoining(ctx) {
				w.checkTerminalOrExit(ctx)
				return
			}
		case wsSyncing:
			if !w.doSyncing(ctx) {
				w.checkTerminalOrExit(ctx)
				return
			}
		case wsReady, wsStale:
			w.deps.Logger.Info("reconstruction worker stopped (terminal)",
				slog.String("node", w.cfg.NodeID),
				slog.String("state", st.String()),
			)
			return
		}
	}
}

// checkTerminalLifecycle checks the controller's current lifecycle state and
// the active session's validity, and transitions the worker to a terminal
// state if the controller is in RECOVERY_REQUIRED or READY, or if the active
// reconstruction session has been permanently invalidated. It returns true
// when the worker should exit.
func (w *ReconstructionWorker) checkTerminalLifecycle() bool {
	snap := w.deps.Controller.Snapshot()
	if snap.State == RECOVERY_REQUIRED {
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		w.deps.Logger.Warn("reconstruction worker: controller is in RECOVERY_REQUIRED; stopping permanently",
			slog.String("node", w.cfg.NodeID),
			slog.String("reason", snap.Reason),
		)
		return true
	}
	// A permanently invalidated session is a terminal condition for the
	// worker, even if the controller's state has returned to a non-terminal
	// state (e.g., metadata restored after a confirmed target change). The
	// session is never revived; the worker must not retry against an
	// invalidated session.
	if w.deps.Controller.IsSessionInvalidated() {
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		w.deps.Logger.Warn("reconstruction worker: active session permanently invalidated; stopping",
			slog.String("node", w.cfg.NodeID),
		)
		return true
	}
	if snap.State == READY || snap.State == DEGRADED {
		w.mu.Lock()
		w.state = wsReady
		w.terminal = true
		w.mu.Unlock()
		return true
	}
	return false
}

// checkTerminalOrExit checks the state after a do* method returned false, and
// exits if the worker is in a terminal state or the context is cancelled.
func (w *ReconstructionWorker) checkTerminalOrExit(ctx context.Context) {
	w.mu.Lock()
	st := w.state
	w.mu.Unlock()
	if st == wsStale || st == wsReady {
		w.deps.Logger.Info("reconstruction worker stopped (terminal)",
			slog.String("node", w.cfg.NodeID),
			slog.String("state", st.String()),
		)
		return
	}
	if ctx.Err() != nil {
		return
	}
}

// doStarting handles the STARTING/DISCOVERING phase.
func (w *ReconstructionWorker) doStarting(ctx context.Context) bool {
	// Check the controller's current state and authorization.
	snap := w.deps.Controller.Snapshot()

	// A confirmed terminal condition: the controller is in RECOVERY_REQUIRED.
	if snap.State == RECOVERY_REQUIRED {
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		return false
	}

	// If the state is already READY or DEGRADED, the worker has no work.
	if snap.State == READY || snap.State == DEGRADED {
		w.mu.Lock()
		w.state = wsReady
		w.terminal = true
		w.mu.Unlock()
		return false
	}

	// The state must be STARTING, DISCOVERING, or SYNCING.
	if snap.State != STARTING && snap.State != DISCOVERING && snap.State != SYNCING {
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}

	// If the replica already has a join-provenance binding and is in SYNCING,
	// skip to wsSyncing (reconstruction in progress — restart case).
	if snap.State == SYNCING {
		if b := snap.Binding; b != nil && b.Provenance == ProvenanceJoin {
			w.mu.Lock()
			w.state = wsSyncing
			w.mu.Unlock()
			return true
		}
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}

	// STARTING or DISCOVERING: wait for valid authoritative metadata.
	if snap.Metadata == nil || snap.AuthorityState != "fresh" || snap.Stale {
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}

	// Metadata is valid. Attempt source selection, applying the stored
	// traversal progress: when a prior selection left an incomplete
	// traversal (a last-attempted candidate was recorded), continue the
	// candidate traversal from the position AFTER that candidate rather
	// than restarting from the beginning. The zero-value options (a fresh
	// selection) are used when no traversal position is stored.
	opts := &SelectionOptions{}
	if w.traversalPos != nil {
		opts.TraversalPosition = w.traversalPos
	}
	selResult := w.deps.Selector.SelectWithOptions(ctx, opts)
	switch selResult.Outcome {
	case OutcomeSelected:
		// An eligible, authenticated source was selected. Transition to
		// joining and carry the candidate and the traversal position (the
		// position is preserved so that, if joining fails, doJoining
		// continues the traversal from this candidate rather than
		// re-observing it).
		w.mu.Lock()
		w.state = wsJoining
		w.candidate = selResult.Candidate
		w.traversalPos = selResult.LastAttempted
		w.mu.Unlock()
		return true
	case OutcomeCancelled:
		return false
	case OutcomeBudgetExhausted:
		// An INCOMPLETE traversal: additional usable candidates remain
		// (the candidate-attempt limit was reached, or the selection budget
		// expired during an observation). Preserve the last-attempted
		// position so the next selection continues from AFTER it rather
		// than restarting from the beginning. Apply the no-source backoff
		// and continue.
		if selResult.LastAttempted != nil {
			w.mu.Lock()
			w.traversalPos = selResult.LastAttempted
			w.mu.Unlock()
		}
		w.applyNoSourceBackoff()
		w.sleep(ctx, w.noSourceBackoff)
		return ctx.Err() == nil
	case OutcomeNoEligibleSource, OutcomeNoCandidates:
		// A COMPLETED, unsuccessful traversal round: every usable candidate
		// was attempted and rejected (NoEligibleSource), or no usable
		// candidate exists (NoCandidates). Complete the round and begin a
		// FRESH round with an EMPTY traversal position after the waiting
		// boundary — do NOT carry the last-attempted position forward, which
		// would permanently exclude the last (sole) candidate on every
		// subsequent round and starve a source that recovers.
		w.mu.Lock()
		w.traversalPos = nil
		w.mu.Unlock()
		w.applyNoSourceBackoff()
		w.sleep(ctx, w.noSourceBackoff)
		return ctx.Err() == nil
	case OutcomeAuthorizationUnavailable, OutcomeAuthorizationChanged:
		// A temporary authorization condition (the controller's target could
		// not be established, or changed during the selection). This is NOT
		// a completed traversal round: no candidate observation was actually
		// completed, so the traversal position is preserved (it is carried
		// into the next selection; a temporary unavailability must not be
		// mistaken for a completed traversal that would discard it). Wait
		// for the metadata poll interval and retry.
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	case OutcomeDiscoveryUnavailable, OutcomeDiscoveryStale, OutcomeNoInitialRefresh, OutcomeMembershipChanged:
		// A temporary discovery/membership condition (discovery unavailable
		// or stale, no initial refresh, or the membership changed during the
		// selection). This is NOT a completed traversal round: a candidate
		// observation was not completed, so the traversal position is
		// preserved. Wait for the metadata poll interval and retry.
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	default:
		// Unknown outcome: wait for the metadata poll interval and retry
		// without discarding traversal progress.
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}
}

// doJoining handles the JOINING phase. It selects an authenticated, eligible
// source and invokes AuthorizeJoin using that actual selected candidate. When
// doStarting selected a candidate, doJoining uses it directly (no redundant
// re-selection). On failed joining, it preserves the candidate and traversal
// progress for the next retry. Rejected candidates are never used as a
// substitute for a successful selection.
func (w *ReconstructionWorker) doJoining(ctx context.Context) bool {
	// Re-check the state: if the controller moved to a terminal state, stop.
	if w.checkTerminalLifecycle() {
		return false
	}

	// Use the candidate selected by doStarting (if available). This is the
	// normal path: doStarting selects an authenticated, eligible source and
	// stores it; doJoining uses it directly to invoke AuthorizeJoin.
	cand := w.candidate
	if cand == nil {
		// No candidate was carried from doStarting. Perform a selection,
		// applying the stored traversal progress when a prior selection
		// left an incomplete traversal; otherwise perform a fresh selection.
		opts := &SelectionOptions{}
		if w.traversalPos != nil {
			opts.TraversalPosition = w.traversalPos
		}
		selResult := w.deps.Selector.SelectWithOptions(ctx, opts)
		switch selResult.Outcome {
		case OutcomeSelected:
			// An eligible, authenticated source was selected. Proceed to
			// AuthorizeJoin with this candidate (carry its position as the
			// last-attempted position for the failure path below).
			cand = selResult.Candidate
			w.mu.Lock()
			w.traversalPos = selResult.LastAttempted
			w.mu.Unlock()
		case OutcomeCancelled:
			return false
		case OutcomeBudgetExhausted:
			// Incomplete traversal: preserve the last-attempted position and
			// return to the starting phase (the next round continues from
			// after it).
			if selResult.LastAttempted != nil {
				w.mu.Lock()
				w.traversalPos = selResult.LastAttempted
				w.mu.Unlock()
			}
			w.mu.Lock()
			w.state = wsStarting
			w.mu.Unlock()
			w.applyNoSourceBackoff()
			w.sleep(ctx, w.noSourceBackoff)
			return ctx.Err() == nil
		case OutcomeNoEligibleSource, OutcomeNoCandidates:
			// Completed, unsuccessful round: clear the traversal position so
			// the next round is fresh (do not starve a recovering sole
			// source), and return to the starting phase.
			w.mu.Lock()
			w.state = wsStarting
			w.traversalPos = nil
			w.mu.Unlock()
			w.applyNoSourceBackoff()
			w.sleep(ctx, w.noSourceBackoff)
			return ctx.Err() == nil
		case OutcomeAuthorizationUnavailable, OutcomeAuthorizationChanged,
			OutcomeDiscoveryUnavailable, OutcomeDiscoveryStale, OutcomeNoInitialRefresh, OutcomeMembershipChanged:
			// Temporary unavailability: NOT a completed traversal round;
			// preserve the position, return to the starting phase, and wait.
			w.mu.Lock()
			w.state = wsStarting
			w.mu.Unlock()
			w.sleep(ctx, w.cfg.MetadataPollInterval)
			return ctx.Err() == nil
		default:
			// Unknown outcome: return to the starting phase and wait.
			w.mu.Lock()
			w.state = wsStarting
			w.mu.Unlock()
			w.sleep(ctx, w.cfg.MetadataPollInterval)
			return ctx.Err() == nil
		}
	}

	// Invoke AuthorizeJoin using the selected (authenticated) candidate.
	err := w.deps.Controller.AuthorizeJoin(ctx, w.deps.Observer, cand.DialAddr, cand.ExpectedIdentity)
	if err == nil {
		// Join succeeded: transition to syncing, clear the per-join
		// backoff and traversal state.
		w.mu.Lock()
		w.state = wsSyncing
		w.joinBackoff = 0
		w.candidate = nil
		w.traversalPos = nil
		w.mu.Unlock()
		return true
	}
	// Join failed (the re-observation or authorization of the selected
	// candidate failed). Do NOT indefinitely retain and retry the same
	// candidate: clear the candidate, preserve the last-attempted traversal
	// position, apply the join backoff, and continue SELECTION from after
	// that position so a subsequent eligible candidate can be reached.
	w.deps.Logger.Warn("reconstruction worker: AuthorizeJoin failed",
		slog.String("node", w.cfg.NodeID),
		slog.String("candidate", cand.PodIdentity),
		slog.Any("error", err),
	)
	w.mu.Lock()
	w.state = wsJoining
	w.candidate = nil
	// w.traversalPos already holds cand's position (set in doStarting for
	// the normal path, or by the re-selection path above). If it is
	// unexpectedly nil, set it to cand's position so the next selection
	// continues from after cand rather than re-observing it.
	if w.traversalPos == nil {
		pos := TraversalPosition{PodIdentity: cand.PodIdentity, DialAddr: cand.DialAddr}
		w.traversalPos = &pos
	}
	w.mu.Unlock()
	w.applyJoinBackoff()
	w.sleep(ctx, w.joinBackoff)
	return ctx.Err() == nil
}

func (w *ReconstructionWorker) doSyncing(ctx context.Context) bool {
	// Check the controller's lifecycle state before any session work.
	if w.checkTerminalLifecycle() {
		return false
	}

	// Construct the orchestrator and register the session (once).
	if w.orch == nil {
		if !w.constructOrchestrator() {
			w.mu.Lock()
			st := w.state
			w.mu.Unlock()
			if st == wsStale || st == wsReady {
				return false
			}
			if ctx.Err() != nil {
				return false
			}
			w.sleep(ctx, w.cfg.MetadataPollInterval)
			return ctx.Err() == nil
		}
	}

	// Check the controller's lifecycle state before delegated execution.
	if w.checkTerminalLifecycle() {
		return false
	}

	// Drive one bounded Execute invocation.
	result := w.orch.Execute(ctx)

	// Post-Execute terminal check: the controller's state or the session's
	// validity may have changed during the (potentially long) Execute call
	// (e.g., a confirmed target change permanently invalidated the session
	// while a transfer was in progress). If the controller is now in a
	// terminal state or the session was invalidated, exit.
	if w.checkTerminalLifecycle() {
		return false
	}

	switch result.Outcome {
	case CatchUpComplete:
		return w.doPromotion(ctx)
	case BaselineInFlight, CatchUpInFlight:
		return w.scheduleNext(ctx, result.Progress)
	case SessionAuthUnavailable:
		// Temporary authorization loss: the session is suspended. Wait and
		// retry. Do NOT register a new session.
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	case SessionTargetInvalidated:
		// Confirmed different target: the session is permanently invalidated.
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		return false
	case SessionIntegrityFailure, SessionLocalFailure:
		// Terminal local failures: the worker stops permanently.
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		return false
	case SessionCancelled:
		return false
	case SessionDeadlineExhausted:
		w.sleep(ctx, w.cfg.TotalExecutionBudget)
		return ctx.Err() == nil
	case SessionConcurrentExecution, SessionInvalidInput:
		// Terminal invalid input: treat as a terminal worker condition.
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		return false
	default:
		w.applyNoSourceBackoff()
		w.sleep(ctx, w.noSourceBackoff)
		return ctx.Err() == nil
	}
}

// doPromotion obtains the established PromotionCapability and invokes
// PromoteAfterCatchUp. On success, transitions to wsReady. On permanent
// rejection, transitions to wsStale. On temporary rejection, retries without
// repeating the completed reconstruction.
func (w *ReconstructionWorker) doPromotion(ctx context.Context) bool {
	// Check the controller's lifecycle state before promotion.
	if w.checkTerminalLifecycle() {
		return false
	}

	capab := w.orch.PromotionCapability()
	if capab == nil {
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}

	err := w.deps.Controller.PromoteAfterCatchUp(ctx, capab)
	if err == nil {
		w.mu.Lock()
		w.state = wsReady
		w.terminal = true
		w.mu.Unlock()
		return false
	}

	switch {
	case errors.Is(err, ErrPromotionTargetMismatch),
		errors.Is(err, ErrPromotionSessionInvalidated),
		errors.Is(err, ErrPromotionAlreadyConsumed),
		errors.Is(err, ErrPromotionWrongSession),
		errors.Is(err, ErrPromotionWrongController),
		errors.Is(err, ErrPromotionSessionNotCompleted):
		// Permanent: stop the worker.
		w.mu.Lock()
		w.state = wsStale
		w.terminal = true
		w.mu.Unlock()
		return false
	default:
		// Temporary: retry without repeating the completed reconstruction.
		w.sleep(ctx, w.cfg.MetadataPollInterval)
		return ctx.Err() == nil
	}
}

// scheduleNext determines when to invoke the next orchestrator Execute
// based on the session's progress.
func (w *ReconstructionWorker) scheduleNext(ctx context.Context, progress SessionProgress) bool {
	// Check the controller's lifecycle state before scheduling.
	if w.checkTerminalLifecycle() {
		return false
	}

	var retryNotBefore time.Time
	if !progress.Delegated() {
		w.sleep(ctx, w.cfg.PacingDelay)
		return ctx.Err() == nil
	}
	if progress.Phase() == 0 {
		if bp := progress.Baseline(); bp != nil {
			retryNotBefore = bp.RetryNotBefore()
		}
	} else {
		if cp := progress.CatchUp(); cp != nil {
			retryNotBefore = cp.RetryNotBefore()
		}
	}

	if !retryNotBefore.IsZero() {
		now := w.clock()
		delay := retryNotBefore.Sub(now)
		if delay > 0 {
			w.sleep(ctx, delay)
			return ctx.Err() == nil
		}
		return true
	}

	w.sleep(ctx, w.cfg.PacingDelay)
	return ctx.Err() == nil
}

// constructOrchestrator registers the reconstruction session through the
// restricted registrar and constructs the CatchUpOrchestrator. It is called
// once (the first time the worker enters wsSyncing).
func (w *ReconstructionWorker) constructOrchestrator() bool {
	// Read the current authorization target.
	reqCtx, authorized, err := w.deps.Controller.BootstrapAuthorizationSnapshot()
	if err != nil || !authorized {
		return false
	}

	// Register the session through the restricted registrar.
	if w.session == nil {
		w.session = w.deps.Registrar.Register(w.cfg.NodeID, w.cfg.SessionID, reqCtx)
		if w.session == nil {
			return false
		}
	}

	sessionHandle := w.session.Handle()
	orch, err := w.deps.OrchestratorFactory.New(&OrchestratorConfig{
		Coordinator:        w.cfg.Coordinator,
		Selector:           w.deps.Selector,
		AuthSource:         w.deps.Controller,
		LocalNodeID:        w.cfg.NodeID,
		SessionID:          w.cfg.SessionID,
		SessionHandle:      sessionHandle,
		ControllerIdentity: NewControllerIdentity(w.deps.Controller),
		Clock:              w.clock,
	})
	if err != nil {
		return false
	}

	w.mu.Lock()
	w.orch = orch
	w.mu.Unlock()
	return true
}

// sleep waits for the given duration or until the context is cancelled.
func (w *ReconstructionWorker) sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// advanceBackoff returns the next exponential-backoff value for the given
// current value and configured initial/maximum delays. The doubling is
// performed with overflow-checked arithmetic: if the current value would
// overflow time.Duration (an int64 nanoseconds) when doubled, the value is
// clamped directly to the maximum. This guarantees the multiplication can
// never overflow before saturation to the cap.
func advanceBackoff(current, initial, maxDelay time.Duration) time.Duration {
	if current == 0 {
		return initial
	}
	// Check for overflow before doubling: if current > maxDelay/2, then
	// current*2 would exceed maxDelay, so clamp to maxDelay (and avoid the
	// potential int64 overflow when current is near MaxInt64).
	if current >= maxDelay/2 {
		return maxDelay
	}
	next := current * 2
	if next > maxDelay {
		next = maxDelay
	}
	return next
}

// applyJoinBackoff advances the join exponential backoff (overflow-safe).
func (w *ReconstructionWorker) applyJoinBackoff() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.joinBackoff = advanceBackoff(w.joinBackoff, w.cfg.JoinBackoffDelay, w.cfg.MaxJoinBackoffDelay)
}

// applyNoSourceBackoff advances the no-source exponential backoff
// (overflow-safe).
func (w *ReconstructionWorker) applyNoSourceBackoff() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.noSourceBackoff = advanceBackoff(w.noSourceBackoff, w.cfg.NoSourceBackoffDelay, w.cfg.MaxNoSourceBackoffDelay)
}

// String returns a human-readable name for the worker state.
func (s workerState) String() string {
	switch s {
	case wsStarting:
		return "starting"
	case wsJoining:
		return "joining"
	case wsSyncing:
		return "syncing"
	case wsReady:
		return "ready"
	case wsStale:
		return "stale"
	default:
		return "unknown"
	}
}
