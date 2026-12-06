// Package antientropy: bounded, caller-driven bootstrap sweeps
// (Milestone 5B, Stage 3C.1).
//
// A BootstrapSweep composes multiple Stage 2 FetchBootstrapBaseline page
// transfers into a bounded, resumable inventory sweep for an already-authorized
// SYNCING replica. It is the transport-and-accounting mechanism for initial
// bootstrap reconstruction; it is NOT a background worker, NOT an automatic
// retry scheduler, NOT a synchronization-completion authority, and NOT a READY
// promotion mechanism (those belong to Stages 3C.2, 3C.3, and 3D).
//
// Key properties:
//
//   - Bounded: each Execute invocation processes at most MaxPages pages within
//     a total execution budget (derived from the caller's context). Each
//     individual Stage 2 network request uses its own request-timeout policy.
//   - Resumable: the exclusive inventory cursor is advanced only after a
//     fully completed and authorized page; a failed or partial page never
//     advances the cursor. A subsequent Execute invocation resumes from the
//     saved cursor.
//   - Pinned: the authoritative cluster/epoch target is fixed at sweep
//     creation and is the single epoch the entire sweep is bound to. The
//     target is revalidated against the current authorization snapshot before
//     each page and at the progress-commit boundary, so a concurrent epoch
//     change or revocation is observed and the page (or the progress commit)
//     is failed — the sweep is never silently retargeted.
//   - Idempotent: the store's ON CONFLICT DO NOTHING insert makes repeated
//     page attempts safe. Already-installed records are recognized as
//     AlreadyPresent on a retry.
//   - No promotion: a completed inventory pass leaves the requester SYNCING.
//     A terminal page establishes that this particular inventory traversal
//     reached its end under the accepted page-processing contract; it does
//     NOT establish a frozen distributed snapshot, complete coverage, cluster-
//     wide convergence, or authorization to transition to READY.
//   - In-memory: sweep cursor, progress, and accounting are in-memory only.
//     A process restart restarts reconstruction from the beginning of the
//     inventory. Already-installed records remain protected by the
//     idempotent installation contract.
package antientropy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/telemetry"
)

// BootstrapSweepConfig holds the validated configuration for a BootstrapSweep.
// The limits are finite and positive; they bound the work a single Execute
// invocation may perform.
type BootstrapSweepConfig struct {
	// MaxPages is the maximum number of inventory pages a single Execute
	// invocation may attempt. It must be between 1 and 64 (the same bound as
	// the ordinary anti-entropy MaxPagesPerPeer).
	MaxPages int

	// PageSize is the maximum number of IDs per inventory page. It must be
	// between 1 and 1024 (the same bound as the ordinary anti-entropy
	// PageSize).
	PageSize int

	// ExecutionBudget is the total execution wall-clock budget for a single
	// Execute invocation. It must be positive and finite. The effective
	// budget is the minimum of this value and the caller's context deadline:
	// a caller context that expires before the budget elapses dominates (a
	// caller cancellation is always reported as cancelled, not
	// budget-exhausted).
	ExecutionBudget time.Duration
}

// Validate checks the sweep configuration for out-of-range values.
func (c BootstrapSweepConfig) Validate() error {
	if c.MaxPages < 1 || c.MaxPages > 64 {
		return fmt.Errorf("sweep max pages must be between 1 and 64 (got %d)", c.MaxPages)
	}
	if c.PageSize < 1 || c.PageSize > 1024 {
		return fmt.Errorf("sweep page size must be between 1 and 1024 (got %d)", c.PageSize)
	}
	if c.ExecutionBudget <= 0 {
		return fmt.Errorf("sweep execution budget must be positive (got %v)", c.ExecutionBudget)
	}
	return nil
}

// BootstrapSweepOutcome is the typed terminal outcome of a single Execute
// invocation. It distinguishes the different conditions so that Stage 3C.2
// (retry coordination, backoff, failover) can make decisions without parsing
// error-message strings.
type BootstrapSweepOutcome int

// Bootstrap sweep outcomes.
const (
	// OutcomePassComplete: the inventory pass reached its terminal page
	// (HasMore=false) with a fully completed and authorized page. The sweep
	// is marked complete. This is NOT synchronization completion (see the
	// package-level doc comment); it is the end of one inventory traversal
	// under the accepted page-processing contract.
	OutcomePassComplete BootstrapSweepOutcome = iota

	// OutcomePageBudgetExhausted: the page-attempt budget was exhausted while
	// HasMore is still true (the remote inventory continues beyond the
	// budget). The saved cursor is preserved for the next invocation; this
	// is NOT a completed pass.
	OutcomePageBudgetExhausted

	// OutcomeExecutionBudgetExhausted: the total execution wall-clock budget
	// expired (or the sweep-owned derived context deadline was reached) while
	// work remains. The saved cursor is preserved for the next invocation.
	OutcomeExecutionBudgetExhausted

	// OutcomePageFailed: a page failed (a fetch or install error, a conflict,
	// or a commit-guard rejection) or was partially committed. The cursor is
	// NOT advanced; the next invocation resumes from the same cursor. No
	// automatic retry is performed within this invocation.
	OutcomePageFailed

	// OutcomeAuthorizationUnavailable: the requester's bootstrap authorization
	// was unavailable (not SYNCING, unbound, stale, stopped, or a missing
	// authorization dependency) when the sweep attempted to pin or revalidate
	// the target. No page transfer was performed.
	OutcomeAuthorizationUnavailable

	// OutcomeAuthorizationChanged: the requester's current authorization target
	// differs from the original pinned sweep target (an epoch or cluster change
	// linearized between the pin and a boundary), or the authorization became
	// unavailable after a target was established. The cursor is preserved.
	OutcomeAuthorizationChanged

	// OutcomeCancelled: the caller's context was cancelled or the caller's
	// deadline expired during the sweep. The saved cursor is preserved.
	OutcomeCancelled

	// OutcomeInvalidInput: the sweep input is invalid (a nil or incomplete
	// selection result, a nil engine, a missing or invalid sweep target, or a
	// missing required dependency). No work is performed.
	OutcomeInvalidInput

	// OutcomeConcurrentExecution: a concurrent Execute invocation is already
	// in progress for this sweep. The call is rejected without performing
	// any work (explicit busy-rejection contract).
	OutcomeConcurrentExecution
)

// String returns a human-readable name for the outcome.
func (o BootstrapSweepOutcome) String() string {
	switch o {
	case OutcomePassComplete:
		return "pass-complete"
	case OutcomePageBudgetExhausted:
		return "page-budget-exhausted"
	case OutcomeExecutionBudgetExhausted:
		return "execution-budget-exhausted"
	case OutcomePageFailed:
		return "page-failed"
	case OutcomeAuthorizationUnavailable:
		return "authorization-unavailable"
	case OutcomeAuthorizationChanged:
		return "authorization-changed"
	case OutcomeCancelled:
		return "cancelled"
	case OutcomeInvalidInput:
		return "invalid-input"
	case OutcomeConcurrentExecution:
		return "concurrent-execution"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// BootstrapSweepIdentity is the fixed, validated identity of a bootstrap
// sweep. It pins the authoritative target and the source for the lifetime
// of the sweep. A cursor from one source must never be reused against another
// source or address; a new sweep (a new identity) begins with an empty
// exclusive inventory cursor.
type BootstrapSweepIdentity struct {
	// ClusterID is the authoritative cluster ID (the original pinned target).
	ClusterID string
	// EpochID is the authoritative epoch ID (the original pinned target).
	EpochID string
	// SourcePodID is the canonical source pod identity (e.g. "gossipgrid-0").
	SourcePodID string
	// ExpectedIdentity is the expected authenticated certificate DNS identity
	// of the source (e.g. "gossipgrid-0.<identitySuffix>").
	ExpectedIdentity string
	// DialAddr is the normalized source dial address (e.g.
	// "gossipgrid-0.<identitySuffix>:8443").
	DialAddr string
}

// Validate checks the sweep identity for completeness and consistency.
func (id BootstrapSweepIdentity) Validate() error {
	if id.ClusterID == "" {
		return errors.New("sweep identity: cluster ID must be nonempty")
	}
	if id.EpochID == "" {
		return errors.New("sweep identity: epoch ID must be nonempty")
	}
	if id.SourcePodID == "" {
		return errors.New("sweep identity: source pod ID must be nonempty")
	}
	if id.ExpectedIdentity == "" {
		return errors.New("sweep identity: expected identity must be nonempty")
	}
	if id.DialAddr == "" {
		return errors.New("sweep identity: dial address must be nonempty")
	}
	return nil
}

// BootstrapSweepRecordCounts is a compact, bounded, cumulative record-level
// accounting structure for a bootstrap sweep (Milestone 5B, Stage 3C.1,
// section 4). It consumes the actual BootstrapPageResult record categories
// without retaining unbounded ID slices.
//
// The counters distinguish two levels:
//
//   - Work reported by attempted pages: Inventoried, Missing, Fetched,
//     ConfirmedAbsent. These are the page-level observations (the source
//     advertised the IDs, the local store was missing them, the source
//     served them, or the source confirmed their absence). A failed,
//     malformed, or progress-rejected page attempt still contributes these
//     counts (the work was reported by the attempted page, even if the page
//     did not complete or the cursor did not advance).
//   - Actual committed record dispositions: Inserted, AlreadyPresent,
//     Expired, Conflict. These are the record-level outcomes of the
//     guarded, transactional install. A committed Inserted record is counted
//     even when the progress commit for its page later fails (the record
//     was durably committed by an earlier successful batch; it is preserved,
//     not rolled back). A rolled-back batch's records are NOT counted as
//     inserted (the transaction's BootstrapInsertResult only reports
//     Inserted for committed rows).
//
// These are CUMULATIVE counters, NOT unique-record counts: repeated attempts
// may encounter the same inventoried ID or already-present record more than
// once (e.g. a failed page retried on the next invocation re-inventories the
// same IDs). They are diagnostic only; they are NOT proof of convergence,
// complete retained-record coverage, or synchronization completion.
type BootstrapSweepRecordCounts struct {
	// Inventoried is the cumulative count of IDs reported in inventory pages
	// across all attempted pages (including failed and progress-rejected
	// pages). Not necessarily unique.
	Inventoried int
	// Missing is the cumulative count of IDs that were in a page but absent
	// from the local store at the diff, across all attempted pages. Not
	// necessarily unique.
	Missing int
	// Fetched is the cumulative count of IDs fetched from the source across
	// all attempted pages. Not necessarily unique.
	Fetched int
	// Inserted is the cumulative count of records actually committed locally
	// (new rows created by a successful guarded, transactional install). A
	// committed record is counted even when its page's progress commit
	// later fails (the record is preserved, not rolled back). A rolled-back
	// batch is not counted. Not necessarily unique.
	Inserted int
	// AlreadyPresent is the cumulative count of records that were already
	// present locally with identical content (idempotent no-ops), across all
	// attempted pages. A retry of a partially-committed page re-recognizes
	// the already-committed records as AlreadyPresent. Not necessarily unique.
	AlreadyPresent int
	// Expired is the cumulative count of records that were skipped because
	// they were expired on the requester side at the install boundary
	// (retention threshold). Not necessarily unique.
	Expired int
	// ConfirmedAbsent is the cumulative count of records that the source
	// confirmed were absent or expired (the 404 reconciliation reported them;
	// they were not fetched). Not necessarily unique.
	ConfirmedAbsent int
	// Conflict is the cumulative count of records that conflicted with a
	// different local row (an immutable content conflict; the local row was
	// preserved and the batch was rolled back). Not necessarily unique.
	Conflict int
}

// BootstrapSweepProgress is a concurrency-safe, in-memory, point-in-time view
// of the sweep's progress and accounting. It is returned by Snapshot() and
// carries only bounded, non-sensitive diagnostic data (counts, a cursor string,
// and a last-error string). It never carries credentials, private keys, or
// message contents.
//
// Cumulative attempt counters are NOT unique-message counts: repeated attempts
// may encounter previously inventoried IDs or already-present records, so a
// counter may count the same ID more than once. These counters are diagnostic
// only; they are NOT proof of convergence, complete retained-record coverage,
// or synchronization completion.
type BootstrapSweepProgress struct {
	// ClusterID and EpochID are the original pinned sweep target.
	ClusterID string
	EpochID   string
	// SourcePodID is the fixed source identity.
	SourcePodID string

	// Cursor is the current exclusive inventory cursor. It is empty at the
	// start of a new sweep and at a completed pass (the terminal page carries
	// no further cursor). It is the position from which the next Execute
	// invocation will resume.
	Cursor string

	// PagesAttempted is the total number of page transfers attempted across
	// all Execute invocations (including failed and partial pages).
	PagesAttempted int

	// PagesCompleted is the total number of fully completed and authorized
	// pages (the pages that advanced the cursor or completed the pass).
	PagesCompleted int

	// FailedPages is the total number of failed or partially committed pages
	// (pages that did NOT advance the cursor).
	FailedPages int

	// PassComplete is true when the inventory pass reached its terminal page
	// (HasMore=false) with a fully completed and authorized page. A page-budget
	// boundary does NOT set this flag. A completed pass is NOT synchronization
	// completion (see the package-level doc comment).
	PassComplete bool

	// Records is the cumulative record-level accounting (the bounded,
	// cumulative record counters; see BootstrapSweepRecordCounts). It is
	// published atomically with the cursor and the page counters (the
	// Snapshot reads all fields under a single mutex).
	Records BootstrapSweepRecordCounts

	// LastError is a short, stable diagnostic string describing the last
	// applicable outcome or error (empty on success).
	LastError string
}

// BootstrapSweep is a bounded, caller-driven, resumable inventory sweep for an
// already-authorized SYNCING replica (Milestone 5B, Stage 3C.1). It composes
// multiple Stage 2 page transfers into a bounded sweep pinned to a fixed source
// and authoritative target.
//
// The sweep is NOT a background worker: the caller invokes Execute explicitly,
// each time for a bounded slice of the sweep. It is NOT an automatic retry
// scheduler (Stage 3C.2), NOT a synchronization-completion authority (Stage
// 3C.3), and NOT a READY promotion mechanism (Stage 3D).
//
// Concurrency contract: a single sweep does not permit overlapping Execute
// invocations that process the same cursor concurrently. A concurrent Execute
// call while one is in progress is rejected with OutcomeConcurrentExecution
// (explicit busy-rejection). The progress snapshot is safe to inspect
// concurrently (Snapshot reads under a mutex). The progress mutex is NOT held
// across network requests (the mutex is held only for the short in-memory
// accounting operations).
//
// Time budget semantics: the total execution budget is enforced through a
// derived context deadline. A blocking dependency that ignores its context is
// not bounded by the sweep's deadline; the sweep cannot force an uncooperative
// goroutine to terminate. Each individual Stage 2 network request uses its own
// request-timeout policy (the peertls client's per-HTTP-request timeout).
type BootstrapSweep struct {
	cfg      BootstrapSweepConfig
	identity BootstrapSweepIdentity
	engine   *Engine
	target   lifecycle.RequestContext // the original pinned sweep target

	mu             sync.Mutex
	cursor         string
	records        BootstrapSweepRecordCounts
	pagesAttempted int
	pagesCompleted int
	failedPages    int
	passComplete   bool
	lastError      string
	executing      bool // true while an Execute invocation is in progress
}

// NewBootstrapSweep creates a new bootstrap sweep pinned to the given selection
// result, engine, and local node identity. The selection result must be a
// successful, complete, consistent Stage 3B SelectionResult (OutcomeSelected
// with a non-nil Candidate and a valid Observation). The engine must be
// non-nil and must have the bootstrap admission check, authorization source,
// and commit guard configured (the production bootstrap wiring; a missing
// dependency is rejected with OutcomeInvalidInput at the first Execute
// invocation). The localNodeID is the local replica's canonical pod identity
// (e.g. "gossipgrid-1"); it is the trusted local identity supplied through
// the application composition boundary and is used for the self-exclusion
// check in the observation validator.
//
// The sweep starts with an empty exclusive inventory cursor (a new sweep begins
// at the beginning of the inventory). The source and target are fixed for the
// lifetime of the sweep.
//
// It returns an error when the selection result is invalid, the engine is
// nil, the configuration is invalid, the local node ID is empty, or the sweep
// identity cannot be established from the selection result.
//
// Observation validation (section 5): the selection result is a publicly
// constructible value and is NOT treated as an unforgeable token. The complete,
// shared, fail-closed observation contract is applied at construction
// (lifecycle.ValidateBootstrapSourceObservation, the same strict contract the
// production bootstrap-source selector applies): successful selection outcome,
// complete candidate, a valid and nonexpired observation, matching pinned
// cluster/epoch, matching reported cluster/epoch, matching authenticated
// expected identity, matching reported canonical PodID, an eligible
// READY/DEGRADED state, BootstrapSourceEligible=true, consistent readiness, and
// self-exclusion. The self-exclusion check uses the supplied localNodeID
// (the local replica's canonical identity) to reject a source observation
// that identifies the local replica as the bootstrap source. The candidate's
// dial address is validated and normalized using the existing shared
// normalization (lifecycle.NormalizeDialAddr; no new parser is introduced).
// The observation need not remain valid throughout a long sweep; it is
// validated only at construction.
func NewBootstrapSweep(
	cfg BootstrapSweepConfig,
	sel *lifecycle.SelectionResult,
	engine *Engine,
	localNodeID string,
) (*BootstrapSweep, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if engine == nil {
		return nil, errors.New("sweep: engine must be non-nil")
	}
	if sel == nil {
		return nil, errors.New("sweep: selection result must be non-nil")
	}
	if localNodeID == "" {
		return nil, errors.New("sweep: local node ID must be nonempty (trusted local identity for self-exclusion)")
	}
	// The complete, shared, fail-closed observation contract (section 5): a
	// publicly-constructible SelectionResult must pass the strict observation
	// validator (validity, state, eligibility, readiness, reported/pinned
	// cluster/epoch agreement, identity agreement, canonical PodID agreement,
	// self-exclusion) before it may authorize a sweep. The self-exclusion
	// check uses the supplied localNodeID.
	if err := lifecycle.ValidateBootstrapSourceObservation(sel, sel.Target, localNodeID); err != nil {
		return nil, fmt.Errorf("sweep: %w", err)
	}
	// Validate and normalize the dial address using the existing shared
	// normalization (no new parser). The normalized address is the one the
	// sweep dials, so the stored identity always agrees with the selector's
	// candidate convention.
	normAddr, err := lifecycle.NormalizeDialAddr(sel.Candidate.DialAddr)
	if err != nil {
		return nil, fmt.Errorf("sweep: candidate dial address %q: %w", sel.Candidate.DialAddr, err)
	}

	id := BootstrapSweepIdentity{
		ClusterID:        sel.Target.ClusterID,
		EpochID:          sel.Target.EpochID,
		SourcePodID:      sel.Candidate.PodIdentity,
		ExpectedIdentity: sel.Candidate.ExpectedIdentity,
		DialAddr:         normAddr,
	}
	if err := id.Validate(); err != nil {
		return nil, err
	}

	return &BootstrapSweep{
		cfg:      cfg,
		identity: id,
		engine:   engine,
		target:   lifecycle.RequestContext{ClusterID: sel.Target.ClusterID, EpochID: sel.Target.EpochID},
	}, nil
}

// Execute performs one bounded execution invocation of the sweep: it processes
// up to cfg.MaxPages inventory pages within the execution budget (the minimum
// of cfg.ExecutionBudget and the caller's context deadline) and returns a
// typed BootstrapSweepResult describing the outcome.
//
// The method is NOT idempotent in the sense of re-executing work: if the sweep
// is already complete (passComplete is true), Execute returns
// OutcomePassComplete immediately without performing any transfer work or
// double-counting completion. A concurrent Execute invocation (while one is in
// progress) is rejected with OutcomeConcurrentExecution.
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
//   - delete or reset the database.
//
// A completed inventory pass leaves the requester SYNCING (no promotion).
func (s *BootstrapSweep) Execute(ctx context.Context) BootstrapSweepResult {
	// Check the caller context first: a cancelled caller dominates all other
	// outcomes (a simultaneous caller cancellation is reported as cancelled,
	// not budget-exhausted).
	if err := ctx.Err(); err != nil {
		return s.result(OutcomeCancelled, err)
	}

	// Validate the sweep identity (defensive; validated at construction).
	if err := s.identity.Validate(); err != nil {
		return s.result(OutcomeInvalidInput, err)
	}

	// Check for concurrent execution (explicit busy-rejection contract).
	s.mu.Lock()
	if s.executing {
		s.mu.Unlock()
		return s.result(OutcomeConcurrentExecution, errors.New("sweep: a concurrent Execute invocation is already in progress"))
	}
	if s.passComplete {
		// Idempotent: a completed sweep does not repeat transfer work.
		s.mu.Unlock()
		return s.result(OutcomePassComplete, nil)
	}
	s.executing = true
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.executing = false
		s.mu.Unlock()
	}()

	// Apply the execution budget as a derived context deadline. The caller's
	// context is the sole authority for the OutcomeCancelled outcome; the
	// sweep-owned derived context is the sole authority for
	// OutcomeExecutionBudgetExhausted.
	callerCtx := ctx
	execCtx, cancel := context.WithTimeout(callerCtx, s.cfg.ExecutionBudget)
	defer cancel()

	// terminal returns the appropriate terminal outcome for the current context
	// state, or a zero-value BootstrapSweepResult (Outcome is the zero value,
	// which is OutcomePassComplete but is not a valid "continue" sentinel) when
	// the sweep may continue. The caller context is checked before the sweep-
	// owned deadline so that a simultaneous caller cancellation is reported as
	// cancelled rather than budget-exhausted. The zero-value Outcome is not
	// returned to the caller; it is only used to distinguish "terminal" from
	// "continue" inside this method.
	terminal := func() (BootstrapSweepResult, bool) {
		if err := callerCtx.Err(); err != nil {
			return s.result(OutcomeCancelled, err), true
		}
		if err := execCtx.Err(); err != nil {
			return s.result(OutcomeExecutionBudgetExhausted, err), true
		}
		return BootstrapSweepResult{}, false
	}

	// Strict dependency contract (section 3 and Stage 3D section 1): the
	// strict sweep path requires ALL THREE bootstrap engine dependencies to
	// be present AND, when the engine's bootstrap binding is established
	// (promotion-enabled construction), to match the bound controller by
	// concrete pointer identity. The dependencies are captured ONCE into an
	// immutable bundle at the start of Execute (a single short critical
	// section under the engine's mutex), and the same bundle is used
	// throughout the entire sweep execution invocation — the initial pin,
	// every revalidation boundary, every inventory/fetch/install request,
	// and the progress commit. A concurrent setter that changes a dependency
	// after the initial capture CANNOT affect this invocation: the strict
	// sweep uses the captured bundle, not a fresh re-read from engine.mu, so
	// a missing or changed dependency cannot cause the sweep to fall back
	// to the legacy nil-guard / nil-source passthrough at a later boundary.
	// A missing dependency or a binding mismatch is rejected before any
	// transfer work.
	engine := s.engine
	deps, err := engine.captureSweepDependencies()
	if err != nil {
		return s.result(OutcomeInvalidInput, err)
	}
	// Construct the authorization policy for the strict sweep path (section 1):
	// the policy uses the CAPTURED dependencies from the bundle (strict=true:
	// a nil dependency is fail-closed; no legacy nil-guard / nil-source
	// passthrough at a later boundary). The same policy is used for every
	// page in this invocation, so a concurrent setter that changes an
	// engine dependency after the initial capture cannot affect this
	// invocation.
	pagePolicy := &sweepAuthorizationPolicy{
		admissionCheck: deps.admissionCheck,
		authSource:     deps.authSource,
		bootstrapGuard: deps.bootstrapGuard,
		strict:         true,
	}

	// Pin the original sweep target against the current authorization snapshot
	// (the captured authorization source from the dependency bundle). The
	// original target must match the current authoritative metadata and binding
	// (a mismatch means the epoch changed since the sweep was created or the
	// authorization became unavailable). The strict sweep path NEVER yields a
	// zero context: the authorization source is required and a not-authorized
	// snapshot is rejected, so a zero expected context cannot reach the page
	// method or the progress commit.
	//
	// The derived execution context (not the caller context) is used for the
	// initial pin call (section 3): the caller context is the sole authority
	// for OutcomeCancelled, and the execution context is the sole authority
	// for OutcomeExecutionBudgetExhausted.
	expected, err := engine.pinBootstrapAuthStrict(execCtx, deps)
	if err != nil {
		if term, done := terminal(); done {
			return term
		}
		switch classifyAuthError(err) {
		case authErrChanged:
			return s.result(OutcomeAuthorizationChanged, err)
		case authErrUnavailable:
			return s.result(OutcomeAuthorizationUnavailable, err)
		}
		return s.result(OutcomePageFailed, err)
	}
	// A zero expected context (should not occur when the source is set and
	// authorized) is rejected fail-closed: the strict sweep must never proceed
	// with a zero RequestContext.
	if expected.ClusterID == "" || expected.EpochID == "" {
		return s.result(OutcomeAuthorizationUnavailable, errors.New("sweep: bootstrap authorization snapshot returned an empty context (fail-closed)"))
	}
	// The current authoritative target must match the ORIGINAL nonempty sweep
	// target (a mismatch means the epoch changed since the sweep was created).
	// A mismatch is NEVER silently retargeted: the sweep is bound to the
	// original target and a changed authorization is a terminal
	// OutcomeAuthorizationChanged.
	if expected.ClusterID != s.target.ClusterID || expected.EpochID != s.target.EpochID {
		return s.result(OutcomeAuthorizationChanged, fmt.Errorf(
			"sweep: original target %s/%s does not match current authorization %s/%s",
			s.target.ClusterID, s.target.EpochID, expected.ClusterID, expected.EpochID,
		))
	}

	// Revalidate before the first page (the captured authorization source from
	// the dependency bundle). The derived execution context is used for
	// authorization operations: the caller context is the sole authority for
	// OutcomeCancelled, and the execution context is the sole authority for
	// OutcomeExecutionBudgetExhausted.
	if err := engine.revalidateBootstrapAuthStrict(execCtx, deps, expected); err != nil {
		if term, done := terminal(); done {
			return term
		}
		switch classifyAuthError(err) {
		case authErrChanged:
			return s.result(OutcomeAuthorizationChanged, err)
		case authErrUnavailable:
			return s.result(OutcomeAuthorizationUnavailable, err)
		}
		return s.result(OutcomePageFailed, err)
	}

	// Execute the bounded page loop.
	pages := 0
	for pages < s.cfg.MaxPages {
		if term, done := terminal(); done {
			return term
		}

		after := s.snapshotCursor()

		// Invoke the common, consolidated Stage 2 page transfer with the
		// caller-pinned sweep target and the strict authorization policy
		// (constructed from the captured dependency bundle; strict=true).
		// The page method revalidates the pinned context at every boundary
		// (inventory, fetch batches, commit) using the captured dependencies,
		// and the commit guard revalidates at the write boundary. A revocation
		// or epoch change at a boundary fails the page (no data installed or
		// no progress advanced). The expected context (the original nonempty
		// sweep target) is passed so the original target reaches every
		// inventory/fetch/retry/commit boundary. The strict policy never
		// falls back to a legacy nil-guard / nil-source passthrough.
		pageResult := engine.processBootstrapPage(
			execCtx,
			pagePolicy,
			s.identity.DialAddr,
			s.identity.ExpectedIdentity,
			after,
			s.cfg.PageSize,
			expected,
		)

		// Validate the page result (section 6) BEFORE accounting: a malformed
		// or inconsistent result fails without advancing progress. The engine
		// never returns a nil *BootstrapPageResult (a nil inventory response is
		// converted to a non-nil result with an error), but the nil check is
		// defensive.
		if verr := s.validatePageResult(pageResult, after); verr != nil {
			// Malformed result: account for the attempted page's reported
			// record work and increment FailedPages exactly once. The cursor
			// and completed-page counter are NOT advanced.
			s.mu.Lock()
			s.pagesAttempted++
			s.failedPages++
			s.lastError = verr.Error()
			s.records.addPage(pageResult)
			s.mu.Unlock()
			if term, done := terminal(); done {
				return term
			}
			return s.result(OutcomePageFailed, verr)
		}

		// Record the attempt (counted regardless of outcome).
		s.mu.Lock()
		s.pagesAttempted++
		s.mu.Unlock()

		// Determine the page outcome.
		if !pageResult.Completed {
			// A failed or partial page: the cursor is NOT advanced. Record the
			// failure, account for the attempted page's reported record work
			// (section 1: exactly-once for every attempted page), and stop the
			// invocation (no automatic retry within the same invocation; retry
			// scheduling belongs to Stage 3C.2).
			//
			// The record accounting is independent of cursor progression: a
			// failed page's legitimately committed Inserted records ARE counted
			// (they were durably committed by an earlier successful batch; they
			// are preserved, not rolled back). A rolled-back batch's records are
			// NOT counted (the transaction reports Inserted only for committed
			// rows).
			var pageErr error
			if pageResult.Error != nil {
				pageErr = pageResult.Error
			}
			s.mu.Lock()
			s.failedPages++
			s.lastError = s.pageFailureDiagnostic(pageResult)
			s.records.addPage(pageResult)
			s.mu.Unlock()

			// Check terminal context precedence before classifying the failure
			// (section 2): a caller cancellation or sweep-owned deadline that
			// linearized at or after the page failure dominates over any
			// error-based classification.
			if term, done := terminal(); done {
				return term
			}

			// Classify the page failure using the terminal() results and
			// typed authorization errors (section 2, section 4). An individual
			// transport request returning context.DeadlineExceeded (or
			// context.Canceled) while BOTH parent contexts remain live is a
			// page failure, NOT total sweep-budget exhaustion: the caller
			// context and the derived execution context are the authoritative
			// sources for cancellation and total execution-budget
			// classification.
			if pageErr != nil {
				switch classifyAuthError(pageErr) {
				case authErrChanged:
					return s.result(OutcomeAuthorizationChanged, pageErr)
				case authErrUnavailable:
					return s.result(OutcomeAuthorizationUnavailable, pageErr)
				}
			}
			return s.result(OutcomePageFailed, s.wrapPageError(pageResult))
		}

		// The page is fully completed and authorized. Commit the progress
		// (cursor advancement, completed-page accounting, record accounting,
		// and terminal-pass completion) atomically under the bootstrap
		// authorization guard (section 3): the guard revalidates the original
		// pinned target against the current authorization snapshot and only
		// advances the cursor when the authorization is still valid. A
		// revocation or epoch change that linearizes at the commit boundary
		// rejects the commit (the cursor and the page accounting are
		// preserved). The record counts are folded into the same atomic
		// commit (section 1).
		isTerminal := !pageResult.HasMore
		nextCursor := pageResult.NextCursor
		if cerr := s.commitProgress(execCtx, deps, expected, nextCursor, isTerminal, pageResult); cerr != nil {
			// The progress commit was rejected (revocation, epoch change, or
			// context cancellation/deadline observed at the commit boundary):
			// the cursor is NOT advanced and the page is not counted as
			// completed. Account for the attempted page's reported record
			// work independently (section 1): the already-installed records
			// are preserved (no rollback) and their counts are recorded.
			s.mu.Lock()
			s.failedPages++
			s.lastError = cerr.Error()
			s.records.addPage(pageResult)
			s.mu.Unlock()
			// Check terminal context precedence before classifying (section 2):
			// a caller cancellation or sweep-owned deadline dominates.
			if term, done := terminal(); done {
				return term
			}
			// A guard rejection before executing the callback is an
			// authorization failure; a store operation error inside the
			// callback is an ordinary page failure (section 4).
			switch classifyAuthError(cerr) {
			case authErrChanged:
				return s.result(OutcomeAuthorizationChanged, cerr)
			case authErrUnavailable:
				return s.result(OutcomeAuthorizationUnavailable, cerr)
			}
			return s.result(OutcomePageFailed, cerr)
		}

		// Milestone 6B Stage 2: the progress commit is the established
		// bootstrap commit boundary. Record ONLY after the commit was
		// accepted: page-level aggregate counts from the existing page
		// result (never ID lists), and — on a terminal page — the
		// pass-complete event captured from the sweep's cumulative
		// progress snapshot. A pass completion is NOT synchronization
		// completion. Observational; a nil recorder is a no-op.
		//
		// Authority association: the sweep carries its OWN pinned cluster/
		// epoch target (established at sweep creation and revalidated at
		// every page boundary above), and these events are recorded under
		// THAT established context — never under the recorder's cached
		// published context, which may have moved on since the sweep was
		// pinned.
		s.engine.tel.Load().RecordBootstrapWithAuthority(s.identity.SourcePodID, telemetry.OutcomeCommitted,
			telemetry.Counts{
				Inventoried:    len(pageResult.Inventoried),
				Missing:        len(pageResult.Missing),
				Fetched:        len(pageResult.Fetched),
				Inserted:       len(pageResult.Inserted),
				AlreadyPresent: len(pageResult.AlreadyPresent),
				Expired:        len(pageResult.Expired),
				Conflicts:      len(pageResult.Conflict),
				PagesCompleted: 1,
			}, "bootstrap page committed", s.target.ClusterID, s.target.EpochID)
		if isTerminal {
			snap := s.Snapshot()
			s.engine.tel.Load().RecordBootstrapWithAuthority(s.identity.SourcePodID, telemetry.OutcomeComplete,
				telemetry.Counts{
					Inventoried:    snap.Records.Inventoried,
					Missing:        snap.Records.Missing,
					Fetched:        snap.Records.Fetched,
					Inserted:       snap.Records.Inserted,
					AlreadyPresent: snap.Records.AlreadyPresent,
					Expired:        snap.Records.Expired,
					Conflicts:      snap.Records.Conflict,
					PagesCompleted: snap.PagesCompleted,
				}, "bootstrap inventory pass complete", s.target.ClusterID, s.target.EpochID)
		}

		pages++

		// Terminal page: the inventory pass is complete. Return the
		// pass-complete outcome. This is NOT synchronization completion.
		if isTerminal {
			return s.result(OutcomePassComplete, nil)
		}
	}

	// Page budget exhausted with more work remaining: the cursor is preserved
	// for the next invocation. This is NOT a completed pass.
	return s.result(OutcomePageBudgetExhausted, nil)
}

// pageFailureDiagnostic returns a bounded diagnostic string for a failed page
// result (the last applicable typed outcome). It does not retain unbounded
// data.
func (s *BootstrapSweep) pageFailureDiagnostic(p *BootstrapPageResult) string {
	if p == nil {
		return "page failure: nil page result"
	}
	if p.Error != nil {
		return p.Error.Error()
	}
	if len(p.Conflict) > 0 {
		return "unresolved conflict: " + p.Conflict[0]
	}
	return "page failure"
}

// wrapPageError returns a wrapped error for a failed page result, preserving
// the original underlying error using normal wrapping.
func (s *BootstrapSweep) wrapPageError(p *BootstrapPageResult) error {
	if p == nil {
		return errors.New("sweep: nil page result")
	}
	if p.Error != nil {
		return p.Error
	}
	if len(p.Conflict) > 0 {
		return fmt.Errorf("sweep: unresolved conflict: %v", p.Conflict)
	}
	return errors.New("sweep: page failed with no error or conflict")
}

// validatePageResult validates the consistency of a BootstrapPageResult before
// the sweep advances progress (section 6). It reuses the canonical inventory
// protocol's UUIDv7 and exclusive-cursor ordering rules to check the page's
// source, input cursor, completion, and cursor agreement. A malformed or
// inconsistent result returns an error (the page fails without advancing
// progress), so a malformed input cannot cause an infinite or nonadvancing
// sweep.
//
// Checks:
//
//   - the page's Peer must match the sweep's source (a cursor from one source
//     must not be reused against another);
//   - the page's InputCursor must match the requested after cursor;
//   - Completed=true requires Error==nil and Conflict empty;
//   - for a successfully completed nonterminal page (HasMore=true,
//     Completed=true):
//   - a nonempty inventoried ID list;
//   - a valid canonical NextCursor (UUIDv7, lowercase hyphenated);
//   - NextCursor equals the final inventoried ID;
//   - NextCursor advances strictly beyond the requested input cursor
//     (an equal or backward cursor is invalid);
//   - HasMore=false (terminal) requires an empty NextCursor (the
//     terminal-page empty-cursor semantics are preserved).
//
// The input cursor (after) is validated as a canonical UUIDv7 when nonempty.
// The transport-level cursor validation (in the peertls client) is preserved
// and is not duplicated here; this helper validates the result's consistency
// against the sweep's identity and the requested cursor.
func (s *BootstrapSweep) validatePageResult(pageResult *BootstrapPageResult, after string) error {
	if pageResult == nil {
		return errors.New("sweep: nil page result (inconsistent result)")
	}
	if pageResult.Peer.DialAddr != s.identity.DialAddr || pageResult.Peer.ExpectedIdentity != s.identity.ExpectedIdentity {
		return fmt.Errorf("sweep: page result source %s/%s does not match sweep source %s/%s",
			pageResult.Peer.DialAddr, pageResult.Peer.ExpectedIdentity, s.identity.DialAddr, s.identity.ExpectedIdentity)
	}
	if pageResult.InputCursor != after {
		return fmt.Errorf("sweep: page result input cursor %q does not match requested cursor %q",
			pageResult.InputCursor, after)
	}
	if pageResult.Completed && (pageResult.Error != nil || len(pageResult.Conflict) > 0) {
		return errors.New("sweep: page is completed but has an error or unresolved conflict (inconsistent result)")
	}
	// Validate the input cursor as a canonical UUIDv7 when nonempty.
	if after != "" {
		if err := validateCanonicalCursor(after); err != nil {
			return fmt.Errorf("sweep: input cursor %q: %w", after, err)
		}
	}
	if pageResult.HasMore {
		if pageResult.NextCursor == "" {
			return errors.New("sweep: page has more but NextCursor is empty (inconsistent result)")
		}
		// The NextCursor must be a valid canonical UUIDv7.
		if err := validateCanonicalCursor(pageResult.NextCursor); err != nil {
			return fmt.Errorf("sweep: NextCursor %q: %w", pageResult.NextCursor, err)
		}
		// For a successfully completed nonterminal page: the inventoried ID
		// list must be nonempty, the NextCursor must equal the final
		// inventoried ID, and the NextCursor must advance strictly beyond
		// the requested input cursor (an equal or backward cursor is invalid).
		if pageResult.Completed {
			if len(pageResult.Inventoried) == 0 {
				return errors.New("sweep: completed nonterminal page has an empty inventoried ID list (inconsistent result)")
			}
			finalID := pageResult.Inventoried[len(pageResult.Inventoried)-1]
			if pageResult.NextCursor != finalID {
				return fmt.Errorf("sweep: completed nonterminal page's NextCursor %q does not equal the final inventoried ID %q (inconsistent result)",
					pageResult.NextCursor, finalID)
			}
			if after != "" {
				if !cursorAdvancesStrictly(after, pageResult.NextCursor) {
					return fmt.Errorf("sweep: completed nonterminal page's NextCursor %q does not advance strictly beyond input cursor %q (equal or backward cursor is invalid)",
						pageResult.NextCursor, after)
				}
			}
		}
	} else if pageResult.NextCursor != "" {
		return errors.New("sweep: page is terminal but NextCursor is nonempty (inconsistent result)")
	}
	return nil
}

// validateCanonicalCursor checks that s is a valid canonical UUIDv7 in
// lowercase hyphenated form (the inventory protocol's cursor format). It
// reuses the same validation convention as the peertls client's
// validateCanonicalUUIDv7.
func validateCanonicalCursor(s string) error {
	u, err := uuid.Parse(s)
	if err != nil {
		return fmt.Errorf("%q is not a valid UUID", s)
	}
	if u.Version() != 7 {
		return fmt.Errorf("%q is not a UUIDv7 (version %d)", s, u.Version())
	}
	if u.String() != s {
		return fmt.Errorf("%q is not in canonical UUIDv7 form", s)
	}
	return nil
}

// cursorAdvancesStrictly returns true when next is strictly greater than
// after in the UUIDv7 time-ordered sort (the exclusive cursor ordering rule:
// the next cursor must be a later UUIDv7 than the requested cursor). A zero
// after (the first page) is always advanced past by any valid cursor.
func cursorAdvancesStrictly(after, next string) bool {
	if after == "" {
		return true
	}
	a, errA := uuid.Parse(after)
	n, errN := uuid.Parse(next)
	if errA != nil || errN != nil {
		return false
	}
	if a == n {
		return false // equal: not strictly advancing
	}
	// Compare by the time-sort bytes (big-endian 128-bit integer).
	aBytes := a[:]
	nBytes := n[:]
	for i := range aBytes {
		if aBytes[i] != nBytes[i] {
			return nBytes[i] > aBytes[i]
		}
	}
	return false // identical (should not reach here due to the a == n check)
}

// addPage folds the cumulative record accounting for a single attempted page
// into the sweep's cumulative counters (section 4). It consumes the actual
// BootstrapPageResult record categories (Inventoried, Missing, Fetched,
// Inserted, AlreadyPresent, Expired, ConfirmedAbsent, Conflict) using a compact
// value structure (not unbounded ID slices). It is called with s.mu held and
// performs a pure in-memory count — no network, no SQLite, no controller or
// machine lock. The counters are CUMULATIVE (not unique): repeated attempts may
// encounter the same inventoried ID or already-present record more than once.
// A committed Inserted record is counted even when its page's progress commit
// later fails (the record was durably committed by an earlier successful
// batch; it is preserved, not rolled back). A rolled-back batch's records are
// NOT counted (the transaction reports Inserted only for committed rows).
func (c *BootstrapSweepRecordCounts) addPage(p *BootstrapPageResult) {
	if p == nil {
		return
	}
	c.Inventoried += len(p.Inventoried)
	c.Missing += len(p.Missing)
	c.Fetched += len(p.Fetched)
	c.Inserted += len(p.Inserted)
	c.AlreadyPresent += len(p.AlreadyPresent)
	c.Expired += len(p.Expired)
	c.ConfirmedAbsent += len(p.ConfirmedAbsent)
	c.Conflict += len(p.Conflict)
}

// commitProgress is the local linearization point for a successful page
// progression (section 3 and section 4). It performs the complete, short,
// in-memory progress operation atomically within the bootstrap authorization
// guard callback:
//
//   - advance the cursor (or mark the pass complete),
//   - increment the completed-page accounting,
//   - clear the previous failure,
//   - record terminal-pass completion, and
//   - fold in the cumulative record accounting from the page's
//     BootstrapPageResult.
//
// The operation runs while holding the controller's bootstrap authorization
// read lock (c.mu RLock) and the lifecycle state machine's read lock (m.mu
// RLock), revalidating the original pinned sweep target against the current
// authorization snapshot. It reuses the engine's bootstrap commit guard
// (CommitUnderBootstrapAuthorization), which evaluates the complete bootstrap
// authorization decision (a bound, epoch-bound SYNCING replica with a fresh,
// valid, matching authoritative observation and a matching durable binding,
// not stopped) from a single locked snapshot and only runs the callback when
// that decision is authorized AND the expected context matches the current
// snapshot's metadata.
//
// Lock-order contract: Controller.mu (RLock) → Machine.mu (RLock) →
// BootstrapSweep.mu (Lock). The callback performs ONLY the short, in-memory
// progress mutation and does NOT re-read the admission check, the
// authorization source, or any other method that acquires Controller.mu or
// Machine.mu (both RWMutexes are non-reentrant). The callback does NOT perform
// network I/O or SQLite queries (the records were already committed by the
// guarded install; this is bookkeeping only).
//
// The derived execution context (ctx) is checked AFTER entering the guard
// callback and acquiring the sweep mutex (section 3): a cancellation or
// deadline that linearizes at the progress-commit boundary rejects the
// progression (the cursor and the record accounting are NOT advanced). A
// cancellation that linearizes after the progress is committed does not undo
// it (the committed progress is preserved). The strict sweep path has a
// non-nil guard (the guard is a required dependency, checked in Execute), so
// the commit always goes through the guard (no legacy nil-guard fallback).
//
// Record accounting (section 4): the cumulative record counters are advanced
// from the page's BootstrapPageResult record categories within the same atomic
// operation as the cursor. A committed Inserted record is counted even when
// the page's progress commit later fails (the record was durably committed by
// an earlier successful batch; it is preserved, not rolled back). A rolled-back
// batch's records are NOT counted (the transaction reports Inserted only for
// committed rows). The per-page scratch is reset before each page so each
// attempted page's counts are folded exactly once.
//
// The method returns a non-nil error when the commit is rejected (revocation,
// epoch change, or context cancellation/deadline observed at commit time). The
// caller must NOT count the page as completed and must NOT advance the cursor;
// the already-installed records are preserved (no rollback).
//
// Strict dependency contract (section 3): the progress commit uses the CAPTURED
// commit guard from the sweep dependency bundle (not a fresh re-read from
// engine.mu). The bundle is captured once at the start of Execute and is
// immutable for the duration of the invocation, so a concurrent setter that
// changes engine.bootstrapGuard after the initial capture cannot cause the
// in-progress invocation to fall back to the legacy nil-guard passthrough.
// The captured guard is always non-nil (a required dependency, checked in
// Execute); if it is somehow nil (defensive), the strict path fails closed
// rather than committing without the authorization boundary.
//
// The guarded-callback adapter (commitUnderGuardedCallback) distinguishes a
// pre-callback guard rejection (a typed authorization failure, wrapped with
// errBootstrapAuthUnavailable) from a callback-internal error (an ordinary
// page failure, preserved through normal wrapping). The progress callback is
// a short, in-memory mutation (no network, no SQLite), so a callback-internal
// error is unexpected; it is preserved as an ordinary page failure.
func (s *BootstrapSweep) commitProgress(ctx context.Context, deps *sweepDependencies, expected lifecycle.RequestContext, nextCursor string, isTerminal bool, pageResult *BootstrapPageResult) error {
	engine := s.engine

	// The captured commit guard from the dependency bundle. The strict sweep
	// path requires the guard (a required dependency, checked in Execute).
	// A nil guard (defensive; the production bootstrap wiring always sets it)
	// is fail-closed.
	guard := deps.bootstrapGuard
	if guard == nil {
		return fmt.Errorf("%w: missing required bootstrap dependency: bootstrapGuard", errBootstrapAuthUnavailable)
	}

	// Execute the complete, in-memory progress operation under the
	// controller's bootstrap authorization read lock and machine read lock
	// (the captured guard). The guard has already evaluated the complete
	// bootstrap authorization decision (a single locked snapshot: c.mu RLock +
	// m.mu RLock) and rejected the commit when the authority was no longer
	// valid or the expected context mismatched the current metadata. The
	// guarded-callback adapter distinguishes a pre-callback guard rejection
	// (a typed authorization failure) from a callback-internal error (an
	// ordinary page failure).
	return engine.commitUnderGuardedCallback(expected, guard, func() error {
		// Acquire the sweep mutex (section 3 lock order: Controller.mu →
		// Machine.mu → BootstrapSweep.mu).
		s.mu.Lock()
		// Check the derived execution context AFTER entering the guard and
		// acquiring the mutex: a cancellation or deadline that linearizes at
		// the progress-commit boundary rejects the progression (no cursor
		// advancement, no record accounting). A cancellation that linearizes
		// after the progress is committed does not undo it.
		if ctx.Err() != nil {
			s.mu.Unlock()
			return ctx.Err()
		}
		// Perform the complete, short, in-memory progress operation
		// atomically: advance the cursor (or mark the pass complete),
		// increment the completed-page accounting, clear the previous failure,
		// record terminal-pass completion, and fold in the cumulative record
		// accounting from the page's result.
		if isTerminal {
			// Terminal page: mark the pass complete. The cursor is empty
			// (the terminal page carries no further cursor).
			s.cursor = ""
			s.passComplete = true
		} else {
			s.cursor = nextCursor
		}
		s.pagesCompleted++
		s.lastError = ""
		s.records.addPage(pageResult)
		s.mu.Unlock()
		return nil
	})
}

// snapshotCursor returns the current exclusive inventory cursor (for use as the
// after parameter of the next page request). It is called with s.mu NOT held
// (the cursor is read under a short critical section).
func (s *BootstrapSweep) snapshotCursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor
}

// result constructs a BootstrapSweepResult with the current progress snapshot.
func (s *BootstrapSweep) result(outcome BootstrapSweepOutcome, err error) BootstrapSweepResult {
	progress := s.Snapshot()
	result := BootstrapSweepResult{
		Outcome:  outcome,
		Progress: progress,
	}
	if err != nil {
		result.Error = err
	}
	return result
}

// Snapshot returns a concurrency-safe, point-in-time view of the sweep's
// progress and accounting. The snapshot is safe to inspect concurrently; it
// reads all fields under a single mutex and returns a value copy.
func (s *BootstrapSweep) Snapshot() BootstrapSweepProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	return BootstrapSweepProgress{
		ClusterID:      s.target.ClusterID,
		EpochID:        s.target.EpochID,
		SourcePodID:    s.identity.SourcePodID,
		Cursor:         s.cursor,
		PagesAttempted: s.pagesAttempted,
		PagesCompleted: s.pagesCompleted,
		FailedPages:    s.failedPages,
		PassComplete:   s.passComplete,
		Records:        s.records,
		LastError:      s.lastError,
	}
}

// BootstrapSweepResult is the structured result of a single Execute invocation.
// It carries the typed outcome, the current progress snapshot, and an optional
// error (set when the outcome is a failure or authorization outcome).
type BootstrapSweepResult struct {
	// Outcome is the typed terminal outcome of this invocation.
	Outcome BootstrapSweepOutcome

	// Progress is the current point-in-time sweep progress and accounting.
	Progress BootstrapSweepProgress

	// Error is set when the outcome is a failure or authorization outcome
	// (a page failure, an authorization unavailability or change, a
	// cancellation, or an invalid input). It is nil for success outcomes
	// (pass-complete, page-budget-exhausted, execution-budget-exhausted).
	Error error
}
