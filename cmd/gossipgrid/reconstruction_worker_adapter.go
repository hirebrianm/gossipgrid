// Package main: production reconstruction worker adapter (Milestone 5B,
// Stage 3D).
//
// This file provides the adapter types that bridge the narrow interfaces
// defined in internal/lifecycle (ReconstructionWorker's dependencies) to the
// concrete types in internal/antientropy. It exists in the cmd/gossipgrid
// package because that package can import both internal/lifecycle and
// internal/antientropy without an import cycle.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
)

// coordinatorConfigAdapter adapts antientropy.ReconstructionCoordinatorConfig
// to lifecycle.CoordinatorConfig.
type coordinatorConfigAdapter struct {
	inner antientropy.ReconstructionCoordinatorConfig
}

var _ lifecycle.CoordinatorConfig = (*coordinatorConfigAdapter)(nil)

func (a *coordinatorConfigAdapter) Validate() error {
	return a.inner.Validate()
}

// coordinatorPhaseProgressAdapter adapts antientropy.ReconstructionCoordinatorProgress
// to lifecycle.CoordinatorPhaseProgress.
type coordinatorPhaseProgressAdapter struct {
	inner antientropy.ReconstructionCoordinatorProgress
}

var _ lifecycle.CoordinatorPhaseProgress = (*coordinatorPhaseProgressAdapter)(nil)

func (a *coordinatorPhaseProgressAdapter) RetryNotBefore() time.Time {
	return a.inner.RetryNotBefore
}

func (a *coordinatorPhaseProgressAdapter) PassComplete() bool {
	return a.inner.PassComplete
}

// sessionProgressAdapter adapts antientropy.CatchUpSessionProgress to
// lifecycle.SessionProgress.
type sessionProgressAdapter struct {
	inner antientropy.CatchUpSessionProgress
}

var _ lifecycle.SessionProgress = (*sessionProgressAdapter)(nil)

func (a *sessionProgressAdapter) Phase() int {
	return int(a.inner.Phase)
}

func (a *sessionProgressAdapter) Delegated() bool {
	return a.inner.Delegated
}

func (a *sessionProgressAdapter) Baseline() lifecycle.CoordinatorPhaseProgress {
	return &coordinatorPhaseProgressAdapter{inner: a.inner.Baseline}
}

func (a *sessionProgressAdapter) CatchUp() lifecycle.CoordinatorPhaseProgress {
	return &coordinatorPhaseProgressAdapter{inner: a.inner.CatchUp}
}

// sessionResultAdapter adapts antientropy.CatchUpSessionResult to
// lifecycle.SessionResult.
type sessionResultAdapter struct {
	inner antientropy.CatchUpSessionResult
}

func (a *sessionResultAdapter) toSessionResult() lifecycle.SessionResult {
	return lifecycle.SessionResult{
		Outcome:  mapCatchUpSessionOutcome(a.inner.Outcome),
		Progress: &sessionProgressAdapter{inner: a.inner.Progress},
		Error:    a.inner.Error,
	}
}

// mapCatchUpSessionOutcome is the explicit, typed mapping from the
// antientropy catch-up session outcome to the lifecycle worker's session
// outcome. It maps each antientropy outcome to its semantic lifecycle
// counterpart by case, rather than a numeric cast. The two types share the
// same declaration order, but the mapping is explicit so that an
// antientropy outcome added or reordered does not silently map to an
// unrelated lifecycle outcome: an unknown outcome maps to
// lifecycle.SessionInvalidInput (a terminal worker condition that fails
// closed rather than silently mis-scheduling).
func mapCatchUpSessionOutcome(o antientropy.CatchUpSessionOutcome) lifecycle.SessionOutcome {
	switch o {
	case antientropy.SessionOutcomeCatchUpComplete:
		return lifecycle.CatchUpComplete
	case antientropy.SessionOutcomeBaselineInFlight:
		return lifecycle.BaselineInFlight
	case antientropy.SessionOutcomeCatchUpInFlight:
		return lifecycle.CatchUpInFlight
	case antientropy.SessionOutcomeAuthorizationUnavailable:
		return lifecycle.SessionAuthUnavailable
	case antientropy.SessionOutcomeTargetInvalidated:
		return lifecycle.SessionTargetInvalidated
	case antientropy.SessionOutcomeIntegrityFailure:
		return lifecycle.SessionIntegrityFailure
	case antientropy.SessionOutcomeLocalFailure:
		return lifecycle.SessionLocalFailure
	case antientropy.SessionOutcomeCancelled:
		return lifecycle.SessionCancelled
	case antientropy.SessionOutcomeDeadlineExhausted:
		return lifecycle.SessionDeadlineExhausted
	case antientropy.SessionOutcomeConcurrentExecution:
		return lifecycle.SessionConcurrentExecution
	case antientropy.SessionOutcomeInvalidInput:
		return lifecycle.SessionInvalidInput
	default:
		// An unknown outcome (a future antientropy outcome not yet mapped):
		// fail closed as a terminal invalid-input worker condition rather
		// than mis-scheduling.
		return lifecycle.SessionInvalidInput
	}
}

// catchupOrchestratorAdapter adapts antientropy.CatchUpOrchestrator to
// lifecycle.CatchUpOrchestratorIface. It also carries the narrow, dedicated
// reconstruction logger (Stage 3E) and the local node identity, so that
// logCatchUpSessionResult can emit the verification evidence (the node,
// the session, the phase, the progress, and the outcomes) without touching
// the orchestrator's state or exposing private handles.
type catchupOrchestratorAdapter struct {
	inner *antientropy.CatchUpOrchestrator
	// logger is the narrow, dedicated reconstruction logger (wired by the
	// production composition; nil when no logger is wired, in which case
	// logging is a no-op). It is a read-only dependency: the adapter never
	// mutates it and it is never exposed through the interface.
	logger *slog.Logger
	// nodeID is the local replica's canonical identity (the "node" field in
	// the reconstruction log lines). It is carried separately from the
	// session ID (the session ID is "recon-<node>" — a derived diagnostic
	// identifier, not the node identity itself).
	nodeID string
	// deduper de-duplicates repeated, identical waiting-state log lines (a
	// repeated no-op re-invoke with the same snapshot logs nothing). It is
	// a small, in-memory, per-adapter helper (safe for the single-worker
	// scheduling contract).
	deduper reconstructionWaitingLogDeduper
}

var _ lifecycle.CatchUpOrchestratorIface = (*catchupOrchestratorAdapter)(nil)

func (a *catchupOrchestratorAdapter) Execute(ctx context.Context) lifecycle.SessionResult {
	result := (&sessionResultAdapter{inner: a.inner.Execute(ctx)}).toSessionResult()
	// Stage 3E: emit the narrow, read-only, structured reconstruction log
	// line for the actual typed result. This never mutates the orchestrator,
	// the coordinator, or the session; it reads only the public snapshot
	// fields. It is a no-op when no logger is wired.
	a.logCatchUpSessionResult(result)
	return result
}

func (a *catchupOrchestratorAdapter) PromotionCapability() *lifecycle.PromotionCapability {
	return a.inner.PromotionCapability()
}

func (a *catchupOrchestratorAdapter) Snapshot() lifecycle.SessionProgress {
	snap := a.inner.Snapshot()
	return &sessionProgressAdapter{inner: snap}
}

// productionOrchestratorFactory is the production implementation of
// lifecycle.OrchestratorFactory. It wraps antientropy.NewCatchUpOrchestrator
// and carries the narrow, dedicated reconstruction logger (Stage 3E), which
// is wired into each constructed catchupOrchestratorAdapter so that the
// adapter can emit the verification evidence without touching the
// orchestrator's state.
type productionOrchestratorFactory struct {
	engine *antientropy.Engine
	// logger is the narrow, dedicated reconstruction logger (wired by the
	// production composition; nil when no logger is wired, in which case the
	// adapters log nothing). It is a read-only dependency.
	logger *slog.Logger
}

var _ lifecycle.OrchestratorFactory = (*productionOrchestratorFactory)(nil)

// NewReconstructionOrchestratorFactory returns the production orchestrator
// factory, bound to the given anti-entropy engine and reconstruction logger.
// The logger is the narrow, dedicated, read-only reconstruction logger
// (Stage 3E); a nil logger disables the structured reconstruction logging
// (the adapters log nothing, and the existing worker-level lifecycle logs
// are unaffected).
func NewReconstructionOrchestratorFactory(engine *antientropy.Engine, logger *slog.Logger) *productionOrchestratorFactory {
	return &productionOrchestratorFactory{engine: engine, logger: logger}
}

// New implements lifecycle.OrchestratorFactory. It constructs a
// CatchUpOrchestrator from the typed configuration supplied by the worker.
func (f *productionOrchestratorFactory) New(cfg *lifecycle.OrchestratorConfig) (lifecycle.CatchUpOrchestratorIface, error) {
	if cfg == nil {
		return nil, antientropyErr("orchestrator config is nil")
	}
	orchCfg := antientropy.CatchUpOrchestratorConfig{
		Engine:      f.engine,
		LocalNodeID: cfg.LocalNodeID,
		SessionID:   cfg.SessionID,
	}
	if adapter, ok := cfg.Coordinator.(*coordinatorConfigAdapter); ok {
		orchCfg.Coordinator = adapter.inner
	} else {
		return nil, antientropyErr("coordinator config type mismatch")
	}
	orchCfg.Selector = cfg.Selector
	// The worker sets AuthSource to the concrete lifecycle controller
	// (WorkerDeps.Controller), which implements
	// antientropy.ReconstructionCoordinatorAuthSource. Assert it to the
	// interface and fail closed (return an error) when it is not
	// implemented, rather than panicking on an unchecked assertion.
	authSource, ok := cfg.AuthSource.(antientropy.ReconstructionCoordinatorAuthSource)
	if !ok {
		return nil, antientropyErr("auth source does not implement ReconstructionCoordinatorAuthSource")
	}
	orchCfg.AuthSource = authSource
	if cfg.SessionHandle != nil {
		orchCfg.SessionHandle = cfg.SessionHandle
		orchCfg.ControllerIdentity = cfg.ControllerIdentity
	}
	orch, err := antientropy.NewCatchUpOrchestrator(orchCfg)
	if err != nil {
		return nil, err
	}
	if cfg.Clock != nil {
		orch.SetClock(cfg.Clock)
	}
	return &catchupOrchestratorAdapter{
		inner:  orch,
		logger: f.logger,
		nodeID: cfg.LocalNodeID,
	}, nil
}

// antientropyErr is a small helper to avoid importing errors in this adapter.
func antientropyErr(msg string) error {
	return &orchestratorFactoryError{msg: msg}
}

type orchestratorFactoryError struct {
	msg string
}

func (e *orchestratorFactoryError) Error() string { return e.msg }

// --- Stage 3E: narrow structured reconstruction logging -------------------
//
// The production ReconstructionWorker already receives the actual
// antientropy.CatchUpSessionResult and CatchUpSessionProgress snapshots
// (through the narrow lifecycle interfaces), but the worker and the
// coordinator only log the lifecycle-level events (start, stop, promotion,
// join). This section adds the missing verification evidence for the
// isolated Stage 3E Kubernetes verification: meaningful phase transitions,
// progress changes, authorization suspension, terminal outcomes, and
// successful completion, derived from the actual typed snapshots the
// adapter already holds.
//
// The logging is strictly read-only: it never mutates reconstruction state,
// never interprets a zero-valued delegated outcome as successful completion
// when Delegated=false (it logs "no-delegation"), and never exposes private
// capability handles, raw message bodies, passwords, tokens, cookies,
// private keys, or uncontrolled raw errors. Waiting states are de-duplicated
// (a repeated identical waiting invocation logs nothing).

// sessionOutcomeField is the name of the structured log field that carries
// the typed session outcome. It is present on EVERY structured
// reconstruction result line (the typed outcome is the primary diagnostic
// signal and is always included, not just on terminal/waiting lines).
const sessionOutcomeField = "outcome"

// sessionOutcomeString returns the human-readable name of a
// lifecycle.SessionOutcome. The lifecycle package does not provide a
// String method for the narrow worker session outcome, so this is an
// explicit, typed mapping in the adapter (the same package that owns the
// lifecycle-to-antientropy outcome mapping). It is a pure function: it
// never mutates state and never contains credentials.
func sessionOutcomeString(o lifecycle.SessionOutcome) string {
	switch o {
	case lifecycle.CatchUpComplete:
		return "catch-up-complete"
	case lifecycle.BaselineInFlight:
		return "baseline-in-flight"
	case lifecycle.CatchUpInFlight:
		return "catch-up-in-flight"
	case lifecycle.SessionAuthUnavailable:
		return "authorization-unavailable"
	case lifecycle.SessionTargetInvalidated:
		return "target-invalidated"
	case lifecycle.SessionIntegrityFailure:
		return "integrity-failure"
	case lifecycle.SessionLocalFailure:
		return "local-failure"
	case lifecycle.SessionCancelled:
		return "cancelled"
	case lifecycle.SessionDeadlineExhausted:
		return "deadline-exhausted"
	case lifecycle.SessionConcurrentExecution:
		return "concurrent-execution"
	case lifecycle.SessionInvalidInput:
		return "invalid-input"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// sessionPhaseString returns the human-readable name of a catch-up session
// phase (the phase is the antientropy.CatchUpPhase, which has a String
// method). It is a read-only projection of the snapshot.
func sessionPhaseString(phase antientropy.CatchUpPhase) string {
	return phase.String()
}

// reconstructionWaitingSnapshot is a small, comparable, non-sensitive
// projection of the actual typed snapshot's fields that can repeat across
// identical waiting invocations. It is a pure value (no pointers) so that
// equality is structural; two identical waiting invocations produce equal
// snapshots and are de-duplicated, while any meaningful progress change
// (a changed outcome, phase, delegated outcome, record accounting, source
// identity, or a selection/sweep/retry counter) produces a distinct snapshot
// and a new log line. It never contains credentials, message bodies, or
// private keys (only bounded counters, identities, and typed names).
type reconstructionWaitingSnapshot struct {
	// outcome is the typed session outcome (the primary diagnostic signal).
	outcome lifecycle.SessionOutcome
	// phase is the current session phase (the antientropy phase name).
	phase string
	// delegated reports whether the invocation actually delegated.
	delegated bool
	// delegatedOutcome is the typed coordinator outcome when delegated (the
	// coordinator's exact outcome; empty when no delegation occurred).
	delegatedOutcome string
	// baseline and catchup are the aggregate record-accounting counts.
	baseline, catchup antientropy.BootstrapSweepRecordCounts
	// baselineSource and catchupSource are the active source identities
	// (empty when none).
	baselineSource, catchupSource string
	// The selection / sweep / retryable-failure / replacement counters.
	baselineSelection, catchupSelection int
	baselineSweep, catchupSweep         int
	baselineRetryFail, catchupRetryFail int
	baselineRepl, catchupRepl           int
	// retryNotBefore is the current phase's retry boundary (zero when none).
	retryNotBefore time.Time
	// completionEvidencePresent reports whether the narrow, authorization-bound
	// completion evidence is present in the snapshot (a fact, not an
	// interpretation; it changes as the session's completion evidence is
	// established, so it must be part of the comparable snapshot for dedup).
	completionEvidencePresent bool
}

// reconstructionWaitingSnapshotOf builds the comparable waiting-state
// snapshot from the actual typed progress. It is a pure, read-only
// projection: it never mutates the orchestrator, the coordinator, or the
// session, and it never reads credentials or message bodies.
func reconstructionWaitingSnapshotOf(outcome lifecycle.SessionOutcome, progress lifecycle.SessionProgress) reconstructionWaitingSnapshot {
	s := reconstructionWaitingSnapshot{outcome: outcome}
	if progress != nil {
		s.phase = sessionPhaseString(antientropy.CatchUpPhase(progress.Phase()))
		s.delegated = progress.Delegated()
		if p, ok := progress.(*sessionProgressAdapter); ok {
			s.delegatedOutcome = p.inner.DelegatedOutcome.String()
			s.baseline = p.inner.Baseline.Records
			s.catchup = p.inner.CatchUp.Records
			s.baselineSource = p.inner.Baseline.ActiveSourcePodID
			s.catchupSource = p.inner.CatchUp.ActiveSourcePodID
			s.baselineSelection = p.inner.Baseline.SelectionAttempts
			s.catchupSelection = p.inner.CatchUp.SelectionAttempts
			s.baselineSweep = p.inner.Baseline.SweepExecutions
			s.catchupSweep = p.inner.CatchUp.SweepExecutions
			s.baselineRetryFail = p.inner.Baseline.RetryableSourceFailures
			s.catchupRetryFail = p.inner.CatchUp.RetryableSourceFailures
			s.baselineRepl = p.inner.Baseline.SourceReplacements
			s.catchupRepl = p.inner.CatchUp.SourceReplacements
			s.retryNotBefore = phaseRetryNotBefore(progress)
			// The actual completion-evidence availability (a meaningful
			// progress field: it changes as the session's authorization-bound
			// completion evidence is established).
			s.completionEvidencePresent = p.inner.Evidence != nil
		}
	}
	return s
}

// phaseRetryNotBefore returns the RetryNotBefore of the phase's progress
// (the phase the session is currently in; phase 0 is the baseline phase).
// It is a read-only projection of the snapshot (it never mutates state).
func phaseRetryNotBefore(progress lifecycle.SessionProgress) time.Time {
	if progress == nil {
		return time.Time{}
	}
	if progress.Phase() == 0 {
		if bp := progress.Baseline(); bp != nil {
			return bp.RetryNotBefore()
		}
		return time.Time{}
	}
	if cp := progress.CatchUp(); cp != nil {
		return cp.RetryNotBefore()
	}
	return time.Time{}
}

// reconstructionWaitingLogDeduper de-duplicates repeated, identical
// reconstruction waiting-state log lines. It is a small, in-memory,
// per-adapter helper: it holds the last seen comparable snapshot (a
// bounded, non-sensitive value) and suppresses a subsequent identical
// waiting-state log while any meaningful progress change (a changed outcome,
// phase, delegated outcome, record accounting, source identity, or
// selection/sweep/retry counter) logs again. It is safe for the single-worker,
// single-goroutine scheduling contract (the ReconstructionWorker drives one
// Execute at a time; no concurrent log calls from the worker). It never holds
// credentials, message bodies, or private keys.
type reconstructionWaitingLogDeduper struct {
	hasLast bool
	last    reconstructionWaitingSnapshot
}

// shouldLog reports whether a waiting-state log line with the given
// comparable snapshot should actually be logged (it suppresses a repeat of
// the immediately previous identical snapshot, and logs again when the
// snapshot differs in any meaningful field). It updates the stored snapshot
// when it returns true (a logged line becomes the new "last seen" snapshot).
// It is a pure state machine over the snapshot: it does not touch the
// orchestrator or the coordinator.
func (d *reconstructionWaitingLogDeduper) shouldLog(s reconstructionWaitingSnapshot) bool {
	if d.hasLast && s == d.last {
		return false
	}
	d.hasLast = true
	d.last = s
	return true
}

// logCatchUpSessionResult logs the actual typed session result (the typed
// outcome, the progress snapshot, and — only for a terminal failure — a
// bounded, stable outcome-classification detail) using the narrow
// adapter's logger. It is the single entry point the production wiring
// calls after every orchestrator Execute invocation.
//
// It never mutates the orchestrator, the coordinator, or the session: it
// reads only the public snapshot fields (Phase, Delegated, DelegatedOutcome,
// RetryNotBefore, the record accounting, the active source identity, the
// selection/sweep/replacement counters, and the completion-evidence
// availability). It never logs the PromotionCapability handle, raw message
// bodies, passwords, tokens, cookies, private keys, or raw error-message
// strings. The typed session outcome (result.Outcome) is the diagnostic
// classification and is included in EVERY structured reconstruction result
// line (the base attributes); a failed terminal outcome carries the typed
// outcome's name as a bounded, stable, non-sensitive detail (never the raw
// error text).
func (a *catchupOrchestratorAdapter) logCatchUpSessionResult(result lifecycle.SessionResult) {
	logger := a.logger
	if logger == nil {
		return
	}
	progress := result.Progress
	outcome := result.Outcome

	// The base attributes (present on EVERY reconstruction log line, including
	// the typed outcome — the primary diagnostic signal is always carried, not
	// only on terminal or waiting lines): the local node identity and the
	// typed session outcome. The "component" attribute is NOT added here: the
	// production orchestrator factory (NewReconstructionOrchestratorFactory)
	// already logs with a child logger carrying component="reconstruction"
	// (logger.With("component", "reconstruction")), so re-adding it here would
	// duplicate the attribute on every line. When the logger is the bare
	// application logger (e.g. a test), no component is present.
	attrs := []slog.Attr{
		slog.String("node", a.nodeID),
		slog.String(sessionOutcomeField, sessionOutcomeString(outcome)),
	}
	if progress != nil {
		p := progress.(*sessionProgressAdapter)
		attrs = append(attrs,
			slog.String("session", p.inner.SessionID),
			slog.String("cluster", p.inner.ClusterID),
			slog.String("epoch", p.inner.EpochID),
			slog.String("phase", p.inner.Phase.String()),
			slog.Bool("delegated", p.inner.Delegated),
		)
		if p.inner.Delegated {
			// The actual typed delegated outcome (only meaningful when
			// Delegated=true; a zero-valued outcome with Delegated=false is
			// logged as no-delegation, never as a successful completion).
			attrs = append(attrs, slog.String("delegated_outcome", p.inner.DelegatedOutcome.String()))
		}
		rnb := phaseRetryNotBefore(progress)
		if !rnb.IsZero() {
			attrs = append(attrs, slog.String("retry_not_before", rnb.Format(time.RFC3339Nano)))
		}
		// The baseline and catch-up aggregate record accounting (the
		// cumulative, diagnostic-only counters; never unique-record counts
		// and never proof of convergence — the documentation states this
		// explicitly).
		attrs = append(attrs,
			slog.String("baseline_records", recordCountsJSON(p.inner.Baseline.Records)),
			slog.String("catchup_records", recordCountsJSON(p.inner.CatchUp.Records)),
			slog.Int("baseline_selection_attempts", p.inner.Baseline.SelectionAttempts),
			slog.Int("catchup_selection_attempts", p.inner.CatchUp.SelectionAttempts),
			slog.Int("baseline_sweep_executions", p.inner.Baseline.SweepExecutions),
			slog.Int("catchup_sweep_executions", p.inner.CatchUp.SweepExecutions),
			slog.Int("baseline_retryable_source_failures", p.inner.Baseline.RetryableSourceFailures),
			slog.Int("catchup_retryable_source_failures", p.inner.CatchUp.RetryableSourceFailures),
			slog.Int("baseline_source_replacements", p.inner.Baseline.SourceReplacements),
			slog.Int("catchup_source_replacements", p.inner.CatchUp.SourceReplacements),
		)
		if src := p.inner.Baseline.ActiveSourcePodID; src != "" {
			attrs = append(attrs, slog.String("baseline_source", src))
		}
		if src := p.inner.CatchUp.ActiveSourcePodID; src != "" {
			attrs = append(attrs, slog.String("catchup_source", src))
		}
		// The actual completion-evidence availability (the narrow,
		// authorization-bound evidence that the session completed under the
		// original target; its presence is a fact, never an interpretation).
		if p.inner.Evidence != nil {
			attrs = append(attrs,
				slog.Bool("completion_evidence_present", true),
				slog.String("evidence_baseline_source", p.inner.Evidence.BaselineSourcePodID),
				slog.String("evidence_catchup_source", p.inner.Evidence.CatchUpSourcePodID),
			)
		} else {
			attrs = append(attrs, slog.Bool("completion_evidence_present", false))
		}
	}

	// De-duplication applies to ALL repeated, identical outcomes (waiting,
	// suspension, and completion alike): the scheduling loop paces
	// invocations, and a no-op re-invoke with the same comparable snapshot
	// must not produce a log line. The snapshot includes the typed outcome,
	// so any OUTCOME CHANGE (a transition) is a distinct snapshot and is
	// always logged — in particular, a transition OUT of a suspension
	// (SessionAuthUnavailable -> any other outcome) is observable (a new line).
	// The snapshot also includes the record counters, delegated outcome,
	// source identity, and the completion-evidence availability, so any
	// meaningful progress change while the outcome is unchanged produces a
	// new line.
	if !a.deduper.shouldLog(reconstructionWaitingSnapshotOf(outcome, progress)) {
		return
	}
	switch outcome {
	case lifecycle.CatchUpComplete:
		// A meaningful phase transition: the catch-up pass completed and the
		// completion evidence is established (or already established). The
		// promotion (lifecycle: catch-up promotion to READY) is logged
		// separately by the controller (preserved; this line is the
		// session-level completion evidence, not the promotion itself).
		logger.Info("reconstruction: catch-up session complete", attrsToAny(attrs)...)
	case lifecycle.SessionAuthUnavailable:
		// An authorization suspension (a temporary condition; the session
		// preserves committed records and can resume). De-duplicated like any
		// other repeated outcome: a repeated identical suspension logs
		// nothing, while the transition out of it (a changed outcome) is a
		// distinct snapshot and is logged.
		logger.Info("reconstruction: session suspended (authorization unavailable)", attrsToAny(attrs)...)
	case lifecycle.SessionTargetInvalidated,
		lifecycle.SessionIntegrityFailure,
		lifecycle.SessionLocalFailure,
		lifecycle.SessionInvalidInput:
		// A terminal outcome (the session is permanently invalidated, or
		// stopped due to a nonretryable failure, or the input is invalid).
		// These are meaningful phase transitions (terminal), logged at warn
		// level. The typed outcome (already in the base attributes) is the
		// diagnostic classification; a bounded, stable, non-sensitive
		// classification detail is added for a failed outcome (never the raw
		// error-message string).
		logger.Warn("reconstruction: session terminal outcome", attrsToAny(append(attrs,
			slog.String("terminal_classification", terminalClassification(outcome)),
		))...)
	default:
		// A waiting or in-flight state (baseline-in-flight, catch-up-in-flight,
		// deadline-exhausted, cancelled, concurrent-execution). De-duplicated
		// on the comparable snapshot (a repeated identical waiting invocation
		// logs nothing; any meaningful progress change produces a new line).
		logger.Info("reconstruction: session waiting or in-flight", attrsToAny(attrs)...)
	}
}

// terminalClassification returns a bounded, stable, non-sensitive
// classification detail for a terminal (failed) session outcome. It is a
// pure function of the typed outcome only (never of the raw error string,
// which may carry a record ID, a peer identity, or an uncontrolled
// diagnostic string). It is the actual typed terminal outcome used as the
// diagnostic classification, per the Stage 3E logging correction: the typed
// outcome is the signal; the raw error text is not logged.
func terminalClassification(outcome lifecycle.SessionOutcome) string {
	switch outcome {
	case lifecycle.SessionTargetInvalidated:
		return "target-invalidated"
	case lifecycle.SessionIntegrityFailure:
		return "immutable-content-conflict-or-protocol"
	case lifecycle.SessionLocalFailure:
		return "local-execution-failure"
	case lifecycle.SessionInvalidInput:
		return "invalid-session-input"
	default:
		return sessionOutcomeString(outcome)
	}
}

// attrsToAny converts a slice of slog.Attr to a slice of any (the
// log/slog Logger Info/Warn methods take []any, not []slog.Attr). It is
// a simple, read-only conversion; it never mutates the attributes.
func attrsToAny(attrs []slog.Attr) []any {
	out := make([]any, len(attrs))
	for i, a := range attrs {
		out[i] = a
	}
	return out
}

// recordCountsJSON renders the bootstrap record counts as a compact,
// stable, non-sensitive JSON string (the cumulative, diagnostic-only
// counters). It never contains credentials or message bodies.
func recordCountsJSON(rc antientropy.BootstrapSweepRecordCounts) string {
	b, err := json.Marshal(rc)
	if err != nil {
		// The struct is a fixed set of int fields; marshaling cannot fail.
		// Fall back to a stable, bounded, non-sensitive string on the
		// (impossible) error path rather than panicking.
		return "{\"inventoried\":-1}"
	}
	return string(b)
}
