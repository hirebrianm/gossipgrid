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
// lifecycle.CatchUpOrchestratorIface.
type catchupOrchestratorAdapter struct {
	inner *antientropy.CatchUpOrchestrator
}

var _ lifecycle.CatchUpOrchestratorIface = (*catchupOrchestratorAdapter)(nil)

func (a *catchupOrchestratorAdapter) Execute(ctx context.Context) lifecycle.SessionResult {
	return (&sessionResultAdapter{inner: a.inner.Execute(ctx)}).toSessionResult()
}

func (a *catchupOrchestratorAdapter) PromotionCapability() *lifecycle.PromotionCapability {
	return a.inner.PromotionCapability()
}

func (a *catchupOrchestratorAdapter) Snapshot() lifecycle.SessionProgress {
	snap := a.inner.Snapshot()
	return &sessionProgressAdapter{inner: snap}
}

// productionOrchestratorFactory is the production implementation of
// lifecycle.OrchestratorFactory. It wraps antientropy.NewCatchUpOrchestrator.
type productionOrchestratorFactory struct {
	engine *antientropy.Engine
}

var _ lifecycle.OrchestratorFactory = (*productionOrchestratorFactory)(nil)

// NewReconstructionOrchestratorFactory returns the production orchestrator
// factory, bound to the given anti-entropy engine.
func NewReconstructionOrchestratorFactory(engine *antientropy.Engine) *productionOrchestratorFactory {
	return &productionOrchestratorFactory{engine: engine}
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
	return &catchupOrchestratorAdapter{inner: orch}, nil
}

// antientropyErr is a small helper to avoid importing errors in this adapter.
func antientropyErr(msg string) error {
	return &orchestratorFactoryError{msg: msg}
}

type orchestratorFactoryError struct {
	msg string
}

func (e *orchestratorFactoryError) Error() string { return e.msg }
