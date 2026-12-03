package main

// Focused tests for the narrow, structured reconstruction logging added in
// Stage 3E (reconstruction_worker_adapter.go).
//
// These tests verify that the logging:
//
//  1. reflects the actual execution results (the typed outcome, the phase,
//     the delegated flag and outcome, the RetryNotBefore, the record
//     accounting, the active source, the selection/sweep/replacement
//     counters, and the completion-evidence availability are all carried
//     from the actual snapshot into the log line);
//  2. does NOT manufacture completion (a zero-valued delegated outcome with
//     Delegated=false is logged as "no-delegation", never as a successful
//     completion; a CatchUpComplete outcome is logged only when the actual
//     result carries it);
//  3. does NOT mutate reconstruction state (logCatchUpSessionResult is a
//     read-only projection; it never touches the orchestrator, the
//     coordinator, or the session's internal state);
//  4. de-duplicates repeated identical waiting states (a repeated no-op
//     re-invoke with the same snapshot logs nothing);
//  5. never exposes private capability handles, raw message bodies,
//     passwords, tokens, cookies, private keys, or uncontrolled raw errors
//     (the logged error is a truncated, stable, diagnostic-only string).
//
// The tests build real, typed antientropy snapshots (the actual
// CatchUpSessionProgress / ReconstructionCoordinatorProgress /
// BootstrapSweepRecordCounts / CatchUpCompletionEvidence values) and drive
// the actual logCatchUpSessionResult through a real, capturing logger (a
// slog JSON handler over a bytes.Buffer). No mocking of the orchestrator,
// coordinator, or session is required: the adapter's log method reads only
// the public snapshot fields.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/lifecycle"
)

// newCapturingLogger returns a slog logger that writes JSON to a
// *bytes.Buffer (the test reads the buffer, parses each line, and asserts
// on the captured fields). The handler level is Debug (all levels are
// captured) and the output is JSON (so the test can parse the structured
// fields rather than parse the text format).
func newCapturingLogger(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, &buf
}

// newAdapterForTest builds a catchupOrchestratorAdapter with a capturing
// logger and the given node ID and session ID (the session ID is a
// diagnostic identifier; it is carried in the progress snapshot, not in the
// adapter). The adapter's inner orchestrator is nil (the log method never
// touches the orchestrator; it reads only the snapshot). This is a test
// fixture, not a production path.
func newAdapterForTest(t *testing.T, nodeID string) (*catchupOrchestratorAdapter, *bytes.Buffer) {
	t.Helper()
	logger, buf := newCapturingLogger(t)
	return &catchupOrchestratorAdapter{
		inner:  nil, // the log method never touches the orchestrator
		logger: logger,
		nodeID: nodeID,
	}, buf
}

// topLevelField returns the value of a top-level field in a raw JSON log
// line (the slog JSON handler places attributes at the top level). It
// returns "" when the field is absent. It is a test helper.
func topLevelField(t *testing.T, rawLine, field string) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(rawLine), &m); err != nil {
		t.Fatalf("parsing log line %q: %v", rawLine, err)
	}
	v, ok := m[field]
	if !ok {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return formatFloatInt(x)
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return ""
	}
}

// formatFloatInt renders a float64 (decoded from a JSON int) as an integer
// string (the slog JSON handler emits int attributes as JSON numbers).
func formatFloatInt(f float64) string {
	return strings.TrimSuffix(strings.TrimSuffix(fmt.Sprintf("%.1f", f), ".0"), "")
}

// TestReconstructionLogging_CatchUpComplete verifies that a successful
// completion (the actual CatchUpComplete outcome) is logged as a
// meaningful, structured line carrying the actual phase, delegated flag,
// record accounting, and the completion-evidence availability (the
// evidence's baseline and catch-up source identities). It verifies the
// log reflects the actual result (not a manufactured value).
func TestReconstructionLogging_CatchUpComplete(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot: the catch-up pass is complete, the evidence
	// is published (the baseline and catch-up sources are recorded), the
	// baseline phase is complete (pass-complete), and the catch-up phase
	// is in its final state (the records are the actual aggregate
	// accounting; here, a small, non-zero set of committed records).
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUpCompleted,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Baseline: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-1",
			PassComplete:      true,
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 128, Inserted: 128, AlreadyPresent: 0},
			SelectionAttempts: 1,
			SweepExecutions:   2,
		},
		CatchUp: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-2",
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 192, AlreadyPresent: 192, Inserted: 0},
			SelectionAttempts: 1,
			SweepExecutions:   3,
		},
		Delegated:        false,
		DelegatedOutcome: antientropy.CoordinatorOutcomePassComplete,
		Evidence: &antientropy.CatchUpCompletionEvidence{
			ClusterID:           "cluster-abc",
			EpochID:             "epoch-xyz",
			SessionID:           "recon-gossipgrid-3",
			BaselineSourcePodID: "gossipgrid-1",
			CatchUpSourcePodID:  "gossipgrid-2",
		},
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpComplete,
		Progress: &sessionProgressAdapter{inner: prog},
	}

	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line, got %d: %q", len(lines), buf.String())
	}
	raw := lines[0]
	// The message is the actual completion message.
	if !strings.Contains(raw, "catch-up session complete") {
		t.Fatalf("expected 'catch-up session complete' in %q", raw)
	}
	// The level is info (a successful completion is an info-level event).
	if got := topLevelField(t, raw, "level"); got != "INFO" {
		t.Fatalf("expected level INFO, got %q", got)
	}
	// The node, session, cluster, epoch, and phase are carried from the
	// actual snapshot (not fabricated).
	if got := topLevelField(t, raw, "node"); got != "gossipgrid-3" {
		t.Fatalf("expected node gossipgrid-3, got %q", got)
	}
	if got := topLevelField(t, raw, "session"); got != "recon-gossipgrid-3" {
		t.Fatalf("expected session recon-gossipgrid-3, got %q", got)
	}
	if got := topLevelField(t, raw, "cluster"); got != "cluster-abc" {
		t.Fatalf("expected cluster cluster-abc, got %q", got)
	}
	if got := topLevelField(t, raw, "epoch"); got != "epoch-xyz" {
		t.Fatalf("expected epoch epoch-xyz, got %q", got)
	}
	if got := topLevelField(t, raw, "phase"); got != "catch-up-completed" {
		t.Fatalf("expected phase catch-up-completed, got %q", got)
	}
	// The delegated flag is false (the completion invocation performed no
	// delegation; the catch-up coordinator construction was a prior
	// invocation). The log must carry delegated=false and must NOT carry a
	// delegated_outcome (a zero-valued outcome with Delegated=false is not
	// a successful completion — it is no-delegation).
	if got := topLevelField(t, raw, "delegated"); got != "false" {
		t.Fatalf("expected delegated=false, got %q", got)
	}
	if got := topLevelField(t, raw, "delegated_outcome"); got != "" {
		t.Fatalf("expected no delegated_outcome when delegated=false, got %q", got)
	}
	// The completion-evidence availability is present (the evidence was
	// published) and carries the actual baseline and catch-up source
	// identities.
	if got := topLevelField(t, raw, "completion_evidence_present"); got != "true" {
		t.Fatalf("expected completion_evidence_present=true, got %q", got)
	}
	if got := topLevelField(t, raw, "evidence_baseline_source"); got != "gossipgrid-1" {
		t.Fatalf("expected evidence_baseline_source gossipgrid-1, got %q", got)
	}
	if got := topLevelField(t, raw, "evidence_catchup_source"); got != "gossipgrid-2" {
		t.Fatalf("expected evidence_catchup_source gossipgrid-2, got %q", got)
	}
	// The baseline and catch-up record accounting is carried as JSON (the
	// actual aggregate counters; not fabricated).
	if got := topLevelField(t, raw, "baseline_records"); !strings.Contains(got, "\"Inserted\":128") {
		t.Fatalf("expected baseline_records with Inserted=128, got %q", got)
	}
	if got := topLevelField(t, raw, "catchup_records"); !strings.Contains(got, "\"AlreadyPresent\":192") {
		t.Fatalf("expected catchup_records with AlreadyPresent=192, got %q", got)
	}
	// The active sources, selection attempts, and sweep executions are
	// carried from the actual snapshot.
	if got := topLevelField(t, raw, "baseline_source"); got != "gossipgrid-1" {
		t.Fatalf("expected baseline_source gossipgrid-1, got %q", got)
	}
	if got := topLevelField(t, raw, "catchup_source"); got != "gossipgrid-2" {
		t.Fatalf("expected catchup_source gossipgrid-2, got %q", got)
	}
	if got := topLevelField(t, raw, "baseline_selection_attempts"); got != "1" {
		t.Fatalf("expected baseline_selection_attempts=1, got %q", got)
	}
	if got := topLevelField(t, raw, "catchup_sweep_executions"); got != "3" {
		t.Fatalf("expected catchup_sweep_executions=3, got %q", got)
	}
}

// TestReconstructionLogging_NoManufacturedCompletion verifies that a
// zero-valued delegated outcome with Delegated=false is NOT logged as a
// successful completion. The catch-up coordinator construction invocation
// (Delegated=false, DelegatedOutcome=zero) must be logged as a waiting or
// in-flight state (no-delegation), not as a completion. A completion is
// logged only when the actual result carries the CatchUpComplete outcome.
func TestReconstructionLogging_NoManufacturedCompletion(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot: the catch-up coordinator was just constructed
	// (no delegation occurred in this invocation; the outcome is zero).
	// The phase is catch-up (the coordinator was constructed for it).
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUp,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Delegated: false, // no delegation occurred in this invocation
		// DelegatedOutcome is the zero value (CoordinatorOutcomePassComplete
		// is iota=0; a zero-valued outcome with Delegated=false is NOT, by
		// itself, proof that delegation occurred).
		Evidence: nil, // no evidence published (the catch-up is not complete)
	}
	result := lifecycle.SessionResult{
		// The invocation performed no delegation (catch-up coordinator
		// construction): the outcome is CatchUpInFlight (the caller may
		// re-invoke to continue the catch-up). This is NOT a completion.
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: prog},
	}

	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line, got %d: %q", len(lines), buf.String())
	}
	raw := lines[0]
	// The message must NOT be the completion message (a zero-valued
	// delegated outcome with Delegated=false must not be logged as a
	// successful completion).
	if strings.Contains(raw, "catch-up session complete") {
		t.Fatalf("zero-valued delegated outcome with Delegated=false must NOT log a completion; got %q", raw)
	}
	// It must be logged as a waiting or in-flight state (no-delegation).
	if !strings.Contains(raw, "session waiting or in-flight") {
		t.Fatalf("expected 'session waiting or in-flight' for a no-delegation invocation, got %q", raw)
	}
	// The delegated flag is false and the completion evidence is absent.
	if got := topLevelField(t, raw, "delegated"); got != "false" {
		t.Fatalf("expected delegated=false, got %q", got)
	}
	if got := topLevelField(t, raw, "completion_evidence_present"); got != "false" {
		t.Fatalf("expected completion_evidence_present=false (no evidence published), got %q", got)
	}
	// The outcome is carried (the actual typed outcome, not fabricated).
	if got := topLevelField(t, raw, "outcome"); got != "catch-up-in-flight" {
		t.Fatalf("expected outcome catch-up-in-flight, got %q", got)
	}
}

// TestReconstructionLogging_TerminalOutcome verifies that a terminal
// outcome (the session is stopped due to a nonretryable failure) is logged
// at warn level with the actual typed outcome as the diagnostic
// classification, and that a deliberately sensitive raw error string
// (carrying a record ID, a peer identity, and a long uncontrolled
// diagnostic tail) NEVER appears in the log output. The typed outcome is
// the signal; the raw error text is not logged (truncation is not
// sanitization). It verifies the log reflects the actual result.
func TestReconstructionLogging_TerminalOutcome(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A deliberately sensitive raw error string: it carries a record ID
	// (0x1234), a peer identity, and a long uncontrolled diagnostic tail.
	// None of this may appear in the structured log output.
	var sensitiveErr = "immutable-content conflict: record 0x1234 peer gossipgrid-1 " +
		strings.Repeat("x", 400)

	// A real, typed snapshot: an integrity failure (a nonretryable
	// immutable-content conflict) terminated the baseline phase.
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseBaseline,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Baseline: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID:       "gossipgrid-1",
			Records:                 antientropy.BootstrapSweepRecordCounts{Inventoried: 64, ConfirmedAbsent: 2, Conflict: 1},
			SelectionAttempts:       2,
			SweepExecutions:         3,
			RetryableSourceFailures: 1,
		},
		TerminallyFailed: true,
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.SessionIntegrityFailure,
		Progress: &sessionProgressAdapter{inner: prog},
		Error:    errors_New(sensitiveErr),
	}

	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line, got %d: %q", len(lines), buf.String())
	}
	raw := lines[0]
	// The message is the actual terminal-outcome message.
	if !strings.Contains(raw, "session terminal outcome") {
		t.Fatalf("expected 'session terminal outcome' in %q", raw)
	}
	// The level is warn (a terminal failure is a warn-level event).
	if got := topLevelField(t, raw, "level"); got != "WARN" {
		t.Fatalf("expected level WARN, got %q", got)
	}
	// The typed outcome is carried (the actual typed outcome, the primary
	// diagnostic signal, present in the base attributes of every line).
	if got := topLevelField(t, raw, "outcome"); got != "integrity-failure" {
		t.Fatalf("expected outcome integrity-failure, got %q", got)
	}
	// The terminal classification is a bounded, stable, non-sensitive detail
	// derived from the typed outcome (not from the raw error string).
	if got := topLevelField(t, raw, "terminal_classification"); !strings.Contains(got, "integrity") && !strings.Contains(got, "conflict") {
		t.Fatalf("expected a non-sensitive terminal classification, got %q", got)
	}
	// The deliberately sensitive raw error string (the record ID, the peer
	// identity, and the long uncontrolled tail) must NOT appear anywhere in
	// the log output (truncation is not sanitization; the raw error is not
	// logged).
	if strings.Contains(raw, "0x1234") {
		t.Fatalf("sensitive record ID '0x1234' leaked into log output: %q", raw)
	}
	if strings.Contains(raw, strings.Repeat("x", 64)) {
		t.Fatalf("sensitive uncontrolled error tail leaked into log output: %q", raw)
	}
	if strings.Contains(raw, "peer gossipgrid-1") {
		t.Fatalf("sensitive raw error peer identity leaked into log output: %q", raw)
	}
	// There is no "error" field carrying the raw text (the raw error string
	// is not logged at all).
	if got := topLevelField(t, raw, "error"); got != "" {
		t.Fatalf("a raw 'error' field is present (the raw error string must not be logged): %q", got)
	}
	// The baseline record accounting is carried (the actual counters; the
	// conflict count is 1 — the actual integrity-failure cause).
	if got := topLevelField(t, raw, "baseline_records"); !strings.Contains(got, "\"Conflict\":1") {
		t.Fatalf("expected baseline_records with Conflict=1, got %q", got)
	}
}

// TestReconstructionLogging_AuthorizationSuspension verifies that an
// authorization suspension (a temporary condition) is logged as a
// meaningful, structured line (the session is suspended; committed records
// are preserved; the session can resume). A repeated, identical suspension
// is de-duplicated (the comparable waiting snapshot applies to suspension
// results as well as waiting results), while the transition OUT of the
// suspension (a changed outcome) remains observable (a new line).
func TestReconstructionLogging_AuthorizationSuspension(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot: the authorization was unavailable at a phase
	// boundary (the session is temporarily suspended).
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUp,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Suspended: true,
		CatchUp: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-2",
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 96, AlreadyPresent: 64},
		},
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.SessionAuthUnavailable,
		Progress: &sessionProgressAdapter{inner: prog},
	}

	// Log the suspension twice: the second identical invocation is
	// de-duplicated (no new line), because the comparable snapshot is
	// unchanged.
	a.logCatchUpSessionResult(result)
	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 log line (a repeated identical suspension is de-duplicated), got %d: %q", len(lines), buf.String())
	}
	raw := lines[0]
	if !strings.Contains(raw, "session suspended (authorization unavailable)") {
		t.Fatalf("expected 'session suspended (authorization unavailable)', got %q", raw)
	}
	if got := topLevelField(t, raw, "phase"); got != "catch-up" {
		t.Fatalf("expected phase catch-up, got %q", got)
	}

	// The transition OUT of the suspension (a changed outcome): the
	// snapshot differs, so it must log again (the transition remains
	// observable).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: prog},
	})
	lines = strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 log lines after the transition out of suspension (observable), got %d: %q", len(lines), buf.String())
	}
}

// TestReconstructionLogging_DelegatedOutcome verifies that when Delegated
// is true, the actual typed delegated outcome is carried in the log line
// (the coordinator's exact outcome; e.g. waiting-for-retry with a
// RetryNotBefore). This distinguishes a real delegation (the outcome is
// meaningful) from a no-delegation invocation (the outcome is not carried).
func TestReconstructionLogging_DelegatedOutcome(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot: the baseline coordinator delegated a sweep
	// execution and yielded with waiting-for-retry (the retry-not-before
	// boundary is set; the caller may re-invoke after it).
	rnb := time.Now().Add(5 * time.Second)
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseBaseline,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Baseline: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-1",
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 128, Inserted: 64},
			SelectionAttempts: 1,
			SweepExecutions:   1,
			RetryNotBefore:    rnb,
		},
		Delegated:        true,
		DelegatedOutcome: antientropy.CoordinatorOutcomeWaitingForRetry,
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.BaselineInFlight,
		Progress: &sessionProgressAdapter{inner: prog},
	}

	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line, got %d: %q", len(lines), buf.String())
	}
	raw := lines[0]
	// The delegated flag is true and the actual typed delegated outcome is
	// carried (waiting-for-retry — the coordinator's exact outcome).
	if got := topLevelField(t, raw, "delegated"); got != "true" {
		t.Fatalf("expected delegated=true, got %q", got)
	}
	if got := topLevelField(t, raw, "delegated_outcome"); got != "waiting-for-retry" {
		t.Fatalf("expected delegated_outcome waiting-for-retry, got %q", got)
	}
	// The RetryNotBefore is carried (the actual boundary; RFC3339Nano
	// format).
	rnbField := topLevelField(t, raw, "retry_not_before")
	if rnbField == "" {
		t.Fatal("expected a nonempty retry_not_before field")
	}
	if !strings.Contains(rnbField, time.Now().Add(4*time.Second).Format("2006-01-02")) {
		// The exact value is time-dependent (the test sets rnb = now+5s);
		// verify the format is RFC3339 (a date-time) rather than assert the
		// exact value (which would be flaky).
		t.Fatalf("retry_not_before %q is not a date-time string", rnbField)
	}
}

// TestReconstructionLogging_Deduplication verifies that a repeated,
// identical waiting-state invocation logs nothing on the second call (the
// de-duplication suppresses a no-op re-invoke with the same snapshot). A
// changed snapshot (a different outcome or phase) logs again (the key
// changes).
func TestReconstructionLogging_Deduplication(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot: a waiting-for-source outcome (no eligible
	// source is currently available; the coordinator is pacing).
	prog := antientropy.CatchUpSessionProgress{
		Phase:            antientropy.PhaseBaseline,
		ClusterID:        "cluster-abc",
		EpochID:          "epoch-xyz",
		SessionID:        "recon-gossipgrid-3",
		Delegated:        true,
		DelegatedOutcome: antientropy.CoordinatorOutcomeWaitingForSource,
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.BaselineInFlight,
		Progress: &sessionProgressAdapter{inner: prog},
	}

	// First invocation: logs (the key is new).
	a.logCatchUpSessionResult(result)
	// Second invocation (the SAME snapshot): must log NOTHING (the key is
	// repeated; the de-duplication suppresses it).
	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line (the second identical waiting invocation is de-duplicated), got %d: %q", len(lines), buf.String())
	}
	// Now change the snapshot (a different outcome): the key changes, so it
	// logs again.
	prog2 := prog
	prog2.CatchUp.ActiveSourcePodID = "gossipgrid-2" // a changed field
	prog2.DelegatedOutcome = antientropy.CoordinatorOutcomeActionBudgetExhausted
	result2 := lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight, // a different outcome (the key changes)
		Progress: &sessionProgressAdapter{inner: prog2},
	}
	a.logCatchUpSessionResult(result2)

	lines = strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 log lines (the changed snapshot logs again), got %d: %q", len(lines), buf.String())
	}
}

// TestReconstructionLogging_RecordCounterChangeProducesNewLine verifies that
// a CHANGED record counter on an otherwise identical waiting snapshot
// produces a new log line (the comparable waiting snapshot includes the
// record accounting; a meaningful progress change must not be suppressed).
// This is the "changed record counters produce a new log entry" regression
// assertion.
func TestReconstructionLogging_RecordCounterChangeProducesNewLine(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	base := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseBaseline,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Delegated: true,
		Baseline: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-1",
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 100, Inserted: 50},
			SelectionAttempts: 1,
			SweepExecutions:   1,
		},
	}

	// First invocation: logs (new snapshot).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.BaselineInFlight,
		Progress: &sessionProgressAdapter{inner: base},
	})
	// Identical repeat: suppressed (no change).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.BaselineInFlight,
		Progress: &sessionProgressAdapter{inner: base},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 1 {
		t.Fatalf("expected 1 line after identical repeat, got %d: %q", n, buf.String())
	}

	// Change ONLY a record counter (Inserted 50 -> 60): the comparable
	// snapshot differs, so it must log again.
	changed := base
	changed.Baseline.Records.Inserted = 60
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.BaselineInFlight,
		Progress: &sessionProgressAdapter{inner: changed},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 2 {
		t.Fatalf("expected 2 lines after a record-counter change, got %d: %q", n, buf.String())
	}
}

// TestReconstructionLogging_DelegatedOutcomeChangeProducesNewLine verifies
// that a CHANGED delegated outcome (with the same phase, outcome, and record
// accounting) produces a new log line (the comparable waiting snapshot
// includes the delegated outcome). This is the "delegated outcome produces a
// new log entry" regression assertion.
func TestReconstructionLogging_DelegatedOutcomeChangeProducesNewLine(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	mk := func(do antientropy.ReconstructionCoordinatorOutcome) antientropy.CatchUpSessionProgress {
		return antientropy.CatchUpSessionProgress{
			Phase:            antientropy.PhaseCatchUp,
			ClusterID:        "cluster-abc",
			EpochID:          "epoch-xyz",
			SessionID:        "recon-gossipgrid-3",
			Delegated:        true,
			DelegatedOutcome: do,
			CatchUp: antientropy.ReconstructionCoordinatorProgress{
				ActiveSourcePodID: "gossipgrid-2",
				Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 200, AlreadyPresent: 200},
			},
		}
	}

	// First: waiting-for-retry. Logs (new).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: mk(antientropy.CoordinatorOutcomeWaitingForRetry)},
	})
	// Identical repeat: suppressed.
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: mk(antientropy.CoordinatorOutcomeWaitingForRetry)},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 1 {
		t.Fatalf("expected 1 line after identical repeat, got %d: %q", n, buf.String())
	}

	// Change ONLY the delegated outcome (waiting-for-retry ->
	// waiting-for-source): the comparable snapshot differs, so it must log
	// again.
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: mk(antientropy.CoordinatorOutcomeWaitingForSource)},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 2 {
		t.Fatalf("expected 2 lines after a delegated-outcome change, got %d: %q", n, buf.String())
	}
}

// TestReconstructionLogging_SensitiveStringNeverLogged verifies that a
// deliberately sensitive raw error string (carrying a password, a session
// token, a record ID, and a peer identity) NEVER appears in ANY structured
// reconstruction log line, for both waiting and terminal outcomes (the
// logging never logs raw error-message strings; the typed outcome is the
// classification). This is the "deliberately sensitive error strings never
// appear in the output" regression assertion.
func TestReconstructionLogging_SensitiveStringNeverLogged(t *testing.T) {
	sensitive := "password=hunter2 session-token=abc123 record 0x9999 peer gossipgrid-7 " +
		strings.Repeat("z", 300)

	a, buf := newAdapterForTest(t, "gossipgrid-3")

	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUp,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Delegated: false,
	}

	// A waiting outcome carrying the sensitive error: the raw string must not
	// appear.
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: prog},
		Error:    errors_New(sensitive),
	})
	// A terminal outcome carrying the same sensitive error: the raw string
	// must not appear (the typed outcome is the classification; the raw error
	// is not logged).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.SessionIntegrityFailure,
		Progress: &sessionProgressAdapter{inner: prog},
		Error:    errors_New(sensitive),
	})

	raw := buf.String()
	for _, secret := range []string{"hunter2", "abc123", "0x9999", "peer gossipgrid-7", strings.Repeat("z", 64)} {
		if strings.Contains(raw, secret) {
			t.Fatalf("sensitive substring %q leaked into reconstruction log output: %q", secret, raw)
		}
	}
}

// TestReconstructionLogging_OutcomeAlwaysPresent verifies that the typed
// session outcome is included in EVERY structured reconstruction result line
// (completion, suspension, terminal, and waiting), not only on terminal or
// waiting lines. This is the "typed session outcome consistently in every
// result" regression assertion.
func TestReconstructionLogging_OutcomeAlwaysPresent(t *testing.T) {
	cases := []struct {
		name    string
		outcome lifecycle.SessionOutcome
	}{
		{"complete", lifecycle.CatchUpComplete},
		{"suspended", lifecycle.SessionAuthUnavailable},
		{"terminal", lifecycle.SessionIntegrityFailure},
		{"waiting", lifecycle.BaselineInFlight},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, buf := newAdapterForTest(t, "gossipgrid-3")
			prog := antientropy.CatchUpSessionProgress{
				Phase:     antientropy.PhaseCatchUp,
				ClusterID: "cluster-abc",
				EpochID:   "epoch-xyz",
				SessionID: "recon-gossipgrid-3",
				Delegated: false,
			}
			a.logCatchUpSessionResult(lifecycle.SessionResult{
				Outcome:  tc.outcome,
				Progress: &sessionProgressAdapter{inner: prog},
			})
			lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
			if len(lines) != 1 {
				t.Fatalf("expected 1 line, got %d: %q", len(lines), buf.String())
			}
			// The typed outcome field must be present and non-empty (the
			// base attributes carry it on every line).
			if got := topLevelField(t, lines[0], "outcome"); got == "" {
				t.Fatalf("the typed outcome field is absent on the %s line: %q", tc.name, lines[0])
			}
			if got := topLevelField(t, lines[0], "outcome"); got != sessionOutcomeString(tc.outcome) {
				t.Fatalf("outcome field = %q, want %q", got, sessionOutcomeString(tc.outcome))
			}
		})
	}
}

// TestReconstructionLogging_NoStateMutation verifies that
// logCatchUpSessionResult is a read-only projection: it never mutates the
// orchestrator, the coordinator, or the session's internal state. The test
// captures a "before" snapshot of the progress (a deep copy via JSON) and
// verifies the "after" snapshot is identical (the log method must not
// mutate any field of the progress). This is the core "does not mutate
// reconstruction state" assertion.
func TestReconstructionLogging_NoStateMutation(t *testing.T) {
	a, _ := newAdapterForTest(t, "gossipgrid-3")

	// A real, typed snapshot (the same as the other tests; a complete,
	// non-zero progress).
	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUp,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
		Baseline: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-1",
			PassComplete:      true,
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 128, Inserted: 128},
			SelectionAttempts: 2,
			SweepExecutions:   4,
			RetryNotBefore:    time.Now().Add(3 * time.Second),
		},
		CatchUp: antientropy.ReconstructionCoordinatorProgress{
			ActiveSourcePodID: "gossipgrid-2",
			Records:           antientropy.BootstrapSweepRecordCounts{Inventoried: 192, AlreadyPresent: 192},
			SelectionAttempts: 1,
		},
		Delegated:        false,
		DelegatedOutcome: antientropy.CoordinatorOutcomePassComplete,
		Evidence: &antientropy.CatchUpCompletionEvidence{
			ClusterID:           "cluster-abc",
			EpochID:             "epoch-xyz",
			SessionID:           "recon-gossipgrid-3",
			BaselineSourcePodID: "gossipgrid-1",
			CatchUpSourcePodID:  "gossipgrid-2",
		},
	}
	adapter := &sessionProgressAdapter{inner: prog}

	// Capture a "before" deep copy of the progress (via JSON marshal +
	// unmarshal into a fresh struct). This is the reference state.
	before, err := json.Marshal(&prog)
	if err != nil {
		t.Fatalf("marshaling the before snapshot: %v", err)
	}
	var beforeCopy antientropy.CatchUpSessionProgress
	if err := json.Unmarshal(before, &beforeCopy); err != nil {
		t.Fatalf("unmarshaling the before snapshot: %v", err)
	}

	// Drive the log method (a real, capturing logger; the output is
	// discarded).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: adapter,
	})

	// Capture the "after" state (the same struct, after the log call).
	after, err := json.Marshal(&prog)
	if err != nil {
		t.Fatalf("marshaling the after snapshot: %v", err)
	}
	if string(before) != string(after) {
		t.Fatalf("logCatchUpSessionResult mutated the progress snapshot:\nbefore: %s\nafter:  %s", before, after)
	}
	// The adapter's deduper is a per-adapter field (not a field of the
	// progress); the log method may update it (that is not a mutation of
	// the reconstruction state). Verify the progress is unchanged (the
	// JSON comparison above).
}

// TestReconstructionLogging_SessionIDAndNode verifies that the log line
// carries both the local node identity (the adapter's nodeID) and the
// diagnostic session identifier (the progress's SessionID, "recon-<node>"),
// as distinct fields (the node is the canonical identity; the session is a
// derived diagnostic identifier). This is the "local node and diagnostic
// session identifier" requirement.
func TestReconstructionLogging_SessionIDAndNode(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-4")

	prog := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUpCompleted,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-4", // the derived diagnostic identifier
		Evidence: &antientropy.CatchUpCompletionEvidence{
			ClusterID:           "cluster-abc",
			EpochID:             "epoch-xyz",
			SessionID:           "recon-gossipgrid-4",
			BaselineSourcePodID: "gossipgrid-0",
			CatchUpSourcePodID:  "gossipgrid-1",
		},
	}
	result := lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpComplete,
		Progress: &sessionProgressAdapter{inner: prog},
	}
	a.logCatchUpSessionResult(result)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 log line, got %d", len(lines))
	}
	raw := lines[0]
	// The node is the adapter's nodeID (the canonical identity).
	if got := topLevelField(t, raw, "node"); got != "gossipgrid-4" {
		t.Fatalf("expected node gossipgrid-4 (the adapter's nodeID), got %q", got)
	}
	// The session is the progress's SessionID (the derived diagnostic
	// identifier, "recon-<node>").
	if got := topLevelField(t, raw, "session"); got != "recon-gossipgrid-4" {
		t.Fatalf("expected session recon-gossipgrid-4 (the progress's SessionID), got %q", got)
	}
}

// errors_New is a small helper to construct an error (the test avoids
// importing the errors package to keep the import list minimal; it is a
// test-local error type with a stable, diagnostic-only Error() string).
type errors_New string

func (e errors_New) Error() string { return string(e) }

// TestReconstructionLogging_ComponentExactlyOnce verifies that the
// reconstruction component attribute appears exactly once in a log line when
// the logger already carries it (the production factory, main.go, adds
// logger.With("component", "reconstruction")). The adapter must NOT re-add
// it (a duplicate component attribute is the defect this test guards
// against). This is a regression assertion for the "remove the duplicate
// component attribute" correction.
func TestReconstructionLogging_ComponentExactlyOnce(t *testing.T) {
	logger, buf := newCapturingLogger(t)
	// The production factory adds the component attribute (main.go:
	// NewReconstructionOrchestratorFactory(aEngine, logger.With("component",
	// "reconstruction"))). The adapter's log method must not re-add it.
	logger = logger.With(slog.String("component", "reconstruction"))
	a := &catchupOrchestratorAdapter{
		inner:  nil, // the log method never touches the orchestrator
		logger: logger,
		nodeID: "gossipgrid-1",
	}
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpComplete,
		Progress: nil,
	})
	raw := strings.TrimSpace(buf.String())
	// Count the occurrences of the component attribute value in the line.
	// The JSON handler renders a string attribute as "component":"reconstruction".
	if got := countOccurrences(raw, `"component":"reconstruction"`); got != 1 {
		t.Fatalf("expected the component attribute to appear exactly once, got %d occurrences in: %q", got, raw)
	}
	// Also confirm the attribute is actually present (the production logger
	// carries it; the adapter preserved it rather than dropping it).
	if got := topLevelField(t, raw, "component"); got != "reconstruction" {
		t.Fatalf("expected component reconstruction (the production factory's attribute), got %q", got)
	}
}

// TestReconstructionLogging_SuspensionDedup verifies that a repeated,
// identical authorization-suspension (SessionAuthUnavailable) result logs
// only once, while the transition OUT of the suspension (a changed
// outcome) is observable (a new line). This is the "deduplication applies
// to repeated identical authorization-suspension results as well as waiting
// results" and "a transition out of suspension remains observable"
// regression assertions.
func TestReconstructionLogging_SuspensionDedup(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-2")

	base := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseBaseline,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-2",
	}

	// First suspension: logs (new snapshot).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.SessionAuthUnavailable,
		Progress: &sessionProgressAdapter{inner: base},
	})
	// Identical repeat: suppressed (no change to the comparable snapshot).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.SessionAuthUnavailable,
		Progress: &sessionProgressAdapter{inner: base},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 1 {
		t.Fatalf("expected 1 line after an identical suspension repeat (deduplicated), got %d: %q", n, buf.String())
	}

	// Transition OUT of the suspension (a changed outcome): the snapshot
	// differs, so it must log again (the transition remains observable).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: base},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 2 {
		t.Fatalf("expected 2 lines after the transition out of suspension (observable), got %d: %q", n, buf.String())
	}
}

// TestReconstructionLogging_EvidenceAvailabilityInSnapshot verifies that the
// comparable waiting snapshot includes the completion-evidence availability
// (a meaningful progress field: it changes as the session's authorization-bound
// completion evidence is established). A change in the evidence availability
// (present -> absent or absent -> present) while the outcome is unchanged
// must produce a new log line. This is the "include actual evidence
// availability in the comparable snapshot" regression assertion.
func TestReconstructionLogging_EvidenceAvailabilityInSnapshot(t *testing.T) {
	a, buf := newAdapterForTest(t, "gossipgrid-3")

	base := antientropy.CatchUpSessionProgress{
		Phase:     antientropy.PhaseCatchUp,
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
	}

	// First invocation (no evidence): logs (new snapshot).
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: base},
	})
	// Identical repeat (still no evidence): suppressed.
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: base},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 1 {
		t.Fatalf("expected 1 line after an identical repeat (no evidence), got %d: %q", n, buf.String())
	}

	// The completion evidence is now established (present): the comparable
	// snapshot differs, so it must log again.
	withEvidence := base
	withEvidence.Evidence = &antientropy.CatchUpCompletionEvidence{
		ClusterID: "cluster-abc",
		EpochID:   "epoch-xyz",
		SessionID: "recon-gossipgrid-3",
	}
	a.logCatchUpSessionResult(lifecycle.SessionResult{
		Outcome:  lifecycle.CatchUpInFlight,
		Progress: &sessionProgressAdapter{inner: withEvidence},
	})
	if n := len(strings.Split(strings.TrimSpace(buf.String()), "\n")); n != 2 {
		t.Fatalf("expected 2 lines after the completion-evidence became available (a meaningful progress change), got %d: %q", n, buf.String())
	}
}

// countOccurrences returns the number of non-overlapping occurrences of
// needle in haystack (a small test helper for counting attribute
// occurrences in a raw log line).
func countOccurrences(haystack, needle string) int {
	if needle == "" {
		return 0
	}
	n := 0
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			n++
			i += len(needle) - 1
		}
	}
	return n
}
