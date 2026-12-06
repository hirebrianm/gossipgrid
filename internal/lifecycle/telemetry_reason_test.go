package lifecycle

import (
	"strings"
	"testing"

	"gossipgrid/internal/telemetry"
)

// Bounded lifecycle reason-code tests (Milestone 6B Stage 2, section 5).
// The telemetry reason field carries deliberately selected codes from a
// closed vocabulary — never the raw transition-reason sentences (which
// embed cluster/epoch identities and binding details) and never arbitrary
// internal error strings.

func TestTelemetryReasonCodeProductionPrefixes(t *testing.T) {
	// The reason strings below are the ACTUAL production transition
	// reasons (verbatim shapes from the controller, join, and promotion
	// call sites), including their interpolated cluster/epoch identities.
	// Each must map to its bounded code.
	cases := []struct{ reason, want string }{
		{"epoch mismatch: local binding (cluster=\"c1\", epoch=\"e1\") vs metadata (cluster=\"c2\", epoch=\"e2\")", ReasonCodeEpochMismatch},
		{"genesis authorization revoked: local binding (cluster=\"c1\", epoch=\"e1\") matched a fresh, same-epoch record with GenesisAuthorized=false; operator intervention is required", ReasonCodeGenesisRevoked},
		{"seed restart: matching durable binding observed; reconciling to genesis state", ReasonCodeSeedRestart},
		{"seed restart: bound to authorized epoch; awaiting operator finalization (Initialized=false)", ReasonCodeSeedRestart},
		{"genesis finalized: observed completely finalized metadata (Initialized=true, GenesisAuthorized=false, GenesisConsumer=gossipgrid-0, DataLossProtected=true) with matching binding (cluster=c1, epoch=e1); promotion to READY", ReasonCodeGenesisFinalized},
		{"genesis authorized and bound: seed gossipgrid-0 bound to cluster=c1 epoch=e1 (Initialized=false; awaiting operator finalization)", ReasonCodeGenesisAuthorized},
		{"synchronization complete: baseline and catch-up reconstruction established (cluster=c1, epoch=e1, session=s1); promotion to READY", ReasonCodePromotionReady},
		{"join authorized", ReasonCodeJoin},
		{"join: discovery for cluster=c1 epoch=e1", ReasonCodeJoin},
		{"metadata available; no local binding; cluster initialized", ReasonCodeMetadataDiscovered},
		{"metadata available; no local binding; cluster not yet initialized", ReasonCodeMetadataDiscovered},
		{"metadata restored with matching epoch; re-evaluation", ReasonCodeReevaluation},
	}
	for _, tc := range cases {
		if got := TelemetryReasonCode(tc.reason); got != tc.want {
			t.Errorf("TelemetryReasonCode(%q) = %q, want %q", tc.reason, got, tc.want)
		}
	}
}

func TestTelemetryReasonCodeNeverPassesRawText(t *testing.T) {
	// Arbitrary internal error strings, response fragments, control
	// characters, and oversized text must NEVER pass through: they map to
	// the fixed unclassified code.
	unclassified := []string{
		"",
		"test promotion",
		"dial tcp 10.244.1.7:8443: connect: connection refused",
		"unexpected response from peer: <html>502 Bad Gateway</html>",
		"raw\nreason\twith\x00control",
		strings.Repeat("x", 10000),
		"epoch mismatch",  // no colon: not the production prefix shape
		"Join authorized", // case-sensitive prefix match
	}
	for _, reason := range unclassified {
		got := TelemetryReasonCode(reason)
		if got != ReasonCodeUnclassified {
			t.Errorf("TelemetryReasonCode(%q) = %q, want %q", reason, got, ReasonCodeUnclassified)
		}
		// The raw text must never appear in the result.
		if reason != "" && strings.Contains(got, reason) {
			t.Errorf("reason text leaked into code %q for input %q", got, reason)
		}
	}
}

func TestTelemetryReasonCodeVocabularyIsBounded(t *testing.T) {
	// Every code in the vocabulary is a short, fixed ASCII string without
	// control characters — bounded by construction.
	vocabulary := []string{
		ReasonCodeJoin,
		ReasonCodeGenesisAuthorized,
		ReasonCodeGenesisFinalized,
		ReasonCodeGenesisRevoked,
		ReasonCodeSeedRestart,
		ReasonCodePromotionReady,
		ReasonCodeEpochMismatch,
		ReasonCodeMetadataDiscovered,
		ReasonCodeReevaluation,
		ReasonCodeUnclassified,
	}
	if len(vocabulary) != 10 {
		t.Fatalf("vocabulary has %d entries, want 10 (update the test if the vocabulary changes)", len(vocabulary))
	}
	seen := map[string]bool{}
	for _, code := range vocabulary {
		if code == "" {
			t.Error("empty reason code in vocabulary")
		}
		if len(code) > 32 {
			t.Errorf("reason code %q exceeds 32 bytes", code)
		}
		for _, r := range code {
			if r < 0x20 || r > 0x7e {
				t.Errorf("reason code %q contains a non-printable-ASCII character", code)
			}
		}
		if seen[code] {
			t.Errorf("duplicate reason code %q in vocabulary", code)
		}
		seen[code] = true
	}
}

func TestTransitionHookWiredThroughReasonCodeRecordsBoundedCodes(t *testing.T) {
	// The production wiring (main.go): the machine hook maps the reason
	// through TelemetryReasonCode BEFORE recording. Events carry the
	// bounded code, never the raw sentence with its interpolated
	// identities.
	rec, err := telemetry.NewRecorder("node-reason-test", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	m := NewMachine(nil)
	m.SetTransitionHook(func(prev, next, reason string) {
		rec.RecordLifecycle(prev, next, TelemetryReasonCode(reason))
	})

	rawReason := "epoch mismatch: local binding (cluster=\"0190e8a2-6b0c-7000-8000-000000000000\", epoch=\"0190e8a3-1c2d-7000-9000-111111111111\") vs metadata (cluster=\"other\", epoch=\"other2\")"
	if err := m.transition(DISCOVERING, "local dependencies ready"); err != nil {
		t.Fatalf("transition: %v", err)
	}
	if err := m.transition(READY, "epoch accepted"); err != nil {
		t.Fatalf("transition: %v", err)
	}
	// Drive the machine to a state where the production epoch-mismatch
	// reason fires: READY -> RECOVERY_REQUIRED.
	if err := m.transition(RECOVERY_REQUIRED, rawReason); err != nil {
		t.Fatalf("transition: %v", err)
	}

	page := rec.Snapshot(10)
	if page.Count != 3 {
		t.Fatalf("expected 3 lifecycle events, got %d", page.Count)
	}
	revoked := page.Events[2]
	if revoked.Reason != ReasonCodeEpochMismatch {
		t.Errorf("recorded reason = %q, want the bounded code %q", revoked.Reason, ReasonCodeEpochMismatch)
	}
	// The raw sentence (with embedded cluster/epoch identities) must not
	// appear in ANY recorded event.
	for i := range page.Events {
		if strings.Contains(page.Events[i].Reason, "local binding") {
			t.Errorf("event %d leaked the raw transition reason: %q", i, page.Events[i].Reason)
		}
		if strings.Contains(page.Events[i].Reason, "0190e8a2") {
			t.Errorf("event %d leaked an interpolated cluster identity: %q", i, page.Events[i].Reason)
		}
	}
	// The unclassified transitions carry their codes (the states are
	// separate event fields, so no information is lost).
	if page.Events[0].Reason != ReasonCodeUnclassified || page.Events[1].Reason != ReasonCodeUnclassified {
		t.Errorf("unmapped reasons recorded as %q / %q, want %q", page.Events[0].Reason, page.Events[1].Reason, ReasonCodeUnclassified)
	}
}
