package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/store"
	"gossipgrid/internal/telemetry"
)

// Telemetry instrumentation tests (Milestone 6B Stage 2): the message_local
// event boundary. The event is recorded ONLY after the successful storage
// operation — a failed or rejected POST never produces it — and telemetry
// is strictly observational: the response is identical whether collection
// is enabled, disabled, or not configured at all.

func newInstrumentedTestHandler(t *testing.T, rec *telemetry.Recorder) http.Handler {
	t.Helper()
	st, err := store.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})
	return NewWithStoreAndCallbackAndRetentionAndInitialSync(
		Node{ID: "test-node"}, st, nil, nil, 0, nil, WithTelemetry(rec))
}

func newEnabledRecorder(t *testing.T) *telemetry.Recorder {
	t.Helper()
	rec, err := telemetry.NewRecorder("test-node", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return rec
}

func TestMessageLocalRecordedOnSuccessfulPost(t *testing.T) {
	rec := newEnabledRecorder(t)
	h := newInstrumentedTestHandler(t, rec)

	rr := postJSON(t, h, map[string]string{"body": "hello telemetry"})
	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body: %s", rr.Code, rr.Body.String())
	}
	var msg store.Message
	if err := json.NewDecoder(rr.Body).Decode(&msg); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	page := rec.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected exactly 1 retained event, got %d", page.Count)
	}
	ev := page.Events[0]
	if ev.Kind != telemetry.KindMessageLocal {
		t.Errorf("kind = %v, want message_local", ev.Kind)
	}
	if ev.Outcome != telemetry.OutcomeStored {
		t.Errorf("outcome = %v, want stored", ev.Outcome)
	}
	if ev.MessageID != msg.ID {
		t.Errorf("event message ID %q != response message ID %q", ev.MessageID, msg.ID)
	}
	if ev.NodeID != "test-node" {
		t.Errorf("event node ID = %q, want test-node", ev.NodeID)
	}
}

func TestMessageLocalNotRecordedOnFailedPost(t *testing.T) {
	rec := newEnabledRecorder(t)
	h := newInstrumentedTestHandler(t, rec)

	// Empty body: a definitive 400 rejection — no event may be recorded.
	rr := postJSON(t, h, map[string]string{"body": ""})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rr.Code)
	}

	// Malformed JSON: a definitive 400 rejection.
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/api/messages",
		strings.NewReader("{not json"))
	req.Header.Set("Content-Type", "application/json")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req)
	if rr2.Code == http.StatusCreated {
		t.Fatal("malformed JSON unexpectedly accepted")
	}

	if page := rec.Snapshot(10); page.Count != 0 {
		t.Errorf("failed POSTs must not produce telemetry events, got %d", page.Count)
	}
}

// TestMessageLocalCarriesAdmissionAuthority: the local message event is
// attributed to the authority context captured at the ADMISSION boundary
// (the accepted cluster/epoch the write was admitted under) — not to a
// context published afterwards, and not left unknown while a valid context
// exists (Milestone 6B Stage 2, section 3).
func TestMessageLocalCarriesAdmissionAuthority(t *testing.T) {
	rec := newEnabledRecorder(t)
	st := newTestStore(t)
	ctrl := makeController(t, lifecycle.READY)
	h := NewWithStoreAndCallbackAndRetentionAndInitialSync(Node{ID: "test-node"}, st, nil, ctrl, 0, nil, WithTelemetry(rec))

	rr := postJSON(t, h, map[string]string{"body": "hello authority"})
	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body: %s", rr.Code, rr.Body.String())
	}

	page := rec.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected exactly 1 retained event, got %d", page.Count)
	}
	ev := page.Events[0]
	if ev.Kind != telemetry.KindMessageLocal || ev.Outcome != telemetry.OutcomeStored {
		t.Fatalf("event = %+v, want message_local/stored", ev)
	}
	if ev.ClusterID != defaultTestMetadata.ClusterID || ev.EpochID != defaultTestMetadata.EpochID {
		t.Errorf("event authority = (%q, %q), want the admitted context (%q, %q)",
			ev.ClusterID, ev.EpochID, defaultTestMetadata.ClusterID, defaultTestMetadata.EpochID)
	}
}

// TestMessageLocalUnknownAuthorityWhenLifecycleDisabled: with lifecycle
// protection disabled there is no authority context — the event records
// unknown authority (empty fields), never a fabricated context.
func TestMessageLocalUnknownAuthorityWhenLifecycleDisabled(t *testing.T) {
	rec := newEnabledRecorder(t)
	h := newInstrumentedTestHandler(t, rec)

	rr := postJSON(t, h, map[string]string{"body": "hello no lifecycle"})
	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body: %s", rr.Code, rr.Body.String())
	}
	page := rec.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected exactly 1 retained event, got %d", page.Count)
	}
	if ev := page.Events[0]; ev.ClusterID != "" || ev.EpochID != "" {
		t.Errorf("lifecycle-disabled event authority = (%q, %q), want empty (unknown)",
			ev.ClusterID, ev.EpochID)
	}
}

func TestTelemetryDisabledPreservesBehavior(t *testing.T) {
	// (a) No recorder configured at all (the explicit telemetry-disabled
	// wiring mode): POST behavior and the response are unchanged.
	hNoRec := newInstrumentedTestHandler(t, nil)
	rrNo := postJSON(t, hNoRec, map[string]string{"body": "no recorder"})
	if rrNo.Code != http.StatusCreated {
		t.Fatalf("without a recorder: status = %d, want 201", rrNo.Code)
	}

	// (b) A disabled recorder: recording is a silent no-op; the response is
	// identical.
	recDisabled, err := telemetry.NewRecorder("test-node", telemetry.Config{Enabled: false})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	hDis := newInstrumentedTestHandler(t, recDisabled)
	rrDis := postJSON(t, hDis, map[string]string{"body": "disabled recorder"})
	if rrDis.Code != http.StatusCreated {
		t.Fatalf("with a disabled recorder: status = %d, want 201", rrDis.Code)
	}
	// Both responses must be well-formed 201 message objects (they differ
	// only by the generated ID/timestamp).
	for _, body := range []string{rrNo.Body.String(), rrDis.Body.String()} {
		var msg store.Message
		if err := json.Unmarshal([]byte(body), &msg); err != nil || msg.ID == "" || msg.Body == "" {
			t.Errorf("response malformed for a disabled-mode POST: %q (%v)", body, err)
		}
	}
	if page := recDisabled.Snapshot(10); page.Count != 0 {
		t.Errorf("disabled recorder must retain nothing, got %d events", page.Count)
	}
}
