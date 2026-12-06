package telemetry

import (
	"strings"
	"testing"
)

// Operation-specific authority association regressions (Milestone 6B
// Stage 2, section 3). The SetAuthority observer publishes the LATEST
// accepted cluster/epoch identities — it does not necessarily establish the
// authority context under which an in-flight operation occurred. These
// tests verify the conservative association rule:
//
//   - an event recorded with an explicit operation-specific context keeps
//     that context, even when the published context moves on afterwards;
//   - an explicit context is NEVER replaced by the published context: an
//     empty explicit context records as unknown, not as the latest;
//   - invalid explicit fields record as unknown (never malformed material,
//     never a fallback to an unrelated context);
//   - mixed-authority retained history stays faithfully distinct: events
//     recorded under different authority contexts are never relabeled;
//   - the published context remains the association of last resort for
//     events recorded at boundaries where it IS the operation's context
//     (acceptance-driven transitions, admission-revalidating commits).

func TestRecordWithAuthorityKeepsOperationContext(t *testing.T) {
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	r.SetAuthority("cluster-a", "epoch-1")
	r.RecordWithAuthority(Event{Kind: KindGossipDelivery, Outcome: OutcomeAttempted, MessageID: testUUID(1)}, "cluster-a", "epoch-op")

	// The authority moves on DURING the in-flight operation.
	r.SetAuthority("cluster-a", "epoch-2")

	// A plain Record after the move carries the NEW published context.
	r.Record(Event{Kind: KindLifecycle, Outcome: OutcomeTransitioned, PrevState: "A", NewState: "B"})

	page := r.Snapshot(10)
	if page.Count != 2 {
		t.Fatalf("expected 2 retained events, got %d", page.Count)
	}
	// The operation-scoped event keeps its OWN context — never the newer
	// published one.
	if page.Events[0].ClusterID != "cluster-a" || page.Events[0].EpochID != "epoch-op" {
		t.Errorf("operation event authority = (%q, %q), want (cluster-a, epoch-op)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
	// The boundary event carries the published context.
	if page.Events[1].ClusterID != "cluster-a" || page.Events[1].EpochID != "epoch-2" {
		t.Errorf("published event authority = (%q, %q), want (cluster-a, epoch-2)",
			page.Events[1].ClusterID, page.Events[1].EpochID)
	}
}

func TestRecordWithAuthorityNeverFallsBackToPublished(t *testing.T) {
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	// A published context exists...
	r.SetAuthority("cluster-a", "epoch-1")
	// ...but an operation that cannot establish its own context records as
	// UNKNOWN — the published context is never stamped onto it.
	r.RecordWithAuthority(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: testUUID(1)}, "", "")

	page := r.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected 1 retained event, got %d", page.Count)
	}
	if page.Events[0].ClusterID != "" || page.Events[0].EpochID != "" {
		t.Errorf("event authority = (%q, %q), want empty (unknown stays unknown)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
}

func TestRecordWithAuthorityInvalidFieldsRecordUnknown(t *testing.T) {
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	r.RecordWithAuthority(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: testUUID(1)},
		strings.Repeat("c", maxAuthorityBytes+1), "epoch\n2")
	page := r.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected 1 retained event, got %d", page.Count)
	}
	if page.Events[0].ClusterID != "" || page.Events[0].EpochID != "" {
		t.Errorf("event authority = (%q, %q), want empty (invalid fields record as unknown)",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
}

func TestMixedAuthorityRetainedHistoryStaysDistinct(t *testing.T) {
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	// Three operations under three authority contexts, interleaved with
	// published-context movements.
	r.SetAuthority("cluster-a", "epoch-1")
	r.RecordWithAuthority(Event{Kind: KindAntiEntropy, Outcome: OutcomeCommitted, MessageID: testUUID(1)}, "cluster-a", "epoch-1")
	r.SetAuthority("cluster-a", "epoch-2")
	r.Record(Event{Kind: KindAntiEntropy, Outcome: OutcomeCommitted, MessageID: testUUID(2)})
	r.RecordWithAuthority(Event{Kind: KindAntiEntropy, Outcome: OutcomeCommitted, MessageID: testUUID(3)}, "cluster-b", "epoch-9")

	page := r.Snapshot(10)
	if page.Count != 3 {
		t.Fatalf("expected 3 retained events, got %d", page.Count)
	}
	want := [][2]string{
		{"cluster-a", "epoch-1"},
		{"cluster-a", "epoch-2"},
		{"cluster-b", "epoch-9"},
	}
	for i, w := range want {
		if page.Events[i].ClusterID != w[0] || page.Events[i].EpochID != w[1] {
			t.Errorf("event %d authority = (%q, %q), want (%q, %q)",
				i, page.Events[i].ClusterID, page.Events[i].EpochID, w[0], w[1])
		}
	}
	// A later SetAuthority never relabels the mixed history.
	r.SetAuthority("cluster-z", "epoch-99")
	page = r.Snapshot(10)
	for i, w := range want {
		if page.Events[i].ClusterID != w[0] || page.Events[i].EpochID != w[1] {
			t.Errorf("event %d relabeled after later SetAuthority: (%q, %q), want (%q, %q)",
				i, page.Events[i].ClusterID, page.Events[i].EpochID, w[0], w[1])
		}
	}
}

func TestAuthorityAccessor(t *testing.T) {
	var nilRec *Recorder
	if c, e := nilRec.Authority(); c != "" || e != "" {
		t.Errorf("nil recorder authority = (%q, %q), want empty", c, e)
	}
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	if c, e := r.Authority(); c != "" || e != "" {
		t.Errorf("unpublished recorder authority = (%q, %q), want empty", c, e)
	}
	r.SetAuthority("cluster-a", "epoch-1")
	if c, e := r.Authority(); c != "cluster-a" || e != "epoch-1" {
		t.Errorf("published authority = (%q, %q), want (cluster-a, epoch-1)", c, e)
	}
}

// TestRecordDoesNotPreserveCallerAuthority: the recorder ALWAYS assigns the
// authority fields — a caller-provided value on the input event is never
// preserved (the recorder is the single source of the stamping).
func TestRecordDoesNotPreserveCallerAuthority(t *testing.T) {
	r, err := NewRecorder("node-a", Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	// No authority published: a caller-set value must not survive.
	r.Record(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: testUUID(1), ClusterID: "sneaky", EpochID: "sneaky"})
	page := r.Snapshot(10)
	if page.Count != 1 {
		t.Fatalf("expected 1 retained event, got %d", page.Count)
	}
	if page.Events[0].ClusterID != "" || page.Events[0].EpochID != "" {
		t.Errorf("caller-set authority preserved: (%q, %q), want empty",
			page.Events[0].ClusterID, page.Events[0].EpochID)
	}
}
