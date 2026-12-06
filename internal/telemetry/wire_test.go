package telemetry

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestKindOutcomeWireFormat verifies the JSON wire form of the typed
// enums: kinds and outcomes serialize as their documented string labels
// (never raw integers), and decode back exactly. Unknown strings decode
// to the Unknown zero value — never to a guessed kind or outcome.
func TestKindOutcomeWireFormat(t *testing.T) {
	kinds := map[Kind]string{
		KindMessageLocal:   "message_local",
		KindGossipDelivery: "gossip_delivery",
		KindGossipInbound:  "gossip_inbound",
		KindAntiEntropy:    "antientropy",
		KindBootstrap:      "bootstrap",
		KindLifecycle:      "lifecycle",
		KindInitialSync:    "initial_sync",
		KindUnknown:        "unknown",
	}
	for k, want := range kinds {
		data, err := json.Marshal(k)
		if err != nil {
			t.Fatalf("marshal kind %d: %v", k, err)
		}
		if string(data) != `"`+want+`"` {
			t.Errorf("kind wire form = %s, want %q", data, want)
		}
		var got Kind
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("unmarshal kind %s: %v", data, err)
		}
		if got != k {
			t.Errorf("kind round trip: %d -> %s -> %d", k, want, got)
		}
	}

	outcomes := map[Outcome]string{
		OutcomeAttempted:    "attempted",
		OutcomeAcknowledged: "acknowledged",
		OutcomeFailed:       "failed",
		OutcomeStored:       "stored",
		OutcomeInserted:     "inserted",
		OutcomeDuplicate:    "duplicate",
		OutcomeConflict:     "conflict",
		OutcomeExpired:      "expired",
		OutcomeCommitted:    "committed",
		OutcomeTransitioned: "transitioned",
		OutcomeComplete:     "complete",
		OutcomeUnknown:      "unknown",
	}
	for o, want := range outcomes {
		data, err := json.Marshal(o)
		if err != nil {
			t.Fatalf("marshal outcome %d: %v", o, err)
		}
		if string(data) != `"`+want+`"` {
			t.Errorf("outcome wire form = %s, want %q", data, want)
		}
		var got Outcome
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("unmarshal outcome %s: %v", data, err)
		}
		if got != o {
			t.Errorf("outcome round trip: %d -> %s -> %d", o, want, got)
		}
	}

	// Unknown strings decode to Unknown, never to a guessed value.
	var k Kind
	if err := json.Unmarshal([]byte(`"not_a_kind"`), &k); err != nil {
		t.Fatalf("unmarshal unknown kind: %v", err)
	}
	if k != KindUnknown {
		t.Errorf("unknown kind string decoded to %d, want KindUnknown", k)
	}
	var o Outcome
	if err := json.Unmarshal([]byte(`"not_an_outcome"`), &o); err != nil {
		t.Fatalf("unmarshal unknown outcome: %v", err)
	}
	if o != OutcomeUnknown {
		t.Errorf("unknown outcome string decoded to %d, want OutcomeUnknown", o)
	}
	// Numeric encodings are tolerated on decode (forward/backward compat).
	if err := json.Unmarshal([]byte(`3`), &k); err != nil {
		t.Fatalf("unmarshal numeric kind: %v", err)
	}
	if k != KindGossipInbound {
		t.Errorf("numeric kind decoded to %d, want KindGossipInbound", k)
	}
}

// TestEventPageJSONRoundTrip verifies that a retained page survives a JSON
// round trip through the wire form intact (this is what the peer telemetry
// client and the web aggregator actually exchange).
func TestEventPageJSONRoundTrip(t *testing.T) {
	r := mustRecorder(t, Config{Enabled: true, Capacity: 16})
	r.RecordMessageLocal(testUUID(1))
	r.RecordGossipDelivery(testUUID(2), "gossipgrid-1", 2, OutcomeFailed, "transport timeout")
	r.RecordLifecycle("SYNCING", "READY", "epoch accepted")
	r.RecordAntiEntropy("gossipgrid-1", OutcomeCommitted, "", Counts{Inserted: 3, PagesCompleted: 1}, "")

	page := r.Snapshot(10)
	data, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("marshal page: %v", err)
	}
	// The wire form carries the documented string labels, not integers.
	for _, want := range []string{`"message_local"`, `"gossip_delivery"`, `"lifecycle"`, `"antientropy"`,
		`"stored"`, `"failed"`, `"transitioned"`, `"committed"`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("page JSON missing wire label %s: %s", want, truncateForTest(string(data), 400))
		}
	}
	var got Page
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal page: %v", err)
	}
	if got.Enabled != page.Enabled || got.StreamID != page.StreamID || got.Count != page.Count {
		t.Errorf("page round trip mismatch: %+v vs %+v", got, page)
	}
	if len(got.Events) != len(page.Events) {
		t.Fatalf("event count round trip: %d vs %d", len(got.Events), len(page.Events))
	}
	for i := range page.Events {
		if got.Events[i].Kind != page.Events[i].Kind || got.Events[i].Outcome != page.Events[i].Outcome {
			t.Errorf("event %d enum round trip: %q/%q -> %q/%q", i,
				page.Events[i].Kind, page.Events[i].Outcome, got.Events[i].Kind, got.Events[i].Outcome)
		}
		if got.Events[i].Seq != page.Events[i].Seq || got.Events[i].MessageID != page.Events[i].MessageID {
			t.Errorf("event %d identity round trip mismatch", i)
		}
	}
}

func truncateForTest(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
