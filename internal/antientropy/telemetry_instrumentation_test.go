package antientropy

import (
	"context"
	"testing"
	"time"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/telemetry"
)

// Production-path instrumentation regressions (Milestone 6B Stage 2,
// section 7) for ordinary anti-entropy and bootstrap/reconstruction.
//
// These tests drive the ACTUAL syncPeer / sweep Execute paths with the
// deterministic fakes the suite already uses, and verify the instrumentation
// boundaries:
//
//   - ordinary anti-entropy: one event per CONFIRMED insertion; a page
//     commit recorded only after the cursor commit linearized; a completed
//     sweep recorded after the commit; a conflict FAILS the page (cursor
//     not advanced, no commit event) while already-inserted records in the
//     same batch are PRESERVED (partial-commit semantics — batches are not
//     atomic);
//   - bootstrap: page-level events are recorded ONLY after the progress
//     commit was accepted, with aggregate counts from the existing page
//     result (never ID lists); the terminal event reflects the sweep's
//     cumulative ACTUAL progress (matching the authoritative result
//     accounting);
//   - telemetry-disabled equivalence: identical reconciliation behavior,
//     nothing recorded.

// antiTelTarget returns the deterministic peer target used by these tests.
func antiTelTarget() PeerTarget {
	return PeerTarget{DialAddr: "127.0.0.1:8443", ExpectedIdentity: "gossipgrid-1.suffix", PodIdentity: "gossipgrid-1"}
}

// antiTelMsgs builds fetch responses for the given IDs.
func antiTelMsgs(ids []string) map[string]peertls.SyncMessageWire {
	msgs := make(map[string]peertls.SyncMessageWire)
	for _, id := range ids {
		msgs[id] = peertls.SyncMessageWire{ID: id, Body: "body-" + id[:8], Origin: "gossipgrid-1", CreatedAt: "2026-11-20T12:00:00Z"}
	}
	return msgs
}

// antiTelEvents returns the recorded anti-entropy events oldest-first.
func antiTelEvents(t *testing.T, rec *telemetry.Recorder) []telemetry.Event {
	t.Helper()
	page := rec.Snapshot(200)
	var out []telemetry.Event
	for _, ev := range page.Events {
		if ev.Kind == telemetry.KindAntiEntropy {
			out = append(out, ev)
		}
	}
	return out
}

func newAntiTelRecorder(t *testing.T, enabled bool) *telemetry.Recorder {
	t.Helper()
	rec, err := telemetry.NewRecorder("gossipgrid-0", telemetry.Config{Enabled: enabled})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return rec
}

// --- Ordinary anti-entropy ---

// TestAntiEntropyTelemetryInsertedAndSweepCommit: a successful single-page
// reconciliation records one event per confirmed insertion, the page commit
// (AFTER the cursor commit linearized), and the completed-sweep commit —
// with aggregate counts only (never ID lists in the commit events).
func TestAntiEntropyTelemetryInsertedAndSweepCommit(t *testing.T) {
	ids := genUUIDs(0, 3)
	target := antiTelTarget()

	src := &fakePeerSource{}
	src.setPeers([]PeerTarget{target})
	inv := &fakeInventoryClient{inv: map[string][]string{target.ExpectedIdentity: ids}}
	fetcher := &fakeMessageFetcher{msgs: antiTelMsgs(ids)}
	local := &fakeLocalStore{ids: map[string]bool{}}

	cfg := Config{Interval: 100 * time.Hour, PageSize: 10, FetchBatchSize: 5, MaxPagesPerPeer: 4, Workers: 1, RequestTimeout: time.Second}
	e := New(cfg, src, inv, fetcher, local, nil)
	rec := newAntiTelRecorder(t, true)
	e.SetTelemetry(rec)

	e.syncPeer(context.Background(), target)

	// All records reconciled.
	local.mu.Lock()
	gotAll := len(local.ids) == 3
	local.mu.Unlock()
	if !gotAll {
		t.Fatal("expected all 3 records reconciled")
	}

	events := antiTelEvents(t, rec)
	if len(events) != 5 {
		t.Fatalf("expected 5 events (3 inserted + page commit + sweep commit), got %d: %+v", len(events), events)
	}
	// One event per confirmed insertion, oldest-first, in inventory order.
	for i, id := range ids {
		ev := events[i]
		if ev.Outcome != telemetry.OutcomeInserted || ev.MessageID != id {
			t.Errorf("insertion event %d = %+v, want inserted for %s", i, ev, id)
		}
		if ev.Peer != "gossipgrid-1" {
			t.Errorf("insertion event %d peer = %q, want the logical peer identity", i, ev.Peer)
		}
	}
	// The page commit carries aggregate counts only.
	pageCommit := events[3]
	if pageCommit.Outcome != telemetry.OutcomeCommitted {
		t.Errorf("page commit outcome = %v, want committed", pageCommit.Outcome)
	}
	if pageCommit.MessageID != "" {
		t.Errorf("page commit must never carry message IDs, got %q", pageCommit.MessageID)
	}
	if pageCommit.Counts.PagesCompleted != 1 || pageCommit.Counts.Inventoried != 3 || pageCommit.Counts.Missing != 3 {
		t.Errorf("page commit counts = %+v, want {PagesCompleted:1 Inventoried:3 Missing:3}", pageCommit.Counts)
	}
	// The completed-sweep commit is the last event.
	sweepCommit := events[4]
	if sweepCommit.Outcome != telemetry.OutcomeCommitted || sweepCommit.Reason != "full inventory sweep complete" {
		t.Errorf("sweep commit = %+v, want committed with the full-sweep reason", sweepCommit)
	}
	if sweepCommit.Counts.PagesCompleted != 1 {
		t.Errorf("sweep commit PagesCompleted = %d, want 1", sweepCommit.Counts.PagesCompleted)
	}
}

// TestAntiEntropyTelemetryPartialCommitOnConflict: a conflict FAILS the
// page (no commit event, cursor not advanced, pass not completed), while
// records already inserted in the same batch are PRESERVED — the
// partial-commit semantics (batches are NOT atomic) are reflected exactly
// in the events: inserted events for the preserved records, one conflict
// event for the conflicting ID, and NO committed event.
func TestAntiEntropyTelemetryPartialCommitOnConflict(t *testing.T) {
	ids := genUUIDs(0, 5)
	conflictID := ids[2]
	target := antiTelTarget()

	src := &fakePeerSource{}
	src.setPeers([]PeerTarget{target})
	inv := &fakeInventoryClient{inv: map[string][]string{target.ExpectedIdentity: ids}}
	fetcher := &fakeMessageFetcher{msgs: antiTelMsgs(ids)}
	// conflictStore reports all IDs as missing (the race simulation) but
	// rejects the conflictID with an immutable-content conflict.
	local := &conflictStore{ids: map[string]bool{}, conflictID: conflictID}

	cfg := Config{Interval: 100 * time.Hour, PageSize: 10, FetchBatchSize: 5, MaxPagesPerPeer: 4, Workers: 1, RequestTimeout: time.Second}
	e := New(cfg, src, inv, fetcher, local, nil)
	rec := newAntiTelRecorder(t, true)
	e.SetTelemetry(rec)

	e.syncPeer(context.Background(), target)

	// Partial-commit semantics: the records inserted BEFORE the conflict
	// are preserved (no rollback); the conflict and later records are not
	// inserted.
	local.mu.Lock()
	preserved0, preserved1 := local.ids[ids[0]], local.ids[ids[1]]
	conflictStored, laterStored := local.ids[ids[2]], local.ids[ids[3]]
	local.mu.Unlock()
	if !preserved0 || !preserved1 {
		t.Errorf("records inserted before the conflict were rolled back: id0=%v id1=%v (want both preserved)", preserved0, preserved1)
	}
	if laterStored {
		t.Error("a record after the conflict was inserted (the page must fail at the conflict)")
	}
	_ = conflictStored // the conflict fake marks the ID stored; only the event matters here

	events := antiTelEvents(t, rec)
	if len(events) != 3 {
		t.Fatalf("expected 3 events (2 inserted + 1 conflict, no commit), got %d: %+v", len(events), events)
	}
	if events[0].Outcome != telemetry.OutcomeInserted || events[0].MessageID != ids[0] {
		t.Errorf("event 0 = %+v, want inserted for ids[0]", events[0])
	}
	if events[1].Outcome != telemetry.OutcomeInserted || events[1].MessageID != ids[1] {
		t.Errorf("event 1 = %+v, want inserted for ids[1]", events[1])
	}
	conf := events[2]
	if conf.Outcome != telemetry.OutcomeConflict || conf.MessageID != conflictID {
		t.Errorf("conflict event = %+v, want conflict for %s", conf, conflictID)
	}
	if conf.Counts.Conflicts != 1 {
		t.Errorf("conflict event Counts = %+v, want {Conflicts:1}", conf.Counts)
	}
	// NO committed event: the page failed, the cursor is not advanced, and
	// the sweep is not complete.
	for _, ev := range events {
		if ev.Outcome == telemetry.OutcomeCommitted {
			t.Errorf("a failed page must not record a committed event, got %+v", ev)
		}
	}
	e.mu.Lock()
	cursor := e.cursors["gossipgrid-1"]
	var cursorVal string
	if cursor != nil {
		cursorVal = cursor.cursor
	}
	e.mu.Unlock()
	if cursorVal != "" {
		t.Errorf("cursor advanced after a conflict (%q), want it not advanced", cursorVal)
	}
}

// TestAntiEntropyTelemetryExpiredSkip: with retention enabled, an expired
// record produces an expired event (the established skip boundary); the
// fresh record is inserted; the page is NOT failed (the sweep completes).
func TestAntiEntropyTelemetryExpiredSkip(t *testing.T) {
	base := "2026-06-01T12:00:00Z"
	freshTime := "2026-06-01T11:30:00Z"   // within the 2h TTL
	expiredTime := "2026-06-01T06:00:00Z" // beyond the 2h TTL
	freshID := "019a0000-0000-7000-0000-0000000000f1"
	expiredID := "019a0000-0000-7000-0000-0000000000f2"
	target := antiTelTarget()

	src := &fakePeerSource{}
	src.setPeers([]PeerTarget{target})
	inv := &fakeInventoryClient{inv: map[string][]string{target.ExpectedIdentity: {freshID, expiredID}}}
	fetcher := &fakeMessageFetcher{msgs: map[string]peertls.SyncMessageWire{
		freshID:   {ID: freshID, Body: "fresh", Origin: "gossipgrid-1", CreatedAt: freshTime},
		expiredID: {ID: expiredID, Body: "expired", Origin: "gossipgrid-1", CreatedAt: expiredTime},
	}}
	local := &fakeLocalStore{ids: map[string]bool{}}

	fixedNow, err := time.Parse(time.RFC3339, base)
	if err != nil {
		t.Fatalf("parse base time: %v", err)
	}
	cfg := Config{Interval: 100 * time.Hour, PageSize: 10, FetchBatchSize: 5, MaxPagesPerPeer: 4, Workers: 1, RequestTimeout: time.Second}
	e := WithClock(cfg, src, inv, fetcher, local, nil, func() time.Time { return fixedNow })
	e.SetRetentionTTL(2 * time.Hour)
	rec := newAntiTelRecorder(t, true)
	e.SetTelemetry(rec)

	e.syncPeer(context.Background(), target)

	events := antiTelEvents(t, rec)
	if len(events) != 4 {
		t.Fatalf("expected 4 events (inserted + expired + page commit + sweep commit), got %d: %+v", len(events), events)
	}
	// Inventory order: fresh first (inserted), then expired (skipped).
	if events[0].Outcome != telemetry.OutcomeInserted || events[0].MessageID != freshID {
		t.Errorf("event 0 = %+v, want inserted for the fresh record", events[0])
	}
	exp := events[1]
	if exp.Outcome != telemetry.OutcomeExpired || exp.MessageID != expiredID {
		t.Errorf("event 1 = %+v, want expired for %s", exp, expiredID)
	}
	if exp.Reason == "" {
		t.Error("expired event must carry a bounded reason")
	}
	// The page is NOT failed: both the page commit and the completed-sweep
	// event are present — the expired skip did not fail the page.
	if events[2].Outcome != telemetry.OutcomeCommitted {
		t.Errorf("event 2 = %+v, want the page commit (the expired skip must not fail the page)", events[2])
	}
	if events[3].Outcome != telemetry.OutcomeCommitted || events[3].Reason != "full inventory sweep complete" {
		t.Errorf("event 3 = %+v, want the completed-sweep event", events[3])
	}
	local.mu.Lock()
	freshStored, expiredStored := local.ids[freshID], local.ids[expiredID]
	local.mu.Unlock()
	if !freshStored || expiredStored {
		t.Errorf("retention outcome wrong: fresh=%v expired=%v (want fresh stored, expired not stored)", freshStored, expiredStored)
	}
}

// TestAntiEntropyTelemetryDisabledEquivalence: with collection disabled,
// reconciliation behavior is IDENTICAL (all missing records repaired) and
// nothing is recorded.
func TestAntiEntropyTelemetryDisabledEquivalence(t *testing.T) {
	ids := genUUIDs(0, 3)
	target := antiTelTarget()

	src := &fakePeerSource{}
	src.setPeers([]PeerTarget{target})
	inv := &fakeInventoryClient{inv: map[string][]string{target.ExpectedIdentity: ids}}
	fetcher := &fakeMessageFetcher{msgs: antiTelMsgs(ids)}
	local := &fakeLocalStore{ids: map[string]bool{}}

	cfg := Config{Interval: 100 * time.Hour, PageSize: 10, FetchBatchSize: 5, MaxPagesPerPeer: 4, Workers: 1, RequestTimeout: time.Second}
	e := New(cfg, src, inv, fetcher, local, nil)
	rec := newAntiTelRecorder(t, false)
	e.SetTelemetry(rec)

	e.syncPeer(context.Background(), target)

	// Identical reconciliation outcome.
	local.mu.Lock()
	gotAll := len(local.ids) == 3
	local.mu.Unlock()
	if !gotAll {
		t.Fatal("telemetry-disabled reconciliation must repair all records")
	}
	// Nothing recorded.
	if events := antiTelEvents(t, rec); len(events) != 0 {
		t.Errorf("telemetry-disabled reconciliation recorded %d event(s), want 0: %+v", len(events), events)
	}
}

// --- Bootstrap / reconstruction ---

// bootstrapTelEvents returns the recorded bootstrap events oldest-first.
func bootstrapTelEvents(t *testing.T, rec *telemetry.Recorder) []telemetry.Event {
	t.Helper()
	page := rec.Snapshot(200)
	var out []telemetry.Event
	for _, ev := range page.Events {
		if ev.Kind == telemetry.KindBootstrap {
			out = append(out, ev)
		}
	}
	return out
}

// runBootstrapSweep builds the production-wired sweep test engine, runs one
// Execute invocation, and returns the result and recorder. When
// publishedAuthority is supplied (exactly clusterID, epochID), it is
// published on the recorder BEFORE the sweep runs — simulating unrelated
// cached metadata (a stale or different epoch) that the sweep must never
// claim as its own operation context.
func runBootstrapSweep(t *testing.T, local LocalStore, ids []string, enabled bool, publishedAuthority ...string) (BootstrapSweepResult, *telemetry.Recorder) {
	t.Helper()
	if len(publishedAuthority) != 0 && len(publishedAuthority) != 2 {
		t.Fatalf("publishedAuthority must be empty or exactly (clusterID, epochID), got %d value(s)", len(publishedAuthority))
	}
	invClient := &fakeInventoryClient{inv: map[string][]string{"gossipgrid-0": ids}}
	fetcher := &fakeMessageFetcher{msgs: bootstrapMsgs(ids)}
	engine, _ := newSweepTestEngine(t, invClient, fetcher, local)
	rec := newAntiTelRecorder(t, enabled)
	if len(publishedAuthority) == 2 {
		rec.SetAuthority(publishedAuthority[0], publishedAuthority[1])
	}
	engine.SetTelemetry(rec)
	sel := newTestSelectionResult(t, lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"})
	sweep, err := NewBootstrapSweep(sweepConfig(), sel, engine, "gossipgrid-1")
	if err != nil {
		t.Fatalf("NewBootstrapSweep: %v", err)
	}
	result := sweep.Execute(context.Background())
	return result, rec
}

// TestBootstrapSweepTelemetryCommittedProgress: a completed single-page
// sweep records a committed page event (aggregate counts from the actual
// page result, recorded ONLY after the progress commit was accepted) and a
// terminal complete event reflecting the sweep's cumulative ACTUAL
// progress — the event counts match the authoritative result accounting.
func TestBootstrapSweepTelemetryCommittedProgress(t *testing.T) {
	ids := []string{"id-1", "id-2", "id-3"}
	local := &fakeLocalStore{ids: make(map[string]bool)}

	result, rec := runBootstrapSweep(t, local, ids, true)
	if result.Outcome != OutcomePassComplete {
		t.Fatalf("expected OutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}

	events := bootstrapTelEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 bootstrap events (committed + complete), got %d: %+v", len(events), events)
	}
	committed, complete := events[0], events[1]
	if committed.Outcome != telemetry.OutcomeCommitted || committed.Reason != "bootstrap page committed" {
		t.Errorf("first event = %+v, want the committed page event", committed)
	}
	if complete.Outcome != telemetry.OutcomeComplete || complete.Reason != "bootstrap inventory pass complete" {
		t.Errorf("second event = %+v, want the pass-complete event", complete)
	}
	// The peer identity is the bootstrap SOURCE (the logical pod identity),
	// never a raw network address.
	if committed.Peer != "gossipgrid-0" || complete.Peer != "gossipgrid-0" {
		t.Errorf("bootstrap events peer = %q / %q, want the source pod identity gossipgrid-0", committed.Peer, complete.Peer)
	}
	// Aggregate counts only — never ID lists (events carry no message IDs).
	if committed.MessageID != "" || complete.MessageID != "" {
		t.Error("bootstrap events must never carry message IDs")
	}
	// The counts reflect the ACTUAL committed progress: they match the
	// authoritative sweep accounting.
	auth := result.Progress.Records
	if committed.Counts.Inventoried != auth.Inventoried || committed.Counts.Missing != auth.Missing ||
		committed.Counts.Fetched != auth.Fetched || committed.Counts.Inserted != auth.Inserted ||
		committed.Counts.AlreadyPresent != auth.AlreadyPresent || committed.Counts.Expired != auth.Expired ||
		committed.Counts.Conflicts != auth.Conflict || committed.Counts.PagesCompleted != 1 {
		t.Errorf("committed event counts %+v do not reflect the actual progress %+v (page completed=1)", committed.Counts, auth)
	}
	if complete.Counts.Inserted != auth.Inserted || complete.Counts.PagesCompleted != result.Progress.PagesCompleted {
		t.Errorf("complete event counts %+v do not reflect the cumulative progress %+v", complete.Counts, auth)
	}
	if committed.Counts.Inserted != 3 || complete.Counts.Inserted != 3 {
		t.Errorf("expected 3 inserted records in both events, got %d / %d", committed.Counts.Inserted, complete.Counts.Inserted)
	}
}

// TestBootstrapSweepTelemetryPartialInstallCounts: when some records are
// already present, the committed event's counts distinguish actual
// committed insertions from already-present records — the event never
// fabricates progress.
func TestBootstrapSweepTelemetryPartialInstallCounts(t *testing.T) {
	ids := []string{"id-1", "id-2", "id-3"}
	local := &fakeLocalStore{ids: make(map[string]bool)}
	local.addLocal(ids[0])
	local.addLocal(ids[1])

	result, rec := runBootstrapSweep(t, local, ids, true)
	if result.Outcome != OutcomePassComplete {
		t.Fatalf("expected OutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}

	events := bootstrapTelEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 bootstrap events, got %d: %+v", len(events), events)
	}
	committed := events[0]
	auth := result.Progress.Records
	// The event counts mirror the authoritative accounting exactly.
	if committed.Counts.Inserted != auth.Inserted || committed.Counts.AlreadyPresent != auth.AlreadyPresent ||
		committed.Counts.Inventoried != auth.Inventoried || committed.Counts.Missing != auth.Missing {
		t.Errorf("committed event counts %+v do not mirror the authoritative progress %+v", committed.Counts, auth)
	}
	if committed.Counts.Inserted != 1 {
		t.Errorf("expected exactly 1 committed insertion, got %d (counts %+v)", committed.Counts.Inserted, committed.Counts)
	}
}

// TestBootstrapSweepTelemetryDisabledEquivalence: with collection disabled,
// the sweep behaves identically (the pass completes, records are installed)
// and nothing is recorded.
func TestBootstrapSweepTelemetryDisabledEquivalence(t *testing.T) {
	ids := []string{"id-1", "id-2", "id-3"}
	local := &fakeLocalStore{ids: make(map[string]bool)}

	result, rec := runBootstrapSweep(t, local, ids, false)
	if result.Outcome != OutcomePassComplete {
		t.Fatalf("expected OutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}
	local.mu.Lock()
	gotAll := len(local.ids) == 3
	local.mu.Unlock()
	if !gotAll {
		t.Fatal("telemetry-disabled sweep must install all records")
	}
	if events := bootstrapTelEvents(t, rec); len(events) != 0 {
		t.Errorf("telemetry-disabled sweep recorded %d event(s), want 0: %+v", len(events), events)
	}
}

// TestBootstrapSweepTelemetryUsesPinnedTargetNotPublishedAuthority: the
// bootstrap sweep's committed and complete events carry the sweep's PINNED
// target cluster/epoch (the selection result's RequestContext, revalidated
// at every page boundary) — NOT whatever authority context happens to be
// published on the recorder. Publishing an unrelated, different context
// before the sweep runs must not relabel the bootstrap events (Milestone 6B
// Stage 2, section 3, corrected): the sweep has a concrete, revalidated
// operation context, so it records that context explicitly and never falls
// back to (or is overwritten by) the recorder's cached published context.
func TestBootstrapSweepTelemetryUsesPinnedTargetNotPublishedAuthority(t *testing.T) {
	ids := []string{"id-1", "id-2", "id-3"}
	local := &fakeLocalStore{ids: make(map[string]bool)}

	// Publish a DIFFERENT context on the recorder before the sweep runs.
	// The sweep's pinned target is (c1, e1) (from newTestSelectionResult);
	// the published context must never leak into the bootstrap events.
	result, rec := runBootstrapSweep(t, local, ids, true, "other-cluster", "other-epoch")
	if result.Outcome != OutcomePassComplete {
		t.Fatalf("expected OutcomePassComplete; got %s (err=%v)", result.Outcome, result.Error)
	}

	events := bootstrapTelEvents(t, rec)
	if len(events) != 2 {
		t.Fatalf("expected 2 bootstrap events (committed + complete), got %d: %+v", len(events), events)
	}
	for i, ev := range events {
		if ev.ClusterID != "c1" || ev.EpochID != "e1" {
			t.Errorf("bootstrap event %d authority = (%q, %q), want the sweep's pinned target (c1, e1) — the "+
				"recorder's published context (other-cluster/other-epoch) must never relabel the sweep's events",
				i, ev.ClusterID, ev.EpochID)
		}
	}
}

// TestAntiEntropyTelemetryOrdinaryRecordsUnknownAuthority: ordinary
// anti-entropy reconciliation establishes NO operation authority context of
// its own (the inventory/fetch path carries no revalidated cluster/epoch the
// way the bootstrap sweep's pinned target does), so its events record as
// UNKNOWN authority. Publishing a context on the recorder must NOT stamp
// ordinary anti-entropy events with that cached, unrelated metadata
// (Milestone 6B Stage 2, section 3, corrected).
func TestAntiEntropyTelemetryOrdinaryRecordsUnknownAuthority(t *testing.T) {
	ids := genUUIDs(0, 3)
	target := antiTelTarget()

	src := &fakePeerSource{}
	src.setPeers([]PeerTarget{target})
	inv := &fakeInventoryClient{inv: map[string][]string{target.ExpectedIdentity: ids}}
	fetcher := &fakeMessageFetcher{msgs: antiTelMsgs(ids)}
	local := &fakeLocalStore{ids: map[string]bool{}}

	cfg := Config{Interval: 100 * time.Hour, PageSize: 10, FetchBatchSize: 5, MaxPagesPerPeer: 4, Workers: 1, RequestTimeout: time.Second}
	e := New(cfg, src, inv, fetcher, local, nil)
	rec := newAntiTelRecorder(t, true)
	// Publish an unrelated context BEFORE the reconciliation runs. Ordinary
	// anti-entropy must record UNKNOWN, never claim this cached context.
	rec.SetAuthority("published-cluster", "published-epoch")
	e.SetTelemetry(rec)

	e.syncPeer(context.Background(), target)

	events := antiTelEvents(t, rec)
	if len(events) == 0 {
		t.Fatal("expected anti-entropy events, got none")
	}
	for i, ev := range events {
		if ev.ClusterID != "" || ev.EpochID != "" {
			t.Errorf("anti-entropy event %d (%v) authority = (%q, %q), want UNKNOWN — ordinary anti-entropy must "+
				"never claim a specific operation epoch from unrelated cached recorder metadata",
				i, ev.Outcome, ev.ClusterID, ev.EpochID)
		}
	}
}
