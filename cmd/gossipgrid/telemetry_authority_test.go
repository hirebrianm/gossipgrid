package main

import (
	"path/filepath"
	"testing"
	"time"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/store"
)

// Telemetry authority-classification regressions (Milestone 6B Stage 2,
// section 3, corrected). The aggregator's authority source must classify
// current authority from the lifecycle controller's COHERENT authorization
// snapshot — metadata freshness and authority validity included — never
// from a stale cached published context. When current authority cannot be
// established, the identities are reported UNKNOWN; an incomplete identity
// (only one of cluster/epoch) can never be classified as current.

// authorizedTelSnapshot returns a snapshot that satisfies the full
// fail-closed authorization policy: a ready state, an initialized
// authoritative observation that is fresh and valid, and a matching durable
// binding with a recognized (genesis) provenance. No designated seed, so
// the genesis finalization invariant does not apply.
func authorizedTelSnapshot() lifecycle.AuthorizationSnapshot {
	return lifecycle.AuthorizationSnapshot{
		State:          lifecycle.READY,
		Metadata:       &lifecycle.ClusterMetadata{ClusterID: "c1", EpochID: "e1", Initialized: true},
		AuthorityState: "fresh",
		Binding:        &lifecycle.DatabaseBinding{ClusterID: "c1", EpochID: "e1", Provenance: lifecycle.ProvenanceGenesis},
	}
}

func TestCurrentTelemetryAuthoritySnapshotClassification(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(snap *lifecycle.AuthorizationSnapshot)
		wantClstr string
		wantEpoch string
	}{
		{
			name:      "authorized snapshot reports its established identities",
			wantClstr: "c1",
			wantEpoch: "e1",
		},
		{
			name:      "degraded (still a ready state) reports its identities",
			mutate:    func(snap *lifecycle.AuthorizationSnapshot) { snap.State = lifecycle.DEGRADED },
			wantClstr: "c1",
			wantEpoch: "e1",
		},
		{
			name:   "stale observation reports unknown even in a ready state",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.Stale = true },
		},
		{
			name:   "invalid authority state reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.AuthorityState = "invalid" },
		},
		{
			name:   "missing authority state reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.AuthorityState = "missing" },
		},
		{
			name:   "no accepted metadata reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.Metadata = nil },
		},
		{
			name:   "uninitialized metadata reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.Metadata.Initialized = false },
		},
		{
			name: "incomplete identity (empty epoch) is never classified current even when authorized",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) {
				// Both the metadata and the binding carry the empty epoch,
				// so the snapshot is otherwise fully authorized (identities
				// match); an incomplete identity must still be unknown.
				snap.Metadata.EpochID = ""
				snap.Binding.EpochID = ""
				if !snap.Authorized() {
					t.Fatal("test precondition: the incomplete-identity snapshot must still be authorized")
				}
			},
		},
		{
			name: "incomplete identity (empty cluster) is never classified current even when authorized",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) {
				snap.Metadata.ClusterID = ""
				snap.Binding.ClusterID = ""
				if !snap.Authorized() {
					t.Fatal("test precondition: the incomplete-identity snapshot must still be authorized")
				}
			},
		},
		{
			name:   "stopped controller reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.Stopped = true },
		},
		{
			name:   "non-ready state reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.State = lifecycle.SYNCING },
		},
		{
			name:   "absent binding reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) { snap.Binding = nil },
		},
		{
			name: "binding/epoch mismatch reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) {
				snap.Binding.EpochID = "a-different-epoch"
			},
		},
		{
			name: "unrecognized binding provenance reports unknown",
			mutate: func(snap *lifecycle.AuthorizationSnapshot) {
				snap.Binding.Provenance = lifecycle.ProvenanceLegacy
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snap := authorizedTelSnapshot()
			if tt.mutate != nil {
				tt.mutate(&snap)
			}
			gotCluster, gotEpoch := currentTelemetryAuthority(snap)
			if gotCluster != tt.wantClstr || gotEpoch != tt.wantEpoch {
				t.Errorf("currentTelemetryAuthority = (%q, %q), want (%q, %q)",
					gotCluster, gotEpoch, tt.wantClstr, tt.wantEpoch)
			}
		})
	}
}

func TestNewTelemetryAuthoritySource(t *testing.T) {
	// A nil controller (lifecycle protection absent) reports disabled with
	// unknown identities — never a fabricated context.
	nilSource := newTelemetryAuthoritySource(nil)
	if enabled, cluster, epoch := nilSource(); enabled || cluster != "" || epoch != "" {
		t.Errorf("nil-controller authority source = (%t, %q, %q), want (false, \"\", \"\")", enabled, cluster, epoch)
	}

	newTestStore := func(t *testing.T) *store.Store {
		t.Helper()
		st, err := store.New(filepath.Join(t.TempDir(), "gossipgrid.db"))
		if err != nil {
			t.Fatalf("store.New: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}

	// A lifecycle-disabled controller reports disabled with unknown
	// identities.
	disabled := lifecycle.NewController(
		lifecycle.Config{MetadataPollInterval: time.Hour, NodeID: "gossipgrid-0", Enabled: false},
		nil, lifecycle.NewFakeMetadataSourceUnavailable(), newTestStore(t), nil,
	)
	disabledSource := newTelemetryAuthoritySource(disabled)
	if enabled, cluster, epoch := disabledSource(); enabled || cluster != "" || epoch != "" {
		t.Errorf("disabled-controller authority source = (%t, %q, %q), want (false, \"\", \"\")", enabled, cluster, epoch)
	}

	// An enabled controller with no established authority (unstarted, no
	// accepted metadata) reports lifecycle ENABLED but identities UNKNOWN:
	// the recorder's published-context path is not consulted, so a stale
	// cached context can never be presented as current authority.
	enabledCtrl := lifecycle.NewController(
		lifecycle.Config{MetadataPollInterval: time.Hour, NodeID: "gossipgrid-0", Enabled: true},
		nil, lifecycle.NewFakeMetadataSourceUnavailable(), newTestStore(t), nil,
	)
	enabledSource := newTelemetryAuthoritySource(enabledCtrl)
	lifecycleEnabled, cluster, epoch := enabledSource()
	if !lifecycleEnabled || cluster != "" || epoch != "" {
		t.Errorf("unauthorized-controller authority source = (%t, %q, %q), want (true, \"\", \"\") — "+
			"lifecycle enabled but current authority cannot be established", lifecycleEnabled, cluster, epoch)
	}
}
