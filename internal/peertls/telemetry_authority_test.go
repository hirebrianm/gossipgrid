package peertls

import (
	"context"
	"errors"
	"testing"
	"time"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/telemetry"
)

// Lifecycle-enabled telemetry authority regressions (Milestone 6B Stage 2,
// section 5). These tests drive the REAL lifecycle-aware peer telemetry
// handler (newLifecycleTelemetryHandler: mTLS + epoch-envelope headers) and
// the REAL client-side outbound transport (epoch-context capture +
// validateDiagnosticEnvelope) over real mTLS handshakes:
//
//   - valid telemetry: a lifecycle-enforcing client whose authorized context
//     matches the peer's accepted epoch reads the page; events recorded
//     under the established authority context round-trip with their
//     record-time cluster/epoch stamping;
//   - authority mismatch: a client authorized under a DIFFERENT epoch has
//     its request rejected by the envelope validation (PeerAckError) — a
//     wrong-epoch observation is never accepted;
//   - unavailable authority: a client that cannot establish its current
//     epoch (no fresh, matching authorization) is blocked LOCALLY before
//     transmission (PeerBlockedError) — no request is sent and no response
//     is trusted;
//   - diagnostic accessibility preserved: a lifecycle-disabled (legacy)
//     client can still read the telemetry page — the diagnostic endpoint
//     keeps the existing status semantics (the envelope never gates the
//     read; it validates the observation).

// startLifecycleTelemetryPeer builds a real lifecycle-enabled PeerServer
// (epoch-envelope telemetry handler) with an installed recorder, serving
// over real mTLS. The controller is fully authorized and deterministic
// (READY state, matching durable binding, accepted finalized metadata,
// binding cache primed): inbound replication is admission-authorized under
// that epoch context, and the response envelope carries Lifecycle-Active
// plus the accepted cluster/epoch. The controller is NOT started — the
// metadata poller is effectively disabled (one-hour interval), so the
// authorized state cannot drift during the test.
func startLifecycleTelemetryPeer(t *testing.T, ca *testCA, podID string, meta lifecycle.ClusterMetadata, rec *telemetry.Recorder) (addr string, stop func()) {
	t.Helper()
	certFile, keyFile, trustFile := testCredentials(t, ca, podID)
	mgr := newTestManager(t, certFile, keyFile, trustFile, podID, 100*time.Millisecond)
	st := newMessageTestStore(t)
	if _, err := st.Bind(context.Background(), meta.ClusterID, meta.EpochID, 1, lifecycle.ProvenanceGenesis); err != nil {
		t.Fatalf("binding test store: %v", err)
	}
	machine := lifecycle.NewMachine(nil)
	machine.ForceTransitionForTest(lifecycle.DISCOVERING, "test")
	if err := machine.TransitionForTest(lifecycle.READY, "test"); err != nil {
		t.Fatalf("transition to READY: %v", err)
	}
	ctrl := lifecycle.NewController(lifecycle.Config{
		MetadataPollInterval: time.Hour,
		NodeID:               podID,
		Enabled:              true,
	}, machine, lifecycle.NewFakeMetadataSource(meta, true), st, nil)
	ctrl.SetAcceptedMetadataForTest(meta)
	ctrl.SetBindingCacheForTest(&lifecycle.DatabaseBinding{
		ClusterID:  meta.ClusterID,
		EpochID:    meta.EpochID,
		Generation: 1,
		CreatedAt:  time.Now(),
	})
	peerSrv := NewPeerServerWithSyncAndLifecycle(mgr, ":0", podID, "v0.1.0-test", st, true, true, nil, ctrl, 0)
	if rec != nil {
		peerSrv.SetTelemetry(rec)
	}
	return startTestServer(t, mgr, peerSrv.Handler())
}

func TestTelemetryLifecycleEnabledAuthorityRegression(t *testing.T) {
	ca := newTestCA(t, "tel-auth-ca")
	meta := finalizedTestMeta()
	rec := newPeerTelRecorder(t)
	addr, stop := startLifecycleTelemetryPeer(t, ca, "gossipgrid-1", meta, rec)
	defer stop()
	expected := "gossipgrid-1." + testSuffix

	// Record one event UNDER the established authority context: the event
	// must carry the record-time cluster/epoch stamping on the wire.
	rec.SetAuthority(meta.ClusterID, meta.EpochID)
	rec.Record(telemetry.Event{
		Kind:      telemetry.KindMessageLocal,
		Outcome:   telemetry.OutcomeStored,
		MessageID: validID(),
	})

	t.Run("ValidEpochAccepted", func(t *testing.T) {
		node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
		defer stopNode()
		// The client is lifecycle-enforcing and authorized under the SAME
		// cluster/epoch the peer reports.
		node.client.SetEpochProvider(&testEpochProvider{
			ctx:         lifecycle.RequestContext{ClusterID: meta.ClusterID, EpochID: meta.EpochID},
			enforcement: true,
		})
		page, err := node.client.GetTelemetry(context.Background(), addr, expected, 50, 0, "")
		if err != nil {
			t.Fatalf("GetTelemetry with a matching authorized context: %v", err)
		}
		if !page.Enabled {
			t.Error("expected the peer's telemetry to be enabled")
		}
		// The record-time authority stamping round-trips: the event keeps
		// the authority in effect when it was recorded (never relabeled
		// by the read-time envelope).
		var stamped bool
		for _, ev := range page.Events {
			if ev.ClusterID != meta.ClusterID || ev.EpochID != meta.EpochID {
				t.Errorf("served event authority = (%q, %q), want the record-time (%q, %q)",
					ev.ClusterID, ev.EpochID, meta.ClusterID, meta.EpochID)
			}
			stamped = true
		}
		if !stamped {
			t.Error("expected the recorded event to be served")
		}
	})

	t.Run("EpochMismatchRejected", func(t *testing.T) {
		node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
		defer stopNode()
		// The client is lifecycle-enforcing but authorized under a
		// DIFFERENT epoch than the peer's accepted epoch. The response
		// envelope must be rejected: a wrong-epoch observation is never
		// accepted as telemetry.
		node.client.SetEpochProvider(&testEpochProvider{
			ctx:         lifecycle.RequestContext{ClusterID: meta.ClusterID, EpochID: "0190e8a3-1c2d-7000-9000-999999999999"},
			enforcement: true,
		})
		_, err := node.client.GetTelemetry(context.Background(), addr, expected, 50, 0, "")
		if err == nil {
			t.Fatal("expected the wrong-epoch telemetry response to be rejected")
		}
		var ackErr *PeerAckError
		if !errors.As(err, &ackErr) {
			t.Fatalf("error = %T (%v), want *PeerAckError", err, err)
		}
	})

	t.Run("UnavailableAuthorityBlockedLocally", func(t *testing.T) {
		node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
		defer stopNode()
		// The client cannot establish its current authorized epoch (no
		// fresh, matching authorization). The request must be blocked
		// LOCALLY before transmission — never sent, never trusted.
		node.client.SetEpochProvider(&testEpochProvider{
			err:         errors.New("authoritative metadata not fresh"),
			enforcement: true,
		})
		_, err := node.client.GetTelemetry(context.Background(), addr, expected, 50, 0, "")
		if err == nil {
			t.Fatal("expected the request to be blocked when the local authority is unavailable")
		}
		var blocked *PeerBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("error = %T (%v), want *PeerBlockedError (a local block, not a remote condition)", err, err)
		}
	})

	t.Run("DiagnosticAccessibilityPreservedForLegacyClient", func(t *testing.T) {
		node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
		defer stopNode()
		// A lifecycle-disabled (legacy) client keeps the existing
		// diagnostic accessibility: the telemetry read is not gated by
		// the lifecycle envelope (consistent with /internal/status
		// diagnostic semantics).
		node.client.SetEpochProvider(&testEpochProvider{enforcement: false})
		page, err := node.client.GetTelemetry(context.Background(), addr, expected, 50, 0, "")
		if err != nil {
			t.Fatalf("GetTelemetry from a legacy client: %v", err)
		}
		if !page.Enabled {
			t.Error("expected the peer's telemetry to be enabled")
		}
	})
}

// TestTelemetryInboundOutcomeCarriesOperationAuthority: an inbound gossip
// outcome is attributed to the authority context under which the operation
// was ADMITTED — the caller's validated epoch context (request context)
// captured at the request's admission boundary — not to any context
// published afterwards (Milestone 6B Stage 2, section 3). The lifecycle
// handler passes the request context into the insert boundary; the served
// page carries it on the inbound event.
func TestTelemetryInboundOutcomeCarriesOperationAuthority(t *testing.T) {
	ca := newTestCA(t, "tel-inbound-auth-ca")
	meta := finalizedTestMeta()
	rec := newPeerTelRecorder(t)
	addr, stop := startLifecycleTelemetryPeer(t, ca, "gossipgrid-1", meta, rec)
	defer stop()
	expected := "gossipgrid-1." + testSuffix

	node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	// The sending client is lifecycle-enforcing and authorized under the
	// peer's accepted epoch: its request carries exactly this context.
	node.client.SetEpochProvider(&testEpochProvider{
		ctx:         lifecycle.RequestContext{ClusterID: meta.ClusterID, EpochID: meta.EpochID},
		enforcement: true,
	})
	msg := makeValidMessage(t, "inbound authority probe")
	if _, err := node.client.SendMessage(context.Background(), addr, expected, msg); err != nil {
		stopNode()
		t.Fatalf("SendMessage to a lifecycle peer: %v", err)
	}
	// The sender is done; release its identity before the reader reuses it
	// (the test CA admits only ordinals 0-1).
	stopNode()

	// Read the page back (a legacy client keeps diagnostic accessibility).
	node2, stopNode2 := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopNode2()
	node2.client.SetEpochProvider(&testEpochProvider{enforcement: false})
	page, err := node2.client.GetTelemetry(context.Background(), addr, expected, 50, 0, "")
	if err != nil {
		t.Fatalf("GetTelemetry: %v", err)
	}
	var found bool
	for _, ev := range page.Events {
		if ev.Kind != telemetry.KindGossipInbound || ev.MessageID != msg.ID {
			continue
		}
		found = true
		if ev.ClusterID != meta.ClusterID || ev.EpochID != meta.EpochID {
			t.Errorf("inbound event authority = (%q, %q), want the admitted operation context (%q, %q)",
				ev.ClusterID, ev.EpochID, meta.ClusterID, meta.EpochID)
		}
	}
	if !found {
		t.Error("expected the inbound inserted event to be served")
	}
}

// TestTelemetryLifecycleEnabledUnknownAuthorityStaysUnknown: a peer that
// has NO accepted metadata (its controller never established authority)
// serves the page without epoch envelope values — unknown authority stays
// unknown on the wire; a lifecycle-enforcing client still cannot accept a
// response it cannot validate against its own authorized context.
func TestTelemetryLifecycleEnabledUnknownAuthorityStaysUnknown(t *testing.T) {
	ca := newTestCA(t, "tel-auth-unknown-ca")
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgr := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	// The controller's metadata source is UNAVAILABLE: no authority is
	// ever established.
	src := lifecycle.NewFakeMetadataSourceUnavailable()
	st := newMessageTestStore(t)
	ctrl := lifecycle.NewController(lifecycle.Config{
		MetadataPollInterval: 100 * time.Millisecond,
		NodeID:               "gossipgrid-1",
		Enabled:              true,
	}, lifecycle.NewMachine(nil), src, newRealBindingStore(t), nil)
	if err := ctrl.Start(context.Background()); err != nil {
		t.Fatalf("controller Start: %v", err)
	}
	t.Cleanup(func() { ctrl.Stop(context.Background()) })

	rec := newPeerTelRecorder(t)
	peerSrv := NewPeerServerWithSyncAndLifecycle(mgr, ":0", "gossipgrid-1", "v0.1.0-test", st, true, true, nil, ctrl, 0)
	peerSrv.SetTelemetry(rec)
	addr, stop := startTestServer(t, mgr, peerSrv.Handler())
	defer stop()

	// A legacy client reads the page: it is served (diagnostic
	// accessibility), and the events it carries have NO authority
	// stamping (unknown authority remains unknown — it is never
	// fabricated from the read-time envelope).
	node, stopNode := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopNode()
	node.client.SetEpochProvider(&testEpochProvider{enforcement: false})
	page, err := node.client.GetTelemetry(context.Background(), addr, "gossipgrid-1."+testSuffix, 50, 0, "")
	if err != nil {
		t.Fatalf("GetTelemetry from a legacy client: %v", err)
	}
	for _, ev := range page.Events {
		if ev.ClusterID != "" || ev.EpochID != "" {
			t.Errorf("event authority = (%q, %q), want empty (unknown authority stays unknown)", ev.ClusterID, ev.EpochID)
		}
	}
}
