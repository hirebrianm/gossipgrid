package peertls

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"gossipgrid/internal/store"
	"gossipgrid/internal/telemetry"
)

// Telemetry instrumentation and endpoint security tests (Milestone 6B
// Stage 2). They cover the inbound gossip outcomes at the message-exchange
// boundary (inserted, duplicate, conflict, expired — each recorded exactly
// where the established outcome is known, never mid-operation or on
// requests rejected before the boundary) and the peer read endpoint's
// mTLS-only security properties (no anonymous read, no untrusted CA, no
// unauthorized identity, no credential material in the response).

// startTelemetryTestServer serves a PeerServer handler with an optional
// recorder installed and an optional retention TTL (mirrors
// startMessageServer but exposes the PeerServer for SetTelemetry — the
// incremental-collection tests swap the recorder to exercise a real
// stream restart).
func startTelemetryTestServer(t *testing.T, mgr *Manager, s *store.Store, rec *telemetry.Recorder, retentionTTL time.Duration) (addr string, peerSrv *PeerServer, stop func()) {
	t.Helper()
	peerSrv = NewPeerServerWithStoreAndCallback(mgr, ":0", "gossipgrid-1", "v0.1.0-test", s, true, nil, retentionTTL)
	if rec != nil {
		peerSrv.SetTelemetry(rec)
	}
	cfg := mgr.TLSConfigForServer()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	srv := &http.Server{Handler: peerSrv.Handler()}
	go func() {
		_ = srv.Serve(listener)
	}()
	return listener.Addr().String(), peerSrv, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
}

func newPeerTelRecorder(t *testing.T) *telemetry.Recorder {
	t.Helper()
	rec, err := telemetry.NewRecorder("gossipgrid-1", telemetry.Config{Enabled: true})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return rec
}

// inboundEventFor returns the first recorded event with the given outcome.
func inboundEventFor(t *testing.T, rec *telemetry.Recorder, outcome telemetry.Outcome) *telemetry.Event {
	t.Helper()
	page := rec.Snapshot(100)
	for i := range page.Events {
		if page.Events[i].Kind == telemetry.KindGossipInbound && page.Events[i].Outcome == outcome {
			return &page.Events[i]
		}
	}
	t.Fatalf("no gossip_inbound/%v event recorded (page has %d events)", outcome, page.Count)
	return nil
}

// --- Inbound outcome boundaries ---

func TestInboundInsertedDuplicateConflictTelemetry(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	storeB := newMessageTestStore(t)
	rec := newPeerTelRecorder(t)
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, 0)
	defer stopB()

	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	// (1) New message: exactly one inserted event at the storage boundary.
	msg := makeValidMessage(t, "hello from gossipgrid-0")
	if _, err := nodeA.client.SendMessage(ctx, addrB, expected, msg); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if page := rec.Snapshot(10); page.Count != 1 {
		t.Fatalf("expected exactly 1 event after the first send, got %d", page.Count)
	}
	ev := inboundEventFor(t, rec, telemetry.OutcomeInserted)
	if ev.MessageID != msg.ID {
		t.Errorf("event message ID = %q, want %q", ev.MessageID, msg.ID)
	}
	// The sender identity is the AUTHENTICATED IMMEDIATE SENDER from the
	// mTLS client certificate — never a message-body field.
	if ev.Peer != "gossipgrid-0" {
		t.Errorf("event peer = %q, want the authenticated sender gossipgrid-0", ev.Peer)
	}

	// (2) Identical resend: an acknowledged duplicate is NOT a new
	// insertion — exactly one duplicate event is added.
	if _, err := nodeA.client.SendMessage(ctx, addrB, expected, msg); err != nil {
		t.Fatalf("SendMessage (duplicate): %v", err)
	}
	if page := rec.Snapshot(10); page.Count != 2 {
		t.Fatalf("expected 2 events after the duplicate send, got %d", page.Count)
	}
	dup := inboundEventFor(t, rec, telemetry.OutcomeDuplicate)
	if dup.MessageID != msg.ID {
		t.Errorf("duplicate event message ID = %q, want %q", dup.MessageID, msg.ID)
	}

	// (3) Same ID with conflicting content: a safely identifiable
	// rejection — exactly one conflict event is added; the original row is
	// preserved.
	conflicting := msg
	conflicting.Body = "conflicting content"
	if _, err := nodeA.client.SendMessage(ctx, addrB, expected, conflicting); err == nil {
		t.Fatal("expected the conflicting message to be rejected")
	}
	if page := rec.Snapshot(10); page.Count != 3 {
		t.Fatalf("expected 3 events after the conflict, got %d", page.Count)
	}
	conf := inboundEventFor(t, rec, telemetry.OutcomeConflict)
	if conf.MessageID != msg.ID {
		t.Errorf("conflict event message ID = %q, want %q", conf.MessageID, msg.ID)
	}
	stored, err := storeB.GetByID(msg.ID)
	if err != nil || stored.Body != msg.Body {
		t.Errorf("conflicting send modified the stored row: %+v (%v)", stored, err)
	}
}

func TestInboundExpiredMessageTelemetry(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	storeB := newMessageTestStore(t)
	rec := newPeerTelRecorder(t)
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	// A 1-hour retention cutoff: a 2-hour-old inbound message is expired.
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, time.Hour)
	defer stopB()

	stale := makeValidMessage(t, "stale message")
	stale.CreatedAt = time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339Nano)
	if _, err := nodeA.client.SendMessage(context.Background(), addrB, "gossipgrid-1."+testSuffix, stale); err == nil {
		t.Fatal("expected the expired message to be rejected")
	}
	if page := rec.Snapshot(10); page.Count != 1 {
		t.Fatalf("expected exactly 1 expired event, got %d", page.Count)
	}
	ev := inboundEventFor(t, rec, telemetry.OutcomeExpired)
	if ev.MessageID != stale.ID {
		t.Errorf("event message ID = %q, want %q", ev.MessageID, stale.ID)
	}
	if ev.Reason == "" {
		t.Error("expired event must carry a bounded reason")
	}
}

func TestInboundInvalidRequestRecordsNoEvent(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	storeB := newMessageTestStore(t)
	rec := newPeerTelRecorder(t)
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, 0)
	defer stopB()

	// A request rejected BEFORE the storage boundary (invalid ID) must
	// never produce an inbound outcome event.
	bad := makeValidMessage(t, "x")
	bad.ID = "not-a-canonical-uuidv7"
	if _, err := nodeA.client.SendMessage(context.Background(), addrB, "gossipgrid-1."+testSuffix, bad); err == nil {
		t.Fatal("expected the invalid message to be rejected")
	}
	if page := rec.Snapshot(10); page.Count != 0 {
		t.Errorf("requests rejected before the boundary must record nothing, got %d events", page.Count)
	}
}

// --- Peer telemetry endpoint security ---

// rawMTLSGetTelemetry performs a raw mTLS GET against the peer telemetry
// endpoint with an optional client certificate. It also verifies the
// response never contains credential material.
func rawMTLSGetTelemetry(t *testing.T, addr, serverName string, clientCert *x509.Certificate, clientKey any, caPEM []byte) error {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("no valid CA in trust bundle")
	}
	tlsCfg := &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		ServerName: serverName,
	}
	if clientCert != nil {
		tlsCfg.Certificates = []tls.Certificate{{
			Certificate: [][]byte{clientCert.Raw},
			PrivateKey:  clientKey,
		}}
	}
	client := &http.Client{
		Transport: &http.Transport{TLSClientConfig: tlsCfg},
		Timeout:   3 * time.Second,
	}
	req, err := http.NewRequestWithContext(context.Background(), "GET",
		"https://"+addr+"/internal/telemetry?limit=50", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return err
	}
	if bytes.Contains(body, []byte("PRIVATE KEY")) || bytes.Contains(body, []byte("BEGIN CERTIFICATE")) {
		return fmt.Errorf("telemetry response exposed credential material")
	}
	return nil
}

func TestTelemetryEndpointRequiresPeerMTLS(t *testing.T) {
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	storeB := newMessageTestStore(t)
	rec := newPeerTelRecorder(t)
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, rec, 0)
	defer stopB()

	ctx := context.Background()
	expected := "gossipgrid-1." + testSuffix

	// Record one inbound event so the served page is non-trivial.
	msg := makeValidMessage(t, "telemetry probe")
	if _, err := nodeA.client.SendMessage(ctx, addrB, expected, msg); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	// (1) An authenticated peer client reads the bounded page over mTLS.
	page, err := nodeA.client.GetTelemetry(ctx, addrB, expected, 50, 0, "")
	if err != nil {
		t.Fatalf("GetTelemetry from an authenticated peer: %v", err)
	}
	if !page.Enabled {
		t.Error("served page must report enabled=true")
	}
	if page.NodeID != "gossipgrid-1" {
		t.Errorf("served page node ID = %q, want gossipgrid-1", page.NodeID)
	}
	if page.Count < 1 {
		t.Errorf("served page retains %d events, want >= 1", page.Count)
	}
	found := false
	for _, ev := range page.Events {
		if ev.Kind == telemetry.KindGossipInbound && ev.Outcome == telemetry.OutcomeInserted && ev.MessageID == msg.ID {
			found = true
		}
	}
	if !found {
		t.Error("served page does not carry the recorded inbound event")
	}

	// (2) No client certificate: the handshake must fail (mTLS-only).
	if err := rawMTLSGetTelemetry(t, addrB, expected, nil, nil, ca.pem); err == nil {
		t.Fatal("anonymous GET /internal/telemetry must not succeed")
	}

	// (3) Client signed by an unknown CA: rejected.
	caBad := newTestCA(t, "bad")
	badCert, badKey := issueLeaf(t, caBad, leafCertSpec{
		dnsNames: []string{"gossipgrid-0." + testSuffix},
	})
	if err := rawMTLSGetTelemetry(t, addrB, expected, badCert, badKey, caBad.pem); err == nil {
		t.Fatal("GET with an untrusted-CA certificate must not succeed")
	}

	// (4) Trusted CA but an out-of-range GossipGrid identity: rejected.
	rogueCert, rogueKey := issueLeaf(t, ca, leafCertSpec{
		dnsNames: []string{"gossipgrid-5." + testSuffix},
	})
	if err := rawMTLSGetTelemetry(t, addrB, expected, rogueCert, rogueKey, ca.pem); err == nil {
		t.Fatal("GET with an unauthorized peer identity must not succeed")
	}

	// (5) Client-side expected-identity mismatch: rejected.
	if _, err := nodeA.client.GetTelemetry(ctx, addrB, "gossipgrid-2."+testSuffix, 10, 0, ""); err == nil {
		t.Fatal("GetTelemetry against the wrong expected identity must fail")
	}
}

func TestTelemetryEndpointDisabledRecorderIsHonest(t *testing.T) {
	// A peer with collection disabled serves the honest disabled page —
	// never fabricated data.
	ca := newTestCA(t, "w")
	nodeA, stopA := newMessageTestNode(t, ca, "gossipgrid-0", nil, true, 100*time.Millisecond)
	defer stopA()

	storeB := newMessageTestStore(t)
	recDisabled, err := telemetry.NewRecorder("gossipgrid-1", telemetry.Config{Enabled: false})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	certFile, keyFile, trustFile := testCredentials(t, ca, "gossipgrid-1")
	mgrB := newTestManager(t, certFile, keyFile, trustFile, "gossipgrid-1", 100*time.Millisecond)
	addrB, _, stopB := startTelemetryTestServer(t, mgrB, storeB, recDisabled, 0)
	defer stopB()

	page, err := nodeA.client.GetTelemetry(context.Background(), addrB, "gossipgrid-1."+testSuffix, 20, 0, "")
	if err != nil {
		t.Fatalf("GetTelemetry: %v", err)
	}
	if page.Enabled {
		t.Error("a disabled peer must report enabled=false")
	}
	if page.Count != 0 || len(page.Events) != 0 {
		t.Errorf("disabled peer must serve an empty page, got count=%d events=%d", page.Count, len(page.Events))
	}
	// A constructed-but-disabled recorder still reports its honest stream
	// identity (32 hex characters), distinct from an unset reference.
	if len(page.StreamID) != 32 {
		t.Errorf("the disabled page must report an honest stream identity, got %q", page.StreamID)
	}
}
