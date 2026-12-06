// Tests for the actual production peertls.Client transport boundary
// (Milestone 5B, Stage 3C.2, Section 4). These tests use real network I/O
// (real mTLS handshake, real HTTP server, real connection refusal) to
// verify that the production client produces the correct typed error for
// each transport condition:
//
//   - A real connection refusal (closed loopback listener) produces a
//     PeerTransportError.
//   - A real request-local timeout (parent context still live) produces a
//     PeerTransportError.
//   - An authenticated HTTP 503 response produces a PeerHTTPStatusError.
//   - An invalid response epoch produces a PeerAckError (protocol integrity).
//   - A malformed response (invalid JSON) is NOT a transport error.
//   - A real certificate verification failure produces a non-transport error
//     (the x509 error is preserved; it is NOT a PeerTransportError).
package peertls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"

	"gossipgrid/internal/lifecycle"
)

// TestTransportBoundary_ConnectionRefusal verifies that a real connection
// refusal (dialing a closed loopback listener) produces a PeerTransportError
// from the production client. The listener is opened, its address captured,
// then closed immediately so the dial receives ECONNREFUSED.
func TestTransportBoundary_ConnectionRefusal(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	// Open a listener, capture the address, then close it.
	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()

	client := NewClient(mgr)
	_, err = client.FetchBootstrapInventoryPage(
		context.Background(), addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected error on connection refusal, got nil")
	}
	// The production client must wrap the connection refusal in a
	// PeerTransportError (typed remote-transport origin evidence).
	var transportErr *PeerTransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *PeerTransportError for connection refusal; got %T: %v", err, err)
	}
	// The underlying error chain must contain the TYPED connection-refusal
	// sentinel (syscall.ECONNREFUSED), not merely text resembling it. This
	// is the typed evidence that the dial failed at the remote endpoint
	// (the listener is closed) rather than for another reason.
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("expected errors.Is(err, syscall.ECONNREFUSED) in the chain (the actual connection-refusal sentinel); got: %v", err)
	}
}

// TestTransportBoundary_RequestTimeout verifies that a real request-local
// timeout (the client's per-request deadline expires while the server is
// not responding) produces a PeerTransportError, while the parent context
// is still live (the caller's deadline has not expired).
func TestTransportBoundary_RequestTimeout(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	// Start a server that accepts connections but never responds (blocks).
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	addr, stop := startTestServer(t, mgr, handler)
	defer stop()

	client := NewClient(mgr)
	// Set a very short per-request timeout (50ms) so the request-local
	// deadline expires well before the parent context (5s).
	client.SetRequestTimeout(50 * time.Millisecond)

	parentCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.FetchBootstrapInventoryPage(
		parentCtx, addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	// The production client must wrap the request-local timeout in a
	// PeerTransportError.
	var transportErr *PeerTransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *PeerTransportError for request-local timeout; got %T: %v", err, err)
	}
	// The parent context must still be live (the caller did not cancel).
	if err := parentCtx.Err(); err != nil {
		t.Fatalf("parent context should still be live; got %v", err)
	}
	// The underlying error must contain the deadline-exceeded evidence.
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded in error chain; got: %v", err)
	}
}

// TestTransportBoundary_HTTP503 verifies that an authenticated HTTP 503
// response from a real mTLS peer produces a PeerHTTPStatusError (NOT a
// PeerTransportError). The 503 is a retryable remote condition (the peer
// responded but is temporarily unavailable).
func TestTransportBoundary_HTTP503(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"temporarily unavailable"}`))
	})
	addr, stop := startTestServer(t, mgr, handler)
	defer stop()

	client := NewClient(mgr)
	_, err := client.FetchBootstrapInventoryPage(
		context.Background(), addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected error on HTTP 503, got nil")
	}
	// The production client must return a PeerHTTPStatusError for 503.
	var httpErr *PeerHTTPStatusError
	if !errors.As(err, &httpErr) {
		t.Fatalf("expected *PeerHTTPStatusError for HTTP 503; got %T: %v", err, err)
	}
	if httpErr.StatusCode() != http.StatusServiceUnavailable {
		t.Errorf("expected status 503; got %d", httpErr.StatusCode())
	}
	// It must NOT be a PeerTransportError.
	var transportErr *PeerTransportError
	if errors.As(err, &transportErr) {
		t.Error("HTTP 503 must not be classified as a transport error")
	}
}

// TestTransportBoundary_InvalidResponseEpoch verifies that a response with
// a mismatched epoch envelope (the peer reports a different epoch than the
// pinned request context) produces a PeerAckError (protocol integrity
// failure), NOT a transport error.
func TestTransportBoundary_InvalidResponseEpoch(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(lifecycle.HeaderLifecycleActive, "true")
		// Report a DIFFERENT epoch than the pinned context.
		w.Header().Set(lifecycle.HeaderRespClusterID, "c1")
		w.Header().Set(lifecycle.HeaderRespEpochID, "e999")
		_ = json.NewEncoder(w).Encode(InventoryPageResponse{IDs: nil, HasMore: false})
	})
	addr, stop := startTestServer(t, mgr, handler)
	defer stop()

	client := NewClient(mgr)
	client.SetEpochProvider(&testEpochProvider{
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		enforcement: true,
	})
	client.SetBootstrapEpochProvider(&testBootstrapEpochProvider{
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		authorized:  true,
		enforcement: true,
	})

	_, err := client.FetchBootstrapInventoryPage(
		context.Background(), addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected error on invalid response epoch, got nil")
	}
	// The production client must return a PeerAckError for a wrong-epoch
	// envelope (protocol integrity failure).
	var ackErr *PeerAckError
	if !errors.As(err, &ackErr) {
		t.Fatalf("expected *PeerAckError for wrong-epoch envelope; got %T: %v", err, err)
	}
	// It must NOT be a PeerTransportError.
	var transportErr *PeerTransportError
	if errors.As(err, &transportErr) {
		t.Error("wrong-epoch envelope must not be classified as a transport error")
	}
}

// TestTransportBoundary_MalformedResponse verifies that a malformed response
// (invalid JSON body) is NOT classified as a transport error. The peer
// responded successfully (200) but the body is not valid JSON. This is a
// protocol/integrity failure, not a transient network failure.
func TestTransportBoundary_MalformedResponse(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(lifecycle.HeaderLifecycleActive, "true")
		w.Header().Set(lifecycle.HeaderRespClusterID, "c1")
		w.Header().Set(lifecycle.HeaderRespEpochID, "e1")
		// Return invalid JSON (not a valid InventoryPageResponse).
		_, _ = w.Write([]byte(`{invalid json`))
	})
	addr, stop := startTestServer(t, mgr, handler)
	defer stop()

	client := NewClient(mgr)
	client.SetEpochProvider(&testEpochProvider{
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		enforcement: true,
	})
	client.SetBootstrapEpochProvider(&testBootstrapEpochProvider{
		ctx:         lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
		authorized:  true,
		enforcement: true,
	})

	_, err := client.FetchBootstrapInventoryPage(
		context.Background(), addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected error on malformed response, got nil")
	}
	// A malformed JSON response must produce the expected PeerAckError (a
	// successful response with an invalid acknowledgment / invalid JSON is
	// a protocol defect, not a transport error).
	var ackErr *PeerAckError
	if !errors.As(err, &ackErr) {
		t.Fatalf("expected *PeerAckError for malformed response; got %T: %v", err, err)
	}
	// It must NOT be a PeerTransportError.
	var transportErr *PeerTransportError
	if errors.As(err, &transportErr) {
		t.Fatalf("malformed JSON response must not be classified as a transport error; got: %v", err)
	}
}

// TestTransportBoundary_CertVerificationFailure verifies that a real TLS
// certificate verification failure (the server presents a certificate not
// signed by the trusted CA) produces a non-transport error that preserves
// the underlying x509 error. The error must NOT be a PeerTransportError
// (cert verification failures are nonretryable integrity/protocol failures,
// not transient network failures).
func TestTransportBoundary_CertVerificationFailure(t *testing.T) {
	// Client trusts CA-A.
	caA := newTestCA(t, "client-ca")
	certA, keyA, trustA := testCredentials(t, caA, "gossipgrid-0")
	clientMgr := newTestManager(t, certA, keyA, trustA, "gossipgrid-0", 50*time.Millisecond)

	// Server presents a certificate signed by CA-B (NOT trusted by the client).
	caB := newTestCA(t, "server-ca")
	serverCert, serverKey := issueLeaf(t, caB, leafCertSpec{
		dnsNames: []string{"gossipgrid-0." + testSuffix},
		eku:      []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	})

	// Start a TLS server with the CA-B-signed certificate.
	serverCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{serverCert.Raw},
			PrivateKey:  serverKey,
		}},
	}
	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tlsListener := tls.NewListener(listener, serverCfg)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(InventoryPageResponse{IDs: nil, HasMore: false})
		}),
	}
	go func() { _ = srv.Serve(tlsListener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	client := NewClient(clientMgr)
	_, err = client.FetchBootstrapInventoryPage(
		context.Background(), tlsListener.Addr().String(), "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected TLS cert verification error, got nil")
	}
	// The error must NOT be a PeerTransportError (cert verification failures
	// are nonretryable integrity/protocol failures, not transient network
	// failures).
	var transportErr *PeerTransportError
	if errors.As(err, &transportErr) {
		t.Fatalf("TLS cert verification failure must NOT be a PeerTransportError; got: %v", err)
	}
	// The ACTUAL expected certificate verification error must be present in
	// the chain (the standard library's typed x509 errors are returned as
	// values, so the detection uses value-form errors.As targets). A server
	// certificate signed by a CA the client does not trust yields a
	// x509.UnknownAuthorityError. Merely logging an unexpected error is not
	// sufficient: the typed verification error is required.
	var unknownAuth x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuth) {
		t.Fatalf("expected x509.UnknownAuthorityError in the error chain (the actual cert verification error); got: %v", err)
	}
}

// TestTransportBoundary_WrongCertificateIdentity verifies the real
// wrong-certificate-identity regression: the server presents a certificate
// that IS signed by the trusted CA (so the chain verifies) but whose DNS SAN
// does not match the expected peer identity. The standard library's hostname
// verification (which runs before the GossipGrid custom VerifyPeerCertificate
// and verifies against the URL's hostname) rejects the certificate with an
// x509 hostname verification error. The error must NOT be a PeerTransportError
// (a certificate verification failure is a nonretryable integrity/protocol
// failure, not a transient network failure) and must NOT be an
// x509.UnknownAuthorityError (the chain verified; only the identity/hostname
// check failed).
func TestTransportBoundary_WrongCertificateIdentity(t *testing.T) {
	ca := newTestCA(t, "w")
	// The client trusts this CA and presents its own (valid) client
	// certificate; the server's chain verifies, so only the identity
	// authorization check fails.
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	// The server presents a certificate signed by the SAME trusted CA but
	// with a DNS SAN for a DIFFERENT pod identity (gossipgrid-1, not
	// gossipgrid-0). The chain verifies; the hostname/identity check fails.
	serverCert, serverKey := issueLeaf(t, ca, leafCertSpec{
		dnsNames: []string{"gossipgrid-1." + testSuffix},
		eku:      []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	})

	serverCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{serverCert.Raw},
			PrivateKey:  serverKey,
		}},
	}
	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tlsListener := tls.NewListener(listener, serverCfg)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(InventoryPageResponse{IDs: nil, HasMore: false})
		}),
	}
	go func() { _ = srv.Serve(tlsListener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	client := NewClient(mgr)
	// The client expects the server to present gossipgrid-0's identity, but
	// the server presents gossipgrid-1's. The hostname/identity check fails.
	_, err = client.FetchBootstrapInventoryPage(
		context.Background(), tlsListener.Addr().String(), "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected wrong-certificate-identity error, got nil")
	}
	// The error must NOT be a PeerTransportError (a certificate verification
	// failure is a nonretryable integrity/protocol failure, not a transient
	// network failure).
	var transportErr *PeerTransportError
	if errors.As(err, &transportErr) {
		t.Fatalf("wrong-certificate-identity failure must NOT be a PeerTransportError; got: %v", err)
	}
	// It must NOT be an x509 chain-verification failure (the chain verified;
	// only the identity/hostname check failed). This distinguishes the
	// wrong-identity case (the CA is trusted) from a genuine unknown-CA
	// failure.
	var unknownAuth x509.UnknownAuthorityError
	if errors.As(err, &unknownAuth) {
		t.Fatalf("wrong-certificate-identity must not be an x509.UnknownAuthorityError (the chain verified); got: %v", err)
	}
	// The error must be the ACTUAL typed x509.HostnameError (the standard
	// library's hostname verification, which runs before the GossipGrid
	// custom VerifyPeerCertificate and verifies against the requested
	// identity). errors.As with the value-form target is the typed evidence
	// (not error-message text). The certificate is valid for a different
	// name than the one the client asked for.
	var hostnameErr x509.HostnameError
	if !errors.As(err, &hostnameErr) {
		t.Fatalf("expected the typed x509.HostnameError in the error chain (the actual hostname verification failure); got: %v", err)
	}
	// The typed hostname error must carry the actual requested identity:
	// the client asked for gossipgrid-0.<suffix>, but the certificate is
	// valid for a different name (gossipgrid-1.<suffix>).
	if hostnameErr.Host != "gossipgrid-0."+testSuffix {
		t.Errorf("expected the typed hostname error to carry the requested host %q; got %q", "gossipgrid-0."+testSuffix, hostnameErr.Host)
	}
	// The HostnameError must NOT be empty (a non-typed or empty error would
	// indicate the hostname check did not actually fail on the identity).
	if hostnameErr.Error() == "" {
		t.Error("expected a non-empty typed hostname error message")
	}
}

// TestTransportBoundary_ResponseBodyStall verifies the response-body read
// path: when the server flushes the response headers and then stalls the
// response body (sends no body bytes), the request-local per-request timeout
// expires while the parent operation context remains live. The read error is
// a request-local context.DeadlineExceeded that is NOT wrapped in a
// *url.Error or *net.OpError, so it must still be classified as a
// PeerTransportError (a request-local read timeout at the remote I/O
// boundary), and the parent context must remain live (caller and sweep
// context precedence preserved).
func TestTransportBoundary_ResponseBodyStall(t *testing.T) {
	ca := newTestCA(t, "w")
	cert, key, trust := testCredentials(t, ca, "gossipgrid-0")
	mgr := newTestManager(t, cert, key, trust, "gossipgrid-0", 50*time.Millisecond)

	// Flush a real successful response, but keep its body open until the
	// client returns. Waiting on r.Context().Done() would let the handler
	// return a clean, empty body as soon as cancellation reached the server,
	// racing the client's timeout and producing an invalid-JSON error.
	headersFlushed := make(chan error, 1)
	releaseBody := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		headersFlushed <- http.NewResponseController(w).Flush()
		<-releaseBody
	})
	addr, stop := startTestServer(t, mgr, handler)
	defer func() {
		// Release even on a failed assertion, before shutting down the server.
		close(releaseBody)
		stop()
	}()

	client := NewClient(mgr)
	// Allow time for the real TLS handshake and header flush on loaded CI
	// runners. Only this fixture's request budget changes; the production
	// timeout is unchanged, and the parent context still has a larger budget.
	client.SetRequestTimeout(time.Second)

	parentCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.FetchBootstrapInventoryPage(
		parentCtx, addr, "gossipgrid-0."+testSuffix, "", 8,
		&lifecycle.RequestContext{ClusterID: "c1", EpochID: "e1"},
	)
	if err == nil {
		t.Fatal("expected error on stalled response body, got nil")
	}
	// The production client must wrap the request-local read timeout in a
	// PeerTransportError even though the read error is a bare
	// context.DeadlineExceeded (no *url.Error or *net.OpError wrapper).
	var transportErr *PeerTransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *PeerTransportError for request-local read timeout (stalled body); got %T: %v", err, err)
	}
	// A timeout during Client.Do (dial, handshake, or headers) would also
	// be a transport error, but would not exercise the response-body path.
	var requestErr *url.Error
	if errors.As(err, &requestErr) {
		t.Fatalf("expected a body-read error, not a request setup/header error: %v", err)
	}
	select {
	case flushErr := <-headersFlushed:
		if flushErr != nil {
			t.Fatalf("response header flush failed: %v", flushErr)
		}
	case <-parentCtx.Done():
		t.Fatal("server did not confirm response header flush before parent deadline")
	}

	// The request-local deadline (not the parent) must be the cause.
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded in the error chain; got: %v", err)
	}
	// The parent context must remain live (the caller did not cancel).
	if perr := parentCtx.Err(); perr != nil {
		t.Fatalf("parent context should still be live (request-local timeout, not caller cancellation); got %v", perr)
	}
}
