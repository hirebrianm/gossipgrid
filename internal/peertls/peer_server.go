// Package peertls: private peer HTTPS server.
//
// The PeerServer wraps an http.Server that listens on the configured peer
// address (default :8443) and serves a small set of private endpoints that
// require authenticated client certificates. For Milestone 3B it exposes only
// GET /internal/status. For Milestone 4A it also exposes
// POST /internal/messages when the authenticated peer message exchange is
// enabled (opt-in, requires peer mTLS).
//
// The server:
//   - uses the Manager's TLS configuration (TLS 1.3, mutual TLS, dedicated CA
//     trust, strict identity authorization);
//   - applies sensible read-header, read, write, and idle timeouts;
//   - does NOT expose /internal/status or /internal/messages on the public
//     HTTP router;
//   - supports graceful shutdown.
package peertls

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"gossipgrid/internal/lifecycle"
	"gossipgrid/internal/store"
	"gossipgrid/internal/telemetry"
)

// TelemetryRef is a shared, concurrency-safe reference to the optional
// bounded telemetry recorder (Milestone 6B Stage 2). It is created once at
// PeerServer construction, captured by the peer handlers, and installed
// afterwards via PeerServer.SetTelemetry. Both a nil *TelemetryRef and an
// unset reference are valid disabled states: recording is then a no-op and
// instrumentation sites need no enablement checks of their own.
type TelemetryRef struct {
	rec atomic.Pointer[telemetry.Recorder]
}

// Set installs the recorder (nil disables collection).
func (t *TelemetryRef) Set(r *telemetry.Recorder) {
	if t != nil {
		t.rec.Store(r)
	}
}

// Get returns the installed recorder (nil when collection is disabled).
func (t *TelemetryRef) Get() *telemetry.Recorder {
	if t == nil {
		return nil
	}
	return t.rec.Load()
}

// PeerStatus is the JSON response returned by the private peer server's
// /internal/status endpoint. It contains the authenticated server's node
// identity and application version, plus a safe certificate diagnostic.
//
// When lifecycle protection is enabled (Milestone 5A), it additionally
// reports:
//   - ClusterID: the local accepted cluster identity (empty when no
//     authoritative metadata is available);
//   - EpochID: the local accepted epoch identity (empty when no
//     authoritative metadata is available);
//   - Generation: the generation of the accepted metadata (0 when no
//     metadata);
//   - LifecycleState: the current lifecycle state (e.g. "READY",
//     "RECOVERY_REQUIRED");
//   - Readiness: whether the replica is in a ready state;
//   - BootstrapSourceEligible: whether the replica is eligible to supply an
//     authoritative bootstrap snapshot;
//   - DiagnosticReason: a stable, non-sensitive diagnostic explaining the
//     current state.
//
// The status endpoint must remain accessible to properly authenticated
// peers even when the local node is unready. This is essential for
// diagnosing initialization failures.
type PeerStatus struct {
	NodeID          string `json:"node_id"`
	Version         string `json:"version"`
	PodID           string `json:"pod_id,omitempty"`
	CertFingerprint string `json:"cert_fingerprint,omitempty"`

	// Lifecycle fields (Milestone 5A). These are present only when
	// lifecycle protection is enabled; they are empty/zero when disabled.
	ClusterID               string `json:"cluster_id,omitempty"`
	EpochID                 string `json:"epoch_id,omitempty"`
	Generation              int    `json:"generation,omitempty"`
	LifecycleState          string `json:"lifecycle_state,omitempty"`
	Readiness               bool   `json:"readiness,omitempty"`
	BootstrapSourceEligible bool   `json:"bootstrap_source_eligible,omitempty"`
	DiagnosticReason        string `json:"diagnostic_reason,omitempty"`

	// Genesis fields (Milestone 5B, Stage 1B). These are present only when
	// lifecycle protection is enabled; they are empty/zero when disabled.
	// They let an operator determine the current genesis authorization
	// status, the local binding state, whether the cluster is finalized, and
	// whether the data-loss protection is armed — the information needed to
	// drive the manual genesis runbook (grant → seed binding → verification →
	// finalization → READY).
	//
	//   - LocalBindingPresent: a durable local database binding exists
	//     (the local SQLite has a binding). Empty when lifecycle is disabled
	//     or the local database is unbound.
	//   - BindingMatchesMetadata: the local binding, if present, matches the
	//     authoritative metadata (ClusterID and EpochID). False when there is
	//     no binding or when the binding conflicts with the metadata.
	//   - GenesisAuthorizationOutstanding: the authoritative metadata reports
	//     an outstanding, unconsumed one-time authorization (Initialized=false
	//     AND GenesisAuthorized=true AND GenesisConsumer="").
	//   - Finalized: the authoritative metadata reports the cluster is
	//     finalized (Initialized=true AND GenesisAuthorized=false AND
	//     DataLossProtected=true AND GenesisConsumer is set).
	//   - DataLossProtected: the authoritative metadata's data-loss
	//     protection flag is armed (DataLossProtected=true).
	//   - GenesisConsumer: the identity that consumed the one-time
	//     authorization (empty until the authorization is consumed).
	LocalBindingPresent             bool   `json:"local_binding_present,omitempty"`
	BindingMatchesMetadata          bool   `json:"binding_matches_metadata,omitempty"`
	GenesisAuthorizationOutstanding bool   `json:"genesis_authorization_outstanding,omitempty"`
	Finalized                       bool   `json:"finalized,omitempty"`
	DataLossProtected               bool   `json:"data_loss_protected,omitempty"`
	GenesisConsumer                 string `json:"genesis_consumer,omitempty"`
}

// PeerServer is a private HTTPS server for the peer listener. It is a thin
// wrapper around http.Server with the mTLS configuration from the Manager.
type PeerServer struct {
	mgr *Manager

	HTTPServer *http.Server

	// onNewMessage is an optional callback invoked after a successfully
	// inserted (new row) replicated message. It is NOT called for duplicate
	// no-ops or conflicts. Used by the gossip engine (Milestone 4B) to
	// forward newly received messages to other peers.
	onNewMessage func(msg *store.Message, senderPodID string)

	// retentionTTL: when non-zero, the private sync endpoints
	// (GET /internal/sync/ids and POST /internal/sync/messages) exclude expired
	// messages, preventing anti-entropy from resurrecting them. A zero TTL
	// (the default) disables retention and the sync endpoints behave exactly
	// as before. now is the clock used to compute the expiration threshold.
	retentionTTL time.Duration
	now          func() time.Time

	// tel is the shared reference to the optional bounded telemetry recorder
	// (Milestone 6B Stage 2). It is created at construction, captured by the
	// peer handlers, and installed via SetTelemetry. Telemetry is strictly
	// observational: it never changes admission, validation, insertion, or
	// response behavior.
	tel *TelemetryRef
}

// SetTelemetry installs the bounded native event recorder for inbound
// gossip observation (Milestone 6B Stage 2). The recorder may be nil
// (collection disabled — the explicit, supported telemetry-disabled mode).
// It is safe to call after construction; handlers read the reference at
// request time. Recording never affects request handling.
func (s *PeerServer) SetTelemetry(r *telemetry.Recorder) {
	s.tel.Set(r)
}

// maxPeerRequestBodyBytes bounds the inbound request body for
// POST /internal/messages. The wire envelope (JSON of the message) must not
// exceed this; the store enforces a tighter 4096-byte limit on the message
// body itself.
const maxPeerRequestBodyBytes = 8192

// maxSyncRequestBodyBytes bounds the inbound request body for
// POST /internal/sync/messages. A batch of up to 1024 IDs (36 bytes each in
// canonical UUIDv7 form) plus JSON overhead requires roughly 40 KiB.
// 64 KiB provides headroom while remaining finite.
const maxSyncRequestBodyBytes = 64 * 1024

// maxSyncPageSize is the strict maximum page size for the inventory endpoint.
// It is enforced server-side regardless of the caller's limit parameter.
const maxSyncPageSize = 1024

// maxSyncFetchBatchSize is the strict maximum number of message records the
// POST /internal/sync/messages endpoint will return in a single response.
//
// It is enforced server-side regardless of the number of IDs requested. It
// must be compatible with the client's fetch-batch bound (both 8): a batch
// of 8 records at the per-record wire-size bound (maxSyncMessageWireBytes =
// 32768 = the absolute worst-case JSON-encoded body for a 4096-byte stored
// body, plus the origin/ID/timestamp overhead) is 32768*8 = ~256 KiB,
// within the client's 256 KiB response bound. The server bound prevents an
// authenticated client from requesting a response that would force
// uncontrolled allocations beyond the response limit.
const maxSyncFetchBatchSize = 8

// NewPeerServer builds a PeerServer with the given listen address, node
// identity, and application version. The Manager must have been Started (its
// credentials loaded) before calling ListenAndServe.
//
// When store is nil (or enabledMessageExchange is false), only
// GET /internal/status is registered. When store is non-nil and
// enabledMessageExchange is true, POST /internal/messages is additionally
// registered on the private peer listener. The public router never sees these
// endpoints.
//
// Timeouts are conservative: this is an internal endpoint with small payloads,
// so slow connections are shed quickly.
func NewPeerServer(mgr *Manager, addr, nodeID, version string) *PeerServer {
	return newPeerServer(mgr, addr, nodeID, version, nil, false, false, nil)
}

// NewPeerServerWithStore builds a PeerServer with the given listen address,
// node identity, application version, and optional local message store. When
// store is non-nil and enabledMessageExchange is true,
// POST /internal/messages is registered on the private peer listener for
// Milestone 4A authenticated peer message exchange. The enable flag is a
// hard opt-in: when false, only /internal/status is served.
func NewPeerServerWithStore(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange bool) *PeerServer {
	return newPeerServer(mgr, addr, nodeID, version, s, enabledMessageExchange, false, nil)
}

// NewPeerServerWithStoreAndCallback is like NewPeerServerWithStore but also
// accepts an optional callback invoked after a successfully inserted (new row)
// replicated message and a message retention TTL. The callback receives the
// message and the authenticated sender's pod identity (extracted from the
// mTLS client certificate). It is NOT called for duplicate no-ops or conflicts.
// When retentionTTL is non-zero, the inbound message-exchange endpoint
// (POST /internal/messages) rejects expired messages, so gossip forwarding
// does not resurrect messages the local replica has already expired. A zero
// TTL (the default) disables retention and preserves the legacy behavior.
func NewPeerServerWithStoreAndCallback(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange bool, onNewMessage func(msg *store.Message, senderPodID string), retentionTTL time.Duration) *PeerServer {
	return newPeerServerWithLifecycle(mgr, addr, nodeID, version, s, enabledMessageExchange, false, onNewMessage, nil, retentionTTL, time.Now)
}

// NewPeerServerWithSync builds a PeerServer with the given listen address,
// node identity, application version, local message store, both the
// message-exchange and anti-entropy sync flags, and a message retention TTL.
// When enabledAntiEntropy is true and a store is supplied, the private sync
// endpoints (GET /internal/sync/ids and POST /internal/sync/messages) are
// additionally registered on the private peer listener. When retentionTTL is
// non-zero, the sync endpoints exclude expired messages so that anti-entropy
// does not resurrect them; a zero TTL (the default) preserves the legacy
// behavior.
func NewPeerServerWithSync(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange, enabledAntiEntropy bool, onNewMessage func(msg *store.Message, senderPodID string), retentionTTL time.Duration) *PeerServer {
	return newPeerServerWithLifecycle(mgr, addr, nodeID, version, s, enabledMessageExchange, enabledAntiEntropy, onNewMessage, nil, retentionTTL, time.Now)
}

// NewPeerServerWithSyncAndRetention is like NewPeerServerWithSyncAndLifecycle
// but additionally accepts a message retention TTL. When the
// TTL is non-zero, the private sync endpoints (GET /internal/sync/ids and
// POST /internal/sync/messages) exclude expired messages so that anti-entropy
// does not resurrect them. A zero TTL (the default) is identical to
// NewPeerServerWithSyncAndLifecycle.
func NewPeerServerWithSyncAndRetention(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange, enabledAntiEntropy bool, onNewMessage func(msg *store.Message, senderPodID string), ctrl *lifecycle.Controller, retentionTTL time.Duration) *PeerServer {
	return newPeerServerWithLifecycle(mgr, addr, nodeID, version, s, enabledMessageExchange, enabledAntiEntropy, onNewMessage, ctrl, retentionTTL, time.Now)
}

// NewPeerServerWithSyncAndLifecycle is like NewPeerServerWithSync but also
// accepts an optional lifecycle.Controller and a message retention TTL. When
// the controller is non-nil and lifecycle protection is enabled, all
// replication endpoints are fenced on the controller's accepted metadata and
// state:
//
//   - GET /internal/status exposes the local accepted epoch and lifecycle
//     state;
//   - POST /internal/messages rejects requests with a missing or mismatched
//     epoch context (HTTP 409 for mismatch, 503 for unready/no-metadata);
//   - GET /internal/sync/ids and POST /internal/sync/messages reject
//     requests from unready replicas (HTTP 503) and requests with a
//     mismatched epoch context (HTTP 409).
//
// When retentionTTL is non-zero, the message-exchange and sync endpoints
// reject or exclude expired messages (preventing resurrection through gossip
// or anti-entropy); a zero TTL (the default) preserves the legacy behavior.
//
// The epoch context is carried in bounded HTTP headers (X-GossipGrid-Cluster-ID
// and X-GossipGrid-Epoch-ID). These headers are NOT proof of peer identity —
// mTLS is the sole basis for peer identity. The headers carry the caller's
// self-reported epoch context that the receiver compares against its own
// authorized metadata.
func NewPeerServerWithSyncAndLifecycle(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange, enabledAntiEntropy bool, onNewMessage func(msg *store.Message, senderPodID string), ctrl *lifecycle.Controller, retentionTTL time.Duration) *PeerServer {
	return newPeerServerWithLifecycle(mgr, addr, nodeID, version, s, enabledMessageExchange, enabledAntiEntropy, onNewMessage, ctrl, retentionTTL, time.Now)
}

// newPeerServer is the shared builder for PeerServer variants without
// lifecycle protection or retention (the legacy defaults).
func newPeerServer(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange, enabledAntiEntropy bool, onNewMessage func(msg *store.Message, senderPodID string)) *PeerServer {
	return newPeerServerWithLifecycle(mgr, addr, nodeID, version, s, enabledMessageExchange, enabledAntiEntropy, onNewMessage, nil, 0, time.Now)
}

// newPeerServerWithLifecycle is the shared builder for PeerServer variants
// with optional lifecycle epoch fencing and an optional message retention
// TTL. When retentionTTL is non-zero, the private sync
// endpoints exclude expired messages (preventing anti-entropy resurrection);
// a zero TTL preserves the legacy behavior.
func newPeerServerWithLifecycle(mgr *Manager, addr, nodeID, version string, s *store.Store, enabledMessageExchange, enabledAntiEntropy bool, onNewMessage func(msg *store.Message, senderPodID string), ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) *PeerServer {
	mux := http.NewServeMux()

	// Telemetry reference (Milestone 6B Stage 2): created once here,
	// captured by the handlers below, and installed later via
	// PeerServer.SetTelemetry. An unset reference is the disabled state.
	tel := &TelemetryRef{}

	// Status handler: when a lifecycle controller is provided and enabled,
	// use the lifecycle-aware status handler; otherwise, use the legacy
	// handler.
	if ctrl != nil && ctrl.Admission().Enabled() {
		mux.HandleFunc("GET /internal/status", newLifecycleStatusHandler(mgr, nodeID, version, ctrl))
	} else {
		mux.HandleFunc("GET /internal/status", newStatusHandler(mgr, nodeID, version))
	}

	// Milestone 6B Stage 2: the bounded native telemetry read endpoint.
	// Registered unconditionally (like /internal/status): an unset or
	// disabled recorder reports the honest disabled state. Access is gated
	// by peer mTLS only — diagnostic telemetry stays available to
	// authenticated peers even when the replica is unready, and it is
	// never registered on the public HTTP router. A lifecycle-enabled peer
	// uses the envelope-carrying variant so the shared diagnostic
	// envelope validation on lifecycle-enabled clients succeeds.
	if ctrl != nil && ctrl.Admission().Enabled() {
		mux.HandleFunc("GET /internal/telemetry", newLifecycleTelemetryHandler(ctrl, tel))
	} else {
		mux.HandleFunc("GET /internal/telemetry", newTelemetryHandler(tel))
	}

	// Milestone 4A/4B: register the private message exchange endpoint only
	// when (a) the message-exchange flag is enabled AND (b) a store is
	// supplied. When disabled, the endpoint is NOT registered at all.
	// When retention is enabled, the handler rejects expired inbound
	// messages (preventing resurrection through gossip). The expiration
	// threshold is computed dynamically (from the injectable clock) at each
	// request, not captured once at handler registration.
	if enabledMessageExchange && s != nil {
		if ctrl != nil && ctrl.Admission().Enabled() {
			mux.HandleFunc("POST /internal/messages", newLifecycleMessageExchangeHandler(mgr, s, onNewMessage, ctrl, retentionTTL, now, tel))
		} else {
			mux.HandleFunc("POST /internal/messages", newMessageExchangeHandler(mgr, s, onNewMessage, retentionTTL, now, tel))
		}
	}

	// Milestone 4C: register the private anti-entropy sync endpoints only
	// when (a) the anti-entropy flag is enabled AND (b) a store is supplied.
	// When retention is enabled, the sync endpoints exclude expired messages
	// so anti-entropy does not resurrect them. The expiration threshold is
	// computed dynamically (from the injectable clock) at each request, not
	// captured once at handler registration, so a long-running replica whose
	// clock advances past the TTL does not keep advertising or fetching
	// messages that have since expired.
	if enabledAntiEntropy && s != nil {
		if ctrl != nil && ctrl.Admission().Enabled() {
			// The sync endpoints are registered once each and dispatch on the
			// untrusted request-purpose header (Milestone 5B, Stage 2): a
			// bootstrap baseline fetch (purpose = bootstrap-baseline) is served
			// by the bootstrap source-eligibility policy; an ordinary
			// anti-entropy request (no purpose, or the ordinary purpose) is
			// served by the ordinary replication policy. The header is not
			// authentication: it only selects the serving-side admission
			// check. A legacy peer (lifecycle disabled, handled in the else
			// branch) ignores the header entirely.
			mux.HandleFunc("GET /internal/sync/ids", dispatchSyncInventoryHandler(s, ctrl, retentionTTL, now))
			mux.HandleFunc("POST /internal/sync/messages", dispatchSyncFetchHandler(s, ctrl, retentionTTL, now))
		} else {
			mux.HandleFunc("GET /internal/sync/ids", newSyncInventoryHandler(s, retentionTTL, now))
			mux.HandleFunc("POST /internal/sync/messages", newSyncFetchHandler(s, retentionTTL, now))
		}
	}

	return &PeerServer{
		mgr:          mgr,
		onNewMessage: onNewMessage,
		retentionTTL: retentionTTL,
		now:          now,
		tel:          tel,
		HTTPServer: &http.Server{
			Addr:              addr,
			Handler:           mux,
			TLSConfig:         mgr.TLSConfigForServer(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
	}
}

// ListenAndServe starts the peer HTTPS server. It creates a TLS listener on
// the configured address using the Manager's TLS configuration (TLS 1.3,
// mutual TLS, dedicated CA trust) and serves the private peer endpoints
// over HTTPS. Plaintext HTTP is never served on this listener.
//
// It blocks until the server is shut down (returns nil) or a fatal error
// occurs (returns the error). The caller should run this in a goroutine and
// watch the returned error channel for startup failures.
func (s *PeerServer) ListenAndServe() error {
	tlsCfg := s.mgr.TLSConfigForServer()
	tlsListener, err := tls.Listen("tcp", s.HTTPServer.Addr, tlsCfg)
	if err != nil {
		return fmt.Errorf("creating TLS listener on %s: %w", s.HTTPServer.Addr, err)
	}
	// Serve returns nil when Shutdown has been called. A wrapped net.ErrClosed
	// is also treated as a clean shutdown.
	err = s.HTTPServer.Serve(tlsListener)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		// Check if the underlying listener was closed by Shutdown.
		if _, ok := err.(net.Error); ok {
			return err
		}
		return err
	}
	return nil
}

// Handler returns the http.Handler serving the private peer endpoints. It is
// exported so tests (including cross-package integration tests) can build a
// custom TLS listener with the Manager's config and a known handler. In
// production the PeerServer's own http.Server uses this same handler.
func (s *PeerServer) Handler() http.Handler {
	return s.HTTPServer.Handler
}

// Shutdown gracefully stops the peer server, giving in-flight requests the
// supplied context's deadline to complete.
func (s *PeerServer) Shutdown(ctx context.Context) error {
	return s.HTTPServer.Shutdown(ctx)
}

// newStatusHandler returns the handler for GET /internal/status. The handler
// is reached only after the TLS handshake (including mutual authentication and
// the additional identity authorization) has succeeded, so the client is
// guaranteed to be an authorized GossipGrid replica.
func newStatusHandler(mgr *Manager, nodeID, version string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		diag := mgr.Diagnostics()
		status := PeerStatus{
			NodeID:          nodeID,
			Version:         version,
			PodID:           diag.LocalPodID,
			CertFingerprint: diag.CertFingerprint,
		}
		writePeerJSON(w, http.StatusOK, status)
	}
}

// newLifecycleStatusHandler returns the handler for GET /internal/status when
// lifecycle protection is enabled. It exposes the local accepted epoch and
// lifecycle state in addition to the existing version and certificate
// diagnostics.
//
// The status endpoint must remain accessible to properly authenticated peers
// even when the local node is unready. This is essential for diagnosing
// initialization failures.
//
// Rules:
//   - Only the existing private mTLS listener serves this endpoint.
//   - No public-router exposure.
//   - Do not accept a claimed identity from HTTP headers.
//   - Local reported metadata must match the controller's accepted
//     authoritative metadata.
//   - If metadata is unknown or inconsistent, clearly report that state
//     rather than inventing values.
//   - A SYNCING replica must report that it is not a bootstrap source.
//   - RECOVERY_REQUIRED must never advertise readiness or source
//     eligibility.
func newLifecycleStatusHandler(mgr *Manager, nodeID, version string, ctrl *lifecycle.Controller) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		diag := mgr.Diagnostics()
		snap := ctrl.Authorization()

		status := PeerStatus{
			NodeID:          nodeID,
			Version:         version,
			PodID:           diag.LocalPodID,
			CertFingerprint: diag.CertFingerprint,
		}

		// Populate lifecycle fields from the controller's authorization
		// snapshot. Readiness reflects the SAME authorization decision the
		// public and private handlers use (ready state + fresh, valid,
		// matching observation + matching durable binding, no lockout, not
		// stopped), so a peer reported "ready" here is one the handlers
		// would authorize to serve.
		status.LifecycleState = snap.State.String()
		status.Readiness = snap.Authorized()
		status.BootstrapSourceEligible = snap.State.IsBootstrapSourceEligible() && snap.Authorized()
		status.DiagnosticReason = snap.Reason

		// Report the accepted metadata (empty when no authoritative
		// observation is available).
		if snap.Metadata != nil {
			status.ClusterID = snap.Metadata.ClusterID
			status.EpochID = snap.Metadata.EpochID
			status.Generation = snap.Metadata.Generation
			// Genesis (Milestone 5B, Stage 1B): expose the authoritative
			// metadata's genesis authorization status, finalization, and
			// data-loss protection. These are the fields an operator needs to
			// drive the manual genesis runbook. The values are reported
			// exactly as observed (empty when no authoritative observation is
			// available) — they are never invented.
			status.GenesisAuthorizationOutstanding = !snap.Metadata.Initialized && snap.Metadata.GenesisAuthorized && snap.Metadata.GenesisConsumer == ""
			status.Finalized = snap.Metadata.Initialized && !snap.Metadata.GenesisAuthorized && snap.Metadata.DataLossProtected && snap.Metadata.GenesisConsumer != ""
			status.DataLossProtected = snap.Metadata.DataLossProtected
			status.GenesisConsumer = snap.Metadata.GenesisConsumer
		}

		// Report the local database binding state (Milestone 5B, Stage 1B).
		// A binding exists only when the local SQLite has a binding; it
		// matches the metadata only when both ClusterID and EpochID are
		// present and equal. These let an operator verify (via this endpoint,
		// over mTLS) that the seed is durably bound to the exact cluster/epoch
		// before invoking the finalization.
		if snap.Binding != nil {
			status.LocalBindingPresent = true
			if snap.Metadata != nil {
				status.BindingMatchesMetadata = snap.Binding.MatchesMetadata(*snap.Metadata)
			}
		}

		// Set the response epoch-envelope headers so a lifecycle-enabled
		// client can confirm this peer enforces the lifecycle/epoch protocol
		// (see the peer client's response validation). A peer with lifecycle
		// enabled always carries these; a legacy peer (lifecycle disabled)
		// does not, and is rejected by a lifecycle-enabled client as a sync
		// source.
		setResponseEpochEnvelope(w, snap)

		writePeerJSON(w, http.StatusOK, status)
	}
}

// setResponseEpochEnvelope sets the response epoch-envelope headers on a
// lifecycle-enabled peer's replication response (see lifecycle.HeaderResp*).
// A lifecycle-enabled peer always carries these, so a lifecycle-enabled
// client can confirm the remote peer enforces the epoch-fencing protocol. A
// legacy peer (lifecycle disabled) never calls this and never sets the
// headers; a lifecycle-enabled client rejects such responses as
// synchronization sources. The envelope values come from the admission
// snapshot's accepted metadata (the epoch that authorized the operation),
// not from a fresh re-read of the controller that could reflect a concurrent
// epoch change between admission and response generation.
func setResponseEpochEnvelope(w http.ResponseWriter, snap lifecycle.AuthorizationSnapshot) {
	w.Header().Set(lifecycle.HeaderLifecycleActive, "true")
	if snap.Metadata != nil {
		w.Header().Set(lifecycle.HeaderRespClusterID, snap.Metadata.ClusterID)
		w.Header().Set(lifecycle.HeaderRespEpochID, snap.Metadata.EpochID)
	}
}

// newMessageExchangeHandler returns the handler for POST /internal/messages.
// It is reached only after the mTLS handshake has succeeded, so the sender is
// an authorized GossipGrid replica. It decodes the JSON envelope, validates
// it (bounded size, single JSON document, no unknown fields, canonical
// UUIDv7, nonempty body/origin, valid timestamp, bounded message body), and
// inserts the message idempotently via the store.
//
// The handler does NOT trust any HTTP header as proof of peer identity; the
// authenticated TLS client identity establishes who transmitted the message.
// The message's origin field is immutable metadata identifying its original
// creator (which may differ from the forwarding peer); mTLS alone does not
// prove the historical origin of a forwarded message.
//
// The optional tel argument is the shared telemetry reference (Milestone
// 6B Stage 2); when omitted the handler runs with collection disabled.
func newMessageExchangeHandler(mgr *Manager, s *store.Store, onNewMessage func(msg *store.Message, senderPodID string), retentionTTL time.Duration, now func() time.Time, tel ...*TelemetryRef) http.HandlerFunc {
	var t *TelemetryRef
	if len(tel) > 0 {
		t = tel[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		// No lifecycle context: the operation's authority context is
		// unknown (lifecycle-disabled operation) — inbound outcomes record
		// as unknown authority, never as a fabricated context.
		newMessageExchangeHandlerInner(w, r, mgr, s, onNewMessage, nil, "", "", retentionTTL, now, t)
	}
}

// newLifecycleMessageExchangeHandler returns the handler for
// finalAdmissionCheck validates the original request's epoch context against
// the current authorization snapshot at the final admission boundary
// (immediately before the store mutation or data serving). It rejects when:
//   - the replica is no longer authorized (revocation, state change, stop); OR
//   - the request's ClusterID or EpochID does not match the current
//     authorized metadata (a concurrent epoch change between the initial
//     check and this boundary).
//
// This prevents a valid epoch-A request from being processed using
// epoch-B authorization. The response envelope is always bound to the
// original admission snapshot (the one that first authorized the request),
// not to this recheck snapshot.
func finalAdmissionCheck(snap lifecycle.AuthorizationSnapshot, reqCtx lifecycle.RequestContext) (int, string) {
	return finalAdmissionCheckWithPredicate(snap, reqCtx, snap.Authorized(), snap.Reason)
}

// finalAdmissionCheckWithPredicate is the shared body of the data-serving
// admission re-checks. It revalidates the original request's epoch context
// against the CURRENT snapshot's metadata, and rejects (with a permanent 409
// on an epoch mismatch) when the snapshot is no longer authorized by the
// supplied predicate.
//
// The predicate is the authorization decision the serving-side policy applies:
// the ordinary replication decision (snapshot.Authorized) for ordinary
// anti-entropy, or the dedicated bootstrap source-serving decision
// (CheckBootstrapSourceInbound, which requires the serving replica to be in a
// ready state, fully authorized, and epoch-matched) for a bootstrap fetch. A
// non-ready serving replica (e.g. SYNCING) can never pass the bootstrap
// predicate (IsReady is false), so the header never broadens what is served.
//
// This prevents a valid epoch-A request from being processed using epoch-B
// authorization. The response envelope is always bound to the original
// admission snapshot (the one that first authorized the request), not to this
// recheck snapshot.
func finalAdmissionCheckWithPredicate(snap lifecycle.AuthorizationSnapshot, reqCtx lifecycle.RequestContext, authorized bool, reason string) (int, string) {
	if !authorized {
		status := lifecycle.UnreadyStatus
		if strings.Contains(reason, "mismatch") || strings.Contains(reason, "missing") {
			status = lifecycle.EpochMismatchStatus
		}
		return status, "admission revoked while request was in flight: " + reason
	}
	// Revalidate the original request's epoch context against the CURRENT
	// authorized metadata. Authorization for epoch B must never be used to
	// process a request received under epoch A.
	meta := snap.Metadata
	if meta == nil {
		return lifecycle.UnreadyStatus, "admission revoked while request was in flight: no authoritative metadata"
	}
	if reqCtx.ClusterID != meta.ClusterID {
		return lifecycle.EpochMismatchStatus, "epoch changed while request was in flight: request cluster=" + reqCtx.ClusterID + " local=" + meta.ClusterID
	}
	if reqCtx.EpochID != meta.EpochID {
		return lifecycle.EpochMismatchStatus, "epoch changed while request was in flight: request epoch=" + reqCtx.EpochID + " local=" + meta.EpochID
	}
	return 0, ""
}

// newLifecycleMessageExchangeHandler returns the handler for
// POST /internal/messages when lifecycle protection is enabled. It performs
// the same validation as newMessageExchangeHandler but additionally checks the
// caller's epoch context (from HTTP headers) against the local accepted
// metadata before any insert.
//
// Epoch fencing rules:
//   - Missing epoch context: rejected (409 when lifecycle protection
//     requires it, since the caller must carry its accepted epoch).
//   - Wrong ClusterID: rejected (409).
//   - Wrong EpochID: rejected (409).
//   - Unknown local authority (no accepted metadata): rejected (503).
//   - Unready local node: rejected (503).
//   - A wrong-epoch request must not insert records.
//   - A wrong-epoch request must not trigger gossip callbacks.
//   - HTTP headers are not proof of peer identity and must not bypass
//     mTLS verification.
//   - Duplicate conflicting epoch headers or malformed values are rejected.
//   - A valid epoch-A request must never be processed using epoch-B
//     authorization (the final admission boundary revalidates the request
//     context against the current snapshot).
//
// The optional tel argument is the shared telemetry reference (Milestone
// 6B Stage 2); when omitted the handler runs with collection disabled.
func newLifecycleMessageExchangeHandler(mgr *Manager, s *store.Store, onNewMessage func(msg *store.Message, senderPodID string), ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time, tel ...*TelemetryRef) http.HandlerFunc {
	var t *TelemetryRef
	if len(tel) > 0 {
		t = tel[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		// Parse the caller's epoch context from headers.
		reqCtx, err := lifecycle.ParseRequestContext(
			func(name string) []string { return r.Header.Values(name) },
			true, // require both headers
		)
		if err != nil {
			writePeerJSONError(w, http.StatusConflict, "epoch context: "+err.Error())
			return
		}

		// Capture the authorization snapshot ONCE (before any network I/O or
		// store mutation). This snapshot is the single, internally consistent
		// view of the admission decision at the moment the request is
		// processed. It is used for BOTH the admission check AND the response
		// envelope, so the response reflects the same epoch that authorized
		// the operation — not a concurrent epoch change that occurred between
		// admission and response generation (Milestone 5B, Stage 2, Issue 4:
		// the admission decision is derived from the same snapshot as the
		// response envelope, eliminating the two-snapshot pattern).
		snap := ctrl.Authorization()
		decision := ctrl.Admission().CheckReplicationInboundFromSnapshot(snap, reqCtx)
		if !decision.Allowed {
			// Distinguish mismatch (409) from unready/no-metadata (503).
			status := lifecycle.UnreadyStatus
			if strings.Contains(decision.Reason, "mismatch") || strings.Contains(decision.Reason, "missing") {
				status = lifecycle.EpochMismatchStatus
			}
			writePeerJSONError(w, status, decision.Reason)
			return
		}

		// Set the response epoch envelope from the ORIGINAL admission
		// snapshot (the one that authorized this request), not from a fresh
		// re-read. This ensures the response describes the same authorization
		// context that was used for the insert.
		setResponseEpochEnvelope(w, snap)

		// The pre-insert admission callback re-checks the current local
		// authorization and revalidates the original request's epoch context
		// against the current snapshot immediately before the SQLite insert
		// (the actual mutation boundary). This closes the gap between the
		// initial admission check (before request-body I/O) and the store
		// mutation: if authorization is revoked or the epoch changes during
		// request-body parsing, the insert is rejected and the gossip
		// callback is NOT triggered.
		preInsertAdmission := func() (int, string) {
			recheckSnap := ctrl.Authorization()
			return finalAdmissionCheck(recheckSnap, reqCtx)
		}

		// Defer to the existing handler logic for validation and insert.
		// retentionTTL and now are forwarded so the inner handler can
		// enforce the retention expiration check on inbound messages.
		// The request's validated epoch context (reqCtx) is the operation's
		// authority context: admission accepted this request under exactly
		// this cluster/epoch, and the pre-insert boundary revalidates it
		// against the current snapshot (an epoch change in between rejects
		// the insert). Inbound outcomes are recorded under the operation's
		// own context — never under a context published after admission.
		newMessageExchangeHandlerInner(w, r, mgr, s, onNewMessage, preInsertAdmission, reqCtx.ClusterID, reqCtx.EpochID, retentionTTL, now, t)
	}
}

// newLifecycleSyncInventoryHandler returns the handler for
// GET /internal/sync/ids when lifecycle protection is enabled. It checks the
// caller's epoch context and the local readiness before serving inventory.
// retentionTTL and now are forwarded to the inner handler which computes the
// expiration threshold dynamically at each request.
func newLifecycleSyncInventoryHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqCtx, err := lifecycle.ParseRequestContext(
			func(name string) []string { return r.Header.Values(name) },
			true,
		)
		if err != nil {
			writePeerJSONError(w, http.StatusConflict, "epoch context: "+err.Error())
			return
		}

		// Capture the authorization snapshot ONCE for both the admission
		// check and the response envelope (Milestone 5B, Stage 2, Issue 4:
		// the admission decision and the response envelope are both derived
		// from the SAME consistent snapshot, eliminating the two-snapshot
		// pattern where the admission check read a fresh snapshot
		// independent of the one used for the envelope).
		snap := ctrl.Authorization()
		decision := ctrl.Admission().CheckReplicationInboundFromSnapshot(snap, reqCtx)
		if !decision.Allowed {
			status := lifecycle.UnreadyStatus
			if strings.Contains(decision.Reason, "mismatch") || strings.Contains(decision.Reason, "missing") {
				status = lifecycle.EpochMismatchStatus
			}
			writePeerJSONError(w, status, decision.Reason)
			return
		}

		// The pre-data-serving admission callback re-checks the current
		// local authorization and revalidates the original request's epoch
		// context against the current snapshot immediately before reading
		// from SQLite (the data-serving boundary). This closes the gap
		// between the initial admission check and the store read: if
		// authorization is revoked or the epoch changes between the initial
		// check and the store read, the request is rejected.
		preDataAdmission := func() (int, string) {
			recheckSnap := ctrl.Authorization()
			return finalAdmissionCheck(recheckSnap, reqCtx)
		}

		setResponseEpochEnvelope(w, snap)
		newSyncInventoryHandlerWithAdmission(s, preDataAdmission, retentionTTL, now)(w, r)
	}
}

// newLifecycleSyncFetchHandler returns the handler for
// POST /internal/sync/messages when lifecycle protection is enabled.
// retentionTTL and now are forwarded to the inner handler which computes the
// expiration threshold dynamically at each request.
func newLifecycleSyncFetchHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqCtx, err := lifecycle.ParseRequestContext(
			func(name string) []string { return r.Header.Values(name) },
			true,
		)
		if err != nil {
			writePeerJSONError(w, http.StatusConflict, "epoch context: "+err.Error())
			return
		}

		// Capture the authorization snapshot ONCE for both the admission
		// check and the response envelope (Milestone 5B, Stage 2, Issue 4:
		// the admission decision and the response envelope are both derived
		// from the SAME consistent snapshot).
		snap := ctrl.Authorization()
		decision := ctrl.Admission().CheckReplicationInboundFromSnapshot(snap, reqCtx)
		if !decision.Allowed {
			status := lifecycle.UnreadyStatus
			if strings.Contains(decision.Reason, "mismatch") || strings.Contains(decision.Reason, "missing") {
				status = lifecycle.EpochMismatchStatus
			}
			writePeerJSONError(w, status, decision.Reason)
			return
		}

		// The pre-data-serving admission callback re-checks the current
		// local authorization and revalidates the original request's epoch
		// context against the current snapshot immediately before reading
		// from SQLite (the data-serving boundary). This closes the gap
		// between the initial admission check (before request-body parsing)
		// and the store read: if authorization is revoked or the epoch
		// changes during request-body parsing, the request is rejected.
		preDataAdmission := func() (int, string) {
			recheckSnap := ctrl.Authorization()
			return finalAdmissionCheck(recheckSnap, reqCtx)
		}

		setResponseEpochEnvelope(w, snap)
		newSyncFetchHandlerWithAdmission(s, preDataAdmission, retentionTTL, now)(w, r)
	}
}

// dispatchSyncInventoryHandler serves GET /internal/sync/ids and selects the
// serving-side admission policy based on the untrusted request-purpose header
// (Milestone 5B, Stage 2). A bootstrap baseline fetch (purpose
// bootstrap-baseline, a well-formed single header) is served by
// newLifecycleBootstrapSyncInventoryHandler (the serving replica must be in a
// ready state and fully authorized); otherwise the ordinary
// newLifecycleSyncInventoryHandler (ordinary replication policy) is used.
//
// The header is UNTRUSTED request metadata: it only selects the check. It is
// never an error and never grants a privilege. A malformed or unsupported
// purpose falls back to the ordinary policy (ParseRequestPurpose returns
// PurposeOrdinarySync), and a missing header likewise uses the ordinary
// policy. mTLS identity and the response envelope are validated in both
// paths, so a legacy peer is never accepted as a source by a lifecycle-enabled
// requester regardless of the header.
func dispatchSyncInventoryHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	bootstrap := newLifecycleBootstrapSyncInventoryHandler(s, ctrl, retentionTTL, now)
	ordinary := newLifecycleSyncInventoryHandler(s, ctrl, retentionTTL, now)
	return func(w http.ResponseWriter, r *http.Request) {
		purpose, present := lifecycle.ParseRequestPurpose(func(name string) []string { return r.Header.Values(name) })
		if present && purpose == lifecycle.PurposeBootstrapBaseline {
			bootstrap(w, r)
			return
		}
		ordinary(w, r)
	}
}

// dispatchSyncFetchHandler serves POST /internal/sync/messages and selects the
// serving-side admission policy based on the untrusted request-purpose header
// (Milestone 5B, Stage 2). A bootstrap baseline fetch is served by
// newLifecycleBootstrapSyncFetchHandler; otherwise the ordinary
// newLifecycleSyncFetchHandler is used. The header is untrusted metadata that
// only selects the serving-side check (see dispatchSyncInventoryHandler).
func dispatchSyncFetchHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	bootstrap := newLifecycleBootstrapSyncFetchHandler(s, ctrl, retentionTTL, now)
	ordinary := newLifecycleSyncFetchHandler(s, ctrl, retentionTTL, now)
	return func(w http.ResponseWriter, r *http.Request) {
		purpose, present := lifecycle.ParseRequestPurpose(func(name string) []string { return r.Header.Values(name) })
		if present && purpose == lifecycle.PurposeBootstrapBaseline {
			bootstrap(w, r)
			return
		}
		ordinary(w, r)
	}
}

// newLifecycleBootstrapSyncInventoryHandler serves GET /internal/sync/ids for a
// bootstrap baseline fetch (Milestone 5B, Stage 2). It is the serving-side
// counterpart to the requesting replica's CheckBootstrapFetch. It is
// registered only on the private peer listener; it is selected by the peer
// client's FetchBootstrapInventoryPage (which carries the bootstrap
// request-purpose header) and otherwise unreachable through a distinct route
// (the sync endpoints are not split by purpose in the mux; the purpose header
// is untrusted and only signals intent).
//
// The serving-side policy is CheckBootstrapSourceInbound: the serving replica
// must be in a ready state (READY or DEGRADED) AND fully authorized (fresh,
// valid, matching observation + matching durable binding, not stopped) AND the
// request's epoch context must match. A non-ready serving replica (including
// SYNCING, GENESIS, RECOVERY_REQUIRED) is rejected (503/409); the request
// purpose header never broadens what is served. The pre-data-serving re-check
// revalidates against the CURRENT snapshot at the data-serving boundary using
// the same bootstrap predicate, so a revocation between the initial check and
// the SQLite read is observed.
func newLifecycleBootstrapSyncInventoryHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqCtx, err := lifecycle.ParseRequestContext(
			func(name string) []string { return r.Header.Values(name) },
			true,
		)
		if err != nil {
			writePeerJSONError(w, http.StatusConflict, "epoch context: "+err.Error())
			return
		}
		// Capture the authorization snapshot ONCE for both the admission
		// check and the response envelope (Milestone 5B, Stage 2, Issue 4:
		// the admission decision and the response envelope are both derived
		// from the SAME consistent snapshot).
		snap := ctrl.Authorization()
		decision := ctrl.Admission().CheckBootstrapSourceFromSnapshot(snap, reqCtx)
		if !decision.Allowed {
			status := lifecycle.UnreadyStatus
			if strings.Contains(decision.Reason, "mismatch") || strings.Contains(decision.Reason, "missing") {
				status = lifecycle.EpochMismatchStatus
			}
			writePeerJSONError(w, status, decision.Reason)
			return
		}
		// The pre-data-serving admission callback re-checks the current
		// local authorization at the data-serving boundary using the same
		// bootstrap source predicate.
		preDataAdmission := func() (int, string) {
			recheckSnap := ctrl.Authorization()
			rd := ctrl.Admission().CheckBootstrapSourceFromSnapshot(recheckSnap, reqCtx)
			return finalAdmissionCheckWithPredicate(recheckSnap, reqCtx, rd.Allowed, rd.Reason)
		}
		setResponseEpochEnvelope(w, snap)
		newSyncInventoryHandlerWithAdmission(s, preDataAdmission, retentionTTL, now)(w, r)
	}
}

// newLifecycleBootstrapSyncFetchHandler serves POST /internal/sync/messages for
// a bootstrap baseline fetch (Milestone 5B, Stage 2). It is the serving-side
// counterpart to the requesting replica's CheckBootstrapFetch, for the message
// fetch. The POST fetch endpoint is a READ from the serving replica's
// perspective: it is NOT inbound message insertion (POST /internal/messages)
// and NOT ordinary gossip exchange. The serving-side policy is
// CheckBootstrapSourceInbound (ready state + fully authorized + matching
// epoch), and the pre-data-serving re-check revalidates at the data-serving
// boundary using the same predicate.
func newLifecycleBootstrapSyncFetchHandler(s *store.Store, ctrl *lifecycle.Controller, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqCtx, err := lifecycle.ParseRequestContext(
			func(name string) []string { return r.Header.Values(name) },
			true,
		)
		if err != nil {
			writePeerJSONError(w, http.StatusConflict, "epoch context: "+err.Error())
			return
		}
		// Capture the authorization snapshot ONCE for both the admission
		// check and the response envelope (Milestone 5B, Stage 2, Issue 4:
		// the admission decision and the response envelope are both derived
		// from the SAME consistent snapshot).
		snap := ctrl.Authorization()
		decision := ctrl.Admission().CheckBootstrapSourceFromSnapshot(snap, reqCtx)
		if !decision.Allowed {
			status := lifecycle.UnreadyStatus
			if strings.Contains(decision.Reason, "mismatch") || strings.Contains(decision.Reason, "missing") {
				status = lifecycle.EpochMismatchStatus
			}
			writePeerJSONError(w, status, decision.Reason)
			return
		}
		// The pre-data-serving admission callback re-checks the current
		// local authorization at the data-serving boundary using the same
		// bootstrap source predicate.
		preDataAdmission := func() (int, string) {
			recheckSnap := ctrl.Authorization()
			rd := ctrl.Admission().CheckBootstrapSourceFromSnapshot(recheckSnap, reqCtx)
			return finalAdmissionCheckWithPredicate(recheckSnap, reqCtx, rd.Allowed, rd.Reason)
		}
		setResponseEpochEnvelope(w, snap)
		newSyncFetchHandlerWithAdmission(s, preDataAdmission, retentionTTL, now)(w, r)
	}
}

// newMessageExchangeHandlerInner is the core logic for the message exchange
// handler (body parsing, validation, insert, callback). It is factored out
// so both the legacy and lifecycle handlers can share it.
//
// preInsertAdmission is an optional callback that re-checks the current
// local authorization and revalidates the original request's epoch context
// against the current snapshot immediately before the SQLite insert (the
// actual mutation boundary). It returns an HTTP status code and a reason
// string; a status of 0 means the admission check passed. A nil callback
// (legacy path, lifecycle disabled) means the check is skipped.
//
// This closes the gap between the initial admission check (before
// request-body I/O) and the store mutation: if authorization is revoked
// or the epoch changes during request-body parsing, the insert is rejected
// and the gossip callback is NOT triggered.
//
// tel is the shared telemetry reference (Milestone 6B Stage 2, nil =
// collection disabled). Recording happens only at established outcome
// boundaries (retention expiry, confirmed insertion, duplicate no-op,
// content conflict); malformed requests are not replication outcomes and
// produce no events. Telemetry never affects admission, validation,
// insertion, callbacks, or responses.
// opClusterID/opEpochID carry the inbound operation's authority context:
// the caller's validated epoch context from the request's admission
// boundary (empty = unknown — a lifecycle-disabled operation). Inbound
// outcomes are recorded under this context via RecordGossipInboundWithAuthority.
func newMessageExchangeHandlerInner(w http.ResponseWriter, r *http.Request, mgr *Manager, s *store.Store, onNewMessage func(msg *store.Message, senderPodID string), preInsertAdmission func() (int, string), opClusterID, opEpochID string, retentionTTL time.Duration, now func() time.Time, tel *TelemetryRef) {
	// Reject oversized bodies before reading. MaxBytesReader provides a
	// second line of defense for chunked requests without Content-Length.
	if r.ContentLength > maxPeerRequestBodyBytes {
		writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxPeerRequestBodyBytes)

	// Validate Content-Type: the endpoint accepts JSON only. A missing
	// or different content type is a client error (415).
	if ct := r.Header.Get("Content-Type"); ct != "" && !isJSONContentType(ct) {
		writePeerJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req sendRequest
	if err := dec.Decode(&req); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			writePeerJSONError(w, http.StatusBadRequest, "invalid request: message field has wrong type")
			return
		}
		if errors.Is(err, io.EOF) {
			writePeerJSONError(w, http.StatusBadRequest, "invalid request: empty body")
			return
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		var syntaxErr *json.SyntaxError
		if errors.As(err, &syntaxErr) && syntaxErr.Offset > maxPeerRequestBodyBytes {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
		return
	}

	// Reject multiple JSON values.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			var syntaxErr *json.SyntaxError
			if errors.As(err, &syntaxErr) && syntaxErr.Offset > maxPeerRequestBodyBytes {
				writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
		}
		writePeerJSONError(w, http.StatusBadRequest, "invalid JSON: multiple values in request body")
		return
	}

	// Parse the message's immutable fields into a store.Message.
	var msg store.Message
	msg.ID = req.Message.ID
	msg.Body = req.Message.Body
	msg.Origin = req.Message.Origin
	if req.Message.CreatedAt != "" {
		createdAt, err := time.Parse(time.RFC3339Nano, req.Message.CreatedAt)
		if err != nil {
			createdAt, err = time.Parse(time.RFC3339, req.Message.CreatedAt)
			if err != nil {
				writePeerJSONError(w, http.StatusBadRequest, "invalid request: created_at must be an RFC3339 timestamp")
				return
			}
		}
		msg.CreatedAt = createdAt
	}

	// Pre-insert admission boundary (Milestone 5A): re-check the current
	// local authorization and revalidate the original request's epoch
	// context against the current snapshot immediately before the SQLite
	// insert. This is the actual mutation boundary — no network I/O or
	// request-body parsing occurs between this check and the insert.
	// If authorization was revoked or the epoch changed during
	// request-body parsing, the insert is rejected and the gossip
	// callback is NOT triggered.
	if preInsertAdmission != nil {
		if status, reason := preInsertAdmission(); status != 0 {
			writePeerJSONError(w, status, reason)
			return
		}
	}

	// Retention expiration check: when retention is enabled (retentionTTL > 0),
	// reject inbound messages whose creation timestamp is strictly older than
	// the current expiration threshold (now - TTL). This prevents an expired
	// message from being reinserted (resurrected) through gossip forwarding
	// after a cleanup sweep removed it locally. The threshold is computed from
	// the current clock (not a value captured at handler registration) so a
	// long-running replica reflects time progression. A zero retentionTTL
	// (the default) disables this check and preserves the legacy behavior.
	if retentionTTL > 0 && msg.CreatedAt.Before(store.ExpirationThreshold(retentionTTL, now())) {
		// Milestone 6B Stage 2: an expired inbound message is a real,
		// established outcome boundary (retention rejected it). Record
		// BEFORE responding; recording is strictly observational.
		tel.Get().RecordGossipInboundWithAuthority(msg.ID, extractSenderPodID(r, mgr),
			telemetry.OutcomeExpired, "retention cutoff rejected the message", opClusterID, opEpochID)
		writePeerJSONError(w, http.StatusConflict,
			"message expired: created_at is before the retention cutoff")
		return
	}

	// Use the store's validation and idempotent insert.
	inserted, err := s.InsertReplicatedMessageReturningInserted(&msg)

	// Milestone 6B Stage 2: record the inbound outcome at the established
	// boundary. The sender identity is the authenticated immediate sender
	// from the mTLS client certificate (never the message's origin field).
	// The recorder is nil-safe; recording never affects the response or the
	// gossip callback below.
	senderPodID := extractSenderPodID(r, mgr)
	// Inbound outcomes are recorded under the operation's own authority
	// context (the validated request epoch context captured at admission),
	// not under a context published after the request was admitted.
	switch {
	case err != nil && errors.Is(err, store.ErrDuplicateIDConflict):
		tel.Get().RecordGossipInboundWithAuthority(msg.ID, senderPodID,
			telemetry.OutcomeConflict, "message ID exists with conflicting content", opClusterID, opEpochID)
	case err == nil && !inserted:
		tel.Get().RecordGossipInboundWithAuthority(msg.ID, senderPodID,
			telemetry.OutcomeDuplicate, "message already present", opClusterID, opEpochID)
	case err == nil && inserted:
		tel.Get().RecordGossipInboundWithAuthority(msg.ID, senderPodID,
			telemetry.OutcomeInserted, "", opClusterID, opEpochID)
	}

	if err != nil {
		switch {
		case errors.Is(err, store.ErrInvalidID):
			writePeerJSONError(w, http.StatusBadRequest, "invalid message: id must be a canonical UUIDv7")
		case errors.Is(err, store.ErrEmptyOrigin):
			writePeerJSONError(w, http.StatusBadRequest, "invalid message: origin must not be empty")
		case errors.Is(err, store.ErrMissingTimestamp):
			writePeerJSONError(w, http.StatusBadRequest, "invalid message: created_at must be a valid non-zero timestamp")
		case errors.Is(err, store.ErrEmptyBody):
			writePeerJSONError(w, http.StatusBadRequest, "invalid message: body must not be empty")
		case errors.Is(err, store.ErrBodyTooLarge):
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "invalid message: body exceeds 4096 bytes")
		case errors.Is(err, store.ErrOriginTooLarge):
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "invalid message: origin exceeds 253 bytes")
		case errors.Is(err, store.ErrDuplicateIDConflict):
			writePeerJSONError(w, http.StatusConflict, "message ID already exists with conflicting content")
		default:
			writePeerJSONError(w, http.StatusInternalServerError, "failed to store message")
		}
		return
	}

	if inserted && onNewMessage != nil {
		onNewMessage(&msg, senderPodID)
	}

	resp := sendResponse{
		Message: &MessageWire{
			ID:        msg.ID,
			Body:      msg.Body,
			Origin:    msg.Origin,
			CreatedAt: msg.CreatedAt.UTC().Format(time.RFC3339Nano),
		},
		Peer: mgr.Diagnostics().LocalPodID,
	}
	writePeerJSON(w, http.StatusOK, resp)
}

// isJSONContentType reports whether the given Content-Type header value is a
// JSON media type (application/json, with or without parameters like
// charset). An empty string is accepted (Go's ServeMux does not require a
// Content-Type on POST; the decoder will still reject non-JSON).
func isJSONContentType(ct string) bool {
	if ct == "" {
		return true
	}
	// Strip parameters (e.g. "application/json; charset=utf-8" -> "application/json").
	if idx := indexOfByte(ct, ';'); idx >= 0 {
		ct = ct[:idx]
	}
	// Trim whitespace.
	for len(ct) > 0 && (ct[0] == ' ' || ct[0] == '\t') {
		ct = ct[1:]
	}
	for len(ct) > 0 && (ct[len(ct)-1] == ' ' || ct[len(ct)-1] == '\t') {
		ct = ct[:len(ct)-1]
	}
	return ct == "application/json"
}

// indexOfByte returns the index of the first occurrence of c in s, or -1.
func indexOfByte(s string, c byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return i
		}
	}
	return -1
}

// writePeerJSON writes a JSON response with the given status code.
func writePeerJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	// The client may have disconnected; no useful recovery for a write error.
	_ = json.NewEncoder(w).Encode(v)
}

// writePeerJSONError writes a JSON error response with the given status code.
func writePeerJSONError(w http.ResponseWriter, status int, msg string) {
	writePeerJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: msg})
}

// extractSenderPodID extracts the authenticated sender's pod identity from
// the mTLS client certificate in the request. The request is only received
// after the mTLS handshake has completed (including the custom
// VerifyPeerCertificate identity authorization), so the client certificate
// is guaranteed to be an authorized GossipGrid replica.
//
// Returns an empty string when the TLS state is unavailable (e.g., in tests
// that bypass the TLS layer) or when the certificate cannot be parsed.
// The empty string is safe: the gossip engine treats it as "unknown sender"
// and simply does not exclude any specific peer from forwarding.
func extractSenderPodID(r *http.Request, mgr *Manager) string {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}
	leaf := r.TLS.PeerCertificates[0]
	if len(leaf.DNSNames) == 0 {
		return ""
	}
	// The pod identity is the part before the identity suffix in the DNS SAN.
	san := normalizeDNSName(leaf.DNSNames[0])
	suffix := normalizeDNSName(mgr.cfg.IdentitySuffix)
	if strings.HasSuffix(san, "."+suffix) {
		return san[:len(san)-len(suffix)-1]
	}
	return ""
}

// newSyncInventoryHandler returns the handler for GET /internal/sync/ids.
// It is reached only after the mTLS handshake has succeeded. It accepts
// optional query parameters: after (the exclusive cursor, a canonical UUIDv7)
// and limit (the page size, 1-1024). It returns a bounded page of message IDs
// in strict ascending order using keyset pagination.
//
// retentionTTL and now are used to compute the expiration threshold
// dynamically at each request (store.ExpirationThreshold(retentionTTL, now())),
// so a long-running replica does not keep advertising messages that have
// since expired. A zero retentionTTL (the default) disables retention and the
// behavior is identical to the legacy ListIDsAfter.
func newSyncInventoryHandler(s *store.Store, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()

		// Parse and validate the limit parameter.
		limit := 128
		if v := q.Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > maxSyncPageSize {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("limit must be an integer between 1 and %d", maxSyncPageSize))
				return
			}
			limit = n
		}

		// Parse and validate the after (cursor) parameter.
		after := ""
		if v := q.Get("after"); v != "" {
			// Validate as canonical UUIDv7.
			u, err := uuid.Parse(v)
			if err != nil || u.Version() != 7 || u.String() != v {
				writePeerJSONError(w, http.StatusBadRequest, "after must be a valid canonical UUIDv7 (lowercase, hyphenated)")
				return
			}
			after = v
		}

		// Exclude expired messages from the inventory so that anti-entropy
		// does not fetch (and resurrect) messages the local replica has
		// already expired. The threshold is computed from the current clock
		// (not a value captured at handler registration) so a long-running
		// replica reflects time progression. When retention is disabled
		// (retentionTTL is zero), the threshold is the zero time and this is
		// identical to ListIDsAfter.
		threshold := store.ExpirationThreshold(retentionTTL, now())
		page, err := s.ListIDsAfterWithExpiration(r.Context(), after, limit, threshold)
		if err != nil {
			writePeerJSONError(w, http.StatusInternalServerError, "failed to list message IDs")
			return
		}

		resp := InventoryPageResponse{
			IDs:        page.IDs,
			NextCursor: page.NextCursor,
			HasMore:    page.HasMore,
		}
		if page.IDs == nil {
			resp.IDs = []string{}
		}
		writePeerJSON(w, http.StatusOK, resp)
	}
}

// newSyncFetchHandler returns the handler for POST /internal/sync/messages.
// It is reached only after the mTLS handshake has succeeded. It accepts a JSON
// body with a bounded "ids" array (canonical UUIDv7 values, no duplicates,
// max 1024 entries) and returns the complete message records in ascending ID
// order. If any requested ID is missing, an explicit error is returned
// (partial results are not silently presented as complete).
//
// retentionTTL and now are used to compute the expiration threshold
// dynamically at each request, so a long-running replica does not return
// messages that have since expired. A zero retentionTTL (the default) disables
// retention and the behavior is identical to the legacy GetMessagesByIDs.
func newSyncFetchHandler(s *store.Store, retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Reject oversized bodies before reading.
		if r.ContentLength > maxSyncRequestBodyBytes {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxSyncRequestBodyBytes)

		// Validate Content-Type.
		if ct := r.Header.Get("Content-Type"); ct != "" && !isJSONContentType(ct) {
			writePeerJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}

		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()

		var req fetchMessagesRequest
		if err := dec.Decode(&req); err != nil {
			var typeErr *json.UnmarshalTypeError
			if errors.As(err, &typeErr) {
				writePeerJSONError(w, http.StatusBadRequest, "invalid request: ids field has wrong type")
				return
			}
			if errors.Is(err, io.EOF) {
				writePeerJSONError(w, http.StatusBadRequest, "invalid request: empty body")
				return
			}
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
			return
		}

		// Reject multiple JSON values.
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			if err != nil {
				var maxErr *http.MaxBytesError
				if errors.As(err, &maxErr) {
					writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
					return
				}
			}
			writePeerJSONError(w, http.StatusBadRequest, "invalid JSON: multiple values in request body")
			return
		}

		// Validate the ID count.
		if len(req.IDs) == 0 {
			writePeerJSONError(w, http.StatusBadRequest, "ids must contain at least one entry")
			return
		}
		// The strict maximum number of records returned in a single response.
		// A request exceeding this is rejected even though the IDs are
		// individually valid: it would produce a response that exceeds the
		// client's response-size bound (and force uncontrolled server
		// allocations). The caller (the anti-entropy engine) requests bounded
		// batches, so this only rejects oversized requests.
		if len(req.IDs) > maxSyncFetchBatchSize {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("ids must not exceed %d entries per batch", maxSyncFetchBatchSize))
			return
		}

		// Validate each ID as canonical UUIDv7 and check for duplicates.
		seen := make(map[string]bool, len(req.IDs))
		for _, id := range req.IDs {
			u, err := uuid.Parse(id)
			if err != nil || u.Version() != 7 || u.String() != id {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("id %q is not a valid canonical UUIDv7", id))
				return
			}
			if seen[id] {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("duplicate id %q in request", id))
				return
			}
			seen[id] = true
		}

		// Fetch the messages. The store returns an error listing missing IDs.
		// When retention is enabled, an expired ID is reported as "not found"
		// (defense in depth: even if the inventory advertised it, the fetch
		// would not return it, so the peer would not re-insert / resurrect
		// it). The threshold is computed from the current clock (not a value
		// captured at handler registration) so a long-running replica
		// reflects time progression. When retention is disabled (the
		// threshold is the zero time), this is identical to GetMessagesByIDs.
		threshold := store.ExpirationThreshold(retentionTTL, now())
		msgs, err := s.GetMessagesByIDsWithExpiration(r.Context(), req.IDs, threshold)
		if err != nil {
			// A non-nil error means one or more requested IDs are absent or
			// expired. Convey the missing IDs in a structured 404 response
			// ("missing_ids" field, request order) so the client can validate
			// them against the original request instead of parsing a
			// human-readable error string. The error is guaranteed to be a
			// *store.missingIDsError (GetMessagesByIDsWithExpiration returns
			// no other error for this path); a type assertion failure is
			// impossible but guarded against defensively.
			var missingErr *store.MissingIDsError
			if errors.As(err, &missingErr) {
				missing := missingErr.MissingIDs()
				if missing == nil {
					missing = []string{}
				}
				writePeerJSON(w, http.StatusNotFound, struct {
					Error      string   `json:"error,omitempty"`
					MissingIDs []string `json:"missing_ids"`
				}{Error: err.Error(), MissingIDs: missing})
				return
			}
			writePeerJSONError(w, http.StatusInternalServerError, "internal error resolving requested message IDs")
			return
		}

		// Build the response.
		wireMsgs := make([]SyncMessageWire, len(msgs))
		for i, m := range msgs {
			wireMsgs[i] = SyncMessageWire{
				ID:        m.ID,
				Body:      m.Body,
				Origin:    m.Origin,
				CreatedAt: m.CreatedAt.UTC().Format(time.RFC3339Nano),
			}
		}
		respBytes, err := json.Marshal(fetchMessagesResponse{Messages: wireMsgs})
		if err != nil {
			writePeerJSONError(w, http.StatusInternalServerError, "failed to encode sync response")
			return
		}
		// Bound server response generation: a valid batch (bounded ID count
		// and per-field length) must serialize within the client's response
		// bound. A response that would exceed it is an explicit error rather
		// than a truncated or uncontrolled allocation. This guards against a
		// legacy or malformed oversized record that slipped past the field
		// bounds (e.g. a body stored before the origin bound existed).
		if len(respBytes) > maxSyncResponseBodyBytes {
			writePeerJSONError(w, http.StatusInternalServerError, fmt.Sprintf("sync response exceeds maximum of %d bytes", maxSyncResponseBodyBytes))
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		// The client may have disconnected; no useful recovery for a write error.
		_, _ = w.Write(respBytes)
	}
}

// newSyncInventoryHandlerWithAdmission is the lifecycle-aware variant of
// newSyncInventoryHandler. It calls preDataAdmission immediately before
// reading from SQLite (the data-serving boundary). If the admission check
// rejects, the request is rejected and no data is served.
//
// The inventory endpoint (GET /internal/sync/ids) has no request-body I/O,
// so the gap between the initial admission check and the store read is
// small. However, the recheck still provides a precise linearization
// boundary: a concurrent revocation that happens before the recheck is
// observed and the request is rejected.
//
// retentionTTL and now are used to compute the expiration threshold
// dynamically at each request (after the admission check passes), so a
// long-running replica does not advertise messages that have since expired.
func newSyncInventoryHandlerWithAdmission(s *store.Store, preDataAdmission func() (int, string), retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()

		// Parse and validate the limit parameter.
		limit := 128
		if v := q.Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > maxSyncPageSize {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("limit must be an integer between 1 and %d", maxSyncPageSize))
				return
			}
			limit = n
		}

		// Parse and validate the after (cursor) parameter.
		after := ""
		if v := q.Get("after"); v != "" {
			u, err := uuid.Parse(v)
			if err != nil || u.Version() != 7 || u.String() != v {
				writePeerJSONError(w, http.StatusBadRequest, "after must be a valid canonical UUIDv7 (lowercase, hyphenated)")
				return
			}
			after = v
		}

		// Pre-data-serving admission boundary: re-check immediately before
		// reading from SQLite. If authorization was revoked or the epoch
		// changed since the initial check, reject the request.
		if preDataAdmission != nil {
			if status, reason := preDataAdmission(); status != 0 {
				writePeerJSONError(w, status, reason)
				return
			}
		}

		// Exclude expired messages from the inventory (identical to
		// ListIDsAfter when retention is disabled). The threshold is computed
		// from the current clock (not a value captured at handler
		// registration) so a long-running replica reflects time progression.
		threshold := store.ExpirationThreshold(retentionTTL, now())
		page, err := s.ListIDsAfterWithExpiration(r.Context(), after, limit, threshold)
		if err != nil {
			writePeerJSONError(w, http.StatusInternalServerError, "failed to list message IDs")
			return
		}

		resp := InventoryPageResponse{
			IDs:        page.IDs,
			NextCursor: page.NextCursor,
			HasMore:    page.HasMore,
		}
		if page.IDs == nil {
			resp.IDs = []string{}
		}
		writePeerJSON(w, http.StatusOK, resp)
	}
}

// newSyncFetchHandlerWithAdmission is the lifecycle-aware variant of
// newSyncFetchHandler. It calls preDataAdmission immediately before
// reading from SQLite (the data-serving boundary). If the admission check
// rejects, the request is rejected and no data is served.
//
// The fetch endpoint (POST /internal/sync/messages) has request-body I/O
// (JSON decoding of the IDs array). The gap between the initial admission
// check and the store read spans this body parsing. The preDataAdmission
// callback closes this gap: if authorization is revoked or the epoch
// changes during body parsing, the request is rejected before any data is
// served.
//
// retentionTTL and now are used to compute the expiration threshold
// dynamically at each request (after the admission check passes), so a
// long-running replica does not return messages that have since expired.
func newSyncFetchHandlerWithAdmission(s *store.Store, preDataAdmission func() (int, string), retentionTTL time.Duration, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Reject oversized bodies before reading.
		if r.ContentLength > maxSyncRequestBodyBytes {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxSyncRequestBodyBytes)

		// Validate Content-Type.
		if ct := r.Header.Get("Content-Type"); ct != "" && !isJSONContentType(ct) {
			writePeerJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}

		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()

		var req fetchMessagesRequest
		if err := dec.Decode(&req); err != nil {
			var typeErr *json.UnmarshalTypeError
			if errors.As(err, &typeErr) {
				writePeerJSONError(w, http.StatusBadRequest, "invalid request: ids field has wrong type")
				return
			}
			if errors.Is(err, io.EOF) {
				writePeerJSONError(w, http.StatusBadRequest, "invalid request: empty body")
				return
			}
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
			return
		}

		// Reject multiple JSON values.
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			if err != nil {
				var maxErr *http.MaxBytesError
				if errors.As(err, &maxErr) {
					writePeerJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
					return
				}
			}
			writePeerJSONError(w, http.StatusBadRequest, "invalid JSON: multiple values in request body")
			return
		}

		// Validate the ID count.
		if len(req.IDs) == 0 {
			writePeerJSONError(w, http.StatusBadRequest, "ids must contain at least one entry")
			return
		}
		if len(req.IDs) > maxSyncFetchBatchSize {
			writePeerJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("ids must not exceed %d entries per batch", maxSyncFetchBatchSize))
			return
		}

		// Validate each ID as canonical UUIDv7 and check for duplicates.
		seen := make(map[string]bool, len(req.IDs))
		for _, id := range req.IDs {
			u, err := uuid.Parse(id)
			if err != nil || u.Version() != 7 || u.String() != id {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("id %q is not a valid canonical UUIDv7", id))
				return
			}
			if seen[id] {
				writePeerJSONError(w, http.StatusBadRequest, fmt.Sprintf("duplicate id %q in request", id))
				return
			}
			seen[id] = true
		}

		// Pre-data-serving admission boundary: re-check immediately before
		// reading from SQLite. If authorization was revoked or the epoch
		// changed during request-body parsing, reject the request.
		if preDataAdmission != nil {
			if status, reason := preDataAdmission(); status != 0 {
				writePeerJSONError(w, status, reason)
				return
			}
		}

		// Fetch the messages. The store returns an error listing missing IDs.
		// When retention is enabled, an expired ID is reported as "not found"
		// (defense in depth). The threshold is computed from the current
		// clock (not a value captured at handler registration) so a
		// long-running replica reflects time progression. Identical to
		// GetMessagesByIDs when retention is disabled.
		threshold := store.ExpirationThreshold(retentionTTL, now())
		msgs, err := s.GetMessagesByIDsWithExpiration(r.Context(), req.IDs, threshold)
		if err != nil {
			writePeerJSONError(w, http.StatusNotFound, err.Error())
			return
		}

		// Build the response.
		wireMsgs := make([]SyncMessageWire, len(msgs))
		for i, m := range msgs {
			wireMsgs[i] = SyncMessageWire{
				ID:        m.ID,
				Body:      m.Body,
				Origin:    m.Origin,
				CreatedAt: m.CreatedAt.UTC().Format(time.RFC3339Nano),
			}
		}
		respBytes, err := json.Marshal(fetchMessagesResponse{Messages: wireMsgs})
		if err != nil {
			writePeerJSONError(w, http.StatusInternalServerError, "failed to encode sync response")
			return
		}
		if len(respBytes) > maxSyncResponseBodyBytes {
			writePeerJSONError(w, http.StatusInternalServerError, fmt.Sprintf("sync response exceeds maximum of %d bytes", maxSyncResponseBodyBytes))
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}
}
