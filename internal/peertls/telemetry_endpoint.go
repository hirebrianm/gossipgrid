package peertls

import (
	"net/http"
	"strconv"

	"gossipgrid/internal/lifecycle"
)

// Telemetry endpoint bounds (Milestone 6B Stage 2). The event page is
// bounded twice: the query limit is clamped here, and the recorder itself
// bounds reads independently (its own max read limit and ring capacity).
const (
	// defaultTelemetryEventLimit is the event page size when the request
	// carries no valid limit parameter.
	defaultTelemetryEventLimit = 50

	// maxTelemetryEventLimit is the strict maximum number of events the
	// endpoint will return in a single response. An out-of-range or
	// malformed limit falls back to the default (it is never an error:
	// the endpoint is diagnostic and bounded by construction).
	maxTelemetryEventLimit = 200

	// maxTelemetryStreamIDBytes bounds the stream_id query parameter. The
	// recorder's stream identity is 32 hex characters; the bound leaves
	// headroom for representation changes while rejecting oversized input.
	maxTelemetryStreamIDBytes = 64
)

// newTelemetryHandler returns the handler for GET /internal/telemetry
// (Milestone 6B Stage 2): the bounded, read-only native telemetry page.
//
// It is reached only after the mTLS handshake (including the identity
// authorization) has succeeded, so the caller is an authorized GossipGrid
// replica. Like GET /internal/status, it is a diagnostic endpoint: it is
// NOT fenced on lifecycle readiness (an unready replica must remain
// diagnosable) and it never exposes credentials, private keys, message
// bodies, or raw remote response data.
//
// Query parameters (all optional):
//
//   - limit: number of events (default 50, max 200; invalid values fall
//     back to the default);
//   - after_seq: incremental cursor — return retained events with Seq
//     strictly greater than the cursor;
//   - stream_id: expected stream identity — a mismatch reports the
//     stream-restarted state explicitly (a previous stream can never be
//     continued). A NON-EMPTY stream_id establishes the stream, so
//     after_seq=0 is a valid zero cursor meaning "from the beginning of
//     this stream" (including a stream observed EMPTY earlier); only a
//     request with no stream_id and no after_seq is a fresh snapshot of
//     the newest events.
//
// The response is the recorder's bounded page (telemetry.Page): it
// carries the enabled state, stream identity, retained range, the events
// themselves, explicit gap/stream-restart reporting, and the cumulative
// loss accounting. An unset or disabled recorder reports the honest
// disabled state; the endpoint never fabricates data.
func newTelemetryHandler(tel *TelemetryRef) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit := defaultTelemetryEventLimit
		if v := r.URL.Query().Get("limit"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= maxTelemetryEventLimit {
				limit = n
			}
		}
		var afterSeq uint64
		if v := r.URL.Query().Get("after_seq"); v != "" {
			if n, err := strconv.ParseUint(v, 10, 64); err == nil {
				afterSeq = n
			}
		}
		streamID := r.URL.Query().Get("stream_id")
		if len(streamID) > maxTelemetryStreamIDBytes {
			writePeerJSONError(w, http.StatusBadRequest,
				"stream_id exceeds "+strconv.Itoa(maxTelemetryStreamIDBytes)+" bytes")
			return
		}

		// A nil recorder (collection disabled) is a nil-safe read that
		// returns the honest disabled page.
		writePeerJSON(w, http.StatusOK, tel.Get().EventsAfter(streamID, afterSeq, limit))
	}
}

// newLifecycleTelemetryHandler wraps the telemetry handler for a
// lifecycle-enabled peer: like the lifecycle-aware status handler, it sets
// the response epoch-envelope headers (Lifecycle-Active plus the accepted
// cluster/epoch when metadata exists) from a single consistent
// authorization snapshot, so a lifecycle-enabled client can confirm this
// peer enforces the lifecycle/epoch protocol via the shared diagnostic
// envelope validation. The snapshot is taken at request time; the envelope
// is diagnostic metadata only and never gates the telemetry read (the read
// stays available to authenticated peers even when the replica is unready).
func newLifecycleTelemetryHandler(ctrl *lifecycle.Controller, tel *TelemetryRef) http.HandlerFunc {
	inner := newTelemetryHandler(tel)
	return func(w http.ResponseWriter, r *http.Request) {
		snap := ctrl.Authorization()
		setResponseEpochEnvelope(w, snap)
		inner(w, r)
	}
}
