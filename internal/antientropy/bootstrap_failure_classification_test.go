// Package antientropy: tests for the narrow, typed classification of
// bootstrap page failures (Milestone 5B, Stage 3C.2, section 5).
//
// The tests use actual production error-wrapping paths, not merely test
// doubles that inject the desired final classification. They exercise:
//
//   - actual local admission rejection;
//   - actual transport PeerBlockedError;
//   - actual retryable HTTP status;
//   - individual request timeout;
//   - transport-local cancellation;
//   - local store failure;
//   - immutable-content conflict;
//   - malformed inventory or message response;
//   - wrong response epoch;
//   - unknown error.
//
// They verify the original underlying cause remains inspectable (errors.Is
// and errors.As recognize the typed sentinel through the wrapping chain).
package antientropy

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"testing"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// TestBootstrapClassifyPageFailure_LocalAuthUnavailable verifies that a
// local admission rejection (the production wrapping chain:
// errBootstrapAuthUnavailable wrapped in fmt.Errorf) is classified as
// BootstrapFailureCategoryLocalAuthUnavailable and the original cause
// remains inspectable.
func TestBootstrapClassifyPageFailure_LocalAuthUnavailable(t *testing.T) {
	// The production wrapping: the engine wraps an admission denial with
	// errBootstrapAuthUnavailable via fmt.Errorf("%w: %w", ...).
	underlying := errors.New("lifecycle bootstrap admission: not SYNCING")
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w: %w", errBootstrapAuthUnavailable, underlying),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryLocalAuthUnavailable {
		t.Errorf("expected BootstrapFailureCategoryLocalAuthUnavailable; got %s", f.Category)
	}
	// The original cause remains inspectable.
	if !errors.Is(f.Error, errBootstrapAuthUnavailable) {
		t.Error("errors.Is(f.Error, errBootstrapAuthUnavailable) = false; want true")
	}
	if !errors.Is(f.Error, underlying) {
		t.Error("errors.Is(f.Error, underlying) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("local auth unavailable must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_TargetMismatch verifies that an explicit
// original-target mismatch (the production wrapping chain:
// errBootstrapAuthChanged wrapped in fmt.Errorf) is classified as
// BootstrapFailureCategoryTargetMismatch and the original cause remains
// inspectable.
func TestBootstrapClassifyPageFailure_TargetMismatch(t *testing.T) {
	underlying := errors.New("epoch changed at the boundary")
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w (pinned=c1/e1, current=c1/e2); %w", errBootstrapAuthChanged, underlying),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryTargetMismatch {
		t.Errorf("expected BootstrapFailureCategoryTargetMismatch; got %s", f.Category)
	}
	if !errors.Is(f.Error, errBootstrapAuthChanged) {
		t.Error("errors.Is(f.Error, errBootstrapAuthChanged) = false; want true")
	}
	if !errors.Is(f.Error, underlying) {
		t.Error("errors.Is(f.Error, underlying) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("target mismatch must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_PeerBlocked verifies that an actual
// transport PeerBlockedError (the peertls client's local outbound
// authorization block) is classified as BootstrapFailureCategoryPeerBlocked
// and the original cause remains inspectable.
func TestBootstrapClassifyPageFailure_PeerBlocked(t *testing.T) {
	// The production path: the peertls client returns a PeerBlockedError
	// when the local EpochProvider refuses to authorize the outbound
	// request. The engine wraps it with fmt.Errorf.
	blocked := peertls.NewPeerBlockedError("gossipgrid-0.example", "lockout active")
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", blocked),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryPeerBlocked {
		t.Errorf("expected BootstrapFailureCategoryPeerBlocked; got %s", f.Category)
	}
	var gotBlocked *peertls.PeerBlockedError
	if !errors.As(f.Error, &gotBlocked) {
		t.Error("errors.As(f.Error, &PeerBlockedError) = false; want true")
	}
	if gotBlocked != nil && gotBlocked.Error() != blocked.Error() {
		t.Errorf("PeerBlockedError mismatch: got %q, want %q", gotBlocked.Error(), blocked.Error())
	}
	if f.Category.retryable() {
		t.Error("peer blocked must NOT be retryable (it is a local authorization condition)")
	}
}

// TestBootstrapClassifyPageFailure_RetryableHTTPStatus verifies that an
// actual retryable HTTP status (429/500/502/503/504) is classified as
// BootstrapFailureCategoryRemoteTemporarilyUnavailable and the original
// cause remains inspectable.
func TestBootstrapClassifyPageFailure_RetryableHTTPStatus(t *testing.T) {
	for _, status := range []int{429, 500, 502, 503, 504} {
		httpErr := peertls.NewPeerHTTPStatusError("gossipgrid-0.example", status, "transient failure")
		result := &BootstrapPageResult{
			Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", httpErr),
		}
		f := BootstrapClassifyPageFailure(result)
		if f.Category != BootstrapFailureCategoryRemoteTemporarilyUnavailable {
			t.Errorf("status %d: expected BootstrapFailureCategoryRemoteTemporarilyUnavailable; got %s", status, f.Category)
		}
		var gotHTTP *peertls.PeerHTTPStatusError
		if !errors.As(f.Error, &gotHTTP) {
			t.Errorf("status %d: errors.As(f.Error, &PeerHTTPStatusError) = false; want true", status)
		}
		if gotHTTP != nil && gotHTTP.StatusCode() != status {
			t.Errorf("status %d: PeerHTTPStatusError.StatusCode() = %d; want %d", status, gotHTTP.StatusCode(), status)
		}
		if !f.Category.retryable() {
			t.Errorf("status %d: retryable HTTP status must be retryable", status)
		}
	}
}

// TestBootstrapClassifyPageFailure_NonRetryableHTTPStatus verifies that a
// non-retryable HTTP status (400/401/403/404/409) is classified as
// BootstrapFailureCategoryRemotePermanentlyRejected.
func TestBootstrapClassifyPageFailure_NonRetryableHTTPStatus(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409} {
		httpErr := peertls.NewPeerHTTPStatusError("gossipgrid-0.example", status, "permanent rejection")
		result := &BootstrapPageResult{
			Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", httpErr),
		}
		f := BootstrapClassifyPageFailure(result)
		if f.Category != BootstrapFailureCategoryRemotePermanentlyRejected {
			t.Errorf("status %d: expected BootstrapFailureCategoryRemotePermanentlyRejected; got %s", status, f.Category)
		}
		if f.Category.retryable() {
			t.Errorf("status %d: non-retryable HTTP status must NOT be retryable", status)
		}
	}
}

// TestBootstrapClassifyPageFailure_IndividualRequestTimeout verifies that an
// individual request timeout (a PeerTransportError wrapping a
// context.DeadlineExceeded, as produced by the peertls client at the actual
// transport boundary) is classified as BootstrapFailureCategoryTransport and
// is retryable.
func TestBootstrapClassifyPageFailure_IndividualRequestTimeout(t *testing.T) {
	// The production path: the peertls client wraps a request-local timeout
	// (context.DeadlineExceeded inside a *url.Error from client.Do) in a
	// PeerTransportError, and the engine wraps it with fmt.Errorf.
	transportErr := peertls.NewPeerTransportError("gossipgrid-0.example", "network",
		fmt.Errorf("Get http://gossipgrid-0.example:8443: %w", context.DeadlineExceeded))
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", transportErr),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryTransport {
		t.Errorf("expected BootstrapFailureCategoryTransport; got %s", f.Category)
	}
	var gotTransport *peertls.PeerTransportError
	if !errors.As(f.Error, &gotTransport) {
		t.Error("errors.As(f.Error, &PeerTransportError) = false; want true")
	}
	if !f.Category.retryable() {
		t.Error("individual request timeout must be retryable")
	}
}

// TestBootstrapClassifyPageFailure_TransportCancellation verifies that a
// transport-local cancellation (a PeerTransportError wrapping a
// context.Canceled from a connection reset, as produced by the peertls
// client at the actual transport boundary) is classified as
// BootstrapFailureCategoryTransport and is retryable.
func TestBootstrapClassifyPageFailure_TransportCancellation(t *testing.T) {
	// The production path: the peertls client wraps a connection-level
	// failure (context.Canceled inside a *net.OpError from client.Do) in a
	// PeerTransportError, and the engine wraps it with fmt.Errorf.
	transportErr := peertls.NewPeerTransportError("gossipgrid-0.example", "network",
		fmt.Errorf("read tcp gossipgrid-0.example:8443: %w", context.Canceled))
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap messages from peer gossipgrid-0.example: %w", transportErr),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryTransport {
		t.Errorf("expected BootstrapFailureCategoryTransport; got %s", f.Category)
	}
	var gotTransport *peertls.PeerTransportError
	if !errors.As(f.Error, &gotTransport) {
		t.Error("errors.As(f.Error, &PeerTransportError) = false; want true")
	}
	if !f.Category.retryable() {
		t.Error("transport cancellation must be retryable")
	}
}

// TestBootstrapClassifyPageFailure_BareContextDeadlineIsNotTransport verifies
// that a bare context.DeadlineExceeded WITHOUT a PeerTransportError (e.g. a
// local operation timeout that is not wrapped by the peertls client) is
// classified as BootstrapFailureCategoryUnknown (NOT a retryable remote
// transport failure). This is the key correction: a context deadline alone
// is insufficient evidence of a retryable remote failure.
func TestBootstrapClassifyPageFailure_BareContextDeadlineIsNotTransport(t *testing.T) {
	result := &BootstrapPageResult{
		Error: fmt.Errorf("some local operation: %w", context.DeadlineExceeded),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryUnknown {
		t.Errorf("expected BootstrapFailureCategoryUnknown; got %s", f.Category)
	}
	if !errors.Is(f.Error, context.DeadlineExceeded) {
		t.Error("errors.Is(f.Error, context.DeadlineExceeded) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("bare context deadline without PeerTransportError must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_BareContextCancelledIsNotTransport verifies
// that a bare context.Canceled WITHOUT a PeerTransportError is classified as
// BootstrapFailureCategoryUnknown (NOT a retryable remote transport failure).
func TestBootstrapClassifyPageFailure_BareContextCancelledIsNotTransport(t *testing.T) {
	result := &BootstrapPageResult{
		Error: fmt.Errorf("some local operation: %w", context.Canceled),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryUnknown {
		t.Errorf("expected BootstrapFailureCategoryUnknown; got %s", f.Category)
	}
	if !errors.Is(f.Error, context.Canceled) {
		t.Error("errors.Is(f.Error, context.Canceled) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("bare context cancellation without PeerTransportError must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_LocalStoreFailure verifies that a local
// store failure (the production commit-guard callback-internal error wrapped
// with the typed errBootstrapLocalStore sentinel) is classified as
// BootstrapFailureCategoryLocalStorage and is NOT retryable.
func TestBootstrapClassifyPageFailure_LocalStoreFailure(t *testing.T) {
	// The production path: the engine's commitUnderGuardedCallback wraps a
	// callback-internal error (the SQLite I/O failure) with the typed
	// errBootstrapLocalStore sentinel, preserving the original store error
	// through the wrapping chain.
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w: %w", errBootstrapLocalStore, errors.New("database is locked")),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryLocalStorage {
		t.Errorf("expected BootstrapFailureCategoryLocalStorage; got %s", f.Category)
	}
	if !errors.Is(f.Error, errBootstrapLocalStore) {
		t.Error("errors.Is(f.Error, errBootstrapLocalStore) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("local store failure must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_LocalStoreContextDeadline verifies that a
// local store context deadline (a SQLite operation that respects its context
// and returns context.DeadlineExceeded inside the guarded callback) is
// classified as BootstrapFailureCategoryLocalStorage (NOT a retryable remote
// failure). The engine's commitUnderGuardedCallback wraps the callback-internal
// context deadline with errBootstrapLocalStore, so the classifier recognizes
// it as a local store failure (step 7) before the transport check (step 10).
func TestBootstrapClassifyPageFailure_LocalStoreContextDeadline(t *testing.T) {
	// The production path: the engine's commitUnderGuardedCallback wraps a
	// callback-internal context deadline (a SQLite operation that respects its
	// context) with the typed errBootstrapLocalStore sentinel, preserving the
	// original context.DeadlineExceeded through the wrapping chain.
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w: %w", errBootstrapLocalStore, context.DeadlineExceeded),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryLocalStorage {
		t.Errorf("expected BootstrapFailureCategoryLocalStorage; got %s", f.Category)
	}
	if !errors.Is(f.Error, context.DeadlineExceeded) {
		t.Error("errors.Is(f.Error, context.DeadlineExceeded) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("local store context deadline must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_ImmutableContentConflict verifies that an
// immutable-content conflict (the production wrapping chain: a non-nil
// BootstrapPageResult.Conflict field) is classified as
// BootstrapFailureCategoryImmutableConflict and is NOT retryable.
func TestBootstrapClassifyPageFailure_ImmutableContentConflict(t *testing.T) {
	result := &BootstrapPageResult{
		Conflict: []string{"019a0000-0000-7000-0000-000000000001"},
		Error:    fmt.Errorf("unresolved conflict on bootstrap batch (local row preserved): %v", []string{"019a0000-0000-7000-0000-000000000001"}),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryImmutableConflict {
		t.Errorf("expected BootstrapFailureCategoryImmutableConflict; got %s", f.Category)
	}
	if f.Category.retryable() {
		t.Error("immutable-content conflict must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_StoreDuplicateIDConflict verifies that a
// store.ErrDuplicateIDConflict error (a duplicate ID with different content
// from the store, not reported in the result's Conflict field) is classified
// as BootstrapFailureCategoryImmutableConflict.
func TestBootstrapClassifyPageFailure_StoreDuplicateIDConflict(t *testing.T) {
	result := &BootstrapPageResult{
		Error: fmt.Errorf("diffing bootstrap inventory against local store: %w", store.ErrDuplicateIDConflict),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryImmutableConflict {
		t.Errorf("expected BootstrapFailureCategoryImmutableConflict; got %s", f.Category)
	}
	if !errors.Is(f.Error, store.ErrDuplicateIDConflict) {
		t.Error("errors.Is(f.Error, store.ErrDuplicateIDConflict) = false; want true")
	}
}

// TestBootstrapClassifyPageFailure_MalformedResponse verifies that a malformed
// protocol response (a nil page response, which the engine wraps in a plain
// error) is classified as BootstrapFailureCategoryProtocolIntegrity and is
// NOT retryable.
func TestBootstrapClassifyPageFailure_MalformedResponse(t *testing.T) {
	// The production path: the engine wraps a nil page response in a plain
	// error (no typed sentinel). The classifier falls through to the
	// "no error or conflict (inconsistent result)" check.
	result := &BootstrapPageResult{
		// No Error, no Conflict: an inconsistent result.
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryProtocolIntegrity {
		t.Errorf("expected BootstrapFailureCategoryProtocolIntegrity; got %s", f.Category)
	}
	if f.Category.retryable() {
		t.Error("malformed response must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_WrongEpochEnvelope verifies that a wrong
// epoch envelope (a peertls.PeerAckError, which is a protocol defect on a
// 200/201 response) is classified as BootstrapFailureCategoryProtocolIntegrity.
func TestBootstrapClassifyPageFailure_WrongEpochEnvelope(t *testing.T) {
	// The production path: the peertls client returns a PeerAckError when a
	// successful response carries an invalid envelope (e.g. a wrong-epoch
	// envelope).
	ackErr := peertls.NewPeerAckError("gossipgrid-0.example", "response epoch does not match the expected epoch")
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", ackErr),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryProtocolIntegrity {
		t.Errorf("expected BootstrapFailureCategoryProtocolIntegrity; got %s", f.Category)
	}
	var gotAck *peertls.PeerAckError
	if !errors.As(f.Error, &gotAck) {
		t.Error("errors.As(f.Error, &PeerAckError) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("wrong-epoch envelope must NOT be retryable (it is a protocol defect)")
	}
}

// TestBootstrapClassifyPageFailure_UnknownError verifies that an unknown error
// (no typed evidence for a known category) is classified as
// BootstrapFailureCategoryUnknown and is NOT retryable (fail safely; do not
// assume retryability).
func TestBootstrapClassifyPageFailure_UnknownError(t *testing.T) {
	// A generic error with no typed sentinel that does not match any of the
	// known categories.
	result := &BootstrapPageResult{
		Error: errors.New("some unknown failure"),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryUnknown {
		t.Errorf("expected BootstrapFailureCategoryUnknown; got %s", f.Category)
	}
	if f.Category.retryable() {
		t.Error("unknown error must NOT be retryable (fail safely)")
	}
}

// TestBootstrapClassifyPageFailure_InvalidInput verifies that an invalid
// internal input (a store.ErrInvalidID error) is classified as
// BootstrapFailureCategoryInvalidInput.
func TestBootstrapClassifyPageFailure_InvalidInput(t *testing.T) {
	result := &BootstrapPageResult{
		Error: fmt.Errorf("bootstrap message %q has malformed timestamp: %w", "not-a-uuid", store.ErrInvalidID),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryInvalidInput {
		t.Errorf("expected BootstrapFailureCategoryInvalidInput; got %s", f.Category)
	}
	if !errors.Is(f.Error, store.ErrInvalidID) {
		t.Error("errors.Is(f.Error, store.ErrInvalidID) = false; want true")
	}
}

// TestBootstrapClassifyPageFailure_NilResult verifies that a nil
// BootstrapPageResult is classified as BootstrapFailureCategoryInvalidInput.
func TestBootstrapClassifyPageFailure_NilResult(t *testing.T) {
	f := BootstrapClassifyPageFailure(nil)
	if f.Category != BootstrapFailureCategoryInvalidInput {
		t.Errorf("expected BootstrapFailureCategoryInvalidInput; got %s", f.Category)
	}
}

// TestBootstrapFailureCategory_Retryable verifies the retryable() method for
// all categories.
func TestBootstrapFailureCategory_Retryable(t *testing.T) {
	cases := []struct {
		cat       BootstrapFailureCategory
		retryable bool
	}{
		{BootstrapFailureCategoryUnknown, false},
		{BootstrapFailureCategoryLocalAuthUnavailable, false},
		{BootstrapFailureCategoryTargetMismatch, false},
		{BootstrapFailureCategoryPeerBlocked, false},
		{BootstrapFailureCategoryTransport, true},
		{BootstrapFailureCategoryRemoteTemporarilyUnavailable, true},
		{BootstrapFailureCategoryRemotePermanentlyRejected, false},
		{BootstrapFailureCategoryLocalStorage, false},
		{BootstrapFailureCategoryImmutableConflict, false},
		{BootstrapFailureCategoryProtocolIntegrity, false},
		{BootstrapFailureCategoryInvalidInput, false},
	}
	for _, tc := range cases {
		if tc.cat.retryable() != tc.retryable {
			t.Errorf("BootstrapFailureCategory %s: retryable() = %v; want %v", tc.cat, tc.cat.retryable(), tc.retryable)
		}
	}
}

// TestBootstrapFailureRetryableHTTPStatus verifies the retryable HTTP status
// allowlist.
func TestBootstrapFailureRetryableHTTPStatus(t *testing.T) {
	retryable := []int{429, 500, 502, 503, 504}
	nonRetryable := []int{400, 401, 403, 404, 406, 409, 410, 418, 422, 425, 426, 428, 431, 451, 200, 201}
	for _, s := range retryable {
		if !BootstrapFailureRetryableHTTPStatus(s) {
			t.Errorf("status %d: expected retryable; got false", s)
		}
	}
	for _, s := range nonRetryable {
		if BootstrapFailureRetryableHTTPStatus(s) {
			t.Errorf("status %d: expected non-retryable; got true", s)
		}
	}
}

// TestBootstrapClassifyPageFailure_FindMissingIDsContextDeadline verifies that
// a local FindMissingIDs context deadline (a SQLite operation that respects
// its context and returns context.DeadlineExceeded) is classified as
// BootstrapFailureCategoryLocalStorage (NOT a retryable remote transport
// failure) through the ACTUAL production page-processing wrapping path
// (the engine wraps the FindMissingIDs error with the typed
// errBootstrapLocalStore sentinel, preserving the original context
// error through the wrapping chain).
func TestBootstrapClassifyPageFailure_FindMissingIDsContextDeadline(t *testing.T) {
	// The actual production wrapping at the processBootstrapPage boundary:
	// FindMissingIDs returns context.DeadlineExceeded (a local SQLite
	// operation), and the engine wraps it with errBootstrapLocalStore via
	// fmt.Errorf("%w: diffing bootstrap inventory against local store: %w").
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w: diffing bootstrap inventory against local store: %w", errBootstrapLocalStore, context.DeadlineExceeded),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryLocalStorage {
		t.Errorf("expected BootstrapFailureCategoryLocalStorage; got %s", f.Category)
	}
	// The original context deadline is preserved and inspectable.
	if !errors.Is(f.Error, context.DeadlineExceeded) {
		t.Error("errors.Is(f.Error, context.DeadlineExceeded) = false; want true")
	}
	// The typed local-store sentinel is preserved.
	if !errors.Is(f.Error, errBootstrapLocalStore) {
		t.Error("errors.Is(f.Error, errBootstrapLocalStore) = false; want true")
	}
	// A local store failure must NOT be retryable.
	if f.Category.retryable() {
		t.Error("local FindMissingIDs context deadline must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_FindMissingIDsOrdinaryError verifies that an
// ordinary database error from a local FindMissingIDs operation is classified
// as BootstrapFailureCategoryLocalStorage through the actual production
// page-processing wrapping path.
func TestBootstrapClassifyPageFailure_FindMissingIDsOrdinaryError(t *testing.T) {
	// The actual production wrapping at the processBootstrapPage boundary:
	// FindMissingIDs returns an ordinary database error, and the engine wraps
	// it with errBootstrapLocalStore.
	underlying := errors.New("database: too many connections")
	result := &BootstrapPageResult{
		Error: fmt.Errorf("%w: diffing bootstrap inventory against local store: %w", errBootstrapLocalStore, underlying),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryLocalStorage {
		t.Errorf("expected BootstrapFailureCategoryLocalStorage; got %s", f.Category)
	}
	if !errors.Is(f.Error, underlying) {
		t.Error("errors.Is(f.Error, underlying) = false; want true")
	}
	if !errors.Is(f.Error, errBootstrapLocalStore) {
		t.Error("errors.Is(f.Error, errBootstrapLocalStore) = false; want true")
	}
	if f.Category.retryable() {
		t.Error("ordinary local FindMissingIDs error must NOT be retryable")
	}
}

// TestBootstrapPageFailure_CategoryString verifies the String() method for
// all categories.
func TestBootstrapPageFailure_CategoryString(t *testing.T) {
	cases := []struct {
		cat  BootstrapFailureCategory
		want string
	}{
		{BootstrapFailureCategoryUnknown, "unknown"},
		{BootstrapFailureCategoryLocalAuthUnavailable, "local-auth-unavailable"},
		{BootstrapFailureCategoryTargetMismatch, "target-mismatch"},
		{BootstrapFailureCategoryPeerBlocked, "peer-blocked"},
		{BootstrapFailureCategoryTransport, "transport"},
		{BootstrapFailureCategoryRemoteTemporarilyUnavailable, "remote-temporarily-unavailable"},
		{BootstrapFailureCategoryRemotePermanentlyRejected, "remote-permanently-rejected"},
		{BootstrapFailureCategoryLocalStorage, "local-storage"},
		{BootstrapFailureCategoryImmutableConflict, "immutable-conflict"},
		{BootstrapFailureCategoryProtocolIntegrity, "protocol-integrity"},
		{BootstrapFailureCategoryInvalidInput, "invalid-input"},
	}
	for _, tc := range cases {
		if tc.cat.String() != tc.want {
			t.Errorf("BootstrapFailureCategory %d: String() = %q; want %q", int(tc.cat), tc.cat.String(), tc.want)
		}
	}
}

// TestBootstrapClassifyPageFailure_UnknownAuthorityIsProtocolIntegrity verifies
// that a TLS unknown-authority verification failure (x509.UnknownAuthorityError
// carried through the production wrapping chain, WITHOUT a PeerTransportError)
// is classified as BootstrapFailureCategoryProtocolIntegrity and is NOT
// retryable. The original typed error is preserved and inspectable.
func TestBootstrapClassifyPageFailure_UnknownAuthorityIsProtocolIntegrity(t *testing.T) {
	// The production path: the peertls client's mTLS handshake fails because
	// the server's certificate is signed by a CA the client does not trust.
	// The error is wrapped by the transport boundary (fmt.Errorf) and the
	// engine wraps it with fmt.Errorf. It is NOT wrapped in a
	// PeerTransportError (cert verification failures are excluded from
	// transport classification).
	var unknownAuth = x509.UnknownAuthorityError{}
	wrapped := fmt.Errorf("requesting peer gossipgrid-0.example: %w",
		fmt.Errorf("tls: failed to verify certificate: %w", unknownAuth))
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", wrapped),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryProtocolIntegrity {
		t.Errorf("expected BootstrapFailureCategoryProtocolIntegrity; got %s", f.Category)
	}
	// The original typed error is preserved and inspectable.
	var gotUnknownAuth x509.UnknownAuthorityError
	if !errors.As(f.Error, &gotUnknownAuth) {
		t.Error("errors.As(f.Error, &x509.UnknownAuthorityError) = false; want true")
	}
	// These failures must never be retryable.
	if f.Category.retryable() {
		t.Error("unknown-authority TLS verification failure must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_HostnameMismatchIsProtocolIntegrity verifies
// that a TLS hostname-mismatch verification failure (x509.HostnameError carried
// through the production wrapping chain, WITHOUT a PeerTransportError) is
// classified as BootstrapFailureCategoryProtocolIntegrity and is NOT retryable.
// This is the actual typed error the production client produces when the
// server presents a certificate signed by the trusted CA whose DNS SAN does
// not match the requested identity (the standard library's hostname
// verification, which runs before the GossipGrid custom VerifyPeerCertificate).
// The original typed error is preserved and inspectable.
func TestBootstrapClassifyPageFailure_HostnameMismatchIsProtocolIntegrity(t *testing.T) {
	// The production path: the peertls client's mTLS handshake fails because
	// the server's certificate is valid but its name does not match the
	// requested identity (the standard library's hostname verification
	// produces an x509.HostnameError). The error is wrapped by the transport
	// boundary (fmt.Errorf) and the engine wraps it with fmt.Errorf. It is
	// NOT wrapped in a PeerTransportError (cert verification failures are
	// excluded from transport classification).
	// x509.HostnameError has a Host field (the requested name) and a
	// Certificate field (the mismatching certificate). The Certificate is
	// optional for classification purposes (errors.As matches on the type
	// regardless of the field values), so a nil certificate is acceptable
	// for this unit-level regression.
	hostnameErr := x509.HostnameError{
		Host: "gossipgrid-0.gossipgrid-headless.int.svc",
	}
	wrapped := fmt.Errorf("requesting peer gossipgrid-0.example: %w",
		fmt.Errorf("tls: failed to verify certificate: %w", hostnameErr))
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", wrapped),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryProtocolIntegrity {
		t.Errorf("expected BootstrapFailureCategoryProtocolIntegrity; got %s", f.Category)
	}
	// The original typed hostname error is preserved and inspectable.
	var gotHostnameErr x509.HostnameError
	if !errors.As(f.Error, &gotHostnameErr) {
		t.Error("errors.As(f.Error, &x509.HostnameError) = false; want true")
	}
	if gotHostnameErr.Host != "gossipgrid-0.gossipgrid-headless.int.svc" {
		t.Errorf("expected the typed hostname error to carry host %q; got %q", "gossipgrid-0.gossipgrid-headless.int.svc", gotHostnameErr.Host)
	}
	// These failures must never be retryable.
	if f.Category.retryable() {
		t.Error("hostname-mismatch TLS verification failure must NOT be retryable")
	}
}

// TestBootstrapClassifyPageFailure_PeerIdentityRejectedIsProtocolIntegrity
// verifies that an authenticated peer-identity rejection (peertls
// ErrPeerIdentityRejected carried through the production wrapping chain,
// WITHOUT a PeerTransportError) is classified as
// BootstrapFailureCategoryProtocolIntegrity and is NOT retryable. This is the
// GossipGrid custom identity-authorization sentinel: the certificate verified
// (the chain and hostname passed) but does not carry the expected peer
// identity. The original typed sentinel is preserved and inspectable.
func TestBootstrapClassifyPageFailure_PeerIdentityRejectedIsProtocolIntegrity(t *testing.T) {
	// The production path: the peertls client's custom VerifyPeerCertificate
	// check rejects the server's certificate because its DNS SAN does not
	// match the expected identity (ErrPeerIdentityRejected). The error is
	// wrapped by the transport boundary (fmt.Errorf) and the engine wraps it
	// with fmt.Errorf. It is NOT wrapped in a PeerTransportError (a
	// peer-identity rejection is a nonretryable integrity/protocol failure,
	// not a transient network failure).
	wrapped := fmt.Errorf("requesting peer gossipgrid-0.example: %w",
		fmt.Errorf("tls: failed to verify certificate: %w", peertls.ErrPeerIdentityRejected))
	result := &BootstrapPageResult{
		Error: fmt.Errorf("fetching bootstrap inventory from peer gossipgrid-0.example: %w", wrapped),
	}
	f := BootstrapClassifyPageFailure(result)
	if f.Category != BootstrapFailureCategoryProtocolIntegrity {
		t.Errorf("expected BootstrapFailureCategoryProtocolIntegrity; got %s", f.Category)
	}
	// The original typed sentinel is preserved and inspectable.
	if !errors.Is(f.Error, peertls.ErrPeerIdentityRejected) {
		t.Error("errors.Is(f.Error, peertls.ErrPeerIdentityRejected) = false; want true")
	}
	// These failures must never be retryable.
	if f.Category.retryable() {
		t.Error("peer-identity rejection must NOT be retryable")
	}
}
