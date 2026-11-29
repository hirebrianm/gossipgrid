// Package antientropy: narrow, typed classification of bootstrap page
// failures (Milestone 5B, Stage 3C.2, section 5).
//
// A failed BootstrapPageResult carries the underlying failure in
// BootstrapPageResult.Error. Stage 3C.1 reports all of them as a single
// OutcomePageFailed so that the Stage 3C.2 coordinator can decide without
// parsing error strings:
//
//   - Local authorization unavailable.
//   - Original target mismatch (explicit, non-transient).
//   - Retryable remote transport failure (a typed PeerTransportError from
//     the peertls client: dial, DNS, connection reset, request-local
//     timeout — NOT a bare context cancellation or deadline without
//     established remote-operation origin).
//   - Remote source temporarily unavailable (retryable HTTP 429/500/502/503/504).
//   - Local storage failure (SQLite I/O, connection failure).
//   - Immutable-content conflict.
//   - Protocol or integrity failure (malformed envelope, malformed page
//     contents, wrong-epoch envelope, unexpected authenticated identity,
//     TLS certificate verification failure).
//   - Invalid internal input (malformed timestamp, nil response, or a
//     page consistency violation detected by the sweep).
//   - Unknown failure (no typed evidence for a known category, including
//     a bare context cancellation or deadline without PeerTransportError).
//
// The classifier operates on the actual production wrapping chain (errors.Is
// and errors.As; never error-message parsing). It does NOT introduce a
// generic classification framework — it is a narrow mapping from the typed
// error chain of a single failed BootstrapPageResult to a small typed
// category, so the Stage 3C.2 coordinator can apply its bounded retry,
// failover, and suspension policy without guessing.
//
// The classification is a diagnostic: it does NOT change the behavior of the
// Stage 3C.1 sweep or the Stage 2 standalone path. Both continue to report
// OutcomePageFailed (the sweep's outcome is unchanged); only the coordinator
// consumes this classification to decide what to do next.
package antientropy

import (
	"errors"
	"fmt"

	"gorm.io/gorm"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/store"
)

// BootstrapFailureCategory is a narrow, typed classification of a bootstrap
// page failure. It distinguishes the conditions the Stage 3C.2 coordinator
// must treat differently without parsing error strings.
//
// The categories are CUMULATIVE in the sense that a single failure may match
// multiple conditions (e.g. a context deadline may be wrapped inside a
// transport error); the classifier applies the first matching check in the
// documented precedence order so the result is deterministic.
type BootstrapFailureCategory int

// Bootstrap failure categories.
const (
	// BootstrapFailureCategoryUnknown: no typed evidence for a known
	// category (the error chain does not contain a recognized typed sentinel).
	// The coordinator must fail safely and not assume retryability.
	BootstrapFailureCategoryUnknown BootstrapFailureCategory = iota

	// BootstrapFailureCategoryLocalAuthUnavailable: the requester's bootstrap
	// authorization was unavailable (not SYNCING, unbound, stale, stopped, or
	// a missing authorization dependency) when the page boundary was
	// evaluated. The coordinator must suspend the session (no remote
	// failover, no count against remote source health).
	BootstrapFailureCategoryLocalAuthUnavailable

	// BootstrapFailureCategoryTargetMismatch: an EXPLICIT, non-transient
	// original-target mismatch (the current local authorization snapshot's
	// cluster/epoch differs from the coordinator's original target). The
	// coordinator must invalidate the session (no retargeting, no reusing
	// the cursor or baseline-completion result).
	BootstrapFailureCategoryTargetMismatch

	// BootstrapFailureCategoryPeerBlocked: the peertls client's local EpochProvider
	// refused to authorize the outbound request (PeerBlockedError). No
	// request was sent to the remote peer; it is a local authorization
	// condition, NOT evidence of remote source health. The coordinator
	// must revalidate local authority and suspend or invalidate the session.
	BootstrapFailureCategoryPeerBlocked

	// BootstrapFailureCategoryTransport: a transient remote transport
	// failure (dial, DNS, TLS, per-request deadline, transport-local
	// cancellation) — the request reached the network and failed there.
	// The coordinator may retry the same source within its retry budget.
	BootstrapFailureCategoryTransport

	// BootstrapFailureCategoryRemoteTemporarilyUnavailable: a retryable
	// remote HTTP response (429/500/502/503/504). The remote source
	// responded but signalled a transient condition. The coordinator may
	// retry the same source within its retry budget.
	BootstrapFailureCategoryRemoteTemporarilyUnavailable

	// BootstrapFailureCategoryRemotePermanentlyRejected: a non-retryable
	// remote HTTP rejection (400/401/403/404/406/409/410/418/422/425/426/428/431/451
	// or any other status not in the retryable allowlist). The remote
	// source rejected the request for a condition that is not expected to
	// self-clear. The coordinator must NOT retry and should fail over (or
	// wait) without counting against source health.
	BootstrapFailureCategoryRemotePermanentlyRejected

	// BootstrapFailureCategoryLocalStorage: a local SQLite or local store
	// failure (a non-conflict error from the local store, e.g. an I/O
	// error, a busy timeout, or a malformed timestamp on an in-memory
	// record). The coordinator must stop the invocation (no remote
	// failover as a remedy).
	BootstrapFailureCategoryLocalStorage

	// BootstrapFailureCategoryImmutableConflict: an immutable-content
	// conflict (a duplicate ID with different content). The local row is
	// preserved and the batch was rolled back. The coordinator must stop
	// the session (no retry, no failover) and report the integrity failure.
	BootstrapFailureCategoryImmutableConflict

	// BootstrapFailureCategoryProtocolIntegrity: a protocol or integrity
	// failure (a malformed page response, an invalid envelope, an
	// unexpected authenticated identity, a PeerAckError, a wrong-epoch
	// envelope, a page consistency violation detected by the sweep, or a
	// nil page response). The coordinator must fail safely (no ordinary
	// transient retry) and report the security/protocol failure.
	BootstrapFailureCategoryProtocolIntegrity

	// BootstrapFailureCategoryInvalidInput: an invalid internal input
	// (a malformed configuration, an invalid cursor, or a nil dependency
	// in the strict sweep path that is not an authorization condition).
	// The coordinator must stop safely (no retry of invalid configuration).
	BootstrapFailureCategoryInvalidInput
)

// String returns a human-readable name for the category.
func (c BootstrapFailureCategory) String() string {
	switch c {
	case BootstrapFailureCategoryUnknown:
		return "unknown"
	case BootstrapFailureCategoryLocalAuthUnavailable:
		return "local-auth-unavailable"
	case BootstrapFailureCategoryTargetMismatch:
		return "target-mismatch"
	case BootstrapFailureCategoryPeerBlocked:
		return "peer-blocked"
	case BootstrapFailureCategoryTransport:
		return "transport"
	case BootstrapFailureCategoryRemoteTemporarilyUnavailable:
		return "remote-temporarily-unavailable"
	case BootstrapFailureCategoryRemotePermanentlyRejected:
		return "remote-permanently-rejected"
	case BootstrapFailureCategoryLocalStorage:
		return "local-storage"
	case BootstrapFailureCategoryImmutableConflict:
		return "immutable-conflict"
	case BootstrapFailureCategoryProtocolIntegrity:
		return "protocol-integrity"
	case BootstrapFailureCategoryInvalidInput:
		return "invalid-input"
	default:
		return fmt.Sprintf("unknown(%d)", int(c))
	}
}

// retryable reports whether the coordinator may attempt a bounded same-source
// retry for this failure category.
//
//   - local auth unavailable, target mismatch, peer blocked,
//     immutable conflict, protocol/integrity, invalid input, and
//     permanently-rejected remote responses are NOT retryable.
//   - transient transport and remote temporarily unavailable are retryable
//     within the configured same-source retry budget.
//   - unknown is NOT retryable (fail safely; do not assume retryability).
func (c BootstrapFailureCategory) retryable() bool {
	switch c {
	case BootstrapFailureCategoryTransport, BootstrapFailureCategoryRemoteTemporarilyUnavailable:
		return true
	default:
		return false
	}
}

// BootstrapFailureRetryableHTTPStatus returns true when the given HTTP status
// is in the conservative retryable allowlist for a bootstrap source's HTTP
// rejection. The allowlist is documented and small: 429 (Too Many Requests),
// 500 (Internal Server Error), 502 (Bad Gateway), 503 (Service Unavailable),
// and 504 (Gateway Timeout). All other non-success statuses are
// permanently-rejected.
func BootstrapFailureRetryableHTTPStatus(status int) bool {
	switch status {
	case 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

// BootstrapPageFailure is the narrow, typed classification of a single failed
// BootstrapPageResult (the coordinator's input for retry/failover/suspend
// decisions). It carries:
//
//   - the category (a small typed enum, the coordinator's decision input);
//   - the underlying error (preserved through normal wrapping so the
//     original cause is inspectable via errors.Is / errors.As);
//   - a short, stable diagnostic string (bounded; no per-page history).
//
// It is a value type, safe to copy, and carries no unbounded data.
type BootstrapPageFailure struct {
	// Category is the typed failure category.
	Category BootstrapFailureCategory

	// Error is the underlying error (the original production error chain,
	// preserved through wrapping; the original cause is inspectable via
	// errors.Is and errors.As).
	Error error

	// Diagnostic is a short, stable diagnostic string.
	Diagnostic string
}

// classifyBootstrapPageFailure classifies a single failed BootstrapPageResult
// using the actual production error-wrapping chain (errors.Is and errors.As;
// no error-message parsing). It is the single classification point that the
// Stage 3C.2 coordinator uses to make retry / failover / suspend decisions.
//
// Precedence order (the first match wins):
//
//  1. local authorization unavailable (errBootstrapAuthUnavailable)
//
//  2. explicit original-target mismatch (errBootstrapAuthChanged)
//
//  3. peer blocked (peertls.PeerBlockedError — local outbound authorization)
//
//  4. peer ack (peertls.PeerAckError — protocol defect on a 200/201 response)
//
//  5. remote HTTP status (peertls.PeerHTTPStatusError; 429/500/502/503/504 are
//     retryable, all others are permanently-rejected)
//
//  6. immutable-content conflict (a non-nil BootstrapPageResult.Conflict
//     or an error wrapped with errBootstrapImmutableConflict, preserving
//     store.ErrDuplicateIDConflict)
//
//  7. local storage (an error wrapped with errBootstrapLocalStore; the
//     engine's commitUnderGuardedCallback adapter wraps a callback-internal
//     store operation failure with this sentinel)
//
//  8. invalid input (an error wrapped with errBootstrapInvalidInput or a
//     store input-validation sentinel, e.g. ErrInvalidID, ErrNilMessage,
//     ErrMissingTimestamp)
//
//  9. local storage (a gorm.ErrInvalidTransaction from the local
//     store's FindMissingIDs or transactional install — a typed sentinel
//     for an invalid transaction that is not wrapped with
//     errBootstrapLocalStore by the engine)
//
//  10. transport (a typed peertls.PeerTransportError, establishing
//     remote-transport origin evidence at the actual bootstrap transport
//     boundary; a bare context cancellation or deadline WITHOUT
//     PeerTransportError is NOT classified as transport)
//
//  11. protocol/integrity (a TLS certificate verification or peer-identity
//     authorization failure carried through the wrapping chain WITHOUT a
//     PeerTransportError: an x509.UnknownAuthorityError,
//     x509.CertificateInvalidError, or peertls.ErrPeerIdentityRejected. A
//     certificate or authenticated-identity verification failure is
//     nonretryable and is classified explicitly rather than as Unknown)
//
//  12. unknown (no typed evidence for a known category; includes a bare
//     context.DeadlineExceeded or context.Canceled without
//     PeerTransportError)
//
// The precedence order is intentional: an explicit authorization condition
// (a pre-request boundary rejection) is classified BEFORE a transport
// condition (a post-request network failure), so a pre-request authorization
// rejection is not misreported as a remote source failure.
//
// The original underlying error is preserved (the returned BootstrapPageFailure.Error
// is the original error, not a wrapper), so the caller can inspect it with
// errors.Is and errors.As for any typed sentinel.
func classifyBootstrapPageFailure(result *BootstrapPageResult) BootstrapPageFailure {
	if result == nil {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryInvalidInput,
			Diagnostic: "page failure: nil page result",
		}
	}

	// A non-nil Conflict is an immutable-content conflict (the batch was
	// rolled back and the local row was preserved). This is checked FIRST
	// because the engine wraps a conflict error in a plain fmt.Errorf (no
	// typed sentinel) — the Conflict field is the typed signal.
	if len(result.Conflict) > 0 {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryImmutableConflict,
			Error:      result.Error,
			Diagnostic: fmt.Sprintf("immutable-content conflict: %v", result.Conflict),
		}
	}

	// A nil result.Error and a non-nil result (no conflict) is an
	// inconsistent result (the engine always sets Error when the page
	// is not Completed and not Conflict).
	if result.Error == nil {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryProtocolIntegrity,
			Diagnostic: "page failure: no error or conflict (inconsistent result)",
		}
	}

	err := result.Error

	// 1. Local authorization unavailable (a pre-request boundary rejection
	// or a commit-boundary rejection by the guard).
	if errors.Is(err, errBootstrapAuthUnavailable) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryLocalAuthUnavailable,
			Error:      err,
			Diagnostic: "local bootstrap authorization unavailable",
		}
	}

	// 2. Explicit original-target mismatch (a boundary revalidation observed
	// a cluster/epoch change between the pin and the boundary).
	if errors.Is(err, errBootstrapAuthChanged) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryTargetMismatch,
			Error:      err,
			Diagnostic: "original target mismatch (epoch or cluster change)",
		}
	}

	// 3. Peer blocked (local outbound authorization; no request was sent).
	var blocked *peertls.PeerBlockedError
	if errors.As(err, &blocked) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryPeerBlocked,
			Error:      err,
			Diagnostic: "outbound request blocked locally by the local EpochProvider",
		}
	}

	// 4. Peer ack (a protocol defect on a 200/201 response; a permanent
	// protocol failure, not a transient network error).
	var ack *peertls.PeerAckError
	if errors.As(err, &ack) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryProtocolIntegrity,
			Error:      err,
			Diagnostic: "peer returned a successful response with an invalid acknowledgment",
		}
	}

	// 5. Remote HTTP status (a typed status error; the status code determines
	// retryability).
	var httpErr *peertls.PeerHTTPStatusError
	if errors.As(err, &httpErr) {
		if BootstrapFailureRetryableHTTPStatus(httpErr.StatusCode()) {
			return BootstrapPageFailure{
				Category:   BootstrapFailureCategoryRemoteTemporarilyUnavailable,
				Error:      err,
				Diagnostic: fmt.Sprintf("remote HTTP status %d (retryable)", httpErr.StatusCode()),
			}
		}
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryRemotePermanentlyRejected,
			Error:      err,
			Diagnostic: fmt.Sprintf("remote HTTP status %d (non-retryable)", httpErr.StatusCode()),
		}
	}

	// 6. Immutable-content conflict (a duplicate ID with different content
	// from the store, reported in the result's Conflict field or wrapped
	// with errBootstrapImmutableConflict, preserving the original
	// store.ErrDuplicateIDConflict).
	if errors.Is(err, errBootstrapImmutableConflict) || errors.Is(err, store.ErrDuplicateIDConflict) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryImmutableConflict,
			Error:      err,
			Diagnostic: "immutable-content conflict (duplicate ID with different content)",
		}
	}

	// 7. Local storage (an error wrapped with errBootstrapLocalStore; the
	// engine's commitUnderGuardedCallback adapter wraps a callback-internal
	// store operation failure with this sentinel, preserving the original
	// store error through the wrapping chain). A local store context
	// deadline is NOT a retryable remote failure.
	if errors.Is(err, errBootstrapLocalStore) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryLocalStorage,
			Error:      err,
			Diagnostic: "local store failure (typed local-store sentinel)",
		}
	}

	// 8. Invalid internal input (an error wrapped with errBootstrapInvalidInput
	// or a store input-validation sentinel — a malformed ID, a nil message,
	// a missing timestamp, etc. These are the store's input-validation
	// sentinels, not I/O failures).
	if errors.Is(err, errBootstrapInvalidInput) ||
		errors.Is(err, store.ErrInvalidID) ||
		errors.Is(err, store.ErrNilMessage) ||
		errors.Is(err, store.ErrEmptyOrigin) ||
		errors.Is(err, store.ErrMissingTimestamp) ||
		errors.Is(err, store.ErrEmptyBody) ||
		errors.Is(err, store.ErrBodyTooLarge) ||
		errors.Is(err, store.ErrOriginTooLarge) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryInvalidInput,
			Error:      err,
			Diagnostic: "invalid internal input (malformed message or cursor)",
		}
	}

	// 9. Local storage (a gorm.ErrInvalidTransaction from the local
	// store's FindMissingIDs or transactional install — a typed sentinel
	// for an invalid transaction that is not wrapped with
	// errBootstrapLocalStore by the engine).
	if errors.Is(err, gorm.ErrInvalidTransaction) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryLocalStorage,
			Error:      err,
			Diagnostic: "local store failure (invalid transaction)",
		}
	}

	// 10. Transport (a typed PeerTransportError from the peertls client,
	// establishing remote-transport origin evidence at the actual bootstrap
	// transport boundary). The PeerTransportError is set when client.Do
	// returns a recognized transient network-level error (dial, DNS,
	// connection reset, request-local timeout). It is the sole evidence
	// for a retryable remote transport failure; a bare context
	// cancellation or deadline WITHOUT PeerTransportError is NOT
	// sufficient evidence (it may be a local operation timeout, not a
	// remote transport failure).
	var peerTransport *peertls.PeerTransportError
	if errors.As(err, &peerTransport) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryTransport,
			Error:      err,
			Diagnostic: fmt.Sprintf("transport: %s", peerTransport.Error()),
		}
	}

	// 11. Protocol/integrity (a TLS certificate verification or
	// peer-identity authorization failure carried through the wrapping chain
	// WITHOUT a PeerTransportError: an x509.UnknownAuthorityError,
	// x509.CertificateInvalidError, or peertls.ErrPeerIdentityRejected. These
	// are nonretryable integrity/protocol failures (a cert verification
	// failure or a wrong-certificate-identity rejection); they are classified
	// explicitly rather than falling through to Unknown. The same typed
	// detection the peertls transport boundary uses to EXCLUDE these from
	// transport is reused here to INCLUDE them in protocol/integrity.
	if isTLSVerificationError(err) {
		return BootstrapPageFailure{
			Category:   BootstrapFailureCategoryProtocolIntegrity,
			Error:      err,
			Diagnostic: "TLS certificate or peer-identity verification failure",
		}
	}

	// 12. Unknown (no typed evidence for a known category; fail safely and
	// do not assume retryability). A bare context.DeadlineExceeded or
	// context.Canceled without PeerTransportError (and without
	// errBootstrapLocalStore) is classified as Unknown: it is insufficient
	// evidence of a retryable remote transport failure.
	return BootstrapPageFailure{
		Category:   BootstrapFailureCategoryUnknown,
		Error:      err,
		Diagnostic: "unknown bootstrap page failure (no typed evidence)",
	}
}

// isTLSVerificationError reports whether the error chain contains a TLS
// certificate-verification or peer-identity authorization failure (a
// crypto/x509 error or peertls.ErrPeerIdentityRejected). These are
// nonretryable integrity/protocol failures, not transient network failures.
//
// It reuses the shared, typed detection exported by the peertls transport
// boundary (peertls.IsTLSVerificationError) so the hostname-error,
// unknown-authority, certificate-invalid, and peer-identity rejection
// detection is not duplicated across the transport and the classifier. Here
// it includes these failures in the protocol/integrity category so a
// certificate or authenticated-identity verification failure is never
// classified as Unknown.
func isTLSVerificationError(err error) bool {
	return peertls.IsTLSVerificationError(err)
}

// BootstrapClassifyPageFailure is the exported form of
// classifyBootstrapPageFailure for use by the coordinator and tests. It
// classifies a single failed BootstrapPageResult using the actual
// production error-wrapping chain (errors.Is and errors.As; no error-string
// parsing).
//
// The original underlying error is preserved (the returned BootstrapPageFailure.Error
// is the original error, not a wrapper), so the caller can inspect it with
// errors.Is and errors.As for any typed sentinel.
func BootstrapClassifyPageFailure(result *BootstrapPageResult) BootstrapPageFailure {
	return classifyBootstrapPageFailure(result)
}
