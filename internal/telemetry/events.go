package telemetry

import (
	"encoding/json"
	"fmt"
	"time"
)

// Kind is the typed event category. The set is a fixed, bounded enum:
// there are no arbitrary categories and no unbounded label cardinality.
type Kind int

// Event kinds. Each kind has an exact, documented meaning (see the
// instrumentation sites and docs/cluster-visualization.md):
//
//   - KindMessageLocal: the local replica's public API successfully
//     created and stored a message. Recorded ONLY after the successful
//     storage operation — a failed or rejected POST never produces this
//     event.
//   - KindGossipDelivery: an outbound gossip delivery boundary. An
//     "attempted" outcome marks the real network send boundary (after
//     lifecycle admission passed, immediately before the transport call —
//     a locally blocked request produces NO attempted event); "acknowledged"
//     marks a successful validated remote acknowledgment; "failed" marks a
//     failed delivery with a bounded reason code. Retries are attempts with
//     Attempt > 1. An attempt is NOT a confirmed remote acknowledgment.
//   - KindGossipInbound: an inbound replicated message observed by the peer
//     message-exchange handler: "inserted" (newly stored, recorded only
//     after storage confirms success), "duplicate" (already present — an
//     acknowledged duplicate is NOT a new insertion), or "conflict"
//     (same ID, conflicting content; safely identifiable rejection).
//   - KindAntiEntropy: anti-entropy reconciliation progress: page commits
//     (after actual successful progress; counts only, never large ID lists)
//     and individual successfully inserted records (one event per inserted
//     message ID, for Stage 3 correlation). Ordinary anti-entropy may
//     commit some records before a later record fails — batches are NOT
//     described as atomic.
//   - KindBootstrap: bootstrap/reconstruction progress captured from the
//     existing aggregate result types at correct commit/progress boundaries.
//     Aggregate counts only when the existing result provides aggregates —
//     never invented individual message events.
//   - KindLifecycle: an actual lifecycle state transition (previous and
//     resulting state, bounded reason). The state machine is the single
//     authoritative source; there is no duplicate instrumentation at
//     multiple layers. A lifecycle READY event does NOT establish
//     Kubernetes readiness or initial-sync completion.
//   - KindInitialSync: initial-synchronization barrier completion,
//     captured where the existing tracker establishes that event —
//     separately from lifecycle transitions.
const (
	KindUnknown Kind = iota
	KindMessageLocal
	KindGossipDelivery
	KindGossipInbound
	KindAntiEntropy
	KindBootstrap
	KindLifecycle
	KindInitialSync

	// kindCount bounds the Kind enum (per-kind counter cardinality).
	kindCount
)

// String returns the wire form of the kind. Unknown kinds render as
// "unknown" (never as a guess).
func (k Kind) String() string {
	switch k {
	case KindMessageLocal:
		return "message_local"
	case KindGossipDelivery:
		return "gossip_delivery"
	case KindGossipInbound:
		return "gossip_inbound"
	case KindAntiEntropy:
		return "antientropy"
	case KindBootstrap:
		return "bootstrap"
	case KindLifecycle:
		return "lifecycle"
	case KindInitialSync:
		return "initial_sync"
	default:
		return "unknown"
	}
}

// MarshalJSON encodes the kind as its wire string form (see String), so
// JSON consumers (the web telemetry panel, the peer telemetry client) see
// the documented labels instead of raw enum integers.
func (k Kind) MarshalJSON() ([]byte, error) {
	return json.Marshal(k.String())
}

// UnmarshalJSON decodes the kind from its wire string form. Unknown
// strings decode to KindUnknown — never to a guessed kind. Numeric
// encodings are also accepted for tolerance.
func (k *Kind) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		*k = parseKind(s)
		return nil
	}
	var n int
	if err := json.Unmarshal(data, &n); err != nil {
		return errInvalid("invalid kind encoding: %s", string(data))
	}
	*k = Kind(n)
	return nil
}

// parseKind maps the wire string form back to the Kind enum.
func parseKind(s string) Kind {
	switch s {
	case "message_local":
		return KindMessageLocal
	case "gossip_delivery":
		return KindGossipDelivery
	case "gossip_inbound":
		return KindGossipInbound
	case "antientropy":
		return KindAntiEntropy
	case "bootstrap":
		return KindBootstrap
	case "lifecycle":
		return KindLifecycle
	case "initial_sync":
		return KindInitialSync
	default:
		return KindUnknown
	}
}

// Outcome is the typed outcome of an event. The set is fixed and bounded.
// Outcomes are exact: "inserted" means storage confirmed a new row;
// "duplicate" means the record was already present; "acknowledged" means a
// validated remote acknowledgment; "attempted" means a real send boundary
// was reached (not proof of remote receipt).
type Outcome int

const (
	OutcomeUnknown Outcome = iota
	// OutcomeAttempted: the real outbound send boundary was reached.
	OutcomeAttempted
	// OutcomeAcknowledged: a successful validated remote acknowledgment.
	OutcomeAcknowledged
	// OutcomeFailed: the operation failed (bounded reason in Reason).
	OutcomeFailed
	// OutcomeStored: the local replica accepted and stored the message.
	OutcomeStored
	// OutcomeInserted: a new row was created by storage (confirmed).
	OutcomeInserted
	// OutcomeDuplicate: the record was already present locally.
	OutcomeDuplicate
	// OutcomeConflict: a safely identifiable rejection or conflict.
	OutcomeConflict
	// OutcomeExpired: the record was expired/skipped by retention.
	OutcomeExpired
	// OutcomeCommitted: progress was committed at a real commit boundary
	// (page commit, phase commit, batch progress).
	OutcomeCommitted
	// OutcomeTransitioned: a lifecycle state transition occurred.
	OutcomeTransitioned
	// OutcomeComplete: the tracked operation completed (initial sync).
	OutcomeComplete
)

// String returns the wire form of the outcome.
func (o Outcome) String() string {
	switch o {
	case OutcomeAttempted:
		return "attempted"
	case OutcomeAcknowledged:
		return "acknowledged"
	case OutcomeFailed:
		return "failed"
	case OutcomeStored:
		return "stored"
	case OutcomeInserted:
		return "inserted"
	case OutcomeDuplicate:
		return "duplicate"
	case OutcomeConflict:
		return "conflict"
	case OutcomeExpired:
		return "expired"
	case OutcomeCommitted:
		return "committed"
	case OutcomeTransitioned:
		return "transitioned"
	case OutcomeComplete:
		return "complete"
	default:
		return "unknown"
	}
}

// MarshalJSON encodes the outcome as its wire string form (see String),
// matching the Kind wire form so JSON consumers see documented labels.
func (o Outcome) MarshalJSON() ([]byte, error) {
	return json.Marshal(o.String())
}

// UnmarshalJSON decodes the outcome from its wire string form. Unknown
// strings decode to OutcomeUnknown — never to a guessed outcome. Numeric
// encodings are also accepted for tolerance.
func (o *Outcome) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		*o = parseOutcome(s)
		return nil
	}
	var n int
	if err := json.Unmarshal(data, &n); err != nil {
		return errInvalid("invalid outcome encoding: %s", string(data))
	}
	*o = Outcome(n)
	return nil
}

// IsKnownKindName reports whether name is the wire form of one of the
// fixed, bounded event kinds (never "unknown"). It lets remote-response
// consumers validate the FIXED CARDINALITY of counter keys (the per-kind
// accounting map may only contain documented kind labels — never arbitrary
// or unknown keys) without duplicating the enum outside this package.
func IsKnownKindName(name string) bool {
	for k := Kind(1); k < kindCount; k++ {
		if k.String() == name {
			return true
		}
	}
	return false
}

// ValidateKindOutcome enforces the legal kind/outcome combinations at the
// instrumentation boundaries documented on each kind. The recorder's typed
// helpers only ever produce these combinations; a page carrying anything
// else (e.g. message_local/acknowledged — a locally stored message has no
// remote acknowledgment) is an incompatible observation. The Recorder
// itself does NOT apply this check (its own instrumentation is the source
// of truth for the combinations); remote-response consumers apply it to
// pages received over the wire.
func ValidateKindOutcome(ev *Event) error {
	if ev == nil {
		return errInvalid("nil event")
	}
	switch ev.Kind {
	case KindMessageLocal:
		if ev.Outcome != OutcomeStored {
			return errInvalid("kind %v permits outcome %v only", ev.Kind, ev.Outcome)
		}
	case KindGossipDelivery:
		switch ev.Outcome {
		case OutcomeAttempted, OutcomeAcknowledged, OutcomeFailed:
		default:
			return errInvalid("kind %v does not permit outcome %v", ev.Kind, ev.Outcome)
		}
	case KindGossipInbound:
		switch ev.Outcome {
		case OutcomeInserted, OutcomeDuplicate, OutcomeConflict, OutcomeExpired:
		default:
			return errInvalid("kind %v does not permit outcome %v", ev.Kind, ev.Outcome)
		}
	case KindAntiEntropy:
		switch ev.Outcome {
		case OutcomeCommitted, OutcomeExpired, OutcomeConflict, OutcomeInserted:
		default:
			return errInvalid("kind %v does not permit outcome %v", ev.Kind, ev.Outcome)
		}
	case KindBootstrap:
		switch ev.Outcome {
		case OutcomeCommitted, OutcomeComplete:
		default:
			return errInvalid("kind %v does not permit outcome %v", ev.Kind, ev.Outcome)
		}
	case KindLifecycle:
		if ev.Outcome != OutcomeTransitioned {
			return errInvalid("kind %v permits outcome %v only", ev.Kind, ev.Outcome)
		}
	case KindInitialSync:
		if ev.Outcome != OutcomeComplete {
			return errInvalid("kind %v permits outcome %v only", ev.Kind, ev.Outcome)
		}
	default:
		return errInvalid("kind %v is not a valid event kind", ev.Kind)
	}
	return nil
}

// parseOutcome maps the wire string form back to the Outcome enum.
func parseOutcome(s string) Outcome {
	switch s {
	case "attempted":
		return OutcomeAttempted
	case "acknowledged":
		return OutcomeAcknowledged
	case "failed":
		return OutcomeFailed
	case "stored":
		return OutcomeStored
	case "inserted":
		return OutcomeInserted
	case "duplicate":
		return OutcomeDuplicate
	case "conflict":
		return OutcomeConflict
	case "expired":
		return OutcomeExpired
	case "committed":
		return OutcomeCommitted
	case "transitioned":
		return OutcomeTransitioned
	case "complete":
		return OutcomeComplete
	default:
		return OutcomeUnknown
	}
}

// Counts is the bounded aggregate record accounting used by
// anti-entropy and bootstrap events. All fields are non-negative; a zero
// field means "not applicable / not established", never a fabricated zero.
//
// Field names must match their actual meaning: PeersSynchronized counts
// PEERS (never records), and no field may be repurposed to carry a count
// of a different entity.
type Counts struct {
	Inventoried       int `json:"inventoried,omitempty"`
	Missing           int `json:"missing,omitempty"`
	Fetched           int `json:"fetched,omitempty"`
	Inserted          int `json:"inserted,omitempty"`
	AlreadyPresent    int `json:"already_present,omitempty"`
	Expired           int `json:"expired,omitempty"`
	Conflicts         int `json:"conflicts,omitempty"`
	PagesCompleted    int `json:"pages_completed,omitempty"`
	PeersSynchronized int `json:"peers_synchronized,omitempty"`
}

// Event is one retained telemetry event. StreamID, Seq, Timestamp, and
// NodeID are assigned by the Recorder at record time and must not be set
// by callers. All string fields are bounded and validated by Record;
// oversized or malformed events are rejected, never partially recorded.
type Event struct {
	// Stream identity and sequencing (assigned by the Recorder).
	StreamID  string    `json:"stream_id"`
	Seq       uint64    `json:"seq"`
	Timestamp time.Time `json:"timestamp"`

	// Originating replica's logical identity (assigned by the Recorder).
	NodeID string `json:"node_id,omitempty"`

	// Typed category and outcome.
	Kind    Kind    `json:"kind"`
	Outcome Outcome `json:"outcome"`

	// Optional correlation fields.
	MessageID string `json:"message_id,omitempty"`
	// Peer is a logical peer identity (the authenticated immediate sender
	// for inbound events; the intended authenticated destination identity
	// for outbound events). It is never a raw network address.
	Peer    string `json:"peer,omitempty"`
	Attempt int    `json:"attempt,omitempty"`

	// Reason is a bounded, sanitized reason code (lifecycle reason, failure
	// classification). It is never a raw error string or response body.
	Reason string `json:"reason,omitempty"`

	// PrevState/NewState are lifecycle transition states (lifecycle events
	// only; bounded state names, not arbitrary strings).
	PrevState string `json:"prev_state,omitempty"`
	NewState  string `json:"new_state,omitempty"`

	// ClusterID and EpochID record the authority context (cluster and epoch
	// identities) ESTABLISHED AT RECORD TIME, stamped by the Recorder from
	// the authority context published via SetAuthority. Empty means the
	// authority context was unknown when the event was recorded. These
	// fields are NEVER retroactively relabeled: an event recorded under a
	// previous epoch keeps that epoch's identity even after the cluster
	// moves on, and consumers must not present events with a stale or
	// unknown authority as current-epoch activity.
	ClusterID string `json:"cluster_id,omitempty"`
	EpochID   string `json:"epoch_id,omitempty"`

	// Counts is the bounded aggregate record accounting (anti-entropy and
	// bootstrap events).
	Counts Counts `json:"counts,omitempty"`
}

// errInvalid builds the internal error value used by validation (the
// Recorder counts and discards invalid events; the error text is for
// startup-time config validation only).
func errInvalid(format string, args ...any) error {
	return fmt.Errorf("telemetry: %s", fmt.Sprintf(format, args...))
}

// --- Typed recording helpers ---
//
// Thin helpers keep instrumentation sites small and typed. Every helper
// sanitizes free-text reasons through SanitizeReason and is a no-op on a
// nil or disabled recorder. None of them can fail in a way that affects
// the calling operation.

// RecordMessageLocal records that the local replica accepted and stored a
// message through the public API. Call it ONLY after the successful storage
// operation.
//
// Every typed helper returns immediately on a nil or disabled recorder
// BEFORE building or sanitizing the event, so telemetry-disabled operation
// performs no reason sanitization, no event construction, and no allocation.
func (r *Recorder) RecordMessageLocal(messageID string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: messageID})
}

// RecordMessageLocalWithAuthority records a local message creation under an
// EXPLICIT, operation-specific authority context (the admission snapshot's
// accepted cluster/epoch, captured when the write was admitted) instead of
// the globally published context. Empty or invalid fields record the event
// as UNKNOWN authority — never as an unrelated newer context. A nil or
// disabled recorder is a no-op.
func (r *Recorder) RecordMessageLocalWithAuthority(messageID, clusterID, epochID string) {
	if r == nil || !r.enabled {
		return
	}
	r.RecordWithAuthority(Event{Kind: KindMessageLocal, Outcome: OutcomeStored, MessageID: messageID}, clusterID, epochID)
}

// RecordGossipDelivery records an outbound gossip delivery boundary:
// destination is the intended authenticated peer identity, attempt is the
// 1-based attempt number, and outcome/reason follow the KindGossipDelivery
// contract.
func (r *Recorder) RecordGossipDelivery(messageID, destination string, attempt int, outcome Outcome, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{
		Kind:      KindGossipDelivery,
		Outcome:   outcome,
		MessageID: messageID,
		Peer:      destination,
		Attempt:   attempt,
		Reason:    sanitizeReason(reason),
	})
}

// RecordGossipDeliveryWithAuthority records a delivery outcome under an
// EXPLICIT, operation-specific authority context — the context captured at
// the attempt's admission boundary and carried through the transport
// round trip — so an authority change during the operation never relabels
// the attempt or its outcome with an unrelated newer context. Empty or
// invalid fields record the event as UNKNOWN authority. A nil or disabled
// recorder is a no-op.
func (r *Recorder) RecordGossipDeliveryWithAuthority(messageID, destination string, attempt int, outcome Outcome, reason, clusterID, epochID string) {
	if r == nil || !r.enabled {
		return
	}
	r.RecordWithAuthority(Event{
		Kind:      KindGossipDelivery,
		Outcome:   outcome,
		MessageID: messageID,
		Peer:      destination,
		Attempt:   attempt,
		Reason:    sanitizeReason(reason),
	}, clusterID, epochID)
}

// RecordGossipInbound records an inbound replicated message outcome. sender
// is the authenticated immediate sender identity from the peer transport
// (NOT the original message creator).
func (r *Recorder) RecordGossipInbound(messageID, sender string, outcome Outcome, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{
		Kind:      KindGossipInbound,
		Outcome:   outcome,
		MessageID: messageID,
		Peer:      sender,
		Reason:    sanitizeReason(reason),
	})
}

// RecordGossipInboundWithAuthority records an inbound outcome under an
// EXPLICIT, operation-specific authority context — the caller's validated
// epoch context (request context) established at the request's admission
// boundary — so the outcome is attributed to the authority context under
// which the operation was admitted, not to a later published context.
// Empty or invalid fields record the event as UNKNOWN authority. A nil or
// disabled recorder is a no-op.
func (r *Recorder) RecordGossipInboundWithAuthority(messageID, sender string, outcome Outcome, reason, clusterID, epochID string) {
	if r == nil || !r.enabled {
		return
	}
	r.RecordWithAuthority(Event{
		Kind:      KindGossipInbound,
		Outcome:   outcome,
		MessageID: messageID,
		Peer:      sender,
		Reason:    sanitizeReason(reason),
	}, clusterID, epochID)
}

// RecordAntiEntropy records anti-entropy reconciliation progress. peer is
// the logical identity of the peer being reconciled (the authenticated
// target identity; "" when unknown). For page/commit events, pass the
// aggregate counts and leave MessageID empty (never repeat large
// message-ID lists in batch events). For individual successful insertions
// established by the implementation, record one event per message ID with
// MessageID set.
//
// Ordinary anti-entropy reconciliation does NOT establish its own
// operation authority context (the engine's admission guard is opaque to
// it and the transport's validated epoch context is internal to the peer
// client), so these events ALWAYS record as UNKNOWN authority — they are
// never stamped with the recorder's cached published context, which is
// unrelated cached metadata and must not be claimed as the operation's
// epoch evidence.
func (r *Recorder) RecordAntiEntropy(peer string, outcome Outcome, messageID string, counts Counts, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.RecordWithAuthority(Event{
		Kind:      KindAntiEntropy,
		Outcome:   outcome,
		Peer:      peer,
		MessageID: messageID,
		Counts:    counts,
		Reason:    sanitizeReason(reason),
	}, "", "")
}

// RecordBootstrap records bootstrap/reconstruction progress from existing
// result types at correct commit/progress boundaries. peer is the logical
// identity of the bootstrap source ("" when unknown). The event is stamped
// with the recorder's published context at record time.
func (r *Recorder) RecordBootstrap(peer string, outcome Outcome, counts Counts, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{
		Kind:    KindBootstrap,
		Outcome: outcome,
		Peer:    peer,
		Counts:  counts,
		Reason:  sanitizeReason(reason),
	})
}

// RecordBootstrapWithAuthority records a bootstrap progress event under an
// EXPLICIT, operation-specific authority context — the sweep's pinned
// cluster/epoch target established when the sweep was created and
// revalidated at every page boundary — instead of the globally published
// context. A bootstrap sweep's committed and completed events belong to
// its pinned target, which may differ from the context published after the
// sweep started. Empty or invalid fields record the event as UNKNOWN
// authority — never as an unrelated newer context. A nil or disabled
// recorder is a no-op.
func (r *Recorder) RecordBootstrapWithAuthority(peer string, outcome Outcome, counts Counts, reason, clusterID, epochID string) {
	if r == nil || !r.enabled {
		return
	}
	r.RecordWithAuthority(Event{
		Kind:    KindBootstrap,
		Outcome: outcome,
		Peer:    peer,
		Counts:  counts,
		Reason:  sanitizeReason(reason),
	}, clusterID, epochID)
}

// RecordLifecycle records an actual lifecycle state transition from the
// state machine (the single authoritative source). prev/new are state
// names; reason must be a bounded, developer-authored reason.
func (r *Recorder) RecordLifecycle(prev, next, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{
		Kind:      KindLifecycle,
		Outcome:   OutcomeTransitioned,
		PrevState: prev,
		NewState:  next,
		Reason:    sanitizeReason(reason),
	})
}

// RecordInitialSync records initial-synchronization barrier completion
// where the existing tracker establishes that event. peersSynchronized is
// the number of PEERS confirmed synchronized when the barrier completed —
// it is reported in Counts.PeersSynchronized, never in a records-retained
// field (a peer count is not a record count).
func (r *Recorder) RecordInitialSync(peersSynchronized int, reason string) {
	if r == nil || !r.enabled {
		return
	}
	r.Record(Event{
		Kind:    KindInitialSync,
		Outcome: OutcomeComplete,
		Counts:  Counts{PeersSynchronized: peersSynchronized},
		Reason:  sanitizeReason(reason),
	})
}
