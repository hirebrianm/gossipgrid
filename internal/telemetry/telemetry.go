// Package telemetry provides GossipGrid's bounded, observational native
// event telemetry foundation (Milestone 6B Stage 2).
//
// # Purpose
//
// The Recorder captures ACTUAL distributed-system events that already occur
// at real implementation boundaries (local message creation, gossip
// delivery attempts and acknowledgments, inbound gossip insertion outcomes,
// anti-entropy reconciliation progress, bootstrap/reconstruction progress,
// lifecycle state transitions, and initial-synchronization completion) into
// a bounded, concurrency-safe, in-memory rolling event buffer per replica.
//
// The telemetry system is strictly OBSERVATIONAL:
//
//   - Replication, lifecycle transitions, database commits, and
//     authorization must never depend on successful telemetry collection.
//     Recording never blocks a producer, never returns an error that a
//     caller must act on, and never alters an admission or commit decision.
//   - There is no persistence: telemetry lives only in this process's
//     memory and is lost on restart. There is no SQLite dependency.
//   - There are no goroutines: recording happens inline on the caller's
//     goroutine (bounded, nonblocking), and there is no per-event work.
//   - There are no network or filesystem operations during recording.
//
// # Fixed-length ring storage and rolling retention
//
// The backing storage is allocated ONCE at construction: a fixed-length
// slice of exactly `capacity` Event values (nil when collection is
// disabled). Events are NEVER appended after construction. Event with
// sequence s always occupies physical slot (s-1) % capacity; a write either
// fills an empty slot (retained count grows) or overwrites the oldest
// retained event when the ring is full (rolling retention — the capacity
// eviction is accounted explicitly, never silent). Because sequence s is
// written only while it becomes retained, and a sequence leaves the
// retained range only via (a) capacity eviction, which overwrites its slot
// with the incoming event, or (b) age pruning, which clears its slot to the
// zero Event, the invariant holds: every non-zero slot corresponds to
// exactly one retained event and vice versa. Retention pruning therefore
// never corrupts subsequent writes, and the retained range is always the
// contiguous [nextSeq-count, nextSeq-1].
//
// The original Stage 2 design dropped NEW events when the buffer was full.
// This implementation instead uses a bounded ROLLING buffer: when the buffer
// is full, the OLDEST retained event is overwritten to make room for the new
// event. Rationale: the upcoming live visualization (Stage 3) must show
// recent propagation activity; a drop-newest buffer would silently freeze
// its visible history exactly when the system is busiest. The trade-off is
// that under sustained overload the oldest events are lost — which is
// explicitly accounted for (EvictedCapacity) rather than silent.
//
// Four loss/rejection channels are accounted separately and cumulatively:
//
//   - evicted_capacity: events overwritten because the ring buffer was full
//     (rolling retention).
//   - evicted_age: events removed because they exceeded the configured
//     retention window (pruned lazily on record and on read).
//   - dropped_contention: events NOT recorded because the recorder was
//     momentarily busy (a reader or another writer held the lock). The
//     producer path NEVER waits; contention is dropped and counted.
//   - dropped_invalid: events rejected because they were malformed or
//     oversized (unknown kind/outcome, over-length strings, non-canonical
//     message IDs). These are never partially recorded.
//
// Capacity evictions and age evictions are distinct counters: an event lost
// to rolling retention is never also counted as expired, and vice versa.
//
// # Cursor and incremental retrieval semantics
//
// A read is either a FRESH SNAPSHOT (no expected stream identity AND no
// cursor) or an INCREMENTAL read (an explicit cursor, OR an established
// stream identity with a zero cursor). Sequence numbers are 1-based within
// a stream, so a sequence-zero cursor cannot exist: afterSeq == 0 together
// with a known stream identity means "this stream, from its beginning" —
// a previously observed (possibly EMPTY) stream is NOT the same thing as a
// fresh snapshot request. The complete boundary semantics:
//
//   - Fresh snapshot (ifStreamID == "" and afterSeq == 0): the NEWEST
//     min(count, limit) retained events, oldest-first. HasMore reports that
//     older retained events exist and were NOT collected; a snapshot NEVER
//     implies complete history and carries no forward continuation cursor
//     (NextSeq stays 0). The uncollected older history is reachable by an
//     incremental read on the same stream with an explicit zero cursor.
//   - Established stream with zero cursor (ifStreamID == current stream,
//     afterSeq == 0): an incremental read from the BEGINNING of the current
//     stream — including streams that were EMPTY when first observed. This
//     is what makes a burst larger than one page fully retrievable across
//     continuation rounds after an empty first observation.
//   - Cursor equal to the newest recorded sequence: an empty page, no gap,
//     no events (there is nothing new).
//   - Cursor strictly between retained sequences: exactly the retained
//     events with Seq > cursor, oldest-first, bounded by limit.
//   - Cursor immediately preceding the oldest retained sequence
//     (cursor == FirstSeq-1): all retained events are returned and NO gap is
//     reported — nothing between the cursor and FirstSeq was lost.
//   - Cursor predating lost history (cursor < FirstSeq-1): GapBeforeCursor
//     is set and the retained events from FirstSeq onward are returned.
//     Missing history is never silently represented as complete history.
//   - Empty retained history after expiry: if the cursor predates the last
//     recorded sequence, every event after the cursor was lost —
//     GapBeforeCursor is reported with an empty page. This covers an
//     explicit ZERO cursor whose initial history expired or was evicted
//     (zero < LastSeq-1 means events after the zero cursor were lost).
//     Otherwise (the cursor is at or ahead of the recorded stream) no gap
//     is reported.
//   - Cursor ahead of the recorded stream (cursor >= LastSeq): an empty
//     page, no gap, no events. No arithmetic overflows: the increment
//     cursor+1 is performed only after establishing cursor < LastSeq.
//   - Pagination continuation: when an incremental page is truncated by
//     limit, HasMore is set and NextSeq carries the continuation cursor
//     (the Seq of the last returned event); the consumer continues with
//     afterSeq = NextSeq. NextSeq is 0 when no continuation is possible:
//     a fresh snapshot does not support forward continuation (its
//     uncollected older history is reported via HasMore and is reachable
//     only by an incremental read on the same stream from its beginning).
//   - Stream mismatch: ifStreamID non-empty and different from the current
//     stream identity reports StreamRestarted and returns no events — a
//     previous stream cannot be continued.
//
// # Event identity, causality, and authority context limits
//
// Every retained event carries:
//
//   - the originating replica's logical identity (NodeID),
//   - the process-specific STREAM identity (StreamID: a fresh random value
//     per Recorder, hence per process start — a Kubernetes Pod that is
//     replaced keeps its name but its events belong to a NEW stream),
//   - a monotonically increasing sequence number (Seq) within that stream,
//   - a UTC timestamp,
//   - the authority context (ClusterID, EpochID) ESTABLISHED AT RECORD TIME
//     via SetAuthority, or empty when no authority context was published
//     (unknown authority stays unknown — it is never inferred later),
//   - a typed event category (Kind) and typed outcome (Outcome), and
//   - optional correlation fields (MessageID, Peer, Attempt, Counts).
//
// Authority stamping is one-directional: events carry the authority context
// in effect when they were recorded, and a later SetAuthority call NEVER
// retroactively relabels previously retained events. Consumers must not
// present events whose recorded authority differs from the currently
// established authority (or is unknown) as current-epoch activity.
//
// An event's unique identity is (StreamID, Seq) — never the node ID alone.
// Timestamps from different replicas do NOT establish a reliable global
// causal ordering, and this package introduces no distributed clock or
// consensus. Correlation for future propagation visualization uses message
// IDs, authenticated logical replica identities, event kinds, and stream
// sequence information — and a missing event is never proof that an action
// did not occur.
//
// # Data minimization
//
// Events must never contain message bodies, passwords, session or CSRF
// tokens, private or signing keys, credentials, raw peer response bodies,
// arbitrary unbounded error strings, or unnecessary internal network
// addresses. The validation in Record enforces bounded lengths and
// canonical message IDs; callers must pass logical identities (short pod
// names) and bounded reason codes, not raw errors or response bodies.
package telemetry

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"
)

// Configuration bounds (validated; the Recorder never mutates them after
// construction).
const (
	// DefaultCapacity is the default number of retained events.
	DefaultCapacity = 1024
	// DefaultRetentionWindow is the default maximum age of a retained event.
	DefaultRetentionWindow = time.Hour

	// MinCapacity and MaxCapacity bound the configurable ring capacity.
	MinCapacity = 1
	MaxCapacity = 8192

	// MinRetentionWindow and MaxRetentionWindow bound the configurable
	// retention window. The window must be finite (bounded memory retention
	// in time as well as in count).
	MinRetentionWindow = time.Minute
	MaxRetentionWindow = 24 * time.Hour

	// maxIDBytes bounds any logical identity string field (pod identities,
	// peer identities). 253 matches the maximum DNS-label-chain budget used
	// elsewhere in the repository for origin/identity strings.
	maxIDBytes = 253
	// maxMessageIDBytes is the exact length of a canonical UUID string.
	maxMessageIDBytes = 36
	// maxReasonBytes bounds a diagnostic reason code. Reasons must be
	// bounded, developer-authored codes — never raw error strings or
	// response bodies.
	maxReasonBytes = 160
	// maxStateBytes bounds a lifecycle state name.
	maxStateBytes = 32
	// maxAuthorityBytes bounds the cluster and epoch identity fields
	// (matching the epoch-header budget used by the lifecycle transport).
	maxAuthorityBytes = 64

	// streamIDBytes is the length in BYTES of the random stream identity
	// (rendered as twice this many hex characters).
	streamIDBytes = 16
)

// Config configures a Recorder. Zero values select the documented defaults.
// Capacity and RetentionWindow are validated by NewRecorder against the
// Min/Max bounds above; invalid explicit values are rejected (fail fast at
// startup, never silently clamped into surprising behavior).
type Config struct {
	// Enabled=false disables collection entirely (an explicitly supported
	// operating mode). Recording becomes a no-op; the recorder still reports
	// its stream identity and honest disabled state. No ring storage is
	// allocated when collection is disabled.
	Enabled bool

	// Capacity is the fixed number of retained events (1..8192).
	// Zero selects DefaultCapacity.
	Capacity int

	// RetentionWindow is the maximum age of a retained event
	// (1 minute..24 hours). Zero selects DefaultRetentionWindow.
	RetentionWindow time.Duration

	// Now returns the current time (nil uses time.Now). Injectable for
	// deterministic retention tests.
	Now func() time.Time
}

// authorityContext is the established cluster/epoch authority context
// stamped onto events at record time. Both fields are bounded
// (maxAuthorityBytes) and may be empty (unknown authority).
type authorityContext struct {
	clusterID string
	epochID   string
}

// Recorder is a bounded, concurrency-safe, in-memory rolling event buffer
// for one process (one telemetry stream). It is safe for concurrent
// producers and readers. A nil *Recorder is valid: every method is a
// no-op (or returns the honest disabled state), so disabled telemetry never
// requires nil checks at instrumentation sites.
type Recorder struct {
	streamID string
	nodeID   string
	enabled  bool

	// capU is the constructor-validated ring capacity as a uint64 (the
	// backing slice has exactly this many slots when collection is enabled).
	capU      uint64
	retention time.Duration
	now       func() time.Time

	// mu guards the ring buffer. Producers use TryLock: the producer path
	// NEVER waits on readers or other producers; a momentarily busy
	// recorder drops the event and counts it (droppedContention). Readers
	// use Lock: reads are bounded (at most maxReadLimit small events) and
	// the producer's nonblocking guarantee is what matters, not the
	// reader's. A plain Mutex (not RWMutex) keeps retention pruning —
	// which mutates state — correct under a single lock mode.
	mu sync.Mutex
	// buf is the FIXED-LENGTH backing storage: exactly capU slots when
	// collection is enabled (allocated once in NewRecorder), nil when
	// disabled. It is NEVER appended to after construction. Event with
	// sequence s lives at slot (s-1) % capU.
	buf []Event
	// nextSeq is the sequence number the NEXT recorded event will receive
	// (1-based, monotonically increasing within the stream). It is also the
	// count of successfully recorded events, so the retained range is
	// [nextSeq-count, nextSeq-1] and the physical slot of the next write is
	// (nextSeq-1) % capU.
	nextSeq uint64
	// count is the number of currently retained events (<= capU). It grows
	// only while the ring is not yet full; capacity evictions overwrite the
	// oldest slot without changing it.
	count uint64

	// authority is the established authority context stamped onto events at
	// record time (atomic pointer: SetAuthority never blocks recording and
	// recording never blocks SetAuthority). A nil pointer means no authority
	// context has been published — events are stamped with empty
	// (unknown) authority fields.
	authority atomic.Pointer[authorityContext]

	// Cumulative accounting (atomic; safe to read while recording).
	recorded          atomic.Uint64
	evictedCapacity   atomic.Uint64
	evictedAge        atomic.Uint64
	droppedContention atomic.Uint64
	droppedInvalid    atomic.Uint64

	// byKind is per-event-kind cumulative accounting. The Kind enum is a
	// fixed, bounded set, so label cardinality is bounded by construction.
	byKind [kindCount]atomic.Uint64
}

// NewRecorder creates a Recorder with a fresh process-specific stream
// identity. Every call establishes a NEW stream: a process restart (or a
// replaced Kubernetes Pod retaining its name) must not continue the previous
// stream's sequence.
//
// nodeID is the local replica's logical identity (bounded to maxIDBytes;
// empty is allowed and reported as unknown). Invalid explicit capacity or
// retention values are rejected with an error (fail fast at wiring time).
// When collection is enabled, the fixed-length backing storage
// (exactly `capacity` slots) is allocated here and never resized.
func NewRecorder(nodeID string, cfg Config) (*Recorder, error) {
	if len(nodeID) > maxIDBytes {
		return nil, errInvalid("node identity exceeds %d bytes", maxIDBytes)
	}
	capacity := cfg.Capacity
	if capacity == 0 {
		capacity = DefaultCapacity
	}
	if capacity < MinCapacity || capacity > MaxCapacity {
		return nil, errInvalid("capacity %d out of bounds [%d,%d]", capacity, MinCapacity, MaxCapacity)
	}
	retention := cfg.RetentionWindow
	if retention == 0 {
		retention = DefaultRetentionWindow
	}
	if retention < MinRetentionWindow || retention > MaxRetentionWindow {
		return nil, errInvalid("retention window %s out of bounds [%s,%s]", retention, MinRetentionWindow, MaxRetentionWindow)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}

	var stream [streamIDBytes]byte
	if _, err := rand.Read(stream[:]); err != nil {
		return nil, fmt.Errorf("telemetry: generating stream identity: %w", err)
	}

	var buf []Event
	if cfg.Enabled {
		// Fixed-length backing storage: allocated once, never appended to.
		buf = make([]Event, capacity)
	}
	return &Recorder{
		streamID:  hex.EncodeToString(stream[:]),
		nodeID:    nodeID,
		enabled:   cfg.Enabled,
		capU:      uint64(capacity),
		retention: retention,
		now:       now,
		buf:       buf,
		// Sequence numbers are 1-based: the first recorded event gets Seq 1,
		// and nextSeq is always (number of recorded events + 1).
		nextSeq: 1,
	}, nil
}

// StreamID returns this process's telemetry stream identity. It is stable
// for the process lifetime and unique across restarts. A nil recorder
// returns "".
func (r *Recorder) StreamID() string {
	if r == nil {
		return ""
	}
	return r.streamID
}

// NodeID returns the local replica's logical identity ("" = unknown).
func (r *Recorder) NodeID() string {
	if r == nil {
		return ""
	}
	return r.nodeID
}

// Enabled reports whether collection is active.
func (r *Recorder) Enabled() bool {
	return r != nil && r.enabled
}

// Retention returns the configured capacity and retention window.
func (r *Recorder) Retention() (capacity int, window time.Duration) {
	if r == nil {
		return 0, 0
	}
	// capU is constructor-validated to [MinCapacity, MaxCapacity].
	// #nosec G115: bounded by construction.
	return int(r.capU), r.retention
}

// SetAuthority publishes the established authority context (cluster and
// epoch identities) that is stamped onto subsequently recorded events. It
// is a nonblocking atomic pointer swap: recording never waits on it and it
// never waits on recording.
//
// Both fields are bounded to maxAuthorityBytes and must be valid UTF-8
// without control characters; an empty field means "unknown". An update
// containing an invalid field is IGNORED entirely (the last valid context
// is retained), so wiring mistakes can never inject oversized or malformed
// authority material into events.
//
// SetAuthority is one-directional: it never retroactively relabels already
// retained events. Wiring publishes the context established by the
// lifecycle controller's consistent authorization snapshot; while no
// context has ever been published, events carry empty (unknown) authority
// fields, and unknown authority is never presented as current-epoch
// activity.
//
// The published context is the association of LAST RESORT: it applies to
// events recorded at boundaries where the currently published context IS
// the operation's own context (acceptance-driven lifecycle transitions,
// commit boundaries that revalidate admission immediately before
// recording). It is NOT operation-specific: an operation admitted under an
// earlier epoch whose outcome is recorded after the authority moved on
// must not be stamped with the newer context. Instrumentation at such
// boundaries captures the context at the operation's own boundary (see
// Authority) and records with RecordWithAuthority / the *WithAuthority
// helpers, which NEVER fall back to the published context — an operation
// that cannot establish its own context records as unknown.
func (r *Recorder) SetAuthority(clusterID, epochID string) {
	if r == nil {
		return
	}
	if !validAuthorityField(clusterID) || !validAuthorityField(epochID) {
		return
	}
	r.authority.Store(&authorityContext{clusterID: clusterID, epochID: epochID})
}

// validAuthorityField reports whether s is a safe authority identity field:
// empty, or at most maxAuthorityBytes of valid UTF-8 without control
// characters.
func validAuthorityField(s string) bool {
	if len(s) > maxAuthorityBytes {
		return false
	}
	if !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}

// Authority returns the currently published authority context (cluster and
// epoch identities). Empty fields mean no context is published — unknown
// authority stays unknown. It is a nonblocking atomic read.
//
// Instrumentation boundaries that span time (an admitted operation whose
// outcome is recorded after the boundary — a network round trip, request-
// body parsing) capture this at the boundary and record with the captured
// context via RecordWithAuthority, so an authority change DURING the
// operation never relabels the operation with an unrelated newer context.
func (r *Recorder) Authority() (clusterID, epochID string) {
	if r == nil {
		return "", ""
	}
	if a := r.authority.Load(); a != nil {
		return a.clusterID, a.epochID
	}
	return "", ""
}

// RecordWithAuthority validates and stores one event stamped with an
// EXPLICIT, operation-specific authority context — the context established
// at the operation's own boundary (an admission snapshot, a validated
// request context, a session context) — instead of the globally published
// context. This is the conservative association rule: where the operation
// established its own authority context, its telemetry preserves that
// context; where it did not, the event must be recorded as unknown rather
// than stamped with an unrelated newer context.
//
// An invalid field (oversized, non-UTF-8, control characters) is treated as
// empty — the event records that field as UNKNOWN rather than dropping the
// observation or injecting malformed authority material. An empty explicit
// context is NEVER replaced by the published context: unknown stays
// unknown. A nil or disabled recorder is a no-op; recording never blocks.
func (r *Recorder) RecordWithAuthority(ev Event, clusterID, epochID string) {
	if r == nil || !r.enabled {
		return
	}
	if !validAuthorityField(clusterID) {
		clusterID = ""
	}
	if !validAuthorityField(epochID) {
		epochID = ""
	}
	if err := ValidateEvent(&ev); err != nil {
		r.droppedInvalid.Add(1)
		return
	}
	if !r.mu.TryLock() {
		r.droppedContention.Add(1)
		return
	}
	r.recordLockedWithAuthority(&ev, clusterID, epochID)
}

// Counters is a point-in-time snapshot of the cumulative accounting.
type Counters struct {
	Recorded          uint64            `json:"recorded"`
	EvictedCapacity   uint64            `json:"evicted_capacity"`
	EvictedAge        uint64            `json:"evicted_age"`
	DroppedContention uint64            `json:"dropped_contention"`
	DroppedInvalid    uint64            `json:"dropped_invalid"`
	ByKind            map[string]uint64 `json:"by_kind"`
}

// Counters returns the cumulative accounting snapshot. It is safe to call
// at any time and never blocks on the ring buffer (the counters are
// atomic). A nil recorder reports the disabled/empty state honestly.
func (r *Recorder) Counters() Counters {
	if r == nil {
		return Counters{ByKind: map[string]uint64{}}
	}
	c := Counters{
		Recorded:          r.recorded.Load(),
		EvictedCapacity:   r.evictedCapacity.Load(),
		EvictedAge:        r.evictedAge.Load(),
		DroppedContention: r.droppedContention.Load(),
		DroppedInvalid:    r.droppedInvalid.Load(),
		ByKind:            make(map[string]uint64, kindCount),
	}
	for k := Kind(0); k < kindCount; k++ {
		if n := r.byKind[k].Load(); n > 0 {
			c.ByKind[k.String()] = n
		}
	}
	return c
}

// Page is a bounded result of an incremental or snapshot read.
//
// StreamRestarted reports that the requested stream identity is NOT this
// process's current stream (a previous stream cannot be continued — the
// process restarted or the identity was wrong). Events are always returned
// oldest-first within the current stream. See the package documentation
// "Cursor and incremental retrieval semantics" for the complete boundary
// behavior.
type Page struct {
	// Enabled reports whether collection is active on this recorder.
	Enabled bool `json:"enabled"`
	// StreamID is this recorder's current stream identity.
	StreamID string `json:"stream_id"`
	// NodeID is the local replica's logical identity ("" = unknown).
	NodeID string `json:"node_id,omitempty"`

	// Events holds at most the requested limit, oldest-first.
	Events []Event `json:"events"`

	// Retained range ("" / 0 when nothing is retained). FirstSeq and
	// LastSeq describe the CURRENT retention window and are reported even
	// when the page itself is empty — a consumer must never infer the
	// retention window from the returned events alone.
	FirstSeq uint64 `json:"first_seq,omitempty"`
	LastSeq  uint64 `json:"last_seq,omitempty"`
	Count    int    `json:"count"`
	Capacity int    `json:"capacity"`

	// GapBeforeCursor reports that history between the requested cursor and
	// FirstSeq was lost (evicted or expired) and is NOT included — either
	// because retained events after the gap exist or because ALL events
	// after the cursor were lost (empty retained history). Missing history
	// is never silently represented as complete history.
	GapBeforeCursor bool `json:"gap_before_cursor,omitempty"`
	// StreamRestarted reports that the requested stream identity differs
	// from the current one.
	StreamRestarted bool `json:"stream_restarted,omitempty"`

	// HasMore reports that additional retained events exist beyond this
	// page. For an incremental read, continue with afterSeq = NextSeq. For
	// a fresh snapshot, older retained events were trimmed from the page
	// and are NOT retrievable via forward cursors (re-read the same stream
	// incrementally with an explicit zero cursor to walk it from its
	// beginning). A snapshot NEVER implies complete history.
	HasMore bool `json:"has_more,omitempty"`
	// NextSeq is the continuation cursor for incremental retrieval: the Seq
	// of the last event returned when HasMore truncated the page by limit.
	// It is 0 when no continuation is possible.
	NextSeq uint64 `json:"next_seq,omitempty"`

	// Counters is the cumulative accounting at read time.
	Counters Counters `json:"counters"`
}

// maxReadLimit bounds the number of events returned by a single read
// (defense in depth; the ring capacity also bounds it).
const maxReadLimit = 512

// EventsAfter returns a bounded page of retained events according to the
// documented cursor semantics (see the package documentation). limit is
// clamped to [1, maxReadLimit]; limit <= 0 selects the default snapshot
// behavior of up to maxReadLimit newest events (see Snapshot for the
// idiomatic recent-events read).
//
// ifStreamID, when non-empty, must match the current stream identity: a
// mismatch reports StreamRestarted (the previous stream cannot be
// continued) and returns no events.
//
// Read mode is decided by the pair (ifStreamID, afterSeq):
//
//   - ifStreamID == "" and afterSeq == 0: FRESH SNAPSHOT — the newest
//     retained events; HasMore reports uncollected older history.
//   - otherwise: INCREMENTAL read. A non-empty ifStreamID establishes the
//     stream identity, so afterSeq == 0 is a valid zero cursor meaning
//     "from the beginning of this stream" — this is how a previously
//     observed EMPTY stream is completed when a burst later arrives, and
//     how a page larger than the limit is drained via NextSeq continuation.
//     afterSeq > 0 selects retained events with Seq strictly greater than
//     the cursor, oldest-first; lost history between the cursor and the
//     oldest retained event is reported explicitly via GapBeforeCursor.
func (r *Recorder) EventsAfter(ifStreamID string, afterSeq uint64, limit int) Page {
	if r == nil {
		return Page{Counters: Counters{ByKind: map[string]uint64{}}}
	}
	if limit <= 0 || limit > maxReadLimit {
		limit = maxReadLimit
	}
	page := Page{
		Enabled:  r.enabled,
		StreamID: r.streamID,
		NodeID:   r.nodeID,
		Events:   []Event{},
		// Capacity describes the configured ring even when collection is
		// disabled or nothing is retained, so consumers see the honest
		// retention configuration.
		// #nosec G115: capU is constructor-validated <= MaxCapacity (8192).
		Capacity: int(r.capU),
	}
	// A replacement process has a new stream identity even when collection
	// is disabled. Report the restart before returning the disabled page.
	if ifStreamID != "" && ifStreamID != r.streamID {
		page.StreamRestarted = true
		page.Counters = r.Counters()
		return page
	}
	if !r.enabled {
		page.Counters = r.Counters()
		return page
	}

	// A non-empty ifStreamID that passed the restart check above
	// establishes the stream identity: a zero cursor is then a VALID zero
	// cursor ("from the beginning of this stream"), not a snapshot request.
	streamKnown := ifStreamID != ""
	page.Events = r.collectPageLocked(streamKnown, afterSeq, limit, &page)
	page.Counters = r.Counters()
	return page
}

// Snapshot returns the newest retained events (oldest-first within the
// page), bounded by limit, plus the retained range and counters. It is the
// idiomatic read for "show me recent activity". A snapshot never implies
// complete history: HasMore reports when older retained events were
// trimmed.
func (r *Recorder) Snapshot(limit int) Page {
	return r.EventsAfter("", 0, limit)
}

// collectPageLocked acquires the buffer lock, prunes expired events, and
// collects the page contents described by EventsAfter. It always releases
// the lock. There is deliberately no panic recovery here: the fixed-length
// backing storage and the documented cursor arithmetic make internal
// panics impossible by construction, and masking a defect with recover()
// would hide a broken invariant rather than surface it.
func (r *Recorder) collectPageLocked(streamKnown bool, afterSeq uint64, limit int, page *Page) []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Prune expired events before reading (lazy retention enforcement).
	// Pruning mutates state, so it runs under the write lock.
	r.pruneLocked()
	first, last, count := r.rangeLocked()
	page.FirstSeq, page.LastSeq, page.Count = first, last, count

	if afterSeq == 0 && !streamKnown {
		// Fresh snapshot (no established stream, no cursor): the newest
		// min(count, limit) retained events, oldest-first. HasMore reports
		// uncollected older history; a snapshot never implies completeness
		// and has no forward continuation cursor — the uncollected older
		// history is reachable by an incremental read on this stream with
		// an explicit zero cursor.
		// #nosec G115: count is bounded by capU <= MaxCapacity.
		page.HasMore = uint64(count) > uint64(limit)
		return r.collectNewestLocked(limit)
	}

	if count == 0 {
		// Nothing is retained. If the cursor predates the LAST RECORDED
		// sequence, events after the cursor existed and were ALL lost
		// (expired): report the loss explicitly rather than pretending the
		// history never existed. nextSeq-1 is the last recorded sequence;
		// it is 0 for a never-written stream, where no cursor can predate
		// history.
		page.GapBeforeCursor = afterSeq < r.nextSeq-1
		return []Event{}
	}

	if afterSeq >= last {
		// The cursor is at or ahead of the recorded stream: nothing new and
		// no gap. This also covers afterSeq == math.MaxUint64 without any
		// overflow-prone arithmetic (the increment below is performed only
		// after establishing afterSeq < last <= math.MaxUint64).
		return []Event{}
	}
	start := afterSeq + 1 // safe: afterSeq < last, so no uint64 overflow.
	if start < first {
		// The cursor predates retained history: events between the cursor
		// and FirstSeq were lost. Report the gap explicitly and return what
		// IS retained. Missing history is never silently represented as
		// complete history. (A cursor immediately preceding FirstSeq —
		// start == first — is NOT a gap: nothing between them was lost.)
		page.GapBeforeCursor = true
		start = first
	}
	// limit is clamped to [1, maxReadLimit] at entry: this conversion cannot
	// overflow.
	// #nosec G115: limit is clamped to [1, maxReadLimit] (512).
	lim := uint64(limit)
	n := last - start + 1
	if lim < n {
		// The page is truncated by limit: report the continuation state so
		// consumers can page forward deterministically.
		page.HasMore = true
		page.NextSeq = start + lim - 1
		n = lim
	}
	out := make([]Event, 0, n)
	for s := start; s < start+n; s++ {
		out = append(out, r.buf[(s-1)%r.capU])
	}
	return out
}

// rangeLocked returns (firstSeq, lastSeq, count) of the retained events.
// Sequence numbers are assigned only to successfully recorded events, so
// the retained range is contiguous: [nextSeq-count, nextSeq-1].
// It must be called with r.mu held.
func (r *Recorder) rangeLocked() (uint64, uint64, int) {
	if r.count == 0 {
		return 0, 0, 0
	}
	// count never exceeds the constructor-validated capacity (<= 8192).
	// #nosec G115: count is bounded by the ring capacity.
	return r.nextSeq - r.count, r.nextSeq - 1, int(r.count)
}

// collectNewestLocked returns the newest min(count, limit) retained events,
// oldest-first. It must be called with r.mu held.
func (r *Recorder) collectNewestLocked(limit int) []Event {
	// n = min(count, limit): count is bounded by the constructor-validated
	// capacity (<= 8192) and limit by the caller's [1, maxReadLimit] clamp,
	// so the conversion below cannot overflow.
	// #nosec G115: n is min(count, limit) — bounded and non-negative.
	n := int(r.count)
	if n > limit {
		n = limit
	}
	// #nosec G115: n = min(count, limit) — bounded (<= 8192) and non-negative.
	un := uint64(n)
	out := make([]Event, 0, n)
	// Newest events: the last n sequences (nextSeq-n .. nextSeq-1); sequence
	// s lives at physical slot (s-1) % capU.
	for s := r.nextSeq - un; s < r.nextSeq; s++ {
		out = append(out, r.buf[(s-1)%r.capU])
	}
	return out
}

// pruneLocked removes events older than the retention window, clearing each
// removed slot and counting it in evictedAge. It must be called with r.mu
// held. Pruning is chronological: the ring is scanned from the oldest end
// and stops at the first event still within the window (timestamps within
// a stream are non-decreasing because they come from one process clock;
// pruning stops conservatively at the first in-window event).
//
// Clearing each expired slot preserves the storage invariant documented in
// the package docs: every non-zero slot corresponds to exactly one retained
// event, so subsequent fixed-slot writes can never encounter stale data or
// need to grow the backing storage.
func (r *Recorder) pruneLocked() {
	if r.count == 0 {
		return
	}
	cutoff := r.now().Add(-r.retention)
	for r.count > 0 {
		// The oldest retained sequence is nextSeq-count and lives at
		// slot (seq-1) % capU.
		oldestIdx := (r.nextSeq - r.count - 1) % r.capU
		if !r.buf[oldestIdx].Timestamp.Before(cutoff) {
			return
		}
		// Clear the oldest slot and drop it from the retained range.
		r.buf[oldestIdx] = Event{}
		r.count--
		r.evictedAge.Add(1)
	}
}

// Record validates and stores one event. It NEVER blocks and NEVER returns
// an error that callers must act on: invalid events are counted and
// discarded, and a momentarily busy recorder drops the event and counts it
// (the producer must not wait on readers or other writers).
//
// The Recorder assigns StreamID, Seq, Timestamp (UTC), NodeID, and the
// authority context (ClusterID, EpochID); callers must not set them. A nil
// or disabled recorder is a no-op.
func (r *Recorder) Record(ev Event) {
	if r == nil || !r.enabled {
		return
	}
	if err := ValidateEvent(&ev); err != nil {
		r.droppedInvalid.Add(1)
		return
	}
	if !r.mu.TryLock() {
		// The recorder is momentarily busy (a reader or another producer
		// holds the lock). The producer path never waits: drop and count.
		r.droppedContention.Add(1)
		return
	}
	r.recordLocked(&ev)
}

// recordLocked stamps the validated event with the published authority
// context and stores it via storeLocked. It must be called with r.mu held.
func (r *Recorder) recordLocked(ev *Event) {
	defer r.mu.Unlock()
	// Stamp the authority context established at record time. Events
	// recorded while no context was published carry empty (unknown) fields;
	// a later SetAuthority never relabels them. The recorder ALWAYS assigns
	// the authority fields (caller-provided values are never preserved).
	if a := r.authority.Load(); a != nil {
		ev.ClusterID = a.clusterID
		ev.EpochID = a.epochID
	} else {
		ev.ClusterID = ""
		ev.EpochID = ""
	}
	r.storeLocked(ev)
}

// recordLockedWithAuthority stores a validated event under an explicit,
// operation-specific authority context (see RecordWithAuthority). It must
// be called with r.mu held.
func (r *Recorder) recordLockedWithAuthority(ev *Event, clusterID, epochID string) {
	defer r.mu.Unlock()
	ev.ClusterID = clusterID
	ev.EpochID = epochID
	r.storeLocked(ev)
}

// storeLocked writes the validated, stamped event into its fixed
// modulo-capacity slot. It must be called with r.mu held by the caller (the
// recordLocked* wrappers own the lock). There is no append path and no
// panic recovery: the backing storage has exactly capU slots (allocated in
// NewRecorder), sequence numbers start at 1, and the slot index
// (nextSeq-1) % capU is therefore always in range by construction.
func (r *Recorder) storeLocked(ev *Event) {
	r.pruneLocked()
	ev.StreamID = r.streamID
	ev.NodeID = r.nodeID
	ev.Timestamp = r.now().UTC()
	ev.Seq = r.nextSeq
	slot := (r.nextSeq - 1) % r.capU
	if r.count == r.capU {
		// Rolling retention: the ring is full, so this write overwrites the
		// OLDEST retained event (the occupant of this slot). The loss is
		// accounted explicitly — this is the intentional refinement over
		// the original drop-newest design.
		r.evictedCapacity.Add(1)
	} else {
		// The ring is not yet full: this slot is free (zero Event — the
		// storage invariant guarantees no stale retained data here) and the
		// retained count grows.
		r.count++
	}
	r.buf[slot] = *ev
	r.nextSeq++
	r.recorded.Add(1)
	r.byKind[ev.Kind].Add(1)
}

// ValidateEvent enforces the bounded-field and typed-enum invariants. It is
// exported so remote-response consumers (the peer telemetry client) can
// apply the SAME validation defensively to pages received over the network
// instead of trusting the wire format.
//
// Oversized or malformed events are rejected (never truncated into
// recording): the Recorder counts them as invalid and discards them.
func ValidateEvent(ev *Event) error {
	// Enum bounds include the lower side: negative enum values are invalid,
	// not merely "unknown".
	if ev.Kind <= KindUnknown || ev.Kind >= kindCount {
		return errInvalid("event kind out of range")
	}
	if ev.Outcome <= OutcomeUnknown || ev.Outcome > OutcomeComplete {
		return errInvalid("event outcome out of range")
	}
	if len(ev.MessageID) > 0 && !isCanonicalUUID(ev.MessageID) {
		return errInvalid("message ID is not a canonical UUID")
	}
	// Required fields per event kind: kinds whose contract is bound to a
	// specific message or transition must carry the identifiers.
	switch ev.Kind {
	case KindMessageLocal, KindGossipDelivery, KindGossipInbound:
		if !isCanonicalUUID(ev.MessageID) {
			return errInvalid("kind %s requires a canonical message ID", ev.Kind)
		}
	case KindLifecycle:
		if ev.PrevState == "" || ev.NewState == "" {
			return errInvalid("lifecycle events require both transition states")
		}
	}
	if len(ev.Peer) > maxIDBytes {
		return errInvalid("peer identity exceeds %d bytes", maxIDBytes)
	}
	if len(ev.Reason) > maxReasonBytes {
		return errInvalid("reason exceeds %d bytes", maxReasonBytes)
	}
	if len(ev.PrevState) > maxStateBytes || len(ev.NewState) > maxStateBytes {
		return errInvalid("lifecycle state name exceeds %d bytes", maxStateBytes)
	}
	if !validAuthorityField(ev.ClusterID) {
		return errInvalid("cluster identity exceeds %d bytes or contains control characters", maxAuthorityBytes)
	}
	if !validAuthorityField(ev.EpochID) {
		return errInvalid("epoch identity exceeds %d bytes or contains control characters", maxAuthorityBytes)
	}
	if ev.Attempt < 0 {
		return errInvalid("attempt is negative")
	}
	// EVERY count field is checked — a negative aggregate is malformed
	// regardless of which field carries it.
	for _, n := range []int{ev.Counts.Inventoried, ev.Counts.Missing, ev.Counts.Fetched,
		ev.Counts.Inserted, ev.Counts.AlreadyPresent, ev.Counts.Expired, ev.Counts.Conflicts,
		ev.Counts.PagesCompleted, ev.Counts.PeersSynchronized} {
		if n < 0 {
			return errInvalid("negative count in event detail")
		}
	}
	return nil
}

// isCanonicalUUID reports whether s is a canonical 8-4-4-4-12 lowercase
// or uppercase hex UUID string (36 bytes). This mirrors the repository's
// canonical-identifier discipline without importing the store package
// (telemetry stays dependency-free).
func isCanonicalUUID(s string) bool {
	if len(s) != maxMessageIDBytes {
		return false
	}
	dash := [4]int{8, 13, 18, 23}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isDash := false
		for _, d := range dash {
			if i == d {
				if c != '-' {
					return false
				}
				isDash = true
				break
			}
		}
		if isDash {
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// sanitizeReason bounds and sanitizes a diagnostic reason for safe
// recording: control characters become spaces, whitespace runs collapse,
// and the result is truncated to maxReasonBytes bytes on a rune boundary.
// Instrumentation sites with developer-authored or interpolated text should
// pass reasons through this helper; raw remote response bodies must never be
// recorded even after sanitization.
func sanitizeReason(s string) string {
	if s == "" {
		return ""
	}
	var b []rune
	prevSpace := false
	for _, r := range s {
		if unicode.IsControl(r) {
			r = ' '
		}
		if r == ' ' {
			if prevSpace {
				continue
			}
			prevSpace = true
		} else {
			prevSpace = false
		}
		b = append(b, r)
	}
	out := string(b)
	// Truncate to the byte bound on a rune boundary so the result is
	// always valid UTF-8 within maxReasonBytes.
	if len(out) > maxReasonBytes {
		cut := maxReasonBytes
		for cut > 0 && !utf8.RuneStart(out[cut]) {
			cut--
		}
		out = out[:cut]
	}
	return out
}

// SanitizeReason exposes the reason sanitizer to instrumentation sites in
// other packages (they must not record arbitrary internal error strings).
func SanitizeReason(s string) string { return sanitizeReason(s) }
