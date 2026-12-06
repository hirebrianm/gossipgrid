package web

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"gossipgrid/internal/peertls"
	"gossipgrid/internal/telemetry"
)

// Native event telemetry aggregation (Milestone 6B Stage 2).
//
// The telemetry aggregator reuses the Milestone 6B Stage 1 cluster-view
// machinery and bounds: the same shared membership construction
// (buildClusterMembership), the same outcome classification constants and
// peer-error classifier, the same documented resource bounds (at most
// maxConcurrentAggregations simultaneous aggregations with prompt busy
// rejection, a bounded worker pool of at most maxConcurrentPeers workers,
// a process-wide in-flight peer-request semaphore of maxConcurrentPeers,
// a 3s per-peer timeout, a 9s aggregation budget below the public server's
// 10s WriteTimeout, membership capped at maxMembershipRows with explicit
// omission accounting), and the same shutdown cancellation contract.
//
// The aggregation is strictly read-only and diagnostic: it never affects
// replication, lifecycle, storage, or authorization, and a peer that
// cannot be observed is represented with an explicit outcome — never as a
// fabricated empty stream, and never over an insecure fallback.
//
// Web-API event bounds (browser-facing, deliberately tighter than the peer
// endpoint's bounds so the aggregate response stays bounded):
//
//   - defaultWebTelemetryLimit (20) events per replica when the request
//     carries no valid limit parameter;
//   - maxWebTelemetryLimit (100) events per replica, hard-clamped by the
//     aggregator. With the membership cap the aggregate response is
//     bounded by maxMembershipRows * maxWebTelemetryLimit events.
//
// Incremental collection (Milestone 6B Stage 2): the endpoint is stateless
// — the browser carries per-source cursors and resends them with every
// poll. Every cursor representation is bounded at the HTTP boundary
// before the aggregator or the peer transport ever sees it:
//
//   - maxWebTelemetryCursors bounds the number of cursors per request;
//   - the identity, expected-stream-identity, and sequence fields are
//     length-/type-bound (see parseTelemetryCursors).
//
// Destinations are resolved EXCLUSIVELY from the authorized discovery
// snapshot (the shared membership construction): a cursor is never a
// destination, and cursors for identities outside the membership are
// ignored — the endpoint never dials an arbitrary network address.
//
// OVERALL RESPONSE BOUND (public telemetry API): one response carries at
// most maxMembershipRows (64) replica rows; at most maxWebTelemetryLimit
// (100) events per row; every event field is length-bounded and validated
// at record time. Work per request is bounded by the shared diagnostic
// budget: at most maxConcurrentAggregations (2) aggregations run at once
// across BOTH diagnostic endpoints, at most maxConcurrentPeers (5)
// in-flight diagnostic peer requests across both endpoints, a 3s
// per-peer timeout, and a 9s aggregation budget below the public
// server's 10s WriteTimeout. There is no queue: excess work is rejected
// promptly.
//
// HONEST PARTIAL RESULTS: a response never presents an incomplete
// observation as complete — PartialAggregation is set when any member was
// omitted (membership cap), unobservable, or missing from discovery
// (MissingCount), OmittedMemberCount accounts explicitly for capped rows,
// every row carries an explicit observation outcome, and every telemetry
// page carries its own retained range, gap/restart reporting, and
// continuation state (HasMore/NextSeq) instead of implying complete
// history.
const (
	defaultWebTelemetryLimit = 20
	maxWebTelemetryLimit     = 100

	// maxWebTelemetryCursors bounds the number of per-replica cursors a
	// single request may carry. A cursor beyond the membership cap can
	// never resolve to a destination (destinations come exclusively from
	// the authorized discovery snapshot), so the bound matches the cap.
	maxWebTelemetryCursors = maxMembershipRows

	// maxWebTelemetryIdentityBytes bounds a cursor's replica-identity
	// field (a canonical pod identity is at most a full DNS name).
	maxWebTelemetryIdentityBytes = 253

	// maxWebTelemetryStreamIDBytes bounds a cursor's expected-stream-
	// identity field, matching the peer endpoint's stream_id bound.
	maxWebTelemetryStreamIDBytes = 64
)

// TelemetryCursor is one browser-supplied incremental cursor, keyed by the
// SOURCE replica identity — never by the serving web replica. Kubernetes
// load balancing may route consecutive polls to different replicas; the
// server holds no cursor state, so identity-keyed cursors stay valid
// across observer changes.
//
// AfterSeq is the last sequence the browser has collected for that source
// stream. StreamID is the expected stream identity from the previous
// observation ("" = none), so a stream restart is detected explicitly and
// a previous stream can never be silently continued. A NON-EMPTY StreamID
// establishes the stream, making AfterSeq == 0 a valid zero cursor ("from
// the beginning of this stream" — including a stream that was EMPTY when
// first observed); only StreamID == "" with AfterSeq == 0 selects fresh-
// snapshot mode (the newest events).
type TelemetryCursor struct {
	AfterSeq uint64
	StreamID string
}

// errTelemetryAggregationBusy is returned when the bounded number of
// simultaneous telemetry aggregations is already running. Excess requests
// are rejected promptly (HTTP 503); there is no waiting queue. It mirrors
// the cluster view's errAggregationBusy contract.
var errTelemetryAggregationBusy = errors.New("telemetry aggregation is busy")

// TelemetryView is the bounded, read-only telemetry aggregation returned
// by GET /api/telemetry. Replicas are deterministically ordered: the local
// replica first (when present), then all other members by identity — the
// order never depends on observation completion order.
type TelemetryView struct {
	// Local collection state (the honest, in-process view). Enabled is
	// false when collection is disabled — the response then carries the
	// disabled state explicitly, never fabricated data.
	Enabled    bool   `json:"enabled"`
	NodeID     string `json:"node_id,omitempty"`
	StreamID   string `json:"stream_id,omitempty"`
	Capacity   int    `json:"capacity"`
	EventLimit int    `json:"event_limit"`

	// Authority is the authority classification context: whether lifecycle
	// protection is enabled and the currently established cluster/epoch
	// identities (empty = unknown). The browser distinguishes current-
	// authority activity (an event's authority equals this context),
	// historical-authority activity (nonempty but different), unknown
	// authority (empty event fields), and lifecycle-disabled operation
	// (LifecycleEnabled false). Zero value = lifecycle disabled / unknown.
	Authority TelemetryAuthorityView `json:"authority"`

	// AggregatedAt is the aggregation timestamp (UTC, RFC3339).
	AggregatedAt string `json:"aggregated_at"`

	// OmittedMemberCount accounts explicitly for membership rows excluded
	// by the maxMembershipRows cap (never silently dropped).
	OmittedMemberCount int `json:"omitted_member_count,omitempty"`

	// Outcome-classified summary counts, mirroring the cluster-view
	// semantics: observed counts successful peer reads; unavailable counts
	// observations that could not be completed or were prevented locally;
	// missing counts expected replicas with no discovery information.
	ObservedCount      int  `json:"observed_count"`
	UnavailableCount   int  `json:"unavailable_count"`
	MissingCount       int  `json:"missing_count"`
	PartialAggregation bool `json:"partial_aggregation"`

	// Replicas is deterministically ordered (local first, then by identity).
	Replicas []TelemetryReplicaView `json:"replicas"`
}

// TelemetryAuthorityView is the authority classification context reported
// with every aggregation. It lets the browser (and the Stage 3 history
// interface) classify each retained event WITHOUT guessing:
//
//   - current-authority activity: the event's cluster/epoch identities
//     equal this context (both nonempty and matching);
//   - historical-authority activity: the event's identities are nonempty
//     but differ from this context (the event was recorded under a
//     previous authority — inspectable, never presented as current-epoch
//     evidence);
//   - unknown authority: the event's identity fields are empty;
//   - lifecycle-disabled operation: LifecycleEnabled is false (no authority
//     context exists on the serving replica; unknown stays unknown).
//
// The zero value reports lifecycle-disabled with unknown authority —
// never a fabricated context.
type TelemetryAuthorityView struct {
	// LifecycleEnabled reports whether lifecycle protection is enabled on
	// the serving replica.
	LifecycleEnabled bool `json:"lifecycle_enabled"`
	// ClusterID and EpochID are the currently established authority
	// identities ("" = unknown — current authority could not be
	// established). An INCOMPLETE identity (only one of the two fields)
	// is never reported: it cannot be classified as current and is
	// blanked to unknown.
	ClusterID string `json:"cluster_id,omitempty"`
	EpochID   string `json:"epoch_id,omitempty"`
}

// classifyTelemetryAuthority normalizes one authority-source reading into
// the response view. An INCOMPLETE identity (only one of cluster/epoch
// nonempty) can never be classified as current: both fields are blanked to
// unknown, preserving the lifecycle-enabled flag.
func classifyTelemetryAuthority(lifecycleEnabled bool, clusterID, epochID string) TelemetryAuthorityView {
	if clusterID == "" || epochID == "" {
		clusterID, epochID = "", ""
	}
	return TelemetryAuthorityView{
		LifecycleEnabled: lifecycleEnabled,
		ClusterID:        clusterID,
		EpochID:          epochID,
	}
}

// TelemetryReplicaView is one membership row in the telemetry aggregation.
// The observation outcome is independent of the member's discovery state:
// a replica that failed its telemetry query is still a discovered member.
type TelemetryReplicaView struct {
	Identity       string `json:"identity"`
	NodeID         string `json:"node_id,omitempty"`
	IsLocal        bool   `json:"is_local"`
	DiscoveryState string `json:"discovery_state"`

	// ObservationOutcome is one of the cluster-view outcome constants
	// (observed, unreachable, incomplete, peer_rejected, local_blocked,
	// invalid_response, not_attempted, missing_discovery). DiagnosticReason
	// is bounded, sanitized, and never includes raw remote response bodies.
	ObservationOutcome string `json:"observation_outcome"`
	DiagnosticReason   string `json:"diagnostic_reason,omitempty"`

	// Telemetry is the peer's bounded telemetry page (nil when the peer
	// was not successfully observed). It carries the peer's enabled state,
	// stream identity, retained range, recent events, explicit
	// gap/stream-restart reporting, and cumulative loss accounting.
	Telemetry *telemetry.Page `json:"telemetry,omitempty"`

	// ObservedAt is the observation timestamp (when observed).
	ObservedAt string `json:"observed_at,omitempty"`
}

// TelemetryAggregator performs bounded, read-only telemetry aggregation
// across the cluster membership. It is safe for concurrent use and follows
// the ClusterViewAggregator's admission, budget, worker-pool, and shutdown
// contracts.
type TelemetryAggregator struct {
	// localNodeID is the local replica's configured identity (used for
	// membership canonicalization, exactly as the cluster view uses the
	// local diagnostics' NodeID).
	localNodeID string

	// localTelemetry returns the local recorder's bounded page for the
	// given incremental cursor (a non-empty streamID establishes the
	// stream, so afterSeq == 0 reads it from its beginning; only an empty
	// streamID with afterSeq == 0 selects fresh-snapshot mode).
	// Must be non-nil (a nil-safe recorder yields the honest disabled page).
	localTelemetry func(afterSeq uint64, streamID string, limit int) telemetry.Page

	// discoverySnapshot returns the current discovery snapshot. Must be
	// non-nil.
	discoverySnapshot func() ClusterViewDiscovery

	// queryPeerTelemetry queries a single peer's telemetry page over mTLS.
	// The expectedIdentity argument is the FULL authorized DNS certificate
	// identity constructed by the aggregator (the same mapping the
	// production peer transport requires) — never anything derived from a
	// request-supplied cursor. afterSeq/streamID carry the browser's
	// incremental cursor for the SOURCE replica. Must be non-nil when
	// remote observation is enabled.
	queryPeerTelemetry func(ctx context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error)

	// identitySuffix is the configured peer certificate identity suffix.
	identitySuffix string

	// remoteObsEnabled is false when peer TLS is disabled on this replica:
	// remote observations cannot be performed and are reported as locally
	// blocked (never as confirmed network failures).
	remoteObsEnabled bool

	// now returns the current time (nil uses time.Now).
	now func() time.Time

	// authoritySource returns the authority classification context for the
	// response: whether lifecycle protection is enabled on the serving
	// replica and the currently established cluster/epoch identities,
	// derived from the controller's coherent authorization snapshot (read
	// before AND after the remote observation; a change during the
	// aggregation yields conservative uncertainty). Optional (nil =
	// zero-value Authority: lifecycle disabled / unknown — never a
	// fabricated context). Set once before first use via SetAuthoritySource.
	authoritySource func() (lifecycleEnabled bool, clusterID, epochID string)

	// diag owns the diagnostic budget: the bounded peer-request semaphore and
	// aggregation-admission semaphore (Milestone 6B Stage 2). By default the
	// aggregator owns a PRIVATE budget; the composition root shares ONE
	// DiagnosticResources instance across the cluster-view and telemetry
	// aggregators so the combined process-wide limits hold across both
	// endpoints (see DiagnosticResources). It is set once before first use
	// via SetDiagnosticResources and never mutated afterwards.
	diag *DiagnosticResources

	// perPeerTimeout bounds a single peer telemetry request (default 3s);
	// never mutated after construction.
	perPeerTimeout time.Duration

	// aggregationTimeout bounds the whole aggregation (default 9s, below
	// the public HTTP server's 10s WriteTimeout); never mutated after
	// construction.
	aggregationTimeout time.Duration

	// shutdownCh is closed by Shutdown to cancel in-flight aggregations at
	// application shutdown; shutdownOnce makes Shutdown idempotent.
	shutdownCh   chan struct{}
	shutdownOnce sync.Once
}

// telemetryJob is one unit of remote observation work: each job owns
// exactly one replica row and its worker applies the result directly to
// that row (no cross-goroutine result aggregation). afterSeq/streamID are
// the browser's incremental cursor for this SOURCE replica: a non-empty
// streamID establishes the stream (afterSeq == 0 then reads it from its
// beginning); only the empty/zero pair selects fresh-snapshot mode.
type telemetryJob struct {
	rv               *TelemetryReplicaView
	dialAddr         string
	expectedIdentity string
	afterSeq         uint64
	streamID         string
}

// NewTelemetryAggregator creates a telemetry aggregator with the given
// dependencies. All function parameters must be non-nil. It is exported so
// main.go can wire the production peer client and discovery manager into
// the web handler.
//
// remoteObsEnabled must be true only when the peer client passed via
// queryPeerTelemetry is fully initialized (credentials loaded, epoch
// providers and request timeout configured).
func NewTelemetryAggregator(
	localNodeID string,
	localTelemetry func(afterSeq uint64, streamID string, limit int) telemetry.Page,
	discoverySnapshot func() ClusterViewDiscovery,
	queryPeerTelemetry func(ctx context.Context, dialAddr, expectedIdentity string, limit int, afterSeq uint64, streamID string) (*telemetry.Page, error),
	identitySuffix string,
	remoteObsEnabled bool,
	now func() time.Time,
) *TelemetryAggregator {
	if now == nil {
		now = time.Now
	}
	return &TelemetryAggregator{
		localNodeID:        localNodeID,
		localTelemetry:     localTelemetry,
		discoverySnapshot:  discoverySnapshot,
		queryPeerTelemetry: queryPeerTelemetry,
		identitySuffix:     identitySuffix,
		remoteObsEnabled:   remoteObsEnabled,
		now:                now,
		diag:               NewDiagnosticResources(),
		perPeerTimeout:     defaultPerPeerTimeout,
		aggregationTimeout: defaultAggregationTimeout,
		shutdownCh:         make(chan struct{}),
	}
}

// SetDiagnosticResources shares a DiagnosticResources budget with this
// aggregator (Milestone 6B Stage 2). The composition root calls it once —
// before the aggregator serves any request — to make the telemetry and
// cluster-view aggregators share a single process-wide budget so the
// combined concurrency limits (maxConcurrentAggregations aggregations,
// maxConcurrentPeers peer requests) hold across BOTH endpoints. It must not
// be called concurrently with aggregation. Passing nil keeps the aggregator's
// private budget.
func (a *TelemetryAggregator) SetDiagnosticResources(res *DiagnosticResources) {
	if res != nil {
		a.diag = res
	}
}

// SetAuthoritySource installs the authority classification source (the
// composition root calls it once, before the aggregator serves any
// request). The source reports whether lifecycle protection is enabled and
// the currently established cluster/epoch identities, derived from the
// controller's coherent authorization snapshot (metadata freshness and
// authority validity included) — NOT from the recorder's cached published
// context, which may be stale. The source is read BEFORE and AFTER the
// remote observation: an authority change during the aggregation yields
// conservative uncertainty (unknown identities). Incomplete identities are
// blanked to unknown (classifyTelemetryAuthority). Passing nil keeps the
// zero-value Authority (lifecycle disabled / unknown — never a fabricated
// context).
func (a *TelemetryAggregator) SetAuthoritySource(fn func() (lifecycleEnabled bool, clusterID, epochID string)) {
	a.authoritySource = fn
}

// Shutdown cancels every in-flight telemetry aggregation. It is called at
// application shutdown so diagnostic work does not outlive the process; it
// does NOT change HTTP graceful-shutdown semantics. Shutdown is idempotent
// and never blocks.
func (a *TelemetryAggregator) Shutdown() {
	a.shutdownOnce.Do(func() { close(a.shutdownCh) })
}

// Telemetry builds the telemetry view: the local bounded page composed
// with bounded peer telemetry observations over the shared cluster
// membership. It follows the cluster view's ordering and termination
// guarantees: the budget starts before admission, admission is
// non-blocking (busy rejection), remote observations use a bounded worker
// pool with a process-wide request semaphore, every worker terminates on
// cancellation, rows are deterministically ordered, membership is capped
// with explicit omission accounting, and the returned view is never
// mutated after the call returns.
//
// cursors carries the browser's per-SOURCE-replica incremental cursors,
// keyed by canonical replica identity. It is strictly read state: the
// aggregator keeps nothing between calls, destinations are resolved
// exclusively from the authorized discovery snapshot, and cursors for
// identities outside the membership are ignored. Each row's page carries
// the explicit retained range, continuation state (HasMore/NextSeq),
// gaps, and stream changes — a truncated page never implies complete
// history, and bounded catch-up (following NextSeq across polls) is the
// consumer's responsibility.
func (a *TelemetryAggregator) Telemetry(ctx context.Context, limit int, cursors map[string]TelemetryCursor) (*TelemetryView, error) {
	// Clamp the per-replica event bound (web-API bounds; the peer
	// endpoint bounds its own reads independently).
	if limit < 1 {
		limit = defaultWebTelemetryLimit
	}
	if limit > maxWebTelemetryLimit {
		limit = maxWebTelemetryLimit
	}

	// (1) The overall budget starts BEFORE admission to aggregate work.
	ctx, cancel := context.WithTimeout(ctx, a.aggregationTimeout)
	defer cancel()

	// (2) Bounded admission: reject excess requests promptly.
	select {
	case a.diag.aggSem <- struct{}{}:
		defer func() { <-a.diag.aggSem }()
	default:
		return nil, errTelemetryAggregationBusy
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Application shutdown cancels this aggregation (same watcher pattern
	// as the cluster view: bounded by the admission slots).
	shutdownWatch := make(chan struct{})
	defer close(shutdownWatch)
	go func() {
		select {
		case <-a.shutdownCh:
			cancel()
		case <-shutdownWatch:
		}
	}()

	// (3) Discovery snapshot and shared membership construction (the
	// Stage 1 cluster-view machinery): local first, deterministic identity
	// order, capped with explicit omission accounting.
	disc := a.discoverySnapshot()
	entries, localID, _, omitted := buildClusterMembership(
		a.identitySuffix,
		ClusterViewLocal{NodeID: a.localNodeID},
		disc,
	)

	// (4) The local page is read with the browser's cursor for the local
	// identity (snapshot mode when no cursor is present), exactly like
	// every remote row. Membership is built first so the cursor lookup
	// keys off the same canonical identity the response reports.
	localIdentity := localID
	if localIdentity == "" {
		localIdentity = a.localNodeID
	}
	localCursor := cursors[localIdentity]
	localPage := a.localTelemetry(localCursor.AfterSeq, localCursor.StreamID, limit)

	view := &TelemetryView{
		Enabled:      localPage.Enabled,
		NodeID:       firstNonEmpty(localPage.NodeID, localID),
		StreamID:     localPage.StreamID,
		Capacity:     localPage.Capacity,
		EventLimit:   limit,
		AggregatedAt: a.now().UTC().Format(time.RFC3339),
		Replicas:     make([]TelemetryReplicaView, 0, len(entries)),
	}
	view.OmittedMemberCount = omitted

	// The authority classification context is read BEFORE the remote
	// observation and re-read AFTER it (below): the browser compares each
	// event's recorded authority against this context to distinguish
	// current-authority from historical-authority activity. An authority
	// change DURING the aggregation yields conservative uncertainty
	// (unknown identities) rather than a context that no single point in
	// time actually held for the whole aggregation. A nil source reports
	// the honest zero value — lifecycle disabled / unknown.
	if a.authoritySource != nil {
		view.Authority = classifyTelemetryAuthority(a.authoritySource())
	}

	byIdentity := make(map[string]*TelemetryReplicaView, len(entries))
	for i := range entries {
		e := &entries[i]
		var rv TelemetryReplicaView
		if e.isLocal {
			rv = TelemetryReplicaView{
				Identity:           e.identity,
				NodeID:             localPage.NodeID,
				IsLocal:            true,
				DiscoveryState:     discoveryLocal,
				ObservationOutcome: outcomeObserved,
				Telemetry:          &localPage,
				ObservedAt:         view.AggregatedAt,
			}
		} else {
			rv = TelemetryReplicaView{
				Identity:           e.identity,
				DiscoveryState:     e.discoveryState,
				ObservationOutcome: outcomeNotAttempted,
				DiagnosticReason:   "observation not attempted (request cancelled or aggregation budget exhausted)",
			}
		}
		view.Replicas = append(view.Replicas, rv)
		byIdentity[e.identity] = &view.Replicas[len(view.Replicas)-1]
	}

	// (5) Classify remote rows that cannot be observed without a request
	// (the same explicit classifications as the cluster view), and collect
	// the rows that require one.
	remoteEntries := make([]memberEntry, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.isLocal {
			continue
		}
		var rv *TelemetryReplicaView
		switch {
		case e.discoveryState == discoveryMissing:
			rv = byIdentity[e.identity]
			rv.ObservationOutcome = outcomeMissingDiscovery
			rv.DiagnosticReason = "replica is expected but not discovered; no dial address available"
		case e.podIdentity == "":
			rv = byIdentity[e.identity]
			rv.ObservationOutcome = outcomeNotAttempted
			rv.DiagnosticReason = "discovered host is not a canonical GossipGrid pod identity; mTLS observation not attempted"
		case !a.remoteObsEnabled:
			rv = byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer TLS is disabled on this replica; remote telemetry observation unavailable"
		case a.identitySuffix == "":
			rv = byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer certificate identity suffix is not configured; remote telemetry observation unavailable"
		case a.queryPeerTelemetry == nil:
			rv = byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer telemetry client is not configured"
		default:
			remoteEntries = append(remoteEntries, *e)
		}
	}

	// (6) Dispatch the remote observations to a bounded worker pool,
	// each carrying the browser's cursor for that SOURCE replica.
	a.observeRemoteTelemetry(ctx, limit, cursors, remoteEntries, byIdentity)

	// Authority change during aggregation (the post-observation reading,
	// paired with the pre-observation one above): if the authority context
	// is no longer what it was when the aggregation started, report
	// conservative uncertainty — unknown identities under the current
	// lifecycle-enabled flag. Historical events remain inspectable under
	// their own recorded contexts.
	if a.authoritySource != nil {
		if after := classifyTelemetryAuthority(a.authoritySource()); after != view.Authority {
			view.Authority = TelemetryAuthorityView{LifecycleEnabled: after.LifecycleEnabled}
		}
	}

	// (7) Summary counts and partial-aggregation accounting.
	for i := range view.Replicas {
		rv := &view.Replicas[i]
		switch rv.ObservationOutcome {
		case outcomeObserved:
			view.ObservedCount++
		case outcomeMissingDiscovery:
			view.MissingCount++
		case outcomeUnreachable, outcomeIncomplete, outcomePeerRejected, outcomeLocalBlocked, outcomeInvalid, outcomeNotAttempted:
			view.UnavailableCount++
		}
	}
	// A membership observation is INCOMPLETE whenever any expected member
	// was not fully observed: omitted (budget/size truncation), unavailable
	// (observation failed or was not attempted), or missing from discovery
	// (no dial address exists at all). Each class independently marks the
	// aggregation partial — a missing member is a membership-observation
	// gap even when every observed member returned a complete page.
	view.PartialAggregation = omitted > 0 || view.UnavailableCount > 0 || view.MissingCount > 0
	return view, nil
}

// observeRemoteTelemetry dispatches the remote telemetry observations
// using the cluster view's bounded worker-pool pattern: at most
// maxConcurrentPeers workers per aggregation sharing a process-wide
// in-flight request semaphore; each job owns exactly one replica row;
// workers terminate on context cancellation; the call waits for worker
// termination (bounded by the aggregation budget) before returning.
func (a *TelemetryAggregator) observeRemoteTelemetry(ctx context.Context, limit int, cursors map[string]TelemetryCursor, remoteEntries []memberEntry, byIdentity map[string]*TelemetryReplicaView) {
	if len(remoteEntries) == 0 {
		return
	}

	jobs := make(chan telemetryJob, len(remoteEntries))
	for i := range remoteEntries {
		e := &remoteEntries[i]
		// The cursor is keyed by the canonical SOURCE identity. Cursors for
		// identities outside the membership never reach a job: destinations
		// (and expected identities) come exclusively from discovery, never
		// from request-supplied cursor material.
		cursor := cursors[e.identity]
		jobs <- telemetryJob{
			rv:               byIdentity[e.identity],
			dialAddr:         e.dialAddr,
			expectedIdentity: peertls.ExpectedPeerDNSIdentity(e.podIdentity, a.identitySuffix),
			afterSeq:         cursor.AfterSeq,
			streamID:         cursor.StreamID,
		}
	}
	close(jobs)

	workers := len(remoteEntries)
	if workers > maxConcurrentPeers {
		workers = maxConcurrentPeers
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok {
						return
					}
					// Acquire a process-wide peer slot. Cancellation
					// while waiting leaves the row at its explicit
					// not-attempted outcome, never silently dropped.
					select {
					case a.diag.peerSem <- struct{}{}:
					case <-ctx.Done():
						return
					}
					peerCtx, peerCancel := context.WithTimeout(ctx, a.perPeerTimeout)
					page, err := a.queryPeerTelemetry(peerCtx, job.dialAddr, job.expectedIdentity, limit, job.afterSeq, job.streamID)
					peerCancel()
					<-a.diag.peerSem
					// The owning worker is the only writer of this row.
					switch {
					case err != nil:
						outcome, reason := classifyPeerError(err)
						job.rv.ObservationOutcome = outcome
						job.rv.DiagnosticReason = reason
					case page == nil:
						job.rv.ObservationOutcome = outcomeIncomplete
						job.rv.DiagnosticReason = "peer telemetry observation returned no data"
					default:
						job.rv.ObservationOutcome = outcomeObserved
						job.rv.DiagnosticReason = ""
						job.rv.NodeID = page.NodeID
						job.rv.Telemetry = page
						job.rv.ObservedAt = a.now().UTC().Format(time.RFC3339)
					}
				}
			}
		}()
	}
	wg.Wait()
}

// handleTelemetry is the HTTP handler for GET /api/telemetry. It is
// registered like the cluster-view endpoint: authenticated when auth is
// on, unauthenticated when disabled (same semantics as diagnostics).
//
// Query parameters:
//
//   - limit: events per replica (default and hard bounds documented above);
//   - after (repeatable): a per-SOURCE-replica incremental cursor of the
//     form <identity>:<stream_id>:<after_seq>. Malformed, over-bound, or
//     over-count cursor input is rejected with HTTP 400 — never silently
//     ignored, and never able to influence destination resolution
//     (destinations come exclusively from the authorized discovery
//     snapshot; unknown-identity cursors are dropped by the aggregator).
func (h *Handler) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	if h.cfg.TelemetryAggregator == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "telemetry not available")
		return
	}
	limit := defaultWebTelemetryLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n // the aggregator clamps to the documented web bounds
		}
	}
	cursors, badRequest := parseTelemetryCursors(w, r)
	if badRequest {
		return
	}
	view, err := h.cfg.TelemetryAggregator.Telemetry(r.Context(), limit, cursors)
	if err != nil {
		switch {
		case errors.Is(err, errTelemetryAggregationBusy):
			writeJSONError(w, http.StatusServiceUnavailable, "telemetry aggregation is busy; try again shortly")
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeJSONError(w, http.StatusServiceUnavailable, "telemetry aggregation timed out")
		default:
			writeJSONError(w, http.StatusInternalServerError, "telemetry aggregation failed")
		}
		return
	}
	writeJSON(w, http.StatusOK, view)
}

// parseTelemetryCursors parses the repeated `after` query parameter into
// bounded per-source cursors (the HTTP boundary of the incremental
// collection contract). Each value has the exact form
//
//	<identity>:<stream_id>:<after_seq>
//
// where identity is the canonical SOURCE replica identity (never a
// network address), stream_id is the expected stream identity from the
// previous observation (may be empty when no stream was observed), and
// after_seq is the last collected sequence in decimal (0 with an EMPTY
// stream_id = fresh snapshot; 0 with an established stream_id = a valid
// zero cursor reading that stream from its beginning).
//
// Every representation is bounded: at most maxWebTelemetryCursors values;
// identity ≤ maxWebTelemetryIdentityBytes and non-empty; stream_id ≤
// maxWebTelemetryStreamIDBytes; after_seq a uint64 (the sequence
// representation itself is bounded by its type). Malformed or over-bound
// input is rejected with HTTP 400 and a bounded diagnostic — never
// silently ignored, so a browser bug surfaces instead of silently
// degrading to snapshots. The second return value reports whether the
// response was written.
func parseTelemetryCursors(w http.ResponseWriter, r *http.Request) (map[string]TelemetryCursor, bool) {
	values := r.URL.Query()["after"]
	if len(values) == 0 {
		return nil, false
	}
	if len(values) > maxWebTelemetryCursors {
		writeJSONError(w, http.StatusBadRequest, "too many cursor parameters (bound: "+strconv.Itoa(maxWebTelemetryCursors)+")")
		return nil, true
	}
	cursors := make(map[string]TelemetryCursor, len(values))
	for _, v := range values {
		// Strict three-field form: pod identities are DNS names and can
		// never contain ":", so any other field count is malformed.
		parts := strings.Split(v, ":")
		if len(parts) != 3 {
			writeJSONError(w, http.StatusBadRequest, "malformed cursor: want <identity>:<stream_id>:<after_seq>")
			return nil, true
		}
		identity, streamID, seqText := parts[0], parts[1], parts[2]
		if identity == "" || len(identity) > maxWebTelemetryIdentityBytes {
			writeJSONError(w, http.StatusBadRequest, "cursor identity is empty or exceeds the documented bound")
			return nil, true
		}
		if len(streamID) > maxWebTelemetryStreamIDBytes {
			writeJSONError(w, http.StatusBadRequest, "cursor stream_id exceeds the documented bound")
			return nil, true
		}
		afterSeq, err := strconv.ParseUint(seqText, 10, 64)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "cursor after_seq is not a valid uint64 sequence")
			return nil, true
		}
		cursors[identity] = TelemetryCursor{AfterSeq: afterSeq, StreamID: streamID}
	}
	return cursors, false
}
