package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"gossipgrid/internal/peertls"
)

// Cluster view resource bounds (Milestone 6B Stage 1, corrected).
//
// Documented upper bounds for the cluster-view aggregation:
//
//   - At most maxConcurrentAggregations (2) aggregations run simultaneously.
//     Excess requests are rejected promptly with errAggregationBusy (HTTP
//     503); there is no waiting queue.
//   - The overall aggregation budget (aggregationTimeout) starts BEFORE
//     admission to aggregate work, so a request can never spend unbounded
//     time waiting outside the budget.
//   - aggregationTimeout (9s) is deliberately below the public HTTP
//     server's WriteTimeout (10s, internal/server) so the JSON response
//     always retains at least ~1s of response-writing budget. The
//     server-wide timeout is NOT raised.
//   - Each aggregation observes at most min(remotePeers, maxConcurrentPeers)
//     peers concurrently using a bounded worker pool — never one goroutine
//     per discovered peer.
//   - At most maxConcurrentPeers (5) peer status requests are in flight
//     process-wide at any instant (a shared semaphore across aggregations).
//   - Each individual peer request is bounded by perPeerTimeout (3s).
//   - The job queue is bounded to the number of discovered peers
//     (preallocated, never grown without bound). Each dispatched job owns
//     exactly one replica row and its worker applies the result directly to
//     that row, so no cross-goroutine result aggregation exists.
//   - Membership rows are capped at maxMembershipRows (64): the local
//     observer is always retained, the remaining rows are kept in the
//     deterministic identity order, and any omitted members are explicitly
//     accounted for (OmittedMemberCount) — never silently dropped. A
//     truncated membership can never produce a positive cluster-wide
//     consistency conclusion, and the rendered topology never implies it
//     represents the entire cluster.
//   - Application shutdown cancels in-flight aggregations (Shutdown)
//     without changing HTTP graceful-shutdown semantics: the response is
//     still composed with explicit per-row outcomes for the work that did
//     not complete.
//   - There are no retries, no unbounded queues, and no background work
//     beyond the lifetime of the request: every worker goroutine terminates
//     when the request context is cancelled or the job channel is closed.
const (
	// defaultPerPeerTimeout and defaultAggregationTimeout are the
	// documented production bounds. They are initialized into each
	// aggregator instance (see ClusterViewAggregator fields); the values
	// are never mutated after construction, so concurrent aggregations
	// share no mutable timeout state.
	defaultPerPeerTimeout     = 3 * time.Second
	defaultAggregationTimeout = 9 * time.Second

	maxConcurrentPeers        = 5
	maxConcurrentAggregations = 2

	// maxDiagnosticReasonRunes bounds the length of any diagnostic reason
	// placed in the response. Reasons are also sanitized (control
	// characters stripped, whitespace collapsed) and never include raw
	// remote response bodies.
	maxDiagnosticReasonRunes = 160

	// maxMembershipRows caps the number of membership rows a single cluster
	// view renders and the observation work dispatched for it. 64 is a
	// documented, practical maximum: it comfortably exceeds the 25-replica
	// verification fixture and typical StatefulSet deployments while keeping
	// the response payload, the job channel, and the replica slice bounded
	// by a constant rather than by the discovered-and-expected membership
	// set (which an adversarial or leftover DNS configuration could inflate
	// without bound).
	//
	// Truncation is deterministic and explicit: the local observer is always
	// retained, the remaining rows keep the identity ordering, the number of
	// omitted members is reported (OmittedMemberCount), and a truncated
	// membership can never yield a positive cluster-wide consistency result.
	maxMembershipRows = 64
)

// discoveryModeOff is the discovery mode in which no discovery pass runs.
// Expected identities derived from the configured StatefulSet name and
// replica count are a configuration default in this mode, not an observed
// membership statement, so the cluster view must not treat them as evidence
// that a specific Kubernetes ordinal exists.
const discoveryModeOff = "off"

// Observation outcomes. Each unsuccessful condition is represented
// explicitly; they are NOT collapsed into a single "unreachable" bucket:
//
//   - observed:           the peer was successfully observed over
//     authenticated mTLS and returned a decodable status response.
//   - unreachable:        a confirmed network/transport failure
//     (PeerTransportError: dial, DNS, connection reset, ...).
//   - incomplete:         the observation was attempted but did not
//     complete (per-peer timeout or request cancellation). This is NOT
//     proof that the peer is offline.
//   - peer_rejected:      the peer answered with a non-success HTTP
//     status (PeerHTTPStatusError). The peer is alive; it rejected the
//     request. The raw response body is never exposed.
//   - local_blocked:      local authorization or configuration prevented
//     the request (PeerBlockedError, or peer TLS disabled on this
//     replica). No request was sent; this is NOT proof the peer is
//     offline.
//   - invalid_response:   the response was invalid or incompatible
//     (PeerAckError, a malformed status body, or a TLS certificate /
//     identity verification failure). Not proof the peer is offline.
//   - not_attempted:      the observation was not attempted because of a
//     resource limit, cancellation before dispatch, or a discovered host
//     that is not a canonical GossipGrid certificate identity.
//   - missing_discovery:  the replica is expected but was not discovered,
//     so there is no dial address to observe (missing discovery
//     information).
const (
	outcomeObserved         = "observed"
	outcomeUnreachable      = "unreachable"
	outcomeIncomplete       = "incomplete"
	outcomePeerRejected     = "peer_rejected"
	outcomeLocalBlocked     = "local_blocked"
	outcomeInvalid          = "invalid_response"
	outcomeNotAttempted     = "not_attempted"
	outcomeMissingDiscovery = "missing_discovery"
)

// Discovery states. Membership is represented independently of status
// observation outcomes: a failed status query does not make a discovered
// replica undiscovered, and a missing expected replica remains visible.
//
// "unexpected" is a CONFIRMED statement: the discovered member is not part
// of an established expected membership set. When explicit expected
// identities are unavailable (discovery off, or no expected identities in
// the snapshot), a discovered member's expected membership is UNKNOWN: it
// keeps the "discovered" state, is never marked IsUnexpected, and the view
// reports ExpectedMembershipKnown=false. Unknown membership is never
// rendered as confirmed unexpected membership.
const (
	discoveryLocal      = "local"
	discoveryDiscovered = "discovered"
	discoveryMissing    = "missing"
	discoveryUnexpected = "unexpected"
)

// Epoch consistency results. The aggregation is a set of time-bounded
// observations gathered over up to aggregationTimeout — NOT an atomic
// distributed snapshot. A positive "consistent" result therefore requires
// sufficient valid observations of the full relevant membership set;
// anything less yields "unknown".
const (
	epochConsistent    = "consistent"
	epochMismatch      = "mismatch"
	epochUnknown       = "unknown"
	epochNotApplicable = "not_applicable"
)

// errAggregationBusy is returned when the bounded number of simultaneous
// aggregations is already running. The HTTP handler maps it to 503.
var errAggregationBusy = errors.New("cluster view aggregation is busy")

// ClusterView is the JSON response for GET /api/clusterview. It composes the
// local replica's in-process diagnostics with bounded, server-side peer
// status observations from the discovery snapshot. The browser never
// connects to peer mTLS endpoints directly.
//
// Identity note: the identities in this document are the stable logical
// replica identities (short pod names such as "gossipgrid-1"). They are
// distinct from the network dial addresses and from the full authorized
// certificate DNS identities ("<pod>.<identity-suffix>") used by the mTLS
// transport internally. This document never exposes certificate identities
// or dial addresses.
type ClusterView struct {
	// Local cluster identity (from the local accepted lifecycle metadata;
	// empty/zero when unknown — never invented).
	ClusterID  string `json:"cluster_id,omitempty"`
	EpochID    string `json:"epoch_id,omitempty"`
	Generation int    `json:"generation,omitempty"` // 0 = unknown (omitted)

	// Local observer.
	ObserverID              string `json:"observer_id"`
	ObserverNodeID          string `json:"observer_node_id,omitempty"`
	ObserverVersion         string `json:"observer_version,omitempty"`
	ObserverCertFingerprint string `json:"observer_cert_fingerprint,omitempty"`

	// Local lifecycle state, lifecycle authorization, and EFFECTIVE local
	// application readiness (lifecycle authorization AND the initial-sync
	// barrier, mirroring the /readyz decision). These are distinct:
	// lifecycle_authorized is the lifecycle decision alone; ready is the
	// effective application readiness; initial-sync state is reported
	// independently when the barrier is enabled.
	LifecycleEnabled    bool   `json:"lifecycle_enabled"`
	LifecycleState      string `json:"lifecycle_state,omitempty"`
	LifecycleReason     string `json:"lifecycle_reason,omitempty"`
	LifecycleAuthorized *bool  `json:"lifecycle_authorized,omitempty"`
	Ready               *bool  `json:"ready,omitempty"`
	ReadinessKnown      bool   `json:"readiness_known"`

	InitialSyncKnown    bool `json:"initial_sync_known"`
	InitialSyncComplete bool `json:"initial_sync_complete"`
	InitialSyncExpected int  `json:"initial_sync_expected"`

	// Discovery.
	DiscoveryMode        string   `json:"discovery_mode"`
	DiscoveryStale       bool     `json:"discovery_stale"`
	DiscoveryComplete    bool     `json:"discovery_complete"`
	DiscoveryLastUpdated string   `json:"discovery_last_updated,omitempty"`
	ExpectedReplicas     int      `json:"expected_replicas"`
	ExpectedIdentities   []string `json:"expected_identities,omitempty"` // expected identities among retained rows

	// ExpectedMembershipKnown reports whether the view could establish the
	// expected membership set. It is false when discovery is off (the
	// StatefulSet ordinal list is a configuration default, not an observed
	// membership statement) or when the snapshot carries no expected
	// identities. With unknown expected membership, discovered members are
	// never marked unexpected and no positive cluster-wide consistency
	// conclusion is reported (except the documented single-replica
	// standalone case, where the local node IS the full expected
	// membership).
	ExpectedMembershipKnown bool `json:"expected_membership_known"`

	// Aggregation summary. Counts are outcome-classified: unreachable
	// counts ONLY confirmed network failures; unavailable counts
	// observations that could not be completed or were prevented locally;
	// missing counts expected replicas with no discovery information.
	AggregatedAt        string `json:"aggregated_at"`
	ReadyCount          int    `json:"ready_count"`
	ObservedCount       int    `json:"observed_count"`
	UnreachableCount    int    `json:"unreachable_count"`
	UnavailableCount    int    `json:"unavailable_count"`
	MissingCount        int    `json:"missing_count"`
	DiscoveredPeerCount int    `json:"discovered_peer_count"`
	PartialAggregation  bool   `json:"partial_aggregation"`

	// OmittedMemberCount is the number of membership rows excluded because
	// the membership exceeded maxMembershipRows. It is never zero when rows
	// were dropped: omitted membership is explicitly accounted for, the
	// aggregation is marked partial, and no positive cluster-wide
	// consistency conclusion is reported.
	OmittedMemberCount int `json:"omitted_member_count,omitempty"`

	// EpochConsistency is one of "consistent", "mismatch", "unknown", or
	// "not_applicable" (lifecycle enforcement disabled locally). It is an
	// assessment over time-bounded observations, not an atomic snapshot.
	EpochConsistency string `json:"epoch_consistency"`

	// Replicas is deterministically ordered: the local replica first (when
	// present), then all other members by identity. The order never depends
	// on observation completion order.
	Replicas []ReplicaView `json:"replicas"`

	// IdentityAliases is the EXPLICIT per-member visualization alias mapping
	// (Milestone 6B Stage 3B, identity-resolution correction). Telemetry
	// producers do not share one identity spelling: the anti-entropy engine
	// keys its bookkeeping — and therefore the peer identity recorded on its
	// events — by the canonical pod identity once discovery confirms one, but
	// falls back to the full DNS certificate identity before that
	// (internal/antientropy peerKey). The same logical member can therefore
	// appear under two spellings.
	//
	// This mapping states, for each member, the additional identity strings
	// that are ESTABLISHED to denote that same member, derived exclusively
	// from canonical identity information the aggregator already holds: the
	// member's canonical short identity and the configured peer certificate
	// identity suffix, combined by the same peertls.ExpectedPeerDNSIdentity
	// the mTLS transport requires. It is never derived from a recorded event,
	// a dial address, a request parameter, or a prefix/suffix guess.
	//
	// IMPORTANT — configured correspondence is NOT an observation. An entry
	// here says only that this member's identities are configured to be the
	// same logical member. It is in NO way evidence that the member was
	// discovered, reached, or authenticated successfully; that is reported
	// independently and per row by ObservationOutcome and DiscoveryState.
	//
	// Consumers must resolve a recorded identity ONLY by an exact match
	// against a member identity or one of these explicitly established
	// aliases. They must never infer equivalence from an arbitrary prefix or
	// suffix, and must report an identity they cannot resolve exactly.
	//
	// Members without an established alias (a non-canonical dotted identity,
	// or no configured identity suffix) are simply absent: absent alias
	// information is the honest state, never an implicit "no alias needed".
	IdentityAliases []IdentityAliasView `json:"identity_aliases,omitempty"`
}

// IdentityAliasView is one membership member's explicitly established
// visualization alias mapping (see ClusterView.IdentityAliases).
//
// Identity is the canonical membership identity (exactly the value reported
// in ReplicaView.Identity). Aliases are the additional identity strings
// established to denote that same member, in deterministic order. Aliases are
// never network dial addresses and never authorization decisions: they are
// visualization-only identity correspondence.
type IdentityAliasView struct {
	Identity string   `json:"identity"`
	Aliases  []string `json:"aliases"`
}

// ReplicaView is a single membership entry in the cluster view. Membership
// fields (IsExpected, IsUnexpected, DiscoveryState) are independent of the
// observation outcome: a replica that failed its status query is still
// "discovered"; a missing expected replica is still visible.
type ReplicaView struct {
	// Identity (stable logical replica identity).
	Identity       string `json:"identity"`
	NodeID         string `json:"node_id,omitempty"`
	IsLocal        bool   `json:"is_local"`
	IsExpected     bool   `json:"is_expected"`
	IsUnexpected   bool   `json:"is_unexpected,omitempty"`
	DiscoveryState string `json:"discovery_state"` // local | discovered | missing | unexpected

	// Observation outcome and a bounded, sanitized diagnostic reason. The
	// reason never includes raw remote response bodies.
	ObservationOutcome string `json:"observation_outcome"`
	DiagnosticReason   string `json:"diagnostic_reason,omitempty"`

	// Lifecycle and readiness (only when successfully observed). For
	// remote replicas, LifecycleAuthorized reflects the peer's reported
	// readiness (its lifecycle authorization) and is nil when the peer did
	// not report it; Ready (effective application readiness) is always nil
	// for remote replicas because the peer status endpoint does not report
	// the remote initial-sync barrier — remote effective readiness is
	// unknown, never assumed false.
	LifecycleState      string `json:"lifecycle_state,omitempty"`
	LifecycleAuthorized *bool  `json:"lifecycle_authorized,omitempty"`
	Ready               *bool  `json:"ready,omitempty"`

	// MetadataPresent reports whether a successful observation carried
	// actual cluster/epoch authority metadata. The mere presence of a
	// lifecycle state string does NOT make metadata present: a response
	// without cluster and epoch metadata is not evidence for epoch
	// consistency, and MetadataPresent stays false.
	MetadataPresent bool `json:"metadata_present"`

	// BootstrapSourceEligible is nil when the peer did not report it.
	BootstrapSourceEligible *bool `json:"bootstrap_source_eligible,omitempty"`

	// Epoch context (only when successfully observed; empty = unknown).
	ClusterID  string `json:"cluster_id,omitempty"`
	EpochID    string `json:"epoch_id,omitempty"`
	Generation int    `json:"generation,omitempty"` // 0 = unknown (omitted)

	// Application version and certificate fingerprint (when observed).
	Version         string `json:"version,omitempty"`
	CertFingerprint string `json:"cert_fingerprint,omitempty"`

	// RemoteReason is the peer's own bounded diagnostic reason (when
	// observed and reported).
	RemoteReason string `json:"remote_reason,omitempty"`

	// ObservedAt is the observation timestamp (when observed).
	ObservedAt string `json:"observed_at,omitempty"`
}

// ClusterViewLocal is the local replica's diagnostic data for the cluster
// view. The caller (main.go) computes it from the in-process components;
// the readiness fields mirror the established /api/diagnostics and
// /readyz decision (lifecycle authorization AND the initial-sync barrier).
type ClusterViewLocal struct {
	NodeID          string
	Version         string
	CertFingerprint string

	LifecycleEnabled bool
	LifecycleState   string
	LifecycleReason  string
	// LifecycleAuthorized is the lifecycle authorization decision (true
	// vacuously when lifecycle enforcement is disabled, mirroring the
	// readiness path).
	LifecycleAuthorized bool

	ClusterID  string
	EpochID    string
	Generation int // 0 = unknown

	Ready          bool
	ReadinessKnown bool

	InitialSyncKnown    bool
	InitialSyncComplete bool
	InitialSyncExpected int

	BootstrapSourceEligible *bool
}

// ClusterViewDiscovery is the discovery snapshot for the cluster view.
type ClusterViewDiscovery struct {
	Mode               string
	Stale              bool
	LastUpdated        time.Time
	ExpectedReplicas   int
	ExpectedIdentities []string // short logical identities (ordinal order)
	DiscoveredPeers    []ClusterViewPeer
	LocalNodeID        string // canonical local logical identity (may be empty)
}

// ClusterViewPeer is a single discovered peer for the cluster view.
//
// PodIdentity is the canonical GossipGrid pod identity derived by discovery
// (empty for a discovered host that is NOT a canonical GossipGrid identity,
// e.g. an unrelated host or a leftover DNS record). Identity is the logical
// identity used for display and deduplication (PodIdentity when canonical,
// otherwise the discovered hostname). DialAddr is the network address to
// dial — it is never assumed to be an authorized certificate identity.
type ClusterViewPeer struct {
	Identity    string
	DialAddr    string
	PodIdentity string
	IsLocal     bool
}

// ClusterViewAggregator performs bounded, read-only cluster status
// aggregation. It is safe for concurrent use.
type ClusterViewAggregator struct {
	// localDiagnostics returns the local replica's in-process diagnostic
	// data. Must be non-nil.
	localDiagnostics func() ClusterViewLocal

	// discoverySnapshot returns the current discovery snapshot. Must be
	// non-nil.
	discoverySnapshot func() ClusterViewDiscovery

	// queryPeerStatus queries a single peer's status over mTLS. The
	// expectedIdentity argument is the FULL authorized DNS certificate
	// identity constructed by the aggregator from the peer's canonical pod
	// identity and the configured identity suffix (the same mapping the
	// production peer transport requires). Must be non-nil when remote
	// observation is enabled.
	queryPeerStatus func(ctx context.Context, dialAddr, expectedIdentity string) (*peertls.PeerStatusInfo, error)

	// identitySuffix is the configured peer certificate identity suffix
	// (e.g. "gossipgrid-headless.default.svc.cluster.local").
	identitySuffix string

	// remoteObsEnabled is false when peer TLS is disabled on this replica:
	// remote observations cannot be performed and are reported as locally
	// blocked (never as confirmed network failures, and never over
	// insecure HTTP).
	remoteObsEnabled bool

	// now returns the current time (nil uses time.Now).
	now func() time.Time

	// diag owns the diagnostic budget: the bounded peer-request semaphore and
	// aggregation-admission semaphore (Milestone 6B Stage 2). By default the
	// aggregator owns a PRIVATE budget; the composition root may share ONE
	// DiagnosticResources instance across the cluster-view and telemetry
	// aggregators so the combined process-wide limits hold across both
	// endpoints (see DiagnosticResources). It is set once before first use
	// via SetDiagnosticResources and never mutated afterwards.
	diag *DiagnosticResources

	// perPeerTimeout bounds a single peer status request; it defaults to
	// defaultPerPeerTimeout (3s) and is never mutated after construction.
	perPeerTimeout time.Duration

	// aggregationTimeout bounds the whole aggregation and defaults to
	// defaultAggregationTimeout (9s, below the HTTP server's 10s
	// WriteTimeout); it is never mutated after construction.
	aggregationTimeout time.Duration

	// shutdownCh is closed by Shutdown to cancel in-flight aggregations at
	// application shutdown. shutdownOnce makes Shutdown idempotent.
	shutdownCh   chan struct{}
	shutdownOnce sync.Once
}

// NewClusterViewAggregator creates a cluster view aggregator with the given
// dependencies. All function parameters must be non-nil. It is exported so
// main.go can wire the production peer client and discovery manager into the
// web handler.
//
// remoteObsEnabled must be true only when the peer client passed via
// queryPeerStatus is fully initialized (credentials loaded, epoch providers
// and request timeout configured) — the aggregator injects that dependency
// as-is and never mutates it.
func NewClusterViewAggregator(
	localDiagnostics func() ClusterViewLocal,
	discoverySnapshot func() ClusterViewDiscovery,
	queryPeerStatus func(ctx context.Context, dialAddr, expectedIdentity string) (*peertls.PeerStatusInfo, error),
	identitySuffix string,
	remoteObsEnabled bool,
	now func() time.Time,
) *ClusterViewAggregator {
	if now == nil {
		now = time.Now
	}
	return &ClusterViewAggregator{
		localDiagnostics:   localDiagnostics,
		discoverySnapshot:  discoverySnapshot,
		queryPeerStatus:    queryPeerStatus,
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
// before the aggregator serves any request — to make the cluster-view and
// telemetry aggregators share a single process-wide budget so the combined
// concurrency limits (maxConcurrentAggregations aggregations,
// maxConcurrentPeers peer requests) hold across BOTH endpoints. It must not
// be called concurrently with aggregation. Passing nil keeps the aggregator's
// private budget.
func (a *ClusterViewAggregator) SetDiagnosticResources(res *DiagnosticResources) {
	if res != nil {
		a.diag = res
	}
}

// Shutdown cancels every in-flight cluster-view aggregation. It is called at
// application shutdown so diagnostic aggregation work does not outlive the
// process; it does NOT change HTTP graceful-shutdown semantics (the public
// server still gives in-flight requests their configured grace period —
// cancelled aggregations simply return their explicit partial results).
// Shutdown is idempotent and never blocks.
func (a *ClusterViewAggregator) Shutdown() {
	a.shutdownOnce.Do(func() { close(a.shutdownCh) })
}

// memberEntry is one membership row in the aggregation: the union of the
// local identity, the discovered peer identities, and the explicitly
// established expected identities.
type memberEntry struct {
	identity       string
	dialAddr       string
	podIdentity    string // canonical pod identity ("" for non-canonical hosts)
	isLocal        bool
	isExpected     bool
	isUnexpected   bool // discovered but not expected (confirmed unexpected membership)
	discoveryState string
}

// peerJob is a unit of remote observation work dispatched to a bounded
// worker. Each job owns exactly one replica row: its worker applies the
// observation (or the classified failure) directly to that row.
type peerJob struct {
	index            int // index into the remote-attempt slice
	rv               *ReplicaView
	dialAddr         string
	expectedIdentity string
}

// ClusterView builds the cluster view by composing local diagnostics with
// bounded peer status observations.
//
// Ordering and termination guarantees:
//
//   - The overall budget starts BEFORE admission, so waiting never consumes
//     unbounded time outside the budget.
//   - Admission is non-blocking: when both aggregation slots are busy the
//     call returns errAggregationBusy immediately (HTTP 503).
//   - Remote observations use a bounded worker pool (at most
//     maxConcurrentPeers goroutines per aggregation, sharing a process-wide
//     semaphore of maxConcurrentPeers in-flight requests). No goroutine is
//     started per discovered peer beyond the bound.
//   - Every worker terminates on request-context cancellation or job-channel
//     close. Each job owns exactly one replica row and its worker applies
//     the result directly to that row, so there is no result channel and no
//     goroutine can outlive the aggregation.
//   - Application shutdown (Shutdown) cancels in-flight aggregations; the
//     returned view then carries explicit outcomes for the work that did
//     not complete.
//   - The returned replica slice is deterministically ordered (local first,
//     then by identity), independent of observation completion order, and
//     capped at maxMembershipRows with explicit omission accounting.
func (a *ClusterViewAggregator) ClusterView(ctx context.Context) (*ClusterView, error) {
	// (1) The overall budget starts BEFORE admission to aggregate work.
	ctx, cancel := context.WithTimeout(ctx, a.aggregationTimeout)
	defer cancel()

	// (2) Bounded admission: reject excess requests promptly instead of
	// queueing them outside the budget.
	select {
	case a.diag.aggSem <- struct{}{}:
		defer func() { <-a.diag.aggSem }()
	default:
		return nil, errAggregationBusy
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Application shutdown cancels this aggregation without touching HTTP
	// graceful-shutdown semantics: the watcher goroutine is bounded by the
	// admission slots (at most maxConcurrentAggregations at any instant) and
	// terminates with the request.
	shutdownWatch := make(chan struct{})
	defer close(shutdownWatch)
	go func() {
		select {
		case <-a.shutdownCh:
			cancel()
		case <-shutdownWatch:
		}
	}()

	local := a.localDiagnostics()
	disc := a.discoverySnapshot()

	// (3) Membership: the union of the local identity, discovered peers, and
	// expected identities. Expected identities come ONLY from the discovery
	// snapshot (never invented from the replica count alone), and with
	// discovery off the StatefulSet ordinal list is treated as an
	// unestablished configuration default — a standalone node represents
	// itself, never an invented Kubernetes ordinal.
	entries, localID, expectedKnown, omitted := a.buildMembership(local, disc)

	view := &ClusterView{
		ClusterID:               local.ClusterID,
		EpochID:                 local.EpochID,
		Generation:              local.Generation,
		ObserverID:              firstNonEmpty(localID, local.NodeID),
		ObserverNodeID:          local.NodeID,
		ObserverVersion:         local.Version,
		ObserverCertFingerprint: local.CertFingerprint,
		LifecycleEnabled:        local.LifecycleEnabled,
		LifecycleState:          local.LifecycleState,
		LifecycleReason:         local.LifecycleReason,
		ReadinessKnown:          local.ReadinessKnown,
		InitialSyncKnown:        local.InitialSyncKnown,
		InitialSyncComplete:     local.InitialSyncComplete,
		InitialSyncExpected:     local.InitialSyncExpected,
		DiscoveryMode:           disc.Mode,
		DiscoveryStale:          disc.Stale,
		DiscoveryLastUpdated:    formatUTC(disc.LastUpdated),
		ExpectedReplicas:        disc.ExpectedReplicas,
		AggregatedAt:            a.now().UTC().Format(time.RFC3339),
		Replicas:                make([]ReplicaView, 0, len(entries)),
	}
	view.DiscoveryComplete = !disc.Stale && (disc.Mode == discoveryModeOff || !disc.LastUpdated.IsZero())
	view.ExpectedMembershipKnown = expectedKnown
	view.OmittedMemberCount = omitted
	view.IdentityAliases = buildIdentityAliases(entries, a.identitySuffix)
	if local.LifecycleEnabled {
		auth := local.LifecycleAuthorized
		view.LifecycleAuthorized = &auth
	}
	if local.ReadinessKnown {
		ready := local.Ready
		view.Ready = &ready
	}

	// (4) Local replica row (in-process; always successfully observed).
	byIdentity := make(map[string]*ReplicaView, len(entries))
	for i := range entries {
		e := &entries[i]
		var rv ReplicaView
		if e.isLocal {
			rv = a.localReplicaView(local, e)
		} else {
			rv = ReplicaView{
				Identity:           e.identity,
				IsExpected:         e.isExpected,
				IsUnexpected:       e.isUnexpected,
				DiscoveryState:     e.discoveryState,
				ObservationOutcome: outcomeNotAttempted,
				DiagnosticReason:   "observation not attempted (request cancelled or aggregation budget exhausted)",
			}
		}
		view.Replicas = append(view.Replicas, rv)
		if expectedKnown && e.isExpected {
			view.ExpectedIdentities = append(view.ExpectedIdentities, e.identity)
		}
		byIdentity[e.identity] = &view.Replicas[len(view.Replicas)-1]
	}

	// (5) Classify remote rows that cannot be observed without a request,
	// and collect the rows that require one.
	remoteEntries := make([]memberEntry, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.isLocal {
			continue
		}
		switch {
		case e.discoveryState == discoveryMissing:
			// Expected but not discovered: no dial address exists.
			rv := byIdentity[e.identity]
			rv.ObservationOutcome = outcomeMissingDiscovery
			rv.DiagnosticReason = "replica is expected but not discovered; no dial address available"
		case e.podIdentity == "":
			// A discovered host that is NOT a canonical GossipGrid pod
			// identity cannot be mapped to an authorized certificate
			// identity. Do not attempt mTLS against an unauthorized
			// identity; represent it explicitly.
			rv := byIdentity[e.identity]
			rv.ObservationOutcome = outcomeNotAttempted
			rv.DiagnosticReason = "discovered host is not a canonical GossipGrid pod identity; mTLS observation not attempted"
		case !a.remoteObsEnabled:
			// Peer TLS is disabled on this replica: remote observation is
			// locally blocked, NOT a confirmed network failure. There is
			// no insecure-HTTP fallback.
			rv := byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer TLS is disabled on this replica; remote status observation unavailable"
		case a.identitySuffix == "":
			rv := byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer certificate identity suffix is not configured; remote status observation unavailable"
		case a.queryPeerStatus == nil:
			rv := byIdentity[e.identity]
			rv.ObservationOutcome = outcomeLocalBlocked
			rv.DiagnosticReason = "peer status client is not configured"
		default:
			remoteEntries = append(remoteEntries, *e)
		}
	}

	// (6) Dispatch the remote observations to a bounded worker pool.
	a.observeRemote(ctx, remoteEntries, byIdentity)

	// (7) Re-capture the local authority observation AFTER the remote
	// aggregation. The consistency assessment compares the two captures:
	// an authority context that changed, became invalid, or cannot be
	// established yields uncertainty rather than an unsupported positive
	// result.
	localAfter := a.localDiagnostics()

	// (8) Summary counts, epoch consistency, and final ordering.
	a.finalizeView(view, local, localAfter, expectedKnown, omitted)
	return view, nil
}

// buildMembership constructs the deterministic, deduplicated membership
// entry slice: the union of the local identity, the discovered peers, and
// the expected identities. It returns:
//
//   - entries: the membership rows, local first then sorted by identity,
//     truncated to maxMembershipRows (the local observer is always kept);
//   - localID: the canonical local identity ("" when it cannot be
//     established);
//   - expectedKnown: whether the expected membership set could be
//     established (false when discovery is off or the snapshot carries no
//     expected identities — unknown membership is never reported as
//     confirmed unexpected membership);
//   - omitted: the number of membership rows excluded by the cap.
//
// Standalone correctness: with discovery disabled, the StatefulSet ordinal
// identities in the snapshot are a configuration default, not an observed
// membership statement. A standalone configuration with discovery off and
// one expected replica represents the ACTUAL local node — never an invented
// missing Kubernetes ordinal such as "gossipgrid-0" when the real node has
// an unrelated hostname. Replication discovery semantics are unchanged: the
// discovery package itself is untouched; only the cluster view's
// interpretation of its snapshot is corrected.
func (a *ClusterViewAggregator) buildMembership(local ClusterViewLocal, disc ClusterViewDiscovery) ([]memberEntry, string, bool, int) {
	return buildClusterMembership(a.identitySuffix, local, disc)
}

// buildClusterMembership is the shared, bounded membership construction
// used by the cluster view AND the telemetry aggregator (Milestone 6B
// Stage 2): the union of the local identity, the discovered peers, and the
// explicitly established expected identities, deterministically ordered
// (local first, then by identity) and capped at maxMembershipRows with
// explicit omission accounting. Extracting it keeps both aggregations on
// one membership semantic.
func buildClusterMembership(suffix string, local ClusterViewLocal, disc ClusterViewDiscovery) ([]memberEntry, string, bool, int) {
	discoveryOff := disc.Mode == discoveryModeOff || disc.Mode == ""

	// Canonical local identity: prefer the identity discovery established
	// (already canonical, FQDN configurations included); fall back to the
	// configured NodeID, canonicalized the same way.
	localID := canonicalPodIdentity(disc.LocalNodeID, suffix)
	if localID == "" {
		localID = canonicalPodIdentity(local.NodeID, suffix)
	}

	// Expected set from the discovery snapshot ONLY, and only when it is an
	// established membership statement. With discovery off the ordinal list
	// is ignored for membership purposes (the local node IS the expected
	// replica); with no expected identities the expected membership is
	// unknown.
	expectedSet := make(map[string]bool)
	expectedKnown := !discoveryOff && len(disc.ExpectedIdentities) > 0
	if !discoveryOff {
		for _, id := range disc.ExpectedIdentities {
			c := canonicalPodIdentity(id, suffix)
			if c != "" {
				expectedSet[c] = true
			}
		}
	}
	// Standalone: discovery off with exactly one expected replica means the
	// local node is the full expected membership.
	if discoveryOff && disc.ExpectedReplicas == 1 && localID != "" {
		expectedKnown = true
	}

	seen := make(map[string]bool, len(expectedSet)+len(disc.DiscoveredPeers)+1)
	entries := make([]memberEntry, 0, len(expectedSet)+len(disc.DiscoveredPeers)+1)

	// Local replica.
	if localID != "" && !seen[localID] {
		seen[localID] = true
		isExpected := expectedSet[localID]
		if discoveryOff {
			// The configured replica count always includes this node;
			// with one expected replica it IS the expected membership.
			isExpected = true
		}
		entries = append(entries, memberEntry{
			identity:       localID,
			isLocal:        true,
			isExpected:     isExpected,
			discoveryState: discoveryLocal,
		})
	}

	// Discovered peers (deduplicated against the local identity and each
	// other; first occurrence wins, and discovery's own ordering makes the
	// result deterministic for a given snapshot).
	for _, p := range disc.DiscoveredPeers {
		if p.IsLocal {
			continue
		}
		canonical := canonicalPodIdentity(p.PodIdentity, suffix)
		identity := canonical
		if identity == "" {
			identity = canonicalPodIdentity(p.Identity, suffix)
		}
		if identity == "" || identity == localID || seen[identity] {
			continue
		}
		seen[identity] = true
		isExpected := expectedSet[identity]
		state := discoveryDiscovered
		unexpected := false
		if expectedKnown && !isExpected {
			// CONFIRMED unexpected membership: the expected set is
			// established and this member is not part of it.
			state = discoveryUnexpected
			unexpected = true
		}
		// Without an established expected set the member's expected
		// membership is UNKNOWN — it stays "discovered" and is never
		// marked unexpected.
		entries = append(entries, memberEntry{
			identity:       identity,
			dialAddr:       p.DialAddr,
			podIdentity:    canonical,
			isExpected:     isExpected,
			isUnexpected:   unexpected,
			discoveryState: state,
		})
	}

	// Expected but not discovered: the entry must remain visible. Only
	// meaningful when the expected set is established (with discovery off
	// the ordinal list is not a membership statement, so no missing
	// Kubernetes ordinals are ever invented).
	if expectedKnown {
		for id := range expectedSet {
			if seen[id] {
				continue
			}
			seen[id] = true
			entries = append(entries, memberEntry{
				identity:       id,
				isExpected:     true,
				discoveryState: discoveryMissing,
			})
		}
	}

	// Deterministic order: local first, then by identity.
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].isLocal != entries[j].isLocal {
			return entries[i].isLocal
		}
		return entries[i].identity < entries[j].identity
	})

	// Bounded membership: keep the local observer (always first after the
	// sort) plus the first maxMembershipRows-1 rows in identity order.
	// Omitted members are explicitly accounted for by the caller.
	omitted := 0
	if len(entries) > maxMembershipRows {
		omitted = len(entries) - maxMembershipRows
		entries = entries[:maxMembershipRows]
	}
	return entries, localID, expectedKnown, omitted
}

// buildIdentityAliases derives the explicit per-member visualization alias
// mapping (ClusterView.IdentityAliases) from established canonical identity
// information ONLY: each member's canonical identity plus the configured peer
// certificate identity suffix, combined by the same peertls.
// ExpectedPeerDNSIdentity the mTLS transport already requires.
//
// The derivation is deliberately narrow and conservative:
//
//   - Only members whose canonical identity is a SHORT pod identity (no dot)
//     receive an alias. A dotted canonical identity is already a full name;
//     appending the suffix to it would fabricate an identity that no
//     component ever produces, so no alias is claimed for it.
//   - With no configured identity suffix there is no established second
//     spelling, so NO alias is claimed for anyone (an empty result is the
//     honest state, never an invented default).
//   - Aliases are collision-checked against every member identity. An alias
//     that would shadow a member identity is DROPPED rather than emitted, so
//     the alias and the membership key spaces never overlap and an exact
//     lookup always has exactly one meaning.
//
// The derivation is injective by construction: two distinct canonical
// identities cannot produce the same alias under one fixed suffix, and a
// member identity equal to "<identity>.<suffix>" would already have been
// canonicalized back to "<identity>" and deduplicated. The shadow check is
// therefore a DEFENSIVE invariant guard, not a reachable defect path: it pins
// the separation of the two key spaces so that a future change to identity
// canonicalization cannot silently turn an alias into a shadowing key.
// Consumers must not rely on the server's internal proof — a consumer that
// receives the same alias for more than one member has ambiguous alias
// information and must report it rather than resolve it by ordering luck.
//
// This mapping is configured identity correspondence. It is NOT evidence of a
// successful authenticated observation — ObservationOutcome and
// DiscoveryState on each row remain the only observation evidence.
//
// The result is deterministic (membership order, sorted aliases) and bounded
// by the already-capped membership size.
func buildIdentityAliases(entries []memberEntry, suffix string) []IdentityAliasView {
	normalizedSuffix := strings.ToLower(strings.TrimSpace(suffix))
	normalizedSuffix = strings.TrimSuffix(normalizedSuffix, ".")
	if normalizedSuffix == "" {
		return nil
	}

	// Collision-safe membership index: the canonical identities an alias must
	// never shadow.
	identities := make(map[string]bool, len(entries))
	for i := range entries {
		if entries[i].identity != "" {
			identities[entries[i].identity] = true
		}
	}

	out := make([]IdentityAliasView, 0, len(entries))
	for i := range entries {
		identity := entries[i].identity
		if identity == "" || strings.Contains(identity, ".") {
			// A dotted identity is already a full name: appending the
			// suffix would invent an identity nothing produces.
			continue
		}
		alias := peertls.ExpectedPeerDNSIdentity(identity, normalizedSuffix)
		if alias == "" || identities[alias] {
			continue
		}
		out = append(out, IdentityAliasView{Identity: identity, Aliases: []string{alias}})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// observeRemote dispatches the remote observations using a bounded worker
// pool. Each dispatched job owns exactly one replica row, and its worker
// applies the observation (or the classified failure) directly to that row;
// rows that were never dispatched keep the explicit not-attempted outcome
// assigned at construction. It never blocks indefinitely: workers terminate
// on context cancellation, and the aggregator waits for worker termination
// (bounded by the same context) before returning, so a returned view is
// never mutated afterwards.
func (a *ClusterViewAggregator) observeRemote(ctx context.Context, remoteEntries []memberEntry, byIdentity map[string]*ReplicaView) {
	if len(remoteEntries) == 0 {
		return
	}

	// Jobs are bounded to the number of remote peers; there is never an
	// unbounded queue. Each job carries the replica row it owns.
	jobs := make(chan peerJob, len(remoteEntries))
	for i := range remoteEntries {
		e := &remoteEntries[i]
		jobs <- peerJob{
			index:            i,
			rv:               byIdentity[e.identity],
			dialAddr:         e.dialAddr,
			expectedIdentity: peertls.ExpectedPeerDNSIdentity(e.podIdentity, a.identitySuffix),
		}
	}
	close(jobs)

	// Bounded worker pool: at most maxConcurrentPeers workers per
	// aggregation, and at most maxConcurrentPeers in-flight requests
	// process-wide (shared semaphore).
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
					// Acquire a process-wide peer slot (bounded total
					// in-flight requests). Cancellation while waiting
					// leaves the row at its explicit not-attempted
					// outcome, never silently dropped.
					select {
					case a.diag.peerSem <- struct{}{}:
					case <-ctx.Done():
						return
					}
					// The per-peer request timeout (at most 3s by
					// default) bounds the request itself.
					peerCtx, peerCancel := context.WithTimeout(ctx, a.perPeerTimeout)
					info, err := a.queryPeerStatus(peerCtx, job.dialAddr, job.expectedIdentity)
					peerCancel()
					<-a.diag.peerSem
					// The owning worker is the only writer of this row,
					// so applying the result here needs no cross-goroutine
					// aggregation and no late-result bookkeeping.
					switch {
					case err != nil:
						outcome, reason := classifyPeerError(err)
						job.rv.ObservationOutcome = outcome
						job.rv.DiagnosticReason = reason
					case info == nil:
						// A querier that returns neither status nor error
						// cannot establish an observation; represent that
						// explicitly rather than guessing.
						job.rv.ObservationOutcome = outcomeIncomplete
						job.rv.DiagnosticReason = "peer status observation returned no status data"
					default:
						a.applyObservedStatus(job.rv, info)
					}
				}
			}
		}()
	}

	// Wait for worker termination before returning. Workers honor ctx (the
	// bounded aggregation budget), so this wait is bounded; the returned
	// view is therefore never mutated by a background goroutine after the
	// response is composed.
	wg.Wait()
}

// applyObservedStatus merges a successfully observed peer status into a
// replica row. Remote effective readiness (Ready) stays nil: the peer
// status endpoint does not report the remote initial-sync barrier, so the
// remote effective application readiness is unknown, never assumed false.
func (a *ClusterViewAggregator) applyObservedStatus(rv *ReplicaView, info *peertls.PeerStatusInfo) {
	rv.ObservationOutcome = outcomeObserved
	// Clear any obsolete failure reason from the pre-observation state
	// (e.g. "observation not attempted"): a successfully observed replica
	// must never simultaneously report that observation was not attempted.
	// The peer's OWN separately reported reason is preserved below in
	// RemoteReason — it is never confused with the local diagnostic.
	rv.DiagnosticReason = ""
	rv.NodeID = info.NodeID
	rv.Version = info.Version
	rv.CertFingerprint = info.CertFingerprint
	rv.LifecycleState = info.LifecycleState
	rv.ClusterID = info.ClusterID
	rv.EpochID = info.EpochID
	rv.Generation = info.Generation
	rv.RemoteReason = sanitizeDiagnosticReason(info.DiagnosticReason)
	rv.ObservedAt = a.now().UTC().Format(time.RFC3339)
	// MetadataPresent describes ACTUAL cluster/epoch authority metadata
	// presence — not merely the presence of a lifecycle state string.
	rv.MetadataPresent = info.ClusterID != "" || info.EpochID != ""
	if info.ReadinessKnown {
		ready := info.Readiness
		rv.LifecycleAuthorized = &ready
	}
	if info.BootstrapKnown {
		eligible := info.BootstrapSourceEligible
		rv.BootstrapSourceEligible = &eligible
	}
}

// localReplicaView builds the local replica's row from in-process data.
func (a *ClusterViewAggregator) localReplicaView(local ClusterViewLocal, e *memberEntry) ReplicaView {
	rv := ReplicaView{
		Identity:           e.identity,
		NodeID:             local.NodeID,
		IsLocal:            true,
		IsExpected:         e.isExpected,
		DiscoveryState:     discoveryLocal,
		ObservationOutcome: outcomeObserved,
		LifecycleState:     local.LifecycleState,
		ClusterID:          local.ClusterID,
		EpochID:            local.EpochID,
		Generation:         local.Generation,
		Version:            local.Version,
		CertFingerprint:    local.CertFingerprint,
		// Actual cluster/epoch authority metadata presence — a lifecycle
		// state string alone does not make metadata present.
		MetadataPresent:         local.ClusterID != "" || local.EpochID != "",
		BootstrapSourceEligible: local.BootstrapSourceEligible,
		ObservedAt:              a.now().UTC().Format(time.RFC3339),
	}
	if local.LifecycleEnabled {
		auth := local.LifecycleAuthorized
		rv.LifecycleAuthorized = &auth
	}
	if local.ReadinessKnown {
		ready := local.Ready
		rv.Ready = &ready
	}
	return rv
}

// authorityContext is the local authority observation relevant to epoch
// consistency. It is captured before and after the remote aggregation; a
// change, invalidation, or inability to establish it yields uncertainty
// rather than an unsupported positive consistency result.
type authorityContext struct {
	enabled    bool
	authorized bool
	clusterID  string
	epochID    string
	generation int
}

func authorityOf(l ClusterViewLocal) authorityContext {
	return authorityContext{
		enabled:    l.LifecycleEnabled,
		authorized: l.LifecycleAuthorized,
		clusterID:  l.ClusterID,
		epochID:    l.EpochID,
		generation: l.Generation,
	}
}

// finalizeView computes the summary counts and epoch consistency and leaves
// the replica slice in its deterministic order (already established by
// buildMembership). localAfter is the local authority observation captured
// AFTER the remote aggregation; expectedKnown and omitted describe the
// membership-set certainty and truncation.
func (a *ClusterViewAggregator) finalizeView(view *ClusterView, local, localAfter ClusterViewLocal, expectedKnown bool, omitted int) {
	partial := false
	for i := range view.Replicas {
		rv := &view.Replicas[i]
		switch rv.ObservationOutcome {
		case outcomeObserved:
			view.ObservedCount++
			// Count lifecycle READY only when the actual state establishes
			// READY. DEGRADED is NOT counted as READY.
			if rv.LifecycleState == "READY" {
				view.ReadyCount++
			}
		case outcomeUnreachable:
			view.UnreachableCount++
			partial = true
		case outcomeIncomplete, outcomePeerRejected, outcomeLocalBlocked, outcomeInvalid, outcomeNotAttempted:
			view.UnavailableCount++
			partial = true
		case outcomeMissingDiscovery:
			view.MissingCount++
			partial = true
		}
		if rv.DiscoveryState == discoveryDiscovered || rv.DiscoveryState == discoveryUnexpected {
			view.DiscoveredPeerCount++
		}
	}
	// A stale or never-successful discovery means the membership set is
	// incomplete: the aggregation is partial even if every listed peer was
	// observed.
	if !view.DiscoveryComplete {
		partial = true
	}
	// Truncated membership: omitted members are explicitly accounted for
	// and the aggregation is always partial — the rendered topology never
	// implies it represents the entire cluster.
	if omitted > 0 {
		partial = true
	}
	view.PartialAggregation = partial || view.ObservedCount < len(view.Replicas)

	view.EpochConsistency = a.assessEpochConsistency(local, localAfter, view.Replicas, view.DiscoveryComplete, expectedKnown, omitted)
}

// assessEpochConsistency determines the epoch consistency result.
//
// Rules (Milestone 6B Stage 1, corrected):
//
//   - Lifecycle enforcement disabled locally → not_applicable.
//   - Truncated membership (omitted > 0) → unknown. A capped membership can
//     never support a positive cluster-wide conclusion.
//   - The local authority observation is compared before and after the
//     remote aggregation. If its relevant authority context (lifecycle
//     enforcement, authorization decision, cluster ID, epoch ID,
//     generation) CHANGED, became invalid, or cannot be established, →
//     unknown. An unsupported positive result is never reported.
//   - Validated contradictory observations (two or more successful
//     observations with non-empty, differing cluster IDs, or differing
//     (cluster, epoch) pairs) → mismatch. Unvalidated incompatible
//     responses (invalid_response, peer_rejected, missing metadata) are
//     EXCLUDED from evidence and never establish divergence.
//   - A positive "consistent" result requires sufficient valid
//     observations: discovery complete (not stale, at least one successful
//     pass — or off mode), the expected membership established, every
//     membership entry successfully observed INCLUDING the local observer,
//     every observed entry carrying non-empty cluster AND epoch metadata
//     (the local observer included — complete remote observations never
//     establish consistency when local authority metadata is absent), and
//     no unexpected discovered members. Anything less → unknown.
//   - This assessment is over time-bounded observations gathered during a
//     single aggregation, NOT an atomic distributed snapshot. An authority
//     change during aggregation can only surface as a validated
//     contradiction (mismatch) or insufficient evidence (unknown); it can
//     never produce an unsupported "consistent".
func (a *ClusterViewAggregator) assessEpochConsistency(local, localAfter ClusterViewLocal, replicas []ReplicaView, discoveryComplete, expectedKnown bool, omitted int) string {
	if !local.LifecycleEnabled {
		return epochNotApplicable
	}

	// Truncated membership cannot support a cluster-wide conclusion.
	if omitted > 0 {
		return epochUnknown
	}

	// The local authority observation must be stable across the aggregation.
	// A changed, invalidated, or unestablishable authority context yields
	// uncertainty rather than unsupported consistency.
	if authorityOf(localAfter) != authorityOf(local) {
		return epochUnknown
	}

	type pair struct{ clusterID, epochID string }
	clusters := make(map[string]bool)
	pairs := make(map[pair]bool)
	evidenceCount := 0
	addEvidence := func(clusterID, epochID string) {
		if clusterID == "" || epochID == "" {
			return
		}
		evidenceCount++
		clusters[clusterID] = true
		pairs[pair{clusterID, epochID}] = true
	}

	// The local observer contributes its own authority metadata as evidence
	// (the local replica row carries the same values).
	addEvidence(local.ClusterID, local.EpochID)
	for _, rv := range replicas {
		if rv.IsLocal {
			continue // already added from the local diagnostics
		}
		if rv.ObservationOutcome != outcomeObserved {
			continue
		}
		addEvidence(rv.ClusterID, rv.EpochID)
	}

	// Validated contradictions establish a mismatch.
	if len(clusters) > 1 || len(pairs) > 1 {
		return epochMismatch
	}
	if evidenceCount == 0 {
		return epochUnknown
	}

	// A positive conclusion requires sufficient valid observations of the
	// relevant membership set.
	if !discoveryComplete {
		return epochUnknown
	}
	if !expectedKnown {
		// The expected membership could not be established (discovery off
		// with an unverifiable replica count, or no expected identities):
		// a cluster-wide positive conclusion is not supported.
		return epochUnknown
	}
	for _, rv := range replicas {
		if rv.ObservationOutcome != outcomeObserved {
			return epochUnknown
		}
		if rv.IsUnexpected {
			// The discovered membership does not match the expected
			// membership; a cluster-wide positive conclusion is not
			// supported.
			return epochUnknown
		}
		if rv.ClusterID == "" || rv.EpochID == "" {
			// A successful observation without cluster/epoch metadata is
			// not evidence of consistency — for ANY relevant observed
			// member, the local observer included.
			return epochUnknown
		}
	}
	return epochConsistent
}

// classifyPeerError classifies a peer status error into an explicit
// observation outcome and a bounded, sanitized diagnostic reason. It never
// exposes raw remote response bodies.
func classifyPeerError(err error) (string, string) {
	if err == nil {
		return outcomeObserved, ""
	}
	var httpErr *peertls.PeerHTTPStatusError
	if errors.As(err, &httpErr) {
		// The peer answered — it is alive but rejected the request. Only
		// the status code is exposed, never the response body.
		return outcomePeerRejected, fmt.Sprintf("peer rejected the status request (HTTP %d)", httpErr.StatusCode())
	}
	var blockedErr *peertls.PeerBlockedError
	if errors.As(err, &blockedErr) {
		// Local authorization prevented the request; no request was sent.
		return outcomeLocalBlocked, sanitizeDiagnosticReason("local authorization blocked the request: " + blockedErr.Error())
	}
	var ackErr *peertls.PeerAckError
	if errors.As(err, &ackErr) {
		// An invalid or incompatible response (including a malformed
		// status body or a rejected epoch envelope). Not proof the peer
		// is offline, and not automatically an epoch mismatch.
		return outcomeInvalid, sanitizeDiagnosticReason("invalid or incompatible response: " + ackErr.Error())
	}
	var transportErr *peertls.PeerTransportError
	if errors.As(err, &transportErr) {
		// A confirmed network/transport failure.
		return outcomeUnreachable, sanitizeDiagnosticReason("network failure: " + transportErr.Error())
	}
	if peertls.IsTLSVerificationError(err) {
		// A TLS certificate or peer-identity verification failure: an
		// integrity failure, not proof the peer is offline.
		return outcomeInvalid, "peer certificate or identity verification failed"
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// The observation was attempted but did not complete. Not proof
		// the peer is offline.
		return outcomeIncomplete, "observation did not complete (per-peer timeout or request cancellation)"
	}
	// Unknown condition: represent as incomplete rather than claiming the
	// peer is unreachable.
	return outcomeIncomplete, "observation could not be completed"
}

// sanitizeDiagnosticReason bounds and sanitizes a diagnostic reason:
// control characters become spaces, runs of whitespace collapse, and the
// result is truncated to maxDiagnosticReasonRunes runes. Raw remote
// response bodies must never be passed through unbounded.
func sanitizeDiagnosticReason(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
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
		b.WriteRune(r)
	}
	out := strings.TrimSpace(b.String())
	if utf8.RuneCountInString(out) > maxDiagnosticReasonRunes {
		runes := []rune(out)
		out = string(runes[:maxDiagnosticReasonRunes-1]) + "…"
	}
	return out
}

// canonicalPodIdentity canonicalizes a logical replica identity the same
// way discovery does: lowercase, surrounding/trailing dots trimmed, and the
// configured certificate identity suffix stripped when present (supported
// FQDN configurations, e.g. NodeID "gossipgrid-0.gossipgrid-headless.default.svc").
func canonicalPodIdentity(id, suffix string) string {
	id = strings.ToLower(strings.TrimSpace(id))
	id = strings.TrimSuffix(id, ".")
	s := strings.ToLower(strings.TrimSpace(suffix))
	s = strings.TrimSuffix(s, ".")
	if s != "" && strings.HasSuffix(id, "."+s) {
		return strings.TrimSuffix(id, "."+s)
	}
	return id
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func formatUTC(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// handleClusterView is the HTTP handler for GET /api/clusterview.
func (h *Handler) handleClusterView(w http.ResponseWriter, r *http.Request) {
	if h.cfg.ClusterViewAggregator == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cluster view not available")
		return
	}
	view, err := h.cfg.ClusterViewAggregator.ClusterView(r.Context())
	if err != nil {
		switch {
		case errors.Is(err, errAggregationBusy):
			// The bounded number of simultaneous aggregations is already
			// running; reject promptly (no queueing).
			writeJSONError(w, http.StatusServiceUnavailable, "cluster view is busy; try again shortly")
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeJSONError(w, http.StatusServiceUnavailable, "cluster view aggregation timed out")
		default:
			writeJSONError(w, http.StatusInternalServerError, "cluster view aggregation failed")
		}
		return
	}
	writeJSON(w, http.StatusOK, view)
}
