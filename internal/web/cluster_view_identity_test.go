package web

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"gossipgrid/internal/peertls"
)

// Identity-alias mapping regressions (Milestone 6B Stage 3B, identity-
// resolution correction).
//
// The cluster view reports an EXPLICIT per-member visualization alias mapping
// derived from established canonical identity information. These tests pin:
//
//   - the alias is exactly peertls.ExpectedPeerDNSIdentity(podID, suffix),
//     the same certificate identity the mTLS transport requires;
//   - no alias is invented when the suffix is unconfigured or the canonical
//     identity is already a full (dotted) name;
//   - the alias and membership key spaces never overlap;
//   - configured correspondence is independent of the observation outcome;
//   - no dial address or certificate identity leaks into an unrelated field,
//     and recorded membership identities are unchanged.

// aliasesFor returns the alias list reported for one member identity, and
// whether that member appears in the mapping at all.
func aliasesFor(t *testing.T, view *ClusterView, identity string) ([]string, bool) {
	t.Helper()
	for i := range view.IdentityAliases {
		if view.IdentityAliases[i].Identity == identity {
			return view.IdentityAliases[i].Aliases, true
		}
	}
	return nil, false
}

func TestIdentityAliases_DerivedFromConfiguredCertificateIdentity(t *testing.T) {
	// The alias for each short pod identity must be exactly the full DNS
	// certificate identity the aggregator already uses for peer queries —
	// never a prefix rule and never a new invention.
	querier := newMockPeerQuerier()
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))
	querier.setResponse("gossipgrid-2", observedPeer("gossipgrid-2"))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "gossipgrid-2:8443", PodIdentity: "gossipgrid-2"},
	)
	view := callClusterView(t, newTestAggregator(querier, disc, true, true))

	if len(view.IdentityAliases) != 3 {
		t.Fatalf("IdentityAliases = %d entries, want one per member: %+v", len(view.IdentityAliases), view.IdentityAliases)
	}
	for _, identity := range []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"} {
		aliases, ok := aliasesFor(t, view, identity)
		if !ok {
			t.Fatalf("member %q has no alias entry: %+v", identity, view.IdentityAliases)
		}
		if len(aliases) != 1 {
			t.Fatalf("member %q aliases = %v, want exactly the one established certificate identity", identity, aliases)
		}
		want := peertls.ExpectedPeerDNSIdentity(identity, testSuffix)
		if aliases[0] != want {
			t.Errorf("member %q alias = %q, want %q", identity, aliases[0], want)
		}
	}

	// The alias must be the SAME string the aggregator used to query the
	// peer, so the browser and the transport cannot disagree.
	for _, pod := range []string{"gossipgrid-1", "gossipgrid-2"} {
		aliases, _ := aliasesFor(t, view, pod)
		if got := querier.lastIdentity(pod); got != aliases[0] {
			t.Errorf("query identity %q differs from the reported alias %q", got, aliases[0])
		}
	}
}

func TestIdentityAliases_NoSuffixConfigured_ClaimsNoAlias(t *testing.T) {
	// Without a configured identity suffix there is no established second
	// spelling, so NO alias may be claimed. Inventing one would fabricate an
	// identity no component produces.
	querier := newMockPeerQuerier()
	disc := testDiscovery([]string{"gossipgrid-0", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"})

	agg := NewClusterViewAggregator(
		func() ClusterViewLocal { return testLocal(false) },
		func() ClusterViewDiscovery { return disc },
		querier.query,
		"", // no identity suffix
		false,
		nil,
	)
	view := callClusterView(t, agg)

	if len(view.IdentityAliases) != 0 {
		t.Fatalf("IdentityAliases = %+v, want none without a configured suffix", view.IdentityAliases)
	}
	// The membership itself is unchanged: the absence of aliases never
	// removes or renames a member.
	if len(view.Replicas) != 2 {
		t.Errorf("replicas = %d, want 2", len(view.Replicas))
	}
}

func TestIdentityAliases_FullDottedIdentity_ClaimsNoAlias(t *testing.T) {
	// A member whose canonical identity is ALREADY a full name must not get
	// "<name>.<suffix>" appended: that string is an identity nothing produces.
	// This is the unrelated-namespace case from the architect review — the
	// host is a distinct member under its own full name, never an alias of a
	// short pod identity.
	querier := newMockPeerQuerier()
	unrelated := "gossipgrid-1.other-namespace.svc.cluster.local"
	disc := testDiscovery([]string{"gossipgrid-0"},
		ClusterViewPeer{Identity: unrelated, DialAddr: unrelated + ":8443", PodIdentity: ""})

	view := callClusterView(t, newTestAggregator(querier, disc, false, true))

	// The host is reported as its own member with its recorded identity
	// preserved verbatim.
	row := replicaFor(t, view, unrelated)
	if row.Identity != unrelated {
		t.Errorf("recorded identity was rewritten: %q, want %q", row.Identity, unrelated)
	}
	// No alias is claimed for it, and no short pod identity is invented.
	if aliases, ok := aliasesFor(t, view, unrelated); ok {
		t.Errorf("a full dotted identity must not be given an alias, got %v", aliases)
	}
	if _, ok := aliasesFor(t, view, "gossipgrid-1"); ok {
		t.Error("an unrelated-namespace host invented a short pod identity alias")
	}
	if len(view.Replicas) != 2 {
		t.Fatalf("replicas = %d, want the local observer plus the discovered host", len(view.Replicas))
	}
}

func TestIdentityAliases_AliasNeverShadowsAMemberIdentity(t *testing.T) {
	// Defensive invariant guard (see buildIdentityAliases): an alias that
	// would collide with a member identity is dropped, so the alias and
	// membership key spaces never overlap and an exact lookup always has
	// exactly one meaning. Membership identities are canonicalized, so this
	// cannot arise through buildClusterMembership today; the guard pins the
	// separation directly.
	shadowing := "gossipgrid-1." + testSuffix
	entries := []memberEntry{
		{identity: "gossipgrid-1"},
		{identity: shadowing},
		{identity: "gossipgrid-2"},
	}
	got := buildIdentityAliases(entries, testSuffix)
	view := &ClusterView{IdentityAliases: got}

	// The colliding alias is dropped, not emitted under either member.
	for _, entry := range got {
		for _, alias := range entry.Aliases {
			if alias == shadowing {
				t.Fatalf("alias %q shadows a member identity and must be dropped: %+v", alias, got)
			}
		}
	}
	// The member that would have owned it claims NO alias rather than a
	// guessed one — a consumer then reports that spelling as unresolved.
	if _, ok := aliasesFor(t, view, "gossipgrid-1"); ok {
		t.Error("the member whose alias would shadow a member identity must claim no alias")
	}
	// An unrelated member is unaffected by the collision.
	aliases, ok := aliasesFor(t, view, "gossipgrid-2")
	if !ok {
		t.Fatal("an unrelated member lost its alias entry because of another member's collision")
	}
	if len(aliases) != 1 || aliases[0] != "gossipgrid-2."+testSuffix {
		t.Errorf("gossipgrid-2 aliases = %v", aliases)
	}
}

func TestIdentityAliases_CorrespondenceIsNotAnObservation(t *testing.T) {
	// Configured identity correspondence must be reported independently of
	// whether the member was actually observed. An unreachable, missing, or
	// never-attempted member still has its established alias; the alias is
	// NOT evidence of a successful authenticated observation.
	querier := newMockPeerQuerier()
	querier.setError("gossipgrid-1", peertls.NewPeerTransportError("gossipgrid-1", "connection refused", context.DeadlineExceeded))

	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
		// gossipgrid-2 is expected but NOT discovered.
	)
	view := callClusterView(t, newTestAggregator(querier, disc, true, true))

	// Every member keeps its established alias regardless of outcome.
	for _, identity := range []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"} {
		aliases, ok := aliasesFor(t, view, identity)
		if !ok || len(aliases) != 1 {
			t.Fatalf("member %q lost its alias entry: %+v", identity, view.IdentityAliases)
		}
		if row := replicaFor(t, view, identity); row.ObservationOutcome == "" {
			t.Errorf("member %q has no explicit observation outcome", identity)
		}
	}

	// The two REMOTE members failed to be observed, yet still carry aliases:
	// the alias is configured correspondence, never observation evidence.
	unreachable := replicaFor(t, view, "gossipgrid-1")
	if unreachable.ObservationOutcome != outcomeUnreachable {
		t.Errorf("gossipgrid-1 outcome = %q, want unreachable", unreachable.ObservationOutcome)
	}
	missing := replicaFor(t, view, "gossipgrid-2")
	if missing.ObservationOutcome != outcomeMissingDiscovery {
		t.Errorf("gossipgrid-2 outcome = %q, want missing_discovery", missing.ObservationOutcome)
	}
	// Only the local observer is observed here, so an alias can never be
	// read as an observation conclusion for a remote member.
	if got := view.ObservedCount; got != 1 {
		t.Errorf("observed_count = %d, want 1 (the local observer only)", got)
	}
}

func TestIdentityAliases_DeterministicOrderAndNoAddressLeakage(t *testing.T) {
	// The mapping is deterministic (membership order) and never carries a
	// dial address, a port, or any transport detail.
	querier := newMockPeerQuerier()
	disc := testDiscovery(
		[]string{"gossipgrid-0", "gossipgrid-2", "gossipgrid-1"},
		ClusterViewPeer{Identity: "gossipgrid-2", DialAddr: "10.1.2.3:8443", PodIdentity: "gossipgrid-2"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"},
	)
	agg := newTestAggregator(querier, disc, false, true)
	first := callClusterView(t, agg)
	second := callClusterView(t, agg)

	if len(first.IdentityAliases) != len(second.IdentityAliases) {
		t.Fatalf("alias mapping is not stable across calls")
	}
	for i := range first.IdentityAliases {
		if first.IdentityAliases[i].Identity != second.IdentityAliases[i].Identity ||
			strings.Join(first.IdentityAliases[i].Aliases, ",") != strings.Join(second.IdentityAliases[i].Aliases, ",") {
			t.Errorf("alias entry %d differs across calls: %+v vs %+v",
				i, first.IdentityAliases[i], second.IdentityAliases[i])
		}
	}

	// Deterministic: sorted by membership identity order.
	for i := 1; i < len(first.IdentityAliases); i++ {
		if first.IdentityAliases[i-1].Identity > first.IdentityAliases[i].Identity {
			t.Errorf("alias mapping is not in membership order: %+v", first.IdentityAliases)
			break
		}
	}

	encoded, err := json.Marshal(first.IdentityAliases)
	if err != nil {
		t.Fatalf("marshalling aliases: %v", err)
	}
	body := string(encoded)
	for _, forbidden := range []string{":8443", "10.1.2.3", "dial", "addr", "port"} {
		if strings.Contains(body, forbidden) {
			t.Errorf("alias mapping leaked %q: %s", forbidden, body)
		}
	}

	// Membership identities are unchanged by the addition of the mapping.
	for _, identity := range []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"} {
		replicaFor(t, first, identity)
	}
}

func TestIdentityAliases_TruncatedMembershipClaimsNoAliasForOmittedMembers(t *testing.T) {
	// Aliases are derived from the RETAINED membership only. A member dropped
	// by the maxMembershipRows cap must not appear in the mapping: reporting
	// an alias for a member the view does not render would resurrect it.
	querier := newMockPeerQuerier()
	peers := make([]ClusterViewPeer, 0, maxMembershipRows+5)
	expected := make([]string, 0, maxMembershipRows+5)
	for i := 0; i <= maxMembershipRows+5; i++ {
		id := podIdentityForTest(i)
		expected = append(expected, id)
		peers = append(peers, ClusterViewPeer{Identity: id, DialAddr: id + ":8443", PodIdentity: id})
	}
	disc := testDiscovery(expected, peers...)
	view := callClusterView(t, newTestAggregator(querier, disc, false, true))

	if view.OmittedMemberCount == 0 {
		t.Fatalf("fixture did not exceed the membership cap (omitted=%d)", view.OmittedMemberCount)
	}
	if len(view.Replicas) != maxMembershipRows {
		t.Errorf("replicas = %d, want the cap %d", len(view.Replicas), maxMembershipRows)
	}
	rendered := make(map[string]bool, len(view.Replicas))
	for _, rv := range view.Replicas {
		rendered[rv.Identity] = true
	}
	for _, entry := range view.IdentityAliases {
		if !rendered[entry.Identity] {
			t.Errorf("alias reported for a member the view does not render: %q", entry.Identity)
		}
	}
	if len(view.IdentityAliases) != len(view.Replicas) {
		t.Errorf("alias entries = %d, want one per rendered member (%d)",
			len(view.IdentityAliases), len(view.Replicas))
	}
}

// podIdentityForTest builds a canonical short pod identity for the fixture.
func podIdentityForTest(i int) string {
	return "gossipgrid-" + strconv.Itoa(i)
}

// TestIdentityAliases_LocalObserverIncluded pins that the local member is
// part of the mapping too: the observer's own recorded spelling can be the
// full DNS identity, and the observer is not exempt from resolution.
func TestIdentityAliases_LocalObserverIncluded(t *testing.T) {
	querier := newMockPeerQuerier()
	disc := testDiscovery([]string{"gossipgrid-0"},
		ClusterViewPeer{Identity: "gossipgrid-1", DialAddr: "gossipgrid-1:8443", PodIdentity: "gossipgrid-1"})
	querier.setResponse("gossipgrid-1", observedPeer("gossipgrid-1"))

	view := callClusterView(t, newTestAggregator(querier, disc, true, true))
	aliases, ok := aliasesFor(t, view, "gossipgrid-0")
	if !ok {
		t.Fatalf("the local observer has no alias entry: %+v", view.IdentityAliases)
	}
	if len(aliases) != 1 || aliases[0] != "gossipgrid-0."+testSuffix {
		t.Errorf("local aliases = %v", aliases)
	}
	if !replicaFor(t, view, "gossipgrid-0").IsLocal {
		t.Error("gossipgrid-0 should be the local row")
	}
}
