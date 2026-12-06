package web

import (
	"testing"
)

// Telemetry authority-classification regressions (Milestone 6B Stage 2,
// section 3, corrected). The aggregator reads the authority source BEFORE
// and AFTER the remote observation. A stable, complete context is reported
// as-is; an INCOMPLETE identity is blanked to unknown (it can never be
// classified as current); an authority change DURING the aggregation
// yields conservative uncertainty (unknown identities under the current
// lifecycle-enabled flag); and a nil source reports the honest zero value
// (lifecycle disabled / unknown — never a fabricated context).

func TestTelemetryAggregator_AuthoritySourceStableCompleteContext(t *testing.T) {
	agg := newTelTestAggregator(newMockTelQuerier(), threeNodeDiscovery(),
		testTelPage("gossipgrid-0", "a", 1), false)
	agg.SetAuthoritySource(func() (bool, string, string) { return true, "c1", "e1" })

	view := callTelemetry(t, agg, 10)
	want := TelemetryAuthorityView{LifecycleEnabled: true, ClusterID: "c1", EpochID: "e1"}
	if view.Authority != want {
		t.Errorf("view.Authority = %+v, want %+v", view.Authority, want)
	}
}

func TestTelemetryAggregator_AuthoritySourceIncompleteIdentityBlanked(t *testing.T) {
	tests := []struct {
		name    string
		cluster string
		epoch   string
	}{
		{name: "cluster only", cluster: "c1"},
		{name: "epoch only", epoch: "e1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agg := newTelTestAggregator(newMockTelQuerier(), threeNodeDiscovery(),
				testTelPage("gossipgrid-0", "a", 1), false)
			agg.SetAuthoritySource(func() (bool, string, string) { return true, tt.cluster, tt.epoch })

			view := callTelemetry(t, agg, 10)
			// An incomplete identity is never classified as current: both
			// fields are blanked to unknown, preserving the flag.
			want := TelemetryAuthorityView{LifecycleEnabled: true}
			if view.Authority != want {
				t.Errorf("view.Authority = %+v, want %+v (incomplete identity must be blanked to unknown)", view.Authority, want)
			}
		})
	}
}

func TestTelemetryAggregator_AuthorityChangeDuringAggregationIsUncertain(t *testing.T) {
	type authorityRead func() (bool, string, string)
	tests := []struct {
		name     string
		before   authorityRead
		after    authorityRead
		wantAuth TelemetryAuthorityView
	}{
		{
			name:     "epoch moved during the aggregation",
			before:   func() (bool, string, string) { return true, "c1", "e1" },
			after:    func() (bool, string, string) { return true, "c1", "e2" },
			wantAuth: TelemetryAuthorityView{LifecycleEnabled: true},
		},
		{
			name:     "lifecycle protection turned off during the aggregation",
			before:   func() (bool, string, string) { return true, "c1", "e1" },
			after:    func() (bool, string, string) { return false, "", "" },
			wantAuth: TelemetryAuthorityView{LifecycleEnabled: false},
		},
		{
			name:     "authority became unestablishable during the aggregation",
			before:   func() (bool, string, string) { return true, "c1", "e1" },
			after:    func() (bool, string, string) { return true, "", "" },
			wantAuth: TelemetryAuthorityView{LifecycleEnabled: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agg := newTelTestAggregator(newMockTelQuerier(), threeNodeDiscovery(),
				testTelPage("gossipgrid-0", "a", 1), false)
			reads := 0
			agg.SetAuthoritySource(func() (bool, string, string) {
				reads++
				if reads == 1 {
					return tt.before()
				}
				return tt.after()
			})

			view := callTelemetry(t, agg, 10)
			if reads != 2 {
				t.Fatalf("authority source read %d time(s) per aggregation, want 2 (pre- and post-observation)", reads)
			}
			// A change during the aggregation yields conservative
			// uncertainty: unknown identities under the CURRENT
			// lifecycle-enabled flag (never a context no single point in
			// time held for the whole aggregation).
			if view.Authority != tt.wantAuth {
				t.Errorf("view.Authority = %+v, want %+v", view.Authority, tt.wantAuth)
			}
		})
	}
}

func TestTelemetryAggregator_NilAuthoritySourceReportsZeroValue(t *testing.T) {
	agg := newTelTestAggregator(newMockTelQuerier(), threeNodeDiscovery(),
		testTelPage("gossipgrid-0", "a", 1), false)
	// No source installed: the honest zero value — lifecycle disabled /
	// unknown, never a fabricated context.
	view := callTelemetry(t, agg, 10)
	if view.Authority != (TelemetryAuthorityView{}) {
		t.Errorf("view.Authority = %+v, want the zero value (lifecycle disabled / unknown)", view.Authority)
	}
}
