package main

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"gossipgrid/internal/config"
)

// Production dependency-wiring helpers (main.go). These convert the
// validated environment configuration into the concrete subsystem configs
// (discovery, gossip, anti-entropy, peer TLS) at startup. They are pure
// functions, so they are unit-tested here directly: a mis-wired field or a
// lost validation call fails startup in production, and these tests pin the
// conversion boundaries without starting any engine or touching the network.

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestLevelFromName(t *testing.T) {
	cases := []struct {
		name string
		want slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
		// Unknown names fall back to info (config validation already rejects
		// unknown levels; this is defense in depth).
		{"verbose", slog.LevelInfo},
		{"", slog.LevelInfo},
	}
	for _, tc := range cases {
		if got := levelFromName(tc.name); got != tc.want {
			t.Errorf("levelFromName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestExpectedReplicaIdentities(t *testing.T) {
	got := expectedReplicaIdentities("gossipgrid", "3")
	want := []string{"gossipgrid-0", "gossipgrid-1", "gossipgrid-2"}
	if len(got) != len(want) {
		t.Fatalf("expectedReplicaIdentities = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expectedReplicaIdentities = %v, want %v", got, want)
		}
	}
	// Unparseable or non-positive counts yield an empty list (the barrier
	// then has no expected remote peers; config validation catches the
	// misconfiguration upstream).
	for _, bad := range []string{"abc", "0", "-1", ""} {
		if ids := expectedReplicaIdentities("gossipgrid", bad); len(ids) != 0 {
			t.Errorf("expectedReplicaIdentities(%q) = %v, want empty", bad, ids)
		}
	}
}

func TestSplitTrimPeers(t *testing.T) {
	got := splitTrimPeers(" 127.0.0.1:8443 ,, peer-2:8444 ,")
	want := []string{"127.0.0.1:8443", "peer-2:8444"}
	if len(got) != len(want) {
		t.Fatalf("splitTrimPeers = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("splitTrimPeers = %q, want %q", got, want)
		}
	}
	if got := splitTrimPeers(""); len(got) != 0 {
		t.Errorf("splitTrimPeers(\"\") = %q, want empty", got)
	}
}

func TestBuildDiscoveryConfigStatic(t *testing.T) {
	cfg := &config.Config{
		DiscoveryMode:     "static",
		NodeID:            "gossipgrid-0",
		StatefulSetName:   "gossipgrid",
		ExpectedReplicas:  "3",
		StaticPeers:       "127.0.0.1:8443, 127.0.0.1:8444",
		DiscoveryInterval: "10s",
		DiscoveryTimeout:  "3s",
	}
	dc, err := buildDiscoveryConfig(cfg)
	if err != nil {
		t.Fatalf("buildDiscoveryConfig: %v", err)
	}
	if dc.ExpectedReplicas != 3 {
		t.Errorf("ExpectedReplicas = %d, want 3", dc.ExpectedReplicas)
	}
	if len(dc.StaticPeers) != 2 || dc.StaticPeers[0] != "127.0.0.1:8443" || dc.StaticPeers[1] != "127.0.0.1:8444" {
		t.Errorf("StaticPeers = %q, want the trimmed pair", dc.StaticPeers)
	}
	if dc.NodeID != "gossipgrid-0" || dc.StatefulSetName != "gossipgrid" {
		t.Errorf("identity fields not carried over: NodeID=%q StatefulSetName=%q", dc.NodeID, dc.StatefulSetName)
	}
}

func TestBuildDiscoveryConfigDNS(t *testing.T) {
	cfg := &config.Config{
		DiscoveryMode:       "dns",
		NodeID:              "gossipgrid-0",
		DiscoveryDNSName:    "gossipgrid-headless.gossipgrid.svc.cluster.local",
		DiscoverySRVService: "peer",
		StatefulSetName:     "gossipgrid",
		ExpectedReplicas:    "5",
		DiscoveryInterval:   "10s",
		DiscoveryTimeout:    "3s",
	}
	dc, err := buildDiscoveryConfig(cfg)
	if err != nil {
		t.Fatalf("buildDiscoveryConfig: %v", err)
	}
	if dc.Interval != 10*time.Second || dc.Timeout != 3*time.Second {
		t.Errorf("Interval/Timeout = %v/%v, want 10s/3s", dc.Interval, dc.Timeout)
	}
	if dc.ExpectedReplicas != 5 {
		t.Errorf("ExpectedReplicas = %d, want 5", dc.ExpectedReplicas)
	}
}

func TestBuildDiscoveryConfigErrors(t *testing.T) {
	base := func() *config.Config {
		return &config.Config{
			NodeID:            "gossipgrid-0",
			StatefulSetName:   "gossipgrid",
			ExpectedReplicas:  "3",
			DiscoveryInterval: "10s",
			DiscoveryTimeout:  "3s",
		}
	}

	t.Run("unparseable replicas", func(t *testing.T) {
		cfg := base()
		cfg.DiscoveryMode = "off"
		cfg.ExpectedReplicas = "many"
		if _, err := buildDiscoveryConfig(cfg); err == nil {
			t.Fatal("expected error for unparseable ExpectedReplicas")
		}
	})

	t.Run("dns malformed interval", func(t *testing.T) {
		cfg := base()
		cfg.DiscoveryMode = "dns"
		cfg.DiscoveryDNSName = "gossipgrid-headless.default.svc"
		cfg.DiscoverySRVService = "peer"
		cfg.DiscoveryInterval = "soon"
		_, err := buildDiscoveryConfig(cfg)
		if err == nil || !strings.Contains(err.Error(), "discovery interval") {
			t.Fatalf("expected discovery interval error, got %v", err)
		}
	})

	t.Run("static mode without peers fails validation", func(t *testing.T) {
		cfg := base()
		cfg.DiscoveryMode = "static"
		cfg.StaticPeers = " , "
		if _, err := buildDiscoveryConfig(cfg); err == nil {
			t.Fatal("expected validation error for static mode with no peers")
		}
	})
}

func TestBuildGossipEngine(t *testing.T) {
	valid := &config.Config{
		GossipFanout:        2,
		GossipRounds:        3,
		GossipWorkers:       4,
		GossipQueueCapacity: 256,
		GossipMaxAttempts:   3,
		GossipRetryBase:     250 * time.Millisecond,
		GossipRetryMax:      5 * time.Second,
		PeerIdentitySuffix:  "gossipgrid-headless.gossipgrid.svc.cluster.local",
	}
	eng := buildGossipEngine(valid, testLogger())
	if eng == nil {
		t.Fatal("buildGossipEngine returned nil for a valid configuration")
	}

	// An invalid gossip configuration yields nil (the error is logged and
	// the caller aborts startup) rather than a partially built engine.
	invalid := *valid
	invalid.GossipFanout = 0
	if eng := buildGossipEngine(&invalid, testLogger()); eng != nil {
		t.Fatal("buildGossipEngine returned a non-nil engine for an invalid configuration")
	}
}

func TestBuildAntiEntropyEngine(t *testing.T) {
	valid := &config.Config{
		AntiEntropyInterval:        30 * time.Second,
		AntiEntropyPageSize:        128,
		AntiEntropyFetchBatchSize:  8,
		AntiEntropyMaxPagesPerPeer: 4,
		AntiEntropyWorkers:         2,
		AntiEntropyRequestTimeout:  5 * time.Second,
	}
	eng := buildAntiEntropyEngine(valid, testLogger())
	if eng == nil {
		t.Fatal("buildAntiEntropyEngine returned nil for a valid configuration")
	}

	// FetchBatchSize above the protocol bound (8) must fail validation and
	// yield nil — the bound protects the 256 KiB sync response limit.
	invalid := *valid
	invalid.AntiEntropyFetchBatchSize = 9
	if eng := buildAntiEntropyEngine(&invalid, testLogger()); eng != nil {
		t.Fatal("buildAntiEntropyEngine returned a non-nil engine for an out-of-bounds fetch batch size")
	}
}

func TestBuildPeerTLSConfig(t *testing.T) {
	valid := &config.Config{
		PeerCertFile:          "/certs/tls.crt",
		PeerKeyFile:           "/certs/tls.key",
		PeerTrustBundleFile:   "/certs-ca/ca-bundle.pem",
		PeerIdentitySuffix:    "gossipgrid-headless.gossipgrid.svc.cluster.local",
		StatefulSetName:       "gossipgrid",
		NodeID:                "gossipgrid-0",
		ExpectedReplicas:      "5",
		PeerTLSReloadInterval: "2s",
	}
	pc, err := buildPeerTLSConfig(valid)
	if err != nil {
		t.Fatalf("buildPeerTLSConfig: %v", err)
	}
	if pc.CertFile != valid.PeerCertFile || pc.KeyFile != valid.PeerKeyFile ||
		pc.TrustBundleFile != valid.PeerTrustBundleFile ||
		pc.IdentitySuffix != valid.PeerIdentitySuffix ||
		pc.StatefulSetName != valid.StatefulSetName || pc.NodeID != valid.NodeID {
		t.Errorf("peer TLS config fields not carried over: %+v", pc)
	}
	if pc.ExpectedReplicas != 5 || pc.ReloadInterval != 2*time.Second {
		t.Errorf("ExpectedReplicas/ReloadInterval = %d/%v, want 5/2s", pc.ExpectedReplicas, pc.ReloadInterval)
	}

	t.Run("unparseable replicas", func(t *testing.T) {
		bad := *valid
		bad.ExpectedReplicas = "five"
		if _, err := buildPeerTLSConfig(&bad); err == nil {
			t.Fatal("expected error for unparseable ExpectedReplicas")
		}
	})

	t.Run("malformed reload interval", func(t *testing.T) {
		bad := *valid
		bad.PeerTLSReloadInterval = "fast"
		if _, err := buildPeerTLSConfig(&bad); err == nil {
			t.Fatal("expected error for malformed reload interval")
		}
	})

	t.Run("missing cert file fails validation", func(t *testing.T) {
		bad := *valid
		bad.PeerCertFile = ""
		if _, err := buildPeerTLSConfig(&bad); err == nil {
			t.Fatal("expected validation error for empty cert file")
		}
	})
}
