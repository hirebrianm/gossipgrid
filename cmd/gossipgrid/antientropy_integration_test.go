// Package main: five-node anti-entropy integration test (Milestone 4C).
//
// This test exercises the real anti-entropy engine with five independent
// replicas, each with its own SQLite database, workload certificate, public
// HTTP listener, private peer listener (with sync endpoints registered),
// static discovery, and anti-entropy engine. Real mTLS and real SQLite are
// used; no fake delivery implementations.
//
// Scenarios:
//
//	A. Repair gossip misses (node down, anti-entropy repairs after recovery)
//	B. Replica replacement (new empty node retrieves all historical messages)
//	C. Concurrent writers (all nodes converge on the same message set)
//	D. Pagination stress (cursor advances across cycles)
//	E. Recovery and isolation (disconnect, verify, reconnect, clean shutdown)
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/antientropy"
	"gossipgrid/internal/discovery"
	"gossipgrid/internal/peertls"
	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
)

const (
	aeSuffix      = "gossipgrid-headless.ae.svc"
	aeStatefulSet = "gossipgrid"
	aeReplicas    = 5
)

// aeNode is a self-contained GossipGrid peer for the anti-entropy integration
// test. It has a store, public listener, peer listener (with sync endpoints),
// and an anti-entropy engine.
type aeNode struct {
	mgr          *peertls.Manager
	client       *peertls.Client
	peerAddr     string
	podID        string
	store        *store.Store
	publicAddr   string
	peerSrv      *peertls.PeerServer
	peerHTTP     *http.Server
	peerListener net.Listener
	peerDone     chan struct{} // closed when the current peerHTTP Serve returns
	publicDone   chan struct{} // closed when the public server's Serve returns
	engine       *antientropy.Engine
	discMgr      *discovery.Manager

	peerListenerMu sync.Mutex
	peerServing    bool

	// Close functions (idempotent).
	peerShutdown   func()
	publicShutdown func()
}

// aeStopServingInstanceOpts configures the bounded shutdown of a serving
// instance.
type aeStopServingInstanceOpts struct {
	shutdownTimeout  time.Duration // graceful Shutdown deadline (default 2s)
	terminateTimeout time.Duration // bounded wait for Serve termination (default 2s)
}

// aeStopServingInstance performs a bounded graceful shutdown of a serving
// instance (http.Server + net.Listener + completion channel) and verifies
// actual Serve termination. On a graceful Shutdown error (including a
// context deadline), it invokes Close as a forced-cleanup fallback. It returns
// the original graceful shutdown error joined with any unexpected forced-close
// or listener-close errors, so an incomplete shutdown is never silently
// treated as successful.
//
// The completion channel is the authoritative termination signal: only when it
// is closed (the Serve goroutine has returned) is the instance considered
// terminated. A closed completion channel alone — even with the listener still
// open — does not by itself establish that active handlers have completed or
// that graceful shutdown succeeded; the graceful shutdown error is still
// returned.
//
// The caller is responsible for current-instance ownership (passing the
// correct http.Server, net.Listener, and completion channel) and for
// synchronization (holding peerListenerMu or ensuring exclusive access).
// Repeated shutdown of a fully closed server is safe. A closed Serve signal
// alone must not bypass shutdown of active connections.
func aeStopServingInstance(t *testing.T, label string, srv *http.Server, ln net.Listener, done chan struct{}, opts ...aeStopServingInstanceOpts) error {
	t.Helper()
	o := aeStopServingInstanceOpts{shutdownTimeout: 2 * time.Second, terminateTimeout: 2 * time.Second}
	if len(opts) > 0 {
		o = opts[0]
	}
	// Graceful shutdown: wait for in-flight requests to complete (bounded).
	sctx, scancel := context.WithTimeout(context.Background(), o.shutdownTimeout)
	shutdownErr := srv.Shutdown(sctx)
	scancel()
	// On graceful shutdown failure, invoke Close as a forced-cleanup fallback
	// to release any remaining connections and unblock the Serve goroutine.
	var forcedErr error
	if shutdownErr != nil {
		if cerr := srv.Close(); cerr != nil && !errors.Is(cerr, net.ErrClosed) {
			forcedErr = fmt.Errorf("forced close after Shutdown failure: %w", cerr)
		}
	}
	// Close the listener (idempotent; a second close on an already-closed
	// listener returns an error wrapping net.ErrClosed, which is expected).
	var listenerErr error
	if lerr := ln.Close(); lerr != nil && !errors.Is(lerr, net.ErrClosed) {
		listenerErr = fmt.Errorf("listener close: %w", lerr)
	}
	// Verify actual Serve termination with a bounded wait. Only the completion
	// channel (the Serve goroutine's defer close) is authoritative.
	var terminationErr error
	select {
	case <-done:
		// Serve terminated as expected.
	case <-time.After(o.terminateTimeout):
		terminationErr = fmt.Errorf("%s: Serve did not terminate within %v after shutdown (incomplete shutdown)", label, o.terminateTimeout)
	}
	// Join all failures: the original graceful shutdown error is preserved even
	// when forced cleanup succeeded, and unexpected close/termination errors are
	// surfaced alongside it. A nil result means the shutdown was clean.
	return errors.Join(shutdownErr, forcedErr, listenerErr, terminationErr)
}

// aeStopCurrentPeer is the consolidated ownership helper for stopping the
// node's CURRENT peer serving instance. It serializes peer stop operations
// with peerListenerMu (start and stop share the lock), reads the current
// peerHTTP/peerListener/peerDone under the lock, and performs the bounded
// shutdown. It sets peerServing=false ONLY after verifying that the current
// instance's completion channel is closed (i.e. the Serve goroutine has
// actually terminated). If termination is not verified it returns an error and
// PRESERVES ownership of the current instance: peerServing stays true so
// aeStartPeer will not replace it, and subsequent cleanup may retry.
//
// Note: the serving goroutine and the peer HTTP handlers do not acquire
// peerListenerMu (the serving goroutine only closes peerDone on exit, and the
// handlers are served directly on the listener without taking this lock), so
// it is safe to hold the mutex across the bounded shutdown operations here.
func aeStopCurrentPeer(t *testing.T, node *aeNode, label string, opts ...aeStopServingInstanceOpts) error {
	t.Helper()
	node.peerListenerMu.Lock()
	defer node.peerListenerMu.Unlock()
	if !node.peerServing {
		return nil // idempotent: already stopped
	}
	srv := node.peerHTTP
	ln := node.peerListener
	done := node.peerDone
	// Bounded shutdown + Serve-termination verification (retains ownership on
	// unverified termination via the return error; peerServing is still true).
	err := aeStopServingInstance(t, label, srv, ln, done, opts...)
	if err == nil {
		// Termination verified (or already terminated): clear ownership.
		node.peerServing = false
	}
	return err
}

// newAENode starts a GossipGrid peer node with anti-entropy enabled.
func newAENode(t *testing.T, ca *testCA, podID string) *aeNode {
	t.Helper()
	dir := t.TempDir()
	cert, key := issueLeafCert(t, ca, podID+"."+aeSuffix)
	chainPEM, keyPEM := certKeyPEMTwo(t, cert, key, ca)
	certFile := writePEMFile(t, dir, "cert.pem", chainPEM)
	keyFile := writePEMFile(t, dir, "key.pem", keyPEM)
	trustFile := writePEMFile(t, dir, "ca-bundle.pem", ca.pem)

	mgr := peertls.New(peertls.Config{
		CertFile:         certFile,
		KeyFile:          keyFile,
		TrustBundleFile:  trustFile,
		IdentitySuffix:   aeSuffix,
		StatefulSetName:  aeStatefulSet,
		NodeID:           podID,
		ExpectedReplicas: aeReplicas,
		ReloadInterval:   50 * time.Millisecond,
	}, nil)
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("%s: manager Start: %v", podID, err)
	}
	t.Cleanup(mgr.Shutdown)

	// Open the store.
	st, err := store.New(dir + "/node.db")
	if err != nil {
		t.Fatalf("%s: store.New: %v", podID, err)
	}
	closed := false
	closeStore := func() {
		if !closed {
			closed = true
			_ = st.Close()
		}
	}
	t.Cleanup(closeStore)

	// Peer server WITH anti-entropy sync endpoints enabled.
	peerSrv := peertls.NewPeerServerWithSync(mgr, ":0", podID, "v0.1.0-ae", st, true, true, nil, 0)

	// Listen on a random loopback port.
	tlsListener, err := aeTlsListen("127.0.0.1:0", mgr.TLSConfigForServer())
	if err != nil {
		t.Fatalf("%s: tls.Listen: %v", podID, err)
	}
	addr := tlsListener.Addr().String()
	httpSrv := &http.Server{Handler: peerSrv.Handler()}
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		_ = httpSrv.Serve(tlsListener)
	}()

	// Register peer cleanup before acquiring the public listener: public
	// initialization can fail and call Fatalf.
	node := &aeNode{
		mgr: mgr, client: peertls.NewClient(mgr),
		peerAddr: addr, podID: podID, store: st,
		peerSrv: peerSrv, peerHTTP: httpSrv, peerListener: tlsListener,
		peerDone: peerDone, peerServing: true,
	}
	// peerShutdown stops the CURRENT node.peer serving instance via the
	// consolidated ownership helper (aeStopCurrentPeer), which serializes on
	// peerListenerMu and clears peerServing only after verified Serve
	// termination. Idempotent: a second call on an already-stopped node is a
	// no-op (peerServing=false guard).
	node.peerShutdown = func() {
		if err := aeStopCurrentPeer(t, node, podID); err != nil {
			t.Errorf("%s: peer shutdown: %v", podID, err)
		}
	}
	t.Cleanup(node.peerShutdown)

	// Public HTTP listener.
	publicSrv := newPublicServer(t, podID, st)
	node.publicAddr = publicSrv.addr
	node.publicDone = publicSrv.done
	node.publicShutdown = func() {
		if err := aeStopServingInstance(t, podID+"-public", publicSrv.srv, publicSrv.listener, publicSrv.done); err != nil {
			t.Errorf("%s: public shutdown: %v", podID, err)
		}
	}
	t.Cleanup(node.publicShutdown)

	return node
}

// wireAntiEntropyForNode creates a static discovery manager and anti-entropy
// engine for the given node using the production bridge pattern. Address
// overrides map pod identities to the actual loopback dial addresses (the
// static peer list uses FQDNs for identity, but the real dial address is
// 127.0.0.1:<port>).
func wireAntiEntropyForNode(t *testing.T, node *aeNode, allNodes []*aeNode, cfg antientropy.Config) {
	t.Helper()
	ctx := context.Background()

	// Build the address override map: pod identity → real loopback address.
	addrOverrides := make(map[string]string)
	staticPeers := make([]string, 0, len(allNodes)-1)
	for _, other := range allNodes {
		if other.podID == node.podID {
			continue
		}
		staticPeers = append(staticPeers, other.podID+"."+aeSuffix+":8443")
		addrOverrides[other.podID] = other.peerAddr
	}

	discCfg := discovery.Config{
		Mode:             discovery.ModeStatic,
		StaticPeers:      staticPeers,
		StatefulSetName:  aeStatefulSet,
		NodeID:           node.podID,
		ExpectedReplicas: aeReplicas,
		DNSName:          aeSuffix,
	}
	discMgr := discovery.NewManager(discCfg, nil, nil)
	if err := discMgr.Start(ctx); err != nil {
		t.Fatalf("%s: discovery Start: %v", node.podID, err)
	}
	t.Cleanup(discMgr.Shutdown)
	node.discMgr = discMgr

	// Build the peer source with address overrides: the snapshot function
	// overrides the Address field with the real loopback dial address.
	peerSource := antientropy.NewDiscoveryPeerSource(aeSuffix, func() antientropy.PeerSourceSnapshot {
		ds := discMgr.Snapshot()
		peers := make([]antientropy.PeerSourceInfo, len(ds.Peers))
		for i, p := range ds.Peers {
			addr := p.Address
			if override, ok := addrOverrides[p.PodIdentity]; ok {
				addr = override
			}
			peers[i] = antientropy.PeerSourceInfo{
				Hostname:    p.Hostname,
				PodIdentity: p.PodIdentity,
				Address:     addr,
			}
		}
		var localNode *antientropy.PeerSourceInfo
		if ds.LocalNode != nil {
			localNode = &antientropy.PeerSourceInfo{
				Hostname:    ds.LocalNode.Hostname,
				PodIdentity: ds.LocalNode.PodIdentity,
			}
		}
		expected := make([]string, len(ds.ExpectedIdentities))
		for i, id := range ds.ExpectedIdentities {
			expected[i] = id.Hostname
		}
		return antientropy.PeerSourceSnapshot{
			Peers:              peers,
			LocalNode:          localNode,
			ExpectedIdentities: expected,
			Stale:              ds.Stale,
			Mode:               string(ds.Mode),
		}
	})

	engine := antientropy.New(cfg, peerSource, nil, nil, nil, nil)
	node.engine = engine

	// Set the real dependencies.
	engine.SetPeerSource(peerSource)
	engine.SetInventoryClient(node.client)
	engine.SetMessageFetcher(node.client)
	engine.SetLocalStore(node.store)

	if err := engine.Start(ctx); err != nil {
		t.Fatalf("%s: anti-entropy Start: %v", node.podID, err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		engine.Stop(sctx)
		cancel()
	})
}

// aePost creates a message on a node via the public API and returns the ID.
func aePost(t *testing.T, node *aeNode, body string) string {
	t.Helper()
	status, respBody, err := postPublicJSON(t, node.publicAddr, fmt.Sprintf(`{"body":%q}`, body))
	if err != nil {
		t.Fatalf("POST to %s: %v", node.podID, err)
	}
	if status != http.StatusCreated {
		t.Fatalf("POST to %s: status %d, want 201", node.podID, status)
	}
	var msg store.Message
	if err := json.Unmarshal([]byte(respBody), &msg); err != nil {
		t.Fatalf("decoding POST response: %v", err)
	}
	return msg.ID
}

// aeHasMsg checks whether a node's store contains a message with the given ID.
func aeHasMsg(node *aeNode, id string) bool {
	msg, err := node.store.GetByID(id)
	if err != nil {
		return false
	}
	return msg.ID == id
}

// aeMessageCount returns the number of messages in a node's store.
// Returns -1 on error (so it's safe to call from polling loops).
func aeMessageCount(node *aeNode) int64 {
	var count int64
	if err := node.store.DB().Model(&store.Message{}).Count(&count).Error; err != nil {
		return -1
	}
	return count
}

// aeStopPeer temporarily stops a node's peer listener (simulates
// unreachability). It delegates to the consolidated ownership helper
// (aeStopCurrentPeer), which waits for the Serve goroutine to actually
// terminate (bounded) and clears peerServing only after verified termination;
// on unverified termination it retains ownership (peerServing stays true) and
// fails the test.
func aeStopPeer(t *testing.T, node *aeNode) {
	t.Helper()
	if err := aeStopCurrentPeer(t, node, node.podID); err != nil {
		t.Errorf("%s: peer stop: %v", node.podID, err)
	}
}

// aeStartPeer restores a node's peer listener on the same address.
// Each restart owns a fresh peerDone completion signal; the old one is
// discarded (its Serve goroutine has already terminated — aeStopPeer
// waited for it).
func aeStartPeer(t *testing.T, node *aeNode) {
	t.Helper()
	node.peerListenerMu.Lock()
	defer node.peerListenerMu.Unlock()
	if node.peerServing {
		return
	}
	listener, err := aeTlsListen(node.peerAddr, node.mgr.TLSConfigForServer())
	if err != nil {
		t.Fatalf("%s: re-listen on %s: %v", node.podID, node.peerAddr, err)
	}
	node.peerListener = listener
	httpSrv := &http.Server{Handler: node.peerSrv.Handler()}
	node.peerHTTP = httpSrv
	peerDone := make(chan struct{})
	node.peerDone = peerDone
	node.peerServing = true
	go func() {
		defer close(peerDone)
		_ = httpSrv.Serve(listener)
	}()
	t.Logf("%s: peer listener restored", node.podID)
}

// aeStopNode cleanly stops a node's anti-entropy engine and all listeners
// (peer and public), and closes its store. It is used to permanently
// decommission a node before replacement. It stops the engine first (aborting
// in-flight syncs) before releasing the listeners, TLS managers, and store
// they depend upon.
func aeStopNode(t *testing.T, node *aeNode) {
	t.Helper()
	// Stop the anti-entropy engine first (aborts in-flight syncs).
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	node.engine.Stop(sctx)
	cancel()
	// Shut down the CURRENT peer listener via the ownership helper and verify
	// Serve termination (bounded). peerServing is cleared only after verified
	// termination; on unverified termination ownership is retained.
	if err := aeStopCurrentPeer(t, node, node.podID); err != nil {
		t.Errorf("%s: peer shutdown in aeStopNode: %v", node.podID, err)
	}
	// Shut down public listener.
	node.publicShutdown()
	// Close the store.
	if err := node.store.Close(); err != nil {
		t.Logf("%s: store close: %v (ignoring)", node.podID, err)
	}
}

// TestIntegrationFiveNodesAntiEntropy exercises the real anti-entropy engine
// with five independent replicas using real mTLS and SQLite.
func TestIntegrationFiveNodesAntiEntropy(t *testing.T) {
	sharedCA := newTestCA(t, "ae-workload")

	nodes := make([]*aeNode, aeReplicas)
	for i := 0; i < aeReplicas; i++ {
		nodes[i] = newAENode(t, sharedCA, fmt.Sprintf("gossipgrid-%d", i))
	}

	// Short interval for fast test convergence.
	aeCfg := antientropy.Config{
		Interval:        100 * time.Millisecond,
		PageSize:        32,
		FetchBatchSize:  8,
		MaxPagesPerPeer: 4,
		Workers:         2,
		RequestTimeout:  2 * time.Second,
	}

	// Wire anti-entropy for all nodes.
	for _, node := range nodes {
		wireAntiEntropyForNode(t, node, nodes, aeCfg)
	}

	// --- Scenario A: Repair gossip misses ---
	t.Run("repair gossip misses", func(t *testing.T) {
		// Stop node 4 (unreachable).
		aeStopPeer(t, nodes[4])

		// Create a message on node 0 while node 4 is down.
		msgID := aePost(t, nodes[0], "message while node 4 is down")

		// Wait a bit for the gossip engine (if any) to exhaust retries toward node 4.
		// In this test we don't run gossip, so the message only exists on node 0.
		time.Sleep(200 * time.Millisecond)

		// Restore node 4.
		aeStartPeer(t, nodes[4])

		// Anti-entropy should repair the missing message on node 4.
		// With a 100ms interval, convergence should happen within a few seconds.
		if !aeWaitUntil(10*time.Second, func() bool {
			return aeHasMsg(nodes[4], msgID)
		}) {
			t.Fatal("node 4 did not receive the message via anti-entropy after 10s")
		}
		t.Log("node 4 repaired the missing message via anti-entropy")

		// Verify the record is identical.
		ref, _ := nodes[0].store.GetByID(msgID)
		got, _ := nodes[4].store.GetByID(msgID)
		if got.Body != ref.Body || got.Origin != ref.Origin {
			t.Errorf("node 4 record mismatch: body=%q origin=%q", got.Body, got.Origin)
		}
	})

	// --- Scenario B: Replica replacement ---
	t.Run("replica replacement", func(t *testing.T) {
		// 1. Populate multiple replicas with historical messages.
		var historicalIDs []string
		for i := 0; i < 3; i++ {
			id := aePost(t, nodes[i], fmt.Sprintf("replacement test message %d", i))
			historicalIDs = append(historicalIDs, id)
		}

		// 2. Verify at least one surviving authorized replica holds every
		//    historical message (convergence via anti-entropy).
		if !aeWaitUntil(15*time.Second, func() bool {
			for _, node := range nodes {
				for _, id := range historicalIDs {
					if !aeHasMsg(node, id) {
						return false
					}
				}
			}
			return true
		}) {
			t.Fatal("not all nodes converged on replacement messages after 15s")
		}

		// Capture the expected total message count before stopping node 4.
		expectedCount := aeMessageCount(nodes[0])
		if expectedCount < int64(len(historicalIDs)) {
			t.Fatalf("node 0 has only %d messages, want >= %d", expectedCount, len(historicalIDs))
		}

		// 3. Stop node 4's anti-entropy engine and relevant listeners cleanly.
		aeStopNode(t, nodes[4])

		// 4. Replace its SQLite store with a genuinely empty database.
		//    (The old store was already closed in aeStopNode; create a fresh one.)
		emptyDir := t.TempDir()
		replStore, err := store.New(emptyDir + "/replacement.db")
		if err != nil {
			t.Fatalf("creating replacement store: %v", err)
		}
		t.Cleanup(func() { _ = replStore.Close() })

		// 5. Start an appropriately authenticated replacement replica using
		//    the empty store. It uses the same pod identity and certificate
		//    as the original node 4 (in a real deployment, the same
		//    StatefulSet pod name would be reused).
		//
		// Build the replacement node manually (not via newAENode) so we can
		// control the store, peer server, and engine lifecycle precisely.
		dir := t.TempDir()
		cert, key := issueLeafCert(t, sharedCA, "gossipgrid-4."+aeSuffix)
		chainPEM, keyPEM := certKeyPEMTwo(t, cert, key, sharedCA)
		certFile := writePEMFile(t, dir, "cert.pem", chainPEM)
		keyFile := writePEMFile(t, dir, "key.pem", keyPEM)
		trustFile := writePEMFile(t, dir, "ca-bundle.pem", sharedCA.pem)

		replMgr := peertls.New(peertls.Config{
			CertFile:         certFile,
			KeyFile:          keyFile,
			TrustBundleFile:  trustFile,
			IdentitySuffix:   aeSuffix,
			StatefulSetName:  aeStatefulSet,
			NodeID:           "gossipgrid-4",
			ExpectedReplicas: aeReplicas,
			ReloadInterval:   50 * time.Millisecond,
		}, nil)
		if err := replMgr.Start(context.Background()); err != nil {
			t.Fatalf("replacement node manager Start: %v", err)
		}
		t.Cleanup(replMgr.Shutdown)

		replNode := &aeNode{
			mgr:    replMgr,
			client: peertls.NewClient(replMgr),
			podID:  "gossipgrid-4",
			store:  replStore,
		}
		// Register a safe cleanup that checks for nil engine.
		t.Cleanup(func() {
			if replNode.engine != nil {
				sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				replNode.engine.Stop(sctx)
				cancel()
			}
		})

		// Create the peer server with the replacement (empty) store and
		// sync endpoints enabled.
		replPeerSrv := peertls.NewPeerServerWithSync(replMgr, ":0", "gossipgrid-4", "v0.1.0-ae-repl", replNode.store, true, true, nil, 0)
		tlsListener, err := aeTlsListen("127.0.0.1:0", replMgr.TLSConfigForServer())
		if err != nil {
			t.Fatalf("replacement node tls.Listen: %v", err)
		}
		replNode.peerAddr = tlsListener.Addr().String()
		replNode.peerSrv = replPeerSrv
		replHTTP := &http.Server{Handler: replPeerSrv.Handler()}
		replNode.peerHTTP = replHTTP
		replNode.peerListener = tlsListener
		replDone := make(chan struct{})
		replNode.peerDone = replDone
		replNode.peerServing = true
		go func() {
			defer close(replDone)
			_ = replHTTP.Serve(tlsListener)
		}()
		// Register peer listener cleanup immediately upon successful
		// acquisition, so a failed assertion or early test termination
		// below releases the replacement peer listener and serving goroutine.
		t.Cleanup(func() {
			if err := aeStopServingInstance(t, "replacement-node", replHTTP, tlsListener, replDone); err != nil {
				t.Errorf("replacement-node: peer shutdown: %v", err)
			}
		})

		// Start the public HTTP listener for the replacement node.
		pubSrv := newPublicServer(t, "gossipgrid-4", replNode.store)
		replNode.publicAddr = pubSrv.addr
		replNode.publicShutdown = func() {
			if err := aeStopServingInstance(t, "replacement-node-public", pubSrv.srv, pubSrv.listener, pubSrv.done); err != nil {
				t.Errorf("replacement-node: public shutdown: %v", err)
			}
		}
		t.Cleanup(replNode.publicShutdown)

		// peerShutdown for the replacement node: same consolidated ownership
		// helper as original nodes (serializes on peerListenerMu, targets the
		// current peerHTTP/peerListener/peerDone, clears peerServing only after
		// verified Serve termination, idempotent).
		replNode.peerShutdown = func() {
			if err := aeStopCurrentPeer(t, replNode, "replacement-node"); err != nil {
				t.Errorf("replacement-node: peer shutdown: %v", err)
			}
		}
		t.Cleanup(replNode.peerShutdown)

		// 6. Ensure its anti-entropy engine uses that replacement store.
		//    Build the address override map: the replacement node's address
		//    is replNode.peerAddr, and the surviving nodes keep their
		//    addresses.
		allNodes := append([]*aeNode{}, nodes[0], nodes[1], nodes[2], nodes[3])
		allNodes = append(allNodes, replNode)
		wireAntiEntropyForNode(t, replNode, allNodes, aeCfg)

		// 7. Reconcile through real mTLS inventory and fetch endpoints.
		//    Wait for the replacement store to recover ALL historical
		//    message records.
		if !aeWaitUntil(30*time.Second, func() bool {
			for _, id := range historicalIDs {
				if !aeHasMsg(replNode, id) {
					return false
				}
			}
			return true
		}) {
			t.Fatalf("replacement node did not recover all %d historical messages after 30s", len(historicalIDs))
		}
		t.Logf("replacement node recovered all %d historical messages via real mTLS", len(historicalIDs))

		// 8. Verify the replacement store recovers ALL historical message
		//    records with identical immutable fields.
		for _, id := range historicalIDs {
			ref, err := nodes[0].store.GetByID(id)
			if err != nil {
				t.Fatalf("reference node 0 missing ID %s: %v", id, err)
			}
			got, err := replNode.store.GetByID(id)
			if err != nil {
				t.Fatalf("replacement node missing ID %s: %v", id, err)
			}
			if got.Body != ref.Body {
				t.Errorf("ID %s: body mismatch: got %q, want %q", id, got.Body, ref.Body)
			}
			if got.Origin != ref.Origin {
				t.Errorf("ID %s: origin mismatch: got %q, want %q", id, got.Origin, ref.Origin)
			}
			if !got.CreatedAt.Equal(ref.CreatedAt) {
				t.Errorf("ID %s: created_at mismatch: got %v, want %v", id, got.CreatedAt, ref.CreatedAt)
			}
		}

		// 9. Verify the surviving replicas remain operational and retain
		//    their data.
		for i := 0; i < 4; i++ {
			if c := aeMessageCount(nodes[i]); c != expectedCount {
				t.Errorf("surviving node %d has %d messages, want %d", i, c, expectedCount)
			}
		}
		// Verify the replacement node has the full message set.
		if c := aeMessageCount(replNode); c != expectedCount {
			t.Errorf("replacement node has %d messages, want %d", c, expectedCount)
		}

		// 10. Shut down the replacement node cleanly.
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		replNode.engine.Stop(sctx)
		cancel()
		replNode.peerShutdown()
		replNode.publicShutdown()
		t.Log("replica replacement: empty replacement node recovered all historical data via real mTLS; surviving replicas intact")
	})

	// --- Scenario C: Concurrent writers ---
	t.Run("concurrent writers", func(t *testing.T) {
		// Write messages on 3 different nodes concurrently while anti-entropy runs.
		// Node 4 is stopped from scenario B; use nodes 0, 1, 2 for writing
		// and check convergence on the 4 active nodes (0, 1, 2, 3).
		var wg sync.WaitGroup
		var mu sync.Mutex
		var newIDs []string
		for _, idx := range []int{0, 1, 2} {
			wg.Add(1)
			go func(n *aeNode) {
				defer wg.Done()
				id := aePost(t, n, fmt.Sprintf("concurrent writer %s", n.podID))
				mu.Lock()
				newIDs = append(newIDs, id)
				mu.Unlock()
			}(nodes[idx])
		}
		wg.Wait()

		// Wait for the 4 active nodes to converge on the 3 new messages.
		activeNodes := []*aeNode{nodes[0], nodes[1], nodes[2], nodes[3]}
		if !aeWaitUntil(15*time.Second, func() bool {
			for _, node := range activeNodes {
				for _, id := range newIDs {
					if !aeHasMsg(node, id) {
						return false
					}
				}
			}
			return true
		}) {
			t.Fatal("active nodes did not converge on concurrent writer messages after 15s")
		}

		// Verify exactly the same message set on all active nodes.
		count0 := aeMessageCount(nodes[0])
		for i := 1; i < 4; i++ {
			if c := aeMessageCount(nodes[i]); c != count0 {
				t.Errorf("node %d has %d messages, node 0 has %d", i, c, count0)
			}
		}
		t.Log("concurrent writers: all 4 active nodes converged on identical message sets")
	})

	// --- Scenario D: Pagination stress ---
	t.Run("pagination stress", func(t *testing.T) {
		// Create enough messages to exceed the page size (32) and
		// max pages per peer (4) → 32*4 = 128 IDs per cycle (the fetch
		// batch of 12 limits per-batch record count, not per-page).
		// We create 130 messages on node 0 to require multiple cycles.
		for i := 0; i < 130; i++ {
			aePost(t, nodes[0], fmt.Sprintf("pagination msg %d", i))
		}

		// Verify node 0 has all 130+ messages.
		if c := aeMessageCount(nodes[0]); c < 130 {
			t.Fatalf("node 0 has only %d messages, want >= 130", c)
		}

		// Wait for node 3 (a surviving active node) to converge. With page
		// size 32 and max 4 pages/cycle, each cycle processes up to 128 IDs.
		// The total inventory (including prior messages) may require 2+ cycles.
		// With 100ms interval, this should converge within ~5s.
		if !aeWaitUntil(20*time.Second, func() bool {
			return aeMessageCount(nodes[3]) == aeMessageCount(nodes[0])
		}) {
			t.Errorf("node 3 count=%d, node 0 count=%d after 20s (pagination stress)",
				aeMessageCount(nodes[3]), aeMessageCount(nodes[0]))
		} else {
			t.Log("pagination stress: node 3 converged (cursor advanced across multiple cycles)")
		}
	})

	// --- Scenario E: Recovery and isolation ---
	t.Run("recovery and isolation", func(t *testing.T) {
		// Stop node 2 (isolate it). Node 4 is already stopped from
		// scenario B; we only check the active nodes (0, 1, 2, 3).
		aeStopPeer(t, nodes[2])

		// Create a message on node 0 while node 2 is isolated.
		msgID := aePost(t, nodes[0], "isolation test message")

		// Wait for other active nodes to converge (not node 2, not node 4
		// which is already stopped).
		activeNodes := []*aeNode{nodes[0], nodes[1], nodes[3]}
		if !aeWaitUntil(10*time.Second, func() bool {
			for _, n := range activeNodes {
				if !aeHasMsg(n, msgID) {
					return false
				}
			}
			return true
		}) {
			t.Fatal("active nodes did not converge on isolation message")
		}

		// Verify other nodes remain responsive (public API works) while node 2
		// is isolated. This confirms the public listener is independent of
		// peer availability.
		status, _, err := postPublicJSON(t, nodes[3].publicAddr, `{"body":"node 3 still responsive"}`)
		if err != nil || status != http.StatusCreated {
			t.Fatalf("node 3 public API not responsive while node 2 is isolated: status=%d err=%v", status, err)
		}

		// Restore node 2.
		aeStartPeer(t, nodes[2])

		// Anti-entropy should repair node 2.
		if !aeWaitUntil(10*time.Second, func() bool {
			return aeHasMsg(nodes[2], msgID)
		}) {
			t.Fatal("node 2 did not recover the isolation message after restoration")
		}
		t.Log("recovery and isolation: node 2 restored and repaired via anti-entropy")
	})

	// --- Clean shutdown ---
	t.Run("clean shutdown", func(t *testing.T) {
		// Stop the surviving nodes (0-3). Node 4 was already stopped in
		// scenario B; the replacement node was stopped at the end of that
		// scenario too.
		for i := 0; i < 4; i++ {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			nodes[i].engine.Stop(sctx)
			cancel()
			t.Logf("node %d anti-entropy engine stopped", i)
		}

		// Shut down all listeners for surviving nodes.
		for i := 0; i < 4; i++ {
			nodes[i].peerShutdown()
			nodes[i].publicShutdown()
		}

		// Verify repeated Stop is safe.
		for i := 0; i < 4; i++ {
			sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			nodes[i].engine.Stop(sctx)
			cancel()
		}

		// Verify no goroutine leaks (engine stats show 0 active syncs).
		for i := 0; i < 4; i++ {
			s := nodes[i].engine.Stats()
			if s.ActiveSyncs != 0 {
				t.Errorf("node %d: ActiveSyncs = %d after shutdown, want 0", i, s.ActiveSyncs)
			}
		}

		// Regression: verify actual Serve termination for each node's CURRENT
		// peer serving instance. The peerDone channel is closed when the
		// Serve invocation returns; a closed channel means the goroutine
		// has actually terminated (not merely that the listener stopped
		// accepting new connections). This catches the ownership bug where
		// peerShutdown captured the original server/listener and missed
		// the one installed by aeStartPeer.
		for i := 0; i < 4; i++ {
			select {
			case <-nodes[i].peerDone:
				// Serve terminated as expected.
			default:
				t.Errorf("node %d: peer Serve goroutine did not terminate after peerShutdown (peerDone not closed)", i)
			}
		}

		// Regression: verify the peer listener is actually closed. A dial to
		// the peer address must fail (secondary confirmation alongside the
		// peerDone check above).
		for i := 0; i < 4; i++ {
			dialer := &net.Dialer{Timeout: 200 * time.Millisecond}
			conn, err := dialer.DialContext(context.Background(), "tcp", nodes[i].peerAddr)
			if err == nil {
				_ = conn.Close()
				t.Errorf("node %d: peer listener %s still accepting connections after peerShutdown", i, nodes[i].peerAddr)
			}
		}

		// Regression: verify peerShutdown is idempotent (a second call on an
		// already-stopped node is a no-op and does not error).
		for i := 0; i < 4; i++ {
			nodes[i].peerShutdown() // second call: must be a no-op
			nodes[i].peerShutdown() // third call: must also be a no-op
		}

		// Regression: repeated peer stop/start on node 0. Each restart
		// creates a new serving instance with its own peerDone channel.
		// After the final stop, the CURRENT serving instance's peerDone
		// must be closed (Serve terminated).
		origDone := nodes[0].peerDone
		aeStartPeer(t, nodes[0])
		if nodes[0].peerDone == origDone {
			t.Error("node 0: peerDone channel not replaced after aeStartPeer (old serving instance ownership not superseded)")
		}
		aeStopPeer(t, nodes[0])
		select {
		case <-nodes[0].peerDone:
			// New serving instance terminated as expected.
		default:
			t.Error("node 0: new peer Serve goroutine did not terminate after aeStopPeer (peerDone not closed)")
		}
		// Final stop: idempotent no-op (already stopped).
		aeStopPeer(t, nodes[0])
		t.Log("surviving nodes shut down cleanly; no active syncs; peer listeners closed; Serve termination verified")
	})
}

// --- Helper functions for the anti-entropy integration test ---

// aeWaitUntil polls cond every 50ms until it returns true or the timeout
// expires. It returns true if the condition was met.
func aeWaitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return cond()
}

// aeTlsListen creates a TLS listener on the given address using the mTLS config.
func aeTlsListen(addr string, cfg *tls.Config) (net.Listener, error) {
	return tls.Listen("tcp", addr, cfg)
}

// aePublicServer holds a public HTTP server for a test node.
type aePublicServer struct {
	addr     string
	srv      *http.Server
	listener net.Listener
	done     chan struct{} // closed when the public Serve returns
}

// newPublicServer starts a public HTTP listener for the given node and store.
func newPublicServer(t *testing.T, podID string, st *store.Store) *aePublicServer {
	t.Helper()
	srv := server.NewServer(":0", server.NewWithStore(server.Node{ID: podID}, st))
	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("%s: public listen: %v", podID, err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.HTTPServer.Serve(listener)
	}()
	return &aePublicServer{addr: listener.Addr().String(), srv: srv.HTTPServer, listener: listener, done: done}
}

// TestAENodeEarlyExitCleanup verifies that a subtest's registered cleanup
// correctly releases a peer listener and serving goroutine when the subtest
// returns. The parent test verifies from the parent context that the
// current peer and public Serve completion signals are closed and neither
// listener accepts connections after the subtest returns.
func TestAENodeEarlyExitCleanup(t *testing.T) {
	ca := newTestCA(t, "ae-early-exit")

	// Capture the real fixture's addresses and completion signals in
	// parent-level variables (set by the subtest before it returns).
	var (
		peerAddr     string
		publicAddr   string
		origPeerDone chan struct{} // the original peer serving instance's completion channel
		peerDone     chan struct{} // the CURRENT (restarted) peer instance's completion channel
		publicDone   chan struct{} // the public server's actual completion channel
	)

	// Exercise the real newAENode fixture within a subtest.
	t.Run("early exit cleanup", func(subT *testing.T) {
		node := newAENode(subT, ca, "gossipgrid-0")
		// Capture the original peer instance's completion channel BEFORE the
		// restart, and the public server's actual completion channel as part
		// of the fixture.
		peerAddr = node.peerAddr
		publicAddr = node.publicAddr
		origPeerDone = node.peerDone
		publicDone = node.publicDone

		// Restart the peer before the subtest exits to exercise
		// current-instance cleanup (the subtest's registered cleanup must
		// stop the current serving instance, not the original one).
		aeStopPeer(subT, node)
		aeStartPeer(subT, node)
		// Capture the CURRENT (restarted) peer instance's completion channel
		// AFTER aeStartPeer: it must differ from the original, proving the
		// restart installed a new serving instance.
		peerDone = node.peerDone
		if peerDone == origPeerDone {
			subT.Fatal("restarted peer completion channel is the same as the original (restart did not install a new serving instance)")
		}
	})

	// Parent verification: the subtest has returned (with its cleanup
	// executed). Verify from the parent context:
	// 1. The CURRENT (restarted) peer Serve completion signal is closed — the
	// subtest's cleanup stopped the current instance, not the original.
	select {
	case <-peerDone:
		// Current peer Serve terminated as expected.
	default:
		t.Error("current peer Serve completion signal not closed after subtest return (current-instance cleanup failed)")
	}
	// 1b. The public server's actual completion channel is closed.
	select {
	case <-publicDone:
		// Public Serve terminated as expected.
	default:
		t.Error("public server completion channel not closed after subtest return (public-instance cleanup failed)")
	}

	// 2. Neither listener accepts connections. Do not close either listener
	// here: the subtest's cleanup has already closed them; a successful dial
	// would indicate a leak.
	dialer := &net.Dialer{Timeout: 200 * time.Millisecond}
	if conn, err := dialer.DialContext(context.Background(), "tcp", peerAddr); err == nil {
		_ = conn.Close()
		t.Errorf("peer listener %s still accepting connections after subtest cleanup", peerAddr)
	}
	if conn, err := dialer.DialContext(context.Background(), "tcp", publicAddr); err == nil {
		_ = conn.Close()
		t.Errorf("public listener %s still accepting connections after subtest cleanup", publicAddr)
	}

	t.Log("early-exit cleanup verified: peer and public listeners closed, Serve termination confirmed")
}

// TestAENodeShutdownFailureNoSilentSuccess verifies that an incomplete
// shutdown (where the Serve goroutine does not terminate) is NOT silently
// treated as successful. It uses a handler that blocks on a deterministic
// release signal: the graceful Shutdown cannot complete within its deadline
// while the handler blocks, so the helper must return the original graceful
// shutdown error (not nil) even after successful forced cleanup.
func TestAENodeShutdownFailureNoSilentSuccess(t *testing.T) {
	t.Run("serve-running", func(t *testing.T) {
		testAEShutdownFailure(t, false)
	})
	t.Run("serve-exited-handler-active", func(t *testing.T) {
		testAEShutdownFailure(t, true)
	})
}

func testAEShutdownFailure(t *testing.T, closeListenerFirst bool) {
	t.Helper()
	// handlerStarted is closed when the blocking handler begins executing, and
	// handlerDone is closed (via defer) when the handler fully exits, so the
	// test can explicitly verify the handler goroutine has terminated.
	handlerStarted := make(chan struct{})
	handlerDone := make(chan struct{})
	blockingHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(handlerStarted)
		defer close(handlerDone)
		// Block until the request context is cancelled (by server Close).
		<-r.Context().Done()
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := listener.Addr().String()
	srv := &http.Server{Handler: blockingHandler}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(listener)
	}()
	// Register cleanup immediately upon resource acquisition.
	t.Cleanup(func() {
		if err := aeStopServingInstance(t, "shutdown-fail-regression", srv, listener, done); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})

	// Send the request in a goroutine; the handler blocks until the request
	// context is cancelled by the server's Close.
	req, err := http.NewRequestWithContext(context.Background(), "GET", "http://"+addr, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	respErrCh := make(chan error, 1)
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone) // closed only after the response body is closed
		resp, rerr := client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		respErrCh <- rerr
	}()

	// Wait for the handler to begin executing (deterministic signal).
	select {
	case <-handlerStarted:
		// Handler is in-flight and blocking.
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not begin executing within 2s (test setup failed)")
	}

	if closeListenerFirst {
		// A listener can stop accepting while an existing handler remains active.
		// Force that state before exercising the actual shared helper.
		if err := listener.Close(); err != nil {
			t.Fatalf("close listener before shutdown: %v", err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Serve did not exit after listener closure")
		}
		select {
		case <-handlerDone:
			t.Fatal("handler exited before shutdown; regression setup failed")
		default:
		}
	}

	// Invoke the actual shared shutdown implementation with a short
	// configurable deadline for this regression.
	shutdownErr := aeStopServingInstance(t, "shutdown-fail-regression", srv, listener, done,
		aeStopServingInstanceOpts{shutdownTimeout: 100 * time.Millisecond, terminateTimeout: 2 * time.Second})

	// Assert: the helper returns the expected graceful shutdown deadline error.
	if shutdownErr == nil {
		t.Error("expected the helper to return the graceful shutdown deadline error, got nil (graceful shutdown failure was silently discarded)")
	} else if !errors.Is(shutdownErr, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded, got: %v", shutdownErr)
	}

	// Assert: Serve termination is verified (done channel is closed).
	select {
	case <-done:
		// Serve terminated (forced cleanup occurred).
	default:
		t.Error("Serve termination not verified: done channel not closed after forced cleanup")
	}

	// Assert: the blocked handler goroutine has explicitly terminated. The
	// handler's defer close(handlerDone) fires when it exits, so a closed
	// handlerDone (verified with a bounded wait) proves the handler returned —
	// not merely that its context was cancelled or the connection closed.
	select {
	case <-handlerDone:
		// Handler goroutine terminated as expected.
	case <-time.After(2 * time.Second):
		t.Error("blocked handler did not terminate within 2s after forced close (handlerDone not closed)")
	}

	// Assert: the HTTP client goroutine has fully completed, i.e. it has closed
	// its response body (clientDone is closed only after Body.Close).
	select {
	case <-clientDone:
		// Client goroutine finished closing the response body.
		if err := <-respErrCh; err != nil {
			t.Logf("client goroutine terminated: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("HTTP client goroutine did not finish closing the response body within 2s after forced close")
	}

	t.Log("shutdown failure regression: helper returned the graceful shutdown error, forced cleanup occurred, Serve termination verified")
}

// TestAEStopCurrentPeer_RetainsOwnershipOnUnverifiedTermination verifies that
// the consolidated peer-ownership helper (aeStopCurrentPeer) returns an error
// and RETAINS ownership of the current serving instance (peerServing stays
// true) when the Serve termination is not verified — i.e. when the completion
// channel remains unclosed within the bounded termination deadline. This is the
// core regression for the premature peerServing=false bug: an unverified
// termination must not clear ownership (which would let aeStartPeer replace a
// still-served instance and prevent subsequent cleanup from retrying).
//
// It uses a controlled, unresolved completion channel (a channel that is never
// closed) so the termination check is deterministically unresolved regardless
// of the server's real state, and a short configurable termination deadline to
// keep the bounded wait fast.
func TestAEStopCurrentPeer_RetainsOwnershipOnUnverifiedTermination(t *testing.T) {
	// Controlled, unresolved completion channel: never closed, so the
	// termination check is deterministically unresolved.
	unresolved := make(chan struct{})
	// Short, configurable termination deadline for the bounded wait.
	terminateTimeout := 150 * time.Millisecond

	// A real (open) listener so the helper's listener close does not panic; the
	// completion channel is the controlled, unresolved signal.
	lc := net.ListenConfig{}
	listener, listenErr := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if listenErr != nil {
		t.Fatalf("Listen: %v", listenErr)
	}

	node := &aeNode{
		podID:        "ownership-unverified",
		peerHTTP:     &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})},
		peerListener: listener,
		peerDone:     unresolved,
		peerServing:  true,
	}

	err := aeStopCurrentPeer(t, node, "ownership-unverified", aeStopServingInstanceOpts{
		shutdownTimeout:  50 * time.Millisecond,
		terminateTimeout: terminateTimeout,
	})

	// Assert: the helper returns an error (unverified termination is surfaced,
	// not silently treated as successful).
	if err == nil {
		t.Error("expected aeStopCurrentPeer to return an error for unverified Serve termination, got nil")
	}

	// Assert: ownership of the current instance is retained (peerServing stays
	// true) so aeStartPeer will not replace it and subsequent cleanup can
	// retry. This is the exact condition the premature-assignment bug violated.
	if !node.peerServing {
		t.Error("peerServing was cleared despite unverified termination (ownership lost; aeStartPeer would replace the current instance)")
	}

	t.Logf("ownership retained on unverified termination: err=%v peerServing=%v", err, node.peerServing)
}
