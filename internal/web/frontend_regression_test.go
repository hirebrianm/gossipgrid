package web

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Frontend behavioral tests (Milestone 6B Stage 1).
//
// These tests REPLACE the former source-text (string-grep) frontend checks
// with tests that execute the real app.js in a real headless Chrome browser
// via the DevTools protocol, driven by a zero-dependency Node.js harness
// (testdata/frontend/). The stub server below serves the production static
// assets from the Go embed FS together with switchable fixture API
// responses and request counters.
//
// Prerequisites (documented; the test SKIPS with an explicit reason when
// they are absent):
//   - Node.js >= 22 on PATH (built-in WebSocket client; no npm packages)
//   - Google Chrome or Chromium (CHROME_PATH / GOSSIPGRID_CHROME override)
//
// The harness scenario list lives in testdata/frontend/harness.mjs; each
// scenario asserts on actually rendered browser state.

// --- Stub server with switchable fixtures ---

type ctlState struct {
	mu             sync.Mutex
	clusterMode    string // json | error | slow | netfail
	clusterFixture json.RawMessage
	clusterCode    int
	clusterDelay   time.Duration
	loginMode      string // 401 | 503 | ok | netfail | slow
	loginDelay     time.Duration
	loginCode      int

	cvRequests      atomic.Int64
	cvInFlight      atomic.Int64
	cvMaxConcurrent atomic.Int64
	loginPosts      atomic.Int64
}

func newCtlState() *ctlState {
	return &ctlState{
		clusterMode:    "json",
		clusterFixture: json.RawMessage(`{"observer_id":"gossipgrid-0","replicas":[]}`),
		loginMode:      "401",
		loginCode:      http.StatusUnauthorized,
	}
}

func (s *ctlState) trackCVRequest(delay time.Duration) {
	s.cvRequests.Add(1)
	cur := s.cvInFlight.Add(1)
	for {
		peak := s.cvMaxConcurrent.Load()
		if cur <= peak || s.cvMaxConcurrent.CompareAndSwap(peak, cur) {
			break
		}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	s.cvInFlight.Add(-1)
}

func (s *ctlState) snapshotCV() (string, json.RawMessage, int, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.clusterMode, s.clusterFixture, s.clusterCode, s.clusterDelay
}

func (s *ctlState) snapshotLogin() (string, time.Duration, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loginMode, s.loginDelay, s.loginCode
}

func (s *ctlState) resetCounters() {
	s.cvRequests.Store(0)
	s.cvInFlight.Store(0)
	s.cvMaxConcurrent.Store(0)
	s.loginPosts.Store(0)
}

func hijackClose(w http.ResponseWriter) bool {
	hj, ok := w.(http.Hijacker)
	if !ok {
		return false
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// applyCluster accepts:
//   - a JSON string shorthand: "netfail" or "error:<code>"
//   - a bare fixture object (no "mode" key): served as-is
//   - an object {mode: "json"|"slow"|"netfail", ms?, fixture?}
func (s *ctlState) applyCluster(raw json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil // no change
	}

	// String shorthand (JSON-encoded string).
	var shorthand string
	if err := json.Unmarshal(raw, &shorthand); err == nil {
		switch {
		case shorthand == "netfail":
			s.clusterMode = "netfail"
		case strings.HasPrefix(shorthand, "error:"):
			code, cerr := strconv.Atoi(strings.TrimPrefix(shorthand, "error:"))
			if cerr != nil {
				return fmt.Errorf("error shorthand: %w", cerr)
			}
			s.clusterMode = "error"
			s.clusterCode = code
		default:
			return fmt.Errorf("unknown cluster value %q", shorthand)
		}
		return nil
	}

	var obj struct {
		Mode    string          `json:"mode"`
		MS      int             `json:"ms"`
		Fixture json.RawMessage `json:"fixture"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return fmt.Errorf("cluster object: %w", err)
	}
	if obj.Mode == "" {
		// A bare fixture object: serve it directly.
		s.clusterMode = "json"
		s.clusterFixture = raw
		return nil
	}
	switch obj.Mode {
	case "json":
		s.clusterMode = "json"
		s.clusterFixture = obj.Fixture
	case "slow":
		s.clusterMode = "slow"
		s.clusterDelay = time.Duration(obj.MS) * time.Millisecond
		s.clusterFixture = obj.Fixture
	case "netfail":
		s.clusterMode = "netfail"
	default:
		return fmt.Errorf("unknown cluster mode %q", obj.Mode)
	}
	return nil
}

func (s *ctlState) applyLogin(v string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case v == "401":
		s.loginMode, s.loginDelay, s.loginCode = "401", 0, http.StatusUnauthorized
	case v == "503":
		s.loginMode, s.loginDelay, s.loginCode = "503", 0, http.StatusServiceUnavailable
	case v == "ok":
		s.loginMode, s.loginDelay, s.loginCode = "ok", 0, http.StatusSeeOther
	case v == "netfail":
		s.loginMode, s.loginDelay, s.loginCode = "netfail", 0, 0
	case strings.HasPrefix(v, "slow:"):
		// slow:<ms>:<status>
		parts := strings.SplitN(strings.TrimPrefix(v, "slow:"), ":", 2)
		if len(parts) != 2 {
			return fmt.Errorf("slow shorthand needs slow:<ms>:<status>")
		}
		ms, err := strconv.Atoi(parts[0])
		if err != nil {
			return fmt.Errorf("slow ms: %w", err)
		}
		code, err := strconv.Atoi(parts[1])
		if err != nil {
			return fmt.Errorf("slow status: %w", err)
		}
		s.loginMode, s.loginDelay, s.loginCode = "slow", time.Duration(ms)*time.Millisecond, code
	default:
		return fmt.Errorf("unknown login value %q", v)
	}
	return nil
}

// newFrontendStubServer serves the real static assets from the embed FS at
// the URLs app.js expects, plus stub API endpoints driven by the control
// endpoint, plus the control endpoint itself.
func newFrontendStubServer(t *testing.T) (*httptest.Server, *ctlState) {
	t.Helper()
	st := newCtlState()

	staticBytes := func(name string) []byte {
		data, err := staticFS.ReadFile("static/" + name)
		if err != nil {
			t.Fatalf("reading static asset %s: %v", name, err)
		}
		return data
	}
	indexHTML := staticBytes("index.html")
	loginHTML := staticBytes("login.html")
	appJS := staticBytes("app.js")
	stylesCSS := staticBytes("styles.css")

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(indexHTML)
		case "/app.js":
			w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
			_, _ = w.Write(appJS)
		case "/styles.css":
			w.Header().Set("Content-Type", "text/css; charset=utf-8")
			_, _ = w.Write(stylesCSS)
		case "/login":
			if r.Method == http.MethodPost {
				st.loginPosts.Add(1)
				mode, delay, code := st.snapshotLogin()
				if mode == "netfail" {
					if hijackClose(w) {
						return
					}
				}
				if mode == "slow" {
					time.Sleep(delay)
				}
				switch mode {
				case "ok":
					w.Header().Set("Location", "/")
					w.WriteHeader(http.StatusSeeOther)
				case "503":
					writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no valid credential loaded"})
				default:
					writeJSON(w, code, map[string]string{"error": "authentication required"})
				}
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(loginHTML)
		case "/api/messages":
			if r.Method == http.MethodPost {
				writeJSON(w, http.StatusCreated, map[string]any{"id": "m1"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"total": 0, "messages": []any{}})
		case "/api/diagnostics":
			writeJSON(w, http.StatusOK, map[string]any{
				"node_id": "gossipgrid-0", "version": "v0.1.0-test", "ready": true,
				"fips_module": "none", "fips_enabled": false,
				"lifecycle_enabled": false, "lifecycle_state": "", "lifecycle_reason": "",
				"peer_tls_enabled": true, "peer_cert_fingerprint": "aabbccdd", "peer_reload_count": 0,
				"auth_enabled": true, "credential_state": "active", "credential_generation": 1,
				"peer_count": 2, "expected_replicas": 3, "discovery_stale": false,
				"peers": []map[string]string{{"identity": "gossipgrid-1", "state": "found"}, {"identity": "gossipgrid-2", "state": "found"}},
			})
		case "/api/clusterview":
			mode, fixture, code, delay := st.snapshotCV()
			st.trackCVRequest(delay)
			switch mode {
			case "netfail":
				if hijackClose(w) {
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "simulated network failure"})
			case "error":
				writeJSON(w, code, map[string]string{"error": "simulated failure"})
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(fixture)
			}
		case "/__ctl":
			if r.Method != http.MethodPost {
				writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST only"})
				return
			}
			var patch struct {
				Cluster       json.RawMessage `json:"cluster"`
				Login         string          `json:"login"`
				ResetCounters bool            `json:"resetCounters"`
			}
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if len(patch.Cluster) > 0 {
				if err := st.applyCluster(patch.Cluster); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if patch.Login != "" {
				if err := st.applyLogin(patch.Login); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if patch.ResetCounters {
				st.resetCounters()
			}
			writeJSON(w, http.StatusOK, map[string]string{"ok": "true"})
		case "/__ctl/counters":
			writeJSON(w, http.StatusOK, map[string]int64{
				"cvRequests":      st.cvRequests.Load(),
				"cvMaxConcurrent": st.cvMaxConcurrent.Load(),
				"loginPosts":      st.loginPosts.Load(),
			})
		default:
			http.NotFound(w, r)
		}
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, st
}

// --- Prerequisite detection ---

// findNode returns the path to a Node.js binary >= 22 (global WebSocket),
// or an error explaining why it is unusable.
func findNode() (string, error) {
	node, err := exec.LookPath("node")
	if err != nil {
		return "", fmt.Errorf("node not found on PATH (install Node.js >= 22)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, node, "--version").Output()
	if err != nil {
		return "", fmt.Errorf("node --version failed: %v", err)
	}
	m := regexp.MustCompile(`v(\d+)`).FindStringSubmatch(strings.TrimSpace(string(out)))
	if m == nil {
		return "", fmt.Errorf("cannot parse node version %q", string(out))
	}
	major, _ := strconv.Atoi(m[1])
	if major < 22 {
		return "", fmt.Errorf("node %s is too old; >= 22 is required for the built-in WebSocket client", strings.TrimSpace(string(out)))
	}
	return node, nil
}

// findChromeForTests locates a Chrome/Chromium binary (mirrors
// testdata/frontend/cdp.mjs findChrome).
func findChromeForTests() (string, bool) {
	for _, env := range []string{"CHROME_PATH", "GOSSIPGRID_CHROME"} {
		if v := os.Getenv(env); v != "" {
			if _, err := os.Stat(v); err == nil {
				return v, true
			}
		}
	}
	candidates := []string{
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
		"/Applications/Chromium.app/Contents/MacOS/Chromium",
		"/usr/bin/google-chrome",
		"/usr/bin/google-chrome-stable",
		"/usr/bin/chromium",
		"/usr/bin/chromium-browser",
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c, true
		}
	}
	if p, err := exec.LookPath("google-chrome"); err == nil {
		return p, true
	}
	if p, err := exec.LookPath("chromium"); err == nil {
		return p, true
	}
	return "", false
}

// --- The behavioral test ---

func TestFrontendBehavioralChrome(t *testing.T) {
	node, nodeErr := findNode()
	if nodeErr != nil {
		t.Skipf("frontend behavioral tests skipped: %v", nodeErr)
	}
	chrome, chromeOK := findChromeForTests()
	if !chromeOK {
		t.Skip("frontend behavioral tests skipped: no Chrome/Chromium binary found " +
			"(install Google Chrome, or set CHROME_PATH / GOSSIPGRID_CHROME)")
	}
	harness := filepath.Join("testdata", "frontend", "harness.mjs")
	if _, err := os.Stat(harness); err != nil {
		t.Fatalf("behavioral harness missing: %v", err)
	}

	srv, _ := newFrontendStubServer(t)
	resultsPath := filepath.Join(t.TempDir(), "frontend-results.json")

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	cmd := exec.CommandContext(ctx, node, harness,
		"--server-url", srv.URL,
		"--results", resultsPath,
		"--chrome", chrome)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	runErr := cmd.Run()

	data, readErr := os.ReadFile(resultsPath)
	if readErr != nil {
		t.Fatalf("harness produced no results (%v); harness output:\n%s", readErr, output.String())
	}
	var results []struct {
		Name   string `json:"name"`
		Pass   bool   `json:"pass"`
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(data, &results); err != nil {
		t.Fatalf("parsing harness results: %v\n%s", err, output.String())
	}

	failed := 0
	for _, r := range results {
		if r.Pass {
			t.Logf("PASS %s", r.Name)
		} else {
			failed++
			t.Errorf("FAIL %s: %s", r.Name, r.Detail)
		}
	}
	if len(results) == 0 {
		t.Fatalf("harness reported no scenarios; output:\n%s", output.String())
	}
	if runErr != nil {
		t.Errorf("harness process: %v; output:\n%s", runErr, output.String())
	}
	if failed > 0 {
		t.Errorf("%d/%d frontend behavioral scenarios failed", failed, len(results))
	}
}
