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
// Prerequisites (documented):
//   - Node.js >= 22 on PATH (built-in WebSocket client; no npm packages)
//   - Google Chrome or Chromium (CHROME_PATH / GOSSIPGRID_CHROME override)
//
// Prerequisite policy (three modes, selected by environment):
//
//   - OPTIONAL (default, both variables unset/empty): the test SKIPS with an
//     explicit reason when a prerequisite is absent, so backend developers do
//     not need Chrome. When prerequisites ARE present the suite runs.
//   - REQUIRED (GOSSIPGRID_REQUIRE_BROWSER_TESTS set to a true value): the
//     prerequisites are mandatory — missing or unsupported Node.js, missing
//     Chrome/Chromium, harness launch failure, missing/malformed/incomplete
//     (truncated, empty, or duplicated-name) results, or failed scenarios all
//     FAIL the test. CI sets this in the dedicated browser-tests job that
//     gates the build.
//   - SKIPPED (GOSSIPGRID_SKIP_BROWSER_TESTS set to a true value): the test
//     skips even when prerequisites are present. CI sets this in the general
//     test jobs so the behavioral suite runs exactly once per pipeline (in
//     the required job) instead of redundantly.
//
// Values parse as Go booleans ("1", "t", "true", "TRUE", ...). Setting both
// variables to true values is a contradiction and fails the test; a malformed
// value is itself an error in every mode (a typo must not silently downgrade
// a required gate to a skip). See .github/workflows/ci.yml for usage.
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
	// diagMode switches the /api/diagnostics fixture between the normal 200
	// and the 401 bodies the production API returns for distinct
	// authentication conditions: "expired" (a CONFIRMED session expiry —
	// ConditionSessionExpired), "invalid" (tampered / wrong key /
	// wrong generation), and "missing" (no session cookie). It lets the
	// browser suite prove the frontend distinguishes confirmed expiration
	// from missing/invalid cookies. Empty or "ok" = the normal 200.
	diagMode string // "" | ok | expired | invalid | missing

	msgPostMode  string // ok | error | unavailable | netfail | slow | badack | unreadable
	msgPostCode  int
	msgPostDelay time.Duration
	msgPostID    string
	// msgPostBadAck is an OPTIONAL custom 201 body for "badack" mode: a
	// malformed acknowledgment that violates a specific field of the API
	// contract (non-canonical ID, missing body/origin/created_at, ...).
	// Empty = the default malformed body (the required id field missing).
	msgPostBadAck json.RawMessage
	msgListMode   string // json | slow | error | netfail
	msgListCode   int
	msgListFix    json.RawMessage
	msgListDelay  time.Duration

	telMode    string // json | error | netfail | slow | script
	telFixture json.RawMessage
	telCode    int
	telDelay   time.Duration
	// telScript serves a scripted sequence of telemetry views (one per
	// request; the LAST view repeats) so the browser-side incremental
	// cursor mechanism can be exercised end-to-end. telScriptIdx/telAfter*
	// are guarded by mu.
	telScript      []json.RawMessage
	telScriptIdx   int
	telScriptDelay time.Duration // optional per-request delay for script mode
	telAfterCount  int64
	telLastAfter   string

	cvRequests      atomic.Int64
	cvInFlight      atomic.Int64
	cvMaxConcurrent atomic.Int64
	loginPosts      atomic.Int64
	msgPosts        atomic.Int64
	telRequests     atomic.Int64
	// telInFlight/telMaxConcurrent track whether a live telemetry poll and a
	// selected-message historical retrieval ever run SIMULTANEOUSLY: the
	// browser's shared request-ownership contract requires their overlap to
	// be impossible, and this is the only observable proof of it.
	telInFlight      atomic.Int64
	telMaxConcurrent atomic.Int64
}

func newCtlState() *ctlState {
	return &ctlState{
		clusterMode:    "json",
		clusterFixture: json.RawMessage(`{"observer_id":"gossipgrid-0","replicas":[]}`),
		loginMode:      "401",
		loginCode:      http.StatusUnauthorized,
		msgPostMode:    "ok",
		// The default acknowledgment ID is a CANONICAL UUIDv7 (lowercase
		// hyphenated 8-4-4-4-12, version nibble 7, variant 8-9-a-b) — the
		// exact form the store generates and the browser validates.
		msgPostID:   "019c0f1e-6c0a-7c00-8000-000000000001",
		msgListMode: "json",
		msgListFix:  json.RawMessage(`{"total":0,"messages":[]}`),
		telMode:     "json",
		telFixture:  json.RawMessage(`{"enabled":true,"node_id":"gossipgrid-0","aggregated_at":"2026-12-04T12:00:01Z","observed_count":0,"unavailable_count":0,"missing_count":0,"replicas":[]}`),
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

// trackTelPeak records one in-flight telemetry request and updates the
// concurrency peak. The matching decrement happens via defer in the
// /api/telemetry handler (every exit path, including the netfail hijack).
func (s *ctlState) trackTelPeak() {
	cur := s.telInFlight.Add(1)
	for {
		peak := s.telMaxConcurrent.Load()
		if cur <= peak || s.telMaxConcurrent.CompareAndSwap(peak, cur) {
			break
		}
	}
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

func (s *ctlState) snapshotDiag() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.diagMode
}

func (s *ctlState) snapshotMsgPost() (string, time.Duration, int, string, json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.msgPostMode, s.msgPostDelay, s.msgPostCode, s.msgPostID, s.msgPostBadAck
}

func (s *ctlState) snapshotMsgList() (string, json.RawMessage, int, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.msgListMode, s.msgListFix, s.msgListCode, s.msgListDelay
}

func (s *ctlState) snapshotTel() (string, json.RawMessage, int, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.telMode == "script" {
		return s.telMode, s.telFixture, s.telCode, s.telScriptDelay
	}
	return s.telMode, s.telFixture, s.telCode, s.telDelay
}

// recordTelAfter records the `after` cursor parameters a telemetry request
// carried (the browser-side incremental collection contract).
func (s *ctlState) recordTelAfter(values []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.telAfterCount++
	s.telLastAfter = strings.Join(values, "|")
}

// nextTelScript pops the next scripted telemetry view; the last view
// repeats once the script is exhausted.
func (s *ctlState) nextTelScript() json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.telScript) == 0 {
		return nil
	}
	idx := s.telScriptIdx
	if idx < len(s.telScript)-1 {
		s.telScriptIdx++
	}
	return s.telScript[idx]
}

func (s *ctlState) telCounters() (int64, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.telAfterCount, s.telLastAfter
}

func (s *ctlState) resetCounters() {
	s.cvRequests.Store(0)
	s.cvInFlight.Store(0)
	s.cvMaxConcurrent.Store(0)
	s.loginPosts.Store(0)
	s.msgPosts.Store(0)
	s.telRequests.Store(0)
	s.telInFlight.Store(0)
	s.telMaxConcurrent.Store(0)
	s.mu.Lock()
	s.telAfterCount = 0
	s.telLastAfter = ""
	s.mu.Unlock()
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

// applyDiag accepts "ok" (the normal 200 fixture), "expired", "invalid", or
// "missing" — the /api/diagnostics 401 bodies the production API returns for
// a CONFIRMED session expiry, an invalid cookie, and a missing cookie.
func (s *ctlState) applyDiag(v string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch v {
	case "ok", "expired", "invalid", "missing":
		s.diagMode = v
	default:
		return fmt.Errorf("unknown diag value %q", v)
	}
	return nil
}

// applyMsgPost accepts:
//   - a string shorthand: "ok", "netfail", "503"/"unavailable", or "error:<code>"
//   - an object {mode: "ok"|"error"|"unavailable"|"netfail"|"slow"|"badack"|"unreadable", ms?, code?, id?, body?}
//
// "badack" serves a 201 Created whose confirmation body is MALFORMED: by
// default the required id field is missing; an explicit `body` overrides
// the malformed payload (e.g. a non-canonical ID or a missing body/origin/
// created_at field). "unreadable" serves a 201 Created whose body is NOT
// valid JSON at all (the confirmation cannot be parsed). The browser must
// treat both honestly — never fabricate a confirmed message, preserve the
// user's input, and tell the user to check the list before resubmitting.
func (s *ctlState) applyMsgPost(raw json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var shorthand string
	if err := json.Unmarshal(raw, &shorthand); err == nil {
		switch {
		case shorthand == "ok":
			s.msgPostMode = "ok"
		case shorthand == "netfail":
			s.msgPostMode = "netfail"
		case shorthand == "503" || shorthand == "unavailable":
			s.msgPostMode = "unavailable"
		case strings.HasPrefix(shorthand, "error:"):
			code, cerr := strconv.Atoi(strings.TrimPrefix(shorthand, "error:"))
			if cerr != nil {
				return fmt.Errorf("error shorthand: %w", cerr)
			}
			s.msgPostMode, s.msgPostCode = "error", code
		default:
			return fmt.Errorf("unknown msgPost value %q", shorthand)
		}
		return nil
	}
	var obj struct {
		Mode string          `json:"mode"`
		MS   int             `json:"ms"`
		Code int             `json:"code"`
		ID   string          `json:"id"`
		Body json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return fmt.Errorf("msgPost object: %w", err)
	}
	switch obj.Mode {
	case "ok", "error", "unavailable", "netfail", "badack", "unreadable":
		s.msgPostMode = obj.Mode
		s.msgPostCode = obj.Code
		s.msgPostBadAck = obj.Body
	case "slow":
		s.msgPostMode = "slow"
		s.msgPostDelay = time.Duration(obj.MS) * time.Millisecond
	default:
		return fmt.Errorf("unknown msgPost mode %q", obj.Mode)
	}
	if obj.ID != "" {
		s.msgPostID = obj.ID
	}
	return nil
}

// applyMsgList accepts either:
//   - a bare message-list fixture object (served verbatim for
//     GET /api/messages), or
//   - an object {mode: "json"|"slow"|"error"|"netfail", ms?, code?,
//     fixture?} — "slow" delays the response (delayed-response
//     regressions), "error" serves the given status code (optionally
//     after an `ms` delay, for stale-error-banner regressions),
//     "netfail" hijack-closes the connection.
func (s *ctlState) applyMsgList(raw json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var obj struct {
		Mode    string          `json:"mode"`
		MS      int             `json:"ms"`
		Code    int             `json:"code"`
		Fixture json.RawMessage `json:"fixture"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && obj.Mode != "" {
		switch obj.Mode {
		case "json", "slow":
			if len(obj.Fixture) == 0 {
				return fmt.Errorf("messages mode %q requires a fixture", obj.Mode)
			}
			s.msgListMode = obj.Mode
			s.msgListDelay = time.Duration(obj.MS) * time.Millisecond
			s.msgListFix = obj.Fixture
		case "error":
			if obj.Code == 0 {
				obj.Code = http.StatusInternalServerError
			}
			s.msgListMode = "error"
			s.msgListCode = obj.Code
			s.msgListDelay = time.Duration(obj.MS) * time.Millisecond
		case "netfail":
			s.msgListMode = "netfail"
		default:
			return fmt.Errorf("unknown messages mode %q", obj.Mode)
		}
		return nil
	}
	// Backward-compatible bare list fixture.
	var bare map[string]json.RawMessage
	if err := json.Unmarshal(raw, &bare); err != nil {
		return fmt.Errorf("messages fixture: %w", err)
	}
	s.msgListMode = "json"
	s.msgListDelay = 0
	s.msgListFix = raw
	return nil
}

// applyTel mirrors applyCluster for the telemetry endpoint.
func (s *ctlState) applyTel(raw json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var shorthand string
	if err := json.Unmarshal(raw, &shorthand); err == nil {
		switch {
		case shorthand == "netfail":
			s.telMode = "netfail"
		case strings.HasPrefix(shorthand, "error:"):
			code, cerr := strconv.Atoi(strings.TrimPrefix(shorthand, "error:"))
			if cerr != nil {
				return fmt.Errorf("error shorthand: %w", cerr)
			}
			s.telMode, s.telCode = "error", code
		default:
			return fmt.Errorf("unknown telemetry value %q", shorthand)
		}
		return nil
	}
	var obj struct {
		Mode    string            `json:"mode"`
		MS      int               `json:"ms"`
		Fixture json.RawMessage   `json:"fixture"`
		Views   []json.RawMessage `json:"views"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return fmt.Errorf("telemetry object: %w", err)
	}
	if obj.Mode == "" {
		s.telMode = "json"
		s.telFixture = raw
		s.telScript = nil
		return nil
	}
	switch obj.Mode {
	case "json":
		s.telMode = "json"
		s.telFixture = obj.Fixture
		s.telScript = nil
	case "slow":
		s.telMode = "slow"
		s.telDelay = time.Duration(obj.MS) * time.Millisecond
		s.telFixture = obj.Fixture
		s.telScript = nil
	case "script":
		// A scripted sequence of telemetry views (one served per request,
		// the last repeating) exercises the browser's incremental cursor
		// and bounded-catch-up behavior end-to-end. An optional "ms" delay
		// paces EVERY request, so a scenario can make bounded automatic
		// continuation (action and elapsed-time budgets) deterministic.
		if len(obj.Views) == 0 {
			return fmt.Errorf("telemetry script mode requires views")
		}
		s.telMode = "script"
		s.telScript = obj.Views
		s.telScriptIdx = 0
		s.telScriptDelay = time.Duration(obj.MS) * time.Millisecond
		s.telAfterCount = 0
		s.telLastAfter = ""
	case "netfail":
		s.telMode = "netfail"
		s.telScript = nil
	default:
		return fmt.Errorf("unknown telemetry mode %q", obj.Mode)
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
				st.msgPosts.Add(1)
				var dbg struct {
					Body string `json:"body"`
				}
				_ = json.NewDecoder(r.Body).Decode(&dbg)
				mode, delay, code, id, badAck := st.snapshotMsgPost()
				if mode == "netfail" {
					// Ambiguous failure: redirect to a closed port so the
					// client's fetch follows the redirect and rejects with a
					// network error (connection refused) — the client cannot
					// know whether the operation completed. A redirect (not an
					// abrupt hijack-close) matters: Chromium's network stack
					// resends a POST whose connection dies before any response
					// arrives, which would pollute the request counter.
					http.Redirect(w, r, "http://127.0.0.1:1/never-listening", http.StatusFound)
					return
				}
				if mode == "slow" {
					time.Sleep(delay)
				}
				switch mode {
				case "unavailable":
					writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "replica is not ready to accept messages"})
				case "error":
					writeJSON(w, code, map[string]string{"error": "message body is invalid"})
				case "badack":
					// A 201 Created whose confirmation is MALFORMED: by
					// default the required id field is missing; an
					// explicit custom body overrides the payload (e.g. a
					// non-canonical ID or a missing body/origin/created_at
					// field). The browser must treat it honestly and never
					// fabricate a confirmed message.
					w.WriteHeader(http.StatusCreated)
					if len(badAck) > 0 {
						_, _ = w.Write(badAck)
					} else {
						_, _ = w.Write([]byte(`{"body":"ack without a required id field"}`))
					}
				case "unreadable":
					// A 201 Created whose body is NOT valid JSON: the
					// confirmation cannot be parsed at all. The browser
					// must preserve the input, never fabricate a confirmed
					// message, and tell the user to check the list before
					// resubmitting.
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"id":"truncated`))
				default: // ok (and slow-then-ok)
					writeJSON(w, http.StatusCreated, map[string]any{
						"id":         id,
						"body":       dbg.Body,
						"origin":     "gossipgrid-0",
						"created_at": time.Now().UTC().Format(time.RFC3339Nano),
					})
				}
				return
			}
			mode, fixture, code, delay := st.snapshotMsgList()
			switch mode {
			case "netfail":
				if hijackClose(w) {
					return
				}
			case "error":
				if delay > 0 {
					time.Sleep(delay)
				}
				writeJSON(w, code, map[string]string{"error": "simulated failure"})
			default:
				if mode == "slow" {
					time.Sleep(delay)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(fixture)
			}
		case "/api/diagnostics":
			// Switchable authentication-condition fixtures: the 401 bodies
			// mirror the production API exactly (writeJSONError with the
			// auth Result message), so the browser exercises the real
			// redirectToLogin classification: "session expired" (confirmed
			// expiration) vs "session invalid" / "no session".
			switch st.snapshotDiag() {
			case "expired":
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "session expired"})
				return
			case "invalid":
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "session invalid"})
				return
			case "missing":
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "no session"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"node_id": "gossipgrid-0", "version": "v0.1.0-test", "ready": true,
				"fips_module": "none", "fips_enabled": false,
				"lifecycle_enabled": false, "lifecycle_state": "", "lifecycle_reason": "",
				"peer_tls_enabled": true, "peer_cert_fingerprint": "aabbccdd", "peer_reload_count": 0,
				"auth_enabled": true, "credential_state": "active", "credential_generation": 1,
				"peer_count": 2, "expected_replicas": 3, "discovery_stale": false,
				"peers": []map[string]string{{"identity": "gossipgrid-1", "state": "found"}, {"identity": "gossipgrid-2", "state": "found"}},
			})
		case "/api/telemetry":
			st.telRequests.Add(1)
			st.trackTelPeak()
			defer st.telInFlight.Add(-1)
			if afterVals := r.URL.Query()["after"]; len(afterVals) > 0 {
				st.recordTelAfter(afterVals)
			}
			mode, fixture, code, delay := st.snapshotTel()
			switch mode {
			case "netfail":
				if hijackClose(w) {
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "simulated network failure"})
			case "error":
				writeJSON(w, code, map[string]string{"error": "simulated failure"})
			case "script":
				if next := st.nextTelScript(); next != nil {
					fixture = next
				}
				if delay > 0 {
					time.Sleep(delay)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(fixture)
			default:
				if mode == "slow" {
					time.Sleep(delay)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(fixture)
			}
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
				Diag          string          `json:"diag"`
				MsgPost       json.RawMessage `json:"msgPost"`
				Messages      json.RawMessage `json:"messages"`
				Telemetry     json.RawMessage `json:"telemetry"`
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
			if patch.Diag != "" {
				if err := st.applyDiag(patch.Diag); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if len(patch.MsgPost) > 0 {
				if err := st.applyMsgPost(patch.MsgPost); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if len(patch.Messages) > 0 {
				if err := st.applyMsgList(patch.Messages); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if len(patch.Telemetry) > 0 {
				if err := st.applyTel(patch.Telemetry); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
			}
			if patch.ResetCounters {
				st.resetCounters()
			}
			writeJSON(w, http.StatusOK, map[string]string{"ok": "true"})
		case "/__ctl/counters":
			telAfterCount, telLastAfter := st.telCounters()
			writeJSON(w, http.StatusOK, map[string]any{
				"cvRequests":       st.cvRequests.Load(),
				"cvMaxConcurrent":  st.cvMaxConcurrent.Load(),
				"loginPosts":       st.loginPosts.Load(),
				"msgPosts":         st.msgPosts.Load(),
				"telRequests":      st.telRequests.Load(),
				"telMaxConcurrent": st.telMaxConcurrent.Load(),
				"telAfterCount":    telAfterCount,
				"telLastAfter":     telLastAfter,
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

// browserTestMode is the prerequisite policy selected by environment for
// TestFrontendBehavioralChrome (see the policy comment at the top of this
// file and browserTestPolicy for the variable semantics).
type browserTestMode int

const (
	// browserTestOptional runs the suite when prerequisites are available and
	// skips (with an explicit reason) when they are not. The default.
	browserTestOptional browserTestMode = iota
	// browserTestRequired makes every prerequisite mandatory: any absence,
	// harness failure, missing/malformed/empty results, or failed scenario
	// fails the test.
	browserTestRequired
	// browserTestSkipped skips the suite unconditionally, even when
	// prerequisites are available (used where the suite runs exactly once
	// elsewhere in the same pipeline).
	browserTestSkipped
)

func (m browserTestMode) String() string {
	switch m {
	case browserTestOptional:
		return "optional"
	case browserTestRequired:
		return "required"
	case browserTestSkipped:
		return "skipped"
	default:
		return fmt.Sprintf("unknown(%d)", int(m))
	}
}

// parseBrowserTestFlag parses one policy environment variable: unset or empty
// means false; otherwise the value must parse as a Go boolean. An unparseable
// value is an error so a misconfigured gate is never silently misread.
func parseBrowserTestFlag(name, value string) (bool, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return false, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s=%q is not a valid boolean (use 1/0, t/f, true/false, TRUE/FALSE)", name, value)
	}
	return parsed, nil
}

// browserTestPolicy resolves the prerequisite policy from the environment.
// Setting both GOSSIPGRID_REQUIRE_BROWSER_TESTS and
// GOSSIPGRID_SKIP_BROWSER_TESTS to true values is a contradiction and is
// reported as an error.
func browserTestPolicy() (browserTestMode, error) {
	required, err := parseBrowserTestFlag("GOSSIPGRID_REQUIRE_BROWSER_TESTS", os.Getenv("GOSSIPGRID_REQUIRE_BROWSER_TESTS"))
	if err != nil {
		return browserTestOptional, err
	}
	skip, err := parseBrowserTestFlag("GOSSIPGRID_SKIP_BROWSER_TESTS", os.Getenv("GOSSIPGRID_SKIP_BROWSER_TESTS"))
	if err != nil {
		return browserTestOptional, err
	}
	if required && skip {
		return browserTestOptional, fmt.Errorf("GOSSIPGRID_REQUIRE_BROWSER_TESTS and GOSSIPGRID_SKIP_BROWSER_TESTS are both true; contradictory browser-test policy")
	}
	switch {
	case required:
		return browserTestRequired, nil
	case skip:
		return browserTestSkipped, nil
	default:
		return browserTestOptional, nil
	}
}

// TestBrowserTestPolicy pins the required-versus-optional-versus-skipped
// prerequisite policy: unset/empty and false values mean optional, true
// values select the named mode, a malformed value is an error, and setting
// both required and skip to true is a contradiction.
func TestBrowserTestPolicy(t *testing.T) {
	const requireVar = "GOSSIPGRID_REQUIRE_BROWSER_TESTS"
	const skipVar = "GOSSIPGRID_SKIP_BROWSER_TESTS"
	cases := []struct {
		name    string
		require string // "" means unset
		skip    string // "" means unset
		want    browserTestMode
		wantErr bool
	}{
		{name: "unset-is-optional", want: browserTestOptional},
		{name: "empty-is-optional", require: "", skip: "", want: browserTestOptional},
		{name: "require-1", require: "1", want: browserTestRequired},
		{name: "require-true", require: "true", want: browserTestRequired},
		{name: "require-TRUE", require: "TRUE", want: browserTestRequired},
		{name: "require-false-is-optional", require: "false", want: browserTestOptional},
		{name: "skip-1", skip: "1", want: browserTestSkipped},
		{name: "skip-true", skip: "true", want: browserTestSkipped},
		{name: "skip-false-is-optional", skip: "FALSE", want: browserTestOptional},
		{name: "malformed-require", require: "yes", wantErr: true},
		{name: "malformed-skip", skip: "banana", wantErr: true},
		{name: "contradiction", require: "1", skip: "1", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(requireVar, tc.require)
			t.Setenv(skipVar, tc.skip)
			if tc.require == "" {
				if err := os.Unsetenv(requireVar); err != nil {
					t.Fatalf("unsetenv: %v", err)
				}
			}
			if tc.skip == "" {
				if err := os.Unsetenv(skipVar); err != nil {
					t.Fatalf("unsetenv: %v", err)
				}
			}
			got, err := browserTestPolicy()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("require=%q skip=%q: expected error, got mode=%v", tc.require, tc.skip, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("require=%q skip=%q: unexpected error: %v", tc.require, tc.skip, err)
			}
			if got != tc.want {
				t.Fatalf("require=%q skip=%q: got mode=%v, want %v", tc.require, tc.skip, got, tc.want)
			}
		})
	}
}

// --- Harness result completeness validation ---

// expectedBrowserScenarioCount is the number of scenarios the CDP harness
// (testdata/frontend/harness.mjs) defines. The browser gate treats the
// result set as complete ONLY when it holds exactly this many uniquely named
// scenarios: a truncated results file that happens to contain only successful
// scenarios must never pass. Update this constant together with the harness
// scenario list (the focused regression
// TestBrowserScenarioResultValidation pins the validation semantics).
const expectedBrowserScenarioCount = 148

// browserScenarioResult is one harness scenario result.
type browserScenarioResult struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// validateBrowserScenarioResults enforces result-set completeness: exactly
// expectedBrowserScenarioCount results, every name nonempty, and no duplicate
// names. A partial (truncated), empty, or duplicated-name result set is an
// error even when every recorded scenario passed.
func validateBrowserScenarioResults(results []browserScenarioResult) error {
	if len(results) != expectedBrowserScenarioCount {
		return fmt.Errorf("harness reported %d scenarios; the harness defines %d; a partial or truncated result set never passes the browser gate",
			len(results), expectedBrowserScenarioCount)
	}
	seen := make(map[string]int, len(results))
	for i, r := range results {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			return fmt.Errorf("scenario at index %d has an empty name", i)
		}
		if prev, duplicate := seen[name]; duplicate {
			return fmt.Errorf("duplicate scenario name %q at indices %d and %d", name, prev, i)
		}
		seen[name] = i
	}
	return nil
}

// TestBrowserScenarioResultValidation pins the completeness rules the browser
// gate applies to the harness results file: the exact expected scenario count,
// unique nonempty names, and rejection of truncated all-passing sets (a
// results file cut short must not pass merely because everything recorded in
// it succeeded).
func TestBrowserScenarioResultValidation(t *testing.T) {
	names := func(n int) []browserScenarioResult {
		out := make([]browserScenarioResult, 0, n)
		for i := 0; i < n; i++ {
			out = append(out, browserScenarioResult{Name: fmt.Sprintf("scenario-%03d", i), Pass: true})
		}
		return out
	}
	t.Run("complete-unique-set-passes", func(t *testing.T) {
		if err := validateBrowserScenarioResults(names(expectedBrowserScenarioCount)); err != nil {
			t.Fatalf("complete uniquely-named set rejected: %v", err)
		}
	})
	t.Run("truncated-all-passing-set-fails", func(t *testing.T) {
		if err := validateBrowserScenarioResults(names(expectedBrowserScenarioCount - 1)); err == nil {
			t.Fatal("truncated all-passing result set was accepted")
		}
	})
	t.Run("oversized-set-fails", func(t *testing.T) {
		if err := validateBrowserScenarioResults(names(expectedBrowserScenarioCount + 1)); err == nil {
			t.Fatal("oversized result set was accepted")
		}
	})
	t.Run("empty-set-fails", func(t *testing.T) {
		if err := validateBrowserScenarioResults(nil); err == nil {
			t.Fatal("empty result set was accepted")
		}
	})
	t.Run("duplicate-name-fails", func(t *testing.T) {
		results := names(expectedBrowserScenarioCount)
		results[10] = browserScenarioResult{Name: results[3].Name, Pass: true}
		if err := validateBrowserScenarioResults(results); err == nil {
			t.Fatal("duplicate scenario name was accepted")
		}
	})
	t.Run("empty-name-fails", func(t *testing.T) {
		results := names(expectedBrowserScenarioCount)
		results[7] = browserScenarioResult{Name: "   ", Pass: true}
		if err := validateBrowserScenarioResults(results); err == nil {
			t.Fatal("empty scenario name was accepted")
		}
	})
}

// --- The behavioral test ---

func TestFrontendBehavioralChrome(t *testing.T) {
	mode, modeErr := browserTestPolicy()
	if modeErr != nil {
		t.Fatalf("invalid browser-test policy: %v", modeErr)
	}
	if mode == browserTestSkipped {
		t.Skip("frontend behavioral tests explicitly skipped in this job (the suite runs in the required browser-tests CI job)")
	}
	required := mode == browserTestRequired
	node, nodeErr := findNode()
	if nodeErr != nil {
		if required {
			t.Fatalf("required browser testing: %v", nodeErr)
		}
		t.Skipf("frontend behavioral tests skipped: %v", nodeErr)
	}
	chrome, chromeOK := findChromeForTests()
	if !chromeOK {
		if required {
			t.Fatal("required browser testing: no Chrome/Chromium binary found " +
				"(install Google Chrome, or set CHROME_PATH / GOSSIPGRID_CHROME)")
		}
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
	var results []browserScenarioResult
	if err := json.Unmarshal(data, &results); err != nil {
		t.Fatalf("parsing harness results: %v\n%s", err, output.String())
	}
	// Result-set completeness is mandatory in every mode (including optional):
	// a truncated, empty, or duplicated-name result set never passes, even if
	// every recorded scenario succeeded.
	if err := validateBrowserScenarioResults(results); err != nil {
		t.Fatalf("harness result validation failed: %v; harness output:\n%s", err, output.String())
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
	if runErr != nil {
		t.Errorf("harness process: %v; output:\n%s", runErr, output.String())
	}
	t.Logf("frontend behavioral suite: %d scenarios executed, %d passed, %d failed (required mode: %v)",
		len(results), len(results)-failed, failed, required)
	if failed > 0 {
		t.Errorf("%d/%d frontend behavioral scenarios failed", failed, len(results))
	}
}
