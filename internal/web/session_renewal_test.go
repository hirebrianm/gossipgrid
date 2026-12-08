package web

// Sliding session-idle-expiration tests (authentication session renewal).
//
// The deployed configuration is a 24h absolute session TTL with a 30m idle
// TTL (Go defaults: 2h / 30m). The server must slide the idle expiry on each
// successfully authenticated request — including the UI's automatic polling —
// while NEVER extending the original absolute expiry, and while preserving the
// session ID, issuance time, credential generation, and CSRF binding.
//
// These tests drive every timestamp through a controlled clock (Config.Now on
// the handler; sessions are issued and validated against it), so expiry and
// renewal are deterministic. They are written against the handler's public
// HTTP surface only.

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gossipgrid/internal/auth"
	"gossipgrid/internal/server"
	"gossipgrid/internal/store"
)

// renewalTestPassword is the administrator password shared by every renewal
// test in this file (a single constant keeps the helpers parameter-free).
const renewalTestPassword = "renewal-pw"

// controlledClock is a mutex-protected, manually advanced clock. The web
// handler reads it through Config.Now for every issuance, validation, and
// renewal decision.
type controlledClock struct {
	mu sync.Mutex
	t  time.Time
}

func newControlledClock() *controlledClock {
	return &controlledClock{t: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)}
}

func (c *controlledClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *controlledClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// sessionPayloadView decodes the signed session cookie payload for
// assertions. The payload format (sid, iat, exp, ide, gen) is the public
// contract between issuance, validation, and renewal.
type sessionPayloadView struct {
	SID string `json:"sid"`
	IAT int64  `json:"iat"`
	EXP int64  `json:"exp"`
	IDE int64  `json:"ide"`
	GEN int64  `json:"gen"`
}

// decodeSessionPayload decodes the base64url(JSON) half of a session cookie
// value (the signature half is irrelevant for these assertions).
func decodeSessionPayload(t *testing.T, cookieValue string) sessionPayloadView {
	t.Helper()
	parts := strings.SplitN(cookieValue, ".", 2)
	if len(parts) != 2 {
		t.Fatalf("session cookie %q is not in payload.signature form", cookieValue)
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decoding session payload: %v", err)
	}
	var p sessionPayloadView
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("unmarshaling session payload: %v", err)
	}
	return p
}

// renewalTestEnv bundles a single-replica web handler with a controlled clock
// and the credential file path, for the sliding-renewal tests.
type renewalTestEnv struct {
	srv      *httptest.Server
	clock    *controlledClock
	credPath string
}

// newRenewalTestEnv builds one replica: a credential file (generation 1), a
// reloader, a provider, and a web handler whose Config.Now is the controlled
// clock.
func newRenewalTestEnv(t *testing.T) *renewalTestEnv {
	t.Helper()
	dir := t.TempDir()
	credPath := filepath.Join(dir, "admin-credential.json")
	cf, err := auth.GenerateCredential(renewalTestPassword, 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeCredFile(credPath, cf); err != nil {
		t.Fatalf("writeCredFile: %v", err)
	}
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	rel := auth.NewReloader(credPath, time.Hour, time.Hour, nil)
	if err := rel.Start(t.Context()); err != nil {
		t.Fatalf("reloader.Start: %v", err)
	}
	provider := auth.NewProvider(rel)
	clock := newControlledClock()
	h := NewHandler(Config{
		Node:         server.Node{ID: "gossipgrid-0"},
		Store:        st,
		AuthProvider: provider,
		CookieSecure: false,
		Now:          clock.Now,
	})
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.Close()
		rel.Shutdown()
		_ = st.Close()
	})
	return &renewalTestEnv{srv: srv, clock: clock, credPath: credPath}
}

// login performs POST /login at the current controlled-clock time and returns
// the session and CSRF cookies.
func (e *renewalTestEnv) login(t *testing.T) (*http.Cookie, *http.Cookie) {
	t.Helper()
	status, session, csrf := doLogin(t, e.srv.URL, renewalTestPassword)
	if status != http.StatusSeeOther || session == nil || csrf == nil {
		t.Fatalf("login status = %d (session=%v csrf=%v), want 303 with both cookies", status, session != nil, csrf != nil)
	}
	return session, csrf
}

// getWithSession performs GET /api/diagnostics with the given session cookie.
func (e *renewalTestEnv) getWithSession(t *testing.T, session *http.Cookie) *http.Response {
	t.Helper()
	return doRequest(t, http.MethodGet, e.srv.URL+"/api/diagnostics", nil, func(req *http.Request) {
		req.AddCookie(session)
	})
}

// TestSessionRenewal_ActiveSessionSurvivesPastIdleDeadline is the central
// regression test for the missing sliding expiration: a session that is
// exercised periodically (each request renews the idle expiry) must remain
// valid long after the ORIGINAL idle deadline, up to the absolute expiry.
// It also pins the renewal invariants: the reissued cookie preserves the
// session ID, issuance time, absolute expiry, and credential generation, and
// slides only the idle expiry to now + SessionIdleTTL.
func TestSessionRenewal_ActiveSessionSurvivesPastIdleDeadline(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()

	session, _ := e.login(t)
	original := decodeSessionPayload(t, session.Value)
	if original.IAT != t0.Unix() {
		t.Fatalf("issued IAT = %d, want %d", original.IAT, t0.Unix())
	}
	if original.EXP != t0.Add(auth.SessionTTL).Unix() {
		t.Fatalf("issued EXP = %d, want %d", original.EXP, t0.Add(auth.SessionTTL).Unix())
	}

	// First activity 20 minutes in (within the 30m idle window): the request
	// must be authenticated AND must reissue the session cookie with a slid
	// idle expiry.
	e.clock.Advance(20 * time.Minute)
	res := e.getWithSession(t, session)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/diagnostics at t0+20m = %d, want 200", res.StatusCode)
	}
	renewedCookie := findCookie(res, auth.SessionCookieName)
	if renewedCookie == nil {
		t.Fatal("authenticated request did not reissue the session cookie (idle expiry never slides)")
	}
	if renewedCookie.Value == session.Value {
		t.Fatal("reissued cookie is byte-identical to the original (idle expiry not slid)")
	}
	renewed := decodeSessionPayload(t, renewedCookie.Value)
	if renewed.SID != original.SID {
		t.Errorf("renewal changed SID: %q != %q", renewed.SID, original.SID)
	}
	if renewed.IAT != original.IAT {
		t.Errorf("renewal changed IAT: %d != %d", renewed.IAT, original.IAT)
	}
	if renewed.EXP != original.EXP {
		t.Errorf("renewal changed absolute EXP: %d != %d", renewed.EXP, original.EXP)
	}
	if renewed.GEN != original.GEN {
		t.Errorf("renewal changed GEN: %d != %d", renewed.GEN, original.GEN)
	}
	at20 := e.clock.Now()
	if want := at20.Add(auth.SessionIdleTTL).Unix(); renewed.IDE != want {
		t.Errorf("renewed IDE = %d, want now+SessionIdleTTL = %d", renewed.IDE, want)
	}

	// The decisive step: advance PAST the original idle deadline
	// (t0 + 30m) to t0 + 40m. The session was renewed at t0+20m, so its
	// idle expiry is t0+50m — the request must still be authenticated.
	// Against the un-renewing implementation this returns 401: the original
	// defect.
	e.clock.Advance(20 * time.Minute)
	res2 := e.getWithSession(t, renewedCookie)
	defer drainBody(t, res2)
	if res2.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/diagnostics at t0+40m with the renewed cookie = %d, want 200 (active session must survive past the original idle deadline)", res2.StatusCode)
	}
}

// TestSessionRenewal_InactiveSessionExpires verifies the other side of the
// sliding window: with NO authenticated requests, the session expires at the
// idle deadline even though the absolute expiry has not elapsed.
func TestSessionRenewal_InactiveSessionExpires(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, _ := e.login(t)

	// Past the idle deadline (30m) but before the absolute expiry (2h).
	e.clock.Advance(auth.SessionIdleTTL + time.Minute)
	res := e.getWithSession(t, session)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("inactive session GET = %d, want 401 (idle expiry must still be enforced)", res.StatusCode)
	}
	// An expired session is never renewed.
	if c := findCookie(res, auth.SessionCookieName); c != nil {
		t.Errorf("expired session was reissued a cookie: %q", c.Value)
	}
}

// TestSessionRenewal_ContinuousActivityCannotExtendAbsoluteExpiry verifies
// that sliding the idle expiry NEVER extends the absolute expiry: a session
// exercised continuously until just before the absolute deadline still
// expires exactly at that deadline.
func TestSessionRenewal_ContinuousActivityCannotExtendAbsoluteExpiry(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()
	absoluteDeadline := t0.Add(auth.SessionTTL)

	session, _ := e.login(t)
	current := session

	// Exercise the session every 20 minutes up to t0 + 100m (each request
	// renews; every renewed cookie must keep the ORIGINAL absolute expiry).
	for i := 0; i < 5; i++ {
		e.clock.Advance(20 * time.Minute)
		res := e.getWithSession(t, current)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("active session GET at t0+%dm = %d, want 200", (i+1)*20, res.StatusCode)
		}
		next := findCookie(res, auth.SessionCookieName)
		if next == nil {
			t.Fatalf("active session at t0+%dm was not renewed", (i+1)*20)
		}
		p := decodeSessionPayload(t, next.Value)
		if p.EXP != absoluteDeadline.Unix() {
			t.Fatalf("renewal at t0+%dm extended absolute EXP to %d, want %d", (i+1)*20, p.EXP, absoluteDeadline.Unix())
		}
		if next.Expires.UTC() != absoluteDeadline.Truncate(time.Second).UTC() {
			t.Errorf("renewed cookie browser expiry = %v, want the absolute deadline %v", next.Expires, absoluteDeadline)
		}
		current = next
		drainBody(t, res)
	}

	// Advance past the absolute deadline. The idle expiry (last renewal was
	// at t0+100m, so IDE = t0+130m) is still in the future, but the absolute
	// expiry has elapsed: the session must be rejected and never renewed.
	e.clock.Advance(absoluteDeadline.Sub(t0) + time.Second)
	res := e.getWithSession(t, current)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("session at absolute deadline+1s = %d, want 401 (continuous activity must not extend the absolute expiry)", res.StatusCode)
	}
	if c := findCookie(res, auth.SessionCookieName); c != nil {
		t.Errorf("absolutely-expired session was reissued a cookie: %q", c.Value)
	}
}

// TestSessionRenewal_RenewedCookieValidatesOnSecondReplica verifies
// stateless cross-replica authentication after renewal: a cookie renewed by
// replica A must validate on an independent replica B that shares the same
// credential (same signing key and generation), with no server-side state.
func TestSessionRenewal_RenewedCookieValidatesOnSecondReplica(t *testing.T) {
	eA := newRenewalTestEnv(t)
	// Replica B: an independent reloader/provider/handler over the SAME
	// credential file, driven by the same controlled clock.
	dir := t.TempDir()
	credB := filepath.Join(dir, "admin-credential.json")
	data, err := os.ReadFile(eA.credPath)
	if err != nil {
		t.Fatalf("reading credential file: %v", err)
	}
	if err := os.WriteFile(credB, data, 0o600); err != nil {
		t.Fatalf("writing credential file for replica B: %v", err)
	}
	dbPath := filepath.Join(t.TempDir(), "test.db")
	stB, err := store.New(dbPath)
	if err != nil {
		t.Fatalf("store.New(B): %v", err)
	}
	relB := auth.NewReloader(credB, time.Hour, time.Hour, nil)
	if err := relB.Start(t.Context()); err != nil {
		t.Fatalf("reloader.Start(B): %v", err)
	}
	hB := NewHandler(Config{
		Node:         server.Node{ID: "gossipgrid-1"},
		Store:        stB,
		AuthProvider: auth.NewProvider(relB),
		CookieSecure: false,
		Now:          eA.clock.Now,
	})
	srvB := httptest.NewServer(hB)
	t.Cleanup(func() {
		srvB.Close()
		relB.Shutdown()
		_ = stB.Close()
	})

	session, _ := eA.login(t)

	// Replica A renews the session at t0+20m.
	eA.clock.Advance(20 * time.Minute)
	res := eA.getWithSession(t, session)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("replica A GET at t0+20m = %d, want 200", res.StatusCode)
	}
	renewed := findCookie(res, auth.SessionCookieName)
	defer drainBody(t, res)
	if renewed == nil {
		t.Fatal("replica A did not renew the session cookie")
	}

	// Past the ORIGINAL idle deadline, replica B (which never saw the
	// original session) must accept the cookie replica A renewed.
	eA.clock.Advance(20 * time.Minute)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srvB.URL+"/api/diagnostics", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	req.AddCookie(renewed)
	resB, err := noRedirectClient().Do(req)
	if err != nil {
		t.Fatalf("replica B GET: %v", err)
	}
	defer drainBody(t, resB)
	if resB.StatusCode != http.StatusOK {
		t.Fatalf("replica B GET at t0+40m with A-renewed cookie = %d, want 200 (stateless cross-replica validation of the renewed session)", resB.StatusCode)
	}
}

// TestSessionRenewal_CSRFBindingIntactAfterRenewal verifies that renewal
// preserves the CSRF binding: the CSRF token issued at login (derived from
// the session ID, which renewal preserves) still validates on a
// state-changing request carrying the RENEWED session cookie, and a token
// from a different session is still rejected.
func TestSessionRenewal_CSRFBindingIntactAfterRenewal(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, csrf := e.login(t)

	// Renew the session at t0+10m.
	e.clock.Advance(10 * time.Minute)
	res := e.getWithSession(t, session)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET at t0+10m = %d, want 200", res.StatusCode)
	}
	renewed := findCookie(res, auth.SessionCookieName)
	defer drainBody(t, res)
	if renewed == nil {
		t.Fatal("session cookie was not renewed")
	}

	// A state-changing request with the RENEWED session cookie and the
	// ORIGINAL CSRF token must pass the CSRF check (it is not 403). The
	// message store accepts the body, so 201 is expected; the assertion is
	// that CSRF did not reject it.
	post := func(sess *http.Cookie, token string) *http.Response {
		t.Helper()
		r := doRequest(t, http.MethodPost, e.srv.URL+"/api/messages", []byte(`{"body":"csrf-after-renewal"}`), func(req *http.Request) {
			req.AddCookie(sess)
			req.AddCookie(&http.Cookie{Name: auth.CSRFCookieName, Value: token})
			req.Header.Set(auth.CSRFHeader, token)
		})
		return r
	}
	r := post(renewed, csrf.Value)
	body := readBody(t, r)
	if r.StatusCode == http.StatusForbidden {
		t.Fatalf("CSRF rejected the renewed session with its original token (binding not preserved): %s", body)
	}
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/messages after renewal = %d, want 201: %s", r.StatusCode, body)
	}

	// A token from a DIFFERENT session must still be rejected (403), and a
	// CSRF-rejected request must never renew the session cookie.
	_, otherToken, err := auth.IssueSession([]byte(strings.Repeat("k", 64)), 1, e.clock.Now())
	if err != nil {
		t.Fatalf("IssueSession(other): %v", err)
	}
	r2 := post(renewed, otherToken)
	defer drainBody(t, r2)
	if r2.StatusCode != http.StatusForbidden {
		t.Fatalf("POST with another session's CSRF token = %d, want 403", r2.StatusCode)
	}
	if c := findCookie(r2, auth.SessionCookieName); c != nil {
		t.Errorf("CSRF-rejected request reissued a session cookie: %q", c.Value)
	}
}

// TestSessionRenewal_RejectedRequestsDoNotRenew verifies that expired,
// invalid (tampered), rotated-out (wrong generation), and sessionless
// requests are never renewed.
func TestSessionRenewal_RejectedRequestsDoNotRenew(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, _ := e.login(t)

	// Expired (idle): past the idle deadline with no renewal.
	e.clock.Advance(auth.SessionIdleTTL + time.Minute)
	res := e.getWithSession(t, session)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired session GET = %d, want 401", res.StatusCode)
	}
	if c := findCookie(res, auth.SessionCookieName); c != nil {
		t.Errorf("expired session renewed: %q", c.Value)
	}
	drainBody(t, res)

	// Tampered: flip a character in the payload half.
	e.clock.Advance(-auth.SessionIdleTTL) // back before the idle deadline
	parts := strings.SplitN(session.Value, ".", 2)
	flipped := parts[0][:len(parts[0])-1]
	if flipped[len(flipped)-1] == 'A' {
		flipped += "B"
	} else {
		flipped += "A"
	}
	tampered := flipped + "." + parts[1]
	resT := doRequest(t, http.MethodGet, e.srv.URL+"/api/diagnostics", nil, func(req *http.Request) {
		req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: tampered})
	})
	if resT.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered session GET = %d, want 401", resT.StatusCode)
	}
	if c := findCookie(resT, auth.SessionCookieName); c != nil {
		t.Errorf("tampered session renewed: %q", c.Value)
	}
	drainBody(t, resT)

	// (Credential-rotation invalidation is covered at the auth level with a
	// TryReload-forced generation swap — see the rotation tests in
	// internal/auth; the reloader in this test env polls on a 1h interval
	// that the controlled clock does not drive.)

	// Sessionless request: 401, no renewal.
	resN := doRequest(t, http.MethodGet, e.srv.URL+"/api/diagnostics", nil, nil)
	if resN.StatusCode != http.StatusUnauthorized {
		t.Fatalf("sessionless GET = %d, want 401", resN.StatusCode)
	}
	if c := findCookie(resN, auth.SessionCookieName); c != nil {
		t.Errorf("sessionless request reissued a session cookie: %q", c.Value)
	}
	drainBody(t, resN)
}

// TestSessionRenewal_OutOfOrderRenewalCanShortenEffectiveDeadline
// demonstrates a DOCUMENTED stateless-session limitation (docs/security.md):
// the browser applies Set-Cookie headers in response-ARRIVAL order, so
// out-of-order renewal responses can leave it holding a cookie with an
// EARLIER idle deadline than one already issued — shortening the browser's
// effective idle window. The test simulates a cookie jar that applies two
// concurrent renewals in reverse issuance order and shows the session
// idle-expires at the older deadline even though the latest renewal would
// still be valid. This is an availability wrinkle only: the absolute deadline
// and the session identity are unaffected.
func TestSessionRenewal_OutOfOrderRenewalCanShortenEffectiveDeadline(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()
	session, _ := e.login(t)

	// Two concurrent requests carry the same session cookie. Response A is
	// served at t0+20m (slides the idle deadline to t0+50m); response B at
	// t0+25m (slides it to t0+55m). Both responses are held in flight; the
	// browser then applies them OUT OF ORDER (B first, A last).
	e.clock.Advance(20 * time.Minute)
	resA := e.getWithSession(t, session)
	if resA.StatusCode != http.StatusOK {
		t.Fatalf("in-flight request A = %d, want 200", resA.StatusCode)
	}
	cookieA := findCookie(resA, auth.SessionCookieName)
	drainBody(t, resA)
	e.clock.Advance(5 * time.Minute)
	resB := e.getWithSession(t, session)
	if resB.StatusCode != http.StatusOK {
		t.Fatalf("in-flight request B = %d, want 200", resB.StatusCode)
	}
	cookieB := findCookie(resB, auth.SessionCookieName)
	drainBody(t, resB)
	if cookieA == nil || cookieB == nil {
		t.Fatalf("concurrent renewals missing cookies (A=%v B=%v)", cookieA != nil, cookieB != nil)
	}
	pA := decodeSessionPayload(t, cookieA.Value)
	pB := decodeSessionPayload(t, cookieB.Value)
	if want := t0.Add(50 * time.Minute).Unix(); pA.IDE != want {
		t.Fatalf("cookieA IDE = %d, want %d", pA.IDE, want)
	}
	if want := t0.Add(55 * time.Minute).Unix(); pB.IDE != want {
		t.Fatalf("cookieB IDE = %d, want %d", pB.IDE, want)
	}

	// The jar's effective cookie after out-of-order application: A arrives
	// LAST, so the browser ends up holding the EARLIER deadline (t0+50m).
	jar := cookieA

	// At t0+50m+1s the jar's cookie is idle-expired — the documented
	// limitation in action — while the LATEST renewal (B, issued later) is
	// still valid at the same instant. The shortening comes from the arrival
	// order, not from issuance.
	e.clock.Advance(25*time.Minute + time.Second)
	resJar := e.getWithSession(t, jar)
	bodyJar := readBody(t, resJar)
	if resJar.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET with out-of-order-applied cookie at t0+50m+1s = %d, want 401 (documented: an active user can be idle-expired by out-of-order renewal delivery)", resJar.StatusCode)
	}
	if !strings.Contains(bodyJar, "session expired") {
		t.Errorf("401 body = %q, want it to identify the expired condition", bodyJar)
	}
	if c := findCookie(resJar, auth.SessionCookieName); c != nil {
		t.Errorf("expired session was reissued a cookie: %q", c.Value)
	}

	resB2 := e.getWithSession(t, cookieB)
	defer drainBody(t, resB2)
	if resB2.StatusCode != http.StatusOK {
		t.Fatalf("GET with the latest renewal at the same instant = %d, want 200 (proves the 401 above is due to arrival order, not issuance)", resB2.StatusCode)
	}
}

// TestSessionRenewal_DelayedRenewalAfterLogoutRestoresValidCookie
// demonstrates a DOCUMENTED stateless-session limitation (docs/security.md):
// a request that was already in flight when logout was processed still
// carries a valid signature, so its delayed response can re-set the session
// cookie AFTER logout cleared it, restoring a valid session in the browser.
// This is browser cookie REPLACEMENT, not server-side session revocation:
// logout deletes cookies only — with no server-side store there is nothing
// to revoke — and the restored cookie authenticates the same session until
// its (slid) idle expiry or the original absolute expiry, whichever comes
// first.
func TestSessionRenewal_DelayedRenewalAfterLogoutRestoresValidCookie(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()
	session, csrf := e.login(t)

	// A request in flight at t0+10m; its renewal Set-Cookie is held back —
	// the user logs out before the response arrives.
	e.clock.Advance(10 * time.Minute)
	resInFlight := e.getWithSession(t, session)
	if resInFlight.StatusCode != http.StatusOK {
		t.Fatalf("in-flight request = %d, want 200", resInFlight.StatusCode)
	}
	delayed := findCookie(resInFlight, auth.SessionCookieName)
	drainBody(t, resInFlight)
	if delayed == nil {
		t.Fatal("in-flight request did not renew the session cookie")
	}

	// Logout is processed: the browser deletes both cookies. This is
	// cookie deletion only — the server holds no session state to revoke.
	e.clock.Advance(30 * time.Second)
	r := doRequest(t, http.MethodPost, e.srv.URL+"/logout", nil, func(req *http.Request) {
		req.AddCookie(session)
		req.AddCookie(&http.Cookie{Name: auth.CSRFCookieName, Value: csrf.Value})
		req.Header.Set(auth.CSRFHeader, csrf.Value)
	})
	defer drainBody(t, r)
	if r.StatusCode != http.StatusSeeOther {
		t.Fatalf("logout = %d, want 303", r.StatusCode)
	}

	// The delayed response finally arrives and re-applies its Set-Cookie:
	// the browser holds a VALID session cookie again. The server accepts it
	// (it never knew about the logout, and could not have revoked anything
	// server-side) — the documented limitation, not a defect in renewal.
	e.clock.Advance(30 * time.Second)
	res := e.getWithSession(t, delayed)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET with the delayed-response cookie after logout = %d, want 200 (documented: browser cookie replacement, not server-side revocation)", res.StatusCode)
	}

	// The restored cookie is the SAME session: its absolute expiry is still
	// the original deadline (neither the renewal nor the logout extends it),
	// and its session ID is unchanged.
	p := decodeSessionPayload(t, delayed.Value)
	if want := t0.Add(auth.SessionTTL).Unix(); p.EXP != want {
		t.Errorf("restored cookie EXP = %d, want the original absolute deadline %d", p.EXP, want)
	}
	if p.SID != decodeSessionPayload(t, session.Value).SID {
		t.Error("restored cookie carries a different session ID than the logged-out session")
	}
}

// TestSessionRenewal_MaxAgeIsRelativeToReceiptNotIssuance pins the renewed
// cookie's expiration SEMANTICS (docs/security.md): Max-Age is the remaining
// seconds AT SIGNING time and — per RFC 6265 — counts from when the browser
// RECEIVES the cookie, so a delayed response can leave a browser-side cookie
// that outlives the signed absolute deadline. The signed absolute deadline
// remains authoritative: the server re-enforces it on every request, so the
// browser-held cookie is rejected as expired once the deadline passes and is
// never renewed. The implementation must not be claimed to provide stronger
// browser-side guarantees than this.
func TestSessionRenewal_MaxAgeIsRelativeToReceiptNotIssuance(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()
	absoluteDeadline := t0.Add(auth.SessionTTL)
	session, _ := e.login(t)

	// Sign a renewal at t0+15m: Max-Age = the remaining whole seconds at
	// signing time (105m), Expires = the absolute deadline.
	e.clock.Advance(15 * time.Minute)
	res := e.getWithSession(t, session)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("renewal request = %d, want 200", res.StatusCode)
	}
	renewed := findCookie(res, auth.SessionCookieName)
	drainBody(t, res)
	if renewed == nil {
		t.Fatal("renewal did not reissue the session cookie")
	}
	signedAt := e.clock.Now()
	if want := int(absoluteDeadline.Sub(signedAt).Seconds()); renewed.MaxAge != want {
		t.Errorf("MaxAge = %d, want %d (remaining seconds AT SIGNING time)", renewed.MaxAge, want)
	}
	if !renewed.Expires.UTC().Equal(absoluteDeadline.Truncate(time.Second).UTC()) {
		t.Errorf("Expires = %v, want the absolute deadline %v", renewed.Expires, absoluteDeadline)
	}

	// Max-Age counts from RECEIPT: a response delayed by 20m leaves the
	// browser-side cookie alive until receipt + Max-Age, which outlives the
	// signed absolute deadline — the documented browser-side artifact.
	deliveryDelay := 20 * time.Minute
	browserSideExpiry := signedAt.Add(deliveryDelay).Add(time.Duration(renewed.MaxAge) * time.Second)
	if !browserSideExpiry.After(absoluteDeadline) {
		t.Fatalf("test setup: browser-side expiry %v does not outlive the signed deadline %v under a delayed delivery", browserSideExpiry, absoluteDeadline)
	}

	// Server-side: the signed absolute deadline is authoritative. One second
	// past it, the cookie the browser still holds is rejected as expired
	// (the confirmed-expiration condition) and never renewed.
	e.clock.Advance(absoluteDeadline.Sub(signedAt) + time.Second)
	res2 := e.getWithSession(t, renewed)
	body2 := readBody(t, res2)
	if res2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET after the absolute deadline with the browser-held cookie = %d, want 401 (the signed deadline is enforced regardless of browser-side Max-Age)", res2.StatusCode)
	}
	if !strings.Contains(body2, "session expired") {
		t.Errorf("401 body = %q, want it to identify the expired condition", body2)
	}
	if c := findCookie(res2, auth.SessionCookieName); c != nil {
		t.Errorf("expired cookie was reissued: %q", c.Value)
	}
}

// TestSessionRenewal_NoIdenticalReissueWhenNoRenewalNeeded verifies the
// clock-skew guard at the handler level: renewal preserves the LATER of the
// incoming idle deadline and now + SessionIdleTTL. When the handler's clock
// runs behind an already-slid deadline (now + idle TTL would be EARLIER than
// the incoming IDE), the request is still authenticated, the deadline is not
// shortened, and NO byte-identical cookie is reissued (no session Set-Cookie).
func TestSessionRenewal_NoIdenticalReissueWhenNoRenewalNeeded(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, _ := e.login(t)

	// A timely request at t0+25m slides the idle deadline to t0+55m.
	e.clock.Advance(25 * time.Minute)
	res := e.getWithSession(t, session)
	renewed := findCookie(res, auth.SessionCookieName)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusOK || renewed == nil {
		t.Fatalf("GET at t0+25m = %d (renewed=%v), want 200 with renewal", res.StatusCode, renewed != nil)
	}
	rp := decodeSessionPayload(t, renewed.Value)
	if want := e.clock.Now().Add(auth.SessionIdleTTL).Unix(); rp.IDE != want {
		t.Fatalf("renewed IDE = %d, want %d", rp.IDE, want)
	}

	// Move the clock five seconds BACKWARDS (a replica whose clock runs
	// behind): now + SessionIdleTTL is earlier than the established IDE. The
	// request must still authenticate, and the response must NOT reissue a
	// byte-identical session cookie.
	e.clock.Advance(-5 * time.Second)
	res2 := e.getWithSession(t, renewed)
	defer drainBody(t, res2)
	if res2.StatusCode != http.StatusOK {
		t.Fatalf("GET with behind clock = %d, want 200 (established idle deadline not shortened)", res2.StatusCode)
	}
	if c := findCookie(res2, auth.SessionCookieName); c != nil {
		t.Errorf("behind-clock request reissued a session cookie although no renewal was necessary: %q", c.Value)
	}
}

// TestSessionRenewal_RenewedCookieAttributes verifies the renewed session
// cookie keeps the secure attributes and that its browser-side expiry does
// not exceed the original absolute deadline (Expires = absolute deadline,
// MaxAge = remaining seconds, never more). The CSRF cookie is NOT reissued
// (the token is unchanged because the session ID is unchanged).
func TestSessionRenewal_RenewedCookieAttributes(t *testing.T) {
	e := newRenewalTestEnv(t)
	t0 := e.clock.Now()
	session, _ := e.login(t)

	e.clock.Advance(15 * time.Minute)
	res := e.getWithSession(t, session)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET at t0+15m = %d, want 200", res.StatusCode)
	}
	cookies := res.Cookies()
	if len(cookies) != 1 {
		t.Fatalf("renewal set %d cookies, want exactly 1 (the session cookie; the CSRF token is unchanged)", len(cookies))
	}
	c := cookies[0]
	if c.Name != auth.SessionCookieName {
		t.Fatalf("renewed cookie name = %q, want %q", c.Name, auth.SessionCookieName)
	}
	if !c.HttpOnly {
		t.Error("renewed session cookie is not HttpOnly")
	}
	if c.SameSite != http.SameSiteStrictMode {
		t.Errorf("renewed cookie SameSite = %v, want Strict", c.SameSite)
	}
	if c.Path != "/" {
		t.Errorf("renewed cookie Path = %q, want /", c.Path)
	}
	if c.Secure != false {
		// The test handler uses CookieSecure=false (plain-HTTP test server).
		t.Errorf("renewed cookie Secure = %v, want false (test config)", c.Secure)
	}
	absoluteDeadline := t0.Add(auth.SessionTTL)
	if !c.Expires.UTC().Equal(absoluteDeadline.Truncate(time.Second).UTC()) {
		t.Errorf("renewed cookie Expires = %v, want the absolute deadline %v", c.Expires, absoluteDeadline)
	}
	wantMaxAge := int(absoluteDeadline.Sub(e.clock.Now()).Seconds())
	if c.MaxAge > wantMaxAge {
		t.Errorf("renewed cookie MaxAge = %d, exceeds remaining absolute lifetime %d", c.MaxAge, wantMaxAge)
	}
	if c.MaxAge <= 0 {
		t.Errorf("renewed cookie MaxAge = %d, want a positive remaining lifetime", c.MaxAge)
	}
}

// TestSessionRenewal_ExpiredRedirectsToLoginWithReason verifies the
// session-expired user experience: a browser navigation with an expired
// session is redirected to /login?reason=expired (the login page explains
// the expiration), and an API request gets a 401 JSON error that identifies
// the expired condition — without exposing any credential material.
func TestSessionRenewal_ExpiredRedirectsToLoginWithReason(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, _ := e.login(t)

	e.clock.Advance(auth.SessionIdleTTL + time.Minute)

	// Browser navigation → redirect to /login?reason=expired.
	res := doRequest(t, http.MethodGet, e.srv.URL+"/", nil, func(req *http.Request) {
		req.AddCookie(session)
		req.Header.Set("Accept", "text/html")
	})
	defer drainBody(t, res)
	if res.StatusCode != http.StatusSeeOther {
		t.Fatalf("browser GET / with expired session = %d, want 303", res.StatusCode)
	}
	if loc := res.Header.Get("Location"); loc != "/login?reason=expired" {
		t.Errorf("expired-session redirect Location = %q, want /login?reason=expired", loc)
	}

	// API request → 401 JSON identifying the expired condition.
	resAPI := e.getWithSession(t, session)
	body := readBody(t, resAPI)
	if resAPI.StatusCode != http.StatusUnauthorized {
		t.Fatalf("API GET with expired session = %d, want 401", resAPI.StatusCode)
	}
	var errBody struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &errBody); err != nil {
		t.Fatalf("parsing API error body %q: %v", body, err)
	}
	if errBody.Error != "session expired" {
		t.Errorf("API error = %q, want %q", errBody.Error, "session expired")
	}
	// The error body must not leak credential material.
	if strings.Contains(strings.ToLower(body), renewalTestPassword) {
		t.Error("API error body leaked the password")
	}
}

// TestSessionRenewal_LogoutClearsAndDoesNotRenew verifies that logout still
// clears both cookies (MaxAge < 0) and that no authenticated request renews a
// session after logout. It also documents the inherent stateless limitation
// examined for this assignment: a request that was already in flight when
// logout was processed can still carry a valid signature and cause its
// response to reissue the session cookie — with no server-side store there
// is nothing to revoke, so the cookie it sets survives until the absolute
// expiry. The server must at least never renew a session on the logout
// request itself.
func TestSessionRenewal_LogoutClearsAndDoesNotRenew(t *testing.T) {
	e := newRenewalTestEnv(t)
	session, csrf := e.login(t)

	// Activity renews the session.
	e.clock.Advance(10 * time.Minute)
	res := e.getWithSession(t, session)
	renewed := findCookie(res, auth.SessionCookieName)
	defer drainBody(t, res)
	if res.StatusCode != http.StatusOK || renewed == nil {
		t.Fatalf("pre-logout GET = %d (renewed=%v), want 200 with renewal", res.StatusCode, renewed != nil)
	}

	// Logout with the renewed cookie and the original CSRF token (the SID —
	// and therefore the token — is unchanged by renewal).
	r := doRequest(t, http.MethodPost, e.srv.URL+"/logout", nil, func(req *http.Request) {
		req.AddCookie(renewed)
		req.AddCookie(&http.Cookie{Name: auth.CSRFCookieName, Value: csrf.Value})
		req.Header.Set(auth.CSRFHeader, csrf.Value)
	})
	defer drainBody(t, r)
	if r.StatusCode != http.StatusSeeOther {
		t.Fatalf("logout = %d, want 303", r.StatusCode)
	}
	cleared := false
	for _, c := range r.Cookies() {
		if c.Name == auth.SessionCookieName {
			if c.MaxAge >= 0 {
				t.Errorf("logout session cookie MaxAge = %d, want negative", c.MaxAge)
			}
			cleared = true
		}
	}
	if !cleared {
		t.Error("logout did not clear the session cookie")
	}

	// The logged-out (cleared) cookie must not authenticate: sending the
	// cleared (empty) value gets 401 and no renewal.
	r2 := doRequest(t, http.MethodGet, e.srv.URL+"/api/diagnostics", nil, func(req *http.Request) {
		req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: ""})
	})
	defer drainBody(t, r2)
	if r2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("request with cleared cookie = %d, want 401", r2.StatusCode)
	}
	if c := findCookie(r2, auth.SessionCookieName); c != nil {
		t.Errorf("request with cleared cookie reissued a session cookie: %q", c.Value)
	}
}
