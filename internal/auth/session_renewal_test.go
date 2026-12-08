package auth

// Unit tests for the sliding session-idle-expiration renewal
// (RenewSession / SetRenewedSessionCookie / provider-level renewal).
//
// Every timestamp is driven by an explicit controlled clock passed to the
// functions under test, so expiry and renewal are deterministic.

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// TestRenewSessionSlidesIdleExpiry verifies the core renewal invariant: the
// reissued cookie preserves the session ID, issuance time, absolute expiry,
// and credential generation, and slides ONLY the idle expiry to
// now + SessionIdleTTL. The renewed cookie validates at a time PAST the
// original idle deadline but before the absolute expiry.
func TestRenewSessionSlidesIdleExpiry(t *testing.T) {
	key := testKey(t)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	cookie, _, err := IssueSession(key, 7, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	p, err := ValidateSession(key, 7, cookie, t0)
	if err != nil {
		t.Fatalf("ValidateSession: %v", err)
	}
	originalIdleDeadline := p.IDE // t0 + SessionIdleTTL

	// Activity at t0 + 20m (within the idle window): renew.
	t1 := t0.Add(20 * time.Minute)
	renewedCookie, err := RenewSession(key, p, t1)
	if err != nil {
		t.Fatalf("RenewSession: %v", err)
	}
	if renewedCookie == cookie {
		t.Fatal("renewed cookie is byte-identical to the original (idle not slid)")
	}
	rp, err := ValidateSession(key, 7, renewedCookie, t1)
	if err != nil {
		t.Fatalf("ValidateSession(renewed): %v", err)
	}
	if rp.SID != p.SID {
		t.Errorf("renewal changed SID: %q != %q", rp.SID, p.SID)
	}
	if rp.IAT != p.IAT {
		t.Errorf("renewal changed IAT: %d != %d", rp.IAT, p.IAT)
	}
	if rp.EXP != p.EXP {
		t.Errorf("renewal changed absolute EXP: %d != %d", rp.EXP, p.EXP)
	}
	if rp.GEN != p.GEN {
		t.Errorf("renewal changed GEN: %d != %d", rp.GEN, p.GEN)
	}
	if want := t1.Add(SessionIdleTTL).Unix(); rp.IDE != want {
		t.Errorf("renewed IDE = %d, want now+SessionIdleTTL = %d", rp.IDE, want)
	}

	// The decisive check: at t0 + 40m — PAST the original idle deadline
	// (t0+30m) — the renewed cookie still validates (its idle expiry is
	// t0+50m). Against an implementation that never renews, this is an
	// ErrSessionExpired: the original defect.
	t2 := t0.Add(40 * time.Minute)
	if t2.Unix() < originalIdleDeadline {
		t.Fatalf("test setup: t0+40m (%d) is not past the original idle deadline (%d)", t2.Unix(), originalIdleDeadline)
	}
	if _, err := ValidateSession(key, 7, renewedCookie, t2); err != nil {
		t.Errorf("ValidateSession(renewed at t0+40m) = %v, want nil (active session survives past the original idle deadline)", err)
	}
	// The UN-renewed original cookie would be idle-expired at t2 (the defect).
	if _, err := ValidateSession(key, 7, cookie, t2); !errors.Is(err, ErrSessionExpired) {
		t.Errorf("ValidateSession(original at t0+40m) = %v, want ErrSessionExpired (the un-renewed idle expiry)", err)
	}
}

// TestRenewSessionCapsAtAbsoluteDeadline verifies that a renewal near the
// absolute expiry caps the slid idle expiry AT the absolute deadline — the
// idle window can never reach beyond it.
func TestRenewSessionCapsAtAbsoluteDeadline(t *testing.T) {
	key := testKey(t)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	cookie, _, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	p, err := ValidateSession(key, 1, cookie, t0)
	if err != nil {
		t.Fatalf("ValidateSession: %v", err)
	}

	// Renew one minute before the absolute deadline: now+SessionIdleTTL
	// would overshoot EXP, so the idle expiry must be capped at EXP.
	nearExpiry := t0.Add(SessionTTL - time.Minute)
	renewedCookie, err := RenewSession(key, p, nearExpiry)
	if err != nil {
		t.Fatalf("RenewSession: %v", err)
	}
	rp, err := ValidateSession(key, 1, renewedCookie, nearExpiry)
	if err != nil {
		t.Fatalf("ValidateSession(capped renewal): %v", err)
	}
	if rp.IDE != rp.EXP {
		t.Errorf("capped IDE = %d, want it capped at EXP = %d", rp.IDE, rp.EXP)
	}
	if rp.IDE > t0.Add(SessionTTL).Unix() {
		t.Errorf("capped IDE = %d exceeds the absolute deadline %d", rp.IDE, t0.Add(SessionTTL).Unix())
	}
}

// TestRenewSessionNeverExtendsAbsoluteExpiry verifies that continuous
// renewal cannot extend the absolute expiry: however often the idle expiry
// is slid, the session still expires exactly at the original absolute
// deadline.
func TestRenewSessionNeverExtendsAbsoluteExpiry(t *testing.T) {
	key := testKey(t)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	deadline := t0.Add(SessionTTL)

	cookie, _, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	p, err := ValidateSession(key, 1, cookie, t0)
	if err != nil {
		t.Fatalf("ValidateSession: %v", err)
	}

	// Renew every 20 minutes until one minute before the deadline; every
	// renewed payload must keep the original EXP.
	current := cookie
	for at := t0.Add(20 * time.Minute); at.Before(deadline); at = at.Add(20 * time.Minute) {
		if _, err := ValidateSession(key, 1, current, at); err != nil {
			t.Fatalf("active session at %v rejected before the deadline: %v", at, err)
		}
		current, err = RenewSession(key, p, at)
		if err != nil {
			t.Fatalf("RenewSession at %v: %v", at, err)
		}
		rp, err := ValidateSession(key, 1, current, at)
		if err != nil {
			t.Fatalf("ValidateSession(renewed at %v): %v", at, err)
		}
		if rp.EXP != deadline.Unix() {
			t.Fatalf("renewal at %v extended EXP to %d, want %d", at, rp.EXP, deadline.Unix())
		}
	}

	// One second past the absolute deadline: expired even though the last
	// renewal slid the idle expiry to (deadline - 1m) + SessionIdleTTL.
	after := deadline.Add(time.Second)
	if _, err := ValidateSession(key, 1, current, after); !errors.Is(err, ErrSessionExpired) {
		t.Errorf("ValidateSession after the absolute deadline = %v, want ErrSessionExpired", err)
	}
}

// TestAuthenticateRenewsOnlyOnSuccess verifies the provider contract: a
// successfully authenticated result carries the renewed cookie (with the
// original absolute deadline as its browser-side expiry); expired, invalid
// (tampered / wrong key), and sessionless results carry NONE.
func TestAuthenticateRenewsOnlyOnSuccess(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cred.json")
	cf, err := GenerateCredential("renewal-pw", 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeFile(path, cf); err != nil {
		t.Fatalf("writeFile: %v", err)
	}
	reloader := NewReloader(path, time.Hour, time.Hour, nil)
	if err := reloader.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer reloader.Shutdown()
	provider := NewProvider(reloader)

	key := cf.SigningKeyHex()
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cookie, _, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	// Success: the renewed cookie is present and bounded by the ORIGINAL
	// absolute deadline.
	res := provider.Authenticate(makeRequestWithCookie(cookie), t0.Add(10*time.Minute))
	if !res.Allowed {
		t.Fatalf("Authenticate(valid) not allowed: %q", res.Message)
	}
	if res.RenewedCookie == "" {
		t.Fatal("Authenticate(valid) returned no renewed cookie (sliding idle expiration missing)")
	}
	if res.RenewedCookie == cookie {
		t.Error("renewed cookie is identical to the original (idle not slid)")
	}
	if want := t0.Add(SessionTTL); !res.CookieExpires.Equal(want) {
		t.Errorf("CookieExpires = %v, want the original absolute deadline %v", res.CookieExpires, want)
	}

	// Expired (idle): distinct condition, no renewal.
	expiredAt := t0.Add(SessionIdleTTL + time.Minute)
	resE := provider.Authenticate(makeRequestWithCookie(cookie), expiredAt)
	if resE.Allowed {
		t.Fatal("Authenticate(idle-expired) allowed, want rejected")
	}
	if resE.Condition != ConditionSessionExpired {
		t.Errorf("expired condition = %q, want %q", resE.Condition, ConditionSessionExpired)
	}
	if resE.Message != "session expired" {
		t.Errorf("expired message = %q, want %q", resE.Message, "session expired")
	}
	if resE.RenewedCookie != "" {
		t.Error("expired session was renewed")
	}

	// Expired (absolute): same.
	resA := provider.Authenticate(makeRequestWithCookie(cookie), t0.Add(SessionTTL+time.Second))
	if resA.Condition != ConditionSessionExpired || resA.RenewedCookie != "" {
		t.Errorf("absolutely-expired: condition=%q renewed=%q, want session_expired and no renewal", resA.Condition, resA.RenewedCookie)
	}

	// Tampered: invalid condition, no renewal (flip a bit in the payload —
	// the same technique as TestValidateSessionTampered, so the tamper is
	// guaranteed to change the value).
	parts := splitCookie(cookie)
	tamperedBytes := []byte(parts[0])
	tamperedBytes[0] ^= 1
	tampered := string(tamperedBytes) + "." + parts[1]
	resT := provider.Authenticate(makeRequestWithCookie(tampered), t0)
	if resT.Allowed || resT.Condition != ConditionUnauthenticated || resT.RenewedCookie != "" {
		t.Errorf("tampered: allowed=%v condition=%q renewed=%q, want rejected unauthenticated with no renewal", resT.Allowed, resT.Condition, resT.RenewedCookie)
	}

	// Wrong signing key (credential from a different file): invalid, no
	// renewal. The credential file is replaced with a new signing key at the
	// SAME generation; the old-key cookie fails signature verification.
	otherKey := testKey(t)
	resK := provider.Authenticate(makeRequestWithCookie(mustSignWith(t, otherKey, 1, t0)), t0)
	if resK.Allowed || resK.RenewedCookie != "" {
		t.Errorf("wrong-key cookie: allowed=%v renewed=%q, want rejected with no renewal", resK.Allowed, resK.RenewedCookie)
	}

	// Sessionless: unauthenticated, no renewal.
	req := newTestReq(http.MethodGet, "/")
	resN := provider.Authenticate(req, t0)
	if resN.Allowed || resN.Condition != ConditionUnauthenticated || resN.RenewedCookie != "" {
		t.Errorf("sessionless: allowed=%v condition=%q renewed=%q, want rejected unauthenticated with no renewal", resN.Allowed, resN.Condition, resN.RenewedCookie)
	}
}

// TestRenewedSessionValidatesOnAnotherReplica verifies stateless
// cross-replica authentication of a RENEWED session: replica A renews the
// cookie; an independent replica B (its own reloader over the same mounted
// credential — the same signing key and generation) validates the renewed
// cookie. No server-side state is shared.
func TestRenewedSessionValidatesOnAnotherReplica(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cred.json")
	cf, err := GenerateCredential("cross-pw", 1000, 3, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeFile(path, cf); err != nil {
		t.Fatalf("writeFile: %v", err)
	}
	relA := NewReloader(path, time.Hour, time.Hour, nil)
	if err := relA.Start(t.Context()); err != nil {
		t.Fatalf("Start(A): %v", err)
	}
	defer relA.Shutdown()
	// Replica B: an independent reloader instance over the SAME file.
	relB := NewReloader(path, time.Hour, time.Hour, nil)
	if err := relB.Start(t.Context()); err != nil {
		t.Fatalf("Start(B): %v", err)
	}
	defer relB.Shutdown()

	provA := NewProvider(relA)
	provB := NewProvider(relB)

	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cookie, _, err := IssueSession(cf.SigningKeyHex(), 3, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	// Replica A authenticates and renews at t0+20m.
	resA := provA.Authenticate(makeRequestWithCookie(cookie), t0.Add(20*time.Minute))
	if !resA.Allowed || resA.RenewedCookie == "" {
		t.Fatalf("replica A: allowed=%v renewed=%q, want allowed with renewal", resA.Allowed, resA.RenewedCookie)
	}

	// At t0+40m — past the ORIGINAL idle deadline — replica B (which never
	// saw the original session) accepts the cookie replica A renewed.
	resB := provB.Authenticate(makeRequestWithCookie(resA.RenewedCookie), t0.Add(40*time.Minute))
	if !resB.Allowed {
		t.Fatalf("replica B rejected the A-renewed cookie at t0+40m: condition=%q message=%q (stateless cross-replica validation failed)", resB.Condition, resB.Message)
	}
	if resB.RenewedCookie == "" {
		t.Error("replica B did not produce its own renewal for the validated request")
	}
}

// TestCSRFTokenValidAfterRenewal verifies the CSRF binding survives
// renewal: the token issued at login (HMAC of the session ID) still
// validates on a request carrying the RENEWED cookie, because renewal
// preserves the session ID. A token from a different session still fails.
func TestCSRFTokenValidAfterRenewal(t *testing.T) {
	key := testKey(t)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	cookie, token, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	p, err := ValidateSession(key, 1, cookie, t0)
	if err != nil {
		t.Fatalf("ValidateSession: %v", err)
	}
	t1 := t0.Add(20 * time.Minute)
	renewed, err := RenewSession(key, p, t1)
	if err != nil {
		t.Fatalf("RenewSession: %v", err)
	}

	// The ORIGINAL token validates against the RENEWED cookie's session
	// (the SID — and therefore the derived token — is unchanged).
	req := newTestReq(http.MethodPost, "/api/messages")
	req.AddCookie(&http.Cookie{Name: SessionCookieName, Value: renewed})
	req.AddCookie(&http.Cookie{Name: CSRFCookieName, Value: token})
	req.Header.Set(CSRFHeader, token)
	if !CheckCSRF(req, key, t1) {
		t.Error("CheckCSRF(original token on renewed session) = false, want true (renewal must preserve the CSRF binding)")
	}

	// A token derived from a DIFFERENT session still fails on the renewed
	// cookie.
	_, otherToken, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession(other): %v", err)
	}
	req2 := newTestReq(http.MethodPost, "/api/messages")
	req2.AddCookie(&http.Cookie{Name: SessionCookieName, Value: renewed})
	req2.AddCookie(&http.Cookie{Name: CSRFCookieName, Value: otherToken})
	req2.Header.Set(CSRFHeader, otherToken)
	if CheckCSRF(req2, key, t1) {
		t.Error("CheckCSRF(other session's token on renewed session) = true, want false (session binding intact)")
	}
}

// TestRotationInvalidatesAndNeverRenews verifies that a credential rotation
// (new generation) invalidates prior sessions and that the invalidation path
// never renews: the old-generation cookie is rejected as invalid (not
// expired) with no renewed cookie, and a fresh session under the new
// generation renews normally.
func TestRotationInvalidatesAndNeverRenews(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cred.json")

	oldCf, err := GenerateCredential("old-pw", 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential(old): %v", err)
	}
	newCf, err := GenerateCredential("new-pw", 1000, 2, nil)
	if err != nil {
		t.Fatalf("GenerateCredential(new): %v", err)
	}
	if err := writeFile(path, oldCf); err != nil {
		t.Fatalf("writeFile(old): %v", err)
	}
	reloader := NewReloader(path, time.Hour, time.Hour, nil)
	if err := reloader.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer reloader.Shutdown()
	provider := NewProvider(reloader)

	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	oldCookie, _, err := IssueSession(oldCf.SigningKeyHex(), 1, t0)
	if err != nil {
		t.Fatalf("IssueSession(old): %v", err)
	}
	// The old session renews normally under generation 1.
	if res := provider.Authenticate(makeRequestWithCookie(oldCookie), t0.Add(10*time.Minute)); !res.Allowed || res.RenewedCookie == "" {
		t.Fatalf("pre-rotation: allowed=%v renewed=%q, want allowed with renewal", res.Allowed, res.RenewedCookie)
	}

	// Rotate to generation 2 and force the reload.
	if err := writeFile(path, newCf); err != nil {
		t.Fatalf("writeFile(new): %v", err)
	}
	reloader.TryReload()

	// The old-generation cookie is rejected as INVALID (rotation
	// invalidation, not expiry) and is NEVER renewed — even while it would
	// still be inside its idle window.
	res := provider.Authenticate(makeRequestWithCookie(oldCookie), t0.Add(10*time.Minute))
	if res.Allowed {
		t.Fatal("old-generation session allowed after rotation, want rejected (no overlap window)")
	}
	if res.Condition != ConditionUnauthenticated {
		t.Errorf("post-rotation condition = %q, want %q (invalid, not expired)", res.Condition, ConditionUnauthenticated)
	}
	if res.RenewedCookie != "" {
		t.Error("rotated-out session was renewed")
	}

	// A fresh session under the new generation renews normally.
	newCookie, _, err := IssueSession(newCf.SigningKeyHex(), 2, t0)
	if err != nil {
		t.Fatalf("IssueSession(new): %v", err)
	}
	resN := provider.Authenticate(makeRequestWithCookie(newCookie), t0.Add(10*time.Minute))
	if !resN.Allowed || resN.RenewedCookie == "" {
		t.Errorf("new-generation session: allowed=%v renewed=%q, want allowed with renewal", resN.Allowed, resN.RenewedCookie)
	}
}

// TestRenewSessionNeverShortensIdleDeadline is the controlled-clock
// regression for the clock-skew defect: renewal on a replica whose clock runs
// BEHIND must not shorten the incoming session's idle deadline. The renewed
// idle expiry is the LATER of the incoming IDE and now + SessionIdleTTL, and
// when no renewal is necessary (the reissued cookie would be byte-identical)
// RenewSession returns an EMPTY value instead of reissuing the same cookie.
func TestRenewSessionNeverShortensIdleDeadline(t *testing.T) {
	key := testKey(t)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	cookie, _, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	p, err := ValidateSession(key, 1, cookie, t0)
	if err != nil {
		t.Fatalf("ValidateSession: %v", err)
	}

	// A timely renewal at t0+25m slides the idle expiry to t0+55m.
	t1 := t0.Add(25 * time.Minute)
	renewed, err := RenewSession(key, p, t1)
	if err != nil {
		t.Fatalf("RenewSession(t1): %v", err)
	}
	if renewed == "" {
		t.Fatal("RenewSession(t1) returned no renewal (idle deadline t0+30m should slide to t1+30m)")
	}
	rp, err := ValidateSession(key, 1, renewed, t1)
	if err != nil {
		t.Fatalf("ValidateSession(renewed at t1): %v", err)
	}
	if want := t1.Add(SessionIdleTTL).Unix(); rp.IDE != want {
		t.Fatalf("renewed IDE = %d, want %d", rp.IDE, want)
	}

	// The defect scenario: a replica whose clock is five seconds BEHIND
	// renews the same cookie at t1-5s. now + SessionIdleTTL = t0+54m55s is
	// EARLIER than the established idle deadline t0+55m — the renewal must
	// not shorten it, and since the reissued cookie would be byte-identical,
	// no renewal is returned at all.
	t2 := t1.Add(-5 * time.Second)
	renewed2, err := RenewSession(key, rp, t2)
	if err != nil {
		t.Fatalf("RenewSession(behind clock): %v", err)
	}
	if renewed2 != "" {
		// If an implementation chooses to reissue anyway, the reissued
		// cookie MUST NOT carry a shortened idle deadline.
		rp2, verr := ValidateSession(key, 1, renewed2, t2)
		if verr != nil {
			t.Fatalf("ValidateSession(behind-clock renewal): %v", verr)
		}
		if rp2.IDE < rp.IDE {
			t.Errorf("behind-clock renewal shortened the idle deadline: %d < %d", rp2.IDE, rp.IDE)
		}
	}

	// The established deadline survives: the session validates right up to
	// t0+55m (five seconds PAST the behind clock's now + SessionIdleTTL) and
	// expires at the established idle deadline — never earlier, never later.
	if _, err := ValidateSession(key, 1, cookie, t1); err != nil {
		t.Errorf("ValidateSession(original at t1) = %v, want nil", err)
	}
	justBefore := t0.Add(55*time.Minute - time.Second)
	if _, err := ValidateSession(key, 1, renewed, justBefore); err != nil {
		t.Errorf("ValidateSession(renewed at t0+55m-1s) = %v, want nil (deadline not shortened)", err)
	}
	justAfter := t0.Add(55 * time.Minute).Add(time.Second)
	if justAfter.Unix() >= t0.Add(SessionTTL).Unix() {
		t.Fatalf("test setup: justAfter (%v) is not before the absolute deadline", justAfter)
	}
	if _, err := ValidateSession(key, 1, renewed, justAfter); !errors.Is(err, ErrSessionExpired) {
		t.Errorf("ValidateSession(renewed at t0+55m+1s) = %v, want ErrSessionExpired at the established idle deadline", err)
	}
}

// TestAuthenticateBehindClockDoesNotShortenOrReissue verifies the same
// clock-skew guarantee at the provider level: when a replica whose clock runs
// behind authenticates a cookie whose established idle deadline already
// covers now + SessionIdleTTL, the request is still allowed, the idle deadline
// is NOT shortened, and NO identical cookie is reissued (RenewedCookie is
// empty and CookieExpires stays zero).
func TestAuthenticateBehindClockDoesNotShortenOrReissue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cred.json")
	cf, err := GenerateCredential("skew-pw", 1000, 1, nil)
	if err != nil {
		t.Fatalf("GenerateCredential: %v", err)
	}
	if err := writeFile(path, cf); err != nil {
		t.Fatalf("writeFile: %v", err)
	}
	reloader := NewReloader(path, time.Hour, time.Hour, nil)
	if err := reloader.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer reloader.Shutdown()
	provider := NewProvider(reloader)

	key := cf.SigningKeyHex()
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cookie, _, err := IssueSession(key, 1, t0)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	// A timely request at t0+25m renews the idle deadline to t0+55m.
	t1 := t0.Add(25 * time.Minute)
	res1 := provider.Authenticate(makeRequestWithCookie(cookie), t1)
	if !res1.Allowed || res1.RenewedCookie == "" {
		t.Fatalf("Authenticate(t1): allowed=%v renewed=%q, want allowed with renewal", res1.Allowed, res1.RenewedCookie)
	}
	rp, err := ValidateSession(key, 1, res1.RenewedCookie, t1)
	if err != nil {
		t.Fatalf("ValidateSession(renewed): %v", err)
	}
	if want := t1.Add(SessionIdleTTL).Unix(); rp.IDE != want {
		t.Fatalf("renewed IDE = %d, want %d", rp.IDE, want)
	}

	// A replica whose clock is five seconds behind authenticates the renewed
	// cookie at t1-5s: now + SessionIdleTTL = t0+54m55s < the established
	// t0+55m deadline. The request must still be allowed, and no identical
	// cookie may be reissued.
	t2 := t1.Add(-5 * time.Second)
	res2 := provider.Authenticate(makeRequestWithCookie(res1.RenewedCookie), t2)
	if !res2.Allowed {
		t.Fatalf("Authenticate(behind clock) = allowed:%v condition:%q message:%q, want allowed (established deadline not yet elapsed)", res2.Allowed, res2.Condition, res2.Message)
	}
	if res2.RenewedCookie != "" {
		rp2, verr := ValidateSession(key, 1, res2.RenewedCookie, t2)
		if verr != nil {
			t.Fatalf("ValidateSession(behind-clock renewal): %v", verr)
		}
		if rp2.IDE < rp.IDE {
			t.Errorf("behind-clock renewal shortened the idle deadline: %d < %d", rp2.IDE, rp.IDE)
		}
		t.Errorf("behind-clock renewal reissued a cookie although no renewal was necessary (RenewedCookie = %q)", res2.RenewedCookie)
	}
	if !res2.CookieExpires.IsZero() {
		t.Errorf("CookieExpires = %v, want zero when RenewedCookie is empty", res2.CookieExpires)
	}
}

// TestSetRenewedSessionCookieAttributes verifies the renewed cookie keeps the
// secure attributes and that its browser-side expiry is the ORIGINAL absolute
// deadline: Expires = absoluteExpiry and MaxAge = the remaining whole
// seconds (never more), so the cookie can never outlive the absolute session
// lifetime.
func TestSetRenewedSessionCookieAttributes(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	absoluteExpiry := now.Add(90 * time.Minute) // mid-session renewal window

	for _, secure := range []bool{true, false} {
		rec := httptest.NewRecorder()
		SetRenewedSessionCookie(rec, "renewed-value", secure, now, absoluteExpiry)
		cookies := rec.Result().Cookies()
		if len(cookies) != 1 {
			t.Fatalf("SetRenewedSessionCookie set %d cookies, want 1 (the CSRF cookie must NOT be reissued)", len(cookies))
		}
		c := cookies[0]
		if c.Name != SessionCookieName {
			t.Errorf("cookie name = %q, want %q", c.Name, SessionCookieName)
		}
		if c.Value != "renewed-value" {
			t.Errorf("cookie value = %q, want %q", c.Value, "renewed-value")
		}
		if !c.HttpOnly {
			t.Error("renewed cookie not HttpOnly")
		}
		if c.Secure != secure {
			t.Errorf("renewed cookie Secure = %v, want %v", c.Secure, secure)
		}
		if c.SameSite != http.SameSiteStrictMode {
			t.Errorf("renewed cookie SameSite = %v, want Strict", c.SameSite)
		}
		if c.Path != "/" {
			t.Errorf("renewed cookie Path = %q, want /", c.Path)
		}
		if !c.Expires.UTC().Equal(absoluteExpiry.UTC()) {
			t.Errorf("renewed cookie Expires = %v, want the absolute deadline %v", c.Expires, absoluteExpiry)
		}
		if want := int(absoluteExpiry.Sub(now).Seconds()); c.MaxAge != want {
			t.Errorf("renewed cookie MaxAge = %d, want %d (remaining whole seconds to the absolute deadline)", c.MaxAge, want)
		}
	}

	// A renewal written AT (or past) the absolute deadline clamps MaxAge to 0
	// and never goes negative.
	rec := httptest.NewRecorder()
	SetRenewedSessionCookie(rec, "v", true, absoluteExpiry, absoluteExpiry)
	if c := rec.Result().Cookies()[0]; c.MaxAge != 0 {
		t.Errorf("MaxAge at the deadline = %d, want 0", c.MaxAge)
	}
	rec2 := httptest.NewRecorder()
	SetRenewedSessionCookie(rec2, "v", true, absoluteExpiry.Add(time.Minute), absoluteExpiry)
	if c := rec2.Result().Cookies()[0]; c.MaxAge != 0 {
		t.Errorf("MaxAge past the deadline = %d, want 0 (clamped, never negative)", c.MaxAge)
	}
}

// mustSignWith issues a session cookie signed with the given key, failing the
// test on error (helper for the wrong-key case).
func mustSignWith(t *testing.T, key []byte, generation int64, now time.Time) string {
	t.Helper()
	cookie, _, err := IssueSession(key, generation, now)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	return cookie
}
