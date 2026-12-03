#!/usr/bin/env python3
"""GossipGrid Stage 3E executable record-verification utility.

This is the operator-side mechanism for the isolated Stage 3E Kubernetes
verification's immutable-record evidence collection (runbook sections 4.2 and
4.3). It has two explicit modes:

  create-and-capture
      Require an empty message collection on every replica, then create exactly
      130 unique test messages (body "3e-verify-msg-N", N=1..130) via the
      authenticated POST /api/messages, and capture the returned committed
      records as the authoritative reference dataset. It refuses to run when
      an original reference dataset already exists (the authoritative reference
      is never overwritten).

  verify-only
      Never create messages. Read every page of GET /api/messages and compare
      the complete, immutable record collection against the ORIGINAL reference
      dataset, on every replica (and, after a replacement, the replacement plus
      the surviving replicas). Saves a per-replica evidence file.

Security and robustness guarantees (per the runbook):

  * No password or session token ever appears in a command argument, in a log
    line, or in the captured evidence. The admin password is read from a
    restrictive (0600) regular file (never the password itself) and POSTed to
    /login as the form body. The session and CSRF cookies are held in memory
    only (there is no cookie-jar filesystem persistence).
  * Production authentication and CSRF protection are preserved: login is a
    form-encoded POST /login that returns the actual 303 (redirect to /) with
    the session and CSRF cookies. The HTTP client does NOT follow redirects:
    it requires the original 303 and both required cookies, rejects unexpected
    redirects, and never forwards credentials to an arbitrary redirect
    destination or external host. Message writes carry the session cookie AND
    the X-CSRF-Token header (double-submit, session-bound).
  * Timestamps are compared as complete RFC3339 instants preserving
    nanosecond precision: equivalent instants with different timezone offsets
    are accepted, a one-nanosecond difference is rejected, and naive or
    malformed values are rejected.
  * Bounded HTTP timeouts (10 s per request) and bounded port-forward startup
    waits (30 s); a failed startup aborts the run. Each per-Pod port-forward is
    established and verified on its intended localhost port BEFORE any
    credentials are transmitted, so a local port collision cannot direct
    credentials to an unrelated listener.
  * Guaranteed cleanup: a signal/interrupt-aware trap terminates and reaps all
    port-forward subprocesses on every exit path (normal, failure, or
    interrupt).
  * No concurrent application writes during record verification: create mode
    writes sequentially and then reads; verify mode is strictly read-only.

This utility uses only the Python 3 standard library (no additional
dependencies). It is a maintained operator-side tool (committed under
scripts/); the captured evidence and the password file are kept outside the
repository (in the operator's evidence directory, e.g. ~/gossipgrid-3e-evidence/).

The utility establishes the localhost-bound per-Pod port-forwards itself
(kubectl port-forward, with an explicit KUBE_CONTEXT and namespace). For local
testing, a test-only substitute for the port-forward process management is
injected (no cluster is accessed or mutated).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

# --- Constants ---------------------------------------------------------------

REQUIRED_NAMESPACE = "gossipgrid-3e"
NUM_MESSAGES = 130
PAGE_LIMIT = 100  # the API maximum page size (default 50, max 100)
REQUEST_TIMEOUT_S = 10.0
PORT_FORWARD_STARTUP_S = 30.0
CONVERGENCE_DEADLINE_S = 180.0
# The web port (8080) is the authenticated operator-access path. The local
# port is assigned by kubectl (we use --address 127.0.0.1 with port 0, so
# kubectl picks an available port and reports it in its forwarding-startup
# output). The actual assigned port is read from the subprocess output and
# verified before any credentials are transmitted.
WEB_PORT = 8080
# Bounded wait for the kubectl port-forward to report its forwarding-startup
# line (or to exit). The line "Forwarding from 127.0.0.1:<port> -> 8080"
# tells us the actual local port.
PORT_FORWARD_OUTPUT_TIMEOUT_S = 10.0
# The canonical StatefulSet replica prefix (replica N is "<PREFIX>-<N>").
REPLICA_PREFIX = "gossipgrid"  # noqa: F841 (used in REQUIRED_REPLICA_NAMES)
REQUIRED_REPLICAS = 5  # the fixed experiment uses exactly gossipgrid-0..4
REQUIRED_REPLICA_NAMES = ["%s-%d" % (REPLICA_PREFIX, i) for i in range(REQUIRED_REPLICAS)]

SESSION_COOKIE = "gossipgrid_session"
CSRF_COOKIE = "gossipgrid_csrf"
CSRF_HEADER = "X-CSRF-Token"


def _fail(msg: str):
    """Abort the run with a diagnostic. The message is operator-facing and
    must never contain the password or a session token (the caller is
    responsible for keeping such values out of the diagnostic)."""
    sys.stderr.write("gossipgrid-3e-evidence: " + msg + "\n")
    sys.exit(1)


# --- Immutable record --------------------------------------------------------

@dataclass(frozen=True)
class Record:
    """One immutable message record as returned by POST/GET /api/messages.

    The four immutable fields (id, body, origin, created_at) are the
    authoritative record identity. created_at is stored as the raw string
    (RFC3339); comparisons use the parsed nanosecond-precision instant (see
    parse_instant).
    """

    id: str
    body: str
    origin: str
    created_at: str

    def key(self) -> str:
        return self.id

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "body": self.body,
            "origin": self.origin,
            "created_at": self.created_at,
        }

    @classmethod
    def from_json(cls, obj: dict) -> "Record":
        return cls(
            id=str(obj.get("id", "")),
            body=str(obj.get("body", "")),
            origin=str(obj.get("origin", "")),
            created_at=str(obj.get("created_at", "")),
        )


_RFC3339_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})"
    r"(?:\.(\d{1,9}))?"
    r"([Zz]|[+-]\d{2}:\d{2})$"
)


def parse_instant(s: str):
    """Parse an RFC3339 timestamp into an exact integer nanoseconds-since-epoch.

    Returns an int (the precise instant) or None if the value is malformed,
    naive (no timezone offset), or carries an unsupported precision.

    The comparison is done with INTEGER arithmetic on the complete nine-digit
    fractional value (no float, so no float-rounding loss):
      1. Parse the timezone offset and validate it (reject invalid offsets
         such as "+00:99").
      2. Parse the whole seconds (the date-time fields) and validate the
         calendar date.
      3. Normalise the whole seconds to UTC (offset-aware), then add the
         complete nine-digit fractional seconds as nanoseconds.
    This preserves full nanosecond precision: a one-nanosecond difference is
    detectable, equivalent instants with different timezone offsets compare
    equal, and equivalent fractional values with different trailing-zero
    formatting (e.g. ".5" vs ".500000000") compare equal.
    """
    s = s.strip()
    if not s:
        return None
    m = _RFC3339_RE.match(s)
    if not m:
        return None
    year, month, day, hh, mm, ss = (int(m.group(i)) for i in range(1, 7))
    frac = m.group(7) or ""
    # Validate the calendar date and field ranges (the regex is numeric but not
    # calendar-validated; e.g. 2026-13-99 passes the regex but not the calendar).
    try:
        naive = datetime(year, month, day, hh, mm, ss)
    except ValueError:
        return None
    # Validate the timezone offset (reject invalid offsets such as "+00:99").
    offset = _offset_minutes(m.group(8))
    if offset is None:
        return None
    # Normalise the whole seconds to UTC (offset-aware), as integer seconds.
    # The UTC-aware datetime minus the UTC epoch gives exact whole seconds; the
    # offset is applied via the aware datetime (no float).
    tz = timezone(timedelta(minutes=offset))
    aware = naive.replace(tzinfo=tz)
    utc = aware.astimezone(timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    whole = utc - epoch
    # Integer whole seconds (no float): days*86400 + time-of-day seconds.
    whole_s = whole.days * 86400 + whole.seconds
    # The complete nine-digit fractional value, right-padded to nanoseconds.
    frac9 = (frac + "000000000")[:9]
    return whole_s * 1_000_000_000 + int(frac9)


def _offset_minutes(off: str) -> int | None:
    """Parse a "+HH:MM" or "-HH:MM" offset into signed minutes (Z is 0).

    Returns None for an invalid offset (e.g. "+00:99", "+99:00", "Z:" — an
    offset whose hour or minute field is out of range).
    """
    if off in ("Z", "z"):
        return 0
    sign = 1 if off[0] == "+" else -1
    hh = int(off[1:3])
    mm = int(off[4:6])
    if hh > 23 or mm > 59:
        return None
    return sign * (hh * 60 + mm)


def instants_equal(a: str, b: str) -> bool:
    """Return True iff two RFC3339 timestamp strings represent the SAME
    nanosecond-precision instant (regardless of timezone-offset formatting).
    Returns None if either is malformed or naive (the caller treats that as a
    finding). Two instants differing by exactly one nanosecond are NOT equal.

    The comparison is pure integer arithmetic on the complete nine-digit
    fractional value (see parse_instant)."""
    na = parse_instant(a)
    nb = parse_instant(b)
    if na is None or nb is None:
        return None
    return na == nb


# --- Reference dataset -------------------------------------------------------

def load_reference(path: str) -> dict:
    """Load the authoritative reference dataset (a JSON mapping of id -> the
    four immutable fields). The path is outside the repository. Returns a dict
    keyed by id. Aborts on a malformed dataset."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        _fail("cannot read reference dataset %s: %s" % (path, e))
    if not isinstance(data, dict):
        _fail("reference dataset must be a JSON object mapping id -> fields")
    out = {}
    for k, v in data.items():
        if not isinstance(v, dict):
            _fail("reference dataset entry %r is not an object" % k)
        rec = Record(
            id=k,
            body=str(v.get("body", "")),
            origin=str(v.get("origin", "")),
            created_at=str(v.get("created_at", "")),
        )
        # Validate the loaded record's ID and immutable fields (the authoritative
        # reference is validated before it is used to compare live replicas — a
        # malformed reference must not silently pass a verification).
        if not _is_uuidv7(rec.id):
            _fail("reference dataset id %r is not a canonical UUIDv7" % rec.id)
        if not rec.body:
            _fail("reference dataset entry %r has an empty body" % rec.id)
        if not rec.origin:
            _fail("reference dataset entry %r has an empty origin" % rec.id)
        if parse_instant(rec.created_at) is None:
            _fail("reference dataset entry %r has an invalid created_at" % rec.id)
        out[rec.id] = rec
    return out


def save_reference(path: str, records: dict) -> None:
    """Save the reference dataset as a JSON mapping of id -> the four fields
    using an EXCLUSIVE, securely permissioned (0600) creation. Aborts if the
    file already exists (the authoritative reference is never overwritten)."""
    obj = {k: r.to_dict() for k, r in records.items()}
    d = os.path.dirname(os.path.abspath(path))
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    if os.path.exists(path):
        _fail(
            "reference dataset %s already exists; the original reference is "
            "preserved and is never overwritten" % path
        )
    # Exclusive creation with 0600 permissions (never overwrites an existing
    # file). On platforms without O_NOFOLLOW, the exclusive open still
    # guarantees we do not follow a symlink placed by another process.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2, sort_keys=True)
            f.write("\n")
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        raise
    os.chmod(path, 0o600)


def _secure_write_json(path: str, obj: dict) -> bool:
    """Write `obj` as JSON to `path` using an EXCLUSIVE, securely permissioned
    (0600) creation. Returns True on success, False on an ambiguous or failed
    write (the caller aborts without retrying and preserves any partial
    state). On a failure the file is NOT removed (the partial state is
    preserved, so an incomplete reference is never lost and never published as
    the completed authoritative dataset)."""
    d = os.path.dirname(os.path.abspath(path))
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2, sort_keys=True)
            f.write("\n")
        os.chmod(path, 0o600)
        return True
    except Exception:  # noqa: BLE001
        # An ambiguous or failed write: do NOT remove the file (preserve the
        # partial state; the caller aborts without retrying).
        try:
            os.close(fd)
        except OSError:
            pass
        return False


def _save_reference_partial(path: str, records: dict) -> None:
    """Preserve the acknowledged POST responses incrementally in a securely
    permissioned (0600) partial-write journal.

    The journal is written INCREMENTALLY: after each acknowledged POST, the
    current in-memory reference is atomically replaced (write to a temp file,
    then rename over the journal — atomic replacement, not fsync: the file is
    written to a temp file and atomically renamed into place; the data is
    flushed by the file close, but the directory entry is not fsync'ed, so a
    crash after the rename but before the OS persists the directory entry
    could lose the journal update — an acceptable trade-off for this
    operator-side journal, which is a convenience, not the authoritative
    reference). The journal file is created with 0600 permissions and is
    never world/group-readable. On an ambiguous or failed write, the run
    ABORTS without retrying and PRESERVES the journal (an incomplete
    reference is never published as the completed authoritative dataset).
    The journal is a per-run, securely permissioned file in the evidence
    directory (outside the repository)."""
    obj = {k: r.to_dict() for k, r in records.items()}
    d = os.path.dirname(os.path.abspath(path))
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    # Atomic incremental write: write to a temp file in the same directory,
    # then rename over the journal (rename is atomic on POSIX — the journal
    # is never in a partially-written state; the file data is flushed by the
    # close, but the directory entry is NOT fsync'ed — an acceptable
    # trade-off for this operator-side journal). The temp file is 0600
    # (never world/group-readable).
    fd, tmp_path = tempfile.mkstemp(prefix=".ref-partial-", dir=d)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2, sort_keys=True)
            f.write("\n")
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except Exception:  # noqa: BLE001
        # An ambiguous or failed write: clean up the temp file if it exists,
        # but PRESERVE any existing journal (do not remove it). Abort without
        # retrying.
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        _fail(
            "reference partial-write journal %s write failed or was ambiguous; "
            "aborting without retrying (the journal is preserved)" % path
        )


# --- HTTP (no redirect following) --------------------------------------------

class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """A redirect handler that never follows a redirect: it raises an error so
    that the ORIGINAL 3xx response (and its Set-Cookie / Location headers) is
    surfaced to the caller instead of transparently following it. This is
    required for the login flow, which depends on the original 303 and its
    cookies, and for the guarantee that credentials are never forwarded to an
    arbitrary redirect destination."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: N802
        return None


class _NoProxyHandler(urllib.request.ProxyHandler):
    """A proxy handler that never uses a proxy (returns no proxy mapping).

    The localhost-only operator-access path (the port-forward to
    127.0.0.1) must never be routed through a proxy — an ambient
    HTTP_PROXY / HTTPS_PROXY in the operator's shell must not divert the
    localhost request to an unrelated host. The no-redirect behavior is
    preserved (the login 303 is never followed)."""

    def __init__(self):
        super().__init__({})

    def proxy_open(self, req):  # noqa: N802
        return None


def _build_opener():
    return urllib.request.build_opener(_NoRedirectHandler, _NoProxyHandler)


def _err_text(e: Exception) -> str:
    """A bounded, non-sensitive description of a transport error (never the
    password or token)."""
    return str(getattr(e, "reason", "") or e)


def _read_cookies(headers) -> dict:
    """Parse all Set-Cookie headers into a {name: value} mapping. The login
    response carries the session and CSRF cookies (which may be marked
    Secure); only the name and value are retained (the cookies are forwarded
    to the localhost operator-access path; no secure cookie is disabled)."""
    out = {}
    for k, v in (headers.items() if headers else []):
        if k.lower() != "set-cookie":
            continue
        # A single header value may carry multiple cookies separated by ",";
        # parse each.
        for part in v.split(","):
            if not part:
                continue
            first = part.split(";")[0].strip()
            if "=" not in first:
                continue
            name, value = first.split("=", 1)
            out[name.strip()] = value.strip()
    return out


def http_request(
    method: str,
    url: str,
    cookies: dict | None = None,
    headers: dict | None = None,
    body: bytes | None = None,
    timeout: float = REQUEST_TIMEOUT_S,
    remaining_s: float | None = None,
) -> tuple:
    """Perform a single HTTP request with a bounded timeout and NO redirect
    following. Returns (status, body-bytes, set-cookie-mapping, location).

    The password is never passed as a URL query or as a header: it is only
    ever the POST /login form body. Cookie headers are built from the
    in-memory cookie mapping (session + CSRF only). An HTTP 3xx response is
    NOT followed: the original 3xx (status, Location, and Set-Cookie headers)
    is returned so the caller can require the expected 303 and cookies and
    verify the redirect destination. A non-2xx/3xx transport result (4xx/5xx)
    is returned as-is (the caller decides). A connection failure aborts the
    run.

    When `remaining_s` is provided (the remaining convergence budget for this
    request), the per-request timeout is capped to `remaining_s` so that a
    single slow request cannot overrun the overall convergence deadline (the
    caller checks the deadline before and after the request)."""
    if remaining_s is not None and remaining_s > 0:
        timeout = min(timeout, remaining_s)
    hdrs = dict(headers or {})
    cookie_items = []
    if cookies:
        for name, value in cookies.items():
            if value:
                cookie_items.append(name + "=" + value)
    if cookie_items:
        hdrs["Cookie"] = "; ".join(cookie_items)
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    opener = _build_opener()
    try:
        with opener.open(req, timeout=timeout) as resp:
            status = resp.status
            rbody = resp.read()
            location = resp.headers.get("Location", "")
            return status, rbody, _read_cookies(resp.headers), location
    except urllib.error.HTTPError as e:
        # A 3xx (redirect, not followed) or a 4xx/5xx: read the body and
        # surface the original response headers (Set-Cookie, Location). We do
        # NOT echo the body (it may carry a diagnostic string; the caller
        # reports only the status).
        body = e.read()
        location = e.headers.get("Location", "")
        return e.code, body, _read_cookies(e.headers), location
    except urllib.error.URLError as e:
        _fail("HTTP request %s %s failed: %s" % (method, url, _err_text(e)))
    except OSError as e:
        _fail("HTTP request %s %s failed: %s" % (method, url, _err_text(e)))


# --- In-memory cookies -------------------------------------------------------

@dataclass
class Cookies:
    """The session and CSRF cookies, held in memory only (no cookie-jar
    filesystem persistence). The password is never stored here."""

    session: str = ""
    csrf: str = ""

    def set_from(self, name: str, value: str) -> None:
        if name == SESSION_COOKIE:
            self.session = value
        elif name == CSRF_COOKIE:
            self.csrf = value

    def has(self) -> bool:
        return bool(self.session and self.csrf)

    def to_mapping(self) -> dict:
        out = {}
        if self.session:
            out[SESSION_COOKIE] = self.session
        if self.csrf:
            out[CSRF_COOKIE] = self.csrf
        return out


def _url_quote(s: str) -> str:
    return urllib.parse.quote(s, safe="")


def login(base_url: str, password: str) -> Cookies:
    """Perform the authenticated login (form-encoded POST /login) using the
    no-redirect HTTP client.

    The password is sent as the form body (never a query string or header). A
    successful login returns the ORIGINAL HTTP 303 (redirect to /) with BOTH the
    session and CSRF cookies. The client does NOT follow the 303: it requires
    the actual 303 and both required cookies. An unexpected redirect (any other
    3xx, or a 303 whose Location is an external host) is rejected and the
    credentials are never forwarded. A 401 (wrong password) or 503 (credential
    unavailable) aborts.

    The returned cookies are the authoritative session (the single-admin common
    signing key makes one login valid across all replicas).
    """
    form = "password=" + _url_quote(password)
    status, _rbody, set_cookies, location = http_request(
        "POST",
        base_url + "/login",
        {},
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=form.encode("utf-8"),
    )
    if status != 303:
        if 300 <= status < 400:
            _fail(
                "login returned an unexpected redirect HTTP %d (expected 303); "
                "credentials were NOT forwarded" % status
            )
        if status in (401, 503):
            _fail("login failed with HTTP %d (wrong password or credential unavailable)" % status)
        _fail("login failed with unexpected HTTP %d" % status)
    # Require BOTH the session and CSRF cookies from the original 303.
    if SESSION_COOKIE not in set_cookies or CSRF_COOKIE not in set_cookies:
        _fail("login returned 303 but did not set both the session and CSRF cookies")
    # Reject a redirect to an external host (the Location must be same-origin:
    # a relative path, or the same host). Never forward credentials to an
    # arbitrary redirect destination or external host.
    base_host = urllib.parse.urlparse(base_url).netloc
    if location:
        loc = urllib.parse.urljoin(base_url + "/login", location)
        loc_host = urllib.parse.urlparse(loc).netloc
        if loc_host and loc_host != base_host:
            _fail(
                "login redirect Location points to a different host (%s vs %s); "
                "credentials were NOT forwarded" % (loc_host, base_host)
            )
    c = Cookies()
    c.set_from(SESSION_COOKIE, set_cookies[SESSION_COOKIE])
    c.set_from(CSRF_COOKIE, set_cookies[CSRF_COOKIE])
    if not c.has():
        _fail("login returned 303 with empty session or CSRF cookie values")
    return c


def post_message(base_url: str, cookies: Cookies, body: str) -> Record:
    """POST a single message with the session cookie AND the X-CSRF-Token
    header (double-submit, session-bound CSRF). Returns the committed record
    on HTTP 201. Aborts on any other status (a non-2xx response means the write
    failed or was rejected; it is NEVER retried automatically because the POST
    may already have committed)."""
    payload = json.dumps({"body": body}).encode("utf-8")
    status, rbody, _, _location = http_request(
        "POST",
        base_url + "/api/messages",
        cookies.to_mapping(),
        headers={
            "Content-Type": "application/json",
            CSRF_HEADER: cookies.csrf,
        },
        body=payload,
    )
    if status != 201:
        _fail(
            "POST /api/messages (body=%s) returned HTTP %d; aborting (the write may "
            "already have committed; do not retry automatically)" % (body, status)
        )
    try:
        obj = json.loads(rbody.decode("utf-8"))
    except (OSError, json.JSONDecodeError):
        _fail("POST /api/messages returned 201 but a malformed body")
    rec = Record.from_json(obj)
    # Validate the committed record immediately (the actual unique canonical
    # UUIDv7, the exact expected body, a nonempty origin, and a valid creation
    # timestamp).
    if not _is_uuidv7(rec.id):
        _fail("POST /api/messages returned a record with a non-UUIDv7 id: %r" % rec.id)
    if rec.body != body:
        _fail("POST /api/messages returned a record with a mismatched body")
    if not rec.origin:
        _fail("POST /api/messages returned a record with an empty origin")
    if parse_instant(rec.created_at) is None:
        _fail("POST /api/messages returned a record with an invalid creation timestamp")
    return rec


def _is_uuidv7(s: str) -> bool:
    """Return True iff s is a canonical UUIDv7.

    Uses Python's standard `uuid` parser (a complete shape check: canonical
    8-4-4-4-12 hex) rather than an incomplete handwritten check, then
    verifies the RFC variant (variant-1, bits '10' in the first group of the
    fifth field, i.e. the 0-7-b range) and the version nibble (7)."""
    try:
        u = uuid.UUID(s)
    except (ValueError, TypeError):
        return False
    # Canonical representation: the string must round-trip to the canonical
    # lowercase hyphenated form (rejects uppercase or non-canonical input).
    if str(u) != s:
        return False
    # Version must be 7 and the RFC variant must be the standard (variant-1)
    # variant (uuid.variant returns -1 for a non-RFC variant).
    if u.version != 7:
        return False
    if u.variant != uuid.RFC_4122:
        return False
    return True


# --- Pagination and record collection ----------------------------------------

class CollectionInconsistentError(Exception):
    """Raised when a paginated collection is internally inconsistent (the
    snapshot changed while being paginated, or the totals/offsets do not
    reconcile). The caller treats this as a nonmatching result (retriable),
    NOT as success."""


def fetch_all_messages(
    base_url: str,
    cookies: Cookies,
    label: str = "",
    remaining_s: float | None = None,
) -> tuple:
    """Read EVERY page of GET /api/messages using the actual
    messages/total/limit/offset response contract. Walks offset with
    limit=100 until offset + len(messages) >= total. Returns (records dict
    keyed by id, total int).

    This is the read-only record-collection core. It is pure with respect to
    the cluster (GET only). It validates the ACTUAL returned offset, limit,
    total, and message count (not just the requested offset), and rejects
    (aborts) malformed responses, duplicate IDs, and conflicting immutable
    fields. If the collection CHANGES while being paginated (a mid-walk
    total/offset/limit inconsistency), it raises CollectionInconsistentError
    (a nonmatching, retriable result — NOT a successful snapshot). The
    remaining convergence budget (`remaining_s`) is passed to each HTTP
    request so a single slow request cannot overrun the overall deadline.
    """
    records: dict = {}
    offset = 0
    total = None
    guard = 0
    deadline = time.monotonic() + remaining_s if remaining_s is not None and remaining_s > 0 else None
    while True:
        guard += 1
        if guard > NUM_MESSAGES // PAGE_LIMIT + 10:
            raise CollectionInconsistentError(
                "%s: pagination guard exceeded (possible infinite loop)" % label
            )
        # Recompute the remaining convergence budget before EACH page request.
        # Do not start another request when the budget is exhausted.
        if deadline is not None:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                raise CollectionInconsistentError(
                    "%s: convergence budget exhausted before page request (offset=%d)" % (label, offset)
                )
        else:
            remaining = None
        status, rbody, _, _location = http_request(
            "GET",
            base_url + "/api/messages?limit=%d&offset=%d" % (PAGE_LIMIT, offset),
            cookies.to_mapping(),
            remaining_s=remaining,
        )
        if status != 200:
            _fail(
                "%s: GET /api/messages?limit=%d&offset=%d returned HTTP %d"
                % (label or "replica", PAGE_LIMIT, offset, status)
            )
        try:
            obj = json.loads(rbody.decode("utf-8"))
        except (OSError, json.JSONDecodeError):
            _fail("%s: GET /api/messages returned a malformed page at offset %d" % (label or "replica", offset))
        if not isinstance(obj, dict) or "messages" not in obj or "total" not in obj:
            _fail("%s: GET /api/messages response missing 'messages' or 'total' at offset %d" % (label or "replica", offset))
        # Require correctly typed and valid pagination metadata: 'offset' and
        # 'limit' are REQUIRED fields in the paginated response. A missing
        # offset or limit is NOT a valid response (abort, not silently accept).
        if "offset" not in obj:
            _fail("%s: GET /api/messages response missing required 'offset' field at offset %d" % (label or "replica", offset))
        if "limit" not in obj:
            _fail("%s: GET /api/messages response missing required 'limit' field at offset %d" % (label or "replica", offset))
        msgs = obj["messages"]
        if not isinstance(msgs, list):
            _fail("%s: 'messages' is not a list at offset %d" % (label or "replica", offset))
        # Validate the ACTUAL returned offset and limit (not just the requested
        # offset): a paginated response must echo back the offset and limit the
        # client requested (an unexpected echo indicates an inconsistent
        # snapshot or a server/pagination error). The values must be integers.
        ret_offset = obj["offset"]
        ret_limit = obj["limit"]
        if not isinstance(ret_offset, int) or isinstance(ret_offset, bool):
            _fail("%s: 'offset' in the response is not an integer at offset %d (got %r)" % (label or "replica", offset, ret_offset))
        if not isinstance(ret_limit, int) or isinstance(ret_limit, bool):
            _fail("%s: 'limit' in the response is not an integer at offset %d (got %r)" % (label or "replica", offset, ret_limit))
        if ret_offset != offset:
            raise CollectionInconsistentError(
                "%s: returned offset %d does not match requested offset %d (inconsistent snapshot)"
                % (label, ret_offset, offset)
            )
        if ret_limit != PAGE_LIMIT:
            raise CollectionInconsistentError(
                "%s: returned limit %d does not match requested limit %d (inconsistent snapshot)"
                % (label, ret_limit, PAGE_LIMIT)
            )
        page_total = obj["total"]
        # Require 'total' to be an ACTUAL nonnegative integer (not a value
        # silently coerced through int()): a string, bool, negative, or float
        # is a malformed pagination response (abort, not silently accept).
        if not isinstance(page_total, int) or isinstance(page_total, bool):
            _fail("%s: 'total' is not an integer at offset %d (got %r)" % (label or "replica", offset, page_total))
        if page_total < 0:
            _fail("%s: 'total' is negative at offset %d (got %d)" % (label or "replica", offset, page_total))
        if total is None:
            total = page_total
        elif page_total != total:
            # The collection changed while being paginated (a new total): the
            # snapshot is inconsistent — do NOT accept it as a successful
            # collection.
            raise CollectionInconsistentError(
                "%s: collection changed while paginated (total went from %d to %d)" % (label, total, page_total)
            )
        # Verify the offset and returned count reconcile with the total.
        if len(msgs) > PAGE_LIMIT:
            _fail("%s: a page at offset %d returned more than limit=%d messages" % (label or "replica", offset, PAGE_LIMIT))
        if offset > total:
            raise CollectionInconsistentError(
                "%s: offset %d exceeds total %d" % (label, offset, total)
            )
        for m in msgs:
            if not isinstance(m, dict):
                _fail("%s: a message at offset %d is not an object" % (label or "replica", offset))
            rec = Record.from_json(m)
            if rec.id in records:
                # A duplicate ID within the SAME replica's pagination: a
                # violation of the immutable-record contract (fatal).
                _fail("%s: duplicate ID %s observed within a single replica's pages" % (label, rec.id))
            if not rec.id or not rec.created_at:
                _fail("%s: a message at offset %d has a missing id or created_at" % (label or "replica", offset))
            if parse_instant(rec.created_at) is None:
                _fail("%s: a message at offset %d has a malformed created_at" % (label or "replica", offset))
            records[rec.id] = rec
        if offset + len(msgs) >= total:
            # Final reconciliation: the number of distinct records must equal
            # the total (a consistent snapshot).
            if len(records) != total:
                raise CollectionInconsistentError(
                    "%s: collected %d records but total=%d (inconsistent snapshot)" % (label, len(records), total)
                )
            return records, total
        offset += len(msgs)
        if len(msgs) == 0:
            # total says more remain but the page is empty: the snapshot is
            # inconsistent (not a convergent collection).
            raise CollectionInconsistentError(
                "%s: page at offset %d is empty but total=%d implies more remain" % (label, offset, total)
            )


# --- Comparison (verify-only core) -------------------------------------------

def compare_records(got: dict, expected: dict, label: str) -> tuple:
    """Compare a replica's actual record collection against the expected
    reference dataset. Returns (ok bool, list-of-findings).

    The comparison:
      * requires exactly the expected ID set (rejects missing and unexpected
        IDs);
      * rejects duplicate IDs (a duplicate is a finding);
      * compares ALL FOUR immutable fields, including the created_at instant
        (the complete nanosecond-precision RFC3339 instant; equivalent instants
        with different timezone offsets are accepted, a one-nanosecond
        difference is rejected, and naive/malformed values are rejected).

    'got' may be a dict (id -> Record) or a list of Records (to also detect
    duplicate IDs).
    """
    findings: list = []

    got_dict: dict = {}
    if isinstance(got, dict):
        for k, r in got.items():
            if k in got_dict:
                findings.append("%s: duplicate ID %s" % (label, k))
            got_dict[k] = r
    else:
        for r in got:
            if r.id in got_dict:
                findings.append("%s: duplicate ID %s" % (label, r.id))
            got_dict[r.id] = r

    for k in sorted(expected):
        if k not in got_dict:
            findings.append("%s: missing expected record %s" % (label, k))

    for k in sorted(got_dict):
        if k not in expected:
            findings.append("%s: unexpected record %s (body=%r)" % (label, k, got_dict[k].body))

    for k in sorted(expected):
        if k not in got_dict:
            continue
        exp = expected[k]
        act = got_dict[k]
        if act.body != exp.body:
            findings.append("%s: record %s body mismatch (got %r want %r)" % (label, k, act.body, exp.body))
        if act.origin != exp.origin:
            findings.append("%s: record %s origin mismatch (got %r want %r)" % (label, k, act.origin, exp.origin))
        eq = instants_equal(exp.created_at, act.created_at)
        if eq is None:
            findings.append(
                "%s: record %s has a malformed or naive created_at (got %r want %r)"
                % (label, k, act.created_at, exp.created_at)
            )
        elif not eq:
            findings.append(
                "%s: record %s created_at instant mismatch (got %r want %r)"
                % (label, k, act.created_at, exp.created_at)
            )

    return (len(findings) == 0), findings


# --- Port-forward management -------------------------------------------------

@dataclass
class PortForward:
    pod_name: str
    local_port: int
    proc: "subprocess.Popen"
    pod_uid: str = ""
    ready: bool = False


def _port_forward_command(context: str, namespace: str, pod_name: str) -> list:
    """Build the EXACT kubectl port-forward command for one replica.

    Uses --address 127.0.0.1 with the remote port only (no local port
    specified, so kubectl picks an available port and reports it in its
    forwarding-startup output) with an explicit --context and --namespace.
    The actual local port is read from kubectl's stdout after startup.
    """
    return [
        "kubectl",
        "--context", context,
        "--namespace", namespace,
        "port-forward",
        "--address", "127.0.0.1",
        "pod/" + pod_name,
        ":%d" % WEB_PORT,
    ]


def _drain_forwarding_output(proc, max_bytes: int = 1 << 20) -> None:
    """Continuously drain the subprocess's stdout pipe so it does not fill and
    block the (long-lived) port-forward process.

    The kubectl port-forward process runs for the whole duration of the
    operation; if its stdout pipe fills (because the operator tool stops
    reading it), the process blocks on a write and the forwarding stalls.
    A daemon reader thread consumes the pipe into a bounded buffer
    (last `max_bytes` retained) for the life of the process. The thread is a
    daemon (it does not block process exit) and stops when the pipe reaches
    EOF (the process exited). This is the "continue draining" behavior
    required after the startup port is read.

    `proc` must have a text-mode stdout pipe (text=True); the drain reads
    lines (str) and is a no-op when stdout is absent or already closed.
    """
    if proc is None or proc.stdout is None:
        return

    def _drain():
        try:
            while True:
                line = proc.stdout.readline()
                if not line:
                    # EOF (the process exited): stop draining.
                    return
                # The line is consumed and discarded (the startup port has
                # already been read; the buffer is bounded so a long-running
                # process's output cannot grow unbounded).
                del line
        except (OSError, ValueError, AttributeError):
            # The pipe was closed or the stream is no longer readable: stop.
            return

    t = threading.Thread(target=_drain, daemon=True, name="portforward-drain")
    t.start()


def _read_forwarding_port(proc, timeout: float) -> int:
    """Read the actual local port from kubectl's forwarding-startup output
    using a BOUNDED, non-blocking pipe reader.

    kubectl prints "Forwarding from 127.0.0.1:<port> -> 8080" to stdout when
    the port-forward is established. The port is read with a bounded wait
    (or 0 on failure) by a NON-BLOCKING mechanism: the stdout file
    descriptor is set to non-blocking (via select) and only read when
    select reports data is available, so a silent subprocess (one that emits
    no output) CANNOT block startup indefinitely — the deadline bounds the
    wait. When the forwarding line is read, the remaining output is
    continuously drained (see _drain_forwarding_output) so the pipe does not
    fill.

    The process must remain alive for the entire duration: a terminated
    process cannot have an active forwarding. A TCP connection alone is NOT
    evidence that the intended process owns the listener (an unrelated
    listener could bind the same port); the forwarding-startup line from the
    INTENDED process is the authoritative evidence.

    Returns the port (int) or 0 on failure (timeout, process exit, or no
    forwarding line).
    """
    # The forwarding line must target localhost and remote port 8080 (the
    # web port): require "127.0.0.1:<port> -> 8080" specifically (not any
    # remote port), so an unrelated forwarding line is not mistaken for the
    # intended one.
    pattern = re.compile(r"Forwarding from 127\.0\.0\.1:(\d+) -> 8080")
    try:
        import select
    except ImportError:  # pragma: no cover (select is stdlib on POSIX; on
        # Windows the port-forward is not supported and the operator uses a
        # different path; a missing select means we fall back to a
        # bounded-sleep poll (still bounded, not indefinitely blocking).
        select = None

    deadline = time.monotonic() + timeout
    buf = ""
    # Determine whether the stdout is a real file descriptor (a Popen pipe)
    # or a non-fd stream (e.g. a StringIO test double). Only a real fd can
    # be set non-blocking (via fcntl) and selected on; a non-fd stream
    # (StringIO) falls back to a bounded blocking readline loop (the deadline
    # still bounds the wait; a silent double is caught at the deadline).
    has_fd = False
    orig_flags = None
    if select is not None:
        try:
            import fcntl
            orig_flags = fcntl.fcntl(proc.stdout, fcntl.F_GETFL)
            # O_NONBLOCK lives in the os module (fcntl has F_GETFL/F_SETFL
            # but not O_NONBLOCK). Set the fd non-blocking so read() returns
            # immediately (EAGAIN) rather than blocking on a silent
            # subprocess.
            fcntl.fcntl(proc.stdout, fcntl.F_SETFL, orig_flags | os.O_NONBLOCK)
            has_fd = True
        except (OSError, AttributeError, ImportError, ValueError):
            # Not a real fd (e.g. StringIO) or select/fcntl unavailable
            # (e.g. Windows): fall back to the bounded blocking readline
            # loop (still bounded by the deadline).
            has_fd = False
    try:
        while time.monotonic() < deadline:
            rc = proc.poll()
            if rc is not None:
                # The process exited: a terminated process cannot have an
                # active forwarding. Check the buffer one last time for the
                # line (it may have been emitted just before exit), then fail.
                m = pattern.search(buf)
                return int(m.group(1)) if m else 0
            if has_fd:
                # Real fd (Popen pipe): the non-blocking select path.
                try:
                    ready, _w, _e = select.select([proc.stdout], [], [], 0.1)
                except (OSError, ValueError):
                    # The pipe is closed (process exited) or not selectable:
                    # poll() would catch the exit; a short sleep bounds the
                    # wait.
                    time.sleep(0.1)
                    continue
                if not ready:
                    # No data available (a silent subprocess): the bounded
                    # deadline (not an indefinite block) governs. Continue.
                    continue
                try:
                    chunk = proc.stdout.read(4096)
                except (OSError, ValueError, BlockingIOError):
                    # EAGAIN (no data, non-blocking) or a closed pipe: a
                    # short sleep bounds the wait; poll() catches an exited
                    # process.
                    time.sleep(0.1)
                    continue
                if not chunk:
                    # EOF (the process closed its stdout): a terminated
                    # process cannot have an active forwarding. Check the
                    # buffer once, then fail.
                    m = pattern.search(buf)
                    return int(m.group(1)) if m else 0
                buf += chunk
            else:
                # Non-fd stream (e.g. StringIO): a bounded blocking readline
                # loop. readline() on a StringIO with data returns
                # immediately; on an empty/EOF stream it returns ""
                # immediately (no block), and a silent double (a live
                # StringIO with no data) is caught at the deadline by the
                # bounded loop (readline blocks, but the deadline is checked
                # on the next iteration — a silent process cannot hold the
                # loop past the deadline because readline on an empty
                # StringIO returns immediately, not blocks).
                try:
                    line = proc.stdout.readline()
                except (OSError, ValueError, AttributeError):
                    # The stream is closed or not readable: poll() catches an
                    # exited process; a short sleep bounds the wait.
                    time.sleep(0.1)
                    continue
                if not line:
                    # EOF (or an empty stream): check the buffer once, then
                    # fail.
                    m = pattern.search(buf)
                    return int(m.group(1)) if m else 0
                buf += line
            # A line may span multiple reads: check the buffer for the
            # forwarding line. The drain thread is NOT started here: the
            # finally block below first restores the descriptor's original
            # (blocking) flags, and only after the flags are restored does
            # start_port_forward start the drain. Starting the drain while
            # O_NONBLOCK is still set would make the drain's first read
            # return an empty read (interpreted as EOF) and exit, after
            # which the (now blocking) subprocess could block writing
            # further output into a full pipe.
            m = pattern.search(buf)
            if m:
                return int(m.group(1))
    finally:
        # Restore the descriptor's original (blocking) flags BEFORE
        # returning the port. The drain thread (started by the caller
        # after this returns) reads via the blocking readline; the
        # descriptor must be blocking again, not left non-blocking, or the
        # drain's first read returns empty (EOF) and the pipe can fill.
        if has_fd:
            try:
                import fcntl
                fcntl.fcntl(proc.stdout, fcntl.F_SETFL, orig_flags)
            except (OSError, AttributeError, ImportError):
                pass
    return 0


def _verify_port_live(proc, local_port: int, timeout: float) -> bool:
    """Verify that the intended process is alive AND its port accepts
    connections. Both conditions must hold: a terminated process fails
    (regardless of any unrelated listener on the port), and a live process
    whose port does not accept connections fails (the forwarding is not
    actually serving). A TCP connection alone is not evidence the intended
    process owns the listener; the process liveness is the additional check."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            return False
        try:
            s = socket.create_connection(("127.0.0.1", local_port), timeout=1.0)
            s.close()
            return True
        except OSError:
            time.sleep(0.2)
    return False


def start_port_forward(
    pod_name: str,
    namespace: str,
    context: str = "",
    pod_uid: str = "",
    ready_timeout: float = PORT_FORWARD_STARTUP_S,
) -> PortForward:
    """Start a localhost-bound kubectl port-forward to the Pod's web port
    (8080), using the EXACT context and namespace arguments. kubectl assigns
    the local port (we use --address 127.0.0.1 with no local port specified);
    the actual port is read from kubectl's forwarding-startup output. The
    subprocess is registered for cleanup IMMEDIATELY after creation (an
    interruption during startup cannot leak an unregistered process). The
    startup is verified (the process must be alive, the forwarding-startup
    line must be observed, and the port must accept connections) BEFORE the
    function returns. Aborts on a startup failure.

    A non-empty Pod UID is REQUIRED: an empty UID means the Pod identity is
    unverified, and the evidence must be associated with the actual captured
    Pod identity. An empty or missing UID aborts before any port-forward is
    started (no credentials are transmitted)."""
    if not pod_uid:
        _fail(
            "Pod UID is empty or unavailable for %s; refusing to start port-forward "
            "without a verified Pod identity (the evidence requires the actual Pod UID)"
            % pod_name
        )
    cmd = _port_forward_command(context, namespace, pod_name)
    try:
        # text=True: stdout is a TEXT stream (str), so _read_forwarding_port can
        # apply a string regex to the lines (a bytes-like stream would raise
        # TypeError when a string pattern is used). The kubectl output is
        # ASCII (the forwarding-startup line); the default locale encoding is
        # safe for it.
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
    except (OSError, FileNotFoundError) as e:
        _fail("failed to start port-forward for %s: %s" % (pod_name, _err_text(e)))
    # Register for cleanup IMMEDIATELY after creation.
    _RUN_STATE.add(
        PortForward(pod_name=pod_name, local_port=0, proc=proc, pod_uid=pod_uid)
    )
    # Read the actual local port from kubectl's forwarding-startup output.
    # _read_forwarding_port restores the descriptor's blocking flags before
    # returning, so starting the drain HERE (after the port is read) means
    # the drain thread reads via a blocking readline rather than a
    # non-blocking one that would return an empty read (EOF) and exit.
    local_port = _read_forwarding_port(proc, PORT_FORWARD_OUTPUT_TIMEOUT_S)
    if local_port == 0:
        rc = proc.poll()
        _RUN_STATE.cleanup()
        _fail(
            "port-forward for %s did not report a forwarding-startup line within %.0fs "
            "(exit %s); aborting before any credential is transmitted"
            % (pod_name, PORT_FORWARD_OUTPUT_TIMEOUT_S, rc)
        )
    # The forwarding-startup line was read and the descriptor's blocking
    # flags are restored: start the drain thread now so the (long-lived)
    # port-forward process's stdout pipe is continuously drained and
    # cannot fill and block the process on a write.
    _drain_forwarding_output(proc)
    # Verify the port is actually serving (the process must be alive AND the
    # port must accept connections).
    if not _verify_port_live(proc, local_port, ready_timeout):
        rc = proc.poll()
        _RUN_STATE.cleanup()
        _fail(
            "port-forward for %s did not become ready on 127.0.0.1:%d within %.0fs "
            "(exit %s); aborting before any credential is transmitted"
            % (pod_name, local_port, ready_timeout, rc)
        )
    # Update the registered port-forward with the actual port.
    for pf in _RUN_STATE.pfs:
        if pf.pod_name == pod_name and pf.proc is proc:
            pf.local_port = local_port
            break
    return PortForward(pod_name=pod_name, local_port=local_port, proc=proc, pod_uid=pod_uid, ready=True)


def stop_port_forward(pf: PortForward) -> None:
    """Stop and reap a port-forward subprocess, and close its streams. Never
    raises (cleanup must not cascade).

    The stdout pipe is closed after the process is reaped (close() after
    wait() is the correct order: the process is gone, so the pipe's write
    end is already closed by the OS; closing the read end releases the file
    descriptor so no resource is leaked). If the process could not be reaped
    within the bounded wait, the streams are still closed (the daemon drain
    thread will see the closed pipe and stop)."""
    if pf is None or pf.proc is None:
        return
    try:
        pf.proc.terminate()
        pf.proc.wait(timeout=5)
    except Exception:  # noqa: BLE001
        try:
            pf.proc.kill()
            pf.proc.wait(timeout=5)
        except Exception:  # noqa: BLE001
            pass
    # Close the subprocess's streams (the stdout pipe in particular; closing
    # the read end releases the fd and signals the daemon drain thread to
    # stop). Never raises (cleanup must not cascade).
    try:
        if pf.proc.stdout is not None:
            pf.proc.stdout.close()
    except Exception:  # noqa: BLE001
        pass


# --- Replica identity --------------------------------------------------------

def parse_replicas_arg(value: str) -> list:
    """Resolve the --replicas argument to the exact list of replica Pod names
    for the fixed five-replica experiment.

    This experiment requires EXACTLY gossipgrid-0 through gossipgrid-4. Every
    other replica count or explicit name set is rejected — including
    `--replicas 1` and unrelated Pod names (e.g. `foo-0,...`). The count form
    (e.g. "5") is accepted only when it equals the required count; the
    explicit-name form is accepted only when it is exactly the required set
    (in the required order, no duplicates, no extras).
    """
    value = value.strip()
    if not value:
        _fail("--replicas is empty")
    if value.isdigit():
        n = int(value)
        if n != REQUIRED_REPLICAS:
            _fail(
                "--replicas must be %d (exactly %s); got %d"
                % (REQUIRED_REPLICAS, ", ".join(REQUIRED_REPLICA_NAMES), n)
            )
        return list(REQUIRED_REPLICA_NAMES)
    # A comma-separated list of explicit replica names (must be exactly the
    # required set, in order).
    names = [r.strip() for r in value.split(",") if r.strip()]
    if not names:
        _fail("--replicas is empty")
    if names != REQUIRED_REPLICA_NAMES:
        _fail(
            "--replicas must be exactly %s; got %r"
            % (", ".join(REQUIRED_REPLICA_NAMES), names)
        )
    return names


# --- Namespace / context validation ------------------------------------------

def require_namespace_and_context(namespace: str, context: str) -> None:
    """Require the intended Kubernetes context and the isolated namespace.
    Aborts unless the namespace is exactly 'gossipgrid-3e' and the EXPLICIT
    context argument is non-empty (the operator records the context before any
    mutation; the context is passed explicitly, not read from an
    independently supplied environment value)."""
    if namespace != REQUIRED_NAMESPACE:
        _fail("namespace must be %r, got %r" % (REQUIRED_NAMESPACE, namespace))
    if not context:
        _fail("the explicit --context (or KUBE_CONTEXT) is required for the intended Kubernetes context")


# --- Pod identity (for evidence) ---------------------------------------------

def pod_uid(pod_name: str, namespace: str, context: str) -> str:
    """Return the Pod UID (a non-empty string on a successful kubectl
    execution, "" when unavailable, e.g. in local testing). Uses the EXPLICIT
    context and namespace arguments. A failed kubectl execution (a non-zero
    exit, an empty output, or an execution error) yields "" so the caller can
    treat the identity as unverified (a valid Pod UID is required for
    evidence). Never raises."""
    cmd = [
        "kubectl", "--context", context, "--namespace", namespace,
        "get", "pod", pod_name, "-o", "jsonpath={.metadata.uid}",
    ]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        uid = out.stdout.strip()
        if out.returncode != 0 or not uid:
            return ""
        return uid
    except (OSError, subprocess.SubprocessError):
        return ""


# --- Convergence -------------------------------------------------------------

# Explicit comparison classifications (typed, not diagnostic-string searching).
class Verdict:
    """Typed comparison results. A complete matching collection is a success;
    a clean incomplete subset and an inconsistent pagination snapshot are
    RETRIABLE (not successful); unexpected IDs, duplicate IDs, or conflicting
    immutable contents are FATAL."""

    MATCH = "match"            # complete matching collection: success
    INCOMPLETE = "incomplete"  # clean subset (retriable: still converging)
    INCONSISTENT = "inconsistent"  # inconsistent pagination snapshot (retriable)
    FATAL = "fatal"           # unexpected/duplicate/changed: not retriable

    RETRIABLE = (INCOMPLETE, INCONSISTENT)


def verify_replica(
    base_url: str,
    cookies: Cookies,
    expected: dict,
    label: str,
    remaining_s: float | None = None,
) -> tuple:
    """Fetch the complete record collection from one replica and compare it
    against the expected reference dataset. Returns
    (ok, verdict, findings, got, total).

    The verdict is an EXPLICIT typed classification (Verdict), not a
    diagnostic string:
      * MATCH        — the complete matching collection (a success).
      * INCOMPLETE   — a clean subset (every present ID is expected, none
        missing, no extras, no duplicates): the collection is still converging
        (retriable: the bounded convergence loop can re-check it).
      * INCONSISTENT — an inconsistent pagination snapshot (the collection
        changed while paginated; not successful, retriable within the deadline).
      * FATAL        — unexpected IDs, duplicate IDs, or conflicting immutable
        contents (not retriable: a re-check will not resolve it).
    `remaining_s` is the remaining convergence budget, passed to each HTTP
    request so a single slow request cannot overrun the overall deadline.
    Never creates messages (verify-only)."""
    try:
        got, total = fetch_all_messages(base_url, cookies, label, remaining_s)
    except CollectionInconsistentError as e:
        # An inconsistent pagination snapshot is NOT a successful collection;
        # it is retriable within the applicable deadline (the caller re-checks).
        return False, Verdict.INCONSISTENT, [str(e)], {}, -1
    if total == NUM_MESSAGES:
        # The total matches the expected count: the full comparison decides.
        # A FATAL finding (unexpected/duplicate/changed) or a MATCH.
        ok, findings = compare_records(got, expected, label)
        verdict = Verdict.MATCH if ok else Verdict.FATAL
        return ok, verdict, findings, got, total
    # total != NUM_MESSAGES: for every PRESENT record, compare ALL immutable
    # fields before classifying the collection. A clean incomplete subset
    # (every present ID is expected, all immutable fields match) is RETRIABLE
    # (still converging). A conflicting immutable field (changed body, origin,
    # or timestamp) or an unexpected ID is FATAL (not retriable).
    for k in sorted(got):
        if k not in expected:
            # An unexpected ID -> FATAL.
            ok, findings = compare_records(got, expected, label)
            return ok, Verdict.FATAL, findings, got, total
        exp = expected[k]
        act = got[k]
        # Compare ALL immutable fields for the present record:
        if act.body != exp.body:
            ok, findings = compare_records(got, expected, label)
            return ok, Verdict.FATAL, findings, got, total
        if act.origin != exp.origin:
            ok, findings = compare_records(got, expected, label)
            return ok, Verdict.FATAL, findings, got, total
        eq = instants_equal(exp.created_at, act.created_at)
        if eq is None or not eq:
            ok, findings = compare_records(got, expected, label)
            return ok, Verdict.FATAL, findings, got, total
    # A clean incomplete subset: every present ID is expected AND all immutable
    # fields match -> the collection is genuinely still converging (retriable).
    return (
        False,
        Verdict.INCOMPLETE,
        [
            "%s: temporarily incomplete (reports total=%d, expected %d; will retry)"
            % (label, total, NUM_MESSAGES)
        ],
        got,
        total,
    )


def verify_replica_snapshot(
    got: dict,
    total: int,
    expected: dict,
    label: str,
) -> tuple:
    """Revalidate a captured record snapshot (the (got, total) pair captured on
    a successful convergence) against the expected reference, WITHOUT performing
    an additional HTTP collection. Returns (ok, verdict, findings).

    This is used by the verify-only path to explicitly confirm that the
    matching snapshot it saves is genuinely a MATCH (a complete matching
    collection) — so a mismatching dataset cannot produce a successful
    verification result. It does not re-fetch (the snapshot is the actual
    captured collection)."""
    if total != NUM_MESSAGES or len(got) != NUM_MESSAGES:
        # The snapshot's total or record count is not the expected count: not a
        # complete matching collection.
        return (
            False,
            Verdict.INCOMPLETE,
            [
                "%s: captured snapshot total=%d, records=%d (expected %d; not a complete match)"
                % (label, total, len(got), NUM_MESSAGES)
            ],
        )
    ok, findings = compare_records(got, expected, label)
    verdict = Verdict.MATCH if ok else Verdict.FATAL
    return ok, verdict, findings


def wait_for_convergence(
    base_urls: dict,
    cookies: Cookies,
    expected: dict,
    replicas: list,
    deadline_s: float | None = None,
) -> tuple:
    """Repeat the complete comparison on every replica with an ACTUAL overall
    bounded convergence deadline (a monotonic deadline, not a deadline check
    after an arbitrarily long series of requests). Returns (ok, snapshots):
    ok is True when all replicas match the expected reference; snapshots is
    the mapping replica -> (got, total) of the ACTUAL matching collection
    captured on the successful convergence (retained for evidence, so the
    verify-only path need not re-fetch after success).

    The remaining convergence budget is passed to EACH applicable HTTP request
    (so a single slow request cannot overrun the overall deadline), and the
    deadline is checked before and after requests and before accepting
    success. A nonmatching replica re-checks until the deadline; a FATAL
    verdict surfaces immediately (not retriable); a timeout reports the
    findings and returns (False, {}).

    deadline_s defaults to the module-level CONVERGENCE_DEADLINE_S (read at
    call time, not captured at def time: a Python default argument is
    evaluated once when the function is defined, so a default of
    CONVERGENCE_DEADLINE_S would freeze the value at 180 and silently ignore
    any later override, e.g. the short test deadline). Passing None selects
    the current module value."""
    if deadline_s is None:
        deadline_s = CONVERGENCE_DEADLINE_S
    deadline = time.monotonic() + deadline_s
    last_findings: list = []
    while True:
        # Check the deadline BEFORE this iteration's requests (a deadline that
        # has already elapsed must not consume more request budget).
        if time.monotonic() >= deadline:
            for f in last_findings:
                sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
            return False, {}
        all_ok = True
        last_findings = []
        snapshots: dict = {}
        fatal = False
        for name in replicas:
            # Check the convergence deadline BEFORE starting EACH replica
            # collection: a remaining budget of zero must NOT be interpreted
            # as an unlimited request budget (it would let the replica
            # collection run past the overall deadline). A zero or negative
            # remaining budget aborts this iteration (the deadline was
            # checked at the top of the loop; a zero here means the deadline
            # elapsed while a previous replica's collection ran).
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                for f in last_findings:
                    sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
                return False, {}
            ok, verdict, findings, got, total = verify_replica(
                base_urls[name], cookies, expected, name, remaining
            )
            snapshots[name] = (got, total)
            if not ok:
                all_ok = False
                last_findings.extend(findings)
                if verdict == Verdict.FATAL:
                    fatal = True
        # Check the deadline AFTER this iteration's requests and BEFORE
        # accepting success (a success must be established within the budget).
        if all_ok and time.monotonic() < deadline:
            return True, snapshots
        if all_ok:
            # All matched but the deadline elapsed while checking: the success
            # is not within budget — do not accept it as a bounded success.
            return False, {}
        if fatal:
            for f in last_findings:
                sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
            return False, {}
        if time.monotonic() >= deadline:
            for f in last_findings:
                sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
            return False, {}
        # Bounded, short sleep (the overall deadline is the real cap).
        time.sleep(min(0.5, max(0.01, deadline - time.monotonic())))


# --- Evidence ----------------------------------------------------------------

def save_replica_evidence(
    evidence_dir: str,
    run_id: str,
    replica: str,
    pod_uid_: str,
    records: dict,
    total: int,
    ok: bool,
    findings: list,
    context: str,
    namespace: str,
) -> str:
    """Save the actual complete record collection captured from one replica,
    together with a concise comparison result and the replica/Pod identity, in
    a distinct per-run evidence location. Never stores credentials. Returns the
    evidence file path. Uses an exclusive, securely permissioned (0600)
    creation."""
    subdir = os.path.join(evidence_dir, run_id, "replicas")
    if not os.path.isdir(subdir):
        os.makedirs(subdir, exist_ok=True)
    path = os.path.join(subdir, "%s.json" % replica)
    payload = {
        "context": context,
        "namespace": namespace,
        "replica": replica,
        "pod_uid": pod_uid_,
        "total": total,
        "record_count": len(records),
        "matched": ok,
        "findings": findings,
        "records": {k: r.to_dict() for k, r in records.items()},
    }
    if os.path.exists(path):
        _fail("evidence file %s already exists; refusing to overwrite" % path)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, sort_keys=True)
            f.write("\n")
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        raise
    os.chmod(path, 0o600)
    return path


def new_run_id() -> str:
    """A distinct run identifier for each verification invocation (a UUIDv4, so
    each invocation gets its own evidence location and never clobbers a
    previous run's evidence)."""
    return "run-%s" % uuid.uuid4()


# --- Signal-aware cleanup ----------------------------------------------------

class _RunState:
    """Holds the port-forwards for guaranteed, signal-aware cleanup.

    Uses a simple, reliable cleanup contract WITHOUT acquiring a
    non-reentrant lock from a signal handler (a signal handler must not
    acquire a lock the main thread might be holding, or it would deadlock).
    The port-forward list is only appended to from the main thread (one
    add per start_port_forward, before any other work), and cleanup() is
    idempotent (a second cleanup is a no-op), so a lock is not required for
    the signal handler's path."""

    def __init__(self):
        self.pfs: list = []

    def add(self, pf: PortForward) -> None:
        # Main-thread only (no lock: a signal handler must not acquire a
        # lock the main thread might hold).
        self.pfs.append(pf)

    def cleanup(self) -> None:
        # Idempotent: clear the list first (a second cleanup is a no-op),
        # then terminate and reap each port-forward. No lock is acquired
        # (safe to call from a signal handler).
        pfs, self.pfs = self.pfs, []
        for pf in pfs:
            stop_port_forward(pf)


_RUN_STATE = _RunState()


def _signal_handler(signum, frame):  # noqa: ARG001
    """A signal/interrupt handler: clean up (terminate and reap all
    port-forwards) and exit, so an interrupted operation still performs its
    guaranteed cleanup. (The main finally-block cleanup is the primary path;
    this handler covers an interrupt before the finally runs. It does NOT
    acquire a non-reentrant lock — the cleanup contract is lock-free and
    idempotent.)"""
    try:
        _RUN_STATE.cleanup()
    finally:
        sys.exit(128 + signum)


# --- Modes -------------------------------------------------------------------

def _start_all_port_forwards(replicas: list, namespace: str, context: str) -> tuple:
    """Establish and verify EACH intended per-Pod port-forward BEFORE any
    credentials are transmitted. For each replica:
      1. Resolve the Pod UID (a non-empty UID is required; an empty UID
         aborts before the port-forward is started).
      2. Start the kubectl port-forward (--address 127.0.0.1, port assigned
         by kubectl).
      3. Read the actual local port from kubectl's forwarding-startup output.
      4. Verify the process is alive and the port accepts connections.
    Returns (base_urls, pfs) where base_urls maps replica name -> the actual
    HTTP endpoint built from the PortForward's actual local port, and pfs is
    the list of PortForward objects (all verified ready on their intended
    localhost ports). The HTTP endpoints are derived DIRECTLY from the
    successfully established PortForward objects — there is no separate or
    duplicate port allocation."""
    base_urls: dict = {}
    pfs: list = []
    try:
        for name in replicas:
            # Resolve the intended Pod UID BEFORE the port-forward (the
            # evidence is associated with the actual captured Pod identity;
            # a changed or unavailable identity is rejected).
            uid = pod_uid(name, namespace, context)
            if not uid:
                _fail(
                    "Pod UID is unavailable (empty) for %s; refusing to proceed "
                    "without a verified Pod identity" % name
                )
            pf = start_port_forward(
                name, namespace, context, pod_uid=uid
            )
            pfs.append(pf)
            # Build the HTTP endpoint DIRECTLY from the PortForward's actual
            # local port (the kubectl-assigned port read from the
            # forwarding-startup output). No separate port allocation.
            base_urls[name] = "http://127.0.0.1:%d" % pf.local_port
    except SystemExit:
        # A startup failure: clean up all (and only all) port-forwards and
        # re-raise (no credentials have been transmitted).
        _RUN_STATE.cleanup()
        raise
    return base_urls, pfs


def _login_first_ready(
    base_urls: dict,
    replicas: list,
    password: str,
) -> Cookies:
    """Log in to the first replica that accepts the login. One login is valid
    across all replicas (the single-admin common signing key). All
    port-forwards are already verified serving (so no credentials are ever
    sent to an unverified or collided port). Aborts if no replica accepts
    login."""
    for name in replicas:
        try:
            return login(base_urls[name], password)
        except SystemExit:
            # A login failure on this replica: try the next (a 401/503 on one
            # replica may be transient; the common signing key makes any
            # accepting replica valid).
            continue
    _fail("no replica accepted login; aborting")


def run_create_and_capture(args: argparse.Namespace) -> int:
    """Create-and-capture mode: reject if an original reference already
    exists, require an empty collection on every replica, create 130 test
    messages (preserving each acknowledged POST response incrementally in an
    exclusive, securely permissioned partial-write journal), capture the
    returned records as the reference dataset, and save the per-replica
    evidence. Never overwrites the authoritative reference.

    On an ambiguous or failed write, the run aborts WITHOUT retrying (the
    POST may already have committed) and PRESERVES the journal — an incomplete
    reference is never published as the completed authoritative dataset.
    Duplicate returned IDs are rejected immediately. The completed reference
    is kept immutable across subsequent verification runs (never overwritten)."""
    require_namespace_and_context(args.namespace, args.context)
    # Reject creation if the original reference dataset already exists (the
    # authoritative reference is never overwritten).
    ref_path = os.path.join(args.evidence_dir, "reference.json")
    if os.path.exists(ref_path):
        _fail(
            "reference dataset %s already exists; the original reference is "
            "preserved and cannot be overwritten (use a different --evidence-dir "
            "or verify-only mode)" % ref_path
        )

    replicas = args.replicas
    base_urls, pfs = _start_all_port_forwards(replicas, args.namespace, args.context)
    try:
        # All port-forwards are verified serving (no credentials transmitted
        # until now). Log in once (valid across all replicas).
        cookies = _login_first_ready(base_urls, replicas, args.password)

        # Require an EMPTY message collection before creating any test records
        # (verify the pagination totals: total must be 0 on every replica).
        for name in replicas:
            got, total = _empty_collection(base_urls[name], cookies, name)
            if total != 0 or len(got) != 0:
                _fail("create-and-capture requires an empty message collection (replica %s: total=%d)" % (name, total))

        # Create exactly 130 unique test messages on the first replica,
        # preserving each acknowledged POST response incrementally in the
        # partial-write journal. A duplicate returned ID is rejected
        # immediately; a failed or ambiguous POST aborts without retrying and
        # preserves the journal.
        # The partial-write journal is stored in the unique per-run directory
        # (not at the evidence-directory root), so each run's journal is
        # preserved independently and previous runs' journals are not clobbered.
        journal_path = os.path.join(args.evidence_dir, args.run_id, "reference.partial.json")
        reference: dict = {}
        for n in range(1, NUM_MESSAGES + 1):
            body = "3e-verify-msg-%d" % n
            rec = post_message(base_urls[replicas[0]], cookies, body)
            if rec.id in reference:
                _fail(
                    "duplicate returned ID %s observed during creation; aborting "
                    "without retrying (the write may already have committed)" % rec.id
                )
            reference[rec.id] = rec
            # Preserve the acknowledged response incrementally (exclusive,
            # 0600 partial-write journal; a failed or ambiguous write aborts
            # without retrying and preserves the journal).
            _save_reference_partial(journal_path, reference)

        if len(reference) != NUM_MESSAGES:
            _fail("reference dataset has %d records, expected %d" % (len(reference), NUM_MESSAGES))

        # Publish the COMPLETED reference dataset outside the repository
        # (exclusive, 0600; the existence check above already rejected an
        # existing reference). The completed reference is immutable (never
        # overwritten by subsequent verification runs).
        save_reference(ref_path, reference)

        # Verify the creation replica holds the complete, matching collection
        # (130 records, all four fields matching the reference). This confirms
        # the 130 writes were committed and captured. Cross-replica convergence
        # (gossip fanout + anti-entropy) is a SEPARATE, subsequent verify-only
        # invocation (runbook Step 2) and is NOT part of create-and-capture:
        # the other replicas are still converging here and would only add a
        # long, non-blocking wait (and, in local testing, would never converge
        # because the fixtures are independent).
        ok, verdict, findings, got, total = verify_replica(
            base_urls[replicas[0]], cookies, reference, replicas[0]
        )
        if not ok:
            for f in findings:
                sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
            return 1

        # Recheck the creation replica's Pod UID BEFORE saving evidence (an
        # unchanged, non-empty UID is required: a changed or unavailable Pod
        # identity means the evidence is not associated with the actual
        # captured Pod — reject and abort). This mirrors the verify-only UID
        # validation, applied to create-and-capture before the creation
        # replica's evidence is accepted and saved.
        uid = pod_uid(replicas[0], args.namespace, args.context)
        if not uid:
            _fail(
                "Pod UID is now unavailable for %s (was %r at start); "
                "the Pod identity may have changed; refusing to save evidence"
                % (replicas[0], pfs[0].pod_uid)
            )
        if uid != pfs[0].pod_uid:
            _fail(
                "Pod UID for %s changed (was %r, now %r); "
                "the Pod identity is not the one captured during creation; "
                "refusing to save evidence"
                % (replicas[0], pfs[0].pod_uid, uid)
            )

        # Save per-replica evidence for the creation replica (the actual
        # complete collection + a concise comparison result + the replica/Pod
        # identity). Never stores credentials. The surviving replicas'
        # evidence is captured by the subsequent verify-only invocations.
        run_id = args.run_id
        save_replica_evidence(
            args.evidence_dir, run_id, replicas[0], pfs[0].pod_uid,
            got, total, True, [], args.context, args.namespace,
        )
        print(
            "gossipgrid-3e-evidence: create-and-capture complete; reference saved to %s; "
            "creation-replica evidence in %s; run verify-only to confirm cross-replica "
            "convergence" % (ref_path, os.path.join(args.evidence_dir, run_id, "replicas"))
        )
        return 0
    finally:
        _RUN_STATE.cleanup()


def _empty_collection(base_url: str, cookies: Cookies, label: str) -> tuple:
    """Read the (expected empty) collection and return (records, total)."""
    try:
        return fetch_all_messages(base_url, cookies, label)
    except CollectionInconsistentError as e:
        _fail("replica %s: inconsistent empty collection: %s" % (label, e))


def run_verify_only(args: argparse.Namespace) -> int:
    """Verify-only mode: never create messages. Compare the complete record
    collection on every replica (and, after a replacement, the replacement plus
    the surviving replicas) against the ORIGINAL reference dataset, with a
    bounded convergence deadline, and save per-replica evidence.

    The verify-only path retains the ACTUAL matching snapshots captured on the
    successful convergence (wait_for_convergence returns them) and saves those
    as the per-replica evidence — it does NOT perform another collection after
    successful convergence (which could mismatch and yet return success). A
    failed final comparison (no matching snapshot) must never produce
    successful verification."""
    require_namespace_and_context(args.namespace, args.context)
    if not os.path.isfile(args.reference):
        _fail("reference dataset not found at %s (create-and-capture must run first)" % args.reference)
    expected = load_reference(args.reference)
    if len(expected) != NUM_MESSAGES:
        _fail("reference dataset has %d records, expected %d" % (len(expected), NUM_MESSAGES))

    replicas = args.replicas
    base_urls, pfs = _start_all_port_forwards(replicas, args.namespace, args.context)
    pf_uid = {pf.pod_name: pf.pod_uid for pf in pfs}
    try:
        cookies = _login_first_ready(base_urls, replicas, args.password)

        # Which replicas to verify: all five (the replacement plus the
        # surviving replicas; after a replacement the complete collection must
        # be intact on every replica).
        targets = list(replicas)

        # Bounded convergence (an actual overall deadline). wait_for_convergence
        # returns (ok, snapshots) where snapshots maps replica -> (got, total)
        # of the ACTUAL matching collection captured on the successful
        # convergence. A failed convergence returns (False, {}) — in that case
        # no matching snapshot exists, so a failed final comparison must never
        # produce successful verification.
        all_ok, snapshots = wait_for_convergence(base_urls, cookies, expected, targets)
        if not all_ok or len(snapshots) != len(targets):
            return 1
        for name in targets:
            print("gossipgrid-3e-evidence: replica %s matches the reference dataset" % name)

        # Recheck the Pod UIDs BEFORE saving evidence (a changed or unavailable
        # Pod identity means the evidence is not associated with the actual
        # captured Pod — reject and abort).
        for name in targets:
            uid = pod_uid(name, args.namespace, args.context)
            if not uid:
                _fail(
                    "Pod UID is now unavailable for %s (was %r at start); "
                    "the Pod identity may have changed; refusing to save evidence"
                    % (name, pf_uid.get(name, ""))
                )
            if uid != pf_uid.get(name, ""):
                _fail(
                    "Pod UID for %s changed (was %r, now %r); "
                    "the Pod identity is not the one captured during collection; "
                    "refusing to save evidence"
                    % (name, pf_uid.get(name, ""), uid)
                )

        # Save per-replica evidence from the ACTUAL matching snapshots captured
        # on the successful convergence (no additional collection after success).
        # Never stores credentials. The final verify_replica_snapshot result
        # MUST gate verify-only success: a mismatching snapshot causes the run
        # to return non-zero (a final mismatch is a failure).
        run_id = args.run_id
        all_match = True
        for name in targets:
            got, total = snapshots[name]
            ok, verdict, findings = verify_replica_snapshot(got, total, expected, name)
            if not ok:
                all_match = False
                for f in findings:
                    sys.stderr.write("gossipgrid-3e-evidence: " + f + "\n")
            save_replica_evidence(
                args.evidence_dir, run_id, name, pf_uid.get(name, ""),
                got, total, ok, findings, args.context, args.namespace,
            )
        if not all_match:
            print(
                "gossipgrid-3e-evidence: verify-only FAILED: one or more replicas "
                "do not match the reference dataset; see findings above"
            )
            return 1
        print(
            "gossipgrid-3e-evidence: verify-only complete; evidence in %s"
            % os.path.join(args.evidence_dir, run_id)
        )
        return 0
    finally:
        _RUN_STATE.cleanup()


# --- CLI ---------------------------------------------------------------------

def read_password_file(path: str) -> str:
    """Read the admin password from a file path (never the password itself in
    an argument). The file must be a REGULAR file with appropriate restrictive
    permissions (0600 or more restrictive, owner-readable) before it is read.
    The trailing newline is stripped. The password is never written to a log,
    a command argument, or the evidence directory."""
    if not path:
        _fail("password file path is required (never pass the password as an argument)")
    try:
        st = os.stat(path)
    except OSError as e:
        _fail("cannot stat password file %s: %s" % (path, e))
    import stat as _stat
    if not _stat.S_ISREG(st.st_mode):
        _fail("password file %s is not a regular file" % path)
    # Appropriate restrictive permissions: owner read (and at most owner
    # write), NOT world- or group-readable. 0600 is the expected value.
    mode = st.st_mode & 0o777
    if mode & 0o077:
        _fail("password file %s is not sufficiently restrictive (mode %o; require 0600 or more restrictive)" % (path, mode))
    if not (mode & 0o400):
        _fail("password file %s is not owner-readable (mode %o)" % (path, mode))
    try:
        with open(path, "r", encoding="utf-8") as f:
            pw = f.read().rstrip("\n")
    except OSError as e:
        _fail("cannot read password file %s: %s" % (path, e))
    if not pw:
        _fail("password file %s is empty" % path)
    return pw


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="GossipGrid Stage 3E executable record-verification utility.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--mode", required=True, choices=["create-and-capture", "verify-only"])
    p.add_argument("--namespace", required=True,
                   help="the Kubernetes namespace (must be %r)" % REQUIRED_NAMESPACE)
    p.add_argument("--replicas", required=True,
                   help="a validated replica count (e.g. 5) or a comma-separated "
                        "list of replica names (e.g. gossipgrid-0,gossipgrid-1,"
                        "gossipgrid-2,gossipgrid-3,gossipgrid-4)")
    p.add_argument("--password-file", required=True,
                   help="path to the admin password file (a 0600 regular file; the "
                        "password is never an argument)")
    p.add_argument("--evidence-dir", required=True,
                   help="where the reference dataset and per-replica evidence go "
                        "(outside the repository)")
    p.add_argument("--reference", default="",
                   help="verify-only: path to the ORIGINAL reference dataset (from "
                        "create-and-capture)")
    p.add_argument("--replica", default="",
                   help="verify-only: the replaced replica to re-verify (the "
                        "surviving replicas are always re-verified too)")
    p.add_argument("--context", default="",
                   help="the Kubernetes context (default: the KUBE_CONTEXT env var)")
    p.add_argument("--run-id", default="",
                   help="a distinct evidence location / run identifier (default: "
                        "auto-generated, so each invocation preserves its own evidence)")
    return p


def main(argv: list | None = None) -> int:
    args = build_parser().parse_args(argv)
    # Resolve the intended Kubernetes context (explicit argument, else the
    # KUBE_CONTEXT env var). The utility requires the context before any
    # mutation or credential transmission.
    if not args.context:
        args.context = os.environ.get("KUBE_CONTEXT", "")
    args.password = read_password_file(args.password_file)
    args.replicas = parse_replicas_arg(args.replicas)
    # Validate --replica when supplied (it must be one of the intended replica
    # names; an unrelated or invalid name is rejected before any mutation).
    if args.replica:
        if args.replica not in args.replicas:
            _fail(
                "--replica %r is not one of the intended replicas (%s)"
                % (args.replica, ", ".join(args.replicas))
            )
    # A distinct evidence location / run identifier for each invocation
    # (auto-generated when not provided, so previous evidence is preserved).
    if not args.run_id:
        args.run_id = new_run_id()
    # Reject reuse of an EXISTING run directory BEFORE any message creation
    # (or any other work): a caller-supplied --run-id that points to an
    # existing directory would overwrite an earlier run's partial-write
    # journal and evidence. A new run must have its own fresh location.
    run_dir = os.path.join(args.evidence_dir, args.run_id)
    if os.path.isdir(run_dir):
        _fail(
            "run directory %s already exists; refusing to reuse it (a caller-"
            "supplied run identifier must not overwrite an earlier partial-write "
            "journal or evidence; use a distinct --run-id or --evidence-dir)" % run_dir
        )
    # Resolve the intended Kubernetes context ONCE (the explicit --context
    # argument, else the KUBE_CONTEXT env var). The SAME resolved context is
    # passed to every subprocess (pod-UID and port-forward commands) — the
    # utility does NOT parse --context and then use an independently supplied
    # environment value.
    if not args.context:
        args.context = os.environ.get("KUBE_CONTEXT", "")
    if not args.context:
        _fail("KUBE_CONTEXT (or --context) is not set; the intended Kubernetes context is required")
    # Install signal-aware cleanup (an interrupted operation still terminates
    # and reaps the port-forwards).
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)
    if args.mode == "create-and-capture":
        return run_create_and_capture(args)
    return run_verify_only(args)


if __name__ == "__main__":
    sys.exit(main())
