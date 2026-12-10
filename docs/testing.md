# Testing and coverage

This document explains the GossipGrid testing strategy: what each testing layer validates, how the
fixtures work, why the layering matters, and how to reproduce it. It also records the measured
statement-coverage baseline so the numbers can be reproduced, and it is explicit about what
statement coverage does and does not tell you.

**Status:** The Go unit and integration suites, the Python operator-utility functional tests, the
Helm rendering and deployment regression checks, the documentation and diagram validation, and the
artifact-free QA pipeline are all implemented and locally validated. The full suite (including the
Python operator-utility tests and coverage tooling) has been CI-validated — the CI pipeline passed
for the Stage 3E verification commit `b2bd55f` (GitLab and GitHub Actions). **The CI optimization
(concurrent GitHub jobs, GitLab cache volume, timing wrappers) is committed and CI-validated;
sustained GitLab cache effectiveness and measured performance improvements remain unverified.** **Stage 3E —
actual Kubernetes verification against a live 5-replica cluster — is complete** (2026-12-03; all
three experiments passed in a dedicated `gossipgrid-3e` namespace; see the
[verification runbook](stage-3e-verification.md) and the
[execution results](stage-3e-results.md)).

For a learning-oriented walkthrough of the concepts the tests exercise, see the
[concept library](concepts/README.md).

## What "the test suite" means

GossipGrid has three distinct testing tracks, each with a different goal, and they must not be
conflated:

1. **Go tests** (unit + integration) — validate the application's behavior: the gossip engine, the
   lifecycle state machine and epoch fencing, the peer mTLS transport, the SQLite store,
   anti-entropy, the web UI and its authentication, and the reconstruction orchestrators.
2. **Python operator-utility tests** — validate the Stage 3E operator tool
   (`scripts/gossipgrid-3e-evidence.py`): timestamp exactness, UUIDv7 validation, replica/context
   handling, the port-forward subprocess path, the pagination/convergence loop, and the
   reference/evidence journal integrity.
3. **Helm + deployment checks and documentation validation** — validate the Kubernetes packaging
   (chart rendering and regression checks) and the consistency of the documentation and diagrams.

These are separate: a green Go suite says nothing about whether the operator utility is correct, and
a green operator-utility suite says nothing about whether a live cluster actually reconstructs.
Only **Stage 3E** (the live-Kubernetes verification) closes that last gap — and it is complete
(2026-12-03; see the [execution results](stage-3e-results.md)).

## The Go test layers

### Unit tests (dependency-isolated)

Most of the suite is unit tests that run without external dependencies. They exercise the in-process
behavior of each package using in-memory or in-process fixtures:

- `internal/lifecycle/lifecycle_test.go` — the lifecycle state machine and its transitions.
- `internal/lifecycle/concurrency_test.go`, `internal/lifecycle/genesis_concurrency_test.go` —
  deterministic concurrency (genesis and lifecycle races under the Go race detector).
- `internal/peertls/peertls_test.go`, `internal/peertls/envelope_test.go` — the peer mTLS transport and
  its message envelope, driven by in-process TLS peers (real `tls` handshakes, but no network
  dependency on a live cluster).
- `internal/auth/credential_test.go`, `internal/auth/session_test.go` — credential loading, session
  bound CSRF, and the session-bound auth regression behavior.
- `internal/retention/retention_test.go` — retention and expiry filtering.
- `internal/gossip/gossip_test.go` — the gossip engine's deterministic propagation.

Why this layer matters: it is the fast, repeatable core. It runs in CI on every change, it is the
first thing to run locally, and it catches regressions in the pure logic before they reach a cluster.
The dependency isolation (in-memory SQLite, in-process TLS, no external services) is what keeps it
fast and deterministic.

### Integration tests (real mTLS + SQLite)

The integration tests stand up **real** peer connections and a real SQLite database. They live in
`cmd/gossipgrid/*_integration_test.go` and a few `internal/*` packages:

- `cmd/gossipgrid/lifecycle_integration_test.go`, `cmd/gossipgrid/bootstrap_integration_test.go`,
  `cmd/gossipgrid/antientropy_integration_test.go` — end-to-end membership, bootstrap, and anti-entropy
  between real peers.
- `cmd/gossipgrid/reconstruction_coordinator_integration_test.go`,
  `cmd/gossipgrid/reconstruction_worker_integration_test.go`,
  `cmd/gossipgrid/catchup_orchestrator_integration_test.go` — the distributed reconstruction and
  catch-up workflow, including failure injection.
- `internal/lifecycle/genesis_integration_test.go`, `internal/peertls/selector_integration_test.go` —
  genesis and peer-selection integration paths.

Why this layer matters: the unit layer cannot validate the *distributed* behavior — what happens when
real mTLS peers with real SQLite storage gossip, reconstruct, and fail over. This is the closest the
codebase gets to a cluster without actually running one.

**A note on scope:** `make test` and `make test-race` run `go test ./...`, which executes **both** the
unit and the integration tests (no `-short` flag, so the integration suite is included). A separate
"unit-only" measurement is not yet cleanly available: the integration tests are not separated by a
uniform build tag or short-mode convention across the module (only one of them uses `testing.Short()`),
so partitioning them would require reorganizing the test layout. The coverage measurement below is
therefore reported as **combined unit + integration statement coverage**.

### Failure injection and distributed reconstruction

Within the integration layer, the reconstruction tests inject failures (a source replica is
removed/replaced while the reconstruction is in flight) and assert that the surviving replicas
converge to the correct dataset through the bounded coordination in
`ReconstructionCoordinator` / `CatchUpOrchestrator`. This is the deterministic, in-process analog of
the live Stage 3E cluster replacement: it exercises the same orchestration code paths against real
peers and real storage, but without requiring a Kubernetes cluster.

### Authorization and security regression

Security behavior is regression-tested in two places:

- `internal/auth/*_test.go` — credential verifier, session-bound CSRF (double-submit), and the
  no-overlap key-rotation rules (Milestone 6 corrections).
- `cmd/gossipgrid/promotion_authority_integration_test.go` — the authorization-bound `READY`
  promotion: that a promotion is only completed by a controller bound to the actual current bootstrap
  authority, and that invalid registration is rejected without retiring the existing session.
- `scripts/test_version_injection.sh` (part of `make qa`) — the version-detection and
  command-injection regression for the build tooling.

Why this layer matters: the security model (session-bound CSRF, epoch fencing, authorization-bound
promotion) is the part of the system where a subtle regression is a real incident, not a flaky test.
These are written as *regression* tests with concrete, deterministic scenarios rather than
property-based fuzzing.

### Native telemetry and frontend behavioral tests (Milestone 6B Stage 2)

The Stage 2 telemetry foundation is covered at four layers:

- **Unit / wire format** — `internal/telemetry/wire_test.go` round-trips every `Kind` and
  `Outcome` through its JSON wire-string form (unknown strings decode to the explicit unknown,
  never a guess; numeric encodings are tolerated) and round-trips a full event page.
- **Ring and cursor regressions** — `internal/telemetry/ring_regression_test.go` pins the
  corrected storage semantics: fixed backing length and capacity under partial expiry followed
  by new writes, complete expiry followed by refill, repeated expiry/refill cycles, expiry
  after wraparound, capacity one, sustained operation across multiple retention periods, exact
  retained sequences and loss accounting, and a randomized deterministic reference-model
  comparison of the ring and the cursor reads against a simple bounded reference implementation.
  Every cursor boundary is regression-tested: snapshot vs explicit cursor, cursor equal to the
  newest sequence, cursor immediately preceding the oldest retained sequence (no fabricated
  gap), cursor predating lost history, empty retained history after expiry, cursor ahead of the
  stream (overflow-safe), stream mismatch, and pagination continuation.
- **Boundary and security regressions** — production-path instrumentation regressions for
  outbound gossip delivery (`internal/gossip/telemetry_delivery_test.go`: an attempt is
  recorded only after admission and before the send, acknowledged only after a validated
  response, failed with the bounded typed classification, retries are attempts with
  `Attempt > 1`, locally blocked requests record nothing, telemetry-disabled equivalence),
  ordinary anti-entropy and bootstrap/reconstruction
  (`internal/antientropy/telemetry_instrumentation_test.go`: bootstrap events carry the
  sweep's PINNED target cluster/epoch rather than any published recorder context, and
  ordinary anti-entropy records UNKNOWN authority despite a published context), local message acceptance
  (`internal/server/telemetry_instrumentation_test.go`: exactly one event on 201, nothing on
  rejection; disabled and nil recorders preserve existing behavior), lifecycle hooks and
  reason codes (`internal/lifecycle/telemetry_hook_test.go`, `telemetry_reason_test.go`), the
  initial-sync barrier (`internal/antientropy/initial_sync_telemetry_test.go`), inbound gossip
  boundaries (`internal/peertls/telemetry_instrumentation_test.go`), the disabled-path
  allocation proof (`internal/telemetry/disabled_allocation_test.go`), real-mTLS authority
  regressions (`internal/peertls/telemetry_authority_test.go`,
  `internal/telemetry/authority_test.go`: valid telemetry, authority mismatch, unknown
  authority, and epoch changes with lifecycle enabled), operation-authority association
  (`internal/telemetry/authority_association_test.go`: `RecordWithAuthority` per boundary,
  mixed-authority history, invalid authority fields, and caller-authority non-preservation;
  `internal/server/telemetry_instrumentation_test.go`: message-local events carry the
  admission boundary's authority, unknown authority when lifecycle is disabled;
  `internal/gossip/telemetry_delivery_test.go`: delivery events record UNKNOWN authority
  even when a context is published or changes mid-round-trip — ordinary gossip never claims
  an operation epoch), controller-snapshot authority classification
  (`cmd/gossipgrid/telemetry_authority_test.go`: stale, invalid, missing, stopped,
  binding-mismatched, and incomplete-identity snapshots are never classified as current;
  `internal/web/telemetry_authority_test.go`: stable contexts reported, incomplete
  identities blanked, authority change during aggregation yields conservative unknown),
  defensive
  remote-page validation (`internal/peertls/telemetry_page_validation_test.go`: the full
  documented check set — node-identity agreement, canonical stream identity, stream/node
  consistency, count and capacity bounds, per-event invariants and legal kind/outcome
  combinations, contiguous sequence ordering, cursor-boundary enforcement, retained-range
  and continuation consistency — plus `internal/peertls/telemetry_paging_contract_test.go`:
  table-driven validator acceptance/rejection of pages generated by the ACTUAL recorder
  (snapshot, incremental, zero-cursor, gap, empty, and cursor-ahead responses) with
  deliberately corrupted variants — silently skipped retained events, unexplained empty
  pages, wrong continuation flags, and incompatible restart responses), endpoint security (anonymous,
  untrusted-CA, and unauthorized-identity clients fail at the handshake; no credential
  material or raw response bodies are exposed), the aggregator contract
  (`internal/web/telemetry_test.go`: deterministic ordering, missing-discovery rows, limit
  clamping, prompt busy-rejection, membership-cap omission accounting, shutdown cancellation),
  incremental collection end-to-end with REAL recorders and real eviction/stream-restart/
  observer changes (`internal/peertls/incremental_collection_test.go`,
  `internal/web/telemetry_incremental_test.go` — a replica records more events between polls
  than fit in one response page and the intervening retained history is actually retrieved),
  and a concurrent mixed `/api/clusterview` + `/api/telemetry` regression proving the shared
  diagnostic budget (`internal/web/mixed_diagnostics_test.go`).
- **Headless-Chrome behavioral suite** — `internal/web/frontend_regression_test.go` plus
  `testdata/frontend/` executes the real `app.js` in real headless Chrome via the DevTools
  protocol against a stub server with switchable fixtures (Node ≥ 22 + Chrome required; the
  test skips with an explicit reason otherwise). The suite grew from 24 to 33, to 41, to 50
  (Stage 2), to 60 with the initial Stage 3A pass, to 71 after the historical
  retrieval correctness pass, to 72 with the final-acceptance corrections
  (an initially unavailable replica must be accounted in bounded retrieval
  accounting — it prevents a complete cluster-history conclusion and is never
  queried as though its history were known), to 82 with Stage 3B (topology and
  interface refinements: observer-independent and response-order-independent node
  coordinates, accurate observation edges and observer marking, selection and viewport
  preservation across membership change, display-only identity resolution, honest
  unresolvable-identity reporting, presentation-only category filtering, the compact
  collection-failure disclosure, persistent collection-failure visibility, and unchanged
  selected-message retrieval under filtering), to 84 with the Stage 3B
  identity-resolution correction: an identity resolves ONLY from an exact membership
  identity or an alias the server explicitly established, so an identical Pod name in an
  unrelated namespace or under an arbitrary DNS suffix stays unresolved instead of being
  merged, missing alias information is never reconstructed, ambiguous alias information is
  reported rather than guessed, inherited `Object.prototype` keys (`constructor`,
  `__proto__`) are not membership identities, and a departed member's alias stops
  resolving, to 97 with the Stage 3C animated message propagation: recorded
  selected-message events drive the SVG propagation animation with the correct
  per-event representations (origin storage, outbound attempt, validated
  acknowledgment, confirmed insertion, duplicate reception, failed delivery, conflict,
  expired), an attempt/acknowledgment/duplicate never implying a confirmed new
  insertion, identity- and authority-correct endpoint resolution (ambiguous,
  unresolved, departed, and inherited-key identities draw no paths and never invent
  nodes), bounded playback state with explicit skip/eviction accounting, deterministic
  arrival-independent per-stream ordering with live dedup, replay/pause/restart/speed
  controls over a bounded snapshot that retrieval and later collection extend only for
  subsequent replays, cancellation on selection change, deselection, and hidden
  documents, topology-change mark reconciliation, a meaningful reduced-motion
  presentation, and marks sharing an undirected edge fanning into distinct quadratic
  arcs (a legibility defect found during visual inspection of the captured animation
  frames, now pinned by assertion), to 105 with the Stage 3C playback-correctness
  corrections: numeric chronological ordering under variable RFC3339 fractional precision
  via a bounded merge of per-stream sequence-ordered groups (recorder clock regression
  cannot invert a stream's internal order), authority classification re-derived from the
  immutable recorded context on every render instead of frozen at presentation time, late
  follow-mode sequences explicitly labelled as late arrivals, motion-preference changes
  mid-playback never stalling the presentation queue, mid-animation endpoint departure and
  coordinate changes cancelling or re-resolving the moving dot instead of animating against
  obsolete geometry, sender-observed failure wording (a transport error never claimed to mean
  the receiver stored nothing), and the dense five-replica fixture emphasizing the current
  event while separating overlapping shared-edge labels, to 108 with the sliding
  authentication session renewal (the session-expiration-reason notice on the login form, and
  the expired versus non-expired 401-during-polling redirect behaviors), to 118 with the
  Stage 3C.1 Live Interface Refinement: the tabbed dashboard (Live as the default
  authenticated view — topology, composer, selected-message summary, playback controls, and
  selected-replica details; Messages list; Telemetry; Diagnostics — with accessible tab
  semantics, arrow-key navigation, and correct hidden-panel behavior); the compact Live
  layout (the playback panel ALWAYS visible before selection with selection-dependent
  controls disabled and speed configurable, replica details moved out of the removed nested
  topology/detail grid into the right column, and legends/guides collapsed into accessible
  `<details>` disclosures); the 1280x900 simultaneous-visibility geometry verified against
  actual rendered geometry through a real CDP viewport override (restored in `finally`)
  before AND after selection; state preservation across tab changes (draft text, message and
  replica selections, telemetry filters, histories, cursors, retrieval sessions, playback
  speed/mode, and topology zoom/pan — exercised with REAL message-row and replica clicks,
  bounded retry around the legitimate topology re-render race in which a coordinated refresh
  replaces node DOM mid-gesture so the browser correctly fires no click); the tab-aware
  polling lifecycle (telemetry refreshes exactly one request per interval while its tab is
  active without the topology being visible and without a second polling loop — verified with
  the stub server's real request counters; selecting a message while Live is hidden never
  consumes playback observations invisibly; leaving Live suspends animation with an honest
  visible reason; returning reconciles preserved geometry and resumes only deferred — never
  explicitly paused — sessions); and the narrow-screen layout remaining usable without
  page-level horizontal overflow, and to 128 with the Stage 3C.2 Propagation
  Visualization Refinement (including its final-acceptance corrections): the
  Propagation and Detailed-traffic presentation modes
  over the SAME recorded telemetry (Propagation the DEFAULT view — routine
  attempts, acknowledgments, and duplicates are summarized instead of stepped,
  and no mode change fabricates, drops, or reorders events or alters collection,
  retained histories, retrieval cursors, authority information, or message
  state), the compact propagation summary near the topology (identity-resolved
  deduplication through the established alias resolution, authority-aware
  current/historical/unknown buckets, unresolved identities surfaced, incomplete
  history stated explicitly, and no claim of verified per-replica storage —
  Stage 3D scope), the corrected topology click gesture (retained node elements
  stay in place across membership-preserving refreshes, verified with a
  deterministic single-press-release regression plus a replaced-node negative
  control pinning the browser's no-click-on-detach semantics), and the enriched
  live selected-message panel with playback controls in the topology header bar.
  The final-acceptance corrections added three scenarios: an entirely routine
  replay snapshot and a snapshot ending with routine events both settle to the
  honest completed state with the visible and accessible controls synchronized
  (no stranded `playing=true`); the summary discloses unretrieved history and
  server-side recorder loss explicitly; and a retrieval session's membership
  gaps and per-source issues are surfaced through the summary's own accounting.
  The suite grew to 137 with the Automatic Propagation History Retrieval
  follow-up: the
  Messages-row "View propagation" entry point exercised through the actual
  rendered button with real pointer input (one click selects the message, opens
  Live, and retrieves its retained history automatically — the Telemetry tab is
  never visited and the compact outcome is rendered in Live itself), automatic
  multi-page continuation within the explicit action and elapsed-time budgets (a
  six-page stream completes across automatic actions with the live collection
  cursors preserved; the action budget and the elapsed-time budget each stop a
  run honestly with pending work and offer Continue directly in Live, which
  resumes the SAME session — the stub's scripted telemetry mode gained an
  optional per-request delay to make the elapsed-time budget deterministic), the
  distinct empty / partial / unavailable outcomes (empty never claims
  non-propagation and prepares no replay; a reported gap never reports complete;
  an unobservable source never reports complete or plain-partial), in-flight
  progress visibility and selection-change isolation (the obsolete run cancelled,
  the delayed response never affecting the new message, no request fallout), and
  reuse of a usable completed session without redundant requests. The
  final-acceptance corrections then extended 137 to 145 scenarios, adding real
  browser regressions for the architect-reproduced defects: automatic retrieval
  WAITING for an in-flight live telemetry poll to release the shared request
  slot (event-driven handoff, honest waiting feedback, cancellation while
  waiting, no second polling loop and no overlapping requests); genuine
  elapsed-time-budget enforcement (the deadline checked before EVERY page
  request, monotonic clock, the run's one-shot timer aborting in-flight work
  through the existing cancellation mechanism — an overrunning request is the
  last one, never five requests under a 50 ms budget); honest outcome
  classification (an actual request failure is never reported as budget
  exhaustion — HTTP 503 retries and then a retriable `request_failed` outcome;
  an all-sources-unavailable session is never `not_retrieved`; an empty
  matching-event history never conceals unavailable sources or incomplete
  membership; cancellation is its own outcome); hidden-document cancellation
  refreshing the Live feedback and a per-run generation guard isolating a
  cancelled run from a restarted run of the SAME message (an obsolete
  continuation never stops or advances the newer run); replay preparation from
  newly retrieved history (an explicit View-propagation or Retry makes the
  retrieved history available in the prepared replay even while playback is
  already in Replay mode — a stale empty snapshot is refreshed once retrieval
  settles, while an ACTIVELY playing snapshot is never unpredictably mutated;
  speed and presentation preferences are preserved); and a healthy,
  source-consistent cluster-view end-to-end scenario (real message-row click →
  Live → retrieval → replay → animated recorded insertion between valid
  rendered replicas, with healthy3-style fixtures instead of the error-500
  cluster view). The boundary-condition corrections then extended 145 to 148
  scenarios: a budget expiry — or a cancellation — during the shared-slot wait
  BEFORE any retrieval session exists reports the preserved termination reason
  (`budget_exhausted` / `cancelled`, never `not_retrieved`, with a meaningful
  Retry); an obsolete slot waiter cannot corrupt a newer run (every shared-state
  mutation is guarded by run identity and obsolete waiters are cancelled
  immediately); and an empty matching-event history whose sources reported
  incomplete terminal outcomes (e.g. a reported gap) is classified `partial`
  with explicit disclosure — the completeness check precedes the empty verdict.
  Scenarios include: confirmed-message display
  after a 201 (pill badge, input cleared,
  telemetry filter focused on the new message ID), confirmed rows surviving server lists that
  lack them and ID-deduplicated merges, the pending submission guard, ambiguous
  network-failure handling (input preserved, warning banner, exactly one app-level POST —
  verified with a `window.fetch` spy; the stub simulates the failure with a redirect to a
  closed port so Chromium's network stack does not resend the POST), definitive-rejection
  input preservation (400), malformed AND unreadable success acknowledgments treated honestly
  (the server reported a 201 but the outcome is not confirmed; the warning survives, the input
  is preserved for the user to check the list before resubmitting, and no confirmed message is
  fabricated), acknowledgment field validation
  rejecting non-canonical UUIDv7 message IDs, missing/empty body and origin, and non-RFC3339
  created-at values (eight violation classes), intermediary-generated 5xx AND 503 classified as
  ambiguous (a 503 is exactly what an intermediary produces when the request never reached the
  replica, so the app cannot claim it is the replica's own definitive pre-admission refusal)
  while 4xx is definitive, stale error banners
  never overwriting a newer successful observation (the stale-response guard covers EVERY
  observable update — banners, the count label, and list data — not only successful responses),
  confirmed-message display surviving a first-list failure, delayed list responses never
  overwriting newer observations (monotonic list sequencing), bounded confirmed-message
  retention (count and lifetime), telemetry panel rendering (newest-first ordering, summary
  counts, message-ID filter and its explicit no-match state), authority classification
  distinguishing current / historical / unknown / lifecycle-disabled events against the
  aggregation's authority context, cross-poll dedup and client-side stream-restart detection,
  the honest disabled state, telemetry-piggyback coordination with the cluster view (one fetch
  per cluster-view load, no overlapping requests), incremental per-source cursor collection
  across polls (verified through the stub's recorded `after` request parameters, not fixture
  flags), bounded catch-up when a page truncates, persistent history-loss evidence surviving
  across catch-up rounds, the history interface returning independent deep copies, explicit
  omitted-older-snapshot accounting, partial membership reported distinctly from history
  gaps, forgotten collection state accounted for rather than silently claimed safe,
  membership churn with evicted-identity watermarks, document-visibility polling
  cancellation/resume, and the unified `.btn` class system across every button in the UI.

Performance is measured with Go benchmarks (`go test ./internal/gossip ./internal/telemetry
-bench . -benchmem`; raw output retained outside the repository): the recorder record path is
allocation-free — ~583–683 ns/op enabled, ~8.5–9.7 ns/op disabled, ~9–10 ns/op nil recorder,
~7.2–8.5 µs per snapshot read. Under 12-way parallel recording the non-blocking producer
contract drops rather than waits: successful recordings and contention-dropped attempts are
reported separately (~2,950–3,430 recorded of 20,000 attempts). On the actual outbound
replication path (one full delivery operation), telemetry enabled measures ~2.3–3.3 µs/op
versus ~0.9–1.4 µs/op disabled — a measurable ~1.4–1.5 µs contribution per delivery with zero
additional allocations; sampled per-operation latency in the harness shows enabled p50
~1.8–2.6 µs / p99 ~5.9–13.4 µs versus disabled p50 ~0.6–0.9 µs / p99 ~3.1–4.8 µs. The disabled
path measures within noise of the nil-recorder path. LIMITATIONS: in-process stub transport
(no network cost) and harness timer overhead; production replication-path p99 remains
UNVERIFIED — no zero-overhead or zero-degradation claim is made.

### Deterministic concurrency and race detection

Concurrency-sensitive code (lifecycle transitions, genesis finalization, peer-TLS reload, shutdown
ordering) is tested under the Go race detector (`make test-race`). The tests use deterministic
synchronization (barriers, channels, explicit tick drives) rather than sleeps, so a data race
reproduces reliably. The peer-TLS reload counter is material-change based (not tick based), and the
tests assert that directly.

## The Python operator-utility functional tests

`scripts/test_gossipgrid_3e_evidence.py` (run by `make test-evidence`) is a standard-library-only
`unittest` suite for the Stage 3E operator tool
`scripts/gossipgrid-3e-evidence.py`. It runs **96 tests** against local HTTP fixtures (real `http.server`
instances on localhost ports) and fake kubectl subprocesses that establish real localhost fixture
endpoints:

- **Timestamp exactness** — exact immutable timestamp comparison: equivalent instants with different
  UTC offsets, equivalent fractional values with different trailing-zero formatting, one-nanosecond
  and one-microsecond differences, invalid offsets (`+00:99`), and malformed/naive timestamps, all
  via integer arithmetic on whole-seconds + nine-digit fractional.
- **UUIDv7 validation** — canonical form, version 7, and RFC 4122 variant, using Python's stdlib
  `uuid` parser (not a handwritten shape check); rejects wrong version, non-RFC variant, uppercase,
  non-hex, and bad shape.
- **Replica and context validation** — exactly `gossipgrid-0`..`gossipgrid-4` required; rejects every
  other count/name set (including `--replicas 1` and unrelated pod names); validates `--replica`;
  resolves the intended K8s context once and passes that exact resolved context to every subprocess.
- **Port-forward subprocess path** — tests the *actual* `start_port_forward` function (doubles replace
  subprocess execution but do not bypass the function): exact resolved context + localhost-only
  port-forward arguments, an unrelated listener cannot satisfy a failed startup, a failed/interrupted
  startup reaps the created process, and each subprocess is registered for cleanup immediately after
  creation. A separate set of regressions uses **real local subprocesses** (not `StringIO`): a
  stand-in process emits the expected `Forwarding from 127.0.0.1:<port> -> 8080` line and remains
  live; a silent process emits no output and exceeds the startup deadline; a process that exits
  without establishing forwarding is detected. These tests exercise the same pipe configuration
  and startup parser used by production.
- **Convergence and pagination** — the actual `wait_for_convergence` loop accepts an initially
  incomplete matching subset (retry) and later a complete match (success); a genuinely inconsistent
  multi-page response is detected; the complete 5-replica set is required. The convergence deadline
  is checked before starting **each** replica's collection (a remaining budget of zero must not be
  interpreted as an unlimited request budget).
- **Journal and reference/evidence integrity** — incremental acknowledged-write journal preservation
  after a failed later POST, no additional POST attempts after an ambiguous write, a final mismatching
  dataset cannot produce success, and the loaded reference records (IDs + immutable fields) are
  validated.
- **Evidence boundaries** — create-and-capture Pod-UID recheck (an unchanged, non-empty UID is
  required before saving the creation replica's evidence); run-directory reuse rejection (a
  caller-supplied `--run-id` pointing to an existing directory is refused before any message
  creation); the `total` pagination response field must be an actual nonnegative integer (a string,
  bool, negative, or float is rejected, not silently coerced); and the per-replica convergence
  deadline check (a deadline that elapses while a replica's collection runs must refuse the next
  replica's collection rather than letting it run past the overall deadline).

**How the fixtures work:** each test spins up real `http.server` instances bound to deterministic
localhost ports. Fake kubectl subprocesses (doubled `subprocess.Popen`) emit the
forwarding-startup line with the fixture's actual port and stay alive; the real
port-forward orchestration runs (the HTTP endpoints are derived from the PortForward's
actual `local_port` — no monkey-patching of the base-URL mapping). Every fixture
server's socket is closed via `server_close` after shutdown (so no unclosed-socket
`ResourceWarning` leaks); `ResourceWarning` is escalated to an error in the test run,
and the suite passes cleanly. The suite uses `python3 -B` (no bytecode compilation)
so it leaves no `__pycache__`/`.pyc` artifacts in the working tree.

Why this layer matters: the operator tool is what the human runs against a live cluster during Stage
3E. A defect here (a discarded fractional-second digit, a wrong port-forward argument, a retried
ambiguous write) would corrupt the evidence or break the verification run in a way the Go suite cannot
see. This layer is the functional regression coverage for that operator path.

## Helm rendering and deployment validation

- `make helm-lint` — lints the GossipGrid Helm chart (`deploy/helm/gossipgrid`) with `helm lint`
  (read-only, no cluster).
- `make helm-template` — renders the chart with `helm template` and verifies the output is non-empty
  and parses as YAML.
- `make deploy-checks` — runs the chart regression checks
  (`deploy/helm/gossipgrid/tests/deploy_checks.sh`): StatefulSet/headless Service DNS compatibility,
  per-pod certificate identity (cert-manager CSI), VSO manifest schema, Argo CD values references,
  Secret rotation without subPath, no public peer exposure, and NetworkPolicy ingress restrictions.

Why this layer matters: the Kubernetes packaging is a deliverable. A chart that renders but is missing
a NetworkPolicy, or that re-exposes a peer port publicly, would not be caught by the application
tests. These checks validate the *rendered* manifest without needing a cluster.

## Documentation and diagram validation

- `make docs-lint` — lints all repository Markdown with goldmark-lint (config: `.markdownlint-cli2.yml`);
  read-only, fails on violations.
- `make diagrams-check` — verifies the native Mermaid blocks embedded in the documentation match the
  authoritative `docs/diagrams/*.mmd` sources (source-sync check), plus malformed-note and
  adjacent-artifact-link checks, and self-test fixtures.
- `make diagrams-render` — level 2: renders every canonical `.mmd` source to a *temporary* directory and
  verifies the outputs are non-empty; it never touches the committed outputs.

Why this layer matters: the documentation is the primary learning surface for the project. Keeping the
embedded diagrams in sync with their `.mmd` sources and the Markdown lint-clean prevents the docs from
drifting from the code they describe.

## CI and the artifact-free QA pipeline

`make qa` is **validation only**: it must not modify any tracked file. It runs, in order:

- `fmt-check`, `go vet`, `golangci-lint`, `gosec`
- `docs-lint`, `diagrams-check`
- `helm-lint`, `deploy-checks`
- `go test` and `go test -race` (all Go tests: unit and integration)
- `test-evidence` (the Python operator-utility functional tests)
- `test-version-injection`, `test-deploy-pipefail`, `test-coverage-makexpansion` (regression tests)

Diagram *generation* (`make architecture`) writes committed SVG/PNG and is deliberately **not** part of
`qa` (render validation is the separate, read-only `make diagrams-render`). `make build` compiles the
persistent binary; `make clean` removes it. Neither is part of `qa`, so a QA run never leaves a binary
or regenerated diagram behind.

## CI execution structure

The two CI systems map the `make qa` constituent checks onto their execution models differently:

**GitHub Actions** (`.github/workflows/ci.yml`) — the checks are split into **concurrent jobs**:

| Job | Makefile targets |
| --- | --- |
| `static-checks` | `fmt-check`, `vet`, `lint`, `security` (gosec), `security-deps` (govulncheck), `docs-lint`, `diagrams-check`, `helm-lint`, `deploy-checks` |
| `go-tests` | `test` (browser suite explicitly skipped via `GOSSIPGRID_SKIP_BROWSER_TESTS=1`) |
| `go-tests-race` | `test-race` (browser suite explicitly skipped) |
| `browser-tests` | `test-browser` — the **required** frontend behavioral gate: Node.js (pinned `actions/setup-node`) and Chrome are provisioned/verified explicitly; `GOSSIPGRID_REQUIRE_BROWSER_TESTS=1` turns every prerequisite, launch, results, and scenario failure into a hard failure; `-count=1` forces a **fresh** execution (a cached result from an earlier run is never accepted as the gate); result-set completeness is validated — the results must contain exactly the 148 harness-defined scenarios with unique nonempty names, so a truncated results file holding only successful scenarios fails |
| `tools` | `test-evidence`, `test-version-injection`, `test-deploy-pipefail`, `test-coverage-makexpansion` |
| `build` (gated on all five) | `build` |

The five validation jobs run **concurrently** on separate `ubuntu-latest` runners; the `build` job
starts only after all five pass. No job runs the `make qa` aggregate — the constituent targets are
invoked directly, so no check is executed twice. The browser behavioral suite runs **exactly once**
per pipeline (in `browser-tests`); the general test jobs set the skip flag so it is not executed
redundantly even though the runner's prerequisites may happen to be present.

The browser prerequisite policy has three modes (environment-selected, regression-tested by
`TestBrowserTestPolicy` in `internal/web`): **optional** (default — the suite skips with an explicit
reason when Node.js ≥ 22 or Chrome is absent, so backend developers need neither), **required**
(`GOSSIPGRID_REQUIRE_BROWSER_TESTS=true` — used by the CI gate), and **skipped**
(`GOSSIPGRID_SKIP_BROWSER_TESTS=true` — used where the suite runs exactly once elsewhere in the
same pipeline). Setting both required and skip is a contradiction and fails. The `make test-browser`
invocation passes `-count=1`, so the required gate always executes a **fresh** run (a cached result
is never accepted). Result-set **completeness** is validated in every mode: the harness results must
contain exactly the 148 harness-defined scenarios with unique nonempty names, so a truncated results
file holding only successful scenarios fails (`TestBrowserScenarioResultValidation` pins the
validation rules).

**GitLab CI** (`.gitlab-ci.yml`) — the runner executes one job at a time, so splitting `make qa`
into multiple jobs would multiply container preparation and tool installation without reducing
elapsed time. The single `qa` job runs `make security-deps` (govulncheck; separate step because it
needs network access to the vulnerability database, which `make qa` itself must not require) and
then `make qa` (all other checks in one process), followed by the sequential `build` job (which
installs only minimal CGO dependencies — no lint tools or Helm). Go module and build caches are
stored on the runner's persistent `/cache` volume.

**Where optional skips remain possible:** the browser behavioral suite skips on the GitLab runner
(no Node.js/Chrome there, by design — the constrained runner is not loaded with a duplicate browser
gate) and in any local `make test` / `make qa` run on a machine without Node.js ≥ 22 or Chrome. A
green GitLab pipeline therefore does NOT establish that the browser suite executed; only the
GitHub `browser-tests` job does. Everything else (Go unit + integration + race, lint, security,
docs, diagrams, Helm, deploy checks, Python utility tests) runs in both pipelines.

**Caching:**

- **GitLab** — `GOMODCACHE=/cache/go-mod` and `GOCACHE=/cache/go-build` point Go's module cache
  and build cache at the runner's persistent `/cache` volume (outside the repository working
  tree). No GitLab cache entries (compress/extract) are used: the volume is already persistent,
  so archives would only add overhead on the constrained machine. The resolved locations are
  printed via `go env` in each job's `before_script` for pipeline-log visibility.
- **GitHub Actions** — `actions/setup-go` (v7) caches both the Go module cache and the build
  cache natively, keyed by the hash of `go.sum` (`cache-dependency-path: go.sum`). Each concurrent
  job restores its own cache independently; the four jobs do not share or merge cache state.
  No additional `actions/cache` steps are used.
- **Tool installs** — `golangci-lint`, `gosec`, `goldmark-lint` (GitLab `before_script` / GitHub
  workflow steps), and `helm` (GitLab `before_script` only, pinned tarball). The Go module cache
  ensures the tools' dependencies are not re-downloaded.

**Timing visibility:** each CI job prints its elapsed seconds on completion (e.g.
`go-tests-race: 142s (exit 0)`), so subsequent pipeline runs can identify remaining bottlenecks
from the job log without external tooling.

**Test timeout policy:** `make test`, `make test-race`, `make coverage`, and `make coverage-html`
all pass `-timeout $(GO_TEST_TIMEOUT)` to `go test`. The default is **15m** (900s) per package,
up from Go's built-in default of 10m (600s). The rationale is the observed GitLab CI failure on
commit `9cb35b4e` (2026-12-03): `make qa` failed after 849s because the `cmd/gossipgrid` package
exhausted Go's default 600s package-test timeout during test execution. The 900s default
was introduced to provide additional headroom. GitLab CI now overrides it to **30m** per
package: on 2026-12-06 the normal
`cmd/gossipgrid` suite exhausted 900s while the next test was initializing a SQLite fixture
(the active test had run for 0s). This gives the constrained runner more cumulative execution
budget without extending individual operation deadlines or relaxing any assertion. The local and
GitHub default remains 15m. The new GitLab ceiling is pending remote verification; the timeout
trace alone does not establish a deadlock or the underlying performance bottleneck.
`GO_TEST_TIMEOUT=0` disables the package timeout and is not recommended for CI.

Why this layer matters: the same Makefile targets work on macOS (local) and Linux (CI), and the
artifact-free guarantee means a green CI is a *verification* result, not a side-effect on the
repository. `make qa` remains the complete local validation command; CI decomposes the same
constituent checks for parallelism (GitHub) or preserves the aggregate (GitLab).

## Actual Kubernetes verification (Stage 3E) — complete

The Go and Python suites above never touch a live cluster. The live-Kubernetes verification is the
[Stage 3E verification runbook](stage-3e-verification.md): it uses the operator tool
(`scripts/gossipgrid-3e-evidence.py`) to establish a 5-replica `gossipgrid-3e` StatefulSet, capture an
immutable 130-message reference dataset, replace replicas, and verify that every surviving replica
converges to the same dataset through the lifecycle-enabled reconstruction path. **Stage 3E is
complete** (2026-12-03; all three experiments passed; see the
[execution results](stage-3e-results.md)). The exercised workflow (cluster establishment, ordinary
replica reconstruction, and genesis seed reconstruction) is cluster-verified. Individual retry,
source failover, failure, and catastrophic-recovery scenarios have not been exercised in Kubernetes
(see the [limitations](stage-3e-results.md#observations-and-limitations)).

## Reproducing the tests

```sh
# Go unit + integration tests
make test

# Go unit + integration tests under the race detector
make test-race

# Python operator-utility functional tests (Stage 3E evidence tool)
make test-evidence

# The full artifact-free validation suite (what CI runs)
make qa

# The frontend browser behavioral suite with prerequisites REQUIRED
# (fails on missing Node.js >= 22 / Chrome; this is the CI browser gate)
make test-browser

# Known-vulnerability assessment (govulncheck; needs network for the vuln DB;
# runs under the SAME FIPS/CGO/build-tag configuration as the production
# build: GOFIPS140 from FIPS_MODULE, CGO_ENABLED=1, sqlite_omit_load_extension)
make security-deps

# Statement coverage (module-wide; artifacts written to a per-run temp dir
# outside the repo — the authorized .qwen/work workspace is also allowed)
make coverage

# Source-level HTML coverage report (same artifact policy as `make coverage`)
make coverage-html
```

`make coverage` and `make coverage-html` run the instrumented Go suite with `-race -covermode=atomic
-coverpkg=./...` and write the profile (and HTML report) to a per-run temporary directory under
`${TMPDIR:-/tmp}`, **outside** the repository working tree. The single exception is the explicitly
authorized, Git-ignored `.qwen/work` subtree (the project-local workspace): `scripts/coverage_outdir.sh`
accepts a base resolving under `.qwen/work` only when that directory canonicalises to its literal path
under the canonical repository root, so a symlinked `.qwen/work` never opens the exception and ordinary
repository directories remain prohibited. The helper regression (`scripts/test_coverage_makexpansion.sh`,
run by `make test-coverage-makexpansion` inside `make qa`) is deterministic under any TMPDIR
configuration: bare `mktemp -d` is never used (macOS mktemp ignores an ambient TMPDIR without a
template while GNU mktemp honours it), every synthetic repository and temporary base is an explicit
subdirectory of ONE scratch directory created with an explicit mktemp template under the ambient
temporary base — the authorized `.qwen/work` workspace in the project-local configuration — external-
versus-internal behavior is tested against isolated synthetic repositories with sibling bases, every
created coverage directory is captured, canonical-path verified, removed, and its removal verified,
and the ambient TMPDIR is printed in the run banner so the configuration is recorded rather than
assumed from the exit code. Verified 2026-12-06 under both the project-local TMPDIR and a genuinely
external one (41/41 checks each). They print the native coverage profile
path, the HTML report path (for `make coverage-html`), the overall statement coverage, and (for
`make coverage`) a per-package table derived from the **same** profile via `scripts/coverage_summary.sh`.
Both targets check directory creation success,
propagate failures from the instrumented tests, summary generation, and HTML generation, and never
report success after a failed command. They are not part of `make qa` (which must not run the Go
suite a third time solely for coverage), and they do not modify tracked sources or create persistent
binaries.

## Measured statement coverage

Recorded **2026-12-06** against HEAD `3d4dc6e` (branch `main`) plus the **uncommitted
Milestone 6B Stage 2 engineering-closure working-tree changes** (browser CI gate, telemetry
configuration tests, composition-root wiring tests, lifecycle reason-code vocabulary, and
dependency updates). The measurement is `make coverage` from that tree.

- Go toolchain: `go1.27.4 darwin/amd64`
- FIPS config: `GOFIPS140=v1.0.0` (FIPS-enabled build), `CGO_ENABLED=1`
- Build tags: `-tags sqlite_omit_load_extension`
- Coverage mode: `atomic` (concurrent-safe; the default under `-race`)
- **Command:** `go test -tags sqlite_omit_load_extension -race -covermode=atomic
  -coverpkg=./... -coverprofile=<tmp>/coverage.out ./...` — the overall figure is the `go tool cover
  -func` `total:` line, i.e. a **statement-weighted** total (not an arithmetic average of the
  per-package percentages).
- Measurement scope: **combined unit + integration** (the integration suite is included; no `-short`).
- The per-package table below is derived from the **SAME** atomic coverage profile (not a separate
  per-package run). Statements are grouped by actual Go package (including
  `internal/lifecycle/genesis` and `internal/lifecycle/k8smetadata` separately). Each unique
  instrumented block (deduplicated by file:position) contributes its **statement count** to the
  package total; a block is covered when any of its duplicates has a positive hit count.

**Overall module-wide statement coverage: 76.7%** (statement-weighted, from `go tool cover -func`).

| Package | Covered statements | Total statements | Coverage | Δ vs 2026-12-02 baseline |
| --- | --- | --- | --- | --- |
| `cmd/gossipgrid` | 388 | 1014 | 38.3% | +5.1 pp |
| `internal/antientropy` | 1581 | 1998 | 79.1% | +0.3 pp |
| `internal/auth` | 266 | 329 | 80.9% | unchanged |
| `internal/config` | 349 | 467 | 74.7% | +1.5 pp |
| `internal/discovery` | 254 | 274 | 92.7% | unchanged |
| `internal/gossip` | 416 | 461 | 90.2% | +2.9 pp |
| `internal/lifecycle` | 1660 | 2105 | 78.9% | +0.6 pp |
| `internal/lifecycle/genesis` | 178 | 240 | 74.2% | unchanged |
| `internal/lifecycle/k8smetadata` | 124 | 146 | 84.9% | unchanged |
| `internal/peertls` | 1208 | 1484 | 81.4% | +1.8 pp |
| `internal/retention` | 90 | 95 | 94.7% | unchanged |
| `internal/server` | 144 | 169 | 85.2% | +1.2 pp |
| `internal/store` | 364 | 495 | 73.5% | unchanged |
| `internal/telemetry` | 322 | 355 | 90.7% | **new package** (Stage 2) |
| `internal/web` | 589 | 705 | 83.5% | +19.2 pp |
| **Total (statement-weighted)** | **7933** | **10337** | **76.7%** | **+2.3 pp** |

### Comparison to the 2026-12-02 baseline

The previous measurement (2026-12-02, HEAD `54c0532`) recorded **74.4%** (6808/9152
statement-weighted). It **predates Milestone 6B Stages 1–2** (committed 2026-12-04 and
2026-12-05): it has no `internal/telemetry` row, and its `internal/web` row (144/224 statements)
predates the cluster-view and telemetry-aggregation code. The total instrumented-statement count
therefore grew from 9152 to 10337 between the two measurements.

The honest reading of the comparison:

- `internal/web` (+19.2 pp) and `cmd/gossipgrid` (+5.1 pp) improved the most, but part of that
  delta is compositional: the new M6B code landed **with** its regression tests (cluster-view
  bounds, telemetry aggregator, endpoint security, wiring tests), so the new statements arrive
  largely covered. This is not a like-for-like regression-test improvement on the same code.
- `internal/telemetry` enters at **90.7%** from its first measurement (recorder and
  ring/cursor reference-model tests, wire format, incremental stream semantics, disabled-state
  behavior).
- Unchanged rows (auth, discovery, genesis, k8smetadata, retention, store) confirm the measurement
  methodology is stable across runs.
- The module total rose **74.4% → 76.7%** (+2.3 pp) with the instrumented surface growing by
  ~13%. No package regressed.
- Isolating the closure work itself: a refresh measurement taken at the start of the Stage 2
  closure work (same HEAD `3d4dc6e`, before the closure test additions) recorded **75.7%**
  (7824/10335). The closure work accounts for the remaining **~+1.0 pp**, concentrated exactly
  where it was aimed: `cmd/gossipgrid` 31.4% → 38.3% (composition-root wiring tests) and
  `internal/config` 70.3% → 74.7% (telemetry configuration tests + the 32-bit narrowing guard).

The baseline profile and log are retained outside the repository (operator evidence workspace);
the final profile is likewise retained there (`coverage-final.out`).

### Historical baseline (2026-12-02, HEAD `54c0532`)

Recorded before Milestone 6B Stages 1–2; superseded by the measurement above but retained for
trend comparison. Same methodology and toolchain. Overall **74.4%** (6808/9152,
statement-weighted).

| Package | Covered statements | Total statements | Coverage |
| --- | --- | --- | --- |
| `cmd/gossipgrid` | 307 | 926 | 33.2% |
| `internal/antientropy` | 1562 | 1983 | 78.8% |
| `internal/auth` | 266 | 329 | 80.9% |
| `internal/config` | 325 | 444 | 73.2% |
| `internal/discovery` | 254 | 274 | 92.7% |
| `internal/gossip` | 391 | 448 | 87.3% |
| `internal/lifecycle` | 1636 | 2090 | 78.3% |
| `internal/lifecycle/genesis` | 178 | 240 | 74.2% |
| `internal/lifecycle/k8smetadata` | 124 | 146 | 84.9% |
| `internal/peertls` | 1036 | 1302 | 79.6% |
| `internal/retention` | 90 | 95 | 94.7% |
| `internal/server` | 131 | 156 | 84.0% |
| `internal/store` | 364 | 495 | 73.5% |
| `internal/web` | 144 | 224 | 64.3% |
| **Total (statement-weighted)** | **6808** | **9152** | **74.4%** |

### What native Go statement coverage means

Go's coverage tool instruments each **basic block** (a sequence of statements with a single entry
and exit point) and records, for each block, the **number of instrumented statements** it contains
and the number of times the block was executed. A block is "covered" when it was executed at least
once. The coverage percentage is computed as **covered statements / total statements**, where each
block contributes its statement count (not 1 per block). This is **statement coverage**: it measures
the execution of instrumented statements. It is **not line coverage** (a line may contain multiple
statements or a statement may span multiple lines), and it is **not branch coverage** (a statement
that is executed may still take the wrong branch). The `go tool cover -func` `total:` line is the
authoritative statement-weighted total for the module.

### Why a unit-only measurement is not yet available

The integration tests live in `cmd/gossipgrid/*_integration_test.go` (and a few `internal/*` packages).
Only one of them uses `testing.Short()`; there is no uniform build tag or short-mode convention that
cleanly partitions unit from integration tests across the module. Separating them would require
reorganizing the test layout (moving the integration suite or adding build tags), which is out of scope
for this stage. The primary measurement is therefore reported as **combined unit + integration
statement coverage** — this is the honest scope, and the numbers above were read from the actual
profile, not inferred from filenames.

## What statement coverage does and does not tell you

**Statement coverage measures the execution of instrumented statements, not whether they were correct.**

- **It is not branch coverage.** A statement that is executed may still take the wrong branch; a
  100% statement-covered function can miss a mis-ordered condition. GossipGrid's race tests and
  authorization regression tests target exactly these "executed but wrong" cases.
- **It is not a correctness or security score.** The security model (session-bound CSRF, epoch
  fencing, authorization-bound promotion) is validated by specific regression tests, not by the
  percentage of lines touched. A low number on `cmd/gossipgrid` (38.3%) reflects composition-root
  wiring and startup code that is hard to unit-drive, not an untested security property — the auth
  and authorization paths are regression-tested, and the browser-facing handlers are covered by the
  required behavioral suite.
- **It is not assertion quality.** Coverage counts *execution*, not whether an assertion actually
  checked the right invariant. Two tests can cover the same lines with very different assertion
  value.
- **Go coverage ≠ Python utility results ≠ live Kubernetes verification.** The Go percentage says
  nothing about the operator tool (a separate track, 96 functional tests) or about whether a live
  cluster reconstructs (Stage 3E, **complete** (2026-12-03); see
  [execution results](stage-3e-results.md)). Conflating them would overstate confidence.

These numbers are reported without arbitrary thresholds: they are a measured baseline for trend, not a
gate. No threshold is enforced in `make qa`.

## Milestone completion standard

Before a milestone or stage is described as complete, walk the milestone completion
checklist and status-terminology ladder in
[development-plan.md](development-plan.md#milestone-completion-standard) and record the
outcome of each applicable item. In particular: a passing CI pipeline is not evidence
that an optional skipped test executed, and coverage baselines are refreshed at
milestone boundaries (not after every minor correction).
