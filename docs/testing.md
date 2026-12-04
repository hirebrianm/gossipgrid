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

### Deterministic concurrency and race detection

Concurrency-sensitive code (lifecycle transitions, genesis finalization, peer-TLS reload, shutdown
ordering) is tested under the Go race detector (`make test-race`). The tests use deterministic
synchronization (barriers, channels, explicit tick drives) rather than sleeps, so a data race
reproduces reliably. The peer-TLS reload counter is material-change based (not tick based), and the
tests assert that directly.

## The Python operator-utility functional tests

`scripts/test_gossipgrid_3e_evidence.py` (run by `make test-evidence`) is a standard-library-only
`unittest` suite for the Stage 3E operator tool
`scripts/gossipgrid-3e-evidence.py`. It runs **95 tests** against local HTTP fixtures (real `http.server`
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

- `make docs-lint` — lints all repository Markdown with goldmark-lint (config: `.markdownlint.yml`);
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
| `static-checks` | `fmt-check`, `vet`, `lint`, `security`, `docs-lint`, `diagrams-check`, `helm-lint`, `deploy-checks` |
| `go-tests` | `test` |
| `go-tests-race` | `test-race` |
| `tools` | `test-evidence`, `test-version-injection`, `test-deploy-pipefail`, `test-coverage-makexpansion` |
| `build` (gated on all four) | `build` |

The four validation jobs run **concurrently** on separate `ubuntu-latest` runners; the `build` job
starts only after all four pass. No job runs the `make qa` aggregate — the constituent targets are
invoked directly, so no check is executed twice.

**GitLab CI** (`.gitlab-ci.yml`) — the runner executes one job at a time, so splitting `make qa`
into multiple jobs would multiply container preparation and tool installation without reducing
elapsed time. The single `qa` job runs `make qa` (all checks in one process), followed by the
sequential `build` job (which installs only minimal CGO dependencies — no lint tools or Helm).
Go module and build caches are stored on the runner's persistent `/cache` volume.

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
exhausted Go's default 600s package-test timeout during test execution. The new 900s default
provides additional headroom pending CI verification on the constrained runner. The value is
configurable: override with `GO_TEST_TIMEOUT=30m` for a larger budget or `GO_TEST_TIMEOUT=0`
to disable (0 means no timeout; not recommended for CI). This is a finite, documented ceiling —
it is not a relaxation of test behavior. Local macOS measurements and GitLab runner
measurements are distinct; the timeout was chosen from the observed runner failure, not from
local timing.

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

# Statement coverage (module-wide; artifacts written to a temp dir outside the repo)
make coverage

# Source-level HTML coverage report (artifacts written to a temp dir outside the repo)
make coverage-html
```

`make coverage` and `make coverage-html` run the instrumented Go suite with `-race -covermode=atomic
-coverpkg=./...` and write the profile (and HTML report) to a per-run temporary directory under
`${TMPDIR:-/tmp}`, **outside** the repository working tree. They print the native coverage profile
path, the HTML report path (for `make coverage-html`), the overall statement coverage, and (for
`make coverage`) a per-package table derived from the **same** profile via `scripts/coverage_summary.sh`.
Both targets check directory creation success,
propagate failures from the instrumented tests, summary generation, and HTML generation, and never
report success after a failed command. They are not part of `make qa` (which must not run the Go
suite a third time solely for coverage), and they do not modify tracked sources or create persistent
binaries.

## Measured statement coverage

Recorded **2026-12-02** against HEAD `54c0532` (branch `main`). The measurement
**includes uncommitted changes** (the Stage 3E preparation work is in the working tree
at the time of measurement).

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

**Overall module-wide statement coverage: 74.4%** (statement-weighted, from `go tool cover -func`).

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
  percentage of lines touched. A low number on `internal/web` (64.3%) reflects UI handlers that are
  hard to unit-drive, not an untested security property — the auth paths are regression-tested.
- **It is not assertion quality.** Coverage counts *execution*, not whether an assertion actually
  checked the right invariant. Two tests can cover the same lines with very different assertion
  value.
- **Go coverage ≠ Python utility results ≠ live Kubernetes verification.** The Go percentage says
  nothing about the operator tool (a separate track, 95 functional tests) or about whether a live
  cluster reconstructs (Stage 3E, **complete** (2026-12-03); see
  [execution results](stage-3e-results.md)). Conflating them would overstate confidence.

These numbers are reported without arbitrary thresholds: they are a measured baseline for trend, not a
gate. No threshold is enforced in `make qa`.
