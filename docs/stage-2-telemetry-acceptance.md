# Stage 2 telemetry — live deployment acceptance checklist

This is the operator-facing acceptance checklist for the live deployment of
Milestone 6B Stage 2 (bounded native cluster telemetry) into the canonical
lifecycle-enabled Kubernetes deployment. It is a reusable PLAN, not a record.

**The 2026-12-06 acceptance run was executed against the canonical deployment**
(revision `bac007a97aadb29340bced0647045f4d20652497`). The results are recorded in
[stage-2-telemetry-results.md](stage-2-telemetry-results.md), which is the authoritative
results page. The per-section breakdown of what was exercised and what remains
outstanding is in [§5 Acceptance-run outcome](#5-acceptance-run-outcome-2026-12-06) below.

The checklist itself is retained unchanged in substance so that it can be reused for a
future acceptance run. No result in this document may be claimed until an operator
actually performs the step and retains the evidence.

Scope notes:

- Destructive experiments (pod deletion storms, node drains, simultaneous
  multi-replica loss) and broader fault-tolerance testing are OUT of the initial
  acceptance run unless separately authorized.
- The synthetic transport benchmarks in the repository measure in-process
  recorder and delivery paths; the user-observed metrics this checklist collects
  (browser submission latency, observed cross-replica convergence time) do NOT
  establish the internal replication-path p99, which remains unverified until
  measured directly. Do not claim a production p99 figure from this checklist
  alone.
- Evidence (screenshots, JSON responses, timings) should be retained outside
  the repository (operator workspace), not committed.

## 1. Deployment safety (pre-upgrade and upgrade)

1. Both CI pipelines (GitHub Actions and GitLab CI) pass for the exact
   revision being deployed, including the required browser-tests gate on
   GitHub (a green pipeline must include an actual required browser-suite
   execution — see the CI structure in `docs/testing.md`).
2. The image is published immutably: record the image reference BY DIGEST
   (`repo@sha256:...`). Note that CI does NOT build the deployed container
   image — publication is a manual `make image` + push — so the provenance
   record must establish, for the manually published image, the application
   revision (git commit) it was built from AND its immutable digest, and
   confirm the deployed pods run exactly that digest. Never claim the digest
   "matches a CI-built artifact", and never deploy `latest` or a mutable tag.
3. Record provenance: application revision (git commit) and Helm chart
   revision/values used for the deployment (GitOps commit).
4. Telemetry is enabled through GitOps values only
   (`telemetry.enabled: true`, optionally `telemetry.capacity` /
   `telemetry.retention`) — never by hand-editing the live StatefulSet.
5. Pre-upgrade: verify the existing cluster is healthy and the authority is
   intact:
   - 5/5 READY replicas, zero recent restarts.
   - Lifecycle state READY on every replica (Cluster View shows epoch
     consistency).
   - The authoritative cluster-metadata ConfigMap exists and is unchanged
     (no genesis grant or finalization is re-run as part of this upgrade).
6. The rollout replaces replicas SEQUENTIALLY (StatefulSet RollingUpdate,
   ordinal order), and after EACH replacement:
   - the new replica becomes READY (with `initialSync.enabled: true` this
     means initial synchronization completed),
   - cluster identity and epoch are unchanged (no new genesis, no epoch
     bump),
   - the actual stored immutable records on surviving replicas are unchanged —
     compare the message records themselves (IDs and content), NOT merely a
     message count (a count can coincide while the records differ). Reuse the
     existing evidence utilities (`scripts/gossipgrid-3e-evidence.py`) where
     applicable for record-level capture and comparison.
7. Confirm no genesis grant or finalization Job was created or re-run during
   the upgrade (the chart never does this automatically; verify no new Jobs
   appeared: `kubectl -n gossipgrid get jobs`).

## 2. Telemetry correctness (post-upgrade, all replicas)

For each check, use the authenticated web UI (`https://<publicFQDN>`) and/or
the authenticated `/api/telemetry` endpoint per replica.

1. All available replicas return a valid telemetry observation (the
   aggregation lists every replica; no replica is silently missing without an
   explicit unavailable/missing accounting).
2. Submit a message in the browser: successful creation appears IMMEDIATELY
   in Messages (confirmed row, before any server list refresh).
3. Actual message-creation and replication events are visible in the telemetry
   panel (creation event on the admitting replica; delivery/inbound activity
   correlating on other replicas).
4. Message-ID filtering works: filtering the panel by the new message's ID
   shows only events for that message.
5. Creation-event identity semantics are correct: the local
   message-creation event identifies the ADMITTING REPLICA (the local
   principal that accepted the message), NOT an authenticated human principal
   — the single-administrator password login does not create per-human
   identities, so no check may claim or require a human user identity on the
   creation event. Peer delivery/inbound events carry the authenticated mTLS
   peer identity, never a message-body field.
6. Duplicate receptions are NOT mistaken for new insertions: the same message
   received again via gossip/anti-entropy is recorded with the duplicate
   outcome, and the retained-insertion count does not increase.
7. History gaps and event losses are explicit: if the ring buffer evicts or
   drops events (contention drops are accounted separately), the panel shows
   the explicit loss/gap accounting — never a silently complete-looking
   history.
8. Incremental collection retrieves retained history across polls: submit
   several messages over consecutive poll intervals; each poll returns only
   new events (cursor-based), and previously seen events are not re-delivered
   as new.
9. Observer changes (the browser hitting different replicas behind the
   Service/load balancing) do NOT reset unrelated source streams: cursors are
   per-source; switching which replica answered must not cause unrelated
   replicas' events to be treated as new or lost.
10. A replica restart produces a NEW stream identity for that replica (the
    client detects the restart explicitly rather than treating the new stream
    as a continuation). Verify by restarting one replica
    (`kubectl -n gossipgrid delete pod gossipgrid-<n>` — a single, authorized
    replacement, within the sequential rollout rules above) and observing the
    stream-restart indication.
11. Telemetry-disabled or unavailable states are represented honestly: the
    panel shows an explicit disabled/unavailable state (never an empty
    "healthy" panel). Verify on at least one replica where telemetry is off
    (e.g. a not-yet-upgraded replica during a partial rollout, if applicable)
    or by temporarily observing the documented disabled semantics.

## 3. Resource and performance evidence

1. Record CPU and memory consumption per replica before and after enabling
   telemetry (`kubectl -n gossipgrid top pods`), during normal operation and
   during a diagnostic-collection burst (several browsers polling
   `/api/telemetry` + `/api/clusterview`).
2. Record diagnostic request latency (`/api/telemetry` response times as
   observed by the browser network panel or curl timings through the
   Gateway) at idle and under polling load.
3. Recorder retention and eviction accounting: with the default 1024-event
   capacity, generate enough events to wrap the buffer and confirm the panel
   shows bounded retained history with explicit loss accounting (no
   unbounded growth; `kubectl top` memory stays within the container limit).
4. Contention-dropped events: under a diagnostic burst, recorded vs
   dropped counts remain separately visible (the non-blocking producer drops
   rather than blocks replication).
5. Availability during diagnostic collection: replicas stay READY and
   continue serving messages and peer traffic while telemetry is being
   collected from all replicas concurrently.
6. Actual replication convergence behavior: submit N messages, watch them
   propagate; record the observed convergence time across the 5 replicas.

### Bounded telemetry-disabled vs telemetry-enabled comparison

A practical, repeatable comparison (no destructive experiments):

1. Baseline window (telemetry disabled — the pre-upgrade state or a replica
   running without telemetry): measure for a fixed window (e.g. 10 minutes of
   normal operation plus a fixed synthetic load: K message submissions):
   CPU/memory (`kubectl top`), submission latency (browser-observed 201
   timing), convergence time for the K messages.
2. Enabled window (after the upgrade): identical procedure, identical load.
3. Compare and record the deltas honestly. The repository's synthetic
   benchmarks show a small per-delivery telemetry contribution (~1.4–1.5 µs
   in-process) but say NOTHING about production p99; do not claim zero
   degradation without this measured comparison.
4. The two windows MUST be compared at the SAME application revision:
   toggling `telemetry.enabled` on one revision isolates the telemetry
   contribution. Comparing a telemetry-disabled OLDER revision against a
   telemetry-enabled NEWER revision is a cross-version comparison — it
   conflates the telemetry effect with every other change between the two
   revisions and must be labelled as such, never presented as a telemetry
   disabled/enabled comparison.
5. Interpret the recorded numbers within their limits: submission latency is
   browser-observed end-to-end admission time, and convergence time is
   observed propagation across replicas. NEITHER establishes the internal
   replication-path p99 with telemetry enabled; record that figure as
   unverified unless measured directly.

### Stop conditions

Abort the acceptance run and preserve evidence if any of these occurs:

- A replica fails to become READY after replacement (beyond the documented
  startup/initial-sync budget), or enters RECOVERY_REQUIRED / DEGRADED.
- Epoch changes, a genesis path is taken, or the metadata ConfigMap is
  modified during the run.
- Stored messages are lost (a message submitted before the run is missing
  from surviving replicas after convergence).
- The telemetry endpoint returns errors, hangs, or unbounded responses
  (response size/time limits are violated).
- Container memory approaches its limit, or OOM kills / restart loops occur
  with telemetry enabled.
- Peer traffic or message admission is observably impaired while telemetry is
  enabled (telemetry is strictly observational by design).

## 4. Acceptance record

Record each executed acceptance run in the milestone documentation: date,
revision, image digest, chart/values revision, measured numbers, evidence
locations, and any deviations. A scoped live verification may be recorded
for the scenarios actually exercised and accepted, provided all outstanding
checks and limitations are identified. Do not claim full operational or
performance acceptance until every applicable check has been satisfied.
See the milestone terminology in `docs/development-plan.md`.

The record for an executed run lives in
[stage-2-telemetry-results.md](stage-2-telemetry-results.md) — never inline in this
checklist, so that this document stays reusable across runs.

## 5. Acceptance-run outcome (2026-12-06)

The run was executed against the canonical deployment on 2026-12-06 at revision
`bac007a97aadb29340bced0647045f4d20652497` (image digest
`sha256:4bbdbc738ba8fb42759c27c46ef6e109edd4842a6d950b7c914b043a32c6c856`), with telemetry
enabled at capacity 1024 and retention one hour. Results, measurements, and evidence
location: [stage-2-telemetry-results.md](stage-2-telemetry-results.md).

**Exercised (passed):**

- §1.1, §1.2 — both CI pipelines passed for the exact revision before image publication;
  the image is recorded by immutable digest and the deployed pods run that digest.
- §1.3 (partially) — the application revision and image digest were recorded; the
  **GitOps/chart-values commit was not supplied** for this run and is recorded as unknown.
- §1.4 — telemetry enabled through GitOps values only; the live StatefulSet was not
  hand-edited.
- §1.5 — pre-upgrade cluster health and intact authority confirmed.
- §1.6 — the rollout replaced replicas sequentially via StatefulSet rolling-update
  partitions 4, 3, 2, 1, 0; after each replacement all five replicas returned to READY,
  cluster identity and epoch were unchanged, and the stored records were compared
  record-level (identical reference checksum at the baseline and at every partition).
- §1.7 — no genesis grant or finalization Job was created or re-run; the existing
  genesis authorization remained consumed.
- §2.1 — all five replicas returned a valid telemetry observation.
- §2.2 (partially) — browser submission succeeded and the new record was verified on all five
  replicas; immediate confirmed-row display before any list refresh was not directly verified
  in the retained live evidence. The behavior has required browser regression coverage.
- §2.3 — creation and replication events were visible in the telemetry panel.
- §2.4 — message-ID filtering isolated the new message's events.
- §2.5 — the creation event identified the admitting replica, not a human principal.
- §2.6 — duplicate receptions were recorded as duplicates and not mistaken for new
  insertions (12 duplicate receptions, 4 new insertions in the reviewed capture).
- §2.7 — history gaps and event losses were explicit; the UI showed browser-history
  loss accounting and intentionally omitted older history.
- §2.8 (partially) — bounded incremental requests retrieved retained message history, reaching
  all five requested source sequence targets without reported gaps or errors. A separate
  multi-message, consecutive-poll workload was not exercised.
- §2.9 — observer changes did not reset unrelated source streams: only the replaced
  replica changed stream identity; the other four advanced their existing sequences.
- §2.10 — a replica restart produced a NEW stream identity that the client detected
  explicitly (one restart and one history-gap indicator, no collection errors).
- §3.1 (partially) — CPU and memory snapshots were recorded via `kubectl top` before and after
  the upgrade. A diagnostic-collection burst was not measured.
- §3.6 (partially) — observed propagation of one message across five replicas was recorded.
  The apparent timestamp differences are not clock-corrected convergence latency.

**Outstanding (not exercised or only partially exercised by this run):**

- §2.11 — the telemetry-disabled / unavailable honest state was **not** exercised live: every
  replica ran with telemetry enabled for the whole post-upgrade observation window, so no
  partial-rollout telemetry-off replica was available to observe.
- §3.2 — diagnostic request latency (`/api/telemetry` response times) at idle and under
  polling load was **not** recorded.
- §3.3 — retention/eviction wrapping was **not** exercised: the buffer was not driven to
  its 1024-event capacity, and the one-hour retention was not exercised to expiry.
  (The browser-side 200-event bound did wrap, which is a client-side bound, not the
  replica's recorder.)
- §3.4 (partially) — the live panel reported one contention drop and zero invalid events at
  2026-12-06T20:36:09Z, establishing visible loss accounting under the observed workload.
  Contention under a controlled diagnostic burst was not exercised.
- §3.5 — availability **during** a diagnostic-collection burst was **not** measured;
  replicas were READY at the recorded verification points; readiness was not continuously
  monitored.
- The bounded telemetry-disabled vs telemetry-enabled comparison — **not** performed as a controlled
  comparison. The recorded `kubectl top` snapshots span two different application
  revisions and are explicitly labelled as such; they are not a telemetry-overhead
  measurement.
- Destructive experiments (deletion storms, node drains, simultaneous multi-replica loss)
  and broader fault tolerance remain out of scope, as before.

The partial checks in the exercised list also remain open for their unmeasured portions:
complete GitOps provenance (§1.3), immediate confirmed-row display (§2.2), a multi-message polling
workload (§2.8), diagnostic-burst resource measurements (§3.1), and a broader convergence
workload (§3.6).

**Not claimed by this run:** production replication-path p99, continuous availability,
synchronized replica clocks, exhaustive fault tolerance, full Milestone 7B acceptance,
and any stress-test, capacity, retention-expiry, or browser submission-latency result.

No stop condition was reported during the observed checks.
