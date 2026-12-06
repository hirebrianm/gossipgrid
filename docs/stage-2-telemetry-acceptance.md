# Stage 2 telemetry — live deployment acceptance checklist

This is the operator-facing acceptance checklist for the upcoming live deployment of
Milestone 6B Stage 2 (bounded native cluster telemetry) into the canonical
lifecycle-enabled Kubernetes deployment. It is a PLAN, not a record: nothing in
this document has been executed against live infrastructure, and no result in
this document may be claimed until an operator actually performs the step and
retains the evidence.

Scope notes:

- Destructive experiments (pod deletion storms, node drains, simultaneous
  multi-replica loss) and broader fault-tolerance testing are OUT of the initial
  acceptance run unless separately authorized.
- Stage 2 telemetry has NOT been live-verified. The synthetic transport
  benchmarks in the repository measure in-process recorder and delivery paths;
  the user-observed metrics this checklist collects (browser submission
  latency, observed cross-replica convergence time) do NOT establish the
  internal replication-path p99, which remains unverified until measured
  directly. Do not claim a production p99 figure from this checklist alone.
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

When (and only when) every applicable check above has been performed, record
in the milestone documentation: date, revision, image digest, chart/values
revision, measured numbers, evidence locations, and any deviations. Until
then the milestone status is "deployed — live acceptance pending", never
"live-verified" (see the milestone terminology in
`docs/development-plan.md`).
