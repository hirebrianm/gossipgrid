# GossipGrid Stage 2 Telemetry — Live Verification Results

**Status:** Stage 2 (bounded native cluster telemetry) has been **live-verified** against the
canonical lifecycle-enabled Kubernetes deployment on **December 6, 2026**. This page is the
authoritative execution-results record for that scoped functional verification. No release, tag, or publication
decision is made or implied by this document.

The reusable operator procedure it exercised is
[stage-2-telemetry-acceptance.md](stage-2-telemetry-acceptance.md). For the design context and
the implementation notes, see [cluster-visualization.md](cluster-visualization.md). For the
deployment target itself, see the
[canonical deployment record](kubernetes-deployment.md#canonical-deployment-record-2026-12-04).

**Scope of this verification.** It establishes that Stage 2 telemetry works in the real
five-replica deployment: telemetry is served by every replica, actual creation and replication
events are recorded and collected, the browser's incremental collection and stream-restart
detection behave as designed, and a single-replica replacement preserved both stored messages
and cluster authority.

**What this verification does NOT establish** — see
[Limitations](#limitations-and-not-claimed-results) for the complete list:

- It is **not** a controlled telemetry disabled/enabled overhead comparison.
- It does **not** measure the production replication-path p99.
- It is **not** exhaustive fault-tolerance or Milestone 7B acceptance.

## Executive summary

The canonical deployment (namespace `gossipgrid`, hostname `gossipgrid.k8s.lan`, five replicas)
was upgraded from revision `aea7ef4` to revision `bac007a` replica-by-replica using StatefulSet
rolling-update partitions, with telemetry enabled throughout the post-upgrade observations. The
verification covered four scenarios in sequence:

1. **Controlled rolling upgrade: PASS.** Five sequential single-replica replacements
   (partitions 4 → 0). Every replacement returned all five replicas to READY, and the retained
   reference checksum for the existing immutable record was byte-identical at the baseline and
   at every partition. Cluster identity, epoch and authority were preserved and the existing
   genesis authorization stayed consumed.
2. **Live message propagation: PASS.** One message was submitted through the browser on
   `gossipgrid-4`; both messages were independently verified on all five replicas. 49
   message-specific telemetry events were recovered and reviewed, showing local creation,
   inbound insertion, gossip delivery attempts, validated acknowledgments, and duplicate
   receptions — with **zero recorded delivery failures**.
3. **Incremental telemetry collection: PASS.** After the browser's bounded 200-event history
   discarded the propagation events, all 49 captured events were recovered from retained server
   history through bounded incremental requests to the authenticated public telemetry API. All
   five requested source sequence targets were reached.
4. **Controlled stream restart: PASS.** `gossipgrid-3` was evicted through the Kubernetes
   `policy/v1` Eviction API. Only that replica's stream identity changed; the browser reported
   exactly one restart and one history-gap indicator with no collection errors, and the other
   four streams advanced normally.

Operator-side `kubectl top` snapshots were recorded before and after the upgrade, but they span
**two different application revisions** and are therefore not a telemetry-overhead measurement.

## Deployment provenance

| Property | Value |
| --- | --- |
| Verification date | 2026-12-06 |
| Application revision | `bac007a97aadb29340bced0647045f4d20652497` |
| Image digest | `sha256:4bbdbc738ba8fb42759c27c46ef6e109edd4842a6d950b7c914b043a32c6c856` |
| Namespace | `gossipgrid` |
| Public hostname | `gossipgrid.k8s.lan` |
| Replicas | Five |
| Previous application revision | `aea7ef4fcd93f519bf9a870190574a62681373c1` |
| Lifecycle enforcement | Enabled |
| Initial synchronization | Enabled |
| FIPS module | Enabled |
| Peer mTLS | Enabled |
| Telemetry | Enabled |
| Telemetry capacity | 1024 events per replica |
| Telemetry retention | One hour |
| Cluster ID | `01a243b5-572b-7030-ab10-b952fb46de7b` |
| Epoch ID | `01a243b5-572b-7033-9ab5-60bd5c876866` |
| Cluster identity and epoch | Preserved throughout the rollout |
| Genesis authorization | Remained consumed (one-time authorization not re-issued) |
| Genesis / finalization Jobs | No new Job was executed |
| GitOps commit | **Not supplied** — not recorded here |
| Argo CD state | Synced and Healthy |

Both CI pipelines (GitHub Actions and GitLab CI) passed for revision `bac007a` **before** the
image was published. The image is recorded **by immutable digest**, as required by the
acceptance checklist; no mutable tag is referenced.

The **final GitOps commit identifier was not supplied** for this run and is therefore recorded
as unknown rather than inferred. No value is asserted for it anywhere in this record.

## Scenario 1 — Controlled rolling upgrade

The previous application revision was `aea7ef4fcd93f519bf9a870190574a62681373c1`. The operator
replaced replicas **individually** using StatefulSet `rollingUpdate.partition` values **4, 3, 2,
1, then 0**, so each step exercised exactly one replacement at a time.

After **each** replacement, the operator confirmed:

- All five replicas returned to **READY**.
- The actual immutable records were retrieved **independently from all five replicas**.
- The existing stored message was **unchanged**.
- **Cluster identity, epoch, and authority were preserved.**

The baseline capture and every partition verification (4, 3, 2, 1, 0) retained the **same**
reference SHA-256 over the retrieved immutable records:

```text
c700a866c73978e14f34510b8c9741f9533a67eabcb8caf83f2ae0f381cde4a1
```

This is a record-level comparison, not a message-count comparison: a matching count can coincide
while the records differ.

After the rollout completed:

- All five replicas ran the intended image, with **zero container restarts reported** after
  rollout.
- Argo CD reported **Synced and Healthy**.
- The **original genesis seed** (`gossipgrid-0`) was successfully replaced as an **ordinary
  replica**, with no renewed genesis authorization; the existing genesis authorization remained
  consumed.

> **Availability caveat.** Survivor readiness was **sampled** after each replacement, not
> continuously monitored. This scenario does **not** establish continuously measured availability
> throughout the rollout.

## Scenario 2 — Live message propagation

A new message was submitted through the browser:

| Property | Value |
| --- | --- |
| Message ID | `01a24d12-2127-76aa-a29c-ca3787a13629` |
| Originating replica | `gossipgrid-4` |

The **original** message and this **newly submitted** message were independently verified across
**all five replicas**. The resulting two-record reference checksum was:

```text
ac75b352d797548b08e8c3340a4bc6f8494769a1f8cf393f3e506c037d4b5679
```

The architect reviewed **49 recovered message-specific events** for the new message:

| Event category | Count |
| --- | ---: |
| Local creation | 1 |
| New inbound insertions | 4 |
| Gossip delivery attempts | 16 |
| Validated acknowledgments | 16 |
| Duplicate receptions | 12 |
| Recorded delivery failures | 0 |

**All recorded delivery attempts were first attempts** — no retry attempt was recorded in this
capture.

Confirmed **initial insertion** relationships:

- `gossipgrid-4` → `gossipgrid-0`
- `gossipgrid-4` → `gossipgrid-1`
- `gossipgrid-4` → `gossipgrid-2`
- `gossipgrid-0` → `gossipgrid-3`

These relationships establish that **ordinary replicas forward messages** (`gossipgrid-0`
forwarded the message onward after receiving it). They do **not** establish
an exact causal pairing between every outbound delivery attempt and every inbound observation:
the 16 recorded delivery attempts outnumber the 4 new insertions, and the reviewed evidence does
not tie a specific attempt to a specific reception.

### Apparent elapsed times

Elapsed times recorded relative to message creation, from the recovered events:

| Replica | Apparent elapsed time |
| --- | ---: |
| `gossipgrid-4` (origin) | 0 ms |
| `gossipgrid-0` | 9.94 ms |
| `gossipgrid-1` | 27.79 ms |
| `gossipgrid-3` | 88.23 ms |
| `gossipgrid-2` | 88.60 ms |

The entire captured event sequence spans approximately **127 ms**.

> **These are cross-replica timestamp differences, not clock-corrected distributed latency
> measurements.** Each event's timestamp is produced by the replica that recorded it, and the
> replicas' clocks were **not** verified as synchronized during this run. A figure computed by
> subtracting a creation timestamp on one replica from an observation timestamp on another
> therefore includes any inter-node clock offset, in either direction. These values are recorded
> as *apparent* elapsed times only; they are not a latency distribution, they carry no
> percentile meaning, and they say nothing about the internal replication-path p99.

## Scenario 3 — Incremental telemetry collection

Live browser observations established **telemetry availability across all five replicas**.

During the run, the browser's **bounded 200-event history eventually discarded** the selected
message's propagation events — the retained browser history wrapped while the events were still
being collected.

The architect subsequently recovered **all 49 captured message-specific events** using **bounded
incremental requests** to the authenticated public telemetry API. **All five requested source
sequence targets were reached**, with **no reported stream gaps and no collection errors** during
that capture.

This establishes that **retained server history can be retrieved independently of the browser's
smaller history** — the browser-side bound limits what the panel displays, not what the replicas
retain.

Two limits on that conclusion are stated explicitly:

- It is **not** claimed that **every** possible telemetry event was captured, nor that **no**
  event could have been dropped anywhere in the pipeline. The recovered pages reached the
  requested sequence targets with no reported gaps; this does not establish that every event
  was recorded or retained.
- The live UI **also showed explicit browser-history loss accounting and intentionally omitted
  older history** — the bounded-history behavior surfaced honestly rather than presenting a
  silently complete-looking history. This matches the Stage 2 design requirement that loss is
  always accounted for.

A live telemetry-panel snapshot aggregated at 2026-12-06T20:36:09Z reported five observed
replicas, 1,816 retained server events, zero capacity or age evictions, one contention drop,
and zero invalid events. The browser reported 794 discarded events from its bounded history.
The contention drop demonstrates visible recorder-loss accounting under the observed workload,
not a stress-test result. Its association with the selected message is unknown.

## Scenario 4 — Controlled stream restart

The operator evicted `gossipgrid-3` through the Kubernetes **`policy/v1` Eviction API**. The API
returned **`Success`, code 201**. The replacement was observed **READY at a Pod age of 81
seconds**.

**Both immutable messages** were recovered and independently verified across **all five
replicas**, and the two-record reference checksum **remained unchanged** (identical to the
Scenario 2 value above).

Browser stream results (event sequence positions per replica):

| Replica | Before eviction | After restart detection | Subsequent collection |
| --- | ---: | ---: | ---: |
| `gossipgrid-0` | 489 | 523 | 539 |
| `gossipgrid-1` | 590 | 634 | 650 |
| `gossipgrid-2` | 642 | 678 | 694 |
| `gossipgrid-3` | 685 | 0 | 40 |
| `gossipgrid-4` | 754 | 790 | 806 |

**Only `gossipgrid-3` changed stream identity:**

| | Stream ID |
| --- | --- |
| Old stream | `32c9d8e16a28b1cd17c17cc33920ff00` |
| New stream | `cbd920d96009f6bf14e794ffb0bf8d42` |

The browser **correctly reported one restart and one history-gap indicator, with no collection
errors**. The other four replica streams **remained unchanged and advanced their existing
sequences** — the observer change did not reset unrelated source streams. The replacement stream
**advanced from sequence zero to 40**.

This is the live confirmation of the two per-source cursor requirements: a restarted replica
produces a *new* stream identity that the client detects explicitly rather than treating as a
continuation, and cursors are per-source so that unrelated replicas are neither re-delivered as
new nor reported as lost.

## Resource measurements

Operator-side `kubectl top` measurements:

| Window | Total CPU | Total memory |
| --- | ---: | ---: |
| Before upgrading (telemetry not enabled at this revision) | 26m | 70 MiB |
| After upgrading, with telemetry enabled | 12m | 65 MiB |

> **These are individual resource snapshots taken across different application revisions**, not a
> controlled same-revision telemetry overhead comparison. The "before" window was revision
> `aea7ef4`; the "after" window was revision `bac007a` with telemetry enabled. The difference
> conflates the telemetry effect with every other change between the two revisions, plus normal
> sampling variation and workload differences between the two moments. **No telemetry-overhead
> figure is derived from these numbers, and no zero-overhead or zero-degradation claim is made.**

## Limitations and not-claimed results

The following are **explicitly not claimed** by this verification:

- **Zero telemetry overhead, or any quantified telemetry overhead.** The recorded resource
  snapshots span two different revisions and are not a controlled comparison.
- **Continuous availability throughout the rollout.** Survivor readiness was sampled after each
  replacement, not continuously monitored.
- **Synchronized replica clocks.** No clock-offset measurement or correction was performed; see
  the [apparent elapsed times](#apparent-elapsed-times) caveat.
- **Production replication-path p99.** Remains **unverified**. The repository's synthetic
  in-process benchmarks describe a per-delivery telemetry contribution and say nothing about the
  production replication path.
- **Exhaustive fault tolerance.** Only a single, sequential, authorized one-replica eviction was
  performed. Deletion storms, node drains, simultaneous multi-replica loss, and network partitions
  were **not** exercised.
- **Full Milestone 7B acceptance.** Outstanding. This verification covers Stage 2 telemetry
  behavior only.
- **Exhaustive telemetry capture.** It is not claimed that every possible telemetry event was
  captured, or that no event could have been dropped.
- **Exact causal pairing** between every outbound delivery attempt and every inbound observation.
- **Stress-test, capacity, retention-expiry, and browser submission-latency results.** None of
  these were measured in this run and none are claimed. In particular, the buffer was **not**
  filled to capacity, retention was **not** exercised to expiry, and browser submission latency
  was **not** measured.
- **Stage acceptance.** The architect accepts the exercised live functional scenarios. Full
  performance acceptance and the outstanding checks in the reusable checklist are not claimed.
  Milestone 6B Stages 3–4 remain designed but not implemented.

## Operator evidence location

The operational evidence is retained by the operator **outside the repository**, at:

```text
/home/ansible/.local/share/gossipgrid/stage2-acceptance/
```

The operator retained evidence directories for:

- The **baseline** capture.
- Each rolling-upgrade **partition**: partition-4, partition-3, partition-2, partition-1,
  partition-0.
- The **post-propagation** capture (message submission and event recovery).
- The **stream-restart** capture (eviction and replacement).

> This document was written from the architect's review of the verification results. **The
> evidence files at that path were not independently accessed** while preparing this record, and
> no file-level checksum of that directory is asserted here. Raw operational archives, session
> credentials, and private keys are **not** imported into the repository; this page records only
> the accepted findings and measurements.

## Follow-up work (Stage 3 scope — recorded, not implemented)

The following items were identified during this verification and are recorded as **focused
subsequent work**. They are **deliberately not implemented** here; they belong to Milestone 6B
Stage 3 ([cluster-visualization.md](cluster-visualization.md)).

1. **Separate bounded selected-message propagation history.** The current browser history is a
   single bounded 200-event pool, which is why the selected message's events wrapped out. A
   separate bounded history scoped to the selected message would keep its propagation visible.
2. **Retrieval of retained historical message events.** Provide a way to pull retained events for
   a message that has already left the browser's history, rather than relying on live polling.
3. **Stable topology positioning across observer changes.** Node positions in the interactive
   topology must remain stable when the observer's view changes.
4. **Event-category filters.** The panel records several categories (creation, insertion,
   duplicate, delivery, acknowledgment); operators need to filter by category.
5. **Compact, expandable telemetry history diagnostics.** Collapse the loss/gap accounting into a
   compact summary that expands on demand instead of occupying the panel permanently.
6. **Actual propagation animation and adjustable replay speed.** Visualize propagation as an
   animation with operator-adjustable replay speed, rather than a static event list.
7. **Identity normalization and authority uncertainty.** Peer identity is not a single vocabulary
   across telemetry producers; normalize it, and keep authority-uncertainty classification
   honest.
8. **Anti-entropy failure visibility and per-replica convergence evidence.** Anti-entropy
   failures need visible surfacing, and per-replica convergence needs explicit evidence.

**Constraint carried into all of the above:** the topology must remain **dynamic**. It is derived
from the actual authorized membership and must **never hardcode five replicas**.

## Links

- [Stage 2 telemetry acceptance checklist (reusable procedure)](stage-2-telemetry-acceptance.md)
- [Cluster visualization and observability (Milestone 6B)](cluster-visualization.md)
- [Kubernetes and delivery design — canonical deployment record](kubernetes-deployment.md)
- [Stage 3E execution results](stage-3e-results.md) — the historical reconstruction
  verification, preserved unchanged
- [Testing and coverage](testing.md)
- [Development plan and milestones](development-plan.md)
- [Security](security.md)
