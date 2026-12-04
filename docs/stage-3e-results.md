# GossipGrid Stage 3E — Execution Results

**Status:** Complete. All three experiments passed. The retained evidence was independently reviewed
and accepted by the architect.

**Execution date:** December 3, 2026 (Central Standard Time); December 4 in UTC logs.

This page is the authoritative execution-results record for Stage 3E (end-to-end Kubernetes
reconstruction verification). The reusable procedure is in the
[verification runbook](stage-3e-verification.md). For the architectural context, see
[Architecture](architecture.md), [Gossip and bootstrap](gossip-and-bootstrap.md),
[Recovery](recovery.md), and [Ephemeral state and recovery](concepts/ephemeral-state-and-recovery.md).

## Executive summary

On 2026-12-03 (CST), the operator executed all three Stage 3E experiments in a dedicated
`gossipgrid-3e` namespace on a Kubernetes v1.36.4 cluster with Cilium networking. The verified
application is commit `b2bd55f1742dd88ac40ef16c3b25f4cdf1be96c6` and the verified immutable image
digest is `sha256:d2d0defb208302bfaad788cb1d41a8b3f44fd5f70944de7327ea186a13ba78a3`.

- **Experiment 1 — Cluster establishment: PASS.** Five replicas established from scratch:
  genesis grant, seed binding, finalization, autonomous join, and controlled READY promotion
  for all five replicas, without Pod replacement or container restart.
- **Experiment 2 — Ordinary replica reconstruction: PASS.** `gossipgrid-3` was deleted and
  replaced. The new Pod reconstructed 130/130 immutable records from `gossipgrid-0` through
  the ordinary join authorization, completed its initial synchronization barrier, and became
  READY in 82.2 seconds from deletion request.
- **Experiment 3 — Genesis seed reconstruction: PASS.** `gossipgrid-0` (the original genesis
  seed) was deleted and replaced. The new Pod retained its configured seed identity but
  joined through the ordinary reconstruction mechanism (no renewed genesis authorization),
  reconstructed 130/130 records from `gossipgrid-1`, and became READY in 83.6 seconds from
  deletion request.

The independent evidence review confirmed zero record discrepancies across all 130 unique
reference records (3,380 record instances compared), seven identical authority ConfigMap
snapshots, and unchanged surviving-replica identities throughout both replacement experiments.

**Acceptance decision:** All three experiments and the independent evidence review are accepted.

## Verified environment and image provenance

| Property | Value |
| --- | --- |
| Execution date | 2026-12-03 (CST); 2026-12-04 in UTC logs |
| Verification namespace | `gossipgrid-3e` |
| Replica count | 5 (StatefulSet) |
| Storage | Ephemeral SQLite databases on `emptyDir` |
| Kubernetes version | v1.36.4 |
| Networking | Cilium |
| Peer mTLS | Per-replica certificates via dedicated Vault PKI configuration and cert-manager CSI |
| Application credentials | Dedicated Vault-managed credentials |
| FIPS module | Go FIPS 140-3, v1.0.0 |
| Lifecycle | Enforcement and initial synchronization barrier enabled |
| Existing 7A deployment | Preserved (lifecycle-disabled, namespace `gossipgrid`) |

**Verified application commit:** `b2bd55f1742dd88ac40ef16c3b25f4cdf1be96c6`

**Verified immutable image digest:** `sha256:d2d0defb208302bfaad788cb1d41a8b3f44fd5f70944de7327ea186a13ba78a3`

The tested commit and image are explicitly identified. The live verification is attributed to
this commit and image, not to any subsequent documentation commit.

## Experiment methodology

The verification follows the
[verification runbook](stage-3e-verification.md) (Experiment B from
[Ephemeral state and recovery](concepts/ephemeral-state-and-recovery.md)). The three experiments
are executed sequentially in a dedicated `gossipgrid-3e` namespace, isolated from the existing
7A staging deployment.

**Experiment 1 — Cluster establishment** verifies the full genesis and join workflow from
scratch: the operator-managed genesis grant Job creates the ConfigMap; `gossipgrid-0` (the
canonical seed) binds through the genesis authorization; the operator-managed finalization Job
consumes the one-time authorization and sets `Initialized=true`; the remaining replicas join
autonomously and undergo controlled READY promotion.

**Experiment 2 — Ordinary replica reconstruction** verifies the `ReconstructionWorker`
workflow for a non-seed replica: a Pod is deleted; the StatefulSet recreates it with a fresh
`emptyDir` (empty SQLite); the new Pod discovers peers, selects an eligible source,
authorizes join, performs baseline reconstruction, completes the initial catch-up, and is
promoted to READY through the controlled `PromoteAfterCatchUp` path.

**Experiment 3 — Genesis seed reconstruction** verifies that the original seed
(`gossipgrid-0`) is reconstructed through the *ordinary* join mechanism, not through a
renewed genesis authorization: the seed Pod is deleted; the replacement retains its
configured seed identity but joins through `AuthorizeJoin` (not `GENESIS`), performs
reconstruction from a surviving non-seed replica, and is promoted to READY.

## Experiment 1 — Cluster establishment: PASS

- All five replicas initially **Running** but **NotReady** (lifecycle enforcement active, no
  authoritative metadata yet).
- All five returned **HTTP 200** from `/healthz` and **HTTP 503** from `/readyz`.
- The application identity could **read** but **not create or update** authority metadata
  (the application ServiceAccount is read-only; only `get` on the named ConfigMap).
- Separate operator-managed **genesis** and **finalization** identities (dedicated
  ServiceAccounts with narrowly scoped RBAC) exercised their permissions:
  - The genesis Job created the ConfigMap with `genesisAuthorized=true`, `initialized=false`.
  - The finalization Job consumed the authorization (`genesisAuthorized=false`), set
    `initialized=true`, recorded `genesisConsumer=gossipgrid-0`, and armed
    `dataLossProtected=true`.
- Only **gossipgrid-0** entered `GENESIS` and bound through the genesis authorization.
- Finalization consumed the one-time authorization.
- The remaining four replicas joined **autonomously** and underwent controlled READY
  promotion.
- **All five became READY** without Pod replacement or container restart.
- All five local bindings **matched** the authoritative cluster and epoch metadata.
- All five completed their **independent initial synchronization barriers** (4/4 remote
  peers each).
- All five peer **certificate fingerprints were distinct** (per-replica mTLS).

## Experiment 2 — Ordinary replica reconstruction: PASS

| Property | Value |
| --- | --- |
| Target | `gossipgrid-3` |
| Old Pod UID | `b504d90b-d0c5-4b0e-af91-f88c63c35f8b` |
| New Pod UID | `1f85be55-2453-48d4-a755-052f29160508` |
| Deletion requested | 2026-12-04T01:26:37Z |
| Reconstruction source | `gossipgrid-0` |

- Fresh ephemeral database reconstructed through **ordinary join authorization**
  (`AuthorizeJoin`, not `GENESIS`).
- **Structured completion evidence** present before controlled promotion
  (`completion_evidence_present=true`).
- **130/130** immutable records recovered.
- Authority, image digest, and surviving Pod identities **unchanged**.
- Deletion request to first observed Kubernetes readiness: **82.206 seconds**.

## Experiment 3 — Genesis seed reconstruction: PASS

| Property | Value |
| --- | --- |
| Target | `gossipgrid-0` |
| Old Pod UID | `38413a93-cb51-4e74-adb3-077008d2ab2a` |
| New Pod UID | `3364bb9e-158f-4a88-9524-58c5a8534851` |
| Deletion requested | 2026-12-04T01:31:17Z |
| Reconstruction source | `gossipgrid-1` |

- Replacement retained its **configured seed identity** but joined through the **ordinary
  reconstruction mechanism** (not a renewed genesis authorization; no `GENESIS` transition).
- **Structured completion evidence** present before controlled promotion
  (`completion_evidence_present=true`).
- **130/130** immutable records recovered.
- Authority, image digest, and surviving Pod identities **unchanged**.
- Deletion request to first observed Kubernetes readiness: **83.597 seconds**.

## Data integrity and reconstruction accounting

Both replacement sessions independently recorded identical accounting:

| Record accounting | Baseline sweep | Catch-up sweep |
| --- | ---: | ---: |
| Inventoried | 130 | 130 |
| Missing | 130 | 0 |
| Fetched | 130 | 0 |
| Inserted | 130 | 0 |
| Already present | 0 | 130 |
| Expired | 0 | 0 |
| Confirmed absent | 0 | 0 |
| Conflicts | 0 | 0 |

Both reported `completion_evidence_present=true` before controlled promotion.

The baseline sweep (the first reconstruction pass) inventoried all 130 records, found all 130
missing (fresh empty database), fetched all 130, and inserted all 130. The catch-up sweep
(the second pass, which verifies no new records appeared during reconstruction) inventoried
all 130, found 0 missing (all already present), and confirmed zero conflicts. This is the
expected pattern for a complete, conflict-free reconstruction.

## Measured recovery timelines

| Measurement | Ordinary replica | Genesis seed |
| --- | ---: | ---: |
| Deletion to application startup | 13.2s | 17.3s |
| Startup to authorized binding | 30.1s | 31.8s |
| Binding to reconstruction completion | 15.1s | 15.2s |
| Promotion to initial-sync completion | 14.8s | 14.7s |
| Deletion to Kubernetes Ready transition | 80s | 81s |
| Deletion to first observed Ready | 82.2s | 83.6s |

These are **observed measurements** for this particular environment and dataset, not general
performance guarantees or recovery SLAs. They reflect the specific cluster (Kubernetes v1.36.4,
Cilium networking, 5 replicas, 130 records) and the specific operator actions taken during
the experiments.

## Authority preservation and seed privilege isolation

**Authority preservation.** The authoritative ConfigMap (cluster ID, epoch ID, generation,
`initialized`, `genesisAuthorized`, `genesisConsumer`, `dataLossProtected`) was **unchanged**
throughout both replacement experiments. Seven finalized authority ConfigMap snapshots were
**identical**, including `resourceUID` and `resourceVersion`. The image digest and surviving
Pod identities were unchanged.

**Seed privilege isolation.** In Experiment 3, the replacement `gossipgrid-0` retained its
configured seed identity (the `GOSSIPGRID_GENESIS_SEED_IDENTITY` environment variable still
points to `gossipgrid-0`) but joined through the **ordinary reconstruction mechanism**
(`AuthorizeJoin` → `CatchUpOrchestrator` → `PromoteAfterCatchUp`), not through a renewed
`GENESIS` transition. No renewed genesis authorization was granted. The one-time
`genesisAuthorized` flag was already consumed by the finalization Job in Experiment 1; it
remains `false`. The replacement seed's binding records its creation origin as
**join** (not genesis), consistent with the durable binding provenance design (M5B Stage 3A).
This confirms that a replacement seed after data loss **cannot re-enter genesis** — it
joins the surviving bound peer or fails closed.

**`everAcceptedMessages` and `dataLossProtected`.** The `everAcceptedMessages` field
remained `false` throughout both experiments; `dataLossProtected` was `true`.
`everAcceptedMessages` is a **retained diagnostic field** on the metadata schema
(see [internal/lifecycle/metadata.go](../internal/lifecycle/metadata.go) and the
corrected design in [lifecycle-metadata-and-genesis.md](lifecycle-metadata-and-genesis.md));
it is **not** the operative data-loss protection mechanism. The original first-write
metadata CAS design (in which the application or a Job would set `everAcceptedMessages`
on the first accepted public message) was **replaced** by conservative
`dataLossProtected` enforcement during operator-authorized finalization: the
finalization Job's atomic CAS arms `dataLossProtected=true` in the same write that
sets `initialized=true` and consumes the one-time genesis authorization.
`dataLossProtected` is the mechanism that protects against a replacement seed
re-entering genesis after data loss.

The 130 reference records were created **through the authenticated application API
after genesis finalization and successful Experiment 1 acceptance** (creation
timestamps range from `2026-12-04T01:20:24.243840466Z` to
`2026-12-04T01:20:28.868625126Z`). Although these records were accepted through the
public API, `everAcceptedMessages` remained `false` because the field is not set
by the public write path — it is a diagnostic marker that is never updated in the
current implementation (the application ServiceAccount is read-only and no dedicated
write mechanism updates this field). The operative data-loss protection is
`dataLossProtected`, which was armed by the finalization Job and remained `true`.

## Independent evidence review

The architect independently reviewed the retained evidence archive:

| Metric | Value |
| --- | ---: |
| Evidence files | 158 |
| Unique reference records | 130 |
| Complete replica snapshots | 26 |
| Record instances compared | 3,380 |
| Record discrepancies | 0 |
| Immutable fields matched (id, body, origin, created_at) | All four |
| Authenticated diagnostic responses independently validated | 25 |
| Finalized authority ConfigMap snapshots identical (including resourceUID and resourceVersion) | 7 |
| Observation samples across both replacement experiments (surviving replicas Running and Ready with unchanged identities) | 71 |
| Replacement replicas receiving new certificate fingerprints | Both |
| Reference dataset preserved throughout both experiments | Yes |

**Reference SHA-256:** `9e577588ab6f191df08d9e454e0042341f61ee5ac61fb74a2d0030118c592096`

All 130 reference records matched identically across all 26 replica snapshots (3,380 record
instances compared; zero discrepancies). All four immutable fields (id, body, origin,
created_at) matched. The reference dataset was preserved throughout both experiments.

## Observations and limitations

The following limitations are explicitly preserved:

- **Sequential single-replica replacement was verified.** Simultaneous multi-replica
  failure, total cluster loss, network partitions, concurrent-write reconstruction, and
  catastrophic recovery were **not demonstrated** by these experiments.
- **Survivor readiness was sampled, not continuously monitored.** Do not claim
  uninterrupted application availability.
- **The archived evidence does not contain every original rendering or registry-publication
  artifact.**
- **Matching message counts alone are not proof of complete convergence.** The accounting
  tables show record-level integrity (130/130 records matched); they do not prove that the
  gossip and anti-entropy engines have fully converged in the sense of all replicas
  holding identical sets at every point in time.
- **Individual retry, failover, and failure branches** (e.g. source unavailability
  triggering backoff and re-selection, multi-source failover, temporary authority loss
  during reconstruction) have **not independently been exercised** in Kubernetes. The
  exercised workflow (the happy-path reconstruction: discover → join → baseline → catch-up
  → promote) is cluster-verified; the individual edge-case branches are covered by local
  integration tests but not by the Stage 3E Kubernetes experiments.

**Milestones not claimed complete:** Milestone 5C (operator recovery), full Milestone 7B
acceptance, Milestone 6B (cluster visualization), automated GitOps delivery (Milestone 8),
and Milestone 9 (resilience lab) are **not** claimed complete by this verification.

## Follow-up observations

The following items are recorded without implementing fixes:

1. **Duplicate reconstruction-worker startup log messages.** The `ReconstructionWorker`
   startup produces duplicate log entries.
2. **Unnecessary `DISCOVERING`-to-`DISCOVERING` transition warnings.** The lifecycle state
   machine logs a warning for `DISCOVERING` → `DISCOVERING` transitions that are
   harmless no-ops.
3. **Previously observed asynchronous cancellation and Python convergence-diagnostic test
   flakes.** The `TestReconstructionWorker_Integration_Shutdown/CancelWhileTransferBlocked`
   subtest is load-sensitive under full `make qa` race load (passes in isolation, fails
   intermittently under the full suite); Python convergence-diagnostic tests have also
   exhibited intermittent failures.
4. **Login error feedback is hidden.** The `initLogin` function in
   `internal/web/static/app.js` populates the login-error banner but does not add the
   `show` class required by `styles.css`, so the error message is not visible to the user.
   This should be corrected **separately** before or during the initial Milestone 6B UI
   implementation, without weakening authentication or changing its security model.

## Reproducibility and evidence-retention guidance

**Reproducibility.** The verification is reproducible by following the
[verification runbook](stage-3e-verification.md) in a fresh `gossipgrid-3e` namespace with
the verified image digest. The runbook documents all prerequisites (namespace creation,
Secrets, Issuer, VSO policy, image-pull credentials, Cilium policy), the deployment
procedure, the genesis grant and finalization, and the three experiments with their
verification checklists.

**Evidence retention.** The original evidence archive is retained outside the repository
(158 files, 142,792 bytes, SHA-256 verified). Raw operational archives, credentials,
session cookies, private keys, Kubernetes Secret contents, and sensitive infrastructure
configuration are **not imported** into the public repository. This page records only the
architect-accepted findings and measurements.

**Do not fabricate public evidence links.** No public evidence links are provided; the
evidence archive is operator-retained.

## Links

- [Stage 3E verification runbook (reusable procedure)](stage-3e-verification.md)
- [Architecture](architecture.md)
- [Gossip and bootstrap](gossip-and-bootstrap.md)
- [Recovery](recovery.md)
- [Operator-controlled genesis](concepts/operator-controlled-genesis.md) — the educational
  explanation of what a genesis seed is, how it is designated, what grants it permission, and
  why the seed is disposable after finalization (Experiments 1 and 3 exercise this workflow).
- [Ephemeral state and recovery](concepts/ephemeral-state-and-recovery.md)
- [Kubernetes and delivery design](kubernetes-deployment.md)
- [Security](security.md)
- [Development plan and milestones](development-plan.md)
