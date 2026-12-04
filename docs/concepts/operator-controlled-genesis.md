# Operator-controlled genesis

GossipGrid has no permanent replication leader or application-level control-plane node. So how does a
*brand-new, empty* cluster first agree on which cluster identity and epoch it belongs to, and who
is allowed to create the first epoch? This page explains the concept of **operator-controlled
genesis**: a one-time, explicitly human-authorized initialization that a single designated replica
(the *genesis seed*) performs, gated by an operator-supplied authorization token.

**The one-sentence version:** an operator creates a Kubernetes ConfigMap that says
"genesis is authorized for the cluster"; one designated replica (the seed) reads it, binds its local
SQLite to the cluster/epoch, and stays in `GENESIS`; a second operator action finalizes the
ConfigMap, consumes the one-time authorization, and arms data-loss protection. The seed then
observes that change and promotes itself to lifecycle `READY`. Other replicas join and synchronize.
The seed is now an ordinary replica; it cannot claim genesis again under the finalized authority.

This is an **educational explanation** of *what* genesis is and *why* it is built this way. For the
exact operator commands, preconditions, and failure modes, see the
[genesis runbook](../genesis-runbook.md). For the authoritative design contract, see
[lifecycle metadata and genesis](../lifecycle-metadata-and-genesis.md). For the evidence that this
workflow works end-to-end in Kubernetes, see the
[Stage 3E execution results](../stage-3e-results.md).

## The problem it solves

When a set of replicas is deployed for the first time, every replica starts with an **empty,
unbound** SQLite database. Without a leader, no replica can *decide* to become the origin of the
cluster on its own — if every replica could self-promote, you would get a cluster with *N*
conflicting identities, one per replica. GossipGrid therefore separates two concerns:

- **Establishing the first epoch** (genesis): a one-time, human-authorized act. It is *not*
  something a replica can do autonomously.
- **Joining an already-established epoch** (ordinary join): a routine, automated act. Once the
  cluster has a cluster/epoch identity and at least one bound, `READY` peer, any new or restarted
  replica can join it without human intervention.

Genesis is the bridge between "empty, unbound cluster" and "a cluster with an established identity
that ordinary join can use." It is performed **once**, by a **single** replica, under
**operator** authority.

## What is a genesis seed?

A **genesis seed** is an *ordinary* GossipGrid replica that has been **designated, by configuration,
to be the one replica that may perform the one-time genesis authorization**. That is all it is.

A genesis seed is **not**:

- a special executable, image, or binary — it runs the *same* `gossipgrid` image as every other
  replica. It receives the same seed configuration; its own node identity is what distinguishes it.
- a leader, master, coordinator, or "first" node in any permanent sense — it has no authority over
  other replicas and no special protocol role.
- a control-plane node or a database service — it is a peer, exactly like the others.

The designation is made by configuration, not by role. When the seed's conditions are met it
*temporarily* performs genesis and writes a local binding; after finalization it is promoted to
`READY` and is, from that moment on, **an ordinary replica** indistinguishable from the others in
the gossip network. (See "Why the seed is disposable after finalization" below.)

## How is the seed designated?

The seed is designated through the Helm chart, which supplies environment variables to the
StatefulSet. Lifecycle and the metadata provider are disabled by default, and the seed identity
is empty. Enable these through an override values file for a lifecycle-enabled deployment.
Only the operator can authorize genesis for a genuinely fresh cluster.

```yaml
lifecycle:
  enabled: true
  # The Kubernetes cluster-metadata provider (MAPPED value: the chart gates the
  # provider and its RBAC on the .enabled sub-key, not a bare boolean).
  metadataKubernetes:
    enabled: true
    configMapName: gossipgrid-cluster-metadata
    metadataNamespace: gossipgrid
  # The designated seed identity: the StatefulSet ordinal-0 pod.
  seedIdentity: gossipgrid-0
```

These map to the following environment variables:

| Value | Environment variable | Emitted when |
| --- | --- | --- |
| `lifecycle.enabled` | `GOSSIPGRID_LIFECYCLE_ENABLED` | always |
| `lifecycle.metadataKubernetes.enabled` | `GOSSIPGRID_LIFECYCLE_METADATA_KUBERNETES` | when provider enabled |
| `lifecycle.metadataKubernetes.configMapName` | `GOSSIPGRID_LIFECYCLE_METADATA_CONFIGMAP_NAME` | when provider enabled |
| `lifecycle.metadataKubernetes.metadataNamespace` | `GOSSIPGRID_LIFECYCLE_METADATA_NAMESPACE` | when provider enabled and namespace nonempty |
| `lifecycle.seedIdentity` | `GOSSIPGRID_GENESIS_SEED_IDENTITY` | **only when nonempty *and* `lifecycle.enabled` is true** |

Two important details:

- **The metadata-provider config is also required.** Setting `seedIdentity` alone does nothing;
  the seed must also be able to *read* the authoritative ConfigMap, which is what
  `metadataKubernetes.enabled: true` enables (it renders the read-only metadata provider and its
  RBAC). A seed identity without a readable metadata source cannot observe the authorization.
- **Every replica gets the same seed identity, but its own node ID.** The Helm template emits
  `GOSSIPGRID_GENESIS_SEED_IDENTITY` (from `lifecycle.seedIdentity`) identically on *every* pod,
  while the Kubernetes Downward API supplies `GOSSIPGRID_NODE_ID` from the pod's own
  `metadata.name` (so `gossipgrid-0` gets `gossipgrid-0`, `gossipgrid-1` gets `gossipgrid-1`, etc.).
  The distinction is made by comparing the two:

  ```go
  // cmd/gossipgrid/main.go (lifecycle setup)
  if cfg.GenesisSeedIdentity != "" && cfg.GenesisSeedIdentity == cfg.NodeID {
      go runGenesisEntryLoop(ctx, cfg.GenesisSeedIdentity, lifeCtrl, logger)
  }
  ```

  Only the replica whose `NodeID` **exactly equals** `SeedIdentity` (here, the ordinal-0 pod
  `gossipgrid-0`) runs the genesis-entry loop. Every other replica — which has the *same* seed
  identity but a *different* node ID — is a no-op on this path and cannot enter `GENESIS`.

**A restriction you should not overlook:** the `lifecycle.DesignatedGenesisSeed` value
(`"gossipgrid-0"`, the StatefulSet ordinal-0 convention) is **enforced during finalization**. The
finalization validates that `GenesisConsumer == lifecycle.DesignatedGenesisSeed` and **fails
closed before any ConfigMap update** if it differs. In other words, the *designated seed identity*
and the *finalization consumer* are both pinned to the same deterministic convention
(`gossipgrid-0`); arbitrary seed names are **not** supported end-to-end. If you configured a
different seed identity, the seed could bind, but the finalization would fail closed because the
consumer would not match the designated-seed constant.

## What grants the seed permission?

The seed's permission comes from a **shared, cluster-wide Kubernetes ConfigMap** named
`gossipgrid-cluster-metadata`. This is the cluster's **authoritative metadata** — a single
document, not a per-replica record.

Three properties of this ConfigMap are worth stressing:

- **It is not seed-exclusive.** The seed does not own it. Every replica in the cluster can read it
  (the application ServiceAccount has `get` on the named ConfigMap). It is a *shared* authority.
- **All replicas read it as read-only.** The application ServiceAccount has **only** `get` on the
  named ConfigMap — no `create`, `update`, `patch`, or `delete`. The *write* operations (the grant's
  `create` and the finalization's `update`) are performed by **separate, operator-triggered Jobs**
  with their own ServiceAccounts (see "Why there are two Jobs" below).
- **It is created and updated only by the operator's Jobs.** No application pod can ever create or
  mutate it. This is the core of the "operator-controlled" in operator-controlled genesis: the
  *authority to establish the cluster* comes from a human action, not from any replica.

### The metadata schema (schema v1)

A representative **pending-genesis** (granted but not yet finalized) metadata document, stored
as JSON in the ConfigMap's `data["metadata"]` value, looks like this. The UUIDs are illustrative
placeholders, not identities from a specific cluster:

```json
{
  "schemaVersion": 1,
  "clusterId":   "01923f6e-8a2b-7c4d-9e1f-2a3b4c5d6e7f",
  "epochId":     "01923f6e-8a2b-7c4d-9e1f-2a3b4c5d6e80",
  "generation":  1,
  "initialized": false,
  "genesisAuthorized": true,
  "genesisConsumer": "",
  "everAcceptedMessages": false,
  "dataLossProtected": false
}
```

The fields, and what they mean:

| Field | Meaning |
| --- | --- |
| `clusterId` | The **logical cluster identity**, stable for the lifetime of the cluster. A separate cluster gets its own identity; the future 5C epoch-reset procedure is not implemented. |
| `epochId` | The **current epoch identifier**. A new epoch (e.g. after a reset) gets a new one. It is a *correlation* identifier for fencing — **not** a secret or bearer token. |
| `generation` | A **diagnostic**, monotonically increasing display/ordering number. It *cannot* authenticate an epoch; it is for ordering and display only. |
| `initialized` | Whether authorized genesis has **occurred and been finalized**. `false` while the grant is pending; `true` once finalization is done. |
| `genesisAuthorized` | The **one-time authorization token**: `true` when the operator has granted genesis and it is not yet consumed; `false` once consumed by finalization. |
| `genesisConsumer` | The identity of the pod that **consumed** the one-time token. Empty (`""`) until finalization; set to the seed identity (`gossipgrid-0`) when consumed. |
| `everAcceptedMessages` | Retained diagnostic field. Current application writes do not update it; it remained false even after the Stage 3E messages were created. |
| `dataLossProtected` | The **conservative data-loss protection flag**, armed during finalization. When `true`, a replacement pod for a data-bearing replica **cannot** re-enter genesis. |

**Cluster identity vs. generation.** The `clusterId` and `epochId` are *identities* — they
determine *which* cluster/epoch a replica belongs to and are what fencing compares. The
`generation` is *not* an identity: it is a diagnostic counter. A local binding records the
generation at creation time. Binding compatibility compares cluster and epoch IDs, not generation;
a generation difference alone is not a mismatch.

## What is physically stored?

Genesis leaves two kinds of durable state: the **authoritative metadata** (the ConfigMap, shared)
and a **local binding** (in each bound replica's SQLite).

The local binding is a **singleton row** in the `local_metadata` table of the replica's SQLite
database. It is the replica's *durable proof* that its local database belongs to a particular
cluster/epoch.

```text
local_metadata (singleton; ID = 1)
┌────┬──────────────┬──────────────┬────────────┬──────────────┬────────────┐
│ id │ cluster_id   │ epoch_id     │ generation │ created_at   │ provenance │
├────┼──────────────┼──────────────┼────────────┼──────────────┼────────────┤
│  1 │ <clusterId>  │ <epochId>    │   1        │ <timestamp>  │      0     │
└────┴──────────────┴──────────────┴────────────┴──────────────┴────────────┘
```

The `provenance` column records **how** the binding was created:

| Value | Provenance | Meaning |
| --- | --- | --- |
| `0` | `ProvenanceGenesis` | Created by the operator-authorized genesis entry (`AuthorizeGenesis`). The *original* seed's binding. |
| `1` | `ProvenanceJoin` | Created by the ordinary joining path (`AuthorizeJoin`). A replacement or additional replica that joined an already-initialized epoch. |
| `2` | `ProvenanceLegacy` | **Explicitly unknown** origin. Never produced by any production binding-creation path; accepted only as an explicit, fail-closed marker. |

**Durability boundary.** The binding is durable **across process restarts while the SQLite
database survives** (the pod's `emptyDir` volume is intact). It is **destroyed** when the
ephemeral storage is lost (a node failure, a pod replacement that wipes the `emptyDir`). This is
the "ephemeral state" in [Ephemeral state and recovery](ephemeral-state-and-recovery.md): the
*binding* is durable, but the *storage it lives in* is ephemeral. The important consequence for
genesis: the **shared authority record** (the ConfigMap, persisted by Kubernetes outside the pods)
survives individual replica replacement. The replaced replica's local binding is lost, while
surviving replicas retain their own bindings and data. After finalization the replacement must
re-establish its binding through ordinary join.

## Why are there two Jobs?

Genesis requires explicit operator grant and finalization; seed binding, metadata observation,
ordinary join and synchronization are automatic once their prerequisites are met. The two Jobs
exist because the *write* operations on the authoritative ConfigMap are deliberately split between
two separate, narrowly-scoped identities.

The sequence:

1. **Deploy** the cluster (StatefulSet) with `lifecycle.enabled: true`, the metadata provider
   enabled, and the seed identity configured.
2. **Preflight:** the operator independently confirms the cluster is **fresh and empty** (no
   existing ConfigMap, no surviving replica with a recoverable binding). *This is the
   operator's responsibility — see "What the grant does not do" below.*
3. **Grant (Stage 1A):** the operator runs the **genesis grant Job**. It performs a K8s-metadata-only
   preflight and then **creates** the ConfigMap with `initialized: false`,
   `genesisAuthorized: true`.
4. **Bind (Stage 1B):** the seed `gossipgrid-0` reads the metadata, sees the outstanding
   authorization, and writes its durable `local_metadata` binding. It enters `GENESIS` and
   **stays** there (no writes are accepted while `initialized: false`).
5. **Verify:** the operator externally verifies the seed's binding via the peer-status and
   lifecycle diagnostics endpoints (`/readyz` is *not* used — it reports 503 while in `GENESIS`).
6. **Finalize (Stage 1B):** the operator runs the **finalization Job** with
   `--confirm-seed-bound` (the operator's attestation). It performs a single atomic
   `resourceVersion` CAS update: `initialized: true`, `genesisAuthorized: false`,
   `genesisConsumer: gossipgrid-0`, `dataLossProtected: true`.
7. **Promote:** the seed reads the finalized metadata on its next poll and transitions
   `GENESIS → READY`. This enables lifecycle admission, not necessarily public Service readiness.
8. **Join and synchronize:** the other replicas automatically discover an eligible source, bind,
   reconstruct and complete catch-up before controlled lifecycle promotion. With the independent
   initial-sync barrier enabled, each replica must also satisfy that barrier before it is Ready
   in Kubernetes and eligible for traffic through the ready-only public Service. The barrier is
   not an additional authorization check on direct API requests.

### The RBAC comparison: three separate identities

| Identity | ServiceAccount | Verbs on `gossipgrid-cluster-metadata` | Scope |
| --- | --- | --- | --- |
| **Application** (every replica) | `gossipgrid` (the app SA) | `get` | named ConfigMap only; read-only; no create/update/patch/delete |
| **Genesis grant Job** | `gossipgrid-genesis` | `create` (on configmaps in the namespace) + `get` (named ConfigMap) | `create` cannot be scoped by `resourceNames` (Kubernetes limitation); the namespace is the bound; `get` is scoped to the named object |
| **Finalization Job** | `gossipgrid-finalize` | `get` + `update` (named ConfigMap) | both scoped to the named object via `resourceNames`; no create/delete/patch/list/watch; no ClusterRole |

The separation is deliberate: the *application* can never write the authority; the *grant* can only
*create* it; the *finalization* can only *update* it (and only via a CAS that preserves all other
fields). A replica that lost its `emptyDir` and restarted **cannot** re-create or re-finalize the
ConfigMap — it has no such RBAC. Only the operator's Jobs can.

### A subtlety: controller lifecycle `READY` ≠ Kubernetes `Ready`

Two distinct "ready" concepts are in play here, and they must not be conflated:

- **The lifecycle controller's `READY` state** (one of the seven states in
  [Distributed authority](distributed-authority.md)): this is the *application's* readiness — the
  replica has a valid binding, fresh authority, and is allowed to serve. `SetReady` is gated by
  `Initialized=true`.
- **Kubernetes `Ready` (the `/readyz` endpoint):** the *platform's* readiness — whether the pod is
  admitted to the public Service's endpoints. GossipGrid also has an **initial-sync barrier**
  (M7A) that keeps a *new* pod NotReady until it completes its initial anti-entropy pass.

In genesis, the seed is in lifecycle `GENESIS` (not `READY`) while `initialized: false`, so
`/readyz` reports **503** — *expected and not a failure signal*. Do not use `/readyz` as the
"genesis worked" check; use the peer-status/lifecycle diagnostics instead. (See
[cluster visualization](../cluster-visualization.md) for how the two read differently in a
cluster view.)

## Why the seed is disposable after finalization

Once finalization is done, the one-time `genesisAuthorized` token is **consumed** and
`dataLossProtected` is **armed**. The seed's *configured seed identity* and the
*historical* `GenesisConsumer` field do **not** grant it any renewed privilege. The only thing that
ever authorizes a replica to *perform genesis* is the *current, outstanding* `genesisAuthorized:
true` token — and after finalization that token is `false` forever (until a future reset, which is
M5C scope, not 5B).

**A worked example from Stage 3E** (the end-to-end Kubernetes verification, 2026-12-03; see the
[execution results](../stage-3e-results.md)):

- **Experiment 3 — Genesis seed reconstruction.** The original genesis seed `gossipgrid-0` was
  deleted and replaced. The new `gossipgrid-0` pod *retained its configured seed identity*
  (`GOSSIPGRID_GENESIS_SEED_IDENTITY=gossipgrid-0`) and the ConfigMap's *historical*
  `GenesisConsumer` field was still `gossipgrid-0` — **but** `genesisAuthorized` was `false` and
  `dataLossProtected` was `true`. The new pod therefore **could not claim genesis**. Instead it
  joined through the **ordinary join** path (`AuthorizeJoin`, `ProvenanceJoin`) from the surviving
  `gossipgrid-1`, reconstructed 130/130 records, and was promoted to `READY` by the controlled
  promotion mechanism.
- **Experiment 2 — Ordinary replica reconstruction.** `gossipgrid-3` was replaced; it reconstructed
  from `gossipgrid-0` (which, at that point, was an *ordinary* `READY` replica) via ordinary join,
  also recovering all 130 records.

The ordinary and seed replacements first reached observed Kubernetes readiness in 82.206 and
83.597 seconds from deletion, respectively. Binding-to-reconstruction completion took 15.1 and
15.2 seconds. These are measured results for this deployment, not a recovery-time guarantee.

This is the "replacement seed" flaw, closed: a replacement `gossipgrid-0` **after** data loss
cannot re-enter genesis. It joins an eligible surviving peer or waits, without becoming ready,
if no source is available. `RECOVERY_REQUIRED` is reserved for confirmed authorization lockouts.
The configured seed identity is *a designation for the one-time genesis
entry*, not a permanent "I am the cluster's origin" badge.

**Why the two fields do not renew privilege:**

- The **configured seed identity** (`GOSSIPGRID_GENESIS_SEED_IDENTITY`) only gates *who runs the
  genesis-entry loop*. It says "this pod may *attempt* genesis if the conditions are met." The
  conditions include `genesisAuthorized: true` — which is no longer true after finalization.
- The **historical `GenesisConsumer` field** is a *record of who consumed* the token. It is
  evidence, not authority. Nothing in the code re-derives privilege from it.

## What are the limitations?

Be precise about what genesis *does not* provide. These limits are real and are not "coming soon"
unless the milestone says so.

- **The authority record is not a message database, a backup, or a durability guarantee.** The
  ConfigMap stores cluster authority, while `local_metadata` stores each database's binding.
  Neither holds message bodies or provides a backup. The cluster's *data* lives in each replica's message
  tables, on ephemeral `emptyDir` SQLite.
- **`DataLossProtected` prevents unsafe re-init but does not recover lost data.** It is a *guard*:
  it stops a replacement pod from *re-entering genesis* (which would create a fresh, empty cluster
  and discard the incident). It is *not* a recovery mechanism — if the data is actually gone, the
  flag does not bring it back. The planned **M5C operator recovery** procedure would authorize
  recovery after confirmed loss
  (designed but not implemented); it cannot restore records when every copy is gone.
- **It is leaderless, but it relies on externally-managed metadata.** There is no leader, but the
  *authority* to establish the cluster comes from a human-operated Kubernetes ConfigMap. The
  cluster is "leaderless" in the *replication* sense, not in the *initialization* sense.
- **Sequential, single-replica reconstruction is verified; total cluster loss and simultaneous
  multi-replica failure are not.** Stage 3E verified a *sequential* reconstruction workflow
  (one replica replaced at a time). It did **not** establish the behavior under a *total* cluster
  loss (all replicas gone at once) or a *simultaneous* multi-replica failure. Those are the
  M5C/M9 scope, not 5B.
- **The 7A staging deployment still has lifecycle enforcement disabled.** The 7A deployment
  predates the M5B lifecycle-enabled rollout; the *cluster-verified* evidence is from the dedicated
  `gossipgrid-3e` namespace where lifecycle was enabled. The 7A cluster's acceptance tests
  (cross-replica convergence, recovery, rotation, fault tolerance) remain pending.

## How GossipGrid currently implements it

The implemented, committed, CI-validated, and **cluster-verified** (Stage 3E, 2026-12-03) pieces:

- **Authoritative metadata provider** (`internal/lifecycle/k8smetadata`): read-only ConfigMap
  `MetadataSource`, versioned schema v1, typed API-error classification (no message-text matching).
- **Genesis grant** (`internal/lifecycle/genesis/genesis.go`): the operator Job's `Grant` operation —
  a K8s-metadata-only preflight (the ConfigMap is absent or a valid pending grant; the API is
  readable) and a single, idempotent, fail-closed `create`. It does **not** inspect any SQLite or
  establish "no recoverable data" — that is the operator's preflight (section 1 of the
  [runbook](../genesis-runbook.md)).
- **Seed binding** (`internal/lifecycle/controller.go`, `AuthorizeGenesis`): the gated, idempotent
  `Bind` with `ProvenanceGenesis`. **No peer-status scan** is performed — the real conditions are
  the exact-seed-identity match, a non-stopped controller, fresh valid authority, an outstanding
  unconsumed token (`Initialized=false`, `GenesisAuthorized=true`, `GenesisConsumer=""`),
  `DataLossProtected=false`, and an empty-unbound or matching-genesis database.
- **Finalization** (`internal/lifecycle/genesis/finalize.go`): the operator Job's `Finalize`
  operation — preflight, validation of the expected cluster/epoch/consumer (consumer must equal
  `lifecycle.DesignatedGenesisSeed`), the explicit `--confirm-seed-bound` attestation, and a single
  atomic `resourceVersion` CAS. A CAS conflict is resolved by **re-reading and classifying**
  (already-finalized → idempotent success; mismatched/non-finalized → fail closed) — **no automatic
  re-update**. It does **not** inspect the seed's SQLite.
- **Controlled promotion + production worker** (`internal/lifecycle/controller.go`
  `PromoteAfterCatchUp`, `internal/lifecycle/reconstruction_worker.go`): the `SYNCING → READY`
  transition and the background `ReconstructionWorker` that drives an ordinary (re)join to `READY`.

The **planned, not-implemented** pieces: **M5C operator recovery** (total-loss recovery, epoch
reset, incident audit) and **M9 GitOps rollback** (workload rollback vs. data preservation). The
M5C procedure is not yet defined; it is deliberately operator-controlled.

## The visual explanation

The diagram below (the **operator-controlled genesis** diagram) shows the grant → bind → finalize →
promote flow. The worked example above explains ordinary reconstruction after authorization
consumption.

[View full-size SVG](../diagrams/generated/concept-operator-genesis.svg) · [View PNG](../diagrams/generated/concept-operator-genesis.png)

<!-- DIAGRAM:concept-operator-genesis -->
```mermaid
flowchart LR
  subgraph GRANT["Stage 1A: operator grant"]
    OP1("operator genesis grant Job") --> CM1("ConfigMap: authorized, not initialized")
  end

  subgraph BIND["Canonical seed binding"]
    S1(["gossipgrid-0 = GENESIS"]) --> BINDROW[("local_metadata binding (durable)")]
    BINDROW --> S2(["seed stays GENESIS; no writes"])
  end

  subgraph FINALIZE["Stage 1B: operator finalization"]
    OP2("operator finalization Job") --> CAS("atomic CAS: initialized + consumer + dataLossProtected")
    CAS --> S3(["gossipgrid-0 -> READY"])
  end

  GRANT --> BIND
  BIND --> FINALIZE

  class OP1,OP2 operator
  class CM1 metadata
  class S1,S2 seed
  class BINDROW binding
  class CAS finalization
  class S3 ready
  linkStyle default stroke-width:1.8px
```

Reading the diagram. The **GRANT** panel is the Stage 1A operator grant (implemented,
cluster-verified): the operator runs the genesis grant Job, which does a K8s-metadata-only
preflight and *creates* the ConfigMap with `initialized: false`, `genesisAuthorized: true`. The
**BIND** panel is the seed binding (implemented, cluster-verified): `gossipgrid-0` (the designated
seed) reads the outstanding authorization and writes the durable `local_metadata` binding
(`provenance: 0`), then **stays** in `GENESIS` (no writes while `initialized: false`; **no
peer-status scan** is part of binding). The **FINALIZE** panel is the Stage 1B operator
finalization (implemented, cluster-verified): the operator first *externally verifies* the seed's
binding and *attests* it with `--confirm-seed-bound`; the Job validates the expected
cluster/epoch/consumer (consumer = `gossipgrid-0`) and performs the atomic CAS
(`initialized: true`, `genesisAuthorized: false`, `genesisConsumer: gossipgrid-0`,
`dataLossProtected: true`); the seed transitions to `READY`. After this, a *replacement*
`gossipgrid-0` observes `genesisAuthorized: false` and `dataLossProtected: true` and **cannot claim
genesis** — it joins an eligible surviving peer or waits fail-closed if none is available. A
confirmed authorization lockout is distinct from a no-source result.

## Important failure scenarios

- **The grant Job crashes after the ConfigMap is created.** The grant is idempotent: a re-run
  against an existing *valid pending grant* reports "already granted" (exit 0) and creates nothing.
  Against an *initialized* or *corrupted* record it fails closed. The operator inspects the
  ConfigMap before any retry; it never generates a replacement identity.
- **The finalization Job's CAS conflicts.** Another writer advanced the `resourceVersion` between
  the read and the update. The finalization **re-reads** the authoritative object and classifies:
  a matching finalized record is an idempotent success (`ErrAlreadyFinalized`, exit 0); a
  mismatched or non-finalized record fails closed (a mismatch or ambiguous-outcome error,
  respectively). **There is no automatic re-update** — the operator inspects and decides.
- **The seed's `emptyDir` is lost before finalization.** The seed's SQLite is empty and unbound; on
  restart it re-reads the (still outstanding) metadata and re-binds idempotently, re-entering
  `GENESIS`. Safe *because the cluster was empty at finalization time*. If the cluster had data,
  the operator follows recovery (M5C), not re-bind-and-re-finalize.
- **A replacement seed after finalization.** The new `gossipgrid-0` has the configured seed
  identity but `genesisAuthorized: false` and `dataLossProtected: true`; it **cannot claim
  genesis**. It joins an eligible surviving peer (ordinary join, `ProvenanceJoin`), as verified
  in Stage 3E Experiment 3. If no eligible source is available, it waits without serving; that
  absence alone does not transition it to `RECOVERY_REQUIRED`.
- **An unreachable peer is *not* evidence of absence.** A failed peer-status request, a failed DNS
  lookup, or an unreachable peer does **not** establish that another replica has not bound or that
  data is gone. The operator's preflight (not an in-implementation peer scan) is the required due
  diligence for a fresh cluster.

## Related documentation and concepts

- **Authoritative design:** [Lifecycle metadata and genesis](../lifecycle-metadata-and-genesis.md) —
  the full contract (metadata schema, one-time authorization, finalization, RBAC).
- **Operational guide:** [Genesis runbook](../genesis-runbook.md) — the exact commands, preconditions,
  and failure modes for the grant, bind, and finalize.
- **Authority:** [Distributed authority](distributed-authority.md) — the admission and the
  lifecycle states (the `GENESIS` state; the `SetReady` gate on `Initialized`).
- **Recovery:** [Ephemeral state and recovery](ephemeral-state-and-recovery.md) — what happens when
  a replica's `emptyDir` is lost and how it reconstructs; the "replacement seed" boundary.
- **Fencing:** [Epoch fencing](epoch-fencing.md) — how the `epochId` (and the pinned context)
  prevents a stale participant from reintroducing old data.
- **Gossip vs. join:** [Anti-entropy](anti-entropy.md) — the PULL reconciliation a *joining*
  replica uses to catch up after ordinary join (as opposed to the one-time genesis).
- **Evidence:** [Stage 3E execution results](../stage-3e-results.md) and the
  [Stage 3E verification runbook](../stage-3e-verification.md) — the end-to-end Kubernetes
  verification (2026-12-03): all three experiments passed, 130/130 records recovered, 3,380 record
  instances matched.
- **Visual conventions:** [GossipGrid visual design system](../visual-design.md).
