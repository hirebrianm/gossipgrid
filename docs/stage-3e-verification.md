# GossipGrid Stage 3E — Kubernetes Verification Runbook (Experiment B)

This runbook documents the **controlled, operator-authorized** end-to-end Kubernetes verification
of the lifecycle-enabled reconstruction workflow (Experiment B from
[ephemeral-state-and-recovery.md](concepts/ephemeral-state-and-recovery.md#experiment-b--lifecycle-enabled-reconstruction-implemented-cluster-verified-via-stage-3e)).
It is a guide for the operator; it does **not** automatically deploy, execute, or verify anything.

**Status:** Stage 3E is **complete** (2026-12-03, CST). All three experiments — cluster
establishment, ordinary replica reconstruction, and genesis seed reconstruction — were executed
and passed in a dedicated `gossipgrid-3e` namespace. The verified application commit is
`b2bd55f1742dd88ac40ef16c3b25f4cdf1be96c6` and the verified immutable image digest is
`sha256:d2d0defb208302bfaad788cb1d41a8b3f44fd5f70944de7327ea186a13ba78a3`. The retained
operational evidence was independently reviewed and accepted by the architect. See the
[execution results](stage-3e-results.md) for the authoritative record of the execution,
measurements, and independent evidence review.

**The single most important rule:** do not claim any experiment has passed before it has
actually been executed. A healthy final Pod does not prove its intermediate reconstruction
behavior. If a required assertion cannot be established using current diagnostics, explicitly
identify the observability gap rather than inventing evidence.

## 0. Scope and boundaries

This runbook covers the **isolated verification deployment** in a dedicated namespace, the
**controlled establishment of authority** (genesis grant, seed binding, finalization), and the
**three reconstruction experiments** (initial establishment, non-seed replacement, seed
replacement).

It does **not** cover:

- The all-replica-loss, operator-recovery, or GitOps rollback experiments (Milestones 5C, 9).
- Any modification to the existing 7A staging deployment (namespace `gossipgrid`).
- Production-code changes, new dependencies, or infrastructure changes.
- Automatic genesis, manually fabricated bindings, or metadata-reset procedures.
- Any deployment or live Kubernetes mutation (this document is preparation only).

## 1. Isolated verification deployment

### 1.1. Namespace

The verification workload runs in a **dedicated namespace** `gossipgrid-3e`, isolated from the
existing 7A staging deployment (namespace `gossipgrid`). The namespace must be **fresh and
empty** before the grant is issued: no prior GossipGrid ConfigMap, no prior Pods, no
recoverable data.

**Operator approval gate (namespace creation):** creating a namespace is a live
Kubernetes mutation. **Explicit operator approval is required before running
`kubectl create namespace`.** After creation, verify it is empty:

```bash
# Create the namespace (one-time, before any other step) — AFTER explicit operator
# approval. The context MUST be established before this command (section 2.0).
kubectl --context "$KUBE_CONTEXT" create namespace "$NAMESPACE"
# Verify it is empty (no GossipGrid resources).
kubectl --context "$KUBE_CONTEXT" get all -n "$NAMESPACE"
# expected: No resources found in gossipgrid-3e namespace
```

### 1.2. Helm values (verification)

The chart is rendered with the following values (an **override values file**, not the 7A
staging values). The image reference is set by **digest** (not tag).

**The verification image must contain both the accepted Stage 3D implementation AND the
Stage 3E structured reconstruction logging** (the uncommitted logging corrections in
`cmd/gossipgrid/reconstruction_worker_adapter.go`). It is therefore **NOT** built from
`54c0532` alone. The operator must use the **eventual independently accepted, committed,
and CI-validated verification HEAD** (the commit that carries both Stage 3D and Stage 3E)
and, for it:

1. Record the actual verification HEAD SHA.
2. Build and publish the image for that HEAD (the Docker image CI job is **manual** — see
   `.gitlab-ci.yml` — and has not been run; the image is **not yet published**).
3. Verify the **actual registry repository** and the **verified image digest** of that
   image, and record them.

**Do not invent an image digest or a registry address**: the `image.digest` and
`image.repository` below are clearly identified **placeholders for local rendering only**;
the deployment requires a verified, real registry and digest (see section 1.5). **The same
verified digest is used for the StatefulSet AND both genesis Jobs** (section 1.6).

```yaml
# values-3e-verification.yaml (operator-managed; NOT committed to the repository)
namespace: gossipgrid-3e
clusterDomain: cluster.local
publicFQDN: gossipgrid-3e.example.internal

image:
  # The actual registry repository (operator-verified; NOT an invented address).
  repository: REPLACE_WITH_VERIFIED_REGISTRY/gossipgrid
  # Pin by DIGEST (immutable; the tag is not used when digest is set — see the
  # chart's gossipgrid.image helper). PLACEHOLDER for local rendering only; the
  # operator must replace this with the verified, real digest of the verification
  # HEAD image before deployment (see section 1.5). The same verified digest is
  # used for the StatefulSet and both genesis Jobs (section 1.6).
  digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
  # The tag is NOT used when image.digest is set (the chart renders
  # repository@digest). Set it to the verification HEAD for reference only.
  tag: "REPLACE_WITH_VERIFICATION_HEAD"
  pullPolicy: IfNotPresent
  # The image-pull Secret (if the registry requires authentication) MUST exist
  # in gossipgrid-3e before the Pods and Jobs start (see section 1.5).
# imagePullSecrets is set at the top level (see the corrected values below).

# Image-pull credentials (the registry is private; the application Pods and the
# genesis/finalization Jobs all pull the same image). The Secret must exist in
# gossipgrid-3e.
imagePullSecrets:
  - name: REPLACE_WITH_PULL_SECRET_NAME

replicas: 5
podManagementPolicy: Parallel
discovery:
  expectedReplicas: 5

# Lifecycle (Milestone 5B/5C: ENABLED for verification).
lifecycle:
  enabled: true
  metadataKubernetes:
    enabled: true
    configMapName: gossipgrid-cluster-metadata
    metadataNamespace: gossipgrid-3e
  seedIdentity: gossipgrid-0

# Genesis and finalization RBAC (operator-managed Jobs; see sections 3–4).
genesis:
  enabled: true
finalize:
  enabled: true

# Initial anti-entropy synchronization barrier (7A enhancement; gates readiness).
initialSync:
  enabled: true

# Message retention (appropriate for the experiment: 7 days, hourly sweep).
messageRetention:
  enabled: true
  ttl: "168h"
  interval: "1h"

# Gateway: DISABLED for the isolated verification workload. The chart creates a
# SEPARATE Gateway (gossipgrid-3e-gateway) when gateway.enabled=true; it does NOT
# automatically reuse the existing shared Gateway (namespace gossipgrid). A
# browser-facing route is NOT genuinely needed for the verification (the operator
# accesses the app through localhost-bound port-forwarding, section 6.3;
# authentication and peer mTLS are retained). Do NOT enable the Gateway unless a
# browser-facing route is genuinely required.
gateway:
  enabled: false

# PodDisruptionBudget: minAvailable=4 for the 5-replica verification workload.
# This protects against APPLICABLE VOLUNTARY evictions (a node drain or a
# voluntary cordon) — it does NOT protect against direct Pod deletion (the
# replacement experiments delete a Pod directly, bypassing the PDB; the
# StatefulSet recreates it). minAvailable=4 ensures that a voluntary eviction
# can remove at most one replica at a time, preserving at least 4 live replicas
# so the remaining replicas can still reach each other. NOTE: the 4 available
# replicas are NOT a quorum requirement — the gossip grid has no quorum
# concept; any live replica that can reach the metadata and a peer can
# progress. The PDB is a voluntary-eviction safety net only.
podDisruptionBudget:
  enabled: true
  minAvailable: 4

# NetworkPolicy.
networkPolicy:
  enabled: true
  gatewayNamespace: kube-system
```

**Kubernetes API egress (lifecycle-enabled replicas).** The existing
NetworkPolicy (section 1.3) permits DNS, peer, and web egress but contains **no
explicit Kubernetes API egress allowance**. Lifecycle-enabled replicas
(`lifecycle.enabled=true` + `lifecycle.metadataKubernetes.enabled=true`) **require
access to the authoritative metadata ConfigMap** (the `k8smetadata` provider
issues `CoreV1().ConfigMaps(ns).Get` — a Kubernetes API-server call, over HTTPS on
port 443). Without an API egress allowance, the replicas cannot read the
ConfigMap, fail closed (no authoritative observation), and never progress past
`DISCOVERING`.

In a **Cilium** environment the narrowest appropriate allowance is **not** an
`ipBlock` to the entire cluster service CIDR (that would allow egress to every
Service in the cluster). Instead, Cilium supports **endpoint-entity egress rules**
that target the API server directly. Use the `kube-apiserver` entity on port 443:

```yaml
# The narrowest API-server egress allowance in a Cilium environment: a
# CiliumNetworkPolicy endpoint entity to the kube-apiserver (NOT the entire
# service CIDR, which would permit egress to all cluster Services). This is a
# SEPARATE, operator-applied policy (the chart's NetworkPolicy does not render
# it). Applying a CiliumNetworkPolicy requires separate operator approval.
apiVersion: cilium.io/v2
kind: CiliumNetworkPolicy
metadata:
  name: gossipgrid-api-egress
  namespace: gossipgrid-3e
spec:
  endpointSelector:
    matchLabels:
      app.kubernetes.io/name: gossipgrid
      # CRITICAL: the chart labels Pods with
      # app.kubernetes.io/instance: {{.Release.Name}} — NOT the namespace.
      # With the approved release name `gossipgrid`, the instance label is
      # `gossipgrid` (in namespace `gossipgrid-3e`). Selecting
      # `gossipgrid-3e` here matches NO Pods and the policy applies to
      # nothing.
      app.kubernetes.io/instance: gossipgrid
      app.kubernetes.io/component: peer
  egress:
    - toEntities:
        - kube-apiserver
      toPorts:
        - ports:
            - port: "443"
              protocol: TCP
```

> **Verify the policy selector against the rendered StatefulSet.** Before
> applying the CiliumNetworkPolicy, render the chart with the approved
> release name (`helm template gossipgrid deploy/helm/gossipgrid --namespace
> gossipgrid-3e -f values-3e-verification.yaml`) and confirm the Pod template
> labels. The chart sets `app.kubernetes.io/instance: {{.Release.Name}}`; with
> release name `gossipgrid` the rendered label is `gossipgrid`. The
> CiliumNetworkPolicy `endpointSelector` MUST match the rendered Pod labels
> exactly — use `app.kubernetes.io/instance: gossipgrid` (NOT
> `gossipgrid-3e`, the namespace, which is not a Pod label).
>
> **If the cluster is not Cilium**, fall back to a standard Kubernetes
> NetworkPolicy egress rule targeting the `kube-apiserver` Service's ClusterIP
> (a **single** IP, not the whole service CIDR) on port 443. Do **not** use
> `0.0.0.0/0` or the entire service CIDR as the "narrowest" allowance.

**Connectivity verification (operator, before deployment):** confirm the
replicas can reach the API server. The `k8smetadata` provider logs
`lifecycle: Kubernetes cluster-metadata provider enabled` on startup; a
connection failure is surfaced as a metadata read failure (the provider
classifies API errors — a permission denial, a timeout, or an unavailability).
Verify with: (a) the application logs show the provider enabled and no
metadata read errors; (b) a `kubectl exec`-free check (the scratch container
has no curl) — inspect the logs for the metadata poll (the provider re-reads
every 30s; a persistent read failure indicates the egress allowance is
missing or incorrect).

**Key differences from 7A staging:**

| Aspect | 7A staging | 3E verification |
| --- | --- | --- |
| Namespace | `gossipgrid` | `gossipgrid-3e` |
| Lifecycle | `false` (disabled) | `true` (enabled) |
| K8s metadata provider | `false` | `true` |
| Seed identity | `""` (not set) | `gossipgrid-0` |
| Genesis RBAC | `false` | `true` |
| Finalize RBAC | `false` | `true` |
| Image | `dev` tag | verification HEAD (immutable, digest-pinned) |
| Initial-sync barrier | `true` | `true` |

### 1.3. Helm rendering validation

The proposed values have been validated locally with `helm template` (no cluster
access). **The release name MUST be `gossipgrid` in every Helm-rendering command
** (the same name Argo CD uses for the Application's
`spec.helm.releaseName`) — the chart's `app.kubernetes.io/instance` label is
`{{.Release.Name}}`, so a different release name (e.g. `test-3e`) would produce
Pod labels that do not match the CiliumNetworkPolicy selector (section 1.3) or
the PDB. Render with the release name `gossipgrid`:

```bash
helm template gossipgrid deploy/helm/gossipgrid \
  --namespace gossipgrid-3e \
  -f values-3e-verification.yaml
```

**Rendered output: 1,156 lines, valid YAML (parsed with PyYAML).** All resources render in
namespace `gossipgrid-3e`. Key verified properties:

- **StatefulSet** `gossipgrid` with 5 replicas, `publishNotReadyAddresses: true` on the
  headless Service, `emptyDir` for `/data`, non-root (UID 65534), read-only root filesystem.
- **Environment variables** (from the rendered StatefulSet spec):
  - `GOSSIPGRID_LIFECYCLE_ENABLED` = `"true"`
  - `GOSSIPGRID_LIFECYCLE_METADATA_KUBERNETES` = `"true"`
  - `GOSSIPGRID_LIFECYCLE_METADATA_CONFIGMAP_NAME` = `"gossipgrid-cluster-metadata"`
  - `GOSSIPGRID_LIFECYCLE_METADATA_NAMESPACE` = `"gossipgrid-3e"`
  - `GOSSIPGRID_GENESIS_SEED_IDENTITY` = `"gossipgrid-0"`
  - `GOSSIPGRID_INITIAL_SYNC_BARRIER_ENABLED` = `"true"`
  - `GOSSIPGRID_DISCOVERY_DNS_NAME` = `"gossipgrid-headless.gossipgrid-3e.svc.cluster.local"`
  - `GOSSIPGRID_PEER_IDENTITY_SUFFIX` = `"gossipgrid-headless.gossipgrid-3e.svc.cluster.local"`
- **RBAC**: three separate ServiceAccounts (`gossipgrid`, `gossipgrid-genesis`,
  `gossipgrid-finalize`) with appropriately scoped Roles and RoleBindings in
  `gossipgrid-3e`.
- **Image**: rendered as `repository@digest` (immutable, digest-pinned; the local
  rendering uses the placeholder registry/digest from section 1.2 — the deployment
  requires the verified real registry and digest of the verification HEAD image).

### 1.4. Namespace-specific resource identities

All resources in `gossipgrid-3e` use the same names as the 7A deployment (the chart does not
prefix names with the namespace). Isolation is by **namespace**, not by resource name:

| Resource | Name | Namespace | DNS identity |
| --- | --- | --- | --- |
| StatefulSet | `gossipgrid` | `gossipgrid-3e` | `gossipgrid-<i>.gossipgrid-headless.gossipgrid-3e.svc.cluster.local` |
| Headless Service | `gossipgrid-headless` | `gossipgrid-3e` | `gossipgrid-headless.gossipgrid-3e.svc.cluster.local` |
| Web Service | `gossipgrid-web` | `gossipgrid-3e` | `gossipgrid-web.gossipgrid-3e.svc.cluster.local` |
| ConfigMap (metadata) | `gossipgrid-cluster-metadata` | `gossipgrid-3e` | n/a |
| ServiceAccount (app) | `gossipgrid` | `gossipgrid-3e` | n/a |
| ServiceAccount (genesis) | `gossipgrid-genesis` | `gossipgrid-3e` | n/a |
| ServiceAccount (finalize) | `gossipgrid-finalize` | `gossipgrid-3e` | n/a |

### 1.5. Cluster prerequisites (verify before deployment)

The following cluster-wide prerequisites must be confirmed against the **actual cluster**
(same as 7A; see `deploy/vault/PROVISIONING.md` for exact commands):

- [ ] cert-manager CSI driver registered (`kubectl --context "$KUBE_CONTEXT" get csidriver csi.cert-manager.io`).
- [ ] cert-manager Issuers `vault-workload` and `vault-browser` are Ready (cluster-wide or
      namespaced; the 3E namespace uses the same Issuers as 7A).
- [ ] The `gossipgrid-workload-ca-bundle` K8s Secret exists in `gossipgrid-3e` (the workload
      CA trust bundle; **must be created in the new namespace** before the Pods start).
- [ ] The `gossipgrid-auth` K8s Secret exists in `gossipgrid-3e` (VSO-synced from Vault;
      **must be created in the new namespace**).
- [ ] The immutable image for the **verification HEAD** (the verified registry repository
      @ the verified digest, section 1.2) is available in the private registry.
- [ ] Image-pull credentials: if the registry requires authentication, an
      `imagePullSecrets` entry must reference a Secret that exists in `gossipgrid-3e`.
- [ ] Cilium GatewayClass `cilium` exists (for the optional Gateway/HTTPRoute).
- [ ] The cluster DNS domain matches `clusterDomain` (default `cluster.local`).

**Namespace-scoped prerequisites (new for 3E):**

- [ ] The `gossipgrid-workload-ca-bundle` Secret is present in `gossipgrid-3e`:

  ```bash
  kubectl --context "$KUBE_CONTEXT" get secret gossipgrid-workload-ca-bundle -n "$NAMESPACE"
  ```

- [ ] The `gossipgrid-auth` Secret is present in `gossipgrid-3e`:

  ```bash
  kubectl --context "$KUBE_CONTEXT" get secret gossipgrid-auth -n "$NAMESPACE"
  ```

- [ ] An image-pull Secret exists in `gossipgrid-3e` (if the registry requires auth):

  ```bash
  kubectl --context "$KUBE_CONTEXT" get secret <pull-secret-name> -n "$NAMESPACE"
  ```

### 1.6. Genesis Job manifests (namespace and image corrections)

The genesis Job (`deploy/genesis/job.yaml`) and finalization Job
(`deploy/genesis/finalize-job.yaml`) are **operator-managed manifests** (not Helm templates).
For the 3E verification, the operator must apply **namespace-corrected and
image-corrected copies** of these manifests in `gossipgrid-3e`:

- **`namespace`**: `gossipgrid-3e` (not `gossipgrid`).
- **`image`**: the **same verified digest** used for the StatefulSet (section 1.2) — the
  verification HEAD image, pinned by digest (`repository@digest`), not a tag. **The
  StatefulSet and both genesis/finalization Jobs must all use the identical verified
  digest.**
- **`--namespace`** flag: `gossipgrid-3e` (the genesis subcommand creates the ConfigMap in
  this namespace).
- **`--configmap`** flag: `gossipgrid-cluster-metadata` (unchanged).
- **ServiceAccount names**: `gossipgrid-genesis` and `gossipgrid-finalize` (rendered by the
  chart's RBAC templates in `gossipgrid-3e` when `genesis.enabled: true` and
  `finalize.enabled: true`).

The corrected Job manifests are **operator-managed temporary files** (not committed to the
repository). The operator creates them in a temporary directory outside the repository.

## 2. Deployment procedure

**This section documents the procedure. Do not execute any Kubernetes mutation without
explicit operator approval at each step.**

### 2.0. Establish the Kubernetes context and namespace (BEFORE any cluster operation)

**Record the cluster context and namespace up front and use them explicitly in every
command** — in particular in every **mutation** command (creating the namespace,
creating Secrets, applying the CiliumNetworkPolicy, deleting a Pod, applying the
finalization Job). Relying on the kubectl default context/namespace risks operating on
the wrong cluster or on the existing 7A staging namespace (`gossipgrid`) instead of the
isolated `gossipgrid-3e`.

```bash
# Establish and record the context (record the EXACT name; reuse it everywhere).
# THE CONTEXT MUST BE ESTABLISHED BEFORE THE NAMESPACE-CREATION COMMAND.
KUBE_CONTEXT="$(kubectl config current-context)"
echo "KUBE_CONTEXT=$KUBE_CONTEXT"   # record this value in the run evidence
# Establish and record the namespace.
NAMESPACE="gossipgrid-3e"
echo "NAMESPACE=$NAMESPACE"
# Use explicit context + namespace in EVERY kubectl command, e.g.:
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pods
# Mutation examples (always explicit context + namespace):
kubectl --context "$KUBE_CONTEXT" create namespace "$NAMESPACE"
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" apply -f <manifest>
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" delete pod gossipgrid-3
```

> **Every actual Kubernetes command in this runbook uses `--context "$KUBE_CONTEXT"`
> and `-n "$NAMESPACE"` explicitly.** Do not instruct operators to add context
> arguments themselves — all commands below include the established explicit context
> and namespace. Never rely on the implicit default context or namespace.

### 2.1. Deploy the isolated workload

The deployment uses **one consistent Helm release name for local rendering and GitOps
deployment** and follows the **established Argo CD ownership model** (see
`deploy/argocd/application.yaml` and `docs/kubernetes-deployment.md`).

**Do not run `helm install` / `helm upgrade` directly against these resources** — that
would create a competing deployment controller. Argo CD owns deployment reconciliation:
it watches the GitOps repository and syncs the cluster to the recorded desired state.

1. **Local rendering (validation only, no cluster access):** render with the release name
   `gossipgrid` (the same name Argo CD uses), for the `gossipgrid-3e` namespace:

   ```bash
   helm template gossipgrid deploy/helm/gossipgrid \
     --namespace gossipgrid-3e \
     -f values-3e-verification.yaml
   ```

2. **BEFORE any GitOps deployment: verify the absence of a prior workload and
   recoverable data (section 2.3).** Do **not** record the Argo CD Application until
   the namespace is confirmed genuinely fresh (no prior GossipGrid ConfigMap, no prior
   Jobs, no prior StatefulSet/Service leftovers, no persistent storage, no recoverable
   data). **Stop and abort** if any prior metadata or recoverable data is found. The
   namespace must be empty *before* the grant is issued — a prior failed deployment or
   a leftover ConfigMap would be misinterpreted as existing authority.

3. **GitOps deployment:** only after step 2 passes, the operator records a **new Argo CD
   Application** (in the separate GitOps repository, per the established ownership model)
   with:
   - `spec.helm.releaseName: gossipgrid` (consistent with local rendering),
   - `spec.destination.namespace: gossipgrid-3e`,
   - `spec.syncPolicy.syncOptions: [CreateNamespace=true]`,
   - the verification values (the values-3e override, including the **verified digest**),
   - the chart source at the **verification HEAD** `targetRevision`.

   The operator applies/records that Application in the GitOps repository; Argo CD then
   reconciles `gossipgrid-3e` to the desired state.

4. **Bounded Pod startup check** (the startup probe accommodates CSI certificate
   issuance). Do **not** use an unbounded `kubectl -w` watch — poll with a bounded
   deadline instead. **Do NOT wait for `Ready` here**: with lifecycle enabled and no
   metadata ConfigMap yet, the Pods are expected to be **NotReady** (503 from `/readyz`)
   before the grant is issued. Wait for **Running** (not CrashLoopBackOff), then verify
   the listener and the expected NotReady state:

   ```bash
   # Bounded Pod PHASE check (up to 5 minutes): 5 Pods present and phase=Running
   # (not CrashLoopBackOff, not Pending indefinitely). Do NOT wait for Ready —
   # the readiness probe returns 503 (NotReady) until the authority is
   # established, which is the expected pre-grant state.
   # Use the ACTUAL .status.phase JSONPath (not the human-readable kubectl
   # STATUS column, which is a rendered display value, not a structured field).
   # The phase is checked, NOT the READY condition (0/1) — a separate gate.
   for i in $(seq 1 60); do
     running=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pods \
       -l app.kubernetes.io/name=gossipgrid \
       -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' 2>/dev/null \
       | grep -c '^Running$' || true)
     [ "$running" -eq 5 ] && break
     sleep 5
   done
   kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pods -l app.kubernetes.io/name=gossipgrid
   # Expected: 5 rows, each in the Running phase (0/1 Ready), i.e. NotReady.
   # The READY condition (0/1) is a separate gate; do not conflate it with phase.
   # ABORT if the deadline is reached without 5 Running Pods.
   [ "$running" -eq 5 ] || { echo "ERROR: only $running/5 Pods are Running after the bounded deadline; aborting" >&2; exit 1; }
   ```

**Expected:** 5 Pods `gossipgrid-0` through `gossipgrid-4` in `gossipgrid-3e`, each
**Running** (0/1 Ready) and **NotReady** (503 from `/readyz`). This is **expected** before
the grant is issued: the lifecycle controller has no authoritative metadata and fails
closed. **Do NOT require `Ready` before the authority is established** — `Ready` only
becomes true after the genesis grant, seed binding, and finalization (section 5).
Verify the listener is available: the headless Service still serves DNS records
(`publishNotReadyAddresses: true`), and the peer listener is up (mTLS handshakes are
possible). Confirm each Pod's `/readyz` returns 503 (expected, NotReady) rather than
treating NotReady as a failure.

**Operator approval gate 1:** confirm the 5 Pods exist in `gossipgrid-3e`, are **Running
(not CrashLoopBackOff)** (NotReady is the expected, correct state before the grant), the
peer listener is available, and the namespace contains no prior GossipGrid ConfigMap or
recoverable data. **Stop and abort** if any Pod is in CrashLoopBackOff, if the image
identity is incorrect, or if any prior metadata exists.

### 2.3. Verify the namespace is genuinely fresh and empty (BEFORE the GitOps deployment)

**Note:** `kubectl get all` does NOT establish the absence of all resources — it omits
ConfigMaps, Jobs, and (in some kubectl versions) other kinds. Use the complete check
below, which includes ConfigMaps, Jobs, StatefulSets, Pods, and persistent storage.

```bash
# No prior ConfigMap (the cluster metadata must be absent before a grant).
kubectl --context "$KUBE_CONTEXT" get configmap gossipgrid-cluster-metadata -n "$NAMESPACE"
# expected: Error from server (NotFound)

# No prior Jobs.
kubectl --context "$KUBE_CONTEXT" get job -n "$NAMESPACE"
# expected: No resources found

# No prior Pods with bindings (the Pods just started; their /data volumes are empty).
kubectl --context "$KUBE_CONTEXT" get pod -n "$NAMESPACE" -l app.kubernetes.io/name=gossipgrid
# (Cannot directly inspect SQLite from outside; the Pod logs will confirm "no binding"
#  if the application logs the state. Check the diagnostics endpoint after the
#  barrier completes, or inspect logs for "no local_metadata row".)

# No prior StatefulSets and Services (a prior failed deployment may leave them).
kubectl --context "$KUBE_CONTEXT" get statefulset,service -n "$NAMESPACE"

# Persistent storage (if any PV/PVC are used for the workload).
kubectl --context "$KUBE_CONTEXT" get pv,pvc -n "$NAMESPACE"
# expected: No resources found (the 3E verification uses emptyDir; no PVCs)
```

**Operator approval gate 2:** confirm the namespace is genuinely fresh (no ConfigMap, no
prior Jobs, no StatefulSet/Service leftovers, no persistent storage, no recoverable
data). **Stop and abort** if any prior metadata or recoverable data is found.

### 2.4. Verify the namespace-specific resources (per-namespace, not shared)

**The existing deployment's Issuers, CA bundles, auth Secrets, and image-pull
credentials are namespaced to `gossipgrid` and are NOT reusable in `gossipgrid-3e`.**
The operator MUST verify (or create) the following in `gossipgrid-3e`:

```bash
# 1. Peer mTLS issuing authority. The chart does NOT create a peer Certificate
# resource: the per-Pod peer mTLS certificates are issued directly by the
# cert-manager CSI driver (driver csi.cert-manager.io) from the volumeAttributes
# in the StatefulSet spec (volume "peer-certs"), one unique certificate per Pod,
# with no intermediate Kubernetes Secret (see
# deploy/helm/gossipgrid/templates/certmanager-certificate.yaml). The CSI driver
# issues from the Issuer/ClusterIssuer named by the chart values
# peerTLS.certManagerIssuerName (e.g. "vault-workload") or
# peerTLS.certManagerClusterIssuerName (a ClusterIssuer, if set). Verify the
# issuing authority exists and is Ready for the gossipgrid-3e namespace:
#   (a) if peerTLS.certManagerIssuerName is set:
kubectl --context "$KUBE_CONTEXT" get issuer <peerTLS.certManagerIssuerName> -n "$NAMESPACE"
#   (b) if peerTLS.certManagerClusterIssuerName is set:
kubectl --context "$KUBE_CONTEXT" get clusterissuer <peerTLS.certManagerClusterIssuerName>
# (The browser TLS certificate IS a cert-manager Certificate resource, rendered
#  by certmanager-browser-certificate.yaml; it is a separate concern from peer
#  mTLS.)

# 2. Vault signing-role permissions. The Vault PKI role that the Issuer
# (item 1) signs through MUST permit the per-Pod peer SANs for gossipgrid-3e.
# The CSI driver requests a unique certificate per Pod with the DNS SAN
# <statefulset-name>-<ordinal>.<peerServiceName>.<namespace>.svc.<clusterDomain>
# (see statefulset.yaml volumeAttributes, csi.cert-manager.io/dns-names). Verify
# the role's allowed_domains / allowed_other_sans cover those names:
vault read pki/roles/<role-name>
# e.g. the per-Pod SANs: gossipgrid-<i>.gossipgrid-headless.gossipgrid-3e.svc.cluster.local
# for i = 0..4.

# 3. Namespace-specific workload CA trust bundle. The peer mTLS trust anchor is
# the Secret named by peerTLS.trustBundleSecretName (default
# "gossipgrid-workload-ca-bundle"), mounted into the application Pods. It is
# distinct from the gossipgrid namespace's bundle. Verify it is present in
# gossipgrid-3e and corresponds to the issuing authority from item 1:
kubectl --context "$KUBE_CONTEXT" get secret gossipgrid-workload-ca-bundle -n "$NAMESPACE"
# (The operator confirms the bundle matches the CA that signed the per-Pod
#  peer certificates issued by the cert-manager CSI driver.)

# 4. Vault/VSO auth Secret. The app's vaultTokenSource (VSO) requires the
# gossipgrid-3e namespace to be added to the Vault policy (VSO namespace binding).
# Verify the VSO auth works:
# (the app logs a Vault auth failure if the namespace is not in the policy;
#  the operator adds gossipgrid-3e to the VSO policy in Vault before deployment).

# 5. Image-pull credentials. The image-pull Secret (or ServiceAccount's
# imagePullSecrets) for gossipgrid-3e must grant pull access to the registry
# for the verified image digest. Verify:
kubectl --context "$KUBE_CONTEXT" get secret -n "$NAMESPACE"   # the pull Secret (REPLACE_WITH_PULL_SECRET_NAME)
# (or confirm the ServiceAccount gossipgrid-3e has imagePullSecrets; the chart
#  renders the ServiceAccount with imagePullSecrets when imagePullSecrets is set).

# 6. Cluster DNS and Cilium policies. The gossipgrid-3e namespace's Pods must
# resolve the headless service DNS (gossipgrid-3e-headless) and peer DNS
# (gossipgrid-3e-0..4). Verify the Cilium policy (the chart's NetworkPolicy in
# section 1.3) is rendered in gossipgrid-3e:
kubectl --context "$KUBE_CONTEXT" get networkpolicy -n "$NAMESPACE"
# (and the API egress allowance from section 1.2, if applied).
```

**Operator approval gate 3 (pre-deployment):** confirm all namespace-specific
resources exist in `gossipgrid-3e`: the Issuer (or ClusterIssuer) that the
Certificate references, the Vault signing role with the correct peer SANs, the
VSO policy including `gossipgrid-3e`, and the image-pull credentials. **Stop and
abort** if any is missing or incorrect.

> **All namespace-specific infrastructure and image prerequisites are explicitly
> UNVERIFIED until operator cluster access.** This runbook documents the checks but does
> not execute them; the Issuer, CA bundle, auth Secret, VSO policy, image-pull
> credentials, verified image digest, and Cilium policy have all been prepared locally
> but **must be confirmed against the actual cluster by the operator** before any
> mutation. Do not assume any prerequisite is in place until it is verified on the
> cluster.

## 3. Controlling establishment of authority (genesis)

This section reuses the existing [genesis runbook](genesis-runbook.md) with namespace and
image corrections for `gossipgrid-3e`.

### 3.1. Issue the one-time genesis grant

**Preconditions (verified in sections 2.0–2.4 — in particular the fresh-namespace
check in 2.3 performed BEFORE the GitOps deployment, and the namespace-specific
prerequisites in 2.4):**

- The namespace is fresh and empty.
- The genesis RBAC is in place (rendered by the chart with `genesis.enabled: true`).
- The immutable image is available.

```bash
# Verify the genesis RBAC exists in the namespace.
kubectl --context "$KUBE_CONTEXT" get serviceaccount gossipgrid-genesis -n "$NAMESPACE"
kubectl --context "$KUBE_CONTEXT" get role gossipgrid-genesis -n "$NAMESPACE"
kubectl --context "$KUBE_CONTEXT" get rolebinding gossipgrid-genesis -n "$NAMESPACE"

# Apply the namespace-corrected genesis Job (see section 1.6 for the corrected manifest).
# The Job uses the SAME verified image digest as the StatefulSet (section 1.6).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" apply -f /tmp/genesis-job-3e.yaml

# Bounded wait for Job completion (do NOT use an unbounded `kubectl -f` log follow).
# A Job with backoffLimit: 0 and restartPolicy: Never reaches a terminal condition
# (succeeded=1) or stays Pending; poll with a bounded deadline.
# EXPLICITLY FAIL (exit non-zero) on timeout or Failed=True — do not merely print
# a condition and continue.
genesis_ok=0
for i in $(seq 1 60); do
  succeeded=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis \
    -o jsonpath='{.status.succeeded}' 2>/dev/null)
  [ "$succeeded" = "1" ] && genesis_ok=1 && break
  failed=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis \
    -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null)
  if [ "$failed" = "True" ]; then
    echo "ERROR: genesis Job FAILED" >&2
    kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis --tail=100
    exit 1
  fi
  sleep 5
done
if [ "$genesis_ok" -ne 1 ]; then
  echo "ERROR: genesis Job did not succeed within the bounded deadline (timeout)" >&2
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis --tail=100
  exit 1
fi
# Verify the Complete=True condition is actually present (not merely succeeded=1
# with no condition, and not a Failed condition).
complete_cond=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null)
if [ "$complete_cond" != "True" ]; then
  echo "ERROR: genesis Job Complete condition is not True (got: '$complete_cond'); aborting" >&2
  exit 1
fi
# Inspect the bounded logs (not a follow).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis --tail=100
```

**Expected output (on success):**

```text
genesis: cluster metadata created: cluster=<uuid> epoch=<uuid> generation=1
genesis: the one-time genesis authorization is in place (Initialized=false, GenesisAuthorized=true).
```

**Record the `clusterId` and `epochId`** from the ConfigMap:

```bash
kubectl --context "$KUBE_CONTEXT" get configmap gossipgrid-cluster-metadata -n "$NAMESPACE" \
  -o jsonpath='{.data.metadata}' | python3 -m json.tool
```

**Operator approval gate 3:** confirm the ConfigMap was created with the expected fields
(`initialized: false`, `genesisAuthorized: true`, `genesisConsumer: ""`, `dataLossProtected:
false`). **Stop and abort** if the ConfigMap already existed, is corrupted, or the Job
failed.

### 3.2. Verify the designated seed's durable binding

After the grant, the seed `gossipgrid-0` (with `GOSSIPGRID_GENESIS_SEED_IDENTITY=gossipgrid-0`
and lifecycle enabled) observes the outstanding authorization and enters `GENESIS`. The
genesis-entry loop periodically attempts `AuthorizeGenesis` until the seed is bound.

Wait for the seed to bind (the metadata poll interval is 30s; the seed binds on its next
poll cycle after observing the grant):

```bash
# Check the seed's lifecycle state via the peer-status endpoint (authenticated mTLS).
# (The scratch container has no curl; use port-forward to the seed's peer port 8443
#  and query /internal/status with a peer client, or inspect the application logs.)
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs gossipgrid-0 --tail=200 | grep -i "genesis\|bound\|GENESIS"

# Alternatively, port-forward to the seed's web port (localhost-bound, run in the
# background or as a separate bounded step; the record-verification utility in
# section 6.4 manages port-forwards with bounded startup waits and guaranteed
# cleanup) and check /api/diagnostics (requires an authenticated session; see the 7A
# staging runbook for login).
# Use the corrected forwarding behavior: kubectl assigns a free local port.
# Read the actual port from the kubectl output ("Forwarding from 127.0.0.1:<port> -> 8080").
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" port-forward \
  --address 127.0.0.1 pod/gossipgrid-0 :8080
# then: GET /api/diagnostics (authenticated)
# expected: lifecycle_state: "GENESIS", local_binding_present: true,
#           binding_matches_metadata: true, genesis_authorization_outstanding: true
```

**Expected:** the seed is in `GENESIS` state, its local binding is present and matches the
authoritative metadata, and the genesis authorization is still outstanding (unconsumed).

**Operator approval gate 4:** confirm the seed's binding via the diagnostics endpoint or
application logs. The seed must be in `GENESIS` (not `READY`, not `RECOVERY_REQUIRED`).
**Stop and abort** if the seed is in `RECOVERY_REQUIRED` or if the binding does not match.

### 3.3. Execute genesis finalization

**Preconditions (verified in section 3.2):**

- The seed is in `GENESIS` with a matching binding.
- The metadata reports an outstanding authorization.
- The finalization RBAC is in place.

```bash
# Verify the finalization RBAC exists.
kubectl --context "$KUBE_CONTEXT" get serviceaccount gossipgrid-finalize -n "$NAMESPACE"
kubectl --context "$KUBE_CONTEXT" get role gossipgrid-finalize -n "$NAMESPACE"
kubectl --context "$KUBE_CONTEXT" get rolebinding gossipgrid-finalize -n "$NAMESPACE"

# Before applying, VERIFY the finalization manifest carries ALL required arguments
# (the command fails closed if any are missing or mismatched):
#   --namespace gossipgrid-3e
#   --configmap gossipgrid-cluster-metadata
#   --cluster-id <grant cluster id>   (from section 3.1)
#   --epoch-id <grant epoch id>      (from section 3.1)
#   --genesis-consumer gossipgrid-0
#   --confirm-seed-bound
# and the SAME verified image digest as the StatefulSet (section 1.6).
# Verify the LOCAL manifest file (the Job does not exist yet — it is created by
# `kubectl apply`). Do NOT run `kubectl get job gossipgrid-genesis-finalize` as a
# preflight: the Job is not present before apply, so that check would be a
# no-op (NotFound) and would not verify the arguments.
grep -E "genesis-consumer|confirm-seed-bound|namespace|configmap" /tmp/finalize-job-3e.yaml

# Apply the namespace-corrected finalization Job (see section 1.6).
# The manifest already carries namespace: gossipgrid-3e in its spec; the
# --context and -n flags select the correct cluster and namespace for the
# kubectl API call itself.
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" apply -f /tmp/finalize-job-3e.yaml

# Bounded wait for Job completion (do NOT use an unbounded `kubectl -f` log follow).
# Require the ACTUAL Job Complete=True condition (succeeded=1) within a bounded
# deadline. EXPLICITLY FAIL (exit non-zero) on timeout or Failed=True — do not
# merely print a condition and continue. Do NOT treat the absence of a Failed
# condition alone as success.
finalize_ok=0
for i in $(seq 1 60); do
  succeeded=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis-finalize \
    -o jsonpath='{.status.succeeded}' 2>/dev/null)
  [ "$succeeded" = "1" ] && finalize_ok=1 && break
  failed=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis-finalize \
    -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null)
  if [ "$failed" = "True" ]; then
    echo "ERROR: finalization Job FAILED" >&2
    kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis-finalize --tail=100
    exit 1
  fi
  sleep 5
done
if [ "$finalize_ok" -ne 1 ]; then
  echo "ERROR: finalization Job did not succeed within the bounded deadline (timeout)" >&2
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis-finalize --tail=100
  exit 1
fi
# Verify the Complete=True condition is actually present (not merely succeeded=1
# with no condition, and not a Failed condition).
complete_cond=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get job gossipgrid-genesis-finalize -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null)
if [ "$complete_cond" != "True" ]; then
  echo "ERROR: finalization Job Complete condition is not True (got: '$complete_cond'); aborting" >&2
  exit 1
fi
# Inspect the bounded logs (not a follow).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs job/gossipgrid-genesis-finalize --tail=100
```

**Expected output (on success):** the Job exits 0. The ConfigMap now reports:

```json
{
  "schemaVersion": 1,
  "clusterId": "<grant-cluster-id>",
  "epochId": "<grant-epoch-id>",
  "generation": 1,
  "initialized": true,
  "genesisAuthorized": false,
  "genesisConsumer": "gossipgrid-0",
  "everAcceptedMessages": false,
  "dataLossProtected": true
}
```

**Operator approval gate 5:** confirm the ConfigMap reports the finalized state
(`initialized: true`, `genesisAuthorized: false`, `genesisConsumer: "gossipgrid-0"`,
`dataLossProtected: true`). **Stop and abort** if the finalization failed or the metadata
is in an unexpected state.

### 3.4. Wait for the remaining replicas to join and reconstruct

After finalization, the seed observes the finalized metadata and transitions
`GENESIS → READY`. The remaining four replicas (which were in `DISCOVERING` with no binding)
observe the finalized metadata and follow the ordinary join-provenance path:
`AuthorizeJoin` → `SYNCING` → baseline reconstruction → catch-up → controlled `READY`
promotion (Stage 3D).

The production `ReconstructionWorker` drives this automatically: it attempts `AuthorizeJoin`,
drives the `CatchUpOrchestrator` (baseline + catch-up), and invokes `PromoteAfterCatchUp`.

```bash
# Bounded wait for all 5 Pods to become Ready (do NOT use an unbounded `kubectl -w`
# watch). The bounded deadline is 10 minutes (the reconstruction budget is 5 minutes).
# This is a READINESS wait (after finalization), not a Pod phase check.
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" wait --for=condition=Ready pod \
  -l app.kubernetes.io/name=gossipgrid \
  --timeout=600s
# Check the StatefulSet (5/5 Ready when all replicas complete reconstruction).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get statefulset gossipgrid
```

**Expected:** all 5 Pods become `1/1 Ready`. The StatefulSet reports `5/5 Ready`.

**Bounded timeout:** the reconstruction worker uses conservative production defaults
(metadata poll 30s, join backoff 5s–60s, coordinator execution budget 60s, sweep budget
30s). With 5 replicas and a small inventory, all replicas should reach `READY` within
**5 minutes** of finalization. If any replica is not Ready after 10 minutes, investigate
(see section 6.3 for observability).

**Operator approval gate 6:** confirm all 5 Pods are `1/1 Ready` in `gossipgrid-3e`.
**Stop and abort** if any replica is in `RECOVERY_REQUIRED` or remains unready beyond
the bounded timeout.

### 3.5. Distinguishing lifecycle READY from the readiness barrier

`/readyz` returns 200 **only** when **both** hold:

1. The lifecycle authorizes readiness (the replica is in `READY` or `DEGRADED` with a fresh,
   valid, matching authoritative observation).
2. The initial-sync barrier is complete (a full inventory pass against all 4 expected remote
   peers has been observed by the anti-entropy engine).

These are **independent** conditions:

- A replica can be in `READY` (lifecycle) but still have a pending initial-sync barrier
  (the barrier is driven by the anti-entropy engine, not the lifecycle state machine).
- A replica can have a complete initial-sync barrier but be in `SYNCING` (lifecycle not yet
  promoted).

The **actual `/readyz` result** (200/503) is the combined decision. The Kubernetes Pod
`Ready` condition reflects `/readyz` (the readiness probe checks `/readyz`).

## 4. Reconstruction experiments

### 4.1. Experiment 1 — Initial cluster establishment

**Preconditions:** the deployment is complete (section 2), the grant has been issued
(section 3.1), the seed is bound (section 3.2), finalization is complete (section 3.3),
and all 5 replicas are Ready (section 3.4).

**Verification checklist:**

- [ ] **Exactly one authorized genesis consumer.** The ConfigMap reports
      `genesisConsumer: "gossipgrid-0"` and `genesisAuthorized: false`. No other replica
      entered `GENESIS` (check application logs for "genesis authorized and bound" — only
      the seed should have this log entry).
- [ ] **All five replicas bind to the same cluster and epoch.** Check each replica's
      `/api/diagnostics` (authenticated) or `GET /internal/status` (peer mTLS):
      `cluster_id` and `epoch_id` must match the ConfigMap values on all 5 replicas.
- [ ] **Non-seed replicas completed ordinary authorized joining.** The application logs
      for `gossipgrid-1` through `gossipgrid-4` show "join: local database bound to
      authorized epoch" with `provenance: "join"` (not `"genesis"`).
- [ ] **All replicas reach lifecycle READY.** `lifecycle_state: "READY"` on all 5 replicas
      (diagnostics endpoint or peer-status endpoint).
- [ ] **All replicas independently satisfy /readyz.** `kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pods`
      shows `1/1 Ready` for all 5. Port-forward to each Pod and verify `/readyz` returns
      200 with `ready: true`.
- [ ] **Peer discovery and authenticated mTLS operate correctly.** Each replica's
      diagnostics reports `peer_count: 5` (including itself) or `peer_count: 4` (remote
      peers only, depending on the diagnostic). The peer mTLS handshake succeeds
      (no TLS errors in logs).

**Evidence to capture:**

- `kubectl --context "$KUBE_CONTEXT" get configmap gossipgrid-cluster-metadata -n "$NAMESPACE" -o yaml`
- Per-Pod: `kubectl --context "$KUBE_CONTEXT" logs gossipgrid-<i> -n "$NAMESPACE" --tail=200 | grep -i "join\|genesis\|bound\|READY\|promotion"`
- Per-Pod: `/readyz` HTTP status and JSON (via port-forward)
- Per-Pod: `/api/diagnostics` JSON (authenticated; via port-forward)
- `kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pods -l app.kubernetes.io/name=gossipgrid -o wide`

**Abort conditions:**

- Any replica in `RECOVERY_REQUIRED`.
- Cluster/epoch mismatch between replicas.
- More than one genesis consumer (should be impossible; the one-time token is consumed
  atomically).
- mTLS handshake failures.

### 4.2. Experiment 2 — Ordinary replica replacement

**Preconditions:** Experiment 1 has passed. All 5 replicas are healthy and `READY`.

**Step 1: Create test messages (130 uniquely identifiable retained messages).**

Create **130** messages with unique, identifiable bodies (sufficient to exercise
multiple baseline inventory pages AND multiple API pagination pages: the anti-entropy
page size is 128, so ≥128 messages guarantees at least one full page plus a partial page;
the API pagination limit is 100, so 130 messages guarantees at least two pagination pages
(100 + 30)). **Do NOT settle for message counts or spot checks** — create 130 uniquely
identifiable messages with distinct bodies, and verify all four immutable fields.

Use the **delivered, executable record-verification utility** (section 6.4,
`scripts/gossipgrid-3e-evidence.py`, Python 3 stdlib — no dependencies) in its
**create-and-capture mode**. The utility:

- **requires an empty message collection before creating any test records** (aborts if
  any message already exists, so the 130 created are the complete, authoritative set);
- logs in once (form-encoded `POST /login`, expecting HTTP 303, capturing the
  `gossipgrid_session` and `gossipgrid_csrf` cookies; a single-admin
  common-signing-key means one login is valid across all replicas);
- POSTs 130 messages (body `3e-verify-msg-N` for N=1..130) with the `X-CSRF-Token`
  header; **`POST /api/messages` returns HTTP 201 and the actual committed record** —
  the utility **captures the returned records (id, body, origin, created_at) as the
  authoritative reference collection**. The bodies `3e-verify-msg-N` are **NOT** the
  message IDs; the utility **does not generate replacement reference IDs or infer them
  from the message bodies**;
- **confirms all five replicas have an empty message collection** before creating any
  test records (aborts if any replica is non-empty), and
- **aborts on an ambiguous or failed write and does not automatically retry a POST that
  might already have committed** (a non-201 response aborts the run);
- **preserves acknowledged POST responses incrementally in a partial-write journal**
  (`reference.partial.json` in the per-run evidence directory): after each acknowledged
  (201) write the journal is atomically updated (temp file + `os.replace`, 0600
  permissions, exclusive directory) so a crashed or interrupted run never loses an already
  committed record, and the journal is **preserved (not deleted) when a later write is
  ambiguous or fails** — the run aborts without publishing an incomplete reference as the
  completed dataset;
- **rejects duplicate returned record IDs immediately** (a re-POST that returns an ID
  already captured is a fatal error, not a silent retry);
- saves the **original reference dataset outside the repository** (the
  `--evidence-dir` location, e.g. `~/gossipgrid-3e-evidence/`) as an **immutable
  completed reference** (written once; on a re-run the loaded reference's IDs and
  immutable fields are validated against the new collection), and
- **keeps credentials secure** (the admin password is read from a `--password-file`,
  validated as a regular file with 0600 permissions, never placed in command arguments,
  logs, or evidence; the session/CSRF cookies are held **in memory only** — there is NO
  cookie-jar file on disk, so nothing to remove on cleanup).

```bash
# Create-and-capture (AFTER explicit operator approval). The password is read from a
# 0600 file (never a command argument); the reference dataset is saved outside the repo.
python3 scripts/gossipgrid-3e-evidence.py \
  --mode create-and-capture \
  --namespace gossipgrid-3e \
  --replicas 5 \
  --password-file ~/secrets/gossipgrid-3e-admin-password \
  --evidence-dir ~/gossipgrid-3e-evidence
```

**Reproducible evidence layout (distinct per invocation).** Each run creates a
**distinct evidence subdirectory** named by a per-invocation run identifier under
`--evidence-dir`, so the original reference and previous evidence are **never
overwritten** (a new run writes a new subdirectory; the original `reference.json` is
preserved). Within that per-run directory the utility keeps a **partial-write journal**
(`reference.partial.json`, 0600) that is updated incrementally as records are
acknowledged and **preserved if the run aborts**, plus the **immutable completed
reference** (`reference.json`) once all 130 are committed, and (after verify-only
convergence) **the actual complete record collection from each of the five replicas** as
a **per-replica evidence file** (e.g. `gossipgrid-0.json` … `gossipgrid-4.json`) plus a
concise comparison. Each
per-replica evidence file records:

- the **intended Kubernetes context** (`KUBE_CONTEXT`) and **namespace**
  (`gossipgrid-3e`);
- the **replica identity** (`gossipgrid-0` … `gossipgrid-4`);
- the **actual Pod UID** (captured for that collection);
- the **complete record collection** (all 130 committed records: id, body, origin,
  created_at) and a concise match/compare result.

**No credentials are ever stored** in any evidence file (the admin password, session
cookie, and CSRF token are absent; only the record collection and metadata above are
written).

**Step 2: Verify complete immutable record collection has converged.**

Wait for gossip fanout and anti-entropy to converge. **Do NOT settle for message counts
or spot checks** — verify the **complete, authoritative, immutable record collection**
on **every** replica before replacing anything. The message-list API returns an object
`{messages, total, limit, offset}` with a **default page size of 50 and a maximum of 100**.
The existing `len(msgs)` command (which counts the object's top-level keys, not the
messages) is **incorrect**. Use the record-verification utility (section 6.4,
`scripts/gossipgrid-3e-evidence.py`) in **verify-only mode** (which **never creates
additional messages**), which:

- retrieves **every paginated message-list response** (walks `offset` with `limit=100`
  until `offset + len(messages) >= total`, asserting `total == 130`);
- captures the **authoritative immutable records** (all 130 messages);
- **rejects missing IDs, duplicate IDs, and unexpected records** (the set of IDs must be
  exactly the **actual committed record IDs** captured in the authoritative reference
  dataset — **NOT** the message bodies `3e-verify-msg-N`; the bodies are the message
  contents, not the IDs, and replacement reference IDs must never be inferred from the
  bodies);
- **compares all four immutable fields** (id, body, origin, created_at) across replicas,
  including the timestamp instants (the `created_at` is RFC3339; compare the parsed
  instants, not just the string, in case of timezone formatting differences);
- **uses typed comparison verdicts, not diagnostic-string matching**: a **complete
  matching** collection on a replica is a success; a **clean incomplete subset** (no
  missing/duplicate/unexpected records, just fewer than 130) is retriable (retry within
  the convergence deadline); **unexpected, duplicate, or conflicting** records, or an
  **inconsistent pagination snapshot** (the returned `offset`/`limit`/`total`/message
  count does not match what was requested), are **fatal** (abort, do not retry);
- **retains the actual matched snapshots from successful convergence** — it does NOT
  perform another collection after convergence and then return success even if that
  later collection mismatches; a **failed final comparison can never produce a success
  exit code**, and the run must confirm **all five** expected replicas converged.

**Bounded timeout:** gossip fanout (fanout=2, rounds=3) converges within ~30s; anti-entropy
(30s interval) completes a full pass within ~60s. Allow **3 minutes** for full convergence.
The helper uses bounded HTTP timeouts (10s), an ACTUAL overall convergence deadline, and
port-forward startup checks (30s, each port-forward established and verified BEFORE any
credentials are transmitted), and guarantees cleanup (terminates and reaps all
port-forward subprocesses, releases local ports, in-memory cookies are simply dropped —
there is no cookie-jar file to remove) on exit, including on failure and interrupt.

**Step 3: Record the target replica's state (select one non-seed replica, e.g. gossipgrid-3).**

**Record the actual Pod UID and container imageID** (not just the image spec). The
container `imageID` is the **actual** image identity (the digest as pulled and resolved
by the runtime), which is the ground truth for verifying the replacement used the same
verified image. The image **spec** (`.spec.containers[0].image`) may be a
`repository@digest` or `repository:tag` reference; the `imageID` is the resolved digest.

```bash
# Record the Pod UID (ground truth for the "different Pod UID" check).
OLD_POD_UID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
  -o jsonpath='{.metadata.uid}')"
echo "OLD_POD_UID=$OLD_POD_UID"   # record in the verification record

# Record the container imageID (the ACTUAL image identity, the resolved digest).
OLD_IMAGE_ID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
  -o jsonpath='{.status.containerStatuses[0].imageID}')"
echo "OLD_IMAGE_ID=$OLD_IMAGE_ID"   # record in the verification record

# (Also record the image spec for reference:
#  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
#    -o jsonpath='{.spec.containers[0].image}')
# /api/diagnostics (authenticated): lifecycle_state, cluster_id, epoch_id,
# local_binding_present, binding_matches_metadata
# /readyz: HTTP status and JSON
```

**Record these values in the verification record** (the Pod UID and imageID). They are
the references against which the replacement (step 5) is verified.

**Step 4: Replace the Pod (explicit operator approval required).**

Deleting a Pod is a live Kubernetes mutation. **Explicit operator approval is required
before running `kubectl delete pod`** (a separate approval per Pod deletion, including
the seed deletion in Experiment 3, section 4.3).

```bash
# Delete ONLY the authorized Pod (AFTER explicit operator approval). The StatefulSet
# controller recreates it with a fresh emptyDir (the local SQLite is lost). The new
# Pod starts with an empty database.
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" delete pod gossipgrid-3
```

**Step 5: Verify the replacement's different Pod UID (BEFORE waiting for readiness).**

**Verify the new Pod's UID first** — the new Pod's UID **must** differ from the recorded
UID (step 3). Confirm this **before** waiting for readiness: a matching UID would
indicate the Pod was not actually replaced (a no-op), which invalidates the experiment
and means waiting for readiness is pointless. Use a **bounded loop** to obtain a
genuinely different UID, verify the replacement image identity, and **only then**
wait for readiness.

```bash
# Bounded loop: wait for the replacement Pod to appear with a DIFFERENT UID.
# Do NOT use a single wait — the old Pod may still be terminating when the new
# Pod is created, and a single check may see the old Pod (same UID) or a
# partially-created Pod. Poll until a Pod with a genuinely different UID exists.
# The bounded deadline is 120 s (the StatefulSet controller recreates the Pod
# promptly after the old one is gone).
NEW_POD_UID=""
for i in $(seq 1 24); do
  # The Pod must exist, be in the Running phase, and have a UID different from
  # OLD_POD_UID. The phase check (.status.phase JSONPath) confirms the Pod
  # is actually running (not Pending or Terminating).
  candidate_uid=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
    -o jsonpath='{.metadata.uid}' 2>/dev/null)
  candidate_phase=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
    -o jsonpath='{.status.phase}' 2>/dev/null)
  if [ -n "$candidate_uid" ] && [ "$candidate_uid" != "$OLD_POD_UID" ] && [ "$candidate_phase" = "Running" ]; then
    NEW_POD_UID="$candidate_uid"
    break
  fi
  sleep 5
done

if [ -z "$NEW_POD_UID" ]; then
  echo "ABORT: replacement Pod did not appear with a different UID within 120 s"
  exit 1
fi
echo "NEW_POD_UID=$NEW_POD_UID"   # record in the verification record
echo "OLD_POD_UID=$OLD_POD_UID"   # for comparison in the record
echo "UID differs: $([ "$NEW_POD_UID" != "$OLD_POD_UID" ] && echo YES || echo NO)"

# Verify the replacement image identity: the new Pod's container imageID must
# match the recorded imageID (step 3). This proves the replacement used the
# same verified image (the same digest), not a different image.
NEW_IMAGE_ID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-3 \
  -o jsonpath='{.status.containerStatuses[0].imageID}')"
echo "NEW_IMAGE_ID=$NEW_IMAGE_ID"   # record in the verification record
if [ "$NEW_IMAGE_ID" != "$OLD_IMAGE_ID" ]; then
  echo "ABORT: replacement imageID ($NEW_IMAGE_ID) does not match recorded imageID ($OLD_IMAGE_ID)"
  exit 1
fi
echo "Image identity matches: YES"

# Only after the UID is confirmed different AND the imageID matches, wait for the
# replacement to become Ready (do NOT use an unbounded kubectl -w watch; bounded
# deadline 10 minutes — the reconstruction budget is 5 minutes).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" wait --for=condition=Ready pod/gossipgrid-3 \
  --timeout=600s
```

**Step 6: Repeat the complete record comparison.**

**Repeat the complete immutable record comparison** (step 2's procedure) **after each
replacement** using the record-verification utility (section 6.4,
`scripts/gossipgrid-3e-evidence.py`) in **verify-only mode** (which never creates
additional messages), verified against the **original reference dataset** captured in
step 1. The utility re-verifies the complete converged collection (all 130 messages, all
four immutable fields, pagination, no missing/duplicate/unexpected records) on the
replacement **and** on all surviving replicas (which must preserve the same collection —
the replacement's reconstruction must not have lost or duplicated any records, and the
survivors must be unchanged).

```bash
# Verify-only after replacement (AFTER explicit operator approval). Never creates
# additional messages; compares against the original reference dataset.
python3 scripts/gossipgrid-3e-evidence.py \
  --mode verify-only \
  --namespace gossipgrid-3e \
  --replicas 5 \
  --password-file ~/secrets/gossipgrid-3e-admin-password \
  --evidence-dir ~/gossipgrid-3e-evidence \
  --reference ~/gossipgrid-3e-evidence/reference.json \
  --replica gossipgrid-3
```

**Verification checklist:**

- [ ] **Different Pod UID.** The new Pod's UID differs from the recorded UID (step 3).
      **Verify this before accepting readiness** — a matching UID would indicate the Pod
      was not actually replaced (a no-op), which invalidates the experiment.
- [ ] **Matching imageID.** The new Pod's container imageID **matches** the recorded
      imageID (step 3). This proves the replacement used the same verified image
      digest, not a different image. A mismatch indicates the replacement pulled a
      different image (e.g. a different tag or a corrupted pull), which invalidates the
      experiment.
- [ ] **Fresh ephemeral storage.** The new Pod's `/data` is a fresh `emptyDir` (no prior
      SQLite). The application log shows "no local_metadata row" or the diagnostics
      initially reports `local_binding_present: false`.
- [ ] **Automatic authenticated joining.** The application log shows "join: local
      database bound to authorized epoch" with `provenance: "join"`.
- [ ] **Baseline reconstruction and initial catch-up.** The application log shows
      reconstruction activity (the `ReconstructionWorker` drives the
      `CatchUpOrchestrator`). Check for the **new structured reconstruction log lines**
      (section 5.3): "reconstruction: catch-up session complete" with the correct
      phase, record accounting, and completion evidence.
- [ ] **Controlled READY promotion.** The application log shows "lifecycle: catch-up
      promotion to READY" with `from: SYNCING`, `to: READY`, and the correct
      cluster/epoch.
- [ ] **Independent readiness-barrier completion.** The `/readyz` response shows
      `initial_sync_complete: true` (the barrier completed its full inventory pass
      against all 4 surviving peers).
- [ ] **Recovery of every expected immutable record (complete, not spot-check).** The
      record-verification utility (section 6.4, verify-only mode) confirms all 130
      messages are present on the replacement with **all four immutable fields matching**
      the pre-replacement reference (id, body, origin, created_at instants). **No
      missing, duplicate, or unexpected records** (a complete ID-set and field
      comparison — not a count or spot check).
- [ ] **Surviving replicas preserve the same collection.** The record-verification
      utility (section 6.4, verify-only mode) confirms the 4 surviving replicas
      (`gossipgrid-0/1/2/4`) still have the same complete collection (all 130, all four
      fields matching the original reference dataset) — the replacement's reconstruction
      did not cause data loss or divergence on the survivors.

**Readiness caveat:** **Do NOT claim readiness alone establishes successful
reconstruction.** A Pod can be `1/1 Ready` (lifecycle READY + initial-sync barrier
complete) yet have a silently failed or incomplete reconstruction (e.g. the
reconstruction worker errored but the barrier completed against partial data, or the
lifecycle authorized readiness on a stale observation). The **complete immutable record
comparison** (step 6) is the authoritative evidence of successful reconstruction —
not the `Ready` condition. The `Ready` condition is a necessary but not sufficient
indicator.

- [ ] **Unchanged authoritative cluster and epoch.** The ConfigMap is unchanged
      (`clusterId`, `epochId`, `generation`, `genesisConsumer` all match the original
      grant values).
- [ ] **Continued operation of surviving replicas.** The other 4 replicas remain
      `1/1 Ready`, their message counts are unchanged (130), and they continue to
      serve requests.

**Evidence to capture:**

- Old and new Pod UIDs.
- Timestamps: deletion time, new Pod start time, new Pod Ready time.
- Application logs for the replacement (join, reconstruction, promotion, barrier).
- `/readyz` JSON at the moment the barrier completes.
- The **complete immutable record comparison** on the replacement (all 130 records, all
  four fields, the utility's verify-only output — **not** a count or spot check).
- ConfigMap (unchanged — re-verify after replacement).
- Surviving replicas' `/readyz` and their **complete immutable record comparison**
  (all 130 records, all four fields).

**Abort conditions:**

- The replacement enters `RECOVERY_REQUIRED`.
- The replacement's binding does not match the authoritative metadata.
- Message loss: the replacement has fewer than 130 messages after the barrier completes
  (the barrier guarantees a full inventory pass, but not that all records were fetched
  within the pass — the fetch/insert happens within the pass; if records are missing,
  investigate the anti-entropy fetch path).
- Surviving replicas degrade or restart.

### 4.3. Experiment 3 — Replacement of the designated genesis seed

**Preconditions:** Experiment 2 has passed. All 5 replicas are healthy and `READY`.

**Key constraint:** the seed `gossipgrid-0` is replaced. The replacement must follow the
**ordinary join-provenance reconstruction path** (not a new genesis authorization). The
genesis authorization was consumed at finalization (`genesisAuthorized: false`,
`dataLossProtected: true`), so the replacement seed **cannot** re-enter `GENESIS`. It
follows the same path as any other join-provenance replica: `AuthorizeJoin` →
`SYNCING` → baseline → catch-up → `READY`.

**Explicit operator approval is required before deleting the seed Pod** (a live
Kubernetes mutation, a separate approval per Pod deletion). Follow the **same
replacement-verification procedure as Experiment 2** (section 4.2, steps 3–5):
capture the old UID and imageID before deletion, delete only the authorized Pod,
use a bounded loop to obtain a genuinely different UID, verify the replacement
image identity, and only then wait for READY.

```bash
# Capture the old seed Pod UID and imageID BEFORE deletion.
OLD_SEED_UID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-0 \
  -o jsonpath='{.metadata.uid}')"
echo "OLD_SEED_UID=$OLD_SEED_UID"   # record in the verification record
OLD_SEED_IMAGE_ID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-0 \
  -o jsonpath='{.status.containerStatuses[0].imageID}')"
echo "OLD_SEED_IMAGE_ID=$OLD_SEED_IMAGE_ID"   # record in the verification record

# Delete ONLY the authorized seed Pod (AFTER explicit operator approval). The
# StatefulSet controller recreates it with a fresh emptyDir (the local SQLite is
# lost).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" delete pod gossipgrid-0

# Bounded loop: wait for the replacement seed Pod to appear with a DIFFERENT UID
# and Running phase. Same procedure as section 4.2 step 5.
NEW_SEED_UID=""
for i in $(seq 1 24); do
  candidate_uid=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-0 \
    -o jsonpath='{.metadata.uid}' 2>/dev/null)
  candidate_phase=$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-0 \
    -o jsonpath='{.status.phase}' 2>/dev/null)
  if [ -n "$candidate_uid" ] && [ "$candidate_uid" != "$OLD_SEED_UID" ] && [ "$candidate_phase" = "Running" ]; then
    NEW_SEED_UID="$candidate_uid"
    break
  fi
  sleep 5
done

if [ -z "$NEW_SEED_UID" ]; then
  echo "ABORT: replacement seed Pod did not appear with a different UID within 120 s"
  exit 1
fi
echo "NEW_SEED_UID=$NEW_SEED_UID"   # record in the verification record

# Verify the replacement image identity.
NEW_SEED_IMAGE_ID="$(kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get pod gossipgrid-0 \
  -o jsonpath='{.status.containerStatuses[0].imageID}')"
if [ "$NEW_SEED_IMAGE_ID" != "$OLD_SEED_IMAGE_ID" ]; then
  echo "ABORT: replacement seed imageID does not match recorded imageID"
  exit 1
fi
echo "Seed image identity matches: YES"

# Only after UID confirmed different AND imageID matches, wait for the
# replacement seed to become Ready (bounded deadline 10 minutes).
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" wait --for=condition=Ready pod/gossipgrid-0 \
  --timeout=600s
```

**Verification checklist:**

- [ ] **Different Pod UID.** The new `gossipgrid-0` has a different UID.
- [ ] **Fresh ephemeral storage.** No prior SQLite; no prior binding.
- [ ] **Ordinary join-provenance reconstruction.** The application log shows "join: local
      database bound to authorized epoch" with `provenance: "join"` (NOT `"genesis"`).
      The `AuthorizeJoin` path is used, not `AuthorizeGenesis` (the genesis authorization
      is consumed; `AuthorizeGenesis` is a no-op for a non-seed-eligible replica or a
      replica in a finalized epoch with `dataLossProtected: true`).
- [ ] **No new genesis authorization.** The ConfigMap is unchanged:
      `genesisAuthorized: false`, `genesisConsumer: "gossipgrid-0"`, `dataLossProtected:
      true`. The replacement did not re-enter `GENESIS`.
- [ ] **Baseline reconstruction and controlled READY promotion.** Same verification as
      Experiment 2 (log entries for join, reconstruction, catch-up promotion).
- [ ] **Original finalized metadata unchanged.** The ConfigMap's `clusterId`, `epochId`,
      `generation`, `genesisConsumer`, `initialized`, `genesisAuthorized`, and
      `dataLossProtected` are all unchanged from the original finalization.
- [ ] **All 130 test messages recovered (complete, not spot-check).** The
      record-verification utility (section 6.4, verify-only mode) confirms all 130
      messages are present on the replacement with **all four immutable fields matching**
      the original reference dataset (id, body, origin, created_at instants) — no
      missing, duplicate, or unexpected records.
- [ ] **Surviving replicas unchanged (complete, not spot-check).** The other 4 replicas
      remain Ready, and the record-verification utility confirms each has the same
      complete collection (all 130 records, all four fields matching).

**The seed identity must not grant new genesis privileges.** The `GOSSIPGRID_GENESIS_SEED_IDENTITY`
environment variable is still set to `gossipgrid-0` on the replacement (it is in the
StatefulSet spec). However, the genesis path is **gated**: `AuthorizeGenesis` requires
`GenesisAuthorized: true` AND `Initialized: false` AND `GenesisConsumer: ""` AND
`DataLossProtected: false`. After finalization, all of these conditions are false, so
the genesis path is a no-op. The replacement follows the ordinary join path.

**Evidence to capture:**

- Old and new Pod UIDs.
- Application logs for the replacement (confirm `provenance: "join"`, not `"genesis"`).
- ConfigMap (unchanged — re-verify after replacement).
- The **complete immutable record comparison** on the replacement (all 130 records, all
  four fields — the utility's verify-only output, not a count or spot check).
- All 5 replicas `1/1 Ready` (with the **complete immutable record comparison** on each
  surviving replica).

**Abort conditions:**

- The replacement enters `GENESIS` (should be impossible; the authorization is consumed).
- The replacement enters `RECOVERY_REQUIRED`.
- The ConfigMap changes (any field).
- Message loss.

## 5. Evidence collection

### 5.1. Evidence directory

Use a **reproducible evidence directory outside the repository** (e.g.
`~/gossipgrid-3e-evidence/`):

```bash
mkdir -p ~/gossipgrid-3e-evidence/{configmap,pods,logs,readyz,diagnostics,messages}
```

**Do not store credentials, session cookies, private keys, tokens, or Secret contents in
the evidence directory.** The evidence is for operational verification only.

### 5.2. What to capture (per experiment)

| Evidence | Source | Method |
| --- | --- | --- |
| Accepted source commit | Git history | `git log -1 --format='%H %s'` (record the **verification HEAD** — the commit carrying both Stage 3D and Stage 3E, not `54c0532` alone) |
| Immutable image digest | Registry | `docker manifest inspect` or registry API (record the **verified digest** of the verification HEAD image — the same digest used by the StatefulSet and both genesis Jobs) |
| Effective deployment configuration (no secrets) | Helm values | Copy `values-3e-verification.yaml` (redact secrets) |
| Pod UIDs and replacement times | Kubernetes API | `kubectl --context "$KUBE_CONTEXT" get pod POD_NAME -n "$NAMESPACE" -o jsonpath='{.metadata.uid}'` |
| Authoritative metadata before/after | ConfigMap | `kubectl --context "$KUBE_CONTEXT" get configmap gossipgrid-cluster-metadata -n "$NAMESPACE" -o yaml` |
| Lifecycle states and transitions | Application logs | `kubectl --context "$KUBE_CONTEXT" logs POD_NAME -n "$NAMESPACE"` then filter for lifecycle/promotion/join/genesis/bound/READY/RECOVERY |
| Readiness HTTP status and reason | `/readyz` endpoint | Port-forward + `curl http://localhost:18080/readyz` |
| Initial-sync completion | `/readyz` JSON | `initial_sync_complete`, `initial_sync_completed`, `initial_sync_expected` |
| Expected and recovered immutable records | `/api/messages` | The record-verification utility (section 6.4) — the complete ID-set and all four field comparison (ID, Body, Origin, CreatedAt instants), not a count or spot check |
| Join provenance evidence | Application logs | `grep "provenance" POD_LOGS` (expect `"join"` for non-seed and replacement seed) |
| Controlled promotion evidence | Application logs | `grep "catch-up promotion to READY" POD_LOGS` |
| Survivor record preservation | `/api/messages` on survivors | The complete immutable record comparison (the utility's verify-only output, all four fields) on all surviving replicas |
| Unexpected errors, restarts, authorization failures | Pod events + logs | `kubectl --context "$KUBE_CONTEXT" describe pod POD_NAME -n "$NAMESPACE"` and `kubectl --context "$KUBE_CONTEXT" logs POD_NAME -n "$NAMESPACE"` (filter for error, fail, reject, denied) |

### 5.3. Observability assessment

**Observable through existing interfaces (verified against the code):**

- **Lifecycle state:** `lifecycle_state` in `/api/diagnostics` (authenticated) and
  `GET /internal/status` (peer mTLS). The state transitions are logged (e.g.
  "lifecycle: catch-up promotion to READY", "join: local database bound to authorized
  epoch", "genesis: local database bound to authorized epoch").
- **Binding state:** `local_binding_present` and `binding_matches_metadata` in
  `/api/diagnostics` and `GET /internal/status`.
- **Genesis authorization state:** `genesis_authorization_outstanding`, `finalized`,
  `data_loss_protected`, `genesis_consumer` in `/api/diagnostics` and `GET
  /internal/status`.
- **Readiness:** `/readyz` HTTP status and JSON (includes `reason`, `initial_sync_complete`,
  `initial_sync_completed`, `initial_sync_expected`, `initial_sync_missing`).
- **Peer discovery:** `peer_count`, `expected_replicas`, `discovery_stale` in
  `/api/diagnostics`.
- **Message content:** `/api/messages` (authenticated; returns ID, Body, Origin,
  CreatedAt).
- **Reconstruction worker activity:** application logs ("reconstruction worker started",
  "reconstruction worker stopped").
- **Reconstruction progress (NEW — structured logging added in this assignment):** The
  production adapter (`cmd/gossipgrid/reconstruction_worker_adapter.go`) now logs
  structured reconstruction progress using the existing typed snapshots
  (`CatchUpSessionResult` / `CatchUpSessionProgress`) it already receives. See
  **section 5.3.1** for the actual log lines and fields.
- **Pod UID, image, events:** Kubernetes API (`kubectl get pod`, `kubectl describe pod`).

### 5.3.1. Structured reconstruction logging (added in this assignment)

**The observability gap for reconstruction progress is now closed via narrow structured
logging** in the production adapter (`cmd/gossipgrid/reconstruction_worker_adapter.go`).
No new public diagnostic endpoint was introduced (per the spec). The existing
join-provenance and authorized-promotion logs are **preserved** unchanged; the new logs
are additive.

The adapter logs **meaningful phase transitions, progress changes, authorization
suspension, terminal outcomes, and successful completion** using the actual typed
snapshots it receives. Each log line includes:

- **Component and local node:** `component=reconstruction`, `node=<local node ID>`.
- **Diagnostic session identifier:** `session=<session ID>` (from the snapshot's
  `SessionID`).
- **Original cluster and epoch:** `cluster=<cluster ID>`, `epoch=<epoch ID>`.
- **Current reconstruction phase and session outcome:** `phase=<baseline|catch-up|evidence|completed|none>`,
  `outcome=<catch-up-complete|waiting|suspended|...>` (using the typed
  `CatchUpPhase.String()` and an explicit `lifecycle.SessionOutcome` mapping —
  `lifecycle.SessionOutcome` has no `String()` method, so the adapter maps it
  explicitly).
- **Delegated flag and actual typed delegated outcome:** `delegated=<true|false>`;
  `delegated_outcome=<...>` **only when `Delegated=true`** (a zero-valued
  `CoordinatorOutcomePassComplete` with `Delegated=false` is **not** logged as a
  delegated outcome — it is a no-delegation invocation, logged as "waiting or
  in-flight", never "complete").
- **Baseline and catch-up aggregate record accounting:** `baseline_records=<json>`,
  `catchup_records=<json>` (the `BootstrapSweepRecordCounts` — inventoried, missing,
  fetched, inserted, already present, expired, confirmed absent, conflicts), plus
  `baseline_selection_attempts`, `catchup_selection_attempts`, `sweep_executions`,
  `retryable_source_failures`, `source_replacements`.
- **Active source identity:** `baseline_source=<pod ID>`, `catchup_source=<pod ID>`
  (when non-empty).
- **RetryNotBefore (when applicable):** `retry_not_before=<RFC3339>`.
- **Actual completion-evidence availability:** `completion_evidence_present=<true|false>`,
  and the evidence's source counts when present.

**Log levels:**

- `Info` "reconstruction: catch-up session complete" — on `CatchUpComplete` (successful
  completion).
- `Info` "reconstruction: session suspended (authorization unavailable)" — on
  `SessionAuthUnavailable` (authorization suspension).
- `Warn` "reconstruction: session terminal outcome" — on
  `SessionTargetInvalidated`, `IntegrityFailure`, `LocalFailure`, or `InvalidInput`
  (terminal failure, with the typed `outcome` and a `terminal_classification`
  derived from the **actual typed terminal outcome** — e.g.
  `target-invalidated`, `immutable-content-conflict-or-protocol`,
  `local-execution-failure`, `invalid-session-input`). **No raw error-message string
  is logged** (truncation is not sanitization); no raw message bodies, passwords,
  tokens, cookies, or private keys are logged.
- `Info` "reconstruction: session waiting or in-flight" — for non-terminal,
  non-complete outcomes (waiting/progress). The typed `outcome` is included on
  **every** structured reconstruction result line. **De-duplicated:** a comparable
  waiting snapshot (outcome + phase + delegated + delegated outcome + baseline/catch-up
  record accounting + source identity + selection/sweep/retry counters + evidence
  availability + RetryNotBefore) is logged only once; a genuinely identical repeat is
  suppressed, while **any meaningful progress change produces a new log line**
  (per-adapter deduper).

**What is NOT logged** (per the spec's security and correctness constraints):

- Private capability handles, raw message bodies, passwords, tokens, cookies, or private
  keys.
- A zero-valued delegated outcome as successful completion when `Delegated=false`.
- Repeated identical waiting states at every invocation (de-duplicated).
- Fabricated failure classification or promotion-session state not available through the
  accepted interfaces (the adapter logs only what the typed snapshot reports; the
  `PromotionCapability` session lifecycle — registered/claimed/consumed — is **not**
  logged because the adapter does not receive it through the accepted interface).

**What remains a gap (not closed by this assignment):**

- **Promotion session state (pending/completed/consumed/invalidated):** The
  `PromotionCapability` state machine does not expose its session lifecycle to the
  adapter through the accepted interface. The operator can observe the **outcome**
  (the replica is in `READY` after "catch-up promotion to READY" log), but not the
  **session lifecycle** (when it was registered, claimed, completed/consumed). This
  gap remains; it would require a production change beyond this assignment's scope
  (and the spec forbids changing promotion behavior).
- **Per-source retry classification details:** The new logs report
  `retryable_source_failures` and `source_replacements` (aggregate counts) and the
  active source identity, but not the per-failure classification string or per-attempt
  timing. The aggregate counts plus the terminal outcome (success vs.
  `IntegrityFailure`) give the operator the essential reconstruction-path evidence.

## 6. Safety boundaries

### 6.1. Abort conditions

**Stop all verification and do not proceed to the next step if any of the following
occur:**

- [ ] **Unexpected existing metadata or recoverable data** in the verification namespace
      (the ConfigMap exists before the grant, or any Pod has a prior binding).
- [ ] **Incorrect image identity** (the image digest does not match the **verified digest
      of the verification HEAD image** — the commit carrying both Stage 3D and Stage 3E;
      the StatefulSet and both genesis Jobs must all use the same verified digest).
- [ ] **Missing or inconsistent certificates, RBAC, or authority** (the workload CA
      bundle Secret is absent, the auth Secret is absent, the RBAC objects are missing or
      misconfigured, or the image-pull Secret is absent).
- [ ] **Unhealthy surviving replicas** (a surviving replica is in `RECOVERY_REQUIRED`,
      is restarting, or its message count decreases).
- [ ] **Unverified record convergence** (the test messages have not converged on all
      replicas before a replacement is attempted).
- [ ] **Failed reconstruction or unexpected lifecycle transitions** (a replacement enters
      `RECOVERY_REQUIRED`, enters `GENESIS` when it should not, or its binding does not
      match the authoritative metadata).

**No automatic reset or recovery authorization.** If an abort condition is met, the
operator inspects the authoritative state and decides the next action. There is **no
automatic recovery procedure** in this milestone (Milestone 5C is planned, not
implemented).

### 6.2. Prohibited actions

- **Do not delete the existing 7A staging deployment** (namespace `gossipgrid`), its
  authoritative metadata, database bindings, or surviving records.
- **Do not delete the 3E verification ConfigMap** to "reset" the cluster (forbidden —
  it discards the authoritative record).
- **Do not delete a replica's SQLite or its `local_metadata` binding** (forbidden — it
  discards the durable binding).
- **Do not execute the all-replica-loss, operator-recovery, or GitOps rollback
  experiments** (those belong to later milestones: 5C and 9).
- **Do not introduce automatic genesis, manually fabricated bindings, or
  metadata-reset procedures.**
- **Do not deploy anything or execute live Kubernetes mutations** (this assignment is
  preparation only).
- **Do not build or publish a Docker image** as part of this assignment (the verification
  HEAD image must be built and published via the **manual** Docker image CI job by the
  operator before deployment; verify its digest, do not rebuild it here).
- **Do not modify `~/Code/k8s-gitops`** (the separate GitOps repository).

### 6.3. Diagnostic access (scratch container)

The runtime container is **scratch** (static binary, no shell, no curl, no SQLite CLI).
**Do not assume** that `curl`, a shell, or `sqlite3` exists inside the container.

**Prefer per-Pod port-forwarding for web diagnostics:**

```bash
# Port-forward to an individual Pod's web port (8080) rather than querying the
# load-balanced Service (which can land on any ready replica).
#
# CORRECTED FORWARDING BEHAVIOR: use `--address 127.0.0.1` and `:8080` (no
# explicit local port — kubectl assigns a free local port). Read the actual
# assigned port from the kubectl output:
#   "Forwarding from 127.0.0.1:54321 -> 8080"
# The local port (54321 in this example) is assigned by kubectl; do NOT
# pre-allocate or duplicate the port.
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" port-forward \
  --address 127.0.0.1 pod/gossipgrid-3 :8080
# then: http://127.0.0.1:<assigned-port>/readyz
#       http://127.0.0.1:<assigned-port>/healthz
#       http://127.0.0.1:<assigned-port>/api/diagnostics (authenticated)
#       http://127.0.0.1:<assigned-port>/api/messages (authenticated)
```

**Application logs** are the primary diagnostic channel for reconstruction and lifecycle
events:

```bash
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" logs gossipgrid-3 --tail=200
```

**Kubernetes resource observations** (Pod events, conditions, UID, image) are available
via the standard `kubectl` API.

### 6.4. Executable record-verification utility

The **executable record-verification utility** is
`scripts/gossipgrid-3e-evidence.py` (Python 3 standard library only — **no
dependencies**). It is the executable mechanism for the immutable-record evidence
collection (section 4.2 steps 1–6, 4.3). It has two explicit modes:
**create-and-capture** (creates the 130 test records and captures the authoritative
reference) and **verify-only** (never creates additional messages; compares against the
original reference). Focused local tests live in
`scripts/test_gossipgrid_3e_evidence.py` (a local test HTTP fixture — they do not access
or mutate the Kubernetes cluster).

**What the utility does:**

- **Create-and-capture mode** (`--mode create-and-capture`):
  - **requires an empty message collection before creating any test records** (aborts if
    any message already exists);
  - logs in once (form-encoded `POST /login`, expecting HTTP 303, capturing the
    `gossipgrid_session` and `gossipgrid_csrf` cookies);
  - POSTs 130 messages (body `3e-verify-msg-N` for N=1..130) with the `X-CSRF-Token`
    header; **`POST /api/messages` returns HTTP 201 and the actual committed record**;
  - **captures the returned records (id, body, origin, created_at) as the authoritative
    reference collection** — the bodies are **NOT** the IDs; **no replacement reference
    IDs are generated or inferred from the message bodies**;
  - **aborts on an ambiguous or failed write and never automatically retries a POST that
    might already have committed** (a non-201 response aborts the run);
  - saves the **original reference dataset outside the repository**.
- **Verify-only mode** (`--mode verify-only`):
  - **never creates additional messages**;
  - reads **every page** of `GET /api/messages` using the actual
    `messages`/`total`/`limit`/`offset` response contract (walks `offset` with
    `limit=100` until `offset + len(messages) >= total`);
  - **requires exactly the expected ID set, rejects duplicate IDs**, and
    **compares all four immutable fields, including the timestamp instants** (the
    `created_at` is RFC3339; the parsed instants are compared, not the raw strings);
  - verifies **all five replicas** against the **original reference dataset**, and after
    each replacement repeats the same complete comparison on the replacement **and** all
    surviving replicas.

**Security and robustness guarantees:**

- **Namespace and context validation** — the utility requires the intended Kubernetes
  context (`KUBE_CONTEXT`) and validates the namespace is `gossipgrid-3e`.
- **Explicit context and namespace arguments** for all Kubernetes commands;
  **localhost-bound per-Pod port-forwards** are established and **verified with bounded
  waits** (30s) **BEFORE any credentials are transmitted** (a failed port-forward
  startup prevents credential transmission), and **subprocess cleanup is guaranteed**
  (port-forwards are terminated and reaped on exit, including on failure and interrupt;
  local ports are released; the session/CSRF cookies are in-memory only — there is NO
  cookie-jar file on disk).
- **Corrected port-forward composition** — the utility uses
  `kubectl --context <ctx> -n <ns> port-forward --address 127.0.0.1 pod/<name> :8080`
  (no pre-allocated local port; kubectl assigns a free port). The **actual assigned
  port is read from the kubectl output** (the line
  `Forwarding from 127.0.0.1:<port> -> 8080`). The endpoint is built from the
  **PortForward object's `local_port` field** (the port kubectl actually bound), not
  from a pre-allocated value. The **Pod UID is verified before and after** the
  port-forward is established (aborts if the UID is empty or changed, indicating the
  Pod was replaced during the run).
- **Per-run journal location** — the partial-write journal
  (`reference.partial.json`, 0600) is stored in the **per-run evidence subdirectory**
  (e.g. `~/gossipgrid-3e-evidence/<run-id>/reference.partial.json`), **not** at the
  `--evidence-dir` root. Each run creates its own subdirectory (named by a
  per-invocation run identifier), so previous runs' journals and evidence are
  **preserved and never overwritten**.
- **Credentials are read securely** — the admin password is read from a `--password-file`
  (a regular file with 0600 permissions, validated at startup), **never placed in command
  arguments, logs, or evidence**; production authentication and the dual-submit CSRF
  protection are preserved.
- **Secure cookie contract over the localhost operator-access path** — a successful
  `POST /login` returns HTTP 303 with the `gossipgrid_session` (HttpOnly, Secure,
  SameSite=Strict) and `gossipgrid_csrf` (non-HttpOnly, Secure) cookies; the utility
  forwards the Secure cookies to the localhost-bound port-forward (it does **not**
  disable secure cookies).
- **Bounded request and convergence deadlines** (10s HTTP timeout; bounded convergence
  wait) — no unbounded waits.

**Invocation (the utility fails closed on missing arguments):**

```bash
# Create-and-capture (AFTER explicit operator approval).
python3 scripts/gossipgrid-3e-evidence.py \
  --mode create-and-capture \
  --namespace gossipgrid-3e \
  --replicas 5 \
  --password-file ~/secrets/gossipgrid-3e-admin-password \
  --evidence-dir ~/gossipgrid-3e-evidence

# Verify-only after a replacement (AFTER explicit operator approval; never creates
# additional messages; compares against the original reference dataset).
python3 scripts/gossipgrid-3e-evidence.py \
  --mode verify-only \
  --namespace gossipgrid-3e \
  --replicas 5 \
  --password-file ~/secrets/gossipgrid-3e-admin-password \
  --evidence-dir ~/gossipgrid-3e-evidence \
  --reference ~/gossipgrid-3e-evidence/reference.json \
  --replica gossipgrid-3
```

**Local tests** (do not access or mutate the cluster):

```bash
python3 scripts/test_gossipgrid_3e_evidence.py
```

## 7. Documentation links

This runbook is linked from:

- [Kubernetes and delivery design](kubernetes-deployment.md) — the "Milestone 7B" section
  references this runbook as the Stage 3E verification procedure.
- [Ephemeral state and recovery — Experiment B](concepts/ephemeral-state-and-recovery.md#experiment-b--lifecycle-enabled-reconstruction-implemented-cluster-verified-via-stage-3e)
  — the Experiment B section references this runbook as the Kubernetes execution
  procedure for the lifecycle-enabled reconstruction workflow.
- [Recovery](recovery.md) — the Stage 3E status is updated here.
- [Development plan](development-plan.md) — the Milestone 5B row references Stage 3E.
- [Stage 3E execution results](stage-3e-results.md) — the authoritative execution results
  page: environment, methodology, results for all three experiments, data integrity,
  measured recovery timelines, independent evidence review, and limitations.

## 8. Completion criteria

Stage 3E is **complete** when:

1. All three experiments (initial establishment, non-seed replacement, seed replacement)
   have been **executed** and **passed** (all verification checklist items satisfied,
   no abort conditions triggered). ✅
2. The evidence (section 5) has been **collected** in the evidence directory. ✅
3. The evidence has been **independently accepted** (reviewed by a party other than the
   operator who executed the experiments). ✅
4. This document is updated to reflect the actual execution results (timestamps, Pod
   UIDs, observed log entries, measured convergence times). ✅

**All four conditions were met on 2026-12-03 (CST).** The execution results, measurements,
and independent evidence review are recorded in the
[Stage 3E execution results](stage-3e-results.md). This runbook is preserved as a
reusable procedure for future verification runs.

## 9. Validation notes (preparation, not execution)

**The corrected values were validated with `helm template`** using a **clearly
identified placeholder digest** (for local rendering only — the actual deployment
requires a verified real digest). The placeholder digest (`sha256:0000...0000`) and the
placeholder registry (`REPLACE_WITH_VERIFIED_REGISTRY/gossipgrid`) are **not** real
values; they exist only to render the chart and inspect the resulting manifests. The
operator MUST substitute a verified digest and real registry address before any
deployment.

**Live-cluster prerequisites that are UNVERIFIED** (they require live operator access and
cannot be confirmed without it — reported as unverified, per the spec):

- **The actual registry repository and verified image digest** for the **verification
  HEAD** (the commit carrying both Stage 3D and Stage 3E — not `54c0532` alone). The
  Docker image CI job is `when: manual` and has not been run; no image is published.
  The operator must run the manual job and record the verified digest; the same
  verified digest is used for the StatefulSet and both genesis Jobs.
- **The Kubernetes API egress allowance** (section 1.2). In a Cilium environment this
  is a narrowly scoped `CiliumNetworkPolicy` endpoint entity to `kube-apiserver` (not
  the entire service CIDR); the operator must verify the cluster is Cilium (or use the
  single `kube-apiserver` ClusterIP fallback) and confirm the entity/IP resolves
  correctly for the `gossipgrid-3e` namespace.
- **The actual Issuer/ClusterIssuer** name and namespace for `gossipgrid-3e`. The
  existing Issuers are namespaced to `gossipgrid`; the operator must create or confirm a
  namespace-corrected Issuer in `gossipgrid-3e`.
- **The Vault signing role's peer SAN permissions** for the `gossipgrid-3e` namespace.
- **The VSO policy including `gossipgrid-3e`**.
- **The image-pull credentials** for the app and the genesis/finalize Jobs in
  `gossipgrid-3e`.
- **The namespace-specific workload CA trust bundle** (the cert-manager CSI driver
  mounts the bundle for the Certificate's namespace).
- **The cluster DNS records** for `gossipgrid-3e` (the headless service and peer DNS
  names).
- **The Cilium policy** for `gossipgrid-3e` (the chart's NetworkPolicy and the API
  egress allowance, if applied).

**None of these are assumed to exist.** The operator must verify each before deployment.
This runbook is a **reusable procedure** for the Stage 3E verification. The Stage 3E
execution was performed on 2026-12-03 (CST); the actual execution results are recorded
in the [Stage 3E execution results](stage-3e-results.md).
