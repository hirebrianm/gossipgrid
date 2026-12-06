# GossipGrid Milestone 7A staging acceptance-test runbook

This runbook documents the **14 acceptance tests** for the Milestone 7A
staging deployment, the **deployment and smoke-test commands**, and the
**exact blockers** that require operator action. It is a guide for the
operator; it does **not** automatically run any test or deploy anything.

**Scope note — historical 7A versus the current canonical deployment.** This
runbook documents the **historical Milestone 7A staging scope with lifecycle
enforcement DISABLED**. The current canonical GossipGrid Kubernetes
deployment (exercised 2026-12-04 CST; namespace `gossipgrid`, hostname
`gossipgrid.k8s.lan`, application revision `aea7ef4fcd93f519bf9a870190574a62681373c1`)
runs with **lifecycle enforcement and initial synchronization ENABLED** — see
the canonical deployment record in `docs/kubernetes-deployment.md`. Procedures
below that assume lifecycle-disabled behavior (for example, the Test 13
readiness expectation and the best-effort anti-entropy semantics of Section 4)
do **not** describe the current canonical deployment: there, `/readyz`
additionally requires lifecycle authorization (READY/DEGRADED), and pod
replacement follows the lifecycle-gated reconstruction path. Full Milestone
7B acceptance remains outstanding.

**Milestone 7A constraint (repeated for emphasis):** lifecycle enforcement is
**disabled** (`GOSSIPGRID_LIFECYCLE_ENABLED=false`, the default) because
Milestone 5C (operator recovery procedure) is not yet implemented. (Milestone
5B — the Kubernetes metadata provider, initial snapshot transfer, and
snapshot-source eligibility — is implemented, CI-validated, and was exercised
in-cluster by Stage 3E; lifecycle-**enabled** staging acceptance is Milestone
7B scope.) The staging phase therefore has **reduced safety guarantees**: a
pod replacement loses its local SQLite data and is re-reconciled by
anti-entropy (a best-effort test, **not** an authoritative-snapshot
guarantee). Do **not** claim authoritative initial snapshot synchronization,
safe operator-controlled one-time genesis, lifecycle-based readiness
authorization, or catastrophic recovery guarantees for THIS staging phase —
those capabilities belong to Milestones 5C and 7B.

## 0. Pre-deployment prerequisites (verify first)

Before deploying, verify all cluster prerequisites (see
`deploy/vault/PROVISIONING.md` for the exact `kubectl` commands). The
following must be confirmed against the **actual cluster** — do not assume
they are installed merely because they are documented:

- [ ] Vault (KV v2 + PKI secrets engines) is reachable and the
      `gossipgrid/admin` KV v2 secret is provisioned.
- [ ] Vault Secrets Operator (VSO) is installed and the
      `gossipgrid-auth` K8s Secret is created in the `gossipgrid` namespace.
- [ ] cert-manager is installed and the `vault-workload` and `vault-browser`
      Issuers are Ready.
- [ ] **cert-manager CSI driver is registered** (`kubectl get csidriver
      csi.cert-manager.io`). If missing, this is a **blocker** — report the
      exact gap instead of inventing an installation.
- [ ] Cilium Gateway API is enabled and the `cilium` GatewayClass exists.
- [ ] MetalLB (or L2 announcements) is configured for LoadBalancer IP
      allocation.
- [ ] The cluster DNS domain matches `clusterDomain` in the Helm values
      (default `cluster.local`).
- [ ] The `gossipgrid-workload-ca-bundle` K8s Secret exists in the
      `gossipgrid` namespace (the workload CA trust bundle).
- [ ] An immutable container image (commit SHA or digest) is published to the
      registry (see `make image` and the GitLab CI pipeline).

## 1. Deployment

**Do not deploy to the real cluster without an explicit review of the
generated manifests and configuration.** The deployment is owned by Argo CD
(not by a direct `helm upgrade`), to avoid a competing deployment controller.

### 1a. Apply the Argo CD Application (GitOps)

The Argo CD Application manifest is at `deploy/argocd/application.yaml`
(a template — adjust `source.repoURL` and `destination.namespace` to match
your cluster). The staging values are at
`deploy/helm/gossipgrid/values-staging.yaml` (a valid, self-contained single
source — it lives in the chart directory so `helm.valueFiles` references it by
a path relative to the chart root with no manual copy; set the immutable
image reference and FQDN there for the actual staging deployment).

```sh
# Apply the Argo CD Application (adjust the namespace to match your Argo CD
# installation). This creates the Application resource; Argo CD then
# reconciles the cluster to the recorded desired state.
kubectl apply -f deploy/argocd/application.yaml

# Watch Argo CD reconcile (the Application should reach "Synced" and "Healthy").
argocd app get gossipgrid -n argocd
# or:
kubectl -n argocd get application gossipgrid -o wide
```

### 1b. Alternative: direct `helm install` (NOT recommended for 7A)

For a one-off staging test (before the Argo CD integration is wired), a direct
`helm install` is possible but creates a competing deployment controller
(Argo CD and Helm would both own the resources). **Prefer Argo CD.** If you
must use `helm install` for a quick test, delete the resources before
switching to Argo CD.

```sh
# Build the immutable image (only when the manifests are ready and the build
# is actually needed — see the build-efficiency policy).
make image IMAGE=registry.gitlab.example.internal/gossipgrid

# Push the image to the registry (adjust the registry URL).
docker push registry.gitlab.example.internal/gossipgrid:<tag>

# Install the chart (adjust the namespace and values).
helm install gossipgrid deploy/helm/gossipgrid \
  -n gossipgrid --create-namespace \
  -f deploy/helm/gossipgrid/values-staging.yaml
```

### 1c. Verify the pods started

```sh
# All 5 pods should be Running and Ready (eventually — the startup probe
# accommodates CSI certificate issuance and credential load).
kubectl -n gossipgrid get pods -l app.kubernetes.io/name=gossipgrid -o wide

# Check the StatefulSet.
kubectl -n gossipgrid get statefulset gossipgrid

# Check the Services.
kubectl -n gossipgrid get service

# Check the Gateway (if enabled).
kubectl -n gossipgrid get gateway gossipgrid-gateway
kubectl -n gossipgrid get httproute gossipgrid-gateway-web
```

**Expected:** 5 pods `1/1 Running`, the StatefulSet `5/5 Ready`, the headless
Service `gossipgrid-headless` with 5 endpoints (including unready pods —
`publishNotReadyAddresses: true`), the web Service `gossipgrid-web` with only
ready endpoints, and the Gateway with an allocated LoadBalancer IP.

## 2. Acceptance tests (14 tests)

Run each test and record the result (PASS/FAIL) with evidence (command output,
log excerpts, or screenshots). **Do not invent successful tests or claim
resources were deployed without actually verifying them.**

### Test 1: Five GossipGrid pods run successfully

```sh
kubectl -n gossipgrid get pods -l app.kubernetes.io/name=gossipgrid
# Expected: gossipgrid-0, -1, -2, -3, -4 all 1/1 Running (no CrashLoopBackOff,
# no Pending). Check the pod events for any CSI or credential mount errors.
kubectl -n gossipgrid describe pod gossipgrid-0 | grep -A20 "Events:"
```

**PASS criteria:** all 5 pods `1/1 Running` for at least 5 minutes without
restarts (the restart count in `kubectl get pods -o wide` is 0).

### Test 2: Each pod has independent SQLite storage

```sh
# Create a message on gossipgrid-0 (via the public API, authenticated).
# First, obtain a session cookie by logging in per Test 8 (successful login
# returns 303; use a disposable cookie jar and the Test 8 credential rules —
# no password in argv, cookie file removed when done). The jar path is $JAR.
# Then, POST a message to gossipgrid-0's web Service (load-balanced), with
# trusted TLS:
curl --cacert <path-to-browser-CA> -s -b "$JAR" -X POST \
  -H "Content-Type: application/json" \
  -d '{"body":"test-msg-0"}' \
  https://<publicFQDN>/api/messages

# Now, check the message on each pod's local SQLite via the peer mTLS
# /internal/status (which reports the local store) or by port-forwarding to
# each pod's web port and GET /api/messages.
for i in 0 1 2 3 4; do
  kubectl -n gossipgrid port-forward pod/gossipgrid-$i 18080:8080 &
  PF_PID_$i=$!
  sleep 1
  echo "=== gossipgrid-$i ==="
  # GET /api/messages returns {"messages": [...], "total", "limit", "offset"}
  curl -s -b "$JAR" http://localhost:18080/api/messages | jq '.messages[] | .id, .body, .origin'
  kill $PF_PID_$i
done
```

**PASS criteria:** the message created on one pod appears on all 5 pods
(eventually — via gossip fanout and anti-entropy). Each pod's local SQLite
is independent (the `origin` field shows which pod created the message; the
message is replicated, not shared).

**Note:** in 7A (lifecycle disabled), a pod replacement loses its local SQLite
and is re-reconciled by anti-entropy (best-effort). This test does NOT validate
authoritative initial snapshot synchronization or safe genesis.

### Test 3: Peer DNS discovery works

```sh
# From a GossipGrid pod, resolve the headless Service DNS names.
kubectl -n gossipgrid exec gossipgrid-0 -- nslookup gossipgrid-1.gossipgrid-headless.gossipgrid.svc.cluster.local
# or (if nslookup is not in the scratch image, use the /etc/hosts or the
# application's discovery log):
kubectl -n gossipgrid logs gossipgrid-0 | grep -i "discovery\|peer" | head -20
```

**PASS criteria:** each pod's DNS name resolves to its pod IP (5 A records for
`gossipgrid-headless.gossipgrid.svc.cluster.local`, one per pod). The
application's discovery log shows 5 peers discovered (including itself).

### Test 4: Peer mTLS connections succeed

**The production image is a minimal `scratch` image with NO shell, NO `curl`,
and NO `sqlite3`.** Commands of the form `kubectl exec <pod> -- curl ...`
CANNOT run against a GossipGrid pod — do not attempt them (they will fail with
"executable file not found" and prove nothing). The per-pod certificate paths
(`/certs/tls.crt`, `/certs/tls.key`, `/certs-ca/ca-bundle.pem`) exist inside
the pod, but there is no tool in the image to use them.

Verify peer mTLS from the application's own observable behavior instead:

```sh
# 1. Peer connection health from the application logs: every replica should
#    report established, authorized peer connections and NO TLS/mTLS errors.
for i in 0 1 2 3 4; do
  echo "=== gossipgrid-$i ==="
  kubectl -n gossipgrid logs gossipgrid-$i | grep -iE "mtls|tls|peer.*(error|fail|reject|unauthorized)" | tail -20
done
# Expected: peer connections established; no handshake failures, no
# certificate errors, no unauthorized-identity rejections.

# 2. Cross-replica evidence: the cluster view (authenticated web UI ->
#    GET /api/clusterview) aggregates each peer's GET /internal/status over
#    mTLS. If the cluster view shows every peer as reachable/observed (not
#    "unreachable"), the mTLS peer path is working end-to-end. Open
#    https://<publicFQDN>, log in, and inspect the cluster view.
```

**PASS criteria:** the application logs show established, authorized peer
connections with no TLS errors on all 5 replicas, AND the cluster view reports
every peer as observed/reachable (proving the mTLS `/internal/status` fetch
succeeded from every replica to every peer). The mTLS handshake is TLS 1.3
with mutual authentication and per-pod identity authorization.

**Negative test (verify identity authorization):** a certificate for the wrong
pod identity (e.g. `gossipgrid-99` or a cert from a different StatefulSet)
must be **rejected** (403 or connection reset). This negative path is covered
by the repository's real-mTLS Go test suite (identity-authorization
regressions in `internal/peertls`); it is not reproducible from the scratch
image without issuing a foreign certificate. Record it as verified-by-test-
suite unless an operator actually performs it from a workstation with a
client certificate.

### Test 5: Messages propagate between replicas

```sh
# Create a message on one pod and verify it appears on the others (via
# gossip fanout — automatic epidemic propagation, Milestone 4B).
# Use the same method as Test 2, but verify the propagation is automatic
# (no manual sync trigger).
#
# The gossip engine fans out new messages to .Values.gossip.fanout (default 2)
# peers for .Values.gossip.rounds (default 3) rounds. With 5 replicas, a
# message should reach all replicas within a few seconds (eventual, not
# instantaneous).
sleep 15  # allow gossip fanout to propagate
# Re-run the per-pod GET /api/messages from Test 2 and confirm the message
# is present on all 5 pods.
```

**PASS criteria:** a message created on one pod appears on all 5 pods within
~30 seconds (the gossip fanout rounds + propagation delay). The `origin` field
shows the creating pod.

### Test 6: Anti-entropy reconciles missing messages

```sh
# Simulate a missing message: delete a message from one pod's local SQLite
# (via a direct SQLite query on the pod's /data/gossipgrid.db), then verify
# anti-entropy re-fetches it from a peer.
#
# The anti-entropy engine (Milestone 4C) periodically (default 30s) compares
# bounded message ID inventories with authenticated peers and fetches missing
# records. A message deleted from one pod's local store should be
# re-fetched from a peer that still has it.
#
# NOTE: deleting a message from the local SQLite is a DESTRUCTIVE database
# modification and a manual intervention (not a normal operation). It requires
# SEPARATE EXPLICIT AUTHORIZATION before it is performed — record the
# authorization (who, when, scope) before running the deletion. This test
# validates the anti-entropy reconciliation path.
#
# The production scratch image has NO shell and NO sqlite3, so the deletion
# CANNOT be performed with `kubectl exec` against the pod. It requires an
# ephemeral debug container that can reach the pod's storage and carries
# sqlite3. With a shared PID namespace (--target), the app container's
# filesystem is reachable via /proc/<pid>/root:
#
#   kubectl -n gossipgrid debug -it gossipgrid-2 \
#     --image=<an-image-that-provides-sqlite3-and-a-shell> \
#     --target=gossipgrid -- sh
#   # inside the debug container:
#   PID=$(pgrep -f gossipgrid | head -1)   # the app process PID
#   sqlite3 /proc/$PID/root/data/gossipgrid.db \
#     "DELETE FROM messages WHERE id='<message-id>'"
#
# Whether /proc/<pid>/root is accessible depends on the cluster's Pod
# security policy (restricted policies may block it). If the deletion cannot
# actually be performed, this test CANNOT be executed — record it as BLOCKED
# (with the reason), not as PASS. Do NOT substitute a no-op fallback: a test
# whose mutation step never ran proves nothing about anti-entropy
# reconciliation.

sleep 45  # allow one anti-entropy cycle (default 30s interval)
# Re-run the per-pod GET /api/messages and confirm the deleted message is
# back on gossipgrid-2 (re-fetched from a peer).
```

**PASS criteria:** a message deleted from one pod's local store (via the debug
container above — the deletion must have actually occurred) is re-fetched by
anti-entropy within ~60 seconds (one cycle + fetch delay). The message appears
on the pod again (idempotent insert — `ON CONFLICT DO NOTHING`). If the
deletion could not be performed, the test is **BLOCKED**, not PASS.

**Note:** in 7A (lifecycle disabled), anti-entropy is best-effort reconciliation
within the provisional trust model. This test does NOT validate authoritative
initial snapshot synchronization or safe genesis.

### Test 7: Browser HTTPS works through Cilium Gateway

```sh
# Access the public FQDN over HTTPS (the Cilium Gateway terminates TLS).
# Use TRUSTED TLS in normal procedures: the browser CA must be installed in
# the workstation trust store, or passed explicitly with --cacert. Do NOT use
# curl -k (which disables verification and proves nothing about the
# certificate chain) except as a clearly-labelled one-off diagnostic when a
# trust-store problem is suspected — and record that it was a diagnostic.
curl --cacert <path-to-browser-CA> -s https://<publicFQDN>/
# Expected: the GossipGrid web UI (HTML) or a 401 (authentication required).
#
# Verify the TLS certificate (the browser cert issued by the Vault browser CA).
curl --cacert <path-to-browser-CA> -s -v https://<publicFQDN>/ 2>&1 | grep -A5 "SSL certificate\|subject\|issuer"
```

**PASS criteria:** the public FQDN is reachable over HTTPS (443) via the
Cilium Gateway **with certificate verification enabled** (trusted CA, not
`-k`); the TLS certificate is issued by the Vault browser CA (the subject CN /
SAN is the public FQDN); the response is the GossipGrid web UI or a 401
(authentication required, see Test 8).

### Test 8: Web authentication is enforced

```sh
# Credential-handling rules for every procedure in this runbook:
#   - NEVER put the admin password in command arguments (argv): it becomes
#     visible in `ps` output and shell history. Pass it via a mode-600 file
#     (shown below) or an interactive hidden read, and delete the file
#     immediately after use.
#   - NEVER retain session-cookie files unnecessarily. Create the cookie jar
#     in a fresh mode-700 temporary directory and delete it (and the
#     directory) as soon as the test is done — do not leave /tmp/cookies.txt
#     lying around between runs.
#   - Use trusted TLS (--cacert with the browser CA, or the system trust
#     store), not `curl -k`.

# Without a session cookie, the API endpoints should return 401 (authentication
# required) — not 200 (unauthenticated access).
curl --cacert <path-to-browser-CA> -s -o /dev/null -w "%{http_code}\n" \
  https://<publicFQDN>/api/messages
# Expected: 401 (or 503 if the credential file is not yet loaded — see the
# fail-closed note below).

# With a valid session cookie (login), the endpoints should return 200.
# First, log in (POST /login with the admin password — the password is NOT
# stored in Git or in the K8s Secret; it is only in the credential file's
# verifier, which is PBKDF2-hashed).
#
# IMPORTANT: the login handler parses a FORM body (ParseForm /
# FormValue("password")), NOT JSON. A JSON body yields 400 "password is
# required". Use a form-encoded body. To keep the password out of argv,
# write it to a mode-600 file and let curl read it from there:
umask 077
PWFILE=$(mktemp) && printf '%s' '<admin-password>' > "$PWFILE" && chmod 600 "$PWFILE"
JAR=$(mktemp -d)/cookies.txt
curl --cacert <path-to-browser-CA> -s -c "$JAR" -X POST \
  --data-urlencode "password@$PWFILE" \
  -o /dev/null -w "%{http_code}\n" \
  https://<publicFQDN>/login
shred -u "$PWFILE" 2>/dev/null || rm -f "$PWFILE"
# Expected: 303 (See Other — the handler redirects to the dashboard on
# success; it is NOT 200) with a session cookie set (the cookie is HttpOnly,
# Secure, SameSite=Strict; no password or verifier in the cookie).

# Now, use the cookie to GET /api/messages.
curl --cacert <path-to-browser-CA> -s -b "$JAR" https://<publicFQDN>/api/messages
# Expected: 200 with the message list.

# Cleanup: remove the session-cookie file and its directory when the test is
# complete (do not retain them).
rm -f "$JAR" && rmdir "$(dirname "$JAR")"
```

**PASS criteria:** unauthenticated requests to `/api/messages` return 401 (or
503 if the credential file is not yet loaded — fail-closed); a successful
login returns **303** (See Other redirect to the dashboard) with a session
cookie; authenticated requests (with a valid session cookie) return 200. The
`/healthz` and `/readyz` endpoints are always unauthenticated (200).

**Fail-closed note:** if the `gossipgrid-auth` K8s Secret is not yet
provisioned by VSO, authenticated requests return 503 (fail-closed — no
silent anonymous access). This is the correct behavior; provision the Secret
(see `deploy/vault/PROVISIONING.md`) and re-test.

### Test 9: One login works across all five replicas

```sh
# Log in once (on any replica, via the load-balanced public FQDN) and use the
# session cookie on all 5 replicas. The session is signed with the common
# session-signing key (in the credential file), so a single login is valid on
# every replica (no server-side session store).
#
# The public FQDN is load-balanced (via the Cilium Gateway -> web Service ->
# ready pods). A browser refresh can land on a different replica. The UI
# explicitly displays which replica responded.
for i in 0 1 2 3 4; do
  kubectl -n gossipgrid port-forward pod/gossipgrid-$i 18080:8080 &
  PF_PID=$!
  sleep 1
  echo "=== gossipgrid-$i ==="
  # Use the SAME session cookie (the Test 8 jar, $JAR — obtain it per the
  # Test 8 credential rules; remove it when the test is done) on each pod.
  curl -s -b "$JAR" http://localhost:18080/api/messages -o /dev/null -w "HTTP %{http_code}\n"
  kill $PF_PID
done
```

**PASS criteria:** the same session cookie (from a single login) is accepted on
all 5 replicas (all return 200, not 401). The UI shows which replica responded
(demonstrating load balancing and that the session is valid cluster-wide).

### Test 10: Password rotation via Vault/VSO takes effect without restarting pods

```sh
# Rotate the password (see deploy/vault/PROVISIONING.md section 1d):
# 1. gossipgrid credential rotate --file <old> --out <new>
# 2. vault kv put apps/gossipgrid/admin admin="$(cat <new>)"   (the apps mount)
#
# Record the time of the Vault write (T0).
#
# Watch the Kubernetes Secret update (VSO atomically updates it).
kubectl -n gossipgrid get secret gossipgrid-auth -o wide
# (The resourceVersion changes when VSO updates it.)
#
# Watch the pod logs for the credential reload (the poll-based reloader
# detects the file change, validates it, and publishes a new immutable
# snapshot — no restart).
kubectl -n gossipgrid logs -f gossipgrid-0 | grep -i "credential\|reload\|generation"
#
# Verify the pods do NOT restart (the restart count stays the same).
kubectl -n gossipgrid get pods -l app.kubernetes.io/name=gossipgrid -o wide
# (The RESTARTS column should not increase during rotation.)
```

**PASS criteria:** after the Vault write, the `gossipgrid-auth` Secret's
resourceVersion changes (VSO updated it); the pod logs show a credential reload
(new generation loaded); the pod restart count does NOT increase (no restart).
The new password works (login with the new password returns **303** — the
successful-login redirect — see Test 8).

> **Credential-handling caution (Test 10 step 2):** `vault kv put ... admin="$(cat <new>)"`
> expands the credential file content into the `vault` process's argv, where it
> is briefly visible in `ps` output and is retained in shell history. Prefer an
> input method that keeps the secret out of argv (an interactive Vault session,
> or a file/stdin input if your Vault CLI version supports one); if command
> substitution is unavoidable, treat the shell as sensitive: clear the command
> from history afterwards and delete the temporary credential file
> (`shred -u` or equivalent) as soon as the write succeeds.

### Test 11: Old credentials and sessions are rejected after each replica adopts the new generation

```sh
# After rotation (Test 10), the old-generation sessions should be rejected
# IMMEDIATELY once a replica loads the new generation (no overlap window —
# generation binding).
#
# 1. Get a session cookie with the OLD password (before rotation) — the old
#    jar from Test 8/9 ($JAR), obtained per the Test 8 credential rules. Do
#    not retain extra cookie copies beyond what this test needs; remove them
#    when done.
# 2. After rotation, use the OLD session cookie on each replica.
for i in 0 1 2 3 4; do
  kubectl -n gossipgrid port-forward pod/gossipgrid-$i 18080:8080 &
  PF_PID=$!
  sleep 1
  echo "=== gossipgrid-$i (old session) ==="
  curl -s -b "$JAR" http://localhost:18080/api/messages -o /dev/null -w "HTTP %{http_code}\n"
  kill $PF_PID
done
#
# 3. Get a new session cookie with the NEW password (per the Test 8 credential
#    rules — password via a mode-600 file, disposable jar) and verify it works
#    on all replicas.
```

**PASS criteria:** the old-generation session cookie returns 401 (rejected) on
each replica **once that replica has loaded the new generation** (eventual —
not instantaneous; the propagation window is measured in Test 12). The
new-generation session cookie returns 200 on all replicas. There is **no
overlap window**: a replica that has loaded the new generation rejects
old-generation sessions immediately (it does not accept both old and new
simultaneously).

### Test 12: Pod restart counts do not increase during rotation

```sh
# Record the restart counts before and after rotation (Test 10).
kubectl -n gossipgrid get pods -l app.kubernetes.io/name=gossipgrid -o wide
# (Compare the RESTARTS column before and after the rotation.)
```

**PASS criteria:** the restart count for each pod is the same before and after
rotation (no pod restarted during the rotation). The credential reload is
in-process (poll-based reloader), not a pod restart.

### Test 13: Health and readiness probes remain functional

```sh
# Check the probe status on each pod (the startup, liveness, and readiness
# probes should all be passing).
kubectl -n gossipgrid describe pod gossipgrid-0 | grep -A10 "Readiness gates\|Conditions"
#
# Check the /healthz and /readyz endpoints on each pod (via port-forward).
for i in 0 1 2 3 4; do
  kubectl -n gossipgrid port-forward pod/gossipgrid-$i 18080:8080 &
  PF_PID=$!
  sleep 1
  echo "=== gossipgrid-$i ==="
  curl -s -o /dev/null -w "healthz: %{http_code}\n" http://localhost:18080/healthz
  curl -s -o /dev/null -w "readyz:  %{http_code}\n" http://localhost:18080/readyz
  kill $PF_PID
done
```

**PASS criteria:** `/healthz` returns 200 on all 5 pods (the HTTP event loop is
alive); `/readyz` returns 200 on all 5 pods (in 7A with lifecycle disabled,
/readyz returns 200 once the listeners are up — **this expectation is
historical**: in the current canonical lifecycle-enabled deployment, `/readyz`
additionally requires lifecycle authorization, returning 503 until the
replica reaches READY or DEGRADED, and with initial synchronization enabled it
also requires the initial-sync barrier to be complete). The pod Conditions show
`Ready: True`. The pods are not being restarted by the liveness probe (a peer
outage does NOT trigger a restart storm — the liveness probe only checks
/healthz).

### Test 14: Internal peer endpoints are not publicly exposed

```sh
# The peer mTLS endpoints (/internal/status, /internal/messages,
# /internal/telemetry, /internal/sync/*) are registered ONLY on the peer
# listener (port 8443, TLS 1.3, mTLS) and are NOT registered on the public
# router (port 8080). They are not exposed through the public Gateway.
#
# 1. Try to reach /internal/status on the public FQDN (port 443, via the
#    Gateway). It should NOT be reachable (the public router does not
#    register /internal/*). Use trusted TLS (--cacert), not -k.
curl --cacert <path-to-browser-CA> -s -o /dev/null -w "%{http_code}\n" https://<publicFQDN>/internal/status
# Expected: 404 (not found on the public router) — NOT 200.
#
# 2. Try to reach the peer port (8443) from outside the cluster (via the
#    public FQDN). The peer port is NOT exposed through the Gateway (only
#    port 443 -> 8080 is routed). The peer Service is a headless ClusterIP
#    (no external access).
curl --cacert <path-to-browser-CA> -s -o /dev/null -w "%{http_code}\n" https://<publicFQDN>:8443/internal/status
# Expected: connection refused (the peer port is not exposed externally).
#
# 3. Verify the NetworkPolicy restricts the peer port to GossipGrid pods only
#    (a non-GossipGrid pod cannot reach port 8443).
kubectl -n gossipgrid get networkpolicy gossipgrid-peer-and-web -o yaml
```

**PASS criteria:** `/internal/status` is NOT reachable on the public FQDN
(404 on port 443); the peer port (8443) is NOT exposed externally (connection
refused); the NetworkPolicy restricts ingress to port 8443 to GossipGrid pods
only. The peer mTLS identity check is the primary security boundary; the
NetworkPolicy is a second layer.

## 3. Measuring the password-rotation propagation window

During Test 10–12, **measure the actual propagation window**:

1. Record `T0` = the time of the Vault write (`vault kv put`).
2. Record `T_last` = the time when the **last** replica (of the 5) loads the
   new generation (check the pod logs for the last "credential reload" /
   "generation loaded" message).
3. **Propagation window** = `T_last - T0`.

The propagation is **eventual, not instantaneous** (each replica loads on its
own poll cycle, default 2s). There is **no overlap window** (a replica that has
loaded the new generation rejects old-generation sessions immediately). The
`MAX_STALE` window (5m) bounds the "stuck in a bad state" → 503 signal, **not**
a session-overlap window.

**Record the measured window** in the staging report. Do not assume it (the
actual value depends on VSO's sync delay, the kubelet's file-swap timing, and
each replica's poll cycle).

## 4. Distinguishing best-effort anti-entropy from authoritative snapshot guarantees

In Milestone 7A (lifecycle disabled), a pod replacement (e.g. `kubectl delete
pod gossipgrid-2` — the pod is recreated with a fresh emptyDir, losing its
local SQLite) is **re-reconciled by anti-entropy** (best-effort): the new pod
discovers its peers via DNS, and the anti-entropy engine (default 30s cycle)
fetches missing messages from peers that still have them.

This is **NOT** an authoritative initial snapshot synchronization, safe
operator-controlled one-time genesis, or lifecycle readiness gating guarantee.
Those capabilities exist in the codebase (Milestone 5B — Kubernetes metadata
provider, initial snapshot transfer, snapshot-source eligibility — is
implemented and was exercised in-cluster by Stage 3E), but they are **not
active in this lifecycle-disabled staging phase**; enabling and accepting them
in staging is Milestone 7B scope (with 5C operator recovery).

**Do not claim** that a replaced pod "safely re-syncs from an authoritative
snapshot" in 7A. The actual behavior is: the new pod starts with an empty
SQLite, discovers its peers, and anti-entropy re-fetches the messages that
peers still have (eventual convergence; a small window of missing data is
possible). This is a **best-effort test**, not a **guarantee**.

To test pod replacement (optional, for the staging report):

```sh
# Delete one pod (it is recreated with a fresh emptyDir; the local SQLite is
# lost).
kubectl -n gossipgrid delete pod gossipgrid-3
# Wait for the new pod to start and become Ready.
kubectl -n gossipgrid get pods -l app.kubernetes.io/name=gossipgrid -w
# Wait for an anti-entropy cycle (default 30s) and verify the messages are
# re-fetched.
sleep 60
# Re-run the per-pod GET /api/messages and confirm gossipgrid-3 has the
# messages (re-fetched from peers).
```

## 5. Blockers requiring operator action

Record any of the following as **blockers** (do not invent a workaround or
claim the test passed):

| Blocker | Evidence | Impact |
| --- | --- | --- |
| cert-manager CSI driver missing | `kubectl get csidriver csi.cert-manager.io` returns "No resources found" | Per-pod peer mTLS mount fails; pods fail at startup (fail-closed). |
| VSO not installed / Secret not created | `kubectl -n gossipgrid get secret gossipgrid-auth` returns "NotFound" | Authenticated requests return 503 (fail-closed) until the Secret is provisioned. |
| Cilium GatewayClass missing | `kubectl get gatewayclass` does not list `cilium` | The Gateway cannot be created; browser HTTPS is unavailable. |
| LoadBalancer IP not allocated | `kubectl -n gossipgrid get gateway gossipgrid-gateway -o wide` shows no EXTERNAL-IP | The public FQDN is not reachable from the LAN (MetalLB / L2 not configured). |
| Vault PKI secrets engine not enabled | The `Certificate` resources stay in `Pending` (check `kubectl -n gossipgrid get certificate`) | The Issuers cannot issue certificates; peer mTLS and browser TLS are unavailable. |
| Cluster DNS domain mismatch | The CoreDNS `clusters` key does not match `clusterDomain` in the Helm values | Peer discovery and the identity suffix are wrong; peer mTLS identity checks fail. |
| Workload CA trust bundle Secret missing | `kubectl -n gossipgrid get secret gossipgrid-workload-ca-bundle` returns "NotFound" | Pods fail at startup (fail-closed) — the trust bundle is required for peer mTLS. |

For each blocker, record the **exact** `kubectl` output (not a paraphrase) and
the **specific** gap (e.g. "the cert-manager CSI driver is not registered;
`kubectl get csidriver csi.cert-manager.io` returns No resources found").
The cluster operations track owns those resources; the GossipGrid team should
not install or configure them.

## 6. Cleanup

After the staging tests are complete (if requested):

```sh
# Delete the Argo CD Application (Argo CD prunes the resources).
kubectl delete -f deploy/argocd/application.yaml
# or:
argocd app delete gossipgrid -n argocd

# If you used `helm install` directly, delete the release.
helm uninstall gossipgrid -n gossipgrid

# Delete the namespace (optional).
kubectl delete namespace gossipgrid
```

**Do not delete the Vault secrets or the cert-manager Issuers** — those are
cluster-wide prerequisites owned by the cluster operations track.
