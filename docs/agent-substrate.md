# Agent Substrate integration

This guide covers routing, isolation, and CI workflows for running previews with a shared **Agent Substrate** control plane (where actors, templates, shared volumes, and **atespaces** live behind Substrate's API rather than as Kubernetes CRDs), including pull requests that only modify the agent runtime image.

---

## Do you need to clone Agent Substrate?

**No.** Keep the **shared Agent Substrate control plane** running and isolate each preview in its own **atespace** (for example, `SUBSTRATE_ATESPACE: "preview-$(PREVIEW_ID)"`).

Because actors and templates live in Substrate's own API and database—not as Kubernetes CRDs—giving each preview a dedicated atespace isolates its actors, templates, shared volumes, and reconciliation loops cleanly without cloning Substrate itself. *(If your app uses fixed, statically named actors in a shared space instead of creating them dynamically per atespace, you can scope actor/template names with `PREVIEW_ID` as an alternative.)*

---

## How routing works across all 3 legs

Spawned actor sandboxes execute **out-of-band** (outside the user's inbound HTTP request), so they do not automatically carry `baggage` or `x-preview-id` headers. Klados routes each leg explicitly:

```mermaid
flowchart LR
    Client["Client / Browser"] -->|"https://pr-42.preview.example.com"| Proxy["klados-proxy"]
    Proxy -->|"baggage: klados-preview=<token>"| GW["Baseline Gateway (HTTPRoute)"]
    GW -->|"core-api-pr-42"| PrevCore["core-api-pr-42 (preview or baseline image)"]
    PrevCore -->|"SUBSTRATE_ATESPACE=preview-pr-42"| Substrate["Shared Agent Substrate API"]
    Substrate -->|"spawns actor with egress + volumeId"| ActorPod["Actor Sandbox (atespace: preview-pr-42)"]
    ActorPod -->|"http://core-api-pr-42.<baseNs>.svc.cluster.local:8080"| PrevCore
```

1. **Client → Preview App (North-South):**
   Use `routing.mode: proxy` (`klados-proxy`) with `routing.useBaggage: true`. `klados-proxy` injects `baggage: klados-preview=<token>` and forwards through the baseline Gateway so existing JWT, WAF, and `SecurityPolicy` rules apply unchanged.
2. **Preview App → Shared Agent Substrate (Outbound):**
   The cloned app connects to the shared Substrate API with `SUBSTRATE_ATESPACE=preview-$(PREVIEW_ID)`, creating its own atespace, shared volumes, and base template at startup from its overridden `setup.yaml`. Because isolation happens by atespace inside Substrate's API, **no Gateway or GAMMA mesh route is needed into Substrate**.
3. **Spawned Actor Sandboxes → Preview App (In-Cluster Callbacks):**
   Point actor callbacks directly at Klados's preview ClusterIP `Service` FQDN (`http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:<port>`) via container env, and add that preview address to `SUBSTRATE_ACTOR_EGRESS` so Substrate's per-actor egress policy allows the connection. This works for HTTP, WebSockets, gRPC, and raw TCP with zero header-propagation requirements inside agent sandboxes.
   - *When to also use GAMMA (`meshRouting: true`):* Enable `meshRouting: true` on your app's `ServiceProfile` if unchanged baseline services sit between your preview services and propagate W3C `baggage`. If your cluster has no GAMMA mesh and config references multiple swapped services, set `routing.rewriteServiceUrls: true` so Klados rewrites swapped hostnames inside cloned ConfigMaps and env vars automatically.

---

## Previewing the service behind the egress gateway

Substrate's shared egress gateway calls one fixed service for credentials (`FetchSecret`) and, if you use it, external authorization (Envoy's `Check`). A preview copy of that service gets no calls, and header routing can't help: only the protobuf message names the actor.

`klados-substrate-router` sits between the gateway and that service. It reads the actor's atespace from each call and forwards the call to the preview's copy when the preview swaps the service. All other calls go to the shared service.

> [!WARNING]
> Every credential the gateway fetches from this service passes through the router. Use it only in non-production clusters.

1. Install the router. `backendService` is the service that previews swap as `targetService`:

   ```yaml
   substrateRouter:
     enabled: true
     namespace: staging
     backendService: secrets
     backendPort: 50051
   ```

   The certificates come from Substrate's `servicedns` and `podidentity` pod certificate signers (overridable under `substrateRouter.podCertificates`), so the cluster needs Kubernetes pod certificates enabled, as Substrate does. Set `substrateRouter.serviceDomainSuffix: svc.cluster.local` if your `servicedns` serving certificates only include the full cluster FQDN.
2. Point the gateway at `<release fullname>-substrate-router.<release namespace>.svc:50051` (`klados-substrate-router.<release namespace>.svc:50051` when the Helm release is named `klados`). In the Substrate chart, this is the provider's `address` in `credentialProvider.extraProviders`.
3. Configure the shared service to accept `spiffe://cluster.local/ns/<release namespace>/sa/<release fullname>-substrate-router` as its client instead of the gateway. Preview copies inherit this setting. If a `NetworkPolicy` protects the service, allow the router's pods too.

Do steps 2 and 3 together: the service rejects calls from whichever client it isn't configured for.

The router and its rules:

- It accepts only the client certificate set in `substrateRouter.gatewayIdentity`, and forwards only those two methods.
- A preview's atespace must be `substrateRouter.atespacePrefix` (default `preview-`) followed by the preview name. Don't use that prefix for other atespaces.
- It fails closed for every call under `atespacePrefix`: calls naming no actor, or from an unknown, deleted, terminating, sleeping, reconciling, or unready preview are refused and never fall back to the shared service.
- The preview must swap the service, and its copy must be able to read the credentials it serves. The router doesn't isolate the credential store.

---

## Handling runtime-only PRs (no app code changes)

When a PR changes **only** the agent runtime image (with zero changes to `core-api`):

- Swapping a separate `agent-runtime` Deployment does not test the PR's runtime—actors use the image configured via `SUBSTRATE_ACTOR_IMAGE` on `core-api`.
- Baseline `core-api` is shared by all staging traffic and still points at the baseline runtime image and baseline atespace.
- **Recommended (zero app code changes):** Include `core` in the preview **without specifying an app image** (`--swap core` or `{targetService: core}` with no `image` field), and pass the PR's runtime image pinned by digest via `SUBSTRATE_ACTOR_IMAGE`:
  - Klados clones `core-api` using its **current baseline container image**, isolates it into `SUBSTRATE_ATESPACE=preview-$(PREVIEW_ID)` with its own session volume, and launches actors using the PR's `SUBSTRATE_ACTOR_IMAGE` digest.
  - Because the app `image` is inherited from the baseline Deployment, CI never needs to look up `core-api`'s deployed tag, and `KladosPolicy` / `ServiceProfile` image registry allowlists remain enforced on all explicit images.

---

## Complete configuration example

### 1. Hook RBAC and Substrate API authentication

Actors and templates are **not** Kubernetes objects, so hook Jobs do **not** need Kubernetes RBAC for custom Substrate CRDs. Instead, hooks need two things:

1. **Kubernetes RBAC to read the preview PVC and its backing PV** (so a `preProvision` hook can resolve the storage `volumeId` behind `KLADOS_PVC_<VOLUME>` for `setup.yaml`):

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: klados-substrate-hook
  namespace: staging
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: klados-read-preview-pvc
  namespace: staging
rules:
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: klados-read-preview-pvc
  namespace: staging
subjects:
  - kind: ServiceAccount
    name: klados-substrate-hook
    namespace: staging
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: klados-read-preview-pvc
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: klados-read-pv-volume-id
rules:
  - apiGroups: [""]
    resources: ["persistentvolumes"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: klados-read-pv-volume-id
subjects:
  - kind: ServiceAccount
    name: klados-substrate-hook
    namespace: staging
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: klados-read-pv-volume-id
```

2. **Substrate API authentication for `postTeardown`:**
   Set `tokenAudience` on the profile hook to the audience Substrate expects. Klados mounts a token for the hook's `serviceAccountName` at `/var/run/secrets/klados/token`. Authorize that ServiceAccount in Substrate.

### 2. Platform-owned `ServiceProfile`

Define the isolation blueprint once in `staging`. Setting `lockOverrides: true` prevents preview callers from bypassing atespace isolation, session volume isolation, or teardown hooks:

> [!IMPORTANT]
> **`ephemeralPVC` alone is not enough for the session volume:** Mounting an `ephemeralPVC` gives the cloned `core-api` pod its own PVC, but spawned actors will still mount the baseline storage volume unless `setup.yaml` points `sharedVolumes[].volumeId` at the new PVC's backing volume ID. Klados pre-creates the `ephemeralPVC` before `preProvision` hooks run and passes its name in `KLADOS_PVC_<VOLUME>` so a small lookup hook can output `SESSION_VOLUME_ID` for `configMapOverrides`.
>
> **Whole-file `configMapOverrides`:** `configMapOverrides` replaces the entire `setup.yaml` key in the cloned ConfigMap, so the override must contain the **complete** `setup.yaml` (full `sharedVolumes` and `actorTemplate` definitions, not just the changed lines).

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: core
  namespace: staging
spec:
  lockOverrides: true
  allowedImageRegistries:
    - registry.example.com/org/
  workloads:
    - targetService: core-api
      httpRouteRef: staging-route
      meshRouting: true
      envOverrides:
        - name: SUBSTRATE_ATESPACE
          value: "preview-$(PREVIEW_ID)"
        # Replace with your app's actual callback URL env var name (placeholder):
        - name: CORE_BASE_URL
          value: "http://core-api-$(PREVIEW_ID).staging.svc.cluster.local:8080"
        # Include the preview app's address in Substrate's actor egress allowlist:
        - name: SUBSTRATE_ACTOR_EGRESS
          value: "http://core-api-$(PREVIEW_ID).staging.svc.cluster.local:8080,https://api.staging.example.com"
      volumeOverrides:
        - name: agentic-session
          mode: ephemeralPVC
          pvc:
            accessModes: [ReadWriteMany] # core-api and the actors mount it from different nodes
      configMapOverrides:
        - name: substrate-setup
          data:
            # Supply the complete setup.yaml; Klados renders {{.HookOutput.*}} and {{.WorkloadName}}:
            setup.yaml: |
              sharedVolumes:
                - name: agentic-session
                  volumeId: "{{.HookOutput.SESSION_VOLUME_ID}}"
                  volumeType: nfs.csi.k8s.io # the CSI driver behind your StorageClass
                  accessMode: ACCESS_MODE_READ_WRITE_MANY
                  deleteTrigger: DELETE_TRIGGER_MANUAL
              actorTemplate:
                containers:
                  - name: runtime
                    env:
                      # Placeholder env var read by actors to call back into the preview app:
                      - name: CORE_BASE_URL
                        value: "http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:8080"
                    volumeMounts:
                      - name: session
                        mountPath: /sessions
                volumes:
                  - name: session
                    external:
                      sharedVolume:
                        name: agentic-session
  hooks:
    # When core-api creates its own atespace, shared volumes, and base template at startup from
    # setup.yaml, preProvision does NOT need to create actors or templates—use it to resolve the
    # backing volumeId of the pre-created ephemeralPVC.
    preProvision:
      - name: resolve-volume-id
        image: registry.example.com/org/k8s-tools:1
        serviceAccountName: klados-substrate-hook
        command: ["sh", "-eu", "-c"]
        args:
          - |
            # Klados pre-creates the ephemeralPVC and passes its name in KLADOS_PVC_AGENTIC_SESSION.
            # Wait briefly for PVC binding (WaitForFirstConsumer storage classes may need immediate binding
            # or a dedicated StorageClass for preview session volumes), then read PV's backing volumeHandle.
            PV_NAME=$(kubectl -n "${BASE_NAMESPACE}" get pvc "${KLADOS_PVC_AGENTIC_SESSION}" -o jsonpath='{.spec.volumeName}')
            VOL_ID=$(kubectl get pv "${PV_NAME}" -o jsonpath='{.spec.csi.volumeHandle}')
            mkdir -p "$(dirname "${KLADOS_OUTPUT_FILE}")"
            echo "SESSION_VOLUME_ID=${VOL_ID}" > "${KLADOS_OUTPUT_FILE}"
    # Removes preview actors, templates, shared volumes, and the preview atespace via the Substrate API.
    # Klados persists registered teardown hooks in status.registeredTeardownHooks so this hook still
    # runs even if core is removed from spec.services before the preview is deleted.
    postTeardown:
      - name: substrate-down
        image: registry.example.com/org/substrate-cli:1
        serviceAccountName: klados-substrate-hook
        # Mounts a token with this audience at /var/run/secrets/klados/token:
        tokenAudience: api.ate-system.svc
        env:
          - name: SUBSTRATE_API_URL
            value: "https://api.ate-system.svc"
        command: ["sh", "-eu", "-c"]
        args:
          - |
            ATESPACE="preview-${PREVIEW_ID}"
            TOKEN=$(cat /var/run/secrets/klados/token)
            # Tear down preview resources inside the atespace in order:
            #    actors -> templates -> shared volumes -> atespace
            substrate-cli --api "${SUBSTRATE_API_URL}" --token "${TOKEN}" --atespace "${ATESPACE}" delete-actors --all
            substrate-cli --api "${SUBSTRATE_API_URL}" --token "${TOKEN}" --atespace "${ATESPACE}" delete-templates --all
            substrate-cli --api "${SUBSTRATE_API_URL}" --token "${TOKEN}" --atespace "${ATESPACE}" delete-shared-volumes --all
            substrate-cli --api "${SUBSTRATE_API_URL}" --token "${TOKEN}" delete-atespace "${ATESPACE}"
```

### 3. Deploy from CI

**Runtime-only PR** (inherits `core-api`'s baseline image automatically and pins the PR's actor runtime image by digest):

```bash
klados up "pr-${PR_NUMBER}" -n staging \
  --swap core \
  --env "SUBSTRATE_ACTOR_IMAGE=registry.example.com/org/agent-runtime@${RUNTIME_DIGEST}" \
  --routing-mode proxy \
  --proxy-domain preview.staging.example.com \
  --baggage \
  --wait --json
```

**Combined PR changing both `core` and the agent runtime:**

```bash
klados up "pr-${PR_NUMBER}" -n staging \
  --swap "core=registry.example.com/org/core:pr-${PR_NUMBER}" \
  --env "SUBSTRATE_ACTOR_IMAGE=registry.example.com/org/agent-runtime@${RUNTIME_DIGEST}" \
  --routing-mode proxy \
  --proxy-domain preview.staging.example.com \
  --baggage \
  --wait --json
```

---

## Operational gotchas

- **Use FQDNs across namespaces:** Always configure actor callbacks with `<workload>.<baseNamespace>.svc.cluster.local:<port>`.
- **Substrate actor egress policy AND `NetworkPolicy`:** Actors cannot reach any destination that is not permitted by Substrate's per-actor egress allowlist (`SUBSTRATE_ACTOR_EGRESS`), so add `http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:<port>` there. Each entry needs an `http://`, `https://`, or `tls://` scheme. Also check any IAM destination grants if your Substrate enforces them. On the Kubernetes side, Klados clones `NetworkPolicy` resources inside `baseNamespace`, but does not modify policies in Substrate's namespace—ensure actor pod egress permits traffic to `baseNamespace` (or pods labeled `app.kubernetes.io/managed-by: klados`).
- **Sweeper isolation via atespace:** Putting each preview in its own atespace (`SUBSTRATE_ATESPACE=preview-$(PREVIEW_ID)`) keeps a cloned app's sweepers away from baseline actors and templates as long as those sweepers only query their own atespace. Without an isolated atespace and session volume, a cloned `core` can suspend staging's live agent sessions or delete baseline templates and spec folders.
- **Images passed in environment variables:** The image registry allowlists check image fields, not variables such as `SUBSTRATE_ACTOR_IMAGE`. If callers aren't trusted to choose the actor image, restrict it in your app or in Substrate.
- **Services that share the session volume:** If other swapped services mount the same files, set the same `pvc.sharedName` on each service's `ephemeralPVC` override. Otherwise each service gets its own empty volume.
- **Volume binding mode for `ephemeralPVC`:** If your default `StorageClass` uses `volumeBindingMode: WaitForFirstConsumer`, the pre-created PVC won't bind (and won't have a PV `volumeHandle`) until a pod mounts it. Set `volumeOverrides[].pvc.storageClassName` to an `Immediate`-binding `StorageClass` (or create the storage volume directly in the `preProvision` hook) when reading `volumeId` before workloads start.
- **Idle scale-to-zero (`idleSleepAfter`):** Only north-south requests through `klados-proxy` wake a sleeping preview. Direct in-cluster ClusterIP callbacks from long-running actor sandboxes bypass `klados-proxy` and fail if `core-api-<preview>` has scaled to `0`. Set `idleSleepAfter` higher than your longest agent session, or omit it for previews running async actors.
- **Teardown safety when services are removed:** Klados records registered `postTeardown` hooks in `status.registeredTeardownHooks`. If `core` is removed from `spec.services` (or the whole preview is deleted), Klados still runs `substrate-down` before deleting the preview's PVCs and secrets.
