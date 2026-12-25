# Agent Substrate integration

This guide covers routing, isolation, and CI workflows for running previews with an **in-cluster Agent Substrate** deployed in its own namespace (for example, `agent-substrate`), including pull requests that only modify an `Actor` or `ActorTemplate`.

---

## Do you need to clone Agent Substrate?

**No.** Keep the **shared Agent Substrate control plane** running in its namespace and isolate only **per-preview `ActorTemplate` and `Actor` resources** (scoped with `PREVIEW_ID`).

Cloning the Substrate control plane itself is unnecessary—even when a PR changes an `Actor` or `ActorTemplate`—and risks dual-reconciliation fights over CRDs, webhook conflicts, and cross-namespace RBAC issues.

---

## How routing works across all 3 legs

Spawned Actor pods and sandboxes execute **out-of-band** (outside the user's inbound HTTP request), so they do not automatically carry `baggage` or `x-preview-id` headers. Klados routes each leg explicitly:

```mermaid
flowchart LR
    Client["Client / Browser"] -->|"https://pr-42.preview.example.com"| Proxy["klados-proxy"]
    Proxy -->|"baggage: klados-preview=<token>"| GW["Baseline Gateway (HTTPRoute)"]
    GW -->|"core-api-pr-42"| PrevCore["core-api-pr-42 (preview or baseline image)"]
    PrevCore -->|"requests <actor>-pr-42 / <template>-pr-42"| Substrate["Shared Agent Substrate (substrate ns)"]
    Substrate -->|"spawns"| ActorPod["Actor Pod: actor-pr-42 (substrate ns)"]
    ActorPod -->|"http://core-api-pr-42.<baseNs>.svc.cluster.local:8080"| PrevCore
```

1. **Client → Preview App (North-South):**
   Use `routing.mode: proxy` (`klados-proxy`) with `routing.useBaggage: true`. `klados-proxy` injects `baggage: klados-preview=<token>` and forwards through the baseline Gateway so existing JWT, WAF, and `SecurityPolicy` rules apply unchanged.
2. **Preview App → Shared Agent Substrate (Outbound):**
   The preview app calls the shared Substrate Service in the substrate namespace using preview-scoped resource names (`{{.HookOutput.ACTOR_TEMPLATE_NAME}}` / `{{.HookOutput.ACTOR_NAME}}`) injected via `configMapOverrides` and `prev-<preview>-secrets`. Because each preview targets its own `ActorTemplate` / `Actor` name, **no Gateway or GAMMA mesh route is needed into the substrate namespace**.
3. **Spawned Actor Pods → Preview App (In-Cluster Callbacks):**
   Point Actor callbacks directly at Klados's preview ClusterIP `Service` FQDN (`http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:<port>`). This works for HTTP, WebSockets, gRPC, and raw TCP with zero header-propagation requirements inside agent sandboxes.
   - *When to also use GAMMA (`meshRouting: true`):* Enable `meshRouting: true` on your app's `ServiceProfile` if unchanged baseline services sit between your preview services and propagate W3C `baggage`. If your cluster has no GAMMA mesh and `setup.yaml` references multiple swapped services, set `routing.rewriteServiceUrls: true` so Klados rewrites all swapped hostnames inside cloned ConfigMaps and env vars automatically.

---

## Handling `Actor` / `ActorTemplate`-only PRs

When a PR changes **only** an `Actor` container image or `ActorTemplate` spec (with zero changes to `core-api`):

- Baseline `core-api` is shared by all traffic and still points at the baseline `ActorTemplate` / `Actor`.
- **Recommended (zero app code changes):** Include `core` in the preview **without specifying an image** (`--swap core` or `{targetService: core}` with no `image` field).
  - Klados clones `core-api` using its **current baseline container image**, runs `preProvision` hooks to create `<template>-${PREVIEW_ID}` and `<actor>-${PREVIEW_ID}` with the PR's new Actor image/spec, wires `core-api-${PREVIEW_ID}` to those preview resources via `configMapOverrides` / env vars, and leaves baseline `core-api` untouched.
  - Because `image` is inherited from the baseline Deployment, CI never needs to look up `core-api`'s deployed tag, and `KladosPolicy` / `ServiceProfile` image registry allowlists remain enforced on all explicit images.

---

## Complete configuration example

### 1. Hook RBAC in the Agent Substrate namespace

Create a dedicated `ServiceAccount` in `baseNamespace` (`staging`) with least-privilege RBAC to manage preview-scoped `Actor` and `ActorTemplate` resources in the `agent-substrate` namespace:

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
  name: klados-substrate-preview-actors
  namespace: agent-substrate
rules:
  - apiGroups: ["substrate.example.io"] # replace with your Substrate API group
    resources: ["actors", "actortemplates"]
    verbs: ["get", "list", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: klados-substrate-preview-actors
  namespace: agent-substrate
subjects:
  - kind: ServiceAccount
    name: klados-substrate-hook
    namespace: staging
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: klados-substrate-preview-actors
```

### 2. Platform-owned `ServiceProfile`

Define the isolation blueprint once in `staging`. Setting `lockOverrides: true` prevents preview callers from bypassing volume isolation, global sweeper flags, or teardown hooks:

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
        - name: SUBSTRATE_NAMESPACE
          value: "preview-$(PREVIEW_ID)"
        - name: DISABLE_GLOBAL_SWEEP
          value: "true"
      volumeOverrides:
        - name: agentic-session
          mode: ephemeralPVC
      configMapOverrides:
        - name: substrate-setup
          data:
            setup.yaml: |
              actor_template: {{.HookOutput.ACTOR_TEMPLATE_NAME}}
              actor_name: {{.HookOutput.ACTOR_NAME}}
              core_url: http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:8080
  hooks:
    preProvision:
      - name: actor-up
        image: registry.example.com/org/substrate-cli:1
        serviceAccountName: klados-substrate-hook
        env:
          - name: TARGET_SUBSTRATE_NAMESPACE
            value: agent-substrate
        # Hook receives PREVIEW_ID, BASE_NAMESPACE, and KLADOS_PVC_AGENTIC_SESSION
        # (profile hooks ignore caller --env overrides for security; derive the PR Actor tag
        # deterministically from PREVIEW_ID, e.g. registry.example.com/org/agent-actor:${PREVIEW_ID}).
        # Creates <template>-${PREVIEW_ID} & <actor>-${PREVIEW_ID} pointing callbacks to:
        #   http://core-api-${PREVIEW_ID}.${BASE_NAMESPACE}.svc.cluster.local:8080
        # and writes outputs to $KLADOS_OUTPUT_FILE:
        #   ACTOR_TEMPLATE_NAME=agent-template-${PREVIEW_ID}
        #   ACTOR_NAME=agent-actor-${PREVIEW_ID}
    postTeardown:
      - name: actor-down
        image: registry.example.com/org/substrate-cli:1
        serviceAccountName: klados-substrate-hook
        env:
          - name: TARGET_SUBSTRATE_NAMESPACE
            value: agent-substrate
```

### 3. Deploy from CI

**Actor / ActorTemplate-only PR** (inherits `core-api`'s baseline image automatically; CI pushes `registry.example.com/org/agent-actor:pr-${PR_NUMBER}` before calling `klados up`):

```bash
klados up "pr-${PR_NUMBER}" -n staging \
  --swap core \
  --routing-mode proxy \
  --proxy-domain preview.staging.example.com \
  --baggage \
  --wait --json
```

**Combined PR changing both `core` and `Actor`:**

```bash
klados up "pr-${PR_NUMBER}" -n staging \
  --swap "core=registry.example.com/org/core:pr-${PR_NUMBER}" \
  --routing-mode proxy \
  --proxy-domain preview.staging.example.com \
  --baggage \
  --wait --json
```

---

## Operational gotchas

- **Use FQDNs across namespaces:** Because Actor pods run in `agent-substrate` while `core-api-<preview>` runs in `staging`, always configure callbacks with `<workload>.<baseNamespace>.svc.cluster.local`.
- **Substrate namespace `NetworkPolicy`:** Klados clones `NetworkPolicy` objects inside `baseNamespace` automatically, but does not touch policies in `agent-substrate`. Ensure your Actor pod egress policy permits connections to `baseNamespace` (or pods carrying `app.kubernetes.io/managed-by: klados`).
- **Idle scale-to-zero (`idleSleepAfter`):** Only north-south requests through `klados-proxy` wake a sleeping preview. Direct in-cluster ClusterIP callbacks from long-running Actor pods bypass `klados-proxy` and fail if `core-api-<preview>` has scaled to `0`. Set `idleSleepAfter` higher than your longest agent session, or omit it for previews running async actors.
- **Disable global sweepers:** Always lock `envOverrides` (such as `DISABLE_GLOBAL_SWEEP=true`) in the `ServiceProfile` so cloned preview pods never reconcile or delete baseline actors or sessions.
