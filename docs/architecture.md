# Architecture, GAMMA Mesh & Comparison

`klados` creates fast, isolated preview environments inside a shared staging Kubernetes cluster by cloning **only the changed service(s)** and wiring them to isolated **Postgres** and **Redis** state—while reusing all unchanged baseline services.

---

## High-Level Architecture

```mermaid
flowchart TD
    Client["Client / Coding Agent (x-preview-id: mr-42)"] --> IngressGW["North-South Gateway (HTTPRoute)"]
    IngressGW -->|"header or mr-42.staging.example.com"| PrevAPI["Service: api-service-mr-42"]
    IngressGW -->|"default"| BaseAPI["Service: api-service"]

    PrevAPI -->|"http://billing-service (with x-preview-id)"| MeshBilling["GAMMA Mesh HTTPRoute (parentRef: Service/billing-service)"]
    MeshBilling -->|"header x-preview-id: mr-42"| PrevBilling["Service: billing-service-mr-42"]
    MeshBilling -->|"default"| BaseBilling["Service: billing-service"]

    PrevAPI --> PrevRedis["Ephemeral Redis Pod (redis-prev-mr-42)"]
    PrevBilling --> PrevRedis
    Worker["worker-service-mr-42"] --> PrevRedis

    PrevAPI --> PrevPG["CNPG Postgres Branch (prev_mr_42 or pg-prev-mr-42)"]
    PrevBilling --> PrevPG
    Worker --> PrevPG
```

---

## Separate Preview HTTPRoutes & Filter Preservation

Klados **never patches baseline staging `HTTPRoute`s**. Instead, for each baseline `HTTPRoute` referenced by a preview, Klados creates dedicated preview `HTTPRoute` objects owned by the `PreviewEnvironment`:

- **Header route (`<route>-hdr-<preview>`):** copies every baseline rule targeting a swapped service—preserving all `Matches` (exact/prefix paths, methods, query params), `Filters` (JWT auth, tenant header injection, CORS, rate limits), and `BackendRef` ports—and appends the preview header match (`x-preview-id: <value>`) to each match so it outranks the baseline rule under Gateway API precedence.
- **Subdomain route (`<route>-sub-<preview>` or `<route>-<svc>-sub-<preview>`):** copies **all** baseline rules (including deny rules such as `/api/v1/internal` and unswapped backends) onto the preview hostname, rewriting only swapped backends. Use `routing.unifiedSubdomain: true` (automatic when multiple services share one baseline `HTTPRoute`) so frontend and API share one origin (e.g. `mr-42.staging.example.com`).
- **Unguessable preview headers:** set `routing.randomHeaderValue: true` (or `--random-header`) to generate a persistent random token instead of matching the preview name.

---

## Does the Cluster Need a GAMMA-Supported Service Mesh?

**Only if you enable `meshRouting: true`** for east-west (service-to-service) multi-hop preview routing.

> **Hard requirement for `meshRouting: true`:** East-west GAMMA routing requires **both** (1) a GAMMA-compliant service mesh installed in the cluster **and** (2) every application in the request path forwarding the `x-preview-id` HTTP header on outbound requests. Klados supplies neither.
>
> **Mesh-free alternative (`routing.rewriteServiceUrls: true`):** If your cluster does not run a GAMMA mesh or apps do not propagate `x-preview-id`, set `routing.rewriteServiceUrls: true` (or `--rewrite-service-urls`). Klados automatically rewrites plain environment variables in preview pods that point at swapped baseline services (e.g. `http://core:8080` or `core.staging.svc`) to target the preview Service (`core-mr-42`).

| Capability | Requires GAMMA Mesh? | What handles it |
| --- | --- | --- |
| North-south ingress (`httpRouteRef`, header or subdomain routing) | **No** | Any Gateway API controller (Envoy Gateway, Cilium, NGINX Gateway Fabric, Traefik, Istio Ingress) |
| Ephemeral Redis (`redis.mode: ephemeral`) & CNPG Postgres branching | **No** | `klados` + CloudNativePG |
| Background workers (`worker-service` with no HTTP routing or Service) | **No** | Direct connection to preview Postgres & Redis via injected env vars |
| Direct preview-to-preview calls (`routing.rewriteServiceUrls: true`) | **No** | Rewritten service URLs in preview pod env vars |
| East-west multi-hop routing (`meshRouting: true`, e.g., `api` → `http://billing` → `billing-mr-42`) | **Yes** | A GAMMA-compliant service mesh + app header forwarding |

---

## Safety: Background Sweeps, Shared Systems & Security Guardrails

### Background Sweeps & Non-Cloneable Services
A cloned workload runs all background loops from the baseline image. If a service runs a periodic sweep that reconciles a **shared external system** (object storage, Vault, IAM, agent substrate, control plane) against its own (now isolated) preview database, it may treat staging's live state as orphaned and delete or suspend staging resources.

- **Disable sweeps in previews:** pass `envOverrides` (including `remove: true` or `valueFrom`) to turn off background sweepers on cloned services.
- **Mark services unsafe to clone:** annotate any baseline Deployment or StatefulSet with `klados.io/cloneable: "false"` (or `klados.io/unsafe-to-clone: "true"`). Klados will refuse to clone it and fail the preview with `ServiceNotCloneable`.
- **Isolate shared volumes, ConfigMaps, and external control planes:** use `volumeOverrides` (`emptyDir`, `ephemeralPVC`, `subPath`, `configMap`, `secret`), `configMapOverrides`, and `hooks.preProvision` / `hooks.postTeardown` Jobs to provision and tear down external state cleanly.

### Operator Security & RBAC Scope
- **Policy enforcement for `klados-agent`:** Always configure `--allowed-image-registries`, `--allowed-services` / `--denied-services`, and `--max-previews-per-namespace` (or `policy.*` in the Helm chart) when granting CI or AI agents the `klados-agent` role, so untrusted images cannot inherit baseline ServiceAccounts or Secrets.
- **Same-namespace enforcement:** Cross-namespace `spec.baseNamespace != metadata.namespace` is **denied by default** (`--allow-cross-namespace=false`).
- **Operator Secret access:** The operator Role requires Secret access in its watched namespace to read CNPG cluster credentials (`<cluster>-superuser` / `<cluster>-app`) and optional shared Redis auth secrets, and to manage per-preview secrets (`prev-*-secrets`, `prev-pg-role-*`, `redis-prev-*-auth`). Scope the operator with `--watch-namespace=<staging>` when running in multi-tenant clusters.

---

## Unsupported Workload Types

Klados clones **Deployments** and **StatefulSets** (`workloadKind: Deployment | StatefulSet`, auto-detected when omitted). Baseline `CronJob` and `Job` resources are not cloned as workloads—use `spec.hooks.preProvision` and `spec.hooks.postTeardown` for one-off tasks.

Without a GAMMA mesh installed, Kubernetes accepts the `HTTPRoute` resource (as long as Gateway API CRDs exist), but nothing enforces it—internal calls from `api-mr-42` to `http://billing` simply hit baseline `billing`.

### Supported GAMMA Meshes
Any mesh implementing the Gateway API GAMMA specification (`HTTPRoute` with `parentRefs: [{ group: "", kind: "Service", name: "<svc>" }]`) works out of the box:
- **Istio** — classic sidecar mode or sidecar-less **Ambient mode** (with L7 Waypoint proxies).
- **Cilium** — eBPF-based, sidecar-less; can serve as CNI, north-south Gateway API controller, and east-west GAMMA mesh in one stack.
- **Linkerd** — 2.14+ with lightweight Rust proxy sidecars.

---

## Why Don't Postgres and Redis Use GAMMA Mesh Routing?

`klados` wires preview workloads to isolated Postgres and Redis via **environment variable injection** (`DATABASE_URL`, `REDIS_URL`) rather than mesh routing for three fundamental reasons:

1. **No HTTP headers in database or Redis wire protocols**
   GAMMA `HTTPRoute` matches on HTTP L7 headers (`x-preview-id`). Postgres wire protocol and Redis RESP are raw TCP protocols with no HTTP headers, so a mesh proxy cannot inspect a SQL query or Redis command to determine which preview it belongs to.
2. **Persistent connection pools & background workers have no request context**
   ORMs and Redis clients (`pg`, Prisma, TypeORM, `ioredis`) maintain long-lived TCP connection pools. Background workers (**BullMQ**, **Redis Streams** `XREADGROUP`, **Redis Pub/Sub** `SUBSCRIBE`) run pull/subscription loops outside any inbound HTTP request—there is no `x-preview-id` header attached to a queue poll.
3. **Unchanged baseline services cannot safely multiplex databases**
   If `api-mr-42` calls an unchanged baseline service (e.g., `auth`), that baseline pod serves staging traffic and all other previews simultaneously, so its connection pool stays on staging's DB/Redis. If a preview needs an unchanged service to *also* read/write the preview DB/Redis, include it in `spec.services` with its staging image and `meshRouting: true`.

---

## Comparison: `klados` vs. mirrord Preview Environments

| Layer | **mirrord Preview Environments** | **`klados`** |
| --- | --- | --- |
| **Postgres / Databases** | **`db_branches`:** Spins up an ephemeral DB branch and overrides connection env vars (`DATABASE_URL`, etc.) in the preview pod. Does *not* use mesh routing. | **CNPG branching** (`pg18-reflink` or `snapshot-clone` w/ `autoLatestSnapshot`) + injects `DATABASE_URL` via per-preview Secret. |
| **Redis (BullMQ / Streams / Pub/Sub)** | **`db_branches` (Redis):** Spins up an isolated ephemeral Redis branch and overrides `REDIS_URL`. | **`redis.mode: ephemeral`:** Spins up a dedicated `redis:7-alpine` Deployment + Service (`redis-prev-<name>`) and injects `REDIS_URL`. |
| **HTTP Traffic Routing** | **No service mesh required.** Injects a **privileged agent** into the *baseline* pod's network namespace (`iptables`/socket interception) to "steal" header-matching requests and tunnel them to the preview pod. | **Standard Gateway API + GAMMA.** Patches north-south `HTTPRoute`s and creates east-west GAMMA `HTTPRoute`s. Zero privileged agents on baseline staging pods. |
| **Kafka / SQS / RabbitMQ** | **Queue Splitting:** Creates filtered consumers/queues using message headers so previews don't steal staging messages. | Ephemeral Redis covers BullMQ, Redis Streams, and Redis Pub/Sub. |
| **Licensing & Control** | Commercial (mirrord for Teams / Preview Environments). | Open-source Kubernetes Operator (`klados.io/v1alpha1`). |
