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

## Separate Preview HTTPRoutes, `klados-proxy` (`share-ingress`) & Filter Preservation

Klados **never patches baseline staging `HTTPRoute`s**. Instead, it supports two complementary north-south patterns:

1. **`routing.mode: proxy` with `klados-proxy` (Recommended for JWT/WAF/SecurityPolicy parity & Idle Scale-to-Zero):**
   - Klados creates **only** the header-based preview `HTTPRoute` (`<route>-hdr-<preview>`) on the baseline Gateway (preserving all baseline `Matches`, `Filters`, and `BackendRef` ports).
   - `klados-proxy` terminates `https://<preview>.<proxyBaseDomain>`, injects the preview's `x-preview-id` or W3C `baggage` token (overwriting any spoofed token while preserving other baggage items), wakes the preview automatically if it is sleeping (`idleSleepAfter`), and forwards to the **real staging Gateway**.
   - Every external Gateway `SecurityPolicy` (JWT auth, `X-Tenant-Id` injection, WAF, rate limits, `/api/v1/internal` deny rules) and single-origin `/api` + `/` routing executes identically to staging—with zero browser extensions and zero cloned subdomain routes.
2. **Direct `header` / `subdomain` / `both` `HTTPRoute`s:**
   - **Header route (`<route>-hdr-<preview>`):** copies every baseline rule targeting a swapped service—preserving all `Matches`, `Filters`, and `BackendRef` ports—and appends the preview header or W3C `baggage` regex match.
   - **Subdomain route (`<route>-sub-<preview>` or `<route>-<svc>-sub-<preview>`):** copies **all** baseline rules (including deny rules and unswapped backends) onto the preview hostname. Use `routing.unifiedSubdomain: true` (default when multiple services share one baseline `HTTPRoute`) so frontend and API share one origin.
   - **Unguessable tokens:** set `routing.randomHeaderValue: true` (`--random-header`) to generate a persistent random routing token.

## Platform-Owned `ServiceProfile`, `KladosPolicy` & Stateful Hooks

- **`ServiceProfile` (`serviceprofiles.klados.io`):** Platform teams define each logical service once—mapping Nx apps to 1..N Deployments/StatefulSets, locking mandatory `volumeOverrides`, `configMapOverrides` (with `{{.PreviewName}}`/`{{.WorkloadName}}` placeholders), sweep-disabling env vars, DB/Redis defaults, and `preProvision`/`postTeardown` hooks—or setting `cloneable: false` for unsafe services.
- **`KladosPolicy` & `KladosClusterPolicy` + CEL `ValidatingAdmissionPolicy`:** Enforce `requireServiceProfile`, `blockCustomHooks`, `blockCustomVolumeOverrides`, image registry allowlists, service allow/deny lists, `allowedPostgresModes`, `maxTtl`, `maxPreviewsPerNamespace`, and same-namespace isolation at both admission and reconcile time.
- **Stateful Resource-Plugin Hooks:** `preProvision` hook Jobs can write `KEY=VALUE` or JSON outputs to `$KLADOS_OUTPUT_FILE` (Kubernetes `terminationMessagePath: /klados/outputs`, zero RBAC needed) or `$KLADOS_OUTPUT_SECRET`. Klados merges those outputs into the preview Secret and injects them into all preview workloads, init containers, and `postTeardown` Jobs.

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
| **Shareable Subdomain URLs & Auth/WAF Parity** | `mirrord-operator-share-ingress` reverse proxy injects W3C `baggage` and forwards to staging ingress. | `klados-proxy` reverse proxy injects W3C `baggage` / header and forwards to the real staging Gateway (Cilium / Envoy / Istio). |
| **East-West Multi-Hop Routing** | Privileged `mirrord-agent` (`CAP_NET_ADMIN`, `CAP_SYS_ADMIN`, `CAP_SYS_PTRACE`) intercepts sockets on live staging pods. No mesh needed; uses W3C `baggage`. | **Cilium / Istio / Linkerd GAMMA** `HTTPRoute` matching W3C `baggage` (or `rewriteServiceUrls` without a mesh). Zero privileged agents on staging pods. |
| **Postgres / Databases** | `db_branches` ephemeral DB pods (`empty` / `schema` / `all`), plus MySQL/Mongo/MSSQL/ClickHouse. | `ephemeral-schema` (`empty` / `schema` / `data` + `seedTables`), `pg18-reflink` (CoW + least-privilege roles), and `snapshot-clone` (full CNPG spec + WAL volume). |
| **Redis & Queues** | Ephemeral Redis branch + Queue Splitting for Kafka, SQS, RabbitMQ. | Password-protected, `NetworkPolicy`-isolated ephemeral Redis (BullMQ, Streams, Pub/Sub) + Auth/TLS shared Redis. |
| **Governance & Isolation Blueprints** | `MirrordPolicy` / `MirrordClusterPolicy` CRDs. | `KladosPolicy` / `KladosClusterPolicy` + CEL `ValidatingAdmissionPolicy` + locked `ServiceProfile` blueprints + stateful hooks with dynamic outputs. |
| **Idle Cost** | Scale-to-zero (`idle_sleep_after_secs`) with wake-on-request. | Scale-to-zero (`idleSleepAfter`) with wake-on-request via `klados-proxy`. |
| **Local Dev Inner-Loop** | `mirrord exec` runs local laptop code directly in staging context. | In-cluster MR / CI / AI-agent Preview Environments (container images). |
| **Licensing & Control** | Commercial (mirrord for Teams / Enterprise). | Open-source Apache-2.0 (`klados.io/v1alpha1`). |
