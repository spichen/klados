# Architecture, GAMMA mesh, and comparison

Klados creates isolated preview environments inside a shared baseline Kubernetes cluster by cloning only the changed services and connecting them to isolated PostgreSQL and Redis state, reusing all unchanged baseline services.

---

## High-level architecture

```mermaid
flowchart TD
    Client["Client or coding agent (x-preview-id: pr-42)"] --> IngressGW["North-South Gateway (HTTPRoute)"]
    IngressGW -->|"header or pr-42.example.com"| PrevAPI["Service: api-service-pr-42"]
    IngressGW -->|"default"| BaseAPI["Service: api-service"]

    PrevAPI -->|"http://billing-service (with x-preview-id)"| MeshBilling["GAMMA Mesh HTTPRoute (parentRef: Service/billing-service)"]
    MeshBilling -->|"header x-preview-id: pr-42"| PrevBilling["Service: billing-service-pr-42"]
    MeshBilling -->|"default"| BaseBilling["Service: billing-service"]

    PrevAPI --> PrevRedis["Ephemeral Redis Pod (redis-prev-pr-42)"]
    PrevBilling --> PrevRedis
    Worker["worker-service-pr-42"] --> PrevRedis

    PrevAPI --> PrevPG["CNPG PostgreSQL Branch (prev_pr_42 or pg-prev-pr-42)"]
    PrevBilling --> PrevPG
    Worker --> PrevPG
```

---

## Separate preview `HTTPRoute` resources, `klados-proxy`, and filter preservation

Klados doesn't modify baseline `HTTPRoute` resources. Instead, it supports two complementary north-south routing patterns:

- **`routing.mode: proxy` with `klados-proxy` (recommended for JWT, WAF, and `SecurityPolicy` parity and idle scale-to-zero):**
  - Klados creates only the header-based preview `HTTPRoute` resource (`<route>-hdr-<preview>`) on the baseline Gateway, preserving all baseline `Matches`, `Filters`, and `BackendRef` ports.
  - `klados-proxy` terminates `https://<preview>.<proxyBaseDomain>`, optionally authenticates callers (`--auth-forward-url` for oauth2-proxy/SSO, `--auth-bearer-token`, or `--auth-basic`) before preview lookup or wake-up, injects the preview's `x-preview-id` or W3C `baggage` token (overwriting any spoofed token while keeping other baggage items), wakes the preview automatically if it's sleeping (`idleSleepAfter`), and forwards requests to the baseline Gateway.
  - External Gateway `SecurityPolicy` rules (JWT authentication, `X-Tenant-Id` injection, WAF, rate limits, and `/api/v1/internal` deny rules) and single-origin `/api` and `/` routing run identically to the baseline environment—with no browser extensions and no cloned subdomain routes.
- **Direct `header`, `subdomain`, or `both` `HTTPRoute` resources:**
  - **Header route (`<route>-hdr-<preview>`):** Copies every baseline rule that routes to a swapped service—preserving all `Matches`, `Filters`, and `BackendRef` ports—and appends the preview header or W3C `baggage` regular expression match.
  - **Subdomain route (`<route>-sub-<preview>` or `<route>-<svc>-sub-<preview>`):** Copies all baseline rules (including deny rules and unswapped backends) onto the preview hostname. Set `routing.unifiedSubdomain: true` (the default when multiple services share one baseline `HTTPRoute`) so frontend and API services share one origin, and use `routing.extraHttpRouteRefs` to mount additional unswapped baseline `HTTPRoute`s (such as `/api` when only the frontend is swapped) onto the preview subdomain.
  - **Random tokens by default:** `routing.randomHeaderValue` defaults to `true` (`--random-header=true`), generating an unguessable per-preview routing token stored in `klados.io/header-token` unless you explicitly set `routing.headerValue` or `routing.randomHeaderValue: false`.

## Platform-owned `ServiceProfile`, `KladosPolicy`, and stateful hooks

- **`ServiceProfile` (`serviceprofiles.klados.io`):** Platform teams define each logical service once—mapping Nx apps to one or more `Deployment` or `StatefulSet` resources, locking mandatory `volumeOverrides`, `configMapOverrides` (with `{{.PreviewName}}`, `{{.WorkloadName}}`, and `{{.HookOutput.<KEY>}}` placeholders), environment variables that turn off background sweeps (always applied last so per-container overrides cannot bypass them), database and Redis defaults, and `preProvision` and `postTeardown` hooks—or setting `cloneable: false` for unsafe services.
- **`KladosPolicy`, `KladosClusterPolicy`, and CEL `ValidatingAdmissionPolicy`:** Enforce `requireServiceProfile`, `blockCustomHooks`, `blockCustomVolumeOverrides`, image registry allowlists (required by default via `--require-image-allowlist=true` across workloads, init containers, hooks, and custom Postgres/Redis images), service allowlists and denylists, `allowedPostgresModes`, `maxTtl`, `maxPreviewsPerNamespace`, and same-namespace isolation at both admission and reconcile time.
- **Stateful resource-plugin hooks:** Klados pre-creates `ephemeralPVC` volumes before `preProvision` hooks run (exposing `KLADOS_PVC_<VOL>=<pvcName>` to hook pods). Platform hooks defined in `ServiceProfile` never receive caller `preview.Spec.EnvOverrides`, and reserved built-in variables (`PREVIEW_ID`, `BASE_NAMESPACE`, `KLADOS_PVC_*`, `KLADOS_OUTPUT_FILE`, etc.) cannot be overwritten or removed by callers or hooks. `preProvision` hook `Job` resources can write `KEY=VALUE` or JSON outputs to `$KLADOS_OUTPUT_FILE` (using Kubernetes `terminationMessagePath: /klados/outputs`, requiring no RBAC) or `$KLADOS_OUTPUT_SECRET`. Klados records completed hooks in `status.completedHooks` so `Once` hooks never re-run after Job TTL expiry, merges outputs into the preview `Secret` and `configMapOverrides`, and injects them into all preview workloads, init containers, and `postTeardown` jobs.

---

## GAMMA service mesh requirements

Your cluster needs a GAMMA-compliant service mesh only if you enable `meshRouting: true` for east-west (service-to-service) multi-hop preview routing.

> [!IMPORTANT]
> East-west GAMMA routing requires both a GAMMA-compliant service mesh installed in the cluster and outbound forwarding of the preview routing header (`baggage` or `x-preview-id`) by every application in the request path. Klados supplies neither.
>
> **Mesh-free alternative (`routing.rewriteServiceUrls: true`):** If your cluster doesn't run a GAMMA mesh or your applications don't propagate headers, set `routing.rewriteServiceUrls: true` (or pass `--rewrite-service-urls`). Klados rewrites plain environment variables and `configMapOverrides` values in preview pods that point to swapped baseline services (for example, `http://api:8080` or `api.app.svc`) so they connect directly to the preview `Service` (`api-pr-42`).

| Capability | Requires GAMMA mesh | Handled by |
| --- | --- | --- |
| North-south ingress (`httpRouteRef`, header, subdomain, or proxy routing) | No | Any Gateway API controller (Envoy Gateway, Cilium, NGINX Gateway Fabric, Traefik, or Istio Ingress) |
| Ephemeral Redis (`redis.mode: ephemeral`) and CloudNativePG PostgreSQL branching | No | Klados and CloudNativePG |
| Background workers (`worker-service` with no HTTP routing or `Service`) | No | Direct connection to preview PostgreSQL and Redis using injected environment variables |
| Direct preview-to-preview calls (`routing.rewriteServiceUrls: true`) | No | Rewritten service URLs in preview pod environment variables |
| East-west multi-hop routing (`meshRouting: true`, for example, `api` to `http://billing` to `billing-pr-42`) | Yes | A GAMMA-compliant service mesh and application header forwarding |

Without a GAMMA mesh installed, Kubernetes accepts the `HTTPRoute` resource when Gateway API CRDs exist, but no proxy enforces it—internal calls from `api-pr-42` to `http://billing` route directly to the baseline `billing` service.

### Supported GAMMA meshes

Any service mesh implementing the Gateway API GAMMA specification (`HTTPRoute` with `parentRefs: [{ group: "", kind: "Service", name: "<svc>" }]`) works directly:

- **Istio:** Classic sidecar mode or sidecar-less Ambient mode with L7 Waypoint proxies.
- **Cilium:** eBPF-based and sidecar-less; provides CNI, north-south Gateway API, and east-west GAMMA routing in one stack.
- **Linkerd:** Version 2.14 or later with lightweight Rust proxy sidecars.

---

## Safety: background sweeps, shared systems, and security guardrails

### Background sweeps and non-cloneable services

A cloned workload runs all background loops from the baseline image. If a service runs a periodic sweep that reconciles a shared external system (such as object storage, Vault, IAM, or an external control plane) against its isolated preview database, it might treat the baseline environment's live state as orphaned and delete or suspend baseline resources.

- **Turn off sweeps in previews:** Pass `envOverrides` (including `remove: true` or `valueFrom`) to turn off background sweepers on cloned services.
- **Mark services unsafe to clone:** Annotate a baseline `Deployment` or `StatefulSet` with `klados.io/cloneable: "false"` (or `klados.io/unsafe-to-clone: "true"`). Klados refuses to clone it and marks the preview failed with `ServiceNotCloneable`.
- **Isolate shared volumes, `ConfigMap` resources, and external control planes:** Use `volumeOverrides` (`emptyDir`, `ephemeralPVC`, `subPath`, `configMap`, or `secret`), `configMapOverrides`, and `hooks.preProvision` and `hooks.postTeardown` jobs to provision and clean up external state.

### Operator security and RBAC scope

- **Policy enforcement for `klados-agent`:** Configure `--allowed-image-registries`, `--allowed-services` or `--denied-services`, and `--max-previews-per-namespace` (or `policy.*` in the Helm chart) whenever you grant CI pipelines or AI agents the `klados-agent` role, so untrusted images can't inherit baseline `ServiceAccount` or `Secret` resources.
- **Same-namespace enforcement:** Cross-namespace references where `spec.baseNamespace` differs from `metadata.namespace` are denied by default (`--allow-cross-namespace=false`).
- **Operator `Secret` access:** The operator `Role` requires `Secret` access in its watched namespace to read CloudNativePG cluster credentials (`<cluster>-superuser` or `<cluster>-app`) and optional shared Redis authentication secrets, and to manage per-preview secrets (`prev-*-secrets`, `prev-pg-role-*`, and `redis-prev-*-auth`). Scope the operator with `--watch-namespace=<namespace>` in multi-tenant clusters.

---

## Unsupported workload types

Klados clones `Deployment` and `StatefulSet` resources (`workloadKind: Deployment` or `StatefulSet`, auto-detected when omitted). Baseline `CronJob` and `Job` resources aren't cloned as workloads—use `spec.hooks.preProvision` and `spec.hooks.postTeardown` for one-off tasks.

---

## Why PostgreSQL and Redis don't use GAMMA mesh routing

Klados connects preview workloads to isolated PostgreSQL and Redis instances using environment variable injection (`DATABASE_URL` and `REDIS_URL`) rather than mesh routing for three reasons:

1. **No HTTP headers in database or Redis wire protocols:** GAMMA `HTTPRoute` resources match HTTP L7 headers (such as `baggage` or `x-preview-id`). The PostgreSQL wire protocol and Redis RESP are raw TCP protocols without HTTP headers, so a mesh proxy can't inspect a SQL query or Redis command to determine its preview.
2. **Persistent connection pools and background workers have no request context:** ORMs and Redis clients (`pg`, Prisma, TypeORM, and `ioredis`) maintain long-lived TCP connection pools. Background workers (BullMQ, Redis Streams `XREADGROUP`, and Redis Pub/Sub `SUBSCRIBE`) run pull or subscription loops outside any inbound HTTP request, so no routing header is attached to a queue poll.
3. **Unchanged baseline services can't safely multiplex databases:** When `api-pr-42` calls an unchanged baseline service (for example, `auth`), that baseline pod serves baseline traffic and all other previews at the same time, so its connection pool stays on the baseline database and Redis instance. If a preview needs an unchanged service to read and write the preview database and Redis, include it in `spec.services` with its baseline image and `meshRouting: true`.

---

## Comparison: Klados versus mirrord preview environments

| Layer | mirrord preview environments | Klados |
| --- | --- | --- |
| Shareable subdomain URLs and auth or WAF parity | `mirrord-operator-share-ingress` reverse proxy injects W3C `baggage` and forwards to the baseline ingress. | `klados-proxy` reverse proxy injects W3C `baggage` or a routing header and forwards to the baseline Gateway (Cilium, Envoy, or Istio). |
| East-west multi-hop routing | Privileged `mirrord-agent` (`CAP_NET_ADMIN`, `CAP_SYS_ADMIN`, and `CAP_SYS_PTRACE`) intercepts sockets on live baseline pods. No mesh needed; uses W3C `baggage`. | Cilium, Istio, or Linkerd GAMMA `HTTPRoute` matching W3C `baggage` (or `rewriteServiceUrls` without a mesh). No privileged agents on baseline pods. |
| PostgreSQL and databases | `db_branches` ephemeral database pods (`empty`, `schema`, or `all`), plus MySQL, MongoDB, MSSQL, and ClickHouse. | `ephemeral-schema` (`empty`, `schema`, or `data` with optional `seedTables`), `pg18-reflink` (copy-on-write with least-privilege roles), and `snapshot-clone` (full CNPG spec and WAL volume). |
| Redis and queues | Ephemeral Redis branch and queue splitting for Kafka, SQS, and RabbitMQ. | Password-protected, `NetworkPolicy`-isolated ephemeral Redis (BullMQ, Streams, and Pub/Sub) plus authenticated or TLS-enabled shared Redis. |
| Governance and isolation blueprints | `MirrordPolicy` and `MirrordClusterPolicy` CRDs. | `KladosPolicy` and `KladosClusterPolicy`, CEL `ValidatingAdmissionPolicy`, locked `ServiceProfile` blueprints, and stateful hooks with dynamic outputs. |
| Idle cost | Scale-to-zero (`idle_sleep_after_secs`) with wake-on-request. | Scale-to-zero (`idleSleepAfter`) with wake-on-request through `klados-proxy`. |
| Local development inner-loop | `mirrord exec` runs local laptop code in the cluster context (requires privileged agent + `LD_PRELOAD`/SIP patching). | `klados dev` (`tunnel` mode via unprivileged `klados-tunnel` stub pod + `yamux`, plus `sync` mode for in-cluster file sync) — zero privileges, zero `LD_PRELOAD` (see [Local dev](local-dev.md)). |
| Licensing | Commercial (mirrord for Teams or Enterprise). | Open-source Apache-2.0 (`klados.io/v1alpha1`). |
