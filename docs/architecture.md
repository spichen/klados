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

## Does the Cluster Need a GAMMA-Supported Service Mesh?

**Only if you enable `meshRouting: true`** for east-west (service-to-service) multi-hop preview routing.

| Capability | Requires GAMMA Mesh? | What handles it |
| --- | --- | --- |
| North-south ingress (`httpRouteRef`, header or subdomain routing) | **No** | Any Gateway API controller (Envoy Gateway, Cilium, NGINX Gateway Fabric, Traefik, Istio Ingress) |
| Ephemeral Redis (`redis.mode: ephemeral`) & CNPG Postgres branching | **No** | `klados` + CloudNativePG |
| Background workers (`worker-service` with no HTTP routing) | **No** | Direct connection to preview Postgres & Redis via injected env vars |
| East-west multi-hop routing (`meshRouting: true`, e.g., `api` → `http://billing` → `billing-mr-42`) | **Yes** | A GAMMA-compliant service mesh |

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
| **Licensing & Control** | Commercial (mirrord for Teams / Preview Environments). | Open-source Kubernetes Operator (`klados.dev/v1alpha1`). |
