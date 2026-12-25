# Klados — Ephemeral Preview Environment Operator

Open-source (Apache-2.0) Kubernetes Operator (`klados-operator`), share-ingress reverse proxy (`klados-proxy`), and CLI (`klados`) for fast, isolated multi-service preview environments using **Gateway API + Cilium/Istio/Linkerd GAMMA Mesh**, **W3C `baggage` routing**, **platform-owned `ServiceProfile` & `KladosPolicy` CRDs**, **Postgres branching** (`ephemeral-schema`, `pg18-reflink`, `snapshot-clone`), and **password-protected ephemeral Redis** pods.

## Documentation & Landing Page

- **Static Landing Page & Interactive Docs:** [site/index.html](site/index.html) and [site/docs.html](site/docs.html)
- **Markdown Guides:**
  - [Architecture, `klados-proxy`, `ServiceProfile`, GAMMA Mesh & mirrord Comparison](docs/architecture.md)
  - [Postgres Branching (`ephemeral-schema`, `pg18-reflink`, `snapshot-clone`) & Redis Isolation](docs/postgres-and-redis.md)
  - [Zero-Code Service Integration (Env Vars, Split DB Keys & W3C Baggage Propagation)](docs/zero-code-integration.md)
  - [CRDs (`PreviewEnvironment`, `ServiceProfile`, `KladosPolicy`), CLI & GitLab CI Reference](docs/crd-and-cli.md)

## Why `klados`?

- **Swap only the changed service(s):** Clones Deployments and StatefulSets (including init-container migrations, headless Services, PVC retention, annotations, and matching NetworkPolicies) while reusing unchanged staging workloads.
- **Filter-preserving Gateway API + `klados-proxy` (`share-ingress`):** Never patches baseline `HTTPRoute`s. In `proxy` mode, `klados-proxy` terminates `*.preview.<domain>`, injects the W3C `baggage` / header token, wakes sleeping previews on demand, and forwards through the **real staging Gateway**—preserving every JWT/WAF/rate-limit `SecurityPolicy` and single-origin `/api` route.
- **Multi-hop east-west routing (GAMMA + W3C `baggage`):** Matches `baggage: klados-preview=<token>` on both north-south and GAMMA mesh `HTTPRoute`s (Cilium, Istio, Linkerd) with zero privileged agents touching staging pods.
- **Platform-owned `ServiceProfile` & `KladosPolicy` CRDs:** Platform teams define service blueprints once (1-to-many Nx app → Deployment mapping, locked volume/ConfigMap overrides, DB/Redis mappings, sweep-disabling env vars, and stateful `preProvision`/`postTeardown` hooks with dynamic outputs). CI and AI agents pass only `{ targetService, image }`, enforced by `KladosPolicy`, `KladosClusterPolicy`, and native Kubernetes CEL `ValidatingAdmissionPolicy`.
- **Three Postgres modes + secure Ephemeral Redis:** Choose `ephemeral-schema` (`empty` / `schema` / `data` — works immediately on Barman CNPG clusters), `pg18-reflink` (sub-second CoW with least-privilege per-preview roles), or `snapshot-clone` (full CNPG spec + WAL volume recovery), paired with password-protected, `NetworkPolicy`-isolated ephemeral Redis pods.
- **Idle scale-to-zero & AI-agent ready:** `idleSleepAfter` scales idle previews to `0` replicas (woken automatically by `klados-proxy`), and `klados up --wait --json` waits on `observedGeneration` and returns structured endpoints, headers, and status.

## Installation

### 1. Install `klados-operator` (and optional `klados-proxy` + CEL admission policy)

```bash
# Single-file manifest (klados-system namespace, all 4 CRDs, RBAC, Deployment)
kubectl apply -f https://klados.io/install.yaml

# Or with Helm (recommended for policy flags, helper pod defaults, proxy, and admission policy)
helm install klados oci://ghcr.io/spichen/charts/klados \
  --namespace klados-system --create-namespace \
  --set proxy.enabled=true \
  --set proxy.proxyBaseDomain=preview.staging.example.com \
  --set proxy.upstreamURL=http://cilium-gateway-staging.staging.svc \
  --set proxy.upstreamHost=staging.example.com \
  --set admissionPolicy.enabled=true
```

### 2. Install the `klados` CLI

```bash
# Installs the klados CLI (pass --operator to also deploy the operator)
curl -fsSL https://klados.io/install.sh | sh
```

## CLI Commands (`klados`)

```bash
# Multi-service preview using ServiceProfiles, proxy subdomain, W3C baggage, ephemeral-schema PG, idle sleep
klados up mr-42 -n staging \
  --swap core=registry.gitlab.com/org/core:mr-42 \
  --swap web=registry.gitlab.com/org/web:mr-42 \
  --routing-mode proxy \
  --proxy-domain preview.staging.example.com \
  --baggage --random-header \
  --pg-mode ephemeral-schema --pg-copy-mode schema --pg-cluster main-pg \
  --redis-mode ephemeral \
  --idle-sleep-after 30m \
  --ttl 24h \
  --wait --json

# Check status & endpoints
klados status mr-42 -n staging --json

# Extend TTL (or wake a sleeping preview)
klados renew mr-42 -n staging --ttl 24h

# List active previews
klados list -n staging

# Fetch logs from newest Running pod (or --all / --previous / -c <container>)
klados logs mr-42 -n staging -s core --tail 100

# Tear down preview (runs postTeardown hooks, removes routes, cleans up workloads, Postgres, and Redis)
klados down mr-42 -n staging --wait
```

## GitLab CI + Nx Monorepo Integration

See [deploy/gitlab/.gitlab-ci.preview.yml](deploy/gitlab/.gitlab-ci.preview.yml) for a ready-to-use GitLab CI template using `ghcr.io/spichen/klados-cli:latest` (`klados` + `jq`), `nx show projects --affected --json`, `APP_DEPLOYMENTS_MAP` (or cluster-side `ServiceProfile`s), and non-blocking manual `stop_preview`.

## Project Layout

- `api/v1alpha1/` — `PreviewEnvironment`, `ServiceProfile`, `KladosPolicy`, and `KladosClusterPolicy` CRD Go types
- `cmd/manager/` — `klados-operator` controller manager binary (leader election, metrics, events, policy & pod-default flags)
- `cmd/proxy/` — `klados-proxy` share-ingress reverse proxy & idle scale-to-zero wake-up server
- `cmd/klados/` — `klados` CLI binary
- `internal/controller/` — Reconciler, `ServiceProfile` expansion, `KladosPolicy` evaluator, Deployment/StatefulSet/NetworkPolicy/volume/ConfigMap cloning, stateful hooks, Gateway/GAMMA routing, TTL & idle sleep
- `internal/postgres/` — `ephemeral-schema`, `pg18-reflink`, `snapshot-clone`, and `shared` Postgres provisioners
- `internal/redis/` — Password+NetworkPolicy ephemeral Redis provisioner and Auth/TLS shared Redis lease allocator
- `internal/proxy/` — Reverse proxy handler, W3C `baggage` injection, and wake-on-request logic
- `charts/klados/` — Helm chart (CRDs, operator, RBAC, optional `klados-proxy`, optional CEL `ValidatingAdmissionPolicy`)
- `config/` — CRDs, RBAC, manager Deployment, and CEL `ValidatingAdmissionPolicy`
- `deploy/` — `kind` local demo + E2E suite (`deploy/kind/e2e-test.sh`) and GitLab CI template

## Development & Testing

```bash
make vet
make test
make build
```

## License

Apache License 2.0 — see [LICENSE](LICENSE).
