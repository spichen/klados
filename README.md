# Klados: Ephemeral preview environment operator for Kubernetes

Klados is an open-source (Apache-2.0) Kubernetes operator (`klados-operator`), share-ingress reverse proxy (`klados-proxy`), and command-line tool (`klados`) for isolated, multi-service preview environments. Klados uses the Gateway API, GAMMA service mesh routing (Cilium, Istio, or Linkerd), W3C `baggage` propagation, platform-owned `ServiceProfile` and `KladosPolicy` CRDs, PostgreSQL branching (`ephemeral-schema`, `pg18-reflink`, or `snapshot-clone`), and password-protected ephemeral Redis pods.

## Documentation and landing page

- **Landing page and interactive documentation:** [site/index.html](site/index.html) and [site/docs.html](site/docs.html)
- **Guides:**
  - [Architecture, `klados-proxy`, `ServiceProfile`, GAMMA mesh, and mirrord comparison](docs/architecture.md)
  - [PostgreSQL branching and Redis isolation](docs/postgres-and-redis.md)
  - [Zero-code service integration](docs/zero-code-integration.md)
  - [CRD, CLI, and GitLab CI reference](docs/crd-and-cli.md)

## Why use Klados

- **Swap only the changed services:** Klados clones `Deployment` and `StatefulSet` resources—including init-container migrations, headless `Service` resources, PVC retention, annotations, and matching `NetworkPolicy` resources—and reuses unchanged baseline workloads.
- **Preserve Gateway API filters with `klados-proxy`:** Klados doesn't modify baseline `HTTPRoute` resources. In `proxy` mode, `klados-proxy` terminates `*.preview.example.com`, injects the W3C `baggage` or header token, wakes sleeping previews on demand, and forwards traffic through the baseline Gateway. External JWT, WAF, rate-limit `SecurityPolicy` rules, and single-origin `/api` routes apply identically to the baseline environment.
- **Route multi-hop east-west traffic with GAMMA and W3C `baggage`:** Klados matches `baggage: klados-preview=<token>` on both north-south and GAMMA mesh `HTTPRoute` resources (Cilium, Istio, or Linkerd) without privileged agents on baseline pods.
- **Enforce platform-owned blueprints and policies:** Platform teams define service blueprints once in `ServiceProfile` resources—including one-to-many Nx app-to-Deployment mappings, locked volume and `ConfigMap` overrides, database and Redis mappings, environment variables that turn off background sweeps, and stateful `preProvision` and `postTeardown` hooks with dynamic outputs. CI pipelines and AI agents pass only `{ targetService, image }`, enforced by `KladosPolicy`, `KladosClusterPolicy`, and a built-in Kubernetes CEL `ValidatingAdmissionPolicy`.
- **Isolate PostgreSQL and Redis per preview:** Choose `ephemeral-schema` (`empty`, `schema`, or `data` copy modes—compatible with Barman CNPG clusters), `pg18-reflink` (sub-second copy-on-write branching with least-privilege per-preview roles), or `snapshot-clone` (full CNPG specification and WAL volume recovery), paired with password-protected, `NetworkPolicy`-isolated ephemeral Redis pods.
- **Scale idle previews to zero and automate with AI agents:** Setting `idleSleepAfter` scales idle previews to `0` replicas until `klados-proxy` wakes them on request. Running `klados up --wait --json` waits on `observedGeneration` and returns structured endpoints, headers, and status.

## Installation

### Install `klados-operator`

Deploy the operator with the single-file manifest, which creates the `klados-system` namespace, all four CRDs, RBAC, and the controller `Deployment`:

```bash
kubectl apply -f https://klados.io/install.yaml
```

To configure policy flags, helper pod defaults, `klados-proxy`, or the CEL admission policy, install with Helm instead:

```bash
helm install klados oci://ghcr.io/spichen/charts/klados \
  --namespace klados-system --create-namespace \
  --set proxy.enabled=true \
  --set proxy.proxyBaseDomain=preview.example.com \
  --set proxy.upstreamURL=http://cilium-gateway.app.svc \
  --set proxy.upstreamHost=example.com \
  --set admissionPolicy.enabled=true
```

### Install the `klados` CLI

Install the `klados` binary on macOS or Linux (pass `--operator` to deploy the operator as well):

```bash
curl -fsSL https://klados.io/install.sh | sh
```

## Common `klados` CLI commands

Create a multi-service preview using `ServiceProfile` resources, a proxy subdomain, W3C `baggage` routing, `ephemeral-schema` PostgreSQL, ephemeral Redis, and idle scale-to-zero:

```bash
klados up pr-42 -n app \
  --swap api=registry.example.com/org/api:pr-42 \
  --swap web=registry.example.com/org/web:pr-42 \
  --routing-mode proxy \
  --proxy-domain preview.example.com \
  --baggage --random-header \
  --pg-mode ephemeral-schema --pg-copy-mode schema --pg-cluster main-pg \
  --redis-mode ephemeral \
  --idle-sleep-after 30m \
  --ttl 24h \
  --wait --json
```

Inspect, extend, stream logs from, and delete previews:

```bash
# Check status and endpoints
klados status pr-42 -n app --json

# Extend TTL or wake a sleeping preview
klados renew pr-42 -n app --ttl 24h

# List active previews
klados list -n app

# Fetch logs from the newest running pod (also supports --all, --previous, and -c <container>)
klados logs pr-42 -n app -s api --tail 100

# Tear down the preview (runs postTeardown hooks and removes routes, workloads, PostgreSQL, and Redis)
klados down pr-42 -n app --wait
```

## GitLab CI and Nx monorepo integration

For a GitLab CI template that uses `ghcr.io/spichen/klados-cli:latest` (`klados` and `jq`), `nx show projects --affected --json`, `APP_DEPLOYMENTS_MAP` (or cluster-side `ServiceProfile` resources), and a non-blocking manual `stop_preview` job, see [deploy/gitlab/.gitlab-ci.preview.yml](deploy/gitlab/.gitlab-ci.preview.yml).

## Project layout

- `api/v1alpha1/`: `PreviewEnvironment`, `ServiceProfile`, `KladosPolicy`, and `KladosClusterPolicy` CRD Go types.
- `cmd/manager/`: `klados-operator` controller manager binary (leader election, metrics, events, policy flags, and pod-default flags).
- `cmd/proxy/`: `klados-proxy` share-ingress reverse proxy and idle scale-to-zero wake-up server.
- `cmd/klados/`: `klados` CLI binary.
- `internal/controller/`: Reconciler, `ServiceProfile` expansion, `KladosPolicy` evaluator, `Deployment`, `StatefulSet`, `NetworkPolicy`, volume, and `ConfigMap` cloning, stateful hooks, Gateway and GAMMA routing, TTL, and idle sleep.
- `internal/postgres/`: `ephemeral-schema`, `pg18-reflink`, `snapshot-clone`, and `shared` PostgreSQL provisioners.
- `internal/redis/`: Password-protected, `NetworkPolicy`-isolated ephemeral Redis provisioner and authenticated or TLS-enabled shared Redis lease allocator.
- `internal/proxy/`: Reverse proxy handler, W3C `baggage` injection, and wake-on-request logic.
- `charts/klados/`: Helm chart (CRDs, operator, RBAC, optional `klados-proxy`, and optional CEL `ValidatingAdmissionPolicy`).
- `config/`: CRDs, RBAC, manager `Deployment`, and CEL `ValidatingAdmissionPolicy`.
- `deploy/`: Local `kind` demo, end-to-end test suite (`deploy/kind/e2e-test.sh`), and GitLab CI template.

## Development and testing

Run static analysis, unit tests, and binary builds:

```bash
make vet
make test
make build
```

## License

Apache License 2.0. For details, see [LICENSE](LICENSE).
