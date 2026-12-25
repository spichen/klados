# CRD, CLI & GitLab CI Reference

## `PreviewEnvironment` CRD (`klados.dev/v1alpha1`, shortName: `prev`)

```yaml
apiVersion: klados.dev/v1alpha1
kind: PreviewEnvironment
metadata:
  name: mr-42
  namespace: staging
spec:
  baseNamespace: staging
  services:
    - targetService: api-service
      image: registry.gitlab.com/org/monorepo/api-service:mr-42-a1b2c3d
      httpRouteRef: api-service-route          # North-south Gateway HTTPRoute
    - targetService: billing-service
      image: registry.gitlab.com/org/monorepo/billing-service:mr-42-a1b2c3d
      meshRouting: true                        # East-west GAMMA HTTPRoute (parentRef: Service/billing-service)
    - targetService: worker-service
      image: registry.gitlab.com/org/monorepo/worker-service:mr-42-a1b2c3d
      # No HTTP routing; connects to shared preview Postgres + ephemeral Redis
  routing:
    mode: both                                 # header | subdomain | both
    headerName: x-preview-id                   # default: x-preview-id
    baseDomain: staging.example.com
  postgres:
    mode: pg18-reflink                         # pg18-reflink | snapshot-clone | shared
    clusterRef: staging-pg
    templateDatabase: staging_template         # for pg18-reflink
    autoLatestSnapshot: false                  # for snapshot-clone
    envVarName: DATABASE_URL
  redis:
    mode: ephemeral                            # ephemeral | logical-db
    image: redis:7-alpine                      # for ephemeral
    envVarName: REDIS_URL
  ttl: 24h
```

Single-service shorthand (`spec.targetService`, `spec.image`, `spec.routing.httpRouteRef`) remains fully backwards-compatible when `spec.services` is omitted.

---

## `klados` CLI Reference

### `klados up <name>`
Creates or updates a `PreviewEnvironment` and optionally blocks until `Ready`.

```bash
# Multi-service preview with north-south ingress, GAMMA mesh, worker, CNPG reflink & ephemeral Redis
klados up mr-42 \
  --namespace staging \
  --swap api-service=registry.gitlab.com/org/api-service:mr-42,route=api-service-route \
  --swap billing-service=registry.gitlab.com/org/billing-service:mr-42,mesh=true \
  --swap worker-service=registry.gitlab.com/org/worker-service:mr-42 \
  --base-domain staging.example.com \
  --pg-cluster staging-pg \
  --pg-mode pg18-reflink \
  --pg-template-db staging_template \
  --redis-mode ephemeral \
  --ttl 24h \
  --wait \
  --json
```

**`--swap` syntax:**
`<service>=<image>[,route=<httpRouteRef>][,mesh[=true|false]][,container=<containerName>][,subdomain=<prefix>]`

**Key flags:**
- `--pg-mode`: `pg18-reflink`, `snapshot-clone`, or `shared`
- `--pg-auto-snapshot`: auto-discover latest ready CNPG `VolumeSnapshot` in `snapshot-clone` mode
- `--pg-template-db`: template database for `pg18-reflink` (recommended: `staging_template`)
- `--redis-mode`: `ephemeral` (dedicated pod) or `logical-db` (shared Redis lease)
- `--redis-image`: custom Redis image for ephemeral mode (default `redis:7-alpine`)
- `--wait --json`: wait until `Ready` and emit machine-readable JSON for CI and AI coding agents

### Other Commands
```bash
klados status mr-42 -n staging --json
klados list -n staging
klados logs mr-42 -n staging -s billing-service --tail 100 -f
klados down mr-42 -n staging --wait
```

---

## GitLab CI + Nx Monorepo Integration

A ready-to-use GitLab CI pipeline template is provided at [deploy/gitlab/.gitlab-ci.preview.yml](../deploy/gitlab/.gitlab-ci.preview.yml).

1. Runs `nx show projects --affected --type=app` against the MR target branch.
2. Builds and pushes container images **only for affected apps**.
3. Maps each affected app to north-south ingress (`INGRESS_APPS` → `route=<app>-route`), background workers (`WORKER_APPS` → no route), or internal services (`mesh=true` → GAMMA mesh `HTTPRoute`).
4. Deploys all changed apps into **one `PreviewEnvironment` CR** wired to GitLab Environments (`environment.url: $PREVIEW_URL`, `on_stop: stop_preview`, `auto_stop_in: 24 hours`).
5. Tears down workloads, routes, Postgres branch, and ephemeral Redis automatically when the MR is merged or closed.
