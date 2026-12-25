# `preview-op` — Ephemeral Preview Environment Operator

Open-source Kubernetes Operator (`preview-op`) and developer/agent CLI (`previewctl`) for fast partial-service preview environments with **Gateway API** (`HTTPRoute`), **CloudNativePG** Postgres branching (`pg18-reflink` and `snapshot-clone`), and **Redis** logical DB isolation.

## Why `preview-op`?

- **Swap only the changed service(s):** Reuses all unchanged baseline staging workloads instead of duplicating namespaces or control planes.
- **Cheap Postgres isolation:** Branches staging Postgres via `pg18-reflink` (`CREATE DATABASE ... STRATEGY = FILE_COPY` on PG 18+) or `snapshot-clone` (ephemeral 1-instance CNPG `Cluster` from CSI `VolumeSnapshot`).
- **Safe Redis isolation:** Allocates a dedicated logical DB index (`1..maxDbIndex`, reserving `0` for baseline) with optimistic locking on `ConfigMap/preview-op-redis-leases`, and executes `SELECT <idx>` + `FLUSHDB` on teardown.
- **Built for AI coding agents:** `previewctl up --wait --json` deploys, waits until `Ready`, and returns the preview URL, routing header, ready-to-run `curl` command, and DB/Redis status in one call.

## Quickstart (Local `kind` Cluster)

```bash
# Build operator and CLI binaries
make build

# Spin up local kind cluster with Gateway API CRDs, demo staging app, Redis, and preview-op
make kind-up

# Deploy a preview environment and get structured JSON output
./bin/previewctl up pr-42 \
  --namespace staging \
  --service api-service \
  --image hashicorp/http-echo:0.2.3 \
  --http-route api-service-route \
  --base-domain staging.local \
  --redis-service staging-redis \
  --wait \
  --json
```

Example JSON output returned to coding agents:

```json
{
  "name": "pr-42",
  "namespace": "staging",
  "targetService": "api-service",
  "image": "ghcr.io/org/api-service:pr-42",
  "phase": "Ready",
  "previewUrl": "https://pr-42.staging.example.com",
  "routingHeader": "x-preview-id: pr-42",
  "curlExample": "curl -H 'x-preview-id: pr-42' https://pr-42.staging.example.com",
  "postgresDatabase": "prev_pr_42",
  "redisDbIndex": 1,
  "expiresAt": "2026-12-26T12:00:00Z"
}
```

## CLI Commands (`previewctl`)

```bash
# Single-service preview
previewctl up pr-42 -n staging -s api-service -i ghcr.io/org/api-service:pr-42 \
  --http-route api-service-route --base-domain staging.example.com \
  --pg-cluster staging-pg --redis-service staging-redis --wait --json

# Multi-service preview (e.g. Nx monorepo MR touching 2+ apps sharing 1 Postgres branch & 1 Redis DB)
previewctl up mr-42 -n staging \
  --swap api-service=registry.gitlab.com/org/api-service:mr-42-abc123,route=api-service-route \
  --swap web-app=registry.gitlab.com/org/web-app:mr-42-abc123,route=web-app-route \
  --base-domain staging.example.com \
  --pg-cluster staging-pg --redis-service staging-redis --wait --json

# Check preview status & endpoints
previewctl status pr-42 -n staging --json

# List active previews
previewctl list -n staging

# Stream or fetch preview pod logs (use -s for multi-service previews)
previewctl logs mr-42 -n staging -s api-service --tail 100

# Tear down preview (removes HTTPRoute rules, drops PG DB / ephemeral CNPG cluster, flushes Redis DB)
previewctl down mr-42 -n staging --wait
```

## GitLab CI + Nx Monorepo Integration

See [deploy/gitlab/.gitlab-ci.preview.yml](deploy/gitlab/.gitlab-ci.preview.yml) for a ready-to-use GitLab CI template that uses `nx show projects --affected`, builds only changed apps, deploys them into a single `PreviewEnvironment` via `--swap`, exposes the live preview URL in GitLab Environments (`environment.url`), and automatically tears down on MR merge/close (`on_stop`).

## Project Layout

- `api/v1alpha1/` — `PreviewEnvironment` CRD Go types (`preview.dev/v1alpha1`, shortName `prev`)
- `cmd/manager/` — `preview-op` Kubernetes controller manager binary
- `cmd/previewctl/` — `previewctl` CLI binary
- `internal/controller/` — Reconciler, Deployment/Service cloning, Gateway API `HTTPRoute` patching, TTL reaper
- `internal/postgres/` — `pg18-reflink`, `snapshot-clone`, and `shared` Postgres provisioners
- `internal/redis/` — Optimistic-locking ConfigMap lease allocator and direct TCP RESP `FLUSHDB` client
- `config/` — CRD YAML, least-privilege RBAC (operator + agent roles), manager Deployment, and sample CR
- `deploy/kind/` — Local `kind` cluster bootstrap script and demo staging manifests
- `.github/workflows/` — CI and PR preview lifecycle GitHub Actions workflows

## Development & Testing

```bash
make vet
make test
make build
```
