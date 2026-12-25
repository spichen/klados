# Monorepo previews

Klados is built for multi-service monorepos: detect which apps a pull request actually changed, build only those images, and swap them together inside a single preview environment while untouched services stay shared on baseline.

- **[Nx monorepo guide](monorepo-nx.md)** — Detect affected apps with `nx show projects --affected`, map Nx projects to Deployments, and use the drop-in GitLab CI template or GitHub Actions.

---

## How monorepo previews work

1. **Detect changed apps:** Use your monorepo tool's dependency graph (such as Nx `--affected`) or CI path filters (such as `dorny/paths-filter`) to find which deployable apps are impacted by the PR or MR.
2. **Build only changed images:** Build and push Docker images only for those affected services, tagged with the PR/MR identifier and commit SHA.
3. **Pass repeatable `--swap` flags:** Run one `klados up` command passing `--swap <app>=<image>` for every affected service. All swapped services share the preview's PostgreSQL branch, ephemeral Redis, and routing context.
4. **Leave everything else on baseline:** Unchanged services are never cloned or rebuilt.

---

## Mapping monorepo apps to Kubernetes workloads

- **Cluster-side `ServiceProfile` CRDs (recommended):** Define each logical app once as a `ServiceProfile` in the baseline namespace (expanding one app to one or more Deployments/StatefulSets with routes, mesh flags, volume overrides, and DB bindings). CI only passes `--swap <profile>=<image>`.
- **CI-side mapping:** Keep a JSON map (such as `APP_DEPLOYMENTS_MAP`) or explicit path-filter rules in CI that emit `--swap <deployment>=<image>[,route=...][,mesh=true]`.

---

## Tool-agnostic path filtering (GitHub Actions)

```yaml
- name: Detect changed services
  uses: dorny/paths-filter@v3
  id: changes
  with:
    filters: |
      api:
        - 'services/api/**'
        - 'packages/shared/**'
      billing:
        - 'services/billing/**'
      web:
        - 'apps/web/**'

- name: Build changed images and assemble --swap flags
  id: build
  run: |
    SWAPS=""
    TAG="pr-${{ github.event.pull_request.number }}-${{ github.sha }}"
    if [ "${{ steps.changes.outputs.api }}" = "true" ]; then
      IMG="ghcr.io/${{ github.repository }}/api:${TAG}"
      docker build -f services/api/Dockerfile -t "${IMG}" .
      docker push "${IMG}"
      SWAPS="${SWAPS} --swap api-service=${IMG}"
    fi
    if [ "${{ steps.changes.outputs.billing }}" = "true" ]; then
      IMG="ghcr.io/${{ github.repository }}/billing:${TAG}"
      docker build -f services/billing/Dockerfile -t "${IMG}" .
      docker push "${IMG}"
      SWAPS="${SWAPS} --swap billing-service=${IMG},mesh=true"
    fi
    if [ "${{ steps.changes.outputs.web }}" = "true" ]; then
      IMG="ghcr.io/${{ github.repository }}/web:${TAG}"
      docker build -f apps/web/Dockerfile -t "${IMG}" .
      docker push "${IMG}"
      SWAPS="${SWAPS} --swap web-app=${IMG}"
    fi
    echo "swaps=${SWAPS}" >> "$GITHUB_OUTPUT"
```
