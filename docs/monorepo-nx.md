# Nx monorepo integration

Use Nx's project dependency graph (`nx show projects --affected`) to automatically build and swap only the deployable apps impacted by a pull request or merge request—including apps that depend on changed shared libraries.

---

## Detecting affected Nx apps

Query Nx with `--json` and parse with `jq` so affected app discovery stays consistent across Nx versions:

```bash
git fetch origin "${TARGET_BRANCH}" --depth=50
AFFECTED=$(npx --yes nx show projects --affected --type=app \
  --base="origin/${TARGET_BRANCH}" --json | jq -r '.[]' | tr '\n' ' ' | xargs)
echo "Affected Nx apps: ${AFFECTED:-<none>}"
```

---

## GitLab CI drop-in template

Klados ships a ready-to-use GitLab CI template for Nx monorepos at [deploy/gitlab/.gitlab-ci.preview.yml](../deploy/gitlab/.gitlab-ci.preview.yml). Include it in your monorepo's `.gitlab-ci.yml` and override variables to match your cluster:

```yaml
include:
  - local: 'deploy/gitlab/.gitlab-ci.preview.yml'

variables:
  PREVIEW_NAMESPACE: "staging"
  BASE_DOMAIN: "staging.example.com"
  PG_CLUSTER: "staging-pg"
  PG_MODE: "pg18-reflink"              # or "ephemeral-schema" / "snapshot-clone"
  PG_TEMPLATE_DB: "staging_template"
  REDIS_MODE: "ephemeral"
  PREVIEW_TTL: "24h"
  APP_DEPLOYMENTS_MAP: |
    {
      "backend": [{"deployment": "api-server", "route": "staging-gateway-route"}],
      "monitoring": [
        {"deployment": "monitoring-api", "route": "staging-gateway-route"},
        {"deployment": "monitoring-worker"}
      ]
    }
```

How the template works:

1. `build_affected_apps` runs `npx --yes nx show projects --affected --type=app --json | jq -r '.[]'`, builds and pushes only affected images to `$CI_REGISTRY_IMAGE`, and passes `AFFECTED_APPS` via a `dotenv` artifact.
2. `deploy_preview` runs in `ghcr.io/spichen/klados-cli:latest`, expands each affected app via `APP_DEPLOYMENTS_MAP` (or cluster-side `ServiceProfile` CRDs), executes `klados up --wait --json`, and exports `PREVIEW_URL` in `deploy.env`.
3. `stop_preview` runs automatically via `on_stop` and `auto_stop_in: 24 hours` with `allow_failure: true` and `GIT_STRATEGY: none`.

---

## GitHub Actions with Nx

```yaml
- uses: actions/checkout@v4
  with:
    fetch-depth: 0

- uses: actions/setup-node@v4
  with:
    node-version: 22

- name: Build affected Nx apps and assemble --swap flags
  id: nx
  run: |
    AFFECTED=$(npx --yes nx show projects --affected --type=app \
      --base="origin/${{ github.base_ref }}" --json | jq -r '.[]' | tr '\n' ' ' | xargs)
    SWAPS=""
    TAG="pr-${{ github.event.pull_request.number }}-${{ github.sha }}"
    for app in $AFFECTED; do
      IMG="ghcr.io/${{ github.repository }}/${app}:${TAG}"
      docker build -f "apps/${app}/Dockerfile" -t "${IMG}" .
      docker push "${IMG}"
      SWAPS="${SWAPS} --swap ${app}=${IMG}"
    done
    echo "swaps=${SWAPS}" >> "$GITHUB_OUTPUT"

- name: Deploy affected preview
  if: steps.nx.outputs.swaps != ''
  run: |
    # shellcheck disable=SC2086
    klados up "pr-${{ github.event.pull_request.number }}" \
      --namespace "${PREVIEW_NAMESPACE}" \
      ${{ steps.nx.outputs.swaps }} \
      --routing-mode proxy \
      --proxy-domain "${PROXY_DOMAIN}" \
      --baggage --random-header \
      --pg-cluster "${PG_CLUSTER}" --pg-mode ephemeral-schema \
      --redis-mode ephemeral --idle-sleep-after 30m \
      --wait --json
```

---

## `APP_DEPLOYMENTS_MAP` vs `ServiceProfile`

If you define cluster-side `ServiceProfile` CRDs named after your Nx projects (for example, `ServiceProfile/backend` and `ServiceProfile/monitoring`), CI only needs to pass `--swap <app>=<image>` and doesn't need to maintain `APP_DEPLOYMENTS_MAP` JSON in CI variables.
