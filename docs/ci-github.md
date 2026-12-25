# GitHub Actions integration

Deploy isolated Klados preview environments on every pull request with GitHub Actions, GitHub Container Registry (GHCR), GitHub Environments, sticky PR comments, and automatic teardown when a PR closes or merges.

---

## Prerequisites & repository secrets

1. **Create a least-privilege CI kubeconfig:** Bind a `ServiceAccount` in your staging namespace to the `klados-agent` `Role` (see [config/rbac/rbac.yaml](../config/rbac/rbac.yaml)) and save the base64-encoded kubeconfig as the repository secret `PREVIEW_KUBECONFIG` (or authenticate via AWS/GCP/Azure OIDC).
2. **Enforce policy guardrails:** Apply a `KladosPolicy` in the target namespace with `allowedImageRegistries: ["ghcr.io/<your-org>/"]`, `blockCustomHooks: true`, `maxPreviewsPerNamespace`, and `maxTtl`.
3. **Grant `GITHUB_TOKEN` permissions:** Your workflow needs `contents: read`, `packages: write`, and `pull-requests: write`.

---

## Complete pull request workflow

Save as `.github/workflows/preview.yml`:

```yaml
name: Preview Environment

on:
  pull_request:
    types: [opened, synchronize, reopened, closed]

concurrency:
  group: preview-pr-${{ github.event.pull_request.number }}
  cancel-in-progress: true

env:
  PREVIEW_NAMESPACE: staging
  TARGET_SERVICE: api-service
  PROXY_DOMAIN: preview.example.com
  PG_CLUSTER: staging-pg

jobs:
  deploy-preview:
    if: github.event.action != 'closed'
    runs-on: ubuntu-latest
    permissions:
      contents: read
      packages: write
      pull-requests: write
    environment:
      name: preview/pr-${{ github.event.pull_request.number }}
      url: ${{ steps.preview.outputs.url }}
    steps:
      - uses: actions/checkout@v4

      - name: Log in to GHCR
        uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Build and push preview image
        uses: docker/build-push-action@v6
        with:
          context: .
          push: true
          tags: ghcr.io/${{ github.repository }}:pr-${{ github.event.pull_request.number }}-${{ github.sha }}

      - name: Install klados CLI
        run: curl -fsSL https://klados.io/install.sh | sh

      - name: Configure kubeconfig
        run: |
          mkdir -p ~/.kube
          echo "${{ secrets.PREVIEW_KUBECONFIG }}" | base64 -d > ~/.kube/config
          chmod 600 ~/.kube/config

      - name: Deploy preview and wait until Ready
        id: preview
        run: |
          IMAGE="ghcr.io/${{ github.repository }}:pr-${{ github.event.pull_request.number }}-${{ github.sha }}"
          OUT=$(klados up "pr-${{ github.event.pull_request.number }}" \
            --namespace "${PREVIEW_NAMESPACE}" \
            --swap "${TARGET_SERVICE}=${IMAGE}" \
            --routing-mode proxy \
            --proxy-domain "${PROXY_DOMAIN}" \
            --baggage \
            --random-header \
            --pg-cluster "${PG_CLUSTER}" \
            --pg-mode ephemeral-schema \
            --pg-copy-mode schema \
            --redis-mode ephemeral \
            --idle-sleep-after 30m \
            --ttl 24h \
            --wait \
            --json)
          echo "${OUT}"
          {
            echo "url=$(echo "${OUT}" | jq -r '.previewUrl')"
            echo "header=$(echo "${OUT}" | jq -r '.routingHeader')"
            echo "pg=$(echo "${OUT}" | jq -r '.postgresDatabase // "-"')"
            echo "redis=$(echo "${OUT}" | jq -r '.redisService // .redisDbIndex // "-"')"
            echo "expires=$(echo "${OUT}" | jq -r '.expiresAt // "-"')"
          } >> "$GITHUB_OUTPUT"

      - name: Post or update sticky PR comment
        uses: actions/github-script@v7
        with:
          script: |
            const marker = '<!-- klados-preview -->';
            const body = [
              marker,
              `### Preview environment ready (\`pr-${context.issue.number}\`)`,
              '',
              `| Resource | Value |`,
              `| --- | --- |`,
              `| **URL** | ${{ steps.preview.outputs.url }} |`,
              `| **Routing header** | \`${{ steps.preview.outputs.header }}\` |`,
              `| **PostgreSQL** | \`${{ steps.preview.outputs.pg }}\` |`,
              `| **Redis** | \`${{ steps.preview.outputs.redis }}\` |`,
              `| **Expires** | \`${{ steps.preview.outputs.expires }}\` |`,
            ].join('\n');

            const { data: comments } = await github.rest.issues.listComments({
              owner: context.repo.owner,
              repo: context.repo.repo,
              issue_number: context.issue.number,
            });
            const existing = comments.find((c) => c.body && c.body.includes(marker));
            if (existing) {
              await github.rest.issues.updateComment({
                owner: context.repo.owner,
                repo: context.repo.repo,
                comment_id: existing.id,
                body,
              });
            } else {
              await github.rest.issues.createComment({
                owner: context.repo.owner,
                repo: context.repo.repo,
                issue_number: context.issue.number,
                body,
              });
            }

  teardown-preview:
    if: github.event.action == 'closed'
    runs-on: ubuntu-latest
    steps:
      - name: Install klados CLI
        run: curl -fsSL https://klados.io/install.sh | sh

      - name: Configure kubeconfig
        run: |
          mkdir -p ~/.kube
          echo "${{ secrets.PREVIEW_KUBECONFIG }}" | base64 -d > ~/.kube/config
          chmod 600 ~/.kube/config

      - name: Tear down preview environment
        run: |
          klados down "pr-${{ github.event.pull_request.number }}" \
            --namespace "${PREVIEW_NAMESPACE}" \
            --wait
```

---

## Multi-service & monorepo swaps

Use path filtering (such as `dorny/paths-filter@v3`) or Nx affected detection to build only changed services and pass repeatable `--swap` flags to a single `klados up` call:

```yaml
- name: Detect changed services
  uses: dorny/paths-filter@v3
  id: changes
  with:
    filters: |
      api:
        - 'services/api/**'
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

---

## Container image & security notes

- **Container image alternative:** Jobs that only run `klados` (such as `teardown-preview`) can use `container: ghcr.io/spichen/klados-cli:latest`, which bundles `klados`, `jq`, and `curl`.
- **Fork pull requests:** Keep previews on `pull_request` (not `pull_request_target`) so repository secrets are never exposed to untrusted fork code.
