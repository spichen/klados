# GitLab CI integration

Integrate Klados with GitLab Merge Request pipelines and Dynamic Environments—using either the drop-in Nx monorepo template or a standalone single-service pipeline, with automatic `on_stop` and `auto_stop_in` teardown.

---

## Prerequisites & CI/CD variables

Configure the following in **Settings → CI/CD → Variables** (mark `PREVIEW_KUBECONFIG` as **Masked**):

| Variable | Required | Description |
| --- | --- | --- |
| `PREVIEW_KUBECONFIG` | Yes | Base64-encoded kubeconfig bound to the least-privilege `klados-agent` Role (see [config/rbac/rbac.yaml](../config/rbac/rbac.yaml)). |
| `BASE_DOMAIN` / `PROXY_DOMAIN` | Yes | Wildcard domain for Gateway API subdomain routes (`staging.example.com`) or `klados-proxy` (`preview.example.com`). |
| `PG_CLUSTER` | Optional | CloudNativePG `Cluster` name in `PREVIEW_NAMESPACE` (for example, `staging-pg`). |
| `APP_DEPLOYMENTS_MAP` | Optional | JSON map translating Nx project names to one or more Kubernetes Deployments, routes, and mesh flags. |

---

## Option 1: Drop-in Nx monorepo template

Klados provides a ready-to-use GitLab CI template at [deploy/gitlab/.gitlab-ci.preview.yml](../deploy/gitlab/.gitlab-ci.preview.yml):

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
      "core": [{"deployment": "oi-apps-core", "route": "staging-gateway-route"}],
      "monitoring": [
        {"deployment": "monitoring-api", "route": "staging-gateway-route"},
        {"deployment": "monitoring-worker"}
      ]
    }
```

How the template works:

1. `build_affected_apps` runs `npx --yes nx show projects --affected --type=app --json | jq -r '.[]'`, builds and pushes only affected images to `$CI_REGISTRY_IMAGE`, and passes `AFFECTED_APPS` via a `dotenv` artifact.
2. `deploy_preview` runs in `ghcr.io/spichen/klados-cli:latest`, expands each affected app via `APP_DEPLOYMENTS_MAP` (or cluster-side `ServiceProfile` CRDs), executes `klados up --wait --json`, and exports `PREVIEW_URL` in `deploy.env`.
3. `stop_preview` runs automatically via `on_stop` and `auto_stop_in: 24 hours` with `allow_failure: true` (so MR pipelines don't block) and `GIT_STRATEGY: none` (so teardown succeeds after source branch deletion).

---

## Option 2: Standalone pipeline (single service / non-Nx)

```yaml
stages:
  - build
  - preview

variables:
  KLADOS_CLI_IMAGE: "ghcr.io/spichen/klados-cli:latest"
  PREVIEW_NAME: "mr-${CI_MERGE_REQUEST_IID}"
  PREVIEW_NAMESPACE: "staging"
  TARGET_SERVICE: "api-service"
  PROXY_DOMAIN: "preview.example.com"
  PG_CLUSTER: "staging-pg"
  PREVIEW_IMAGE: "${CI_REGISTRY_IMAGE}:${PREVIEW_NAME}-${CI_COMMIT_SHORT_SHA}"

build_preview_image:
  stage: build
  image: docker:27
  services:
    - docker:27-dind
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
  before_script:
    - echo "$CI_REGISTRY_PASSWORD" | docker login "$CI_REGISTRY" -u "$CI_REGISTRY_USER" --password-stdin
  script:
    - docker build -t "$PREVIEW_IMAGE" .
    - docker push "$PREVIEW_IMAGE"

deploy_preview:
  stage: preview
  image: "${KLADOS_CLI_IMAGE}"
  needs: ["build_preview_image"]
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
  environment:
    name: preview/mr-$CI_MERGE_REQUEST_IID
    url: $PREVIEW_URL
    on_stop: stop_preview
    auto_stop_in: 24 hours
  before_script:
    - mkdir -p ~/.kube
    - echo "$PREVIEW_KUBECONFIG" | base64 -d > ~/.kube/config
    - chmod 600 ~/.kube/config
  script:
    - |
      OUT=$(klados up "${PREVIEW_NAME}" \
        --namespace "${PREVIEW_NAMESPACE}" \
        --swap "${TARGET_SERVICE}=${PREVIEW_IMAGE}" \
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
      echo "PREVIEW_URL=$(echo "${OUT}" | jq -r '.previewUrl')" > deploy.env
  artifacts:
    reports:
      dotenv: deploy.env

stop_preview:
  stage: preview
  image: "${KLADOS_CLI_IMAGE}"
  allow_failure: true
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
      when: manual
  variables:
    GIT_STRATEGY: none
  environment:
    name: preview/mr-$CI_MERGE_REQUEST_IID
    action: stop
  before_script:
    - mkdir -p ~/.kube
    - echo "$PREVIEW_KUBECONFIG" | base64 -d > ~/.kube/config
    - chmod 600 ~/.kube/config
  script:
    - klados down "${PREVIEW_NAME}" --namespace "${PREVIEW_NAMESPACE}" --wait
```
