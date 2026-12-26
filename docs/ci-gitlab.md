# GitLab CI integration

Deploy isolated preview environments on every GitLab Merge Request with GitLab Dynamic Environments (`dotenv` `PREVIEW_URL`) and automatic `on_stop` and `auto_stop_in` teardown.

> Deploying from a monorepo or Nx workspace? See the dedicated [Monorepo guide](monorepo.md) and [Nx guide](monorepo-nx.md).

---

## Prerequisites & CI/CD variables

Configure the following in **Settings → CI/CD → Variables** (mark `PREVIEW_KUBECONFIG` as **Masked**):

| Variable | Required | Description |
| --- | --- | --- |
| `PREVIEW_KUBECONFIG` | Yes | Base64-encoded kubeconfig bound to the least-privilege `klados-agent` Role (see [config/rbac/rbac.yaml](../config/rbac/rbac.yaml)). |
| `PROXY_DOMAIN` / `BASE_DOMAIN` | Yes | Wildcard domain for `klados-proxy` (`preview.example.com`) or Gateway API subdomain routes (`staging.example.com`). |
| `PG_CLUSTER` | Optional | CloudNativePG `Cluster` name in `PREVIEW_NAMESPACE` (for example, `staging-pg`). |

---

## Complete merge request pipeline

Add these three jobs to `.gitlab-ci.yml`:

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

---

## Helm chart & manifest diffs

If merge requests also modify Helm charts or Kubernetes manifests (probes, args, sidecars, ConfigMaps, Service ports, HTTPRoutes, or brand-new services), pass `--helm-chart ./charts/app --helm-base-ref "origin/${CI_MERGE_REQUEST_TARGET_BRANCH_NAME}"` (or `--base-manifests` / `--manifests`) to `klados up`. See the dedicated [Helm chart & manifest diff guide](helm-and-manifests.md).

---

## Dynamic Environments & teardown notes

- **`dotenv` `PREVIEW_URL`:** Exporting `PREVIEW_URL` in `artifacts.reports.dotenv: deploy.env` populates `environment.url` dynamically and adds a **View app** button directly on the Merge Request.
- **`allow_failure: true` on `stop_preview`:** Keeps manual stop jobs from blocking MR pipelines while still enabling manual stop and automatic teardown on merge.
- **`GIT_STRATEGY: none`:** Ensures `stop_preview` succeeds even after the MR's source branch is deleted on merge.
