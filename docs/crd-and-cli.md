# CRDs, CLI & GitLab CI Reference

## 1. `PreviewEnvironment` CRD (`klados.io/v1alpha1`, shortName: `prev`)

```yaml
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: mr-42
  namespace: staging
spec:
  baseNamespace: staging
  services:
    - targetService: core                                    # Auto-resolves ServiceProfile/core if present
      image: registry.gitlab.com/org/core:mr-42-a1b2c3d
    - targetService: agent-trace-collector
      workloadKind: StatefulSet                              # Auto-detected if omitted
      image: registry.gitlab.com/org/collector:mr-42-a1b2c3d
      meshRouting: true
    - targetService: agent-context-worker                    # Baseline Service is optional for workers
      image: registry.gitlab.com/org/worker:mr-42-a1b2c3d
  routing:
    mode: proxy                                              # header | subdomain | both | proxy
    useBaggage: true                                         # Match & propagate W3C baggage (for OTel + Cilium GAMMA)
    baggageKey: klados-preview                               # default: klados-preview
    randomHeaderValue: true                                  # Unguessable random token persisted on the CR
    proxyBaseDomain: preview.staging.example.com             # Served by klados-proxy -> forwards through real staging Gateway
  postgres:
    mode: ephemeral-schema                                   # ephemeral-schema | pg18-reflink | snapshot-clone | shared
    copyMode: schema                                         # empty | schema | data (for ephemeral-schema)
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core
        services: ["oi-apps-core"]
        envVarName: DATABASE_URL
        splitEnv:
          hostEnv: DB_HOST
          portEnv: DB_PORT
          userEnv: DB_USER
          passwordEnv: DB_PASSWORD
          databaseEnv: DB_NAME
  redis:
    mode: ephemeral                                          # ephemeral (default) | logical-db
    auth: true                                               # default true: per-preview password
    networkPolicy: true                                      # default true: isolate to this preview's pods
    envVarName: REDIS_URL
    envVarNames: ["TENANT_PURGE_REDIS_URL"]
  idleSleepAfter: 30m                                        # Scale workloads to 0 when idle; woken by klados-proxy
  ttl: 24h                                                   # Measured from latest deploy, renewal, or proxy activity
```

Single-service shorthand (`spec.targetService`, `spec.image`, `spec.routing.httpRouteRef`) remains fully backwards-compatible when `spec.services` is omitted.

---

## 2. `ServiceProfile` CRD (`klados.io/v1alpha1`, shortName: `sp`)

Platform engineers define how each logical app is safely isolated **once** in the staging namespace. When a `PreviewEnvironment` references `targetService: core` (or `profileRef: core`), Klados automatically expands it into the real Kubernetes workload(s) and enforces locked isolation rules, DB/Redis configs, and hooks:

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: core
  namespace: staging
spec:
  cloneable: true                                            # Set false (e.g. for iam) to block cloning
  lockOverrides: true                                        # Callers cannot weaken volume/ConfigMap/env/hook rules
  allowedImageRegistries:
    - registry.gitlab.com/org/
  workloads:
    - targetService: oi-apps-core                            # Supports 1-to-many (e.g. 5 monitoring Deployments)
      httpRouteRef: staging-gateway-route
      meshRouting: true
      envOverrides:
        - name: SUBSTRATE_ATESPACE
          value: "preview-$(PREVIEW_ID)"
        - name: DISABLE_GLOBAL_SWEEP
          value: "true"
      volumeOverrides:
        - name: agentic-session
          mode: ephemeralPVC                                 # emptyDir | ephemeralPVC | subPath | configMap | secret | replace
          pvc:
            size: 5Gi
      configMapOverrides:
        - name: substrate-setup
          data:
            setup.yaml: |
              core_url: http://{{.WorkloadName}}.{{.BaseNamespace}}.svc:8080
  redis:
    mode: ephemeral
    envVarNames: ["TENANT_PURGE_REDIS_URL"]
  hooks:
    preProvision:
      - name: substrate-init
        image: registry.gitlab.com/org/substrate-cli:latest
        command: ["/bin/sh", "-c"]
        # Write dynamic KEY=VALUE or JSON outputs to $KLADOS_OUTPUT_FILE (injected into preview pods & postTeardown!)
        args: ["substrate init --atespace preview-$PREVIEW_ID > $KLADOS_OUTPUT_FILE"]
        serviceAccountName: core-preview-hooks
    postTeardown:
      - name: substrate-cleanup
        image: registry.gitlab.com/org/substrate-cli:latest
        command: ["/bin/sh", "-c"]
        args: ["substrate cleanup --atespace preview-$PREVIEW_ID"]
        serviceAccountName: core-preview-hooks
        continueOnFailure: true
```

---

## 3. `KladosPolicy` & `KladosClusterPolicy` CRDs (`kpol` / `kcpol`)

Declarative governance CRDs enforced with **most-restrictive-wins** semantics alongside the native Kubernetes CEL `ValidatingAdmissionPolicy` (`config/policy/validating-admission-policy.yaml`):

```yaml
apiVersion: klados.io/v1alpha1
kind: KladosPolicy
metadata:
  name: staging-guardrails
  namespace: staging
spec:
  requireServiceProfile: true                                # Only services with a platform-owned ServiceProfile allowed
  blockCustomHooks: true                                     # Allow profile hooks only; reject caller-supplied hooks
  blockCustomVolumeOverrides: true                           # Allow profile volume overrides only
  allowedImageRegistries:
    - registry.gitlab.com/org/
  deniedServices:
    - iam
  allowedPostgresModes:
    - ephemeral-schema
    - pg18-reflink
  maxPreviewsPerNamespace: 10
  maxTtl: 72h
```

---

## 4. `klados` CLI Reference

### `klados up <name>`
Creates or updates a `PreviewEnvironment` (waiting for any terminating preview of the same name to finish deleting first), and when `--wait` is set waits until `status.observedGeneration >= generation` before reporting `Ready` or `Failed`.

**`--swap` syntax:**
`<service>=<image>[,route=<httpRouteRef>][,mesh[=true|false]][,container=<containerName>][,subdomain=<prefix>][,kind=Deployment|StatefulSet][,svc=<serviceName>][,profile=<serviceProfile>]`

**Key flags:**
- `--routing-mode`: `header`, `subdomain`, `both`, or `proxy`
- `--baggage` / `--baggage-key`: match and propagate via W3C `baggage` header (`klados-preview=<token>`)
- `--random-header`: generate a persistent unguessable header/baggage token
- `--proxy-domain`: wildcard domain handled by `klados-proxy` in `proxy` mode
- `--unified-subdomain` / `--subdomain-prefix`: share one preview origin across services in `subdomain`/`both` mode
- `--rewrite-service-urls`: rewrite plain env vars targeting swapped baseline services (mesh-free alternative)
- `--pg-mode`: `ephemeral-schema`, `pg18-reflink`, `snapshot-clone`, or `shared`
- `--pg-copy-mode`: `empty`, `schema`, or `data` (for `ephemeral-schema`)
- `--pg-auto-snapshot`: auto-discover latest ready CNPG `VolumeSnapshot` in `snapshot-clone` mode
- `--redis-mode`: `ephemeral` (default) or `logical-db`
- `--redis-env-extra`: repeatable extra Redis env var names (e.g. `TENANT_PURGE_REDIS_URL`)
- `--env KEY=VALUE` / `--unset-env KEY`: set or remove environment variables
- `--idle-sleep-after`: scale workloads to `0` after idle duration (e.g. `30m`)
- `--wait --json`: wait for current generation `Ready` and emit machine-readable JSON

### Other Commands
```bash
klados status mr-42 -n staging --json
klados renew mr-42 -n staging --ttl 24h          # Extend TTL or wake a sleeping preview
klados list -n staging
klados logs mr-42 -n staging -s core --tail 100  # Newest Running pod; also --all, --previous, -c <container>
klados down mr-42 -n staging --wait
```

---

## 5. GitLab CI + Nx Monorepo Integration

See [deploy/gitlab/.gitlab-ci.preview.yml](../deploy/gitlab/.gitlab-ci.preview.yml):
1. Runs `npx --yes nx show projects --affected --type=app --json | jq -r '.[]'` reliably across Nx versions.
2. Uses the published `ghcr.io/spichen/klados-cli:latest` image (`klados` + `jq`) in `deploy_preview` and `stop_preview`.
3. Supports `APP_DEPLOYMENTS_MAP` JSON for 1-to-many Nx app → Deployment mappings (or simpler, delegate mapping to cluster-side `ServiceProfile` CRs).
4. Marks manual `stop_preview` with `allow_failure: true` so MR pipelines never block on it.
