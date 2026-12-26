# CRD and CLI reference

## `PreviewEnvironment` CRD (`klados.io/v1alpha1`, shortName: `prev`)

```yaml
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: pr-42
  namespace: app
spec:
  baseNamespace: app
  services:
    - targetService: api                                     # Auto-resolves ServiceProfile/api if present
      image: registry.example.com/org/api:pr-42-a1b2c3d      # Optional: omit to inherit baseline image
    - targetService: telemetry-collector
      workloadKind: StatefulSet                              # Auto-detected if omitted
      image: registry.example.com/org/collector:pr-42-a1b2c3d
      meshRouting: true
    - targetService: background-worker                       # Baseline Service is optional for workers
      image: registry.example.com/org/worker:pr-42-a1b2c3d
  routing:
    mode: proxy                                              # header, subdomain, both, or proxy
    useBaggage: true                                         # Match and propagate W3C baggage (for OTel and GAMMA)
    baggageKey: klados-preview                               # default: klados-preview
    randomHeaderValue: true                                  # Unguessable random token stored on the CR
    proxyBaseDomain: preview.example.com                     # Served by klados-proxy; forwards through the baseline Gateway
  postgres:
    mode: ephemeral-schema                                   # ephemeral-schema, pg18-reflink, snapshot-clone, or shared
    copyMode: schema                                         # empty, schema, or data (for ephemeral-schema)
    databases:
      - name: app
        clusterRef: main-pg
        templateDatabase: app
        services: ["api-service"]
        envVarName: DATABASE_URL
        splitEnv:
          hostEnv: DB_HOST
          portEnv: DB_PORT
          userEnv: DB_USER
          passwordEnv: DB_PASSWORD
          databaseEnv: DB_NAME
  redis:
    mode: ephemeral                                          # ephemeral (default) or logical-db
    auth: true                                               # default true: per-preview password
    networkPolicy: true                                      # default true: isolate to this preview's pods
    envVarName: REDIS_URL
    envVarNames: ["JOBS_REDIS_URL"]
  ephemeralServices:                                         # Reusable per-preview pods (OpenBao, Vault, MinIO, Kafka, MongoDB, ...)
    - name: openbao
      image: openbao/openbao:2
      port: 8200
      readinessPath: /v1/sys/health
      generatedSecrets: ["root_token"]
      allowedNamespaces: ["external-secrets"]
      injectEnv:
        VAULT_ADDR: "{{.ServiceURL}}"
        VAULT_TOKEN: "{{.GeneratedSecret.root_token}}"
  externalSecrets:                                           # Native ESO SecretStore & ExternalSecret branching
    autoDiscover: true
    store:
      sourceStoreRef: staging-vault
      sourceStoreKind: ClusterSecretStore
      vault:
        server: "{{.EphemeralService.openbao.URL}}"
        tokenSecretName: "{{.EphemeralService.openbao.AuthSecretName}}"
        tokenSecretKey: root_token
  secretOverrides:                                           # Clone baseline/ESO K8s Secrets with key overrides & pod rewiring
    - name: app-secrets
      data:
        DATABASE_URL: "{{.PostgresURL}}"
  idleSleepAfter: 30m                                        # Scale workloads to 0 when idle; woken by klados-proxy
  ttl: 24h                                                   # Measured from last update, renewal, or proxy activity
```

Single-service shorthand (`spec.targetService`, optional `spec.image`, and `spec.routing.httpRouteRef`) remains backward-compatible when `spec.services` is omitted. Omitting `image` (or passing `--swap <service>` without `=<image>`) clones the workload using its baseline container image.

---

## `ServiceProfile` CRD (`klados.io/v1alpha1`, shortName: `sp`)

Platform engineers define how each logical application is isolated once in the baseline namespace. When a `PreviewEnvironment` references `targetService: api` (or `profileRef: api`), Klados expands it into the target Kubernetes workloads and enforces locked isolation rules, database and Redis configuration, and hooks:

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: api
  namespace: app
spec:
  cloneable: true                                            # Set false (for example, for iam) to block cloning
  lockOverrides: true                                        # Callers can't weaken volume, ConfigMap, env, or hook rules
  allowedImageRegistries:
    - registry.example.com/org/
  workloads:
    - targetService: api-service                             # Supports one-to-many (for example, multiple Deployments)
      httpRouteRef: app-gateway-route
      meshRouting: true
      envOverrides:
        - name: EXTERNAL_ENV_NAMESPACE
          value: "preview-$(PREVIEW_ID)"
        - name: DISABLE_GLOBAL_SWEEP
          value: "true"
      volumeOverrides:
        - name: session-storage
          mode: ephemeralPVC                                 # emptyDir, ephemeralPVC, subPath, configMap, secret, or replace
          pvc:
            size: 5Gi
            sharedName: sessions                             # optional: services using the same name mount one PVC
      configMapOverrides:
        - name: external-env-config
          data:
            setup.yaml: |
              app_url: http://{{.WorkloadName}}.{{.BaseNamespace}}.svc:8080
  redis:
    mode: ephemeral
    envVarNames: ["JOBS_REDIS_URL"]
  hooks:
    preProvision:
      - name: external-env-init
        image: registry.example.com/org/external-env-cli:v1
        command: ["/bin/sh", "-c"]
        # Write dynamic KEY=VALUE or JSON outputs to $KLADOS_OUTPUT_FILE (injected into preview pods and postTeardown)
        args: ["external-env init --namespace preview-$PREVIEW_ID > $KLADOS_OUTPUT_FILE"]
        serviceAccountName: api-preview-hooks
    postTeardown:
      - name: external-env-cleanup
        image: registry.example.com/org/external-env-cli:v1
        command: ["/bin/sh", "-c"]
        args: ["external-env cleanup --namespace preview-$PREVIEW_ID"]
        serviceAccountName: api-preview-hooks
        tokenAudience: api.external-env.svc                  # optional: mounts a token at /var/run/secrets/klados/token
        continueOnFailure: true
```

---

## `KladosPolicy` and `KladosClusterPolicy` CRDs (`kpol` and `kcpol`)

Declarative governance CRDs enforced with most-restrictive-wins semantics alongside the built-in Kubernetes CEL `ValidatingAdmissionPolicy` (`config/policy/validating-admission-policy.yaml`):

```yaml
apiVersion: klados.io/v1alpha1
kind: KladosPolicy
metadata:
  name: preview-guardrails
  namespace: app
spec:
  requireServiceProfile: true                                # Allow only services with a platform-owned ServiceProfile
  blockCustomHooks: true                                     # Allow profile hooks only; reject caller-supplied hooks
  blockCustomVolumeOverrides: true                           # Allow profile volume overrides only
  blockCustomEphemeralServices: true                         # Allow profile ephemeralServices only
  blockCustomExternalSecrets: true                           # Allow profile externalSecrets only
  blockCallerSecretRefs: true                                # Allow profile secret refs & secretOverrides only
  blockManifestOverrides: false                              # Set true to disable caller services[].manifest & httpRouteOverrides
  blockNewWorkloads: false                                   # Set true to allow patching baseline services only (no createIfMissing)
  allowDevMode: true                                         # Set false on production-like clusters to block klados dev
  blockDevSyncMode: false                                    # Set true to permit tunnel mode only (block dev.mode=sync)
  blockDevFileExport: false                                  # Set true to block mounted file export to developer laptops
  redactDevEnvKeys: ["*_MASTER_KEY"]                         # Env var glob patterns stripped before export to laptops
  allowedImageRegistries:
    - registry.example.com/org/
  deniedServices:
    - iam
  allowedPostgresModes:
    - ephemeral-schema
    - pg18-reflink
  maxPreviewsPerNamespace: 10
  maxTtl: 72h
```

---

## `klados` CLI reference

### `klados up <name>`

Creates or updates a `PreviewEnvironment` (waiting for any terminating preview of the same name to finish deleting first). When `--wait` is set, the command waits until `status.observedGeneration >= generation` before reporting `Ready` or `Failed`.

**`--swap` syntax:**

`<service>=<image>[,route=<httpRouteRef>][,mesh[=true|false]][,container=<containerName>][,subdomain=<prefix>][,kind=Deployment|StatefulSet][,svc=<serviceName>][,profile=<serviceProfile>]`

**Common flags:**

- `--routing-mode`: Routing mode (`header`, `subdomain`, `both`, or `proxy`).
- `--baggage` and `--baggage-key`: Match and propagate routing context with the W3C `baggage` header (`klados-preview=<token>`).
- `--random-header`: Generate a random, unguessable header or baggage token stored on the custom resource.
- `--proxy-domain`: Wildcard domain served by `klados-proxy` in `proxy` mode.
- `--unified-subdomain` and `--subdomain-prefix`: Share one preview origin across services in `subdomain` or `both` mode.
- `--rewrite-service-urls`: Rewrite plain environment variables pointing at swapped baseline services (mesh-free alternative).
- `--pg-mode`: PostgreSQL isolation mode (`ephemeral-schema`, `pg18-reflink`, `snapshot-clone`, or `shared`).
- `--pg-copy-mode`: Initialization copy mode for `ephemeral-schema` (`empty`, `schema`, or `data`).
- `--pg-auto-snapshot`: Automatically select the newest ready CloudNativePG `VolumeSnapshot` in `snapshot-clone` mode.
- `--redis-mode`: Redis isolation mode (`ephemeral` by default, or `logical-db`).
- `--redis-env-extra`: Repeatable extra Redis environment variable names (for example, `JOBS_REDIS_URL`).
- `--env KEY=VALUE` and `--unset-env KEY`: Set or remove environment variables.
- `--manifests`, `--base-manifests`, `--helm-chart`, `--helm-base-ref`, `--helm-base-chart`, `-f`/`--helm-values`, `--helm-set`, `--on-unsupported-diff`: Diff PR Helm charts or Kubernetes YAML against baseline and apply `PodSpec` patches, ConfigMap diffs, Service ports, HTTPRoute rules, and brand-new PR workloads (see [Helm chart & manifest diff support](helm-and-manifests.md)).
- `--idle-sleep-after`: Idle duration before scaling workloads to `0` replicas (for example, `30m`).
- `--wait --json`: Wait for the current generation to reach `Ready` and emit machine-readable JSON.

### Other commands

```bash
klados dev alice --services web,api,worker   # Local hot-reload against preview (tunnel + sync modes; see docs/local-dev.md)
klados diff --helm-chart ./charts/app --helm-base-ref origin/main -f values-staging.yaml
klados status pr-42 -n app --json
klados renew pr-42 -n app --ttl 24h          # Extend TTL or wake a sleeping preview
klados list -n app
klados logs pr-42 -n app -s core --tail 100  # Newest running pod; also --all, --previous, and -c <container>
klados down pr-42 -n app --wait
klados version
```

---

## CI/CD & monorepo integration

See the dedicated integration guides:

- [GitHub Actions](ci-github.md) — Pull request workflows, GHCR builds, sticky PR comments, and GitHub Environments.
- [GitLab CI](ci-gitlab.md) — Merge request pipelines, Dynamic Environments, and `on_stop` teardown.
- [Monorepo](monorepo.md) & [Nx](monorepo-nx.md) — Multi-service path filtering, Nx `--affected` detection, and the drop-in GitLab CI template ([deploy/gitlab/.gitlab-ci.preview.yml](../deploy/gitlab/.gitlab-ci.preview.yml)).
