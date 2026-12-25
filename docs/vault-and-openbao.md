# Vault, OpenBao, External Secrets Operator, and Ephemeral Services

Klados intentionally avoids turning `klados-operator` into a Vault super-admin or doing fragile `remoteRef.key` string-rewriting hacks. Instead, it provides **three composable, Kubernetes-native primitives** that work cleanly across **OpenBao**, **HashiCorp Vault OSS**, **HashiCorp Vault Enterprise**, **External Secrets Operator (ESO)**, and any other stateful side-service (MinIO, Kafka/Redpanda, MongoDB, OpenSearch):

1. **`ephemeralServices`** — Reusable per-preview ephemeral pods (`Deployment` + `Service` + `NetworkPolicy` + auto-generated `Secret` tokens + templated `ConfigFiles` + `InjectEnv`), equivalent to mirrord's `generic` branch.
2. **`externalSecrets`** — Native ESO branching that creates a per-preview namespaced `SecretStore`, clones referenced or auto-discovered `ExternalSecret`s changing **only** `secretStoreRef` and `target.name` (zero `remoteRef` key rewriting), waits for `Ready=True`, and automatically rewires preview pod `Secret` references.
3. **`secretOverrides`** — Clones a baseline (or ESO-synced preview) Kubernetes `Secret` with templated key overrides and rewires `volumes`, `envFrom`, and `secretKeyRef` references in preview pods.

---

## Pattern 1: Ephemeral OpenBao with Declarative Self-Init + Direct SDK + ESO

**Works on:** OpenBao (OSS, MPL-2.0) — zero admin credentials needed on your staging server.

OpenBao natively supports [Declarative Self-Initialization](https://openbao.org/docs/configuration/self-init/) (`initialize` HCL blocks), allowing you to declare **KV v2, Transit, PKI, and Database** engines (even auto-wired to the preview's own branched Postgres database via `{{.PostgresHost}}` / `{{.PostgresDatabase}}` / `{{.PostgresUser}}` / `{{.PostgresPassword}}`) cleanly on startup.

> [!NOTE]
> Whenever any `configFiles` entry or `env` value references a secret placeholder (`{{.GeneratedSecret.*}}`, `{{.PostgresPassword}}`, `{{.PostgresURL}}`, `{{.RedisURL}}`), Klados automatically stores the rendered file in a `0400` Kubernetes `Secret` (not a plaintext `ConfigMap`) and mounts env vars via `secretKeyRef`.

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: payments-api
  namespace: staging
spec:
  lockOverrides: true
  postgres:
    mode: ephemeral-schema
    clusterRef: staging-pg
    copyMode: schema
  ephemeralServices:
    - name: openbao
      image: openbao/openbao:2
      port: 8200
      readinessPath: /v1/sys/health
      args: ["server", "-config=/openbao/config/config.hcl"]
      generatedSecrets: ["root_token"]
      # Allow preview pods AND the ESO controller namespace to reach this ephemeral OpenBao pod.
      allowedNamespaces: ["external-secrets"]
      configMountPath: /openbao/config
      configFiles:
        config.hcl: |
          storage "inmem" {}
          listener "tcp" {
            address     = "0.0.0.0:8200"
            tls_disable = true
          }
          initialize "bootstrap" {
            request "enable-kv" {
              operation = "update"
              path      = "sys/mounts/secret"
              data      = { type = "kv", options = { version = "2" } }
            }
            request "enable-transit" {
              operation = "update"
              path      = "sys/mounts/transit"
              data      = { type = "transit" }
            }
            request "create-transit-key" {
              operation = "update"
              path      = "transit/keys/payments-pii"
              data      = { type = "aes256-gcm96" }
            }
            request "enable-pki" {
              operation = "update"
              path      = "sys/mounts/pki"
              data      = { type = "pki" }
            }
            request "gen-preview-ca" {
              operation = "update"
              path      = "pki/root/generate/internal"
              data      = { common_name = "klados-{{.PreviewName}}.internal", ttl = "72h" }
            }
            request "enable-db" {
              operation = "update"
              path      = "sys/mounts/database"
              data      = { type = "database" }
            }
            request "config-preview-pg" {
              operation = "update"
              path      = "database/config/postgres"
              data = {
                plugin_name    = "postgresql-database-plugin"
                allowed_roles  = ["app-rw"]
                connection_url = "postgresql://{{username}}:{{password}}@{{.PostgresHost}}:{{.PostgresPort}}/{{.PostgresDatabase}}?sslmode=disable"
                username       = "{{.PostgresUser}}"
                password       = "{{.PostgresPassword}}"
              }
            }
            request "create-preview-token" {
              operation = "update"
              path      = "auth/token/create"
              data      = { id = "{{.GeneratedSecret.root_token}}", policies = ["root"], ttl = "24h" }
            }
          }
      # Direct SDK consumption (VAULT_* and/or BAO_* injected into preview workloads and hooks):
      injectEnv:
        VAULT_ADDR: "{{.ServiceURL}}"
        VAULT_TOKEN: "{{.GeneratedSecret.root_token}}"
        BAO_ADDR: "{{.ServiceURL}}"
        BAO_TOKEN: "{{.GeneratedSecret.root_token}}"
  # ESO consumption (clones referenced ExternalSecrets against the ephemeral OpenBao pod):
  externalSecrets:
    autoDiscover: true
    store:
      sourceStoreRef: vault-backend         # optional: preserves baseline store settings
      sourceStoreKind: ClusterSecretStore   # cloned into a namespaced preview SecretStore
      vault:
        server: "{{.EphemeralService.openbao.URL}}"
        path: secret
        version: v2
        tokenSecretName: "{{.EphemeralService.openbao.AuthSecretName}}"
        tokenSecretKey: root_token
```

---

## Pattern 2: Ephemeral HashiCorp Vault OSS + Seed Hook + ESO

**Works on:** HashiCorp Vault OSS (which has no namespaces) and OpenBao.

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: billing-api
  namespace: staging
spec:
  lockOverrides: true
  ephemeralServices:
    - name: vault
      image: hashicorp/vault:1.18
      port: 8200
      readinessPath: /v1/sys/health
      args: ["server", "-dev", "-dev-listen-address=0.0.0.0:8200"]
      generatedSecrets: ["root_token"]
      allowedNamespaces: ["external-secrets"]
      env:
        - name: VAULT_DEV_ROOT_TOKEN_ID
          value: "{{.GeneratedSecret.root_token}}" # projected via SecretKeyRef (never plaintext)
      injectEnv:
        VAULT_ADDR: "{{.ServiceURL}}"
        VAULT_TOKEN: "{{.GeneratedSecret.root_token}}"
  hooks:
    preProvision:
      # Optional platform-owned seed Job (runs AFTER ephemeralServices are ready, receives VAULT_ADDR/VAULT_TOKEN/DATABASE_URL):
      - name: seed-vault
        image: ghcr.io/myorg/vault-seeder:v1
        serviceAccountName: vault-seeder-sa
  externalSecrets:
    autoDiscover: true
    store:
      vault:
        server: "{{.EphemeralService.vault.URL}}"
        path: secret
        version: v2
        tokenSecretName: "{{.EphemeralService.vault.AuthSecretName}}"
        tokenSecretKey: root_token
```

---

## Pattern 3: Shared OpenBao 2.3+ or HashiCorp Vault Enterprise Namespaces + ESO

**Works on:** OpenBao 2.3+ (open-source namespaces) and HashiCorp Vault Enterprise.

A platform-owned `preProvision` hook (running under its own least-privilege `ServiceAccount` bound via Kubernetes Auth—never giving `klados-operator` Vault admin credentials!) creates the preview namespace, seeds engines/roles, and emits `VAULT_NAMESPACE` + a scoped `VAULT_TOKEN` via `$KLADOS_OUTPUT_FILE`. Klados then wires both Direct SDK workloads and ESO `SecretStore` automatically, and `postTeardown` deletes the namespace in a single API call:

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: checkout-api
  namespace: staging
spec:
  lockOverrides: true
  hooks:
    preProvision:
      - name: create-vault-namespace
        image: ghcr.io/myorg/bao-namespace-helper:v1
        serviceAccountName: vault-namespace-admin
        # Writes VAULT_ADDR, VAULT_NAMESPACE, VAULT_TOKEN to $KLADOS_OUTPUT_FILE
    postTeardown:
      - name: delete-vault-namespace
        image: ghcr.io/myorg/bao-namespace-helper:v1
        serviceAccountName: vault-namespace-admin
        args: ["delete"]
  externalSecrets:
    autoDiscover: true
    store:
      sourceStoreRef: staging-vault
      vault:
        namespace: "{{.HookOutput.VAULT_NAMESPACE}}"
        tokenSecretName: "{{.PreviewSecretName}}"
        tokenSecretKey: VAULT_TOKEN
```

---

## Pattern 4: Lightweight `secretOverrides` (no Vault branching needed)

When a service only reads a baseline Kubernetes `Secret` (synced by ESO or created directly) and you only need to override preview-specific keys (such as `DATABASE_URL` or `REDIS_URL`), use `secretOverrides`:

```yaml
spec:
  secretOverrides:
    - name: app-secrets
      data:
        DATABASE_URL: "{{.PostgresURL}}"
        REDIS_URL: "{{.RedisURL}}"
```

Klados clones `app-secrets` into an isolated preview `Secret` and rewires all `volumes[].secret`, `volumes[].projected.sources[].secret`, `envFrom[].secretRef`, and `env[].valueFrom.secretKeyRef` references across preview containers and init containers. If `externalSecrets` is also active for `app-secrets`, `secretOverrides` layers cleanly on top of the ESO-synced preview `Secret`.

---

## Policy & Security Guardrails

`KladosPolicy` and `KladosClusterPolicy` enforce:

- **`allowedImageRegistries`**: Every `ephemeralServices[].image` is validated against the allowlist.
- **`blockCustomEphemeralServices: true`**: Only platform-owned `ServiceProfile`s may define `ephemeralServices`.
- **`blockCustomExternalSecrets: true`**: Only platform-owned `ServiceProfile`s may define `externalSecrets`.
- **`blockCallerSecretRefs: true`**: Blocks caller-supplied `secretOverrides`, `ephemeralServices[].env[].valueFrom.secretKeyRef`, and literal `externalSecrets.store.vault.tokenSecretName` (preview templates like `{{.EphemeralService.openbao.AuthSecretName}}` and `ServiceProfile` rules remain allowed).
- **Protected secrets**: Generated ephemeral secrets (`eph-prev-*-auth`, `eph-prev-*-cfg`) cannot be referenced directly by callers.
- **Namespace-scoped ESO RBAC**: Even when cloning a `ClusterSecretStore`, Klados always creates a namespaced preview `SecretStore` in `baseNamespace` so the operator never needs cluster-wide `ClusterSecretStore` write permissions.
