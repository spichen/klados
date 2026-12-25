# StatefulSets and Generic Ephemeral Services

Beyond native [PostgreSQL](postgres.md) and [Redis](redis.md) integrations—and dedicated guides for [Vault & OpenBao](vault-and-openbao.md) and [MinIO & S3](minio.md)—Klados supports **two general stateful primitives** that cover every other stateful workload in Kubernetes:

1. **Cloning Kubernetes `StatefulSet` workloads** — Clones baseline `StatefulSet`s with isolated `VolumeClaimTemplates`, headless Services, and `volumeOverrides` / `configMapOverrides` / `secretOverrides`.
2. **Generic `ephemeralServices`** — Spins up any containerized stateful dependency per preview (**Kafka / Redpanda**, **MongoDB**, **MySQL / MariaDB**, **OpenSearch / Elasticsearch**, **NATS**, **RabbitMQ**, etc.) with generated credentials, `NetworkPolicy` isolation, templated `configFiles`, readiness probes, and `injectEnv`.

---

## Cloning Kubernetes `StatefulSet` workloads

Klados clones both `Deployment` and `StatefulSet` baseline workloads. When `workloadKind` is omitted, Klados checks `Deployment` first and automatically falls back to `StatefulSet`:

```yaml
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: pr-42
  namespace: staging
spec:
  baseNamespace: staging
  services:
    - targetService: telemetry-collector
      workloadKind: StatefulSet          # optional: auto-detected when omitted
      image: ghcr.io/org/collector:pr-42
      meshRouting: true
      volumeOverrides:
        - name: wal-buffer
          mode: ephemeralPVC
          pvc:
            size: 2Gi
```

### What Klados preserves and isolates for `StatefulSet`s

- **Headless Service & DNS identity:** If the baseline `StatefulSet` uses a governing headless Service (`clusterIP: None` and/or `publishNotReadyAddresses: true`), Klados auto-detects `spec.serviceName`, clones a preview headless Service (`<target>-<preview>`), and sets the preview `StatefulSet.spec.serviceName` to match.
- **Isolated `VolumeClaimTemplates`:** Every baseline `volumeClaimTemplates[]` entry (unless replaced by a `volumeOverride`) is copied onto the preview `StatefulSet` and labeled `klados.io/component: statefulset-pvc` so preview pods receive fresh PVCs without touching baseline PVCs.
- **Safe PVC lifecycle:** During normal updates, live `statefulset-pvc` claims are retained; when the `PreviewEnvironment` is deleted or its TTL expires, Klados deletes all preview PVCs automatically.
- **Idle scale-to-zero:** When `idleSleepAfter` triggers, preview `StatefulSet`s scale to `0` replicas and wake on demand via `klados-proxy` or `klados renew`.

### Volume isolation modes (`volumeOverrides`)

| Mode | Behavior |
| --- | --- |
| `ephemeralPVC` | Pre-creates a per-preview PVC (optionally shared across multiple services in the same preview via `pvc.sharedName`) and exposes `KLADOS_PVC_<VOL>=<pvcName>` to `preProvision` / `postTeardown` hooks. |
| `emptyDir` | Replaces the baseline volume with an isolated pod-local `emptyDir`. |
| `subPath` | Prefixes container `volumeMounts[].subPath` with `<subPathPrefix>/<previewName>` (or `<previewName>`) on a shared volume. |
| `configMap` / `secret` | Replaces the volume with a specified `ConfigMap` or `Secret`. |
| `replace` | Supplies a full pod-scoped `corev1.VolumeSource` replacement (`hostPath` and node-level mounts are unconditionally rejected for callers). |

---

## Generic `ephemeralServices` blueprints

Any containerized stateful service can be branched per preview inside a `ServiceProfile` or `PreviewEnvironment` using `spec.ephemeralServices`. Klados manages the full lifecycle (`Deployment`, `ClusterIP` `Service`, `NetworkPolicy`, persistent `generatedSecrets`, templated `configFiles`, readiness gating, `injectEnv`, stale pruning, and finalizer teardown).

### Kafka / Redpanda

```yaml
ephemeralServices:
  - name: redpanda
    image: docker.redpanda.com/redpandadata/redpanda:v24.3.1
    port: 9092
    args:
      - redpanda
      - start
      - --overprovisioned
      - --smp=1
      - --memory=256M
      - --reserve-memory=0M
      - --kafka-addr=internal://0.0.0.0:9092
      - --advertise-kafka-addr=internal://{{.ServiceHost}}:9092
    resources:
      requests: { cpu: 100m, memory: 256Mi }
      limits:   { cpu: 1000m, memory: 512Mi }
    injectEnv:
      KAFKA_BROKERS: "{{.ServiceHost}}:9092"
```

### MongoDB

```yaml
ephemeralServices:
  - name: mongodb
    image: mongo:7
    port: 27017
    generatedSecrets: ["root_password"]
    env:
      - name: MONGO_INITDB_ROOT_USERNAME
        value: "klados"
      - name: MONGO_INITDB_ROOT_PASSWORD
        value: "{{.GeneratedSecret.root_password}}" # projected via SecretKeyRef
    injectEnv:
      MONGODB_URI: "mongodb://klados:{{.GeneratedSecret.root_password}}@{{.ServiceHost}}:27017/app?authSource=admin"
```

### MySQL / MariaDB

```yaml
ephemeralServices:
  - name: mysql
    image: mysql:8.4
    port: 3306
    generatedSecrets: ["root_password"]
    env:
      - name: MYSQL_ROOT_PASSWORD
        value: "{{.GeneratedSecret.root_password}}"
      - name: MYSQL_DATABASE
        value: "app"
    resources:
      requests: { cpu: 100m, memory: 256Mi }
      limits:   { cpu: 1000m, memory: 512Mi }
    injectEnv:
      MYSQL_URL: "mysql://root:{{.GeneratedSecret.root_password}}@{{.ServiceHost}}:3306/app"
```

### OpenSearch

```yaml
ephemeralServices:
  - name: opensearch
    image: opensearchproject/opensearch:2.18.0
    port: 9200
    readinessPath: /_cluster/health
    env:
      - name: discovery.type
        value: "single-node"
      - name: DISABLE_SECURITY_PLUGIN
        value: "true"
      - name: OPENSEARCH_JAVA_OPTS
        value: "-Xms256m -Xmx256m"
    resources:
      requests: { cpu: 100m, memory: 512Mi }
      limits:   { cpu: 1000m, memory: 768Mi }
    injectEnv:
      OPENSEARCH_URL: "{{.ServiceURL}}"
```

---

## Template placeholders reference

The following placeholders are available across `ephemeralServices` (`args`, `env`, `configFiles`, `injectEnv`), `configMapOverrides`, `secretOverrides`, and `externalSecrets.store.vault`:

| Placeholder | Available in | Value |
| --- | --- | --- |
| `{{.PreviewName}}` | All | `PreviewEnvironment.metadata.name` |
| `{{.BaseNamespace}}` | All | `PreviewEnvironment.spec.baseNamespace` |
| `{{.PreviewSecretName}}` | All | Shared preview `Secret` name (`prev-<name>-secrets`) |
| `{{.ServiceHost}}` / `{{.ServiceURL}}` / `{{.ServicePort}}` | `ephemeralServices` | Ephemeral Service host, `http://<host>:<port>`, and port |
| `{{.AuthSecretName}}` | `ephemeralServices` | Generated auth Secret name (`eph-prev-<preview>-<name>-auth`) |
| `{{.GeneratedSecret.<KEY>}}` | `ephemeralServices` | Persisted random 32-char hex secret for `<KEY>` |
| `{{.PostgresURL}}`, `{{.PostgresHost}}`, `{{.PostgresPort}}`, `{{.PostgresDatabase}}`, `{{.PostgresUser}}`, `{{.PostgresPassword}}` | `ephemeralServices`, `configMapOverrides`, `secretOverrides` | Connection parts from the primary provisioned preview Postgres database |
| `{{.RedisURL}}` | `ephemeralServices`, `configMapOverrides`, `secretOverrides` | Connection URL of the preview Redis instance |
| `{{.EphemeralService.<NAME>.Host}}`, `.URL`, `.AuthSecretName`, `.Secret.<KEY>` | `configMapOverrides`, `secretOverrides`, `externalSecrets` | Connection metadata and generated secrets from ephemeral service `<NAME>` |
| `{{.HookOutput.<KEY>}}` | `configMapOverrides`, `secretOverrides`, `externalSecrets` | Dynamic output written to `$KLADOS_OUTPUT_FILE` by a `preProvision` hook |

---

## Security & policy guardrails

- **Automatic secret hygiene:** Any `ephemeralServices[].env` entry referencing a secret placeholder (`{{.GeneratedSecret.*}}`, `{{.PostgresPassword}}`, `{{.PostgresURL}}`, `{{.RedisURL}}`) is automatically projected via `SecretKeyRef` (never stored plaintext in the PodSpec). Any `configFiles` referencing a secret placeholder is stored in a `0400` Kubernetes `Secret` instead of a `ConfigMap`.
- **Network isolation:** `networkPolicy` defaults to `true`, restricting ingress to pods in the same preview (`klados.io/environment: <preview>`) plus any explicitly listed `allowedNamespaces`.
- **Governance:** Use `KladosPolicy.spec.blockCustomEphemeralServices: true`, `blockCustomExternalSecrets: true`, `blockCallerSecretRefs: true`, and `allowedImageRegistries` to lock stateful blueprints to platform-owned `ServiceProfile`s.
