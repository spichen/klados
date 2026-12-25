# Postgres Branching (CNPG) & Redis Isolation

`klados` provisions isolated state per `PreviewEnvironment` CR so all swapped services in a multi-service MR share the exact same Postgres branch and Redis instance—without affecting staging or other previews.

---

## Postgres Isolation Modes

Configure via `spec.postgres`:

### Mode A: `ephemeral-schema` (Zero Staging Blast Radius — Works with Barman / RDS / Any Postgres)
Best when staging uses Barman object-store backups (no CSI VolumeSnapshots) or doesn't have PostgreSQL 18 `file_copy_method=clone` enabled yet.

Spins up **one lightweight, password-protected, `NetworkPolicy`-isolated ephemeral Postgres pod per preview** (`pg-ephem-<name>`) and initializes every database in `spec.postgres.databases` using `copyMode`:
- **`empty`**: creates empty databases so your services' init-container migrations build the schema from scratch.
- **`schema`** *(default when `clusterRef` is set)*: runs `pg_dump --schema-only --no-owner --no-privileges` from the staging cluster using `<cluster>-app` read credentials and loads it into the ephemeral Postgres pod.
- **`data`**: runs `pg_dump` with data (optionally restricted to `seedTables: ["tenants", "plans"]`).

```yaml
spec:
  postgres:
    mode: ephemeral-schema
    copyMode: schema
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core
        services: ["oi-apps-core"]
      - name: insights
        templateDatabase: insights
        copyMode: empty
        services: ["insights"]
```

---

### Mode B: `pg18-reflink` (Sub-Second CoW with Full Staging Data)
Best for high-frequency AI coding agent loops and MR previews.

**Prerequisites on your staging CNPG `Cluster`:**
- PostgreSQL 18+ on a Copy-on-Write (CoW) filesystem (**XFS with `reflink=1`**, **Btrfs**, or **OpenEBS ZFS**).
- Enable `file_copy_method: "clone"` in your CNPG `Cluster`:

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: staging-pg
  namespace: staging
spec:
  instances: 2
  imageName: ghcr.io/cloudnative-pg/postgresql:18
  postgresql:
    parameters:
      file_copy_method: "clone"
```

> **Lock-free template tip:** Maintain a quiet `staging_template` database (refreshed nightly or on `main` deploy) and set `spec.postgres.templateDatabase: staging_template`. `CREATE DATABASE ... WITH TEMPLATE` requires zero active connections on the template database, so using a dedicated template prevents lock contention with live staging traffic.

**How it works:** `klados` runs a short-lived Job (with `RestartPolicy: Never`) that:
1. Verifies `templateDatabase` exists and has no active connections (or terminates them if `terminateTemplateConnections: true`), and inspects `SHOW file_copy_method` (reporting `status.postgresCopyMethod` and warning if not `clone`).
2. Creates a **dedicated least-privilege PostgreSQL role** (`prev_role_<hash>`, `NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT`) with a random password—never exposing CNPG superuser credentials to preview pods.
3. Clones the database owned by that role:
```sql
CREATE DATABASE "prev_mr_42" WITH TEMPLATE "staging_template" OWNER "prev_role_mr_42" STRATEGY = FILE_COPY;
```
On teardown, `klados` drops `"prev_mr_42"` (`WITH (FORCE)`) and drops the preview role.

### Multi-Database, Multi-Cluster & Split Connection Env Vars
Use `spec.postgres.databases` to branch multiple logical databases (even across different CNPG clusters) and map each database to specific services, with optional split connection env vars (`hostEnv`, `portEnv`, `userEnv`, `passwordEnv`, `databaseEnv`) and multiple URL env vars (`envVarNames`):

```yaml
spec:
  postgres:
    mode: pg18-reflink
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core_template
        services: ["core"]
        envVarName: DATABASE_URL
        splitEnv:
          hostEnv: DB_HOST
          portEnv: DB_PORT
          userEnv: DB_USER
          passwordEnv: DB_PASSWORD
          databaseEnv: DB_NAME
      - name: analytics
        clusterRef: analytics-pg
        templateDatabase: analytics_template
        services: ["insights"]
```

---

### Mode B: `snapshot-clone` (Full Instance Isolation)
Best when you need full PostgreSQL instance isolation, custom extensions/settings, or don't run PostgreSQL 18 yet.

**Prerequisites:** A CSI driver supporting `VolumeSnapshot` (AWS EBS, GCP PD, Azure Disk, Longhorn, Ceph/Rook, OpenEBS ZFS). Note that Barman object-store backups do not produce CSI `VolumeSnapshot` objects—`autoLatestSnapshot` fails cleanly after `snapshotWaitTimeout` (default `2m`) if no ready snapshot exists.

**Cluster fidelity:** Klados reads the source CNPG `Cluster` and preserves `storage.size`, `storageClass`, `walStorage` (snapshotting & restoring both data and WAL volumes when configured), `imageName`, `postgresql` parameters/extensions, `resources`, UIDs/GIDs, and scheduling placement, while discovering the active primary PVC from `status.currentPrimary` and stripping staging `backup` configuration. Preview pods receive `<cluster>-app` credentials rather than superuser credentials.

#### Pre-warmed Snapshots with `autoLatestSnapshot: true`
Instead of waiting for a live snapshot on every preview creation, configure a CNPG `ScheduledBackup` (`method: volumeSnapshot`) to take periodic staging snapshots, then set:

```yaml
spec:
  postgres:
    mode: snapshot-clone
    clusterRef: staging-pg
    autoLatestSnapshot: true
```

`klados` automatically discovers the newest `readyToUse: true` `VolumeSnapshot` labeled `cnpg.io/cluster: staging-pg` (ignoring `klados`-owned snapshots), bootstraps a 1-instance ephemeral CNPG `Cluster` (`pg-prev-<name>`) straight into recovery (~15–30s), and preserves the shared CNPG snapshot on teardown.

You can also pin an explicit snapshot with `sourceSnapshotRef: <snapshot-name>`, or omit both to have `klados` take and clean up an ephemeral live snapshot (`snap-prev-<name>`).

---

### Mode C: `shared`
Connects preview pods directly to the baseline staging database without branching (useful for read-only previews).

---

## Redis Isolation Modes

Configure via `spec.redis`:

> **Redis Cluster limitation:** Neither mode supports Redis Cluster topology (and `logical-db` relies on numbered databases `SELECT N`, which Redis Cluster does not support). If staging runs Redis Cluster, use `mode: ephemeral` (the default) for an isolated standalone Redis per preview; note that cluster-specific commands/hash-slot behavior will not be exercised in previews.

### Mode A: `ephemeral` (Default — Recommended for BullMQ, Streams & Pub/Sub)
Because **Redis Pub/Sub** is server-global across logical DB indexes (`SELECT N`), `ephemeral` is the default mode:

```yaml
spec:
  redis:
    mode: ephemeral
    image: redis:7-alpine        # optional
    port: 6379                   # optional
    envVarName: REDIS_URL        # primary env var
    envVarNames:                 # optional additional env vars
      - TENANT_PURGE_REDIS_URL
    auth: true                   # default true: random per-preview --requirepass
    networkPolicy: true          # default true: restrict ingress to this preview's pods
    maxMemory: "192mb"           # optional
    maxMemoryPolicy: allkeys-lru # default allkeys-lru
```

- Reconciles a lightweight 1-replica `Deployment`, `ClusterIP` `Service` (`redis-prev-<name>`, 256Mi default limit), per-preview password `Secret` (`redis-prev-<name>-auth`), and isolating `NetworkPolicy`.
- Injects `redis://:<password>@redis-prev-<name>:6379/0` into all configured Redis env vars across preview workloads and init containers.
- Deletes all ephemeral Redis resources cleanly on teardown—zero Pub/Sub leakage, no 63-DB limit, no `FLUSHDB`.

### Mode B: `logical-db` (Shared Standalone Redis)
Allocates an exclusive logical DB index (`1..maxDbIndex`, reserving `0` for baseline) on a shared **standalone** Redis instance via optimistic locking on `ConfigMap/klados-redis-leases`. Supports `authSecretRef` (`passwordKey`, optional `usernameKey`) and `tls: true` (`rediss://`). On teardown, executes `AUTH` (when configured) + `SELECT <idx>` + `FLUSHDB` over TCP/TLS RESP and releases the lease; if the shared Redis remains unreachable past the teardown timeout (default `2m`), Klados emits a `RedisFlushSkipped` Warning Event recording the unflushed DB index and releases the lease so deletion completes cleanly.
