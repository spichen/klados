# PostgreSQL branching and Redis isolation

Klados provisions isolated state for each `PreviewEnvironment` custom resource so all swapped services in a multi-service preview share the same PostgreSQL branch and Redis instance without affecting the baseline environment or other previews.

---

## PostgreSQL isolation modes

Configure PostgreSQL isolation in `spec.postgres`.

### `ephemeral-schema` mode

Use `ephemeral-schema` mode when your baseline database uses Barman object-store backups (without CSI `VolumeSnapshot` support), runs on a managed service such as RDS, or doesn't use PostgreSQL 18 `file_copy_method=clone`. This mode leaves the baseline PostgreSQL cluster untouched.

Klados creates one lightweight, password-protected, `NetworkPolicy`-isolated ephemeral PostgreSQL pod per preview (`pg-ephem-<name>`) and initializes every database in `spec.postgres.databases` according to `copyMode`:

- **`empty`:** Creates empty databases so your services' init-container migrations build the schema from scratch.
- **`schema` (default when `clusterRef` is set):** Atomically initializes a staging database (`<db>__init`), runs `pg_dump --schema-only --no-owner --no-privileges` against the baseline cluster using `<cluster>-app` read credentials, automatically copies rows from detected migration history tables (`_prisma_migrations`, `drizzle.__drizzle_migrations`, `knex_migrations`, `typeorm_migrations`, `schema_migrations`, `flyway_schema_history`, `alembic_version`, `goose_db_version`, plus any custom `migrationTables`) so preview migration runners don't re-apply historical DDL, and renames `<db>__init` to the final database name only after all steps succeed.
- **`data`:** Runs `pg_dump` with data into `<db>__init` before renaming, optionally restricted to specific tables with `seedTables` (for example, `["tenants", "plans"]`).

```yaml
spec:
  postgres:
    mode: ephemeral-schema
    copyMode: schema
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core
        migrationTables: ["public.custom_migrations"] # optional extra migration tables
        services: ["api-service"]
      - name: insights
        templateDatabase: insights
        copyMode: empty
        services: ["insights"]
```

---

### `pg18-reflink` mode

Use `pg18-reflink` mode for sub-second copy-on-write (CoW) branching with full baseline data—well suited for high-frequency AI coding agent loops and pull request previews.

Prerequisites on your baseline CloudNativePG `Cluster`:

- PostgreSQL 18 or later on a copy-on-write filesystem (XFS with `reflink=1`, Btrfs, or OpenEBS ZFS).
- `file_copy_method: "clone"` enabled in the CloudNativePG `Cluster`:

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: main-pg
  namespace: app
spec:
  instances: 2
  imageName: ghcr.io/cloudnative-pg/postgresql:18
  postgresql:
    parameters:
      file_copy_method: "clone"
```

> [!TIP]
> **Lock-free template database (and automatic refresh):** Maintain a quiet `app_template` database and set `spec.postgres.templateDatabase: app_template`. Because `CREATE DATABASE ... WITH TEMPLATE` requires zero active connections on the template database, a dedicated template prevents lock contention with live baseline traffic. Refresh `app_template` from `app` on a schedule (or in your `main` CD pipeline) with a Kubernetes `CronJob`:
>
> ```yaml
> apiVersion: batch/v1
> kind: CronJob
> metadata:
>   name: refresh-app-template
>   namespace: app
> spec:
>   schedule: "0 */4 * * *" # or trigger as a post-deploy Job from main
>   concurrencyPolicy: Forbid
>   jobTemplate:
>     spec:
>       template:
>         spec:
>           restartPolicy: OnFailure
>           containers:
>             - name: refresh
>               image: postgres:18-alpine
>               env:
>                 - name: PGHOST
>                   value: main-pg-rw.app.svc
>                 - name: PGUSER
>                   valueFrom: { secretKeyRef: { name: main-pg-superuser, key: username } }
>                 - name: PGPASSWORD
>                   valueFrom: { secretKeyRef: { name: main-pg-superuser, key: password } }
>               command:
>                 - /bin/sh
>                 - -eu
>                 - -c
>                 - |
>                   psql -d postgres -v ON_ERROR_STOP=1 -c 'DROP DATABASE IF EXISTS app_template_next WITH (FORCE);'
>                   psql -d postgres -v ON_ERROR_STOP=1 -c 'CREATE DATABASE app_template_next;'
>                   pg_dump -d app --no-owner --no-privileges -f /tmp/app.sql
>                   psql -d app_template_next -v ON_ERROR_STOP=1 -f /tmp/app.sql
>                   psql -d postgres -v ON_ERROR_STOP=1 -c 'DROP DATABASE IF EXISTS app_template WITH (FORCE);'
>                   psql -d postgres -v ON_ERROR_STOP=1 -c 'ALTER DATABASE app_template_next RENAME TO app_template;'
> ```

When provisioning in `pg18-reflink` mode, Klados runs a short-lived `Job` (`RestartPolicy: Never`) that performs three steps:

1. Verifies that `templateDatabase` exists and has no active connections (or ends them if `terminateTemplateConnections: true`), and inspects `SHOW file_copy_method` (reporting `status.postgresCopyMethod` and warning if the value isn't `clone`).
2. Creates a dedicated least-privilege PostgreSQL role (`prev_role_<hash>`, with `NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT`) and a random password so CloudNativePG superuser credentials aren't exposed to preview pods.
3. Clones the database owned by that role, then reassigns ownership of all non-system schemas (`public`, `events`, etc.), tables, partitioned tables, sequences, views, materialized views, functions, procedures, and custom types inside the cloned database to the preview role so preview migrations (`ALTER TABLE`, `DROP TABLE`, etc.) succeed without superuser privileges:

```sql
CREATE DATABASE "prev_pr_42" WITH TEMPLATE "app_template" OWNER "prev_role_pr_42" STRATEGY = FILE_COPY;
```

On teardown, Klados drops `"prev_pr_42"` (`WITH (FORCE)`) and drops the preview role.

#### Multi-database, multi-cluster, and split connection environment variables

Use `spec.postgres.databases` to branch multiple logical databases—even across different CloudNativePG clusters—and map each database to specific services. You can configure separate connection environment variables (`hostEnv`, `portEnv`, `userEnv`, `passwordEnv`, and `databaseEnv`) and multiple URL environment variables (`envVarNames`):

```yaml
spec:
  postgres:
    mode: pg18-reflink
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core_template
        services: ["api-service"]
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

### `snapshot-clone` mode

Use `snapshot-clone` mode when you need full PostgreSQL instance isolation, custom extensions or settings, or a PostgreSQL version earlier than 18.

**Prerequisites:** A CSI driver that supports `VolumeSnapshot` (such as AWS EBS, Google Cloud Persistent Disk, Azure Disk, Longhorn, Ceph/Rook, or OpenEBS ZFS). Barman object-store backups don't produce CSI `VolumeSnapshot` objects, so `autoLatestSnapshot` fails cleanly after `snapshotWaitTimeout` (default `2m`) if no ready snapshot exists.

**Cluster fidelity:** Klados reads the source CloudNativePG `Cluster` and preserves `storage.size`, `storageClass`, `walStorage` (snapshotting and restoring both data and WAL volumes when configured), `imageName`, `postgresql` parameters and extensions, `resources`, UIDs and GIDs, and scheduling placement. It discovers the active primary PVC from `status.currentPrimary` and strips baseline `backup` configuration. Preview pods receive `<cluster>-app` credentials rather than superuser credentials.

#### Pre-warmed snapshots with `autoLatestSnapshot: true`

Instead of waiting for a live snapshot on every preview creation, configure a CloudNativePG `ScheduledBackup` (`method: volumeSnapshot`) to take periodic snapshots, then enable `autoLatestSnapshot`:

```yaml
spec:
  postgres:
    mode: snapshot-clone
    clusterRef: main-pg
    autoLatestSnapshot: true
```

Klados selects the newest `readyToUse: true` `VolumeSnapshot` labeled `cnpg.io/cluster: main-pg` (ignoring Klados-owned snapshots), bootstraps a single-instance ephemeral CloudNativePG `Cluster` (`pg-prev-<name>`) directly into recovery in 15-30 seconds, and preserves the shared CloudNativePG snapshot on teardown.

You can also pin an explicit snapshot with `sourceSnapshotRef: <snapshot-name>`, or omit both fields so Klados creates and cleans up an ephemeral live snapshot (`snap-prev-<name>`).

---

### `shared` mode

Connects preview pods directly to the baseline database without branching. Use this mode for read-only previews.

---

## Redis isolation modes

Configure Redis isolation in `spec.redis`.

> [!NOTE]
> **Redis Cluster limitation:** Neither mode supports Redis Cluster topology, and `logical-db` relies on numbered databases (`SELECT N`), which Redis Cluster doesn't support. If your baseline environment runs Redis Cluster, use `mode: ephemeral` (the default) for an isolated standalone Redis instance per preview; cluster-specific commands and hash-slot behavior aren't exercised in previews.

### `ephemeral` mode (default)

Because Redis Pub/Sub is server-global across logical database indexes (`SELECT N`), `ephemeral` is the default and recommended mode for BullMQ, Redis Streams, and Redis Pub/Sub:

```yaml
spec:
  redis:
    mode: ephemeral
    image: redis:7-alpine        # optional
    port: 6379                   # optional
    envVarName: REDIS_URL        # primary environment variable
    envVarNames:                 # optional additional environment variables
      - JOBS_REDIS_URL
    auth: true                   # default true: random per-preview --requirepass
    networkPolicy: true          # default true: restrict ingress to this preview's pods
    maxMemory: "192mb"           # optional
    maxMemoryPolicy: noeviction  # default noeviction (safe for BullMQ/queues; set allkeys-lru for pure caches)
```

In `ephemeral` mode, Klados performs three actions:

- Reconciles a lightweight single-replica `Deployment`, a `ClusterIP` `Service` (`redis-prev-<name>`, 256 MiB default memory limit), a per-preview password `Secret` (`redis-prev-<name>-auth`), and an isolating `NetworkPolicy`.
- Injects `redis://:<password>@redis-prev-<name>:6379/0` into all configured Redis environment variables across preview workloads and init containers.
- Deletes all ephemeral Redis resources on teardown, avoiding Pub/Sub leakage, the 63-database limit, and `FLUSHDB` calls.

### `logical-db` mode (shared standalone Redis)

Allocates an exclusive logical database index (`1` through `maxDbIndex`, reserving `0` for baseline) on a shared standalone Redis instance using optimistic locking on `ConfigMap/klados-redis-leases`. Supports `authSecretRef` (`passwordKey` and optional `usernameKey`) and `tls: true` (`rediss://`). On teardown, Klados runs `AUTH` (when configured), `SELECT <idx>`, and `FLUSHDB` over TCP or TLS RESP and releases the lease. If the shared Redis instance remains unreachable past the teardown timeout (default `2m`), Klados emits a `RedisFlushSkipped` warning event recording the unflushed database index and releases the lease so deletion completes cleanly.
