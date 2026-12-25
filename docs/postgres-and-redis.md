# Postgres Branching (CNPG) & Redis Isolation

`klados` provisions isolated state per `PreviewEnvironment` CR so all swapped services in a multi-service MR share the exact same Postgres branch and Redis instance—without affecting staging or other previews.

---

## CloudNativePG (CNPG) Postgres Branching

Configure via `spec.postgres`:

### Mode A: `pg18-reflink` (Sub-Second, Zero Extra Pods)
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

**How it works:** `klados` runs a short-lived Job executing:
```sql
CREATE DATABASE "prev_mr_42" WITH TEMPLATE "staging_template" STRATEGY = FILE_COPY;
```
On teardown, `klados` terminates preview connections and drops `"prev_mr_42"`.

---

### Mode B: `snapshot-clone` (Full Instance Isolation)
Best when you need full PostgreSQL superuser isolation, custom extensions/settings, or don't run PostgreSQL 18 yet.

**Prerequisites:** A CSI driver supporting `VolumeSnapshot` (AWS EBS, GCP PD, Azure Disk, Longhorn, Ceph/Rook, OpenEBS ZFS).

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

### Mode A: `ephemeral` (Recommended for BullMQ, Streams & Pub/Sub)
Because **Redis Pub/Sub** is server-global across logical DB indexes (`SELECT N`), teams using BullMQ, Redis Streams, or Pub/Sub should use `mode: ephemeral`:

```yaml
spec:
  redis:
    mode: ephemeral
    image: redis:7-alpine   # optional, default: redis:7-alpine
    port: 6379              # optional, default: 6379
    envVarName: REDIS_URL   # optional, default: REDIS_URL
```

- Reconciles a lightweight 1-replica `Deployment` + `ClusterIP` `Service` (`redis-prev-<name>`, ~32Mi request, boots in `<1s`, persistence disabled via `--save "" --appendonly no`).
- Injects `REDIS_URL=redis://redis-prev-<name>:6379/0` into all preview services in the CR.
- Deletes the `Deployment` and `Service` on teardown—zero Pub/Sub leakage, no 63-DB limit, no `FLUSHDB`.

### Mode B: `logical-db` (Default / Backwards-Compatible)
Allocates an exclusive logical DB index (`1..maxDbIndex`, reserving `0` for baseline) on a shared standalone Redis instance via optimistic locking on `ConfigMap/klados-redis-leases`. On teardown, executes `SELECT <idx>` + `FLUSHDB` over TCP RESP and releases the lease.
