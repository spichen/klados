# Redis isolation

Klados provisions an isolated Redis sandbox for each `PreviewEnvironment` custom resource so all swapped services in a multi-service preview share the same Redis instance without affecting the baseline environment or other previews.

Configure Redis isolation in `spec.redis`.

> [!NOTE]
> **Redis Cluster limitation:** Neither mode supports Redis Cluster topology, and `logical-db` relies on numbered databases (`SELECT N`), which Redis Cluster doesn't support. If your baseline environment runs Redis Cluster, use `mode: ephemeral` (the default) for an isolated standalone Redis instance per preview; cluster-specific commands and hash-slot behavior aren't exercised in previews.

---

## `ephemeral` mode (default)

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

---

## `logical-db` mode (shared standalone Redis)

Allocates an exclusive logical database index (`1` through `maxDbIndex`, reserving `0` for baseline) on a shared standalone Redis instance using optimistic locking on `ConfigMap/klados-redis-leases`. Supports `authSecretRef` (`passwordKey` and optional `usernameKey`) and `tls: true` (`rediss://`).

```yaml
spec:
  redis:
    mode: logical-db
    serviceRef: staging-redis
    port: 6379
    maxDbIndex: 63
    tls: true
    authSecretRef:
      name: staging-redis-auth
      passwordKey: password
    envVarName: REDIS_URL
```

On teardown, Klados runs `AUTH` (when configured), `SELECT <idx>`, and `FLUSHDB` over TCP or TLS RESP and releases the lease. If the shared Redis instance remains unreachable past the teardown timeout (default `2m`), Klados emits a `RedisFlushSkipped` warning event recording the unflushed database index and releases the lease so deletion completes cleanly.
