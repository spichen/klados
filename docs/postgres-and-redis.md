# Stateful services: PostgreSQL and Redis

This guide has been split into dedicated pages for each stateful service:

- [PostgreSQL isolation](postgres.md) — `ephemeral-schema`, `pg18-reflink`, `snapshot-clone`, `shared`, and multi-database / split environment variables.
- [Redis isolation](redis.md) — `ephemeral` pods (default, recommended for BullMQ/Streams/Pub/Sub) and shared standalone `logical-db` leases.
