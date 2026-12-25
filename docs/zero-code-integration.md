# Zero-Code Service Integration

You do **not** need to rewrite application code to adopt `klados`.

---

## 1. Custom Database & Redis Environment Variables

Your services do not have to hardcode `DATABASE_URL` or `REDIS_URL`:

```yaml
spec:
  postgres:
    mode: pg18-reflink
    clusterRef: staging-pg
    templateDatabase: staging_template
    envVarName: POSTGRES_CONNECTION_STRING   # whatever your app reads
  redis:
    mode: ephemeral
    envVarName: BULLMQ_REDIS_URL             # whatever your app reads
```

Per-service overrides are also supported via `spec.services[].envOverrides` (merged on top of top-level `spec.envOverrides`).

> **Split env vars (`PGHOST`, `PGDATABASE`, `REDIS_HOST`, etc.):** If your services read individual host/port/database env vars instead of a connection URL, you can either override them via `envOverrides` (e.g. `REDIS_HOST=redis-prev-mr-42`) or extend `reconcileSecret` to emit split keys automatically.

---

## 2. Automating `x-preview-id` Header Propagation Without Code Changes

For east-west GAMMA mesh routing (`api` → `http://billing` → `billing-mr-42`), `x-preview-id` must be forwarded from inbound requests to outbound HTTP calls. Because a service mesh proxy cannot correlate separate inbound and outbound TCP streams inside an async server, propagation happens inside the runtime—but you can still do it with **zero application code changes**:

### Option A: OpenTelemetry Auto-Instrumentation (Recommended)
If you run Node.js, Java, Python, or .NET services, the **OpenTelemetry Kubernetes Operator** (or `@opentelemetry/auto-instrumentations-node` via `NODE_OPTIONS`) automatically extracts W3C `baggage` on every inbound HTTP/gRPC request and injects it on every outbound call (`http`, `https`, `fetch`, `axios`, `undici`, NestJS, Express, Fastify).

- Point `spec.routing.headerName` to your propagated header (or register a lightweight propagator for `x-preview-id`).
- Works across polyglot microservices with zero changes to business logic.

### Option B: Node.js `NODE_OPTIONS` Preload Script (Nx Monorepos)
For Node.js / TypeScript services, you can mount a ~40-line preload script via a `ConfigMap` and set `NODE_OPTIONS="--require /etc/klados/propagate.cjs"` on your staging Deployments (which `klados` inherits when cloning):

```js
// /etc/klados/propagate.cjs
const { AsyncLocalStorage } = require('node:async_hooks');
const http = require('node:http');
const https = require('node:https');

const HEADER = (process.env.PREVIEW_HEADER || 'x-preview-id').toLowerCase();
const als = new AsyncLocalStorage();

// Capture header on every inbound HTTP request
const origEmit = http.Server.prototype.emit;
http.Server.prototype.emit = function (event, req, res) {
  if (event === 'request' && req && req.headers && req.headers[HEADER]) {
    return als.run(String(req.headers[HEADER]), () => origEmit.call(this, event, req, res));
  }
  return origEmit.apply(this, arguments);
};

// Forward header on every outbound http/https request
for (const mod of [http, https]) {
  const origRequest = mod.request;
  mod.request = function (...args) {
    const id = als.getStore();
    const req = origRequest.apply(this, args);
    if (id && !req.getHeader(HEADER)) {
      req.setHeader(HEADER, id);
    }
    return req;
  };
}
```

### Option C: Shared Nx Library (`libs/telemetry`)
If you prefer explicit code in an Nx monorepo, add a single HTTP interceptor / `AsyncLocalStorage` middleware in `libs/telemetry` imported by your apps.
