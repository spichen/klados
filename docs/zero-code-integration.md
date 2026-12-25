# Zero-Code Service Integration

You do **not** need to rewrite application business logic to adopt `klados`.

---

## 1. Custom Database, Split Connection & Multiple Redis Env Vars

Your services do not have to hardcode `DATABASE_URL` or `REDIS_URL`, and split Postgres connection variables are supported natively (in `PreviewEnvironment` or inside a `ServiceProfile`):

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
        envVarName: DATABASE_URL
        envVarNames: ["MIGRATION_DATABASE_URL"]
        splitEnv:
          hostEnv: DB_HOST
          portEnv: DB_PORT
          userEnv: DB_USER
          passwordEnv: DB_PASSWORD
          databaseEnv: DB_NAME
  redis:
    mode: ephemeral
    envVarName: REDIS_URL
    envVarNames:
      - BULLMQ_REDIS_URL
      - TENANT_PURGE_REDIS_URL
```

All injected DB/Redis/hook-output env vars are automatically applied to **init containers** as well as the main application container, so schema migration init containers always run against the preview database. You can also unset staging variables (`remove: true`) or inject secret/ConfigMap references (`valueFrom`) via `envOverrides`.

---

## 2. W3C `baggage` & Header Propagation for Multi-Hop Cilium GAMMA Routing

For east-west multi-hop routing (`web` → `core` → unchanged service → `preview service`) via **Cilium GAMMA** (or Istio / Linkerd), the preview routing context must be forwarded across outbound HTTP/gRPC calls.

### Recommended: W3C `baggage` + OpenTelemetry Auto-Instrumentation
Enable `routing.useBaggage: true` (`--baggage`):
- North-south `HTTPRoute`s, Cilium GAMMA `HTTPRoute`s, and `klados-proxy` all match and inject `baggage: klados-preview=<token>` using Gateway API `RegularExpression` matching (preserving any other baggage members).
- OpenTelemetry SDKs (Node.js, Python, Go, Java, .NET) and the **OpenTelemetry Kubernetes Operator** already propagate `traceparent` and W3C `baggage` automatically when the standard composite `TraceContextPropagator` + `W3CBaggagePropagator` is enabled (`OTEL_PROPAGATORS=tracecontext,baggage`).
- Because `klados-proxy` injects `baggage: klados-preview=<token>` on every request to `https://mr-42.preview.staging.example.com`, browsers need **no extension** and every downstream hop in Cilium GAMMA automatically routes to the right preview Service.

### Alternative: Mesh-Free Direct Service URL Rewriting
If you do not have a GAMMA mesh or header propagation on a subset of services, set `routing.rewriteServiceUrls: true` (`--rewrite-service-urls`). Klados rewrites plain env vars referencing swapped baseline Services (e.g. `http://core:8080`, `core.staging.svc`) directly to their preview Service (`core-mr-42`).

### Alternative: Node.js `NODE_OPTIONS` Preload Script
For Node.js services without OpenTelemetry, mount a preload script via `ConfigMap` and set `NODE_OPTIONS="--require /etc/klados/propagate.cjs"`:

```js
// /etc/klados/propagate.cjs
const { AsyncLocalStorage } = require('node:async_hooks');
const http = require('node:http');
const https = require('node:https');

const HEADER = (process.env.PREVIEW_HEADER || 'baggage').toLowerCase();
const als = new AsyncLocalStorage();

const origEmit = http.Server.prototype.emit;
http.Server.prototype.emit = function (event, req, res) {
  if (event === 'request' && req && req.headers && req.headers[HEADER]) {
    return als.run(String(req.headers[HEADER]), () => origEmit.call(this, event, req, res));
  }
  return origEmit.apply(this, arguments);
};

for (const mod of [http, https]) {
  const origRequest = mod.request;
  mod.request = function (...args) {
    const val = als.getStore();
    const req = origRequest.apply(this, args);
    if (val && !req.getHeader(HEADER)) {
      req.setHeader(HEADER, val);
    }
    return req;
  };
}
```
