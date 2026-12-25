# Zero-code service integration

You don't need to rewrite application business logic to adopt Klados.

---

## Custom database, split connection, and multiple Redis environment variables

Your services don't need to hardcode `DATABASE_URL` or `REDIS_URL`. Klados supports custom variable names, multiple URL variables, and split PostgreSQL connection variables in both `PreviewEnvironment` and `ServiceProfile` specifications:

```yaml
spec:
  postgres:
    mode: ephemeral-schema
    copyMode: schema
    databases:
      - name: core
        clusterRef: main-pg
        templateDatabase: core
        services: ["api-service"]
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
      - JOBS_REDIS_URL
```

All injected database, Redis, and hook-output environment variables apply automatically to init containers as well as the main application container, so schema migration init containers run against the preview database. You can also unset baseline variables (`remove: true`) or inject `Secret` or `ConfigMap` references (`valueFrom`) with `envOverrides`.

---

## W3C `baggage` and header propagation for multi-hop GAMMA routing

For east-west multi-hop routing (`web` to `api` to an unchanged service to a preview service) with Cilium, Istio, or Linkerd GAMMA, your services must forward the preview routing context across outbound HTTP and gRPC calls.

### Recommended: W3C `baggage` with OpenTelemetry auto-instrumentation

Enable `routing.useBaggage: true` (`--baggage`):

- North-south `HTTPRoute` resources, GAMMA `HTTPRoute` resources, and `klados-proxy` all match and inject `baggage: klados-preview=<token>` using Gateway API `RegularExpression` matching while preserving other baggage items.
- OpenTelemetry SDKs (Node.js, Python, Go, Java, and .NET) and the OpenTelemetry Kubernetes Operator propagate `traceparent` and W3C `baggage` automatically when the composite `TraceContextPropagator` and `W3CBaggagePropagator` are enabled (`OTEL_PROPAGATORS=tracecontext,baggage`).
- Because `klados-proxy` injects `baggage: klados-preview=<token>` on every request to `https://pr-42.preview.example.com`, browsers need no extension and every downstream hop in the GAMMA mesh routes to the matching preview `Service`.

### Alternative: mesh-free service URL rewriting

If your cluster doesn't run a GAMMA mesh or a subset of services doesn't propagate headers, set `routing.rewriteServiceUrls: true` (`--rewrite-service-urls`). Klados rewrites plain environment variables referencing swapped baseline `Service` resources (for example, `http://api-service:8080` or `api-service.app.svc`) directly to their preview `Service` (`api-service-pr-42`).

### Alternative: Node.js `NODE_OPTIONS` preload script

For Node.js services without OpenTelemetry, mount a preload script from a `ConfigMap` and set `NODE_OPTIONS="--require /etc/klados/propagate.cjs"` on your baseline `Deployment` resources (inherited automatically when Klados clones them):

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
