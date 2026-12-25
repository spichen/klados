#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${1:-klados-e2e}"
OPERATOR_IMG="klados:e2e"
PROXY_IMG="klados-proxy:e2e"
MONOREPO_DIR="examples/nx-monorepo"
PF_PID=""

cleanup_pf() {
  if [ -n "${PF_PID}" ]; then
    kill "${PF_PID}" 2>/dev/null || true
    wait "${PF_PID}" 2>/dev/null || true
    PF_PID=""
  fi
}
trap cleanup_pf EXIT

assert_contains() {
  local haystack="$1"
  local needle="$2"
  local label="$3"
  if ! printf '%s' "${haystack}" | grep -qF "${needle}"; then
    echo "FAIL [${label}]: expected output to contain '${needle}'" >&2
    echo "--- actual output ---" >&2
    printf '%s\n' "${haystack}" >&2
    exit 1
  fi
}

port_forward_get() {
  local svc="$1"
  local local_port="$2"
  local path="$3"
  shift 3
  cleanup_pf
  kubectl -n staging port-forward "svc/${svc}" "${local_port}:80" >/tmp/klados-e2e-pf.log 2>&1 &
  PF_PID=$!
  local i
  for i in $(seq 1 20); do
    if curl -s -o /dev/null "http://127.0.0.1:${local_port}/healthz" 2>/dev/null; then
      break
    fi
    sleep 0.5
  done
  local resp
  resp=$(curl -sS -w "\n__HTTP_STATUS__:%{http_code}" "$@" "http://127.0.0.1:${local_port}${path}")
  cleanup_pf
  printf '%s' "${resp}"
}

echo "==> Building klados CLI, operator (${OPERATOR_IMG}), and proxy (${PROXY_IMG})..."
go build -o bin/klados ./cmd/klados
docker build -t "${OPERATOR_IMG}" .
docker build -f Dockerfile.proxy -t "${PROXY_IMG}" .

echo "==> Building Nx monorepo baseline images (web, api, billing, worker)..."
for app in web api billing worker; do
  docker build \
    --build-arg APP_NAME="${app}" \
    --build-arg APP_VERSION="baseline" \
    -t "klados-nx/${app}:baseline" \
    "${MONOREPO_DIR}"
done

echo "==> Building Nx monorepo PR #42 affected images (web, api; billing unchanged)..."
for app in web api; do
  docker build \
    --build-arg APP_NAME="${app}" \
    --build-arg APP_VERSION="pr-42" \
    -t "klados-nx/${app}:pr-42" \
    "${MONOREPO_DIR}"
done

echo "==> Loading all images into kind cluster (${CLUSTER_NAME})..."
for img in \
  "${OPERATOR_IMG}" \
  "${PROXY_IMG}" \
  "klados-nx/web:baseline" \
  "klados-nx/api:baseline" \
  "klados-nx/billing:baseline" \
  "klados-nx/worker:baseline" \
  "klados-nx/web:pr-42" \
  "klados-nx/api:pr-42"; do
  kind load docker-image "${img}" --name "${CLUSTER_NAME}"
done

echo "==> Installing Gateway API CRDs (v1.2.1)..."
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.2.1/standard-install.yaml

echo "==> Installing Klados CRDs (all 4), RBAC, CEL ValidatingAdmissionPolicy, manager, and Nx monorepo staging..."
kubectl apply -f config/crd/
kubectl apply -f "${MONOREPO_DIR}/k8s/staging-baseline.yaml"
kubectl apply -f config/rbac/rbac.yaml
kubectl apply -f config/policy/validating-admission-policy.yaml
sed "s|ghcr.io/spichen/klados:latest|${OPERATOR_IMG}|g" config/manager/manager.yaml | kubectl apply -f -
kubectl apply -f "${MONOREPO_DIR}/k8s/service-profiles.yaml"
kubectl apply -f "${MONOREPO_DIR}/k8s/policies.yaml"

echo "==> Waiting for baseline Nx monorepo + operator + klados-proxy rollouts..."
for dep in klados-controller-manager klados-proxy web api billing worker staging-redis; do
  kubectl -n staging rollout status "deployment/${dep}" --timeout=180s
done

echo "==> [Guardrail 1] Verifying CEL ValidatingAdmissionPolicy rejects cross-namespace and TTL > 168h..."
vap_ready=false
for _ in $(seq 1 15); do
  if kubectl apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: bad-cross-ns
  namespace: staging
spec:
  baseNamespace: default
  targetService: api
  image: klados-nx/api:pr-42
EOF
  then
    kubectl -n staging delete previewenvironment bad-cross-ns --ignore-not-found >/dev/null 2>&1 || true
    sleep 1
  else
    vap_ready=true
    break
  fi
done
if [ "${vap_ready}" != "true" ]; then
  echo "FAIL: cross-namespace PreviewEnvironment should have been rejected by ValidatingAdmissionPolicy" >&2
  exit 1
fi

if kubectl apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: bad-ttl
  namespace: staging
spec:
  baseNamespace: staging
  targetService: api
  image: klados-nx/api:pr-42
  ttl: 200h
EOF
then
  echo "FAIL: TTL > 168h should have been rejected by ValidatingAdmissionPolicy" >&2
  exit 1
fi

echo "==> [Guardrail 2] Verifying KladosPolicy rejects disallowed image registry & cloneable:false ServiceProfile..."
kubectl apply -f - <<'EOF'
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: bad-registry
  namespace: staging
spec:
  baseNamespace: staging
  targetService: web
  image: evil.registry.io/web:pr-42
---
apiVersion: klados.io/v1alpha1
kind: PreviewEnvironment
metadata:
  name: bad-iam
  namespace: staging
spec:
  baseNamespace: staging
  targetService: iam
  image: klados-nx/api:pr-42
EOF

for bad_pr in bad-registry bad-iam; do
  ok=false
  for _ in $(seq 1 30); do
    phase=$(kubectl -n staging get previewenvironment "${bad_pr}" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    if [ "${phase}" = "Failed" ]; then
      ok=true
      break
    fi
    sleep 1
  done
  if [ "${ok}" != "true" ]; then
    echo "FAIL: expected ${bad_pr} to enter Failed phase, got phase='${phase}'" >&2
    kubectl -n staging describe previewenvironment "${bad_pr}" >&2 || true
    exit 1
  fi
  ./bin/klados down "${bad_pr}" --namespace staging --wait --timeout 60s
done

echo "==> [Nx Monorepo PR #42] Deploying multi-service preview (web + api -> expands to api + worker via ServiceProfile)..."
./bin/klados up nx-pr-42 \
  --namespace staging \
  --swap "web=klados-nx/web:pr-42" \
  --swap "api=klados-nx/api:pr-42" \
  --unified-subdomain \
  --baggage \
  --rewrite-service-urls \
  --base-domain staging.local \
  --proxy-domain preview.staging.local \
  --env "SWEEP_ENABLED=true" \
  --ttl 1h \
  --wait \
  --timeout 240s \
  --json

echo "==> Verifying ServiceProfile 1-to-N expansion (web, api, worker), hooks, Postgres, Redis, and routes..."
kubectl -n staging get deployment web-nx-pr-42
kubectl -n staging get deployment api-nx-pr-42
kubectl -n staging get deployment worker-nx-pr-42
kubectl -n staging get deployment pg-ephem-nx-pr-42
kubectl -n staging get secret pg-ephem-auth-nx-pr-42
kubectl -n staging get networkpolicy pg-ephem-nx-pr-42
kubectl -n staging get deployment redis-prev-nx-pr-42
kubectl -n staging get secret redis-prev-nx-pr-42-auth
kubectl -n staging get networkpolicy redis-prev-nx-pr-42

# Baseline HTTPRoutes must remain unmutated while preview header/subdomain/GAMMA routes exist
for base_rt in web-route api-route billing-route; do
  BASE_BACKENDS=$(kubectl -n staging get httproute "${base_rt}" -o jsonpath='{.spec.rules[*].backendRefs[*].name}')
  if printf '%s' "${BASE_BACKENDS}" | grep -q "nx-pr-42"; then
    echo "FAIL: baseline HTTPRoute ${base_rt} was mutated!" >&2
    exit 1
  fi
done
kubectl -n staging get httproute web-route-hdr-nx-pr-42
kubectl -n staging get httproute api-route-hdr-nx-pr-42
kubectl -n staging get httproute api-mesh-nx-pr-42

# Random routing token + CompletedHooks recorded
HEADER_VAL=$(kubectl -n staging get previewenvironment nx-pr-42 -o jsonpath='{.metadata.annotations.klados\.io/header-token}')
if [ -z "${HEADER_VAL}" ]; then
  echo "FAIL: expected klados.io/header-token annotation to be populated by default!" >&2
  exit 1
fi
COMPLETED_HOOKS=$(kubectl -n staging get previewenvironment nx-pr-42 -o jsonpath='{.status.completedHooks[*]}')
assert_contains "${COMPLETED_HOOKS}" "pre:profile:seed-nx" "status.completedHooks"

echo "==> Verifying live HTTP traffic on api-nx-pr-42 (PR code, locked SWEEP_ENABLED=false, hook-rendered ConfigMap, real Redis AUTH/SET/GET, real Postgres handshake, unswapped baseline billing)..."
API_RESP=$(port_forward_get "api-nx-pr-42" 18081 "/info")
assert_contains "${API_RESP}" "__HTTP_STATUS__:200" "api-nx-pr-42 HTTP 200"
assert_contains "${API_RESP}" '"version": "pr-42"' "api PR version"
assert_contains "${API_RESP}" '"sweepEnabled": "false"' "locked ServiceProfile SWEEP_ENABLED=false"
assert_contains "${API_RESP}" '"seedTagEnv": "nx-seeded-nx-pr-42"' "preProvision hook output env"
assert_contains "${API_RESP}" '"seedTag": "nx-seeded-nx-pr-42"' "HookOutput rendered in cloned ConfigMap"
assert_contains "${API_RESP}" '"previewName": "nx-pr-42"' "PreviewName rendered in cloned ConfigMap"
assert_contains "${API_RESP}" '"value": "pong-pr-42"' "real ephemeral Redis AUTH+SET+GET"
assert_contains "${API_RESP}" '"host": "pg-ephem-nx-pr-42.staging.svc"' "real ephemeral Postgres handshake"
assert_contains "${API_RESP}" '"sslReply":' "real Postgres wire SSLRequest reply"
assert_contains "${API_RESP}" '"service": "billing"' "api -> baseline billing call"
assert_contains "${API_RESP}" '"version": "baseline"' "unswapped baseline billing version"

echo "==> Verifying live HTTP traffic on web-nx-pr-42 -> api-nx-pr-42 (rewriteServiceUrls) -> baseline billing..."
WEB_RESP=$(port_forward_get "web-nx-pr-42" 18082 "/")
assert_contains "${WEB_RESP}" "__HTTP_STATUS__:200" "web-nx-pr-42 HTTP 200"
assert_contains "${WEB_RESP}" '"service": "web"' "web service"
assert_contains "${WEB_RESP}" '"apiURL": "http://api-nx-pr-42.staging.svc:80"' "rewritten API_URL to preview service"
assert_contains "${WEB_RESP}" '"service": "api"' "web -> preview api response"
assert_contains "${WEB_RESP}" '"seedTag": "nx-seeded-nx-pr-42"' "web received preview api hook ConfigMap"
assert_contains "${WEB_RESP}" '"version": "baseline"' "web -> preview api -> baseline billing chain"

echo "==> Verifying worker-nx-pr-42 received locked SWEEP_ENABLED=false + DB/Redis URLs..."
WORKER_LOGS=$(./bin/klados logs nx-pr-42 --namespace staging --service worker)
assert_contains "${WORKER_LOGS}" '"service":"worker"' "worker logs"
assert_contains "${WORKER_LOGS}" '"version":"pr-42"' "worker PR version"
assert_contains "${WORKER_LOGS}" '"sweepEnabled":"false"' "worker locked SWEEP_ENABLED=false"
assert_contains "${WORKER_LOGS}" '"hasDatabaseURL":true' "worker DATABASE_URL"
assert_contains "${WORKER_LOGS}" '"hasRedisURL":true' "worker REDIS_URL"

echo "==> Verifying klados-proxy auth (401 without token, 200 with bearer token + W3C baggage injection & anti-spoofing)..."
PROXY_401=$(port_forward_get "klados-proxy" 18083 "/" -H "Host: nx-pr-42.preview.staging.local")
assert_contains "${PROXY_401}" "__HTTP_STATUS__:401" "klados-proxy rejects unauthenticated request"

PROXY_200=$(port_forward_get "klados-proxy" 18083 "/" \
  -H "Host: nx-pr-42.preview.staging.local" \
  -H "Authorization: Bearer e2e-secret-token" \
  -H "baggage: tenant=acme,klados-preview=spoofed-other")
assert_contains "${PROXY_200}" "__HTTP_STATUS__:200" "klados-proxy authenticated 200"
assert_contains "${PROXY_200}" "tenant=acme" "klados-proxy preserves existing baggage"
assert_contains "${PROXY_200}" "klados-preview=${HEADER_VAL}" "klados-proxy injects real preview token"
if printf '%s' "${PROXY_200}" | grep -qF "spoofed-other"; then
  echo "FAIL: klados-proxy allowed spoofed baggage token through!" >&2
  exit 1
fi
LAST_ACTIVE=$(kubectl -n staging get previewenvironment nx-pr-42 -o jsonpath='{.metadata.annotations.klados\.io/last-active-at}')
if [ -z "${LAST_ACTIVE}" ]; then
  echo "FAIL: expected klados-proxy to patch klados.io/last-active-at annotation" >&2
  exit 1
fi

echo "==> Verifying baseline web/api remain completely untouched..."
BASE_WEB=$(port_forward_get "web" 18084 "/")
assert_contains "${BASE_WEB}" '"version": "baseline"' "baseline web untouched"
assert_contains "${BASE_WEB}" '"apiURL": "http://api.staging.svc:80"' "baseline web still points to baseline api"

echo "==> Verifying klados status, list, and renew..."
./bin/klados status nx-pr-42 --namespace staging --json | grep -q '"phase": "Ready"'
./bin/klados list --namespace staging | grep -q "nx-pr-42"
./bin/klados renew nx-pr-42 --namespace staging --ttl 2h --json | grep -q '"ttl": "2h"'

echo "==> Verifying teardown runs postTeardown hook and cleans up ALL preview resources..."
./bin/klados down nx-pr-42 --namespace staging --wait --timeout 180s

for gone in \
  "deployment/web-nx-pr-42" \
  "deployment/api-nx-pr-42" \
  "deployment/worker-nx-pr-42" \
  "deployment/pg-ephem-nx-pr-42" \
  "deployment/redis-prev-nx-pr-42" \
  "httproute/web-route-hdr-nx-pr-42" \
  "httproute/api-route-hdr-nx-pr-42" \
  "httproute/api-mesh-nx-pr-42"; do
  if kubectl -n staging get "${gone}" 2>/dev/null; then
    echo "FAIL: preview resource ${gone} still exists after teardown!" >&2
    exit 1
  fi
done

echo "==> [Postgres 18 E2E] Verifying pg18-reflink (serial + identity + non-public schema - P14) and ephemeral-schema copyMode:schema (pgmigrations - P16)..."
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: staging-pg-superuser
  namespace: staging
type: Opaque
stringData:
  username: postgres
  password: e2e-pg-super-password
---
apiVersion: v1
kind: Secret
metadata:
  name: staging-pg-app
  namespace: staging
type: Opaque
stringData:
  username: postgres
  password: e2e-pg-super-password
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: staging-pg
  namespace: staging
spec:
  replicas: 1
  selector:
    matchLabels:
      app: staging-pg
  template:
    metadata:
      labels:
        app: staging-pg
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 70
        runAsGroup: 70
        fsGroup: 70
      containers:
        - name: postgres
          image: postgres:18-alpine
          env:
            - name: POSTGRES_USER
              value: postgres
            - name: POSTGRES_PASSWORD
              value: e2e-pg-super-password
            - name: PGDATA
              value: /var/lib/postgresql/data/pgdata
          ports:
            - containerPort: 5432
          volumeMounts:
            - name: data
              mountPath: /var/lib/postgresql/data
          readinessProbe:
            tcpSocket:
              port: 5432
            initialDelaySeconds: 2
            periodSeconds: 2
      volumes:
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: staging-pg-rw
  namespace: staging
spec:
  selector:
    app: staging-pg
  ports:
    - port: 5432
      targetPort: 5432
EOF
kubectl -n staging rollout status deployment/staging-pg --timeout=180s

# Seed app_template with serial column (pgmigrations), identity column in non-public schema (events.audit_log), and a standalone sequence.
kubectl -n staging exec deploy/staging-pg -- sh -eu -c '
  export PGPASSWORD=e2e-pg-super-password
  psql -U postgres -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE app_template;"
  psql -U postgres -d app_template -v ON_ERROR_STOP=1 <<EOSQL
CREATE TABLE public.pgmigrations (id serial PRIMARY KEY, name text NOT NULL);
INSERT INTO public.pgmigrations (name) VALUES ('\''001_init'\'');
CREATE SEQUENCE public.custom_counter;
CREATE SCHEMA events;
CREATE TABLE events.audit_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, msg text NOT NULL);
INSERT INTO events.audit_log (msg) VALUES ('\''hello'\'');
EOSQL
'

./bin/klados up pg-reflink-e2e \
  --namespace staging \
  --swap "web=klados-nx/web:pr-42" \
  --pg-mode pg18-reflink \
  --pg-cluster staging-pg \
  --pg-template-db app_template \
  --no-redis \
  --ttl 1h \
  --wait \
  --timeout 180s \
  --json

# Verify preview least-privilege role owns tables, serial/identity sequences, and non-public schemas (P14)!
REFLINK_PASS=$(kubectl -n staging get secret prev-pg-role-pg-reflink-e2e -o jsonpath='{.data.password}' | base64 -d)
kubectl -n staging exec deploy/staging-pg -- env PGPASSWORD="${REFLINK_PASS}" \
  psql -h 127.0.0.1 -U prev_role_pg_reflink_e2e -d prev_pg_reflink_e2e -v ON_ERROR_STOP=1 \
  -c "ALTER TABLE public.pgmigrations ADD COLUMN verified boolean DEFAULT true;" \
  -c "ALTER TABLE events.audit_log ADD COLUMN extra text;" \
  -c "SELECT nextval('public.custom_counter');"

./bin/klados down pg-reflink-e2e --namespace staging --wait --timeout 120s

# Verify ephemeral-schema copyMode:schema automatically copies pgmigrations rows (P16) and starts cleanly as non-root (P17)!
./bin/klados up pg-schema-e2e \
  --namespace staging \
  --swap "web=klados-nx/web:pr-42" \
  --pg-mode ephemeral-schema \
  --pg-copy-mode schema \
  --pg-cluster staging-pg \
  --pg-template-db app_template \
  --no-redis \
  --ttl 1h \
  --wait \
  --timeout 180s \
  --json

EPHEM_PASS=$(kubectl -n staging get secret pg-ephem-auth-pg-schema-e2e -o jsonpath='{.data.password}' | base64 -d)
MIG_ROWS=$(kubectl -n staging exec deploy/pg-ephem-pg-schema-e2e -- env PGPASSWORD="${EPHEM_PASS}" \
  psql -h 127.0.0.1 -U klados -d app_template -tAc "SELECT name FROM public.pgmigrations;")
assert_contains "${MIG_ROWS}" "001_init" "ephemeral-schema copies pgmigrations rows (P16)"

./bin/klados down pg-schema-e2e --namespace staging --wait --timeout 120s

echo "==> Nx monorepo + Postgres 18 E2E suite passed!"
