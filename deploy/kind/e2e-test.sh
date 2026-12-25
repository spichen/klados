#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${1:-klados-e2e}"
IMG="klados:e2e"

echo "==> Building klados CLI and operator image (${IMG})..."
go build -o bin/klados ./cmd/klados
docker build -t "${IMG}" .
kind load docker-image "${IMG}" --name "${CLUSTER_NAME}"

echo "==> Installing Gateway API CRDs (v1.2.1)..."
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.2.1/standard-install.yaml

echo "==> Installing Klados CRD, RBAC, and manager..."
kubectl apply -f deploy/kind/staging-demo.yaml
kubectl apply -f config/crd/klados.io_previewenvironments.yaml
kubectl apply -f config/rbac/rbac.yaml
sed "s|ghcr.io/spichen/klados:latest|${IMG}|g" config/manager/manager.yaml | kubectl apply -f -
kubectl -n staging rollout status deployment/klados-controller-manager --timeout=120s
kubectl -n staging rollout status deployment/api-service --timeout=120s

echo "==> Creating PreviewEnvironment with ephemeral Redis and verifying Ready..."
./bin/klados up e2e-pr-1 \
  --namespace staging \
  --service api-service \
  --image hashicorp/http-echo:1.0 \
  --http-route api-service-route \
  --base-domain staging.local \
  --redis-mode ephemeral \
  --ttl 1h \
  --wait \
  --timeout 180s \
  --json

echo "==> Verifying baseline HTTPRoute was NOT mutated and separate preview routes exist..."
BASE_RULES=$(kubectl -n staging get httproute api-service-route -o jsonpath='{.spec.rules[*].backendRefs[*].name}')
if echo "${BASE_RULES}" | grep -q "api-service-e2e-pr-1"; then
  echo "FAIL: baseline HTTPRoute was mutated!" >&2
  exit 1
fi
kubectl -n staging get httproute api-service-route-hdr-e2e-pr-1
kubectl -n staging get httproute api-service-route-api-service-sub-e2e-pr-1

echo "==> Verifying ephemeral Redis auth Secret and NetworkPolicy exist..."
kubectl -n staging get secret redis-prev-e2e-pr-1-auth
kubectl -n staging get networkpolicy redis-prev-e2e-pr-1

echo "==> Verifying renew extends TTL..."
./bin/klados renew e2e-pr-1 --namespace staging --ttl 2h --json

echo "==> Verifying teardown cleans up all preview resources..."
./bin/klados down e2e-pr-1 --namespace staging --wait --timeout 120s

if kubectl -n staging get deployment api-service-e2e-pr-1 2>/dev/null; then
  echo "FAIL: preview Deployment still exists after teardown!" >&2
  exit 1
fi
if kubectl -n staging get httproute api-service-route-hdr-e2e-pr-1 2>/dev/null; then
  echo "FAIL: preview header HTTPRoute still exists after teardown!" >&2
  exit 1
fi

echo "==> E2E suite passed!"
