#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${1:-klados}"
IMG="${IMG:-klados:dev}"

echo "==> Creating kind cluster: ${CLUSTER_NAME}"
if ! kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  kind create cluster --name "${CLUSTER_NAME}"
fi

echo "==> Installing Gateway API CRDs (v1.2.1)"
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.2.1/standard-install.yaml

echo "==> Installing PreviewEnvironment CRD"
kubectl apply -f config/crd/klados.dev_previewenvironments.yaml

echo "==> Creating staging namespace and demo workloads (api-service, redis, HTTPRoute)"
kubectl apply -f deploy/kind/staging-demo.yaml

echo "==> Building and loading operator image (${IMG})"
docker build -t "${IMG}" .
kind load docker-image "${IMG}" --name "${CLUSTER_NAME}"

echo "==> Deploying klados controller manager"
kubectl apply -f config/rbac/rbac.yaml
kubectl apply -f config/manager/manager.yaml
kubectl -n staging set image deployment/klados-controller-manager manager="${IMG}"
kubectl -n staging rollout status deployment/klados-controller-manager --timeout=120s

echo ""
echo "Local kind environment is ready! Try:"
echo "  make build-cli"
echo "  ./bin/klados up pr-42 -n staging -s api-service -i hashicorp/http-echo:0.2.3 \\"
echo "    --http-route api-service-route --base-domain staging.local \\"
echo "    --redis-service staging-redis --wait --json"
