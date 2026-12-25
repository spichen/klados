#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CRD_DIR="${ROOT_DIR}/config/crd"
OUT_FILE="${1:-${ROOT_DIR}/site/install.yaml}"
IMAGE="${KLADOS_IMAGE:-ghcr.io/spichen/klados:latest}"

cat > "${OUT_FILE}" <<EOF
# Klados Kubernetes Operator — Single-File Cluster Installer
# Generated from config/crd/*.yaml
# Usage: kubectl apply -f https://klados.io/install.yaml
---
apiVersion: v1
kind: Namespace
metadata:
  name: klados-system
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/part-of: klados
EOF

for crd in "${CRD_DIR}"/*.yaml; do
  printf '\n---\n' >> "${OUT_FILE}"
  cat "${crd}" >> "${OUT_FILE}"
done

cat >> "${OUT_FILE}" <<EOF
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: klados-controller-manager
  namespace: klados-system
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/component: operator
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: klados-manager
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/component: operator
rules:
  - apiGroups: ["klados.io"]
    resources: ["previewenvironments"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["klados.io"]
    resources: ["previewenvironments/status", "previewenvironments/finalizers"]
    verbs: ["get", "update", "patch"]
  - apiGroups: ["klados.io"]
    resources: ["serviceprofiles", "kladospolicies", "kladosclusterpolicies"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["apps"]
    resources: ["deployments", "statefulsets"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["services", "secrets", "configmaps", "persistentvolumeclaims", "pods", "pods/log"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create", "patch"]
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["networking.k8s.io"]
    resources: ["networkpolicies"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["gateway.networking.k8s.io"]
    resources: ["httproutes"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["gateway.networking.k8s.io"]
    resources: ["gateways"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["postgresql.cnpg.io"]
    resources: ["clusters"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["snapshot.storage.k8s.io"]
    resources: ["volumesnapshots"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["external-secrets.io"]
    resources: ["secretstores", "externalsecrets"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["external-secrets.io"]
    resources: ["clustersecretstores"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: klados-manager
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/component: operator
subjects:
  - kind: ServiceAccount
    name: klados-controller-manager
    namespace: klados-system
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: klados-manager
---
# Least-privilege ClusterRole for CI pipelines and AI coding agents.
# Bind via RoleBinding in your staging namespace to scope access cleanly.
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: klados-agent
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/component: agent-rbac
rules:
  - apiGroups: ["klados.io"]
    resources: ["previewenvironments"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["pods", "pods/log"]
    verbs: ["get", "list", "watch"]
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: klados-controller-manager
  namespace: klados-system
  labels:
    app.kubernetes.io/name: klados
    app.kubernetes.io/component: operator
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: klados
      app.kubernetes.io/component: operator
  template:
    metadata:
      labels:
        app.kubernetes.io/name: klados
        app.kubernetes.io/component: operator
    spec:
      serviceAccountName: klados-controller-manager
      terminationGracePeriodSeconds: 10
      securityContext:
        runAsNonRoot: true
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: manager
          image: ${IMAGE}
          imagePullPolicy: IfNotPresent
          args:
            - --leader-elect
            - --health-probe-bind-address=:8081
          ports:
            - containerPort: 8080
              name: metrics
              protocol: TCP
            - containerPort: 8081
              name: health
              protocol: TCP
          livenessProbe:
            httpGet:
              path: /healthz
              port: 8081
            initialDelaySeconds: 10
            periodSeconds: 20
          readinessProbe:
            httpGet:
              path: /readyz
              port: 8081
            initialDelaySeconds: 5
            periodSeconds: 10
          resources:
            requests:
              cpu: 50m
              memory: 64Mi
            limits:
              cpu: 500m
              memory: 256Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
EOF

echo "Generated ${OUT_FILE} (image: ${IMAGE})"
