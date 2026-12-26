package manifestdiff

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const baseChartYAML = `
apiVersion: v1
kind: ServiceAccount
metadata:
  name: api-sa
  labels:
    helm.sh/chart: app-1.0.0
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: api-role
  labels:
    helm.sh/chart: app-1.0.0
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get"]
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: web-config
data:
  theme: light
  old_flag: "1"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
  labels:
    helm.sh/chart: app-1.0.0
spec:
  selector:
    matchLabels:
      app: api
  template:
    metadata:
      labels:
        app: api
        helm.sh/chart: app-1.0.0
      annotations:
        keep-me: "yes"
        remove-me: "bye"
    spec:
      serviceAccountName: api-sa
      containers:
        - name: api
          image: ghcr.io/org/api:v1
          args: ["--serve"]
          ports:
            - name: http
              containerPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: api-svc
spec:
  selector:
    app: api
  ports:
    - name: http
      port: 80
      targetPort: 8080
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
spec:
  selector:
    matchLabels:
      app: web
  template:
    metadata:
      labels:
        app: web
    spec:
      containers:
        - name: web
          image: ghcr.io/org/web:v1
          envFrom:
            - configMapRef:
                name: web-config
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: app-route
spec:
  parentRefs:
    - name: main-gw
  hostnames:
    - staging.example.com
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /api
      backendRefs:
        - name: api-svc
          port: 80
`

const headChartYAML = `
apiVersion: v1
kind: ServiceAccount
metadata:
  name: api-sa
  labels:
    helm.sh/chart: app-1.1.0
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: api-role
  labels:
    helm.sh/chart: app-1.1.0
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: extra-cluster-role
rules:
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["list"]
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: web-config
data:
  theme: dark
  new_flag: "true"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: orders-config
data:
  currency: USD
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
  labels:
    helm.sh/chart: app-1.1.0
spec:
  selector:
    matchLabels:
      app: api
  template:
    metadata:
      labels:
        app: api
        helm.sh/chart: app-1.1.0
      annotations:
        keep-me: "yes"
        added-ann: "hi"
    spec:
      serviceAccountName: api-sa
      containers:
        - name: api
          image: ghcr.io/org/api:v1
          args: ["--serve", "--metrics"]
          ports:
            - name: http
              containerPort: 8080
            - name: metrics
              containerPort: 9090
          livenessProbe:
            httpGet:
              path: /healthz
              port: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: api-svc
spec:
  selector:
    app: api
  ports:
    - name: http
      port: 80
      targetPort: 8080
    - name: metrics
      port: 9090
      targetPort: 9090
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
spec:
  selector:
    matchLabels:
      app: web
  template:
    metadata:
      labels:
        app: web
    spec:
      containers:
        - name: web
          image: ghcr.io/org/web:v1
          envFrom:
            - configMapRef:
                name: web-config
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders
spec:
  selector:
    matchLabels:
      app: orders
  template:
    metadata:
      labels:
        app: orders
    spec:
      containers:
        - name: orders
          image: ghcr.io/org/orders:placeholder
          ports:
            - name: http
              containerPort: 8081
---
apiVersion: v1
kind: Service
metadata:
  name: orders
spec:
  selector:
    app: orders
  ports:
    - name: http
      port: 8081
      targetPort: 8081
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: app-route
spec:
  parentRefs:
    - name: main-gw
  hostnames:
    - staging.example.com
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /api
      backendRefs:
        - name: api-svc
          port: 80
    - matches:
        - path:
            type: PathPrefix
            value: /orders
      backendRefs:
        - name: orders
          port: 8081
`

func TestComputeDiffComprehensive(t *testing.T) {
	base, err := ParseYAML([]byte(baseChartYAML), "staging")
	if err != nil {
		t.Fatalf("parse base: %v", err)
	}
	head, err := ParseYAML([]byte(headChartYAML), "staging")
	if err != nil {
		t.Fatalf("parse head: %v", err)
	}

	diff, err := ComputeDiff(base, head)
	if err != nil {
		t.Fatalf("ComputeDiff: %v", err)
	}

	// 1. Verify patched, new, and ConfigMap-triggered workloads.
	if len(diff.Summary.PatchedWorkloads) != 1 || diff.Summary.PatchedWorkloads[0] != "api" {
		t.Fatalf("expected PatchedWorkloads=[api], got %v", diff.Summary.PatchedWorkloads)
	}
	if len(diff.Summary.NewWorkloads) != 1 || diff.Summary.NewWorkloads[0] != "orders" {
		t.Fatalf("expected NewWorkloads=[orders], got %v", diff.Summary.NewWorkloads)
	}
	if len(diff.Summary.ConfigMapTriggeredWorkloads) != 1 || diff.Summary.ConfigMapTriggeredWorkloads[0] != "web" {
		t.Fatalf("expected ConfigMapTriggeredWorkloads=[web], got %v", diff.Summary.ConfigMapTriggeredWorkloads)
	}

	// 2. Verify untouched Role & ServiceAccount (with helm.sh/chart bump only) produced ZERO false warnings,
	// while the newly added ClusterRole IS reported in Unsupported!
	if len(diff.Summary.Unsupported) != 1 {
		t.Fatalf("expected exactly 1 unsupported change (ClusterRole), got %+v", diff.Summary.Unsupported)
	}
	if diff.Summary.Unsupported[0].Kind != "ClusterRole" || diff.Summary.Unsupported[0].Name != "extra-cluster-role" {
		t.Fatalf("unexpected unsupported change: %+v", diff.Summary.Unsupported[0])
	}

	// 3. Verify ConfigMap overrides include both modified web-config (with RemoveKeys) and new orders-config.
	cmByName := map[string]previewv1alpha1.ConfigMapOverride{}
	for _, cm := range diff.ConfigMapOverrides {
		cmByName[cm.Name] = cm
	}
	if cmByName["web-config"].Data["theme"] != "dark" || cmByName["web-config"].Data["new_flag"] != "true" {
		t.Fatalf("unexpected web-config diff: %+v", cmByName["web-config"])
	}
	if len(cmByName["web-config"].RemoveKeys) != 1 || cmByName["web-config"].RemoveKeys[0] != "old_flag" {
		t.Fatalf("expected old_flag in RemoveKeys, got %v", cmByName["web-config"].RemoveKeys)
	}
	if cmByName["orders-config"].Data["currency"] != "USD" {
		t.Fatalf("expected new orders-config, got %+v", cmByName["orders-config"])
	}

	// 4. Verify api ServiceOverride has PodSpecPatch (without serviceAccountName), annotations diff,
	// ServiceName=api-svc (matched by selector!), and Service port overrides.
	svcByName := map[string]previewv1alpha1.ServiceOverride{}
	for _, s := range diff.Services {
		svcByName[s.TargetService] = s
	}
	apiSvc := svcByName["api"]
	if apiSvc.ServiceName != "api-svc" {
		t.Fatalf("expected api ServiceName=api-svc, got %q", apiSvc.ServiceName)
	}
	if apiSvc.Manifest == nil || apiSvc.Manifest.PodSpecPatch == nil {
		t.Fatalf("expected api PodSpecPatch")
	}
	if strings.Contains(string(apiSvc.Manifest.PodSpecPatch.Raw), "serviceAccountName") {
		t.Fatalf("unchanged serviceAccountName must not appear in PodSpecPatch: %s", string(apiSvc.Manifest.PodSpecPatch.Raw))
	}
	if apiSvc.Manifest.PodAnnotations["added-ann"] != "hi" || len(apiSvc.Manifest.RemovePodAnnotations) != 1 || apiSvc.Manifest.RemovePodAnnotations[0] != "remove-me" {
		t.Fatalf("unexpected api annotation diff: added=%v removed=%v", apiSvc.Manifest.PodAnnotations, apiSvc.Manifest.RemovePodAnnotations)
	}
	if apiSvc.Manifest.Service == nil || len(apiSvc.Manifest.Service.Ports) != 2 {
		t.Fatalf("expected api Service override with 2 ports, got %+v", apiSvc.Manifest.Service)
	}

	// 5. Verify HTTPRoute override captured updated app-route with 2 rules.
	if len(diff.HTTPRouteOverrides) != 1 || diff.HTTPRouteOverrides[0].Name != "app-route" || len(diff.HTTPRouteOverrides[0].Rules) != 2 {
		t.Fatalf("expected app-route override with 2 rules, got %+v", diff.HTTPRouteOverrides)
	}

	// 6. Verify ApplyDiffToSpec merges explicit --swap images (including overriding placeholder image on new workload).
	spec := &previewv1alpha1.PreviewEnvironmentSpec{
		BaseNamespace: "staging",
		Services: []previewv1alpha1.ServiceOverride{
			{TargetService: "api", Image: "ghcr.io/org/api:pr-99"},
			{TargetService: "orders", Image: "ghcr.io/org/orders:pr-99"},
		},
	}
	ApplyDiffToSpec(spec, diff)
	if len(spec.Services) != 3 {
		t.Fatalf("expected 3 merged services (api, orders, web), got %d", len(spec.Services))
	}
	if spec.Services[1].Manifest == nil || spec.Services[1].Manifest.PodTemplate.Spec.Containers[0].Image != "ghcr.io/org/orders:pr-99" {
		t.Fatalf("expected --swap image applied to new orders PodTemplate, got %+v", spec.Services[1].Manifest)
	}
	if spec.Routing == nil || len(spec.Routing.HTTPRouteOverrides) != 1 {
		t.Fatalf("expected HTTPRouteOverrides merged into spec.Routing")
	}
}

func TestFetchLiveBaselineNormalizesDefaults(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = gatewayv1.Install(scheme)

	termSec := int64(30)
	liveDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyAlways,
					DNSPolicy:                     corev1.DNSClusterFirst,
					SchedulerName:                 corev1.DefaultSchedulerName,
					TerminationGracePeriodSeconds: &termSec,
					SecurityContext:               &corev1.PodSecurityContext{},
					Containers: []corev1.Container{
						{
							Name:                     "api",
							Image:                    "ghcr.io/org/api:v1",
							ImagePullPolicy:          corev1.PullIfNotPresent,
							TerminationMessagePath:   corev1.TerminationMessagePathDefault,
							TerminationMessagePolicy: corev1.TerminationMessageReadFile,
							Ports:                    []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}},
						},
					},
				},
			},
		},
	}
	liveSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080), Protocol: corev1.ProtocolTCP}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(liveDep, liveSvc).Build()

	// Rendered PR manifest has identical spec (just without K8s API-server defaults).
	headYAML := `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
spec:
  template:
    spec:
      containers:
        - name: api
          image: ghcr.io/org/api:v1
          ports:
            - name: http
              containerPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: api
spec:
  ports:
    - name: http
      port: 80
      targetPort: 8080
`
	head, err := ParseYAML([]byte(headYAML), "staging")
	if err != nil {
		t.Fatal(err)
	}
	base, err := FetchLiveBaseline(ctx, c, "staging", head)
	if err != nil {
		t.Fatal(err)
	}
	diff, err := ComputeDiff(base, head)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Summary.HasChanges() {
		t.Fatalf("expected zero diff after normalizing K8s defaults, got %+v", diff.Summary)
	}
}

func TestRenderHelmChartAndGitRef(t *testing.T) {
	// Create a fake helm binary that emits YAML based on chart files so the test runs without external helm installed.
	tmp := t.TempDir()
	fakeHelm := filepath.Join(tmp, "helm")
	script := `#!/bin/sh
# Usage: helm template <release> <chart> ...
chart="$3"
cat "$chart/rendered.yaml"
`
	if err := os.WriteFile(fakeHelm, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	// Create a tiny git repo with two commits modifying the chart.
	repo := filepath.Join(tmp, "repo")
	chartDir := filepath.Join(repo, "charts", "app")
	if err := os.MkdirAll(chartDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v: %s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(chartDir, "rendered.yaml"), []byte(baseChartYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "base")

	// Update chart in working tree (PR branch).
	if err := os.WriteFile(filepath.Join(chartDir, "rendered.yaml"), []byte(headChartYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// Chdir into repo so RenderHelmChartAtGitRef finds the git root.
	origWD, _ := os.Getwd()
	if err := os.Chdir(repo); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(origWD) }()

	opts := HelmRenderOptions{
		ChartPath:  filepath.Join("charts", "app"),
		Namespace:  "staging",
		HelmBinary: fakeHelm,
	}
	baseBytes, err := RenderHelmChartAtGitRef(context.Background(), "main", opts)
	if err != nil {
		t.Fatalf("RenderHelmChartAtGitRef: %v", err)
	}
	headBytes, err := RenderHelmChart(context.Background(), opts)
	if err != nil {
		t.Fatalf("RenderHelmChart: %v", err)
	}

	baseSet, err := ParseYAML(baseBytes, "staging")
	if err != nil {
		t.Fatal(err)
	}
	headSet, err := ParseYAML(headBytes, "staging")
	if err != nil {
		t.Fatal(err)
	}
	diff, err := ComputeDiff(baseSet, headSet)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.Summary.PatchedWorkloads) != 1 || len(diff.Summary.NewWorkloads) != 1 {
		t.Fatalf("expected 1 patched + 1 new workload from git-ref helm diff, got %+v", diff.Summary)
	}
}
