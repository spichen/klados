package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// TestRouting_PreservesFiltersPathsDenyRulesPortsAndSharedRouteNoCollision covers R1, R2, R3, R4, R8, R9, R10.
func TestRouting_PreservesFiltersPathsDenyRulesPortsAndSharedRouteNoCollision(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	replicas := int32(1)
	mkWorkload := func(name string, port int32) (*appsv1.Deployment, *corev1.Service) {
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "reg/" + name + ":staging"}}},
				},
			},
		}
		s := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": name},
				Ports: []corev1.ServicePort{
					{Name: "metrics", Port: 9090},
					{Name: "http", Port: port},
				},
			},
		}
		return d, s
	}

	webD, webS := mkWorkload("web", 3000)
	coreD, coreS := mkWorkload("core", 8080)

	// HTTP-only Gateway listener to verify R10 scheme derivation.
	gw := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-gw", Namespace: "staging"},
		Spec: gatewayv1.GatewaySpec{
			Listeners: []gatewayv1.Listener{
				{Name: "http", Protocol: gatewayv1.HTTPProtocolType, Port: 80},
			},
		},
	}

	prefixType := gatewayv1.PathMatchPathPrefix
	pRoot := "/"
	pAPI := "/api"
	pInternal := "/api/v1/internal"
	port3000 := gatewayv1.PortNumber(3000)
	port8080 := gatewayv1.PortNumber(8080)
	status403 := 403

	// Shared baseline HTTPRoute with JWT/tenant filter on /api, deny filter on /api/v1/internal, and / -> web.
	sharedRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-ingress", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gw"}}},
			Hostnames:       []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefixType, Value: &pInternal}}},
					Filters: []gatewayv1.HTTPRouteFilter{
						{
							Type: gatewayv1.HTTPRouteFilterRequestRedirect,
							RequestRedirect: &gatewayv1.HTTPRequestRedirectFilter{
								StatusCode: &status403,
							},
						},
					},
				},
				{
					Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefixType, Value: &pAPI}}},
					Filters: []gatewayv1.HTTPRouteFilter{
						{
							Type: gatewayv1.HTTPRouteFilterRequestHeaderModifier,
							RequestHeaderModifier: &gatewayv1.HTTPHeaderFilter{
								Set: []gatewayv1.HTTPHeader{{Name: "X-Tenant-Id", Value: "from-jwt"}},
							},
						},
					},
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "core", Port: &port8080}}},
					},
				},
				{
					Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefixType, Value: &pRoot}}},
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "web", Port: &port3000}}},
					},
				},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-12", Namespace: "staging", CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "web", Image: "reg/web:mr-12", HTTPRouteRef: "staging-ingress"},
				{TargetService: "core", Image: "reg/core:mr-12", HTTPRouteRef: "staging-ingress"},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:       previewv1alpha1.RoutingModeBoth,
				BaseDomain: "staging.example.com",
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(webD, webS, coreD, coreS, gw, sharedRoute, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-12"}}
	ctx := context.Background()

	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// Verify baseline route was NEVER mutated (R4).
	baseCheck := &gatewayv1.HTTPRoute{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-ingress"}, baseCheck)
	if len(baseCheck.Spec.Rules) != 3 {
		t.Fatalf("baseline route mutated: got %d rules", len(baseCheck.Spec.Rules))
	}

	// Verify header HTTPRoute preserves /api path (R2), X-Tenant-Id filter (R1), port 8080 (R9, NOT first port 9090!), and adds header match!
	hdrRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-ingress-hdr-mr-12"}, hdrRoute); err != nil {
		t.Fatalf("get header route: %v", err)
	}
	if len(hdrRoute.Spec.Rules) != 2 {
		t.Fatalf("expected 2 header rules (core + web), got %d", len(hdrRoute.Spec.Rules))
	}
	gotPreview := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, gotPreview)
	expectedHdrVal := gotPreview.EffectiveHeaderValue()
	apiRule := hdrRoute.Spec.Rules[0]
	if *apiRule.Matches[0].Path.Value != "/api" || len(apiRule.Matches[0].Headers) != 1 || apiRule.Matches[0].Headers[0].Value != expectedHdrVal {
		t.Fatalf("expected /api + x-preview-id=%s match (R2, S3), got %+v", expectedHdrVal, apiRule.Matches)
	}
	if len(apiRule.Filters) != 1 || apiRule.Filters[0].RequestHeaderModifier.Set[0].Name != "X-Tenant-Id" {
		t.Fatalf("expected X-Tenant-Id filter preserved (R1), got %+v", apiRule.Filters)
	}
	if string(apiRule.BackendRefs[0].Name) != "core-mr-12" || *apiRule.BackendRefs[0].Port != 8080 {
		t.Fatalf("expected backend core-mr-12:8080 (R9), got %+v", apiRule.BackendRefs[0])
	}

	// Verify unified subdomain HTTPRoute (R3, R8) preserves ALL 3 rules including /api/v1/internal deny filter (R1)!
	subRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-ingress-sub-mr-12"}, subRoute); err != nil {
		t.Fatalf("get unified subdomain route: %v", err)
	}
	if len(subRoute.Spec.Hostnames) != 1 || string(subRoute.Spec.Hostnames[0]) != "mr-12.staging.example.com" {
		t.Fatalf("expected unified hostname mr-12.staging.example.com (R8), got %+v", subRoute.Spec.Hostnames)
	}
	if len(subRoute.Spec.Rules) != 3 {
		t.Fatalf("expected all 3 baseline rules (including /api/v1/internal deny rule) on subdomain route (R1), got %d", len(subRoute.Spec.Rules))
	}
	if *subRoute.Spec.Rules[0].Matches[0].Path.Value != "/api/v1/internal" || len(subRoute.Spec.Rules[0].Filters) != 1 {
		t.Fatalf("expected /api/v1/internal deny rule preserved on subdomain route (R1)")
	}
	if string(subRoute.Spec.Rules[1].BackendRefs[0].Name) != "core-mr-12" || string(subRoute.Spec.Rules[2].BackendRefs[0].Name) != "web-mr-12" {
		t.Fatalf("expected both backends rewritten on unified subdomain route")
	}

	// Verify HTTP scheme derived from Gateway listener (R10).
	updated := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, updated)
	if updated.Status.PreviewURL != "http://mr-12.staging.example.com" {
		t.Fatalf("expected http:// derived from Gateway listener (R10), got %s", updated.Status.PreviewURL)
	}
}

// TestWorkloadCloning_InitContainersVolumesConfigMapsNetworkPoliciesAnnotationsEnvOverrides covers W1, W2, W5, W6, W7, W8, W9, R5.
func TestWorkloadCloning_InitContainersVolumesConfigMapsNetworkPoliciesAnnotationsEnvOverrides(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	replicas := int32(1)
	baseCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "substrate-config", Namespace: "staging"},
		Data: map[string]string{
			"setup.yaml": "core_url: http://core:8080",
			"keep.txt":   "untouched",
		},
	}
	baselineDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "core"},
					Annotations: map[string]string{
						"prometheus.io/scrape":              "true",
						"kubectl.kubernetes.io/restartedAt": "2026-01-01T00:00:00Z",
						"custom.io/drop-me":                 "yes",
					},
				},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{
							Name:  "migrate",
							Image: "reg/core:staging", // matches baseline image -> should be swapped! (W1)
							Env:   []corev1.EnvVar{{Name: "IAM_URL", Value: "http://iam:8080/api"}},
						},
						{
							Name:  "wait-db",
							Image: "busybox:1.36", // helper image -> should keep busybox image, still get env! (W1)
						},
					},
					Containers: []corev1.Container{
						{
							Name:  "core",
							Image: "reg/core:staging",
							Env: []corev1.EnvVar{
								{Name: "REMOVE_ME", Value: "old"},
								{Name: "IAM_URL", Value: "http://iam:8080/v1"},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "agentic-session", MountPath: "/sessions"},
								{Name: "shared-rwx", MountPath: "/shared", SubPath: "data"},
								{Name: "setup-vol", MountPath: "/etc/substrate"},
							},
						},
						{
							Name:  "sidecar",
							Image: "reg/sidecar:staging",
						},
					},
					Volumes: []corev1.Volume{
						{Name: "agentic-session", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "staging-sessions"}}},
						{Name: "shared-rwx", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "staging-rwx"}}},
						{Name: "setup-vol", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "substrate-config"}}}},
					},
				},
			},
		},
	}
	iamDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "iam", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "iam"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "iam"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "iam", Image: "reg/iam:staging"}}},
			},
		},
	}
	iamSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "iam", Namespace: "staging"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}}},
	}

	// NetworkPolicies: one protecting core, one on postgres allowing app=core as caller (W5).
	coreNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "core-netpol", Namespace: "staging"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}},
		},
	}
	dbNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "db-allow-core", Namespace: "staging"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "postgres"}},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{From: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}}}}},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-20", Namespace: "staging", CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:         "staging",
			ExcludePodAnnotations: []string{"custom.io/*"},
			Routing:               &previewv1alpha1.RoutingSpec{RewriteServiceURLs: true},
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "core",
					Image:         "reg/core:mr-20",
					Containers: []previewv1alpha1.ContainerOverride{
						{Name: "sidecar", Image: "reg/sidecar:mr-20"},
					},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
					},
					EnvOverrides: []previewv1alpha1.EnvVarOverride{
						{Name: "REMOVE_ME", Remove: true},
						{Name: "API_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "tokens"}, Key: "api"}}},
					},
					VolumeOverrides: []previewv1alpha1.VolumeOverride{
						{Name: "agentic-session", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{Size: "2Gi"}},
						{Name: "shared-rwx", Mode: previewv1alpha1.VolumeOverrideSubPath, SubPathPrefix: "previews"},
					},
					ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
						{Name: "substrate-config", Data: map[string]string{"setup.yaml": "core_url: http://core-mr-20:8080"}},
					},
				},
				{
					TargetService: "iam",
					Image:         "reg/iam:mr-20",
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(baseCM, baselineDeploy, iamDeploy, iamSvc, coreNP, dbNP, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-20"}}
	ctx := context.Background()

	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-mr-20"}, dep); err != nil {
		t.Fatalf("get preview core deployment: %v", err)
	}

	// W1: migrate init container gets new image & env; busybox keeps busybox image & gets PREVIEW_ID.
	if dep.Spec.Template.Spec.InitContainers[0].Image != "reg/core:mr-20" {
		t.Fatalf("expected migrate init container image swapped (W1), got %s", dep.Spec.Template.Spec.InitContainers[0].Image)
	}
	if dep.Spec.Template.Spec.InitContainers[1].Image != "busybox:1.36" {
		t.Fatalf("expected non-baseline init container image preserved (W1), got %s", dep.Spec.Template.Spec.InitContainers[1].Image)
	}

	// W8 & W9: sidecar image overridden + core CPU request overridden.
	if dep.Spec.Template.Spec.Containers[1].Image != "reg/sidecar:mr-20" {
		t.Fatalf("expected sidecar image overridden (W8), got %s", dep.Spec.Template.Spec.Containers[1].Image)
	}
	if dep.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String() != "100m" {
		t.Fatalf("expected CPU request override (W9), got %s", dep.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String())
	}

	// W7 & R5: REMOVE_ME unset, API_TOKEN uses secretKeyRef, IAM_URL rewritten to iam-mr-20!
	envMap := map[string]corev1.EnvVar{}
	for _, e := range dep.Spec.Template.Spec.Containers[0].Env {
		envMap[e.Name] = e
	}
	if _, stillExists := envMap["REMOVE_ME"]; stillExists {
		t.Fatalf("expected REMOVE_ME env var removed (W7)")
	}
	if envMap["API_TOKEN"].ValueFrom == nil || envMap["API_TOKEN"].ValueFrom.SecretKeyRef.Name != "tokens" {
		t.Fatalf("expected API_TOKEN valueFrom SecretKeyRef (W7)")
	}
	if envMap["IAM_URL"].Value != "http://iam-mr-20:8080/v1" {
		t.Fatalf("expected IAM_URL rewritten to preview service (R5), got %q", envMap["IAM_URL"].Value)
	}

	// W2: ephemeralPVC created & bound, subPath prefixed, ConfigMap cloned & rewired!
	if dep.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName == "staging-sessions" {
		t.Fatalf("expected agentic-session volume replaced with ephemeral PVC (W2)")
	}
	if dep.Spec.Template.Spec.Containers[0].VolumeMounts[1].SubPath != "previews/mr-20/data" {
		t.Fatalf("expected subPath isolated to previews/mr-20/data (W2), got %q", dep.Spec.Template.Spec.Containers[0].VolumeMounts[1].SubPath)
	}
	clonedCMName := dep.Spec.Template.Spec.Volumes[2].ConfigMap.Name
	if clonedCMName == "substrate-config" {
		t.Fatalf("expected setup-vol ConfigMap rewired to cloned ConfigMap (W2)")
	}
	clonedCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: clonedCMName}, clonedCM); err != nil {
		t.Fatalf("get cloned ConfigMap: %v", err)
	}
	if clonedCM.Data["setup.yaml"] != "core_url: http://core-mr-20:8080" || clonedCM.Data["keep.txt"] != "untouched" {
		t.Fatalf("unexpected cloned ConfigMap data: %+v", clonedCM.Data)
	}

	// W6: Annotations copied except defaults & exclude patterns.
	anns := dep.Spec.Template.Annotations
	if anns["prometheus.io/scrape"] != "true" || anns["kubectl.kubernetes.io/restartedAt"] != "" || anns["custom.io/drop-me"] != "" {
		t.Fatalf("unexpected pod template annotations (W6): %+v", anns)
	}

	// W5: Both target NetworkPolicy and peer caller NetworkPolicy cloned for preview pods.
	nps := &networkingv1.NetworkPolicyList{}
	_ = c.List(ctx, nps, client.InNamespace("staging"))
	clonedTarget, clonedPeer := false, false
	for _, np := range nps.Items {
		if np.Labels["klados.io/environment"] != "mr-20" {
			continue
		}
		if np.Spec.PodSelector.MatchLabels["klados.io/service"] == "core" {
			clonedTarget = true
		}
		if np.Spec.PodSelector.MatchLabels["app"] == "postgres" && len(np.Spec.Ingress) > 0 &&
			np.Spec.Ingress[0].From[0].PodSelector.MatchLabels["klados.io/service"] == "core" {
			clonedPeer = true
		}
	}
	if !clonedTarget || !clonedPeer {
		t.Fatalf("expected both target and peer NetworkPolicies cloned (W5), target=%v peer=%v", clonedTarget, clonedPeer)
	}
}

// TestLifecycle_ServiceRemovalCleanupStatefulSetHooksPolicyAndSafety covers L1, L2, L5, L6, W3, X1, X2, S1, S2, S3.
func TestLifecycle_ServiceRemovalCleanupStatefulSetHooksPolicyAndSafety(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	replicas := int32(1)

	// 1. Policy enforcement (S1, S2) and unsafe-to-clone annotation (X2).
	unsafeDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "iam",
			Namespace:   "staging",
			Annotations: map[string]string{AnnotationCloneable: "false"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "iam", Image: "ghcr.io/myorg/iam:staging"}}}},
		},
	}

	badRegistryPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-img", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "evil.io/miner:latest"},
	}
	crossNSPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "cross-ns", Namespace: "dev"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "ghcr.io/myorg/api:1"},
	}
	unsafePreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "clone-iam", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "iam", Image: "ghcr.io/myorg/iam:pr-1"},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &appsv1.StatefulSet{}, &batchv1.Job{}).
		WithObjects(unsafeDeploy, badRegistryPreview, crossNSPreview, unsafePreview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{
			AllowedImageRegistries: []string{"ghcr.io/myorg/"},
			AllowCrossNamespace:    false,
		},
		Now: func() time.Time { return now },
	}
	ctx := context.Background()

	// S1: Image registry allowlist rejects evil.io/miner:latest.
	for i := 0; i < 2; i++ {
		_, _ = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "bad-img"}})
	}
	gotBad := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "bad-img"}, gotBad)
	if gotBad.Status.Phase != previewv1alpha1.PhaseFailed || gotBad.Status.Conditions[0].Reason != "ImageNotAllowed" {
		t.Fatalf("expected ImageNotAllowed failure (S1), got phase=%s conds=%+v", gotBad.Status.Phase, gotBad.Status.Conditions)
	}

	// S2: Cross-namespace denied by default.
	for i := 0; i < 2; i++ {
		_, _ = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "dev", Name: "cross-ns"}})
	}
	gotCross := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "dev", Name: "cross-ns"}, gotCross)
	if gotCross.Status.Phase != previewv1alpha1.PhaseFailed || gotCross.Status.Conditions[0].Reason != "CrossNamespaceDenied" {
		t.Fatalf("expected CrossNamespaceDenied (S2), got phase=%s conds=%+v", gotCross.Status.Phase, gotCross.Status.Conditions)
	}

	// X2: Baseline workload marked klados.io/cloneable=false is refused.
	for i := 0; i < 2; i++ {
		_, _ = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "clone-iam"}})
	}
	gotUnsafe := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "clone-iam"}, gotUnsafe)
	if gotUnsafe.Status.Phase != previewv1alpha1.PhaseFailed || gotUnsafe.Status.Conditions[0].Reason != "ServiceNotCloneable" {
		t.Fatalf("expected ServiceNotCloneable (X2), got phase=%s conds=%+v", gotUnsafe.Status.Phase, gotUnsafe.Status.Conditions)
	}

	// 2. StatefulSet (W3), Hooks (X1), RandomHeaderValue (S3), Pod Failure Diagnostics (L6), Service Removal Cleanup (L1), and TTL Extension (L5).
	stsBase := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "trace-collector", Namespace: "staging"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "trace-collector"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "trace-collector"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "collector", Image: "ghcr.io/myorg/collector:staging"}}},
			},
		},
	}
	webBase := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "ghcr.io/myorg/web:staging"}}},
			},
		},
	}
	webSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "staging"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt(80)}}},
	}
	rhTrue := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-30", Namespace: "staging", Generation: 1, CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TTL:           "24h",
			Routing:       &previewv1alpha1.RoutingSpec{RandomHeaderValue: &rhTrue},
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "trace-collector", Image: "ghcr.io/myorg/collector:mr-30"},
				{TargetService: "web", Image: "ghcr.io/myorg/web:mr-30"},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{{Name: "substrate-up", Image: "ghcr.io/myorg/cli:1"}},
				PostTeardown: []previewv1alpha1.HookJobSpec{{Name: "substrate-down", Image: "ghcr.io/myorg/cli:1"}},
			},
		},
	}

	_ = c.Create(ctx, stsBase)
	_ = c.Create(ctx, webBase)
	_ = c.Create(ctx, webSvc)
	_ = c.Create(ctx, preview)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-30"}}

	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	_, _ = reconciler.Reconcile(ctx, req) // random header token (S3)

	// Reconcile 3: starts preProvision hook Job before creating workloads (X1).
	res, err := reconciler.Reconcile(ctx, req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue waiting for preProvision hook, res=%+v err=%v", res, err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "web-mr-30"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected workloads NOT created before preProvision hook finishes (X1)")
	}

	// Mark preProvision hook succeeded.
	preJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-pre-mr-30-substrate-up"}, preJob); err != nil {
		t.Fatalf("get preProvision hook job: %v", err)
	}
	preJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, preJob)

	// Reconcile 4: creates StatefulSet + Deployment; inject crashing pod to verify L6 diagnostics!
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile workloads: %v", err)
	}
	crashPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-mr-30-abc",
			Namespace: "staging",
			Labels:    previewSelectorLabels("mr-30", "web"),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "back-off pulling image"}}},
			},
		},
	}
	_ = c.Create(ctx, crashPod)

	_, _ = reconciler.Reconcile(ctx, req)
	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Annotations[AnnotationHeaderToken] == "" || strings.Contains(got.Status.RoutingHeader, "mr-30") {
		t.Fatalf("expected random unguessable routing header token (S3), got %q", got.Status.RoutingHeader)
	}
	foundCrash := false
	for _, cond := range got.Status.Conditions {
		if cond.Type == "WorkloadReady" && cond.Reason == "PodIssue" && strings.Contains(cond.Message, "ImagePullBackOff") {
			foundCrash = true
		}
	}
	if !foundCrash {
		t.Fatalf("expected ImagePullBackOff surfaced in WorkloadReady condition (L6), got %+v", got.Status.Conditions)
	}

	// Remove "web" service on Generation=2 -> verify stale web Deployment & Service are pruned (L1) and TTL extends (L5)!
	reconciler.Now = func() time.Time { return now.Add(10 * time.Hour) }
	got.Generation = 2
	got.Spec.Services = []previewv1alpha1.ServiceOverride{
		{TargetService: "trace-collector", Image: "ghcr.io/myorg/collector:mr-30-v2"},
	}
	_ = c.Update(ctx, got)

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after service removal: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "web-mr-30"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected removed service Deployment pruned (L1), err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "web-mr-30"}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected removed service Service pruned (L1), err=%v", err)
	}

	// Verify StatefulSet exists and mark ready (W3).
	prevSts := &appsv1.StatefulSet{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "trace-collector-mr-30"}, prevSts); err != nil {
		t.Fatalf("expected StatefulSet cloned (W3): %v", err)
	}
	prevSts.Status.ReadyReplicas = 1
	_ = c.Status().Update(ctx, prevSts)

	_, _ = reconciler.Reconcile(ctx, req)
	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Status.Phase != previewv1alpha1.PhaseReady || got.Status.ObservedGeneration != 2 {
		t.Fatalf("expected Ready at ObservedGeneration=2, got phase=%s gen=%d", got.Status.Phase, got.Status.ObservedGeneration)
	}
	expectedExpiry := now.Add(34 * time.Hour).UTC().Format(time.RFC3339) // 10h + 24h TTL extended on push (L5)
	if got.Status.ExpiresAt != expectedExpiry {
		t.Fatalf("expected TTL extended on generation 2 push to %s (L5), got %s", expectedExpiry, got.Status.ExpiresAt)
	}

	// Delete preview -> verify postTeardown hook runs before finalizer removal (X1).
	_ = c.Delete(ctx, got)
	res, err = reconciler.Reconcile(ctx, req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue waiting for postTeardown hook (X1), res=%+v err=%v", res, err)
	}
	postJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-post-mr-30-substrate-down"}, postJob); err != nil {
		t.Fatalf("get postTeardown hook job: %v", err)
	}
	postJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, postJob)

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("final delete reconcile: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &previewv1alpha1.PreviewEnvironment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected preview deleted after postTeardown hook succeeded, err=%v", err)
	}
}

// TestStatefulSet_HeadlessServicePVCRetentionAndVolumeOverride verifies headless Service discovery,
// PersistentVolumeClaimRetentionPolicy=Delete, VolumeClaimTemplates collision avoidance, and ConfigMap templating.
func TestStatefulSet_HeadlessServicePVCRetentionAndVolumeOverride(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	replicas := int32(2)

	baseCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "collector-cfg", Namespace: "staging"},
		Data:       map[string]string{"config.yaml": "endpoint: http://core:8080"},
	}
	baseSts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-trace-collector", Namespace: "staging"},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    &replicas,
			ServiceName: "agent-trace-collector-headless",
			Selector:    &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent-trace-collector"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "agent-trace-collector"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "collector",
							Image: "ghcr.io/org/collector:staging",
							Env:   []corev1.EnvVar{{Name: "ATESPACE", Value: "staging"}},
						},
					},
					Volumes: []corev1.Volume{
						{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "collector-cfg"}}}},
					},
				},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{ObjectMeta: metav1.ObjectMeta{Name: "wal-data"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "scratch-vol"}},
			},
		},
	}
	headlessSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-trace-collector-headless", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 map[string]string{"app": "agent-trace-collector"},
			Ports:                    []corev1.ServicePort{{Name: "otlp", Port: 4317}},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-70", Namespace: "staging", CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "agent-trace-collector",
					Image:         "ghcr.io/org/collector:mr-70",
					EnvOverrides:  []previewv1alpha1.EnvVarOverride{{Name: "ATESPACE", Value: "prev-$(PREVIEW_ID)"}},
					VolumeOverrides: []previewv1alpha1.VolumeOverride{
						{Name: "scratch-vol", Mode: previewv1alpha1.VolumeOverrideEmptyDir},
					},
					ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
						{Name: "collector-cfg", Data: map[string]string{"config.yaml": "preview: {{.PreviewName}} svc: {{.WorkloadName}}"}},
					},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.StatefulSet{}).
		WithObjects(baseCM, baseSts, headlessSvc, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-70"}}
	ctx := context.Background()

	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// Verify StatefulSet has PersistentVolumeClaimRetentionPolicy=Delete, 1 remaining VCT ("wal-data"),
	// and PREVIEW_ID prepended at index 0 so $(PREVIEW_ID) works in ATESPACE!
	prevSts := &appsv1.StatefulSet{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "agent-trace-collector-mr-70"}, prevSts); err != nil {
		t.Fatalf("get preview StatefulSet: %v", err)
	}
	if prevSts.Spec.PersistentVolumeClaimRetentionPolicy == nil ||
		prevSts.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted != appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
		t.Fatalf("expected PersistentVolumeClaimRetentionPolicy.WhenDeleted=Delete, got %+v", prevSts.Spec.PersistentVolumeClaimRetentionPolicy)
	}
	if len(prevSts.Spec.VolumeClaimTemplates) != 1 || prevSts.Spec.VolumeClaimTemplates[0].Name != "wal-data" {
		t.Fatalf("expected overridden scratch-vol stripped from VolumeClaimTemplates, got %+v", prevSts.Spec.VolumeClaimTemplates)
	}
	if prevSts.Spec.Template.Spec.Containers[0].Env[0].Name != "PREVIEW_ID" {
		t.Fatalf("expected PREVIEW_ID prepended at index 0 for $(PREVIEW_ID) expansion, got %+v", prevSts.Spec.Template.Spec.Containers[0].Env)
	}

	// Verify headless Service was discovered from baseline.Spec.ServiceName and preserved ClusterIP: None!
	prevSvc := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "agent-trace-collector-mr-70"}, prevSvc); err != nil {
		t.Fatalf("get preview headless Service: %v", err)
	}
	if prevSvc.Spec.ClusterIP != corev1.ClusterIPNone || !prevSvc.Spec.PublishNotReadyAddresses {
		t.Fatalf("expected headless Service (ClusterIP=None, PublishNotReadyAddresses=true), got %+v", prevSvc.Spec)
	}

	// Verify ConfigMap override template placeholders expanded.
	cmName := prevSts.Spec.Template.Spec.Volumes[0].ConfigMap.Name
	clonedCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: cmName}, clonedCM); err != nil {
		t.Fatalf("get cloned ConfigMap: %v", err)
	}
	if clonedCM.Data["config.yaml"] != "preview: mr-70 svc: agent-trace-collector-mr-70" {
		t.Fatalf("expected placeholder expansion in ConfigMap override, got %q", clonedCM.Data["config.yaml"])
	}
}
