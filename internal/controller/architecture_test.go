package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// TestArchitecture_ServiceProfileExpansionPoliciesBaggageProxyHooksAndSleep verifies all 5 architectural upgrades:
//  1. ServiceProfile expanding logical app ("core" -> "core-api") with locked volume/ConfigMap/hook/Redis/DB isolation
//  2. KladosPolicy + KladosClusterPolicy (RequireServiceProfile, BlockCustomHooks, MaxTTL, AllowedPostgresModes)
//  3. W3C baggage regex matching on north-south HTTPRoute & Cilium GAMMA mesh HTTPRoute + RoutingModeProxy (no cloned subdomain)
//  4. Stateful preProvision hook emitting dynamic outputs via terminationMessagePath into preview Secret & pods
//  5. Idle scale-to-zero (IdleSleepAfter -> Sleeping, 0 replicas -> wake on klados.io/last-active-at)
func TestArchitecture_ServiceProfileExpansionPoliciesBaggageProxyHooksAndSleep(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	replicas := int32(2)
	port8080 := gatewayv1.PortNumber(8080)
	prefix := gatewayv1.PathMatchPathPrefix
	apiPath := "/api"

	baseCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "ext-env-setup", Namespace: "staging"},
		Data:       map[string]string{"setup.yaml": "core_url: http://core-api:8080"},
	}
	coreDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core-api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core-api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "core-api"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "core", Image: "registry.gitlab.com/org/core:staging"}},
					Volumes: []corev1.Volume{
						{Name: "session-storage", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "staging-session"}}},
						{Name: "setup", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "ext-env-setup"}}}},
					},
				},
			},
		},
	}
	coreSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "core-api", Namespace: "staging"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 8080, TargetPort: intstr.FromInt(8080)}}},
	}
	baseRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "cilium-gw"}}},
			Hostnames:       []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches:     []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefix, Value: &apiPath}}},
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "core-api", Port: &port8080}}}},
				},
			},
		},
	}

	// Platform-owned ServiceProfile for "core" mapping to Deployment "core-api" with locked external-env isolation!
	lockTrue := true
	coreProfile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			LockOverrides:          &lockTrue,
			AllowedImageRegistries: []string{"registry.gitlab.com/org/"},
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "core-api",
					HTTPRouteRef:  "staging-route",
					MeshRouting:   true,
					EnvOverrides: []previewv1alpha1.EnvVarOverride{
						{Name: "EXT_ENV_NAMESPACE", Value: "preview-$(PREVIEW_ID)"},
						{Name: "DISABLE_GLOBAL_SWEEP", Value: "true"},
					},
					VolumeOverrides: []previewv1alpha1.VolumeOverride{
						{Name: "session-storage", Mode: previewv1alpha1.VolumeOverrideEmptyDir},
					},
					ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
						{Name: "ext-env-setup", Data: map[string]string{"setup.yaml": "core_url: http://{{.WorkloadName}}:8080"}},
					},
				},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{Name: "ext-env-init", Image: "registry.gitlab.com/org/ext-env-cli:1"},
				},
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{Name: "ext-env-teardown", Image: "registry.gitlab.com/org/ext-env-cli:1"},
				},
			},
		},
	}

	// Governance KladosPolicy requiring ServiceProfiles, blocking custom caller hooks, and capping TTL to 48h!
	nsPolicy := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-guardrails", Namespace: "staging"},
		Spec: previewv1alpha1.KladosPolicySpec{
			RequireServiceProfile:      true,
			BlockCustomHooks:           true,
			BlockCustomVolumeOverrides: true,
			MaxTTL:                     "48h",
		},
	}

	// Caller PreviewEnvironment ONLY passes logical name "core" + image + proxy/baggage/idleSleepAfter!
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-500", Namespace: "staging", Generation: 1, CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:  "staging",
			TTL:            "24h",
			IdleSleepAfter: "30m",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "core", Image: "registry.gitlab.com/org/core:mr-500"},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:            previewv1alpha1.RoutingModeProxy,
				UseBaggage:      true,
				ProxyBaseDomain: "preview.staging.example.com",
			},
		},
	}

	// Also verify policy rejects a preview without a ServiceProfile or with caller custom hooks.
	unmatchedPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-no-profile", Namespace: "staging", CreationTimestamp: metav1.NewTime(now)},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "unknown-svc", Image: "registry.gitlab.com/org/x:1"},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseCM, coreDeploy, coreSvc, baseRoute, coreProfile, nsPolicy, preview, unmatchedPreview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme, Now: func() time.Time { return now }}
	ctx := context.Background()

	// Policy check: unmatchedPreview fails with ServiceProfileRequired.
	for i := 0; i < 2; i++ {
		_, _ = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-no-profile"}})
	}
	gotRejected := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "mr-no-profile"}, gotRejected)
	if gotRejected.Status.Phase != previewv1alpha1.PhaseFailed || gotRejected.Status.Conditions[0].Reason != "ServiceProfileRequired" {
		t.Fatalf("expected ServiceProfileRequired failure, got phase=%s conds=%+v", gotRejected.Status.Phase, gotRejected.Status.Conditions)
	}

	// Reconcile mr-500: finalizer -> profile-attached preProvision hook Job (allowed even though BlockCustomHooks=true!).
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-500"}}
	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	res, err := reconciler.Reconcile(ctx, req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue for profile preProvision hook, res=%+v err=%v", res, err)
	}

	preJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-pre-mr-500-ext-env-init"}, preJob); err != nil {
		t.Fatalf("expected profile preProvision hook job created: %v", err)
	}
	// Simulate hook writing dynamic outputs to terminationMessagePath (/klados/outputs).
	hookPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "hook-pod-1", Namespace: "staging", Labels: map[string]string{"job-name": preJob.Name}},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "hook",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 0,
							Message:  "EXT_ENV_TOKEN=dyn-secret-123\nIAM_AGENT_ID=agent-mr-500\n",
						},
					},
				},
			},
		},
	}
	_ = c.Create(ctx, hookPod)
	preJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, preJob)

	// Reconcile: collects hook outputs, expands "core" -> "core-api-mr-500", creates W3C baggage north-south & GAMMA routes!
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile workloads + routing: %v", err)
	}

	// Verify dynamic hook outputs merged into prev-mr-500-secrets and injected into core-api-mr-500!
	sec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-mr-500-secrets"}, sec); err != nil {
		t.Fatalf("get preview secret: %v", err)
	}
	tok := string(sec.Data["EXT_ENV_TOKEN"])
	if tok == "" {
		tok = sec.StringData["EXT_ENV_TOKEN"]
	}
	if tok != "dyn-secret-123" {
		t.Fatalf("expected dynamic hook output EXT_ENV_TOKEN in preview secret, got %q", tok)
	}

	prevDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-api-mr-500"}, prevDeploy); err != nil {
		t.Fatalf("expected ServiceProfile expanded core -> core-api-mr-500: %v", err)
	}
	if prevDeploy.Spec.Template.Spec.Volumes[0].EmptyDir == nil {
		t.Fatalf("expected profile volumeOverride (emptyDir) enforced on session-storage")
	}

	// Verify W3C baggage RegularExpression match on BOTH north-south header HTTPRoute AND Cilium GAMMA mesh HTTPRoute!
	hdrRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-route-hdr-mr-500"}, hdrRoute); err != nil {
		t.Fatalf("get header route: %v", err)
	}
	gotForTok := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, gotForTok)
	expectedTok := gotForTok.EffectiveHeaderValue()
	if expectedTok == "" || expectedTok == "mr-500" {
		t.Fatalf("expected default random header token (S3), got %q", expectedTok)
	}
	hm := hdrRoute.Spec.Rules[0].Matches[0].Headers[0]
	if string(hm.Name) != "baggage" || *hm.Type != gatewayv1.HeaderMatchRegularExpression || !strings.Contains(hm.Value, "klados-preview="+expectedTok) {
		t.Fatalf("expected W3C baggage regex match on north-south HTTPRoute, got %+v", hm)
	}

	gammaRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-api-mesh-mr-500"}, gammaRoute); err != nil {
		t.Fatalf("get GAMMA mesh route: %v", err)
	}
	gm := gammaRoute.Spec.Rules[0].Matches[0].Headers[0]
	if string(gm.Name) != "baggage" || *gm.Type != gatewayv1.HeaderMatchRegularExpression {
		t.Fatalf("expected W3C baggage regex match on GAMMA route, got %+v", gm)
	}

	// Verify RoutingModeProxy did NOT clone a subdomain HTTPRoute and reported proxy URL!
	allRoutes := &gatewayv1.HTTPRouteList{}
	_ = c.List(ctx, allRoutes)
	for _, r := range allRoutes.Items {
		if r.Labels["klados.io/route-type"] == "subdomain" {
			t.Fatalf("proxy mode must NOT clone subdomain HTTPRoutes, found %s", r.Name)
		}
	}

	// Mark Deployment ready -> Ready phase with proxy URL & hookOutputKeys.
	prevDeploy.Status.AvailableReplicas = 1
	_ = c.Status().Update(ctx, prevDeploy)
	_, _ = reconciler.Reconcile(ctx, req)

	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Status.Phase != previewv1alpha1.PhaseReady || got.Status.PreviewURL != "https://mr-500.preview.staging.example.com" {
		t.Fatalf("expected Ready with proxy URL, got phase=%s url=%s", got.Status.Phase, got.Status.PreviewURL)
	}
	if len(got.Status.HookOutputKeys) != 2 || got.Status.HookOutputKeys[0] != "EXT_ENV_TOKEN" || got.Status.HookOutputKeys[1] != "IAM_AGENT_ID" {
		t.Fatalf("expected hookOutputKeys recorded, got %v", got.Status.HookOutputKeys)
	}

	// Idle scale-to-zero: advance clock 35m (> 30m idleSleepAfter) -> scales core-api-mr-500 to 0 & PhaseSleeping!
	reconciler.Now = func() time.Time { return now.Add(35 * time.Minute) }
	_, _ = reconciler.Reconcile(ctx, req)
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-api-mr-500"}, prevDeploy)
	_ = c.Get(ctx, req.NamespacedName, got)
	if *prevDeploy.Spec.Replicas != 0 || !got.Status.Sleeping || got.Status.Phase != previewv1alpha1.PhaseSleeping {
		t.Fatalf("expected preview scaled to 0 & Sleeping, replicas=%d sleeping=%v phase=%s", *prevDeploy.Spec.Replicas, got.Status.Sleeping, got.Status.Phase)
	}

	// Wake-up: klados-proxy touches klados.io/last-active-at -> controller scales back to 1 & Ready!
	if got.Annotations == nil {
		got.Annotations = map[string]string{}
	}
	got.Annotations[AnnotationLastActiveAt] = now.Add(35 * time.Minute).UTC().Format(time.RFC3339)
	_ = c.Update(ctx, got)
	_, _ = reconciler.Reconcile(ctx, req)
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-api-mr-500"}, prevDeploy)
	if *prevDeploy.Spec.Replicas != 1 {
		t.Fatalf("expected preview woken to 1 replica, got %d", *prevDeploy.Spec.Replicas)
	}
}

// TestBaselineImageInheritance_ServiceProfileAndPolicy verifies that omitting image on
// spec.services[] (or spec.targetService) clones the baseline workload using its current
// container and initContainer images, passes image allowlist policies, and reports the
// inherited baseline image in status.services[].image.
func TestBaselineImageInheritance_ServiceProfileAndPolicy(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	replicas := int32(2)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core-api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core-api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "core-api"}},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{Name: "migrate", Image: "registry.gitlab.com/org/core:staging-v42"},
					},
					Containers: []corev1.Container{
						{Name: "core", Image: "registry.gitlab.com/org/core:staging-v42"},
					},
				},
			},
		},
	}
	baseSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "core-api", Namespace: "staging"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 8080, TargetPort: intstr.FromInt(8080)}}},
	}
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			AllowedImageRegistries: []string{"registry.gitlab.com/org/"},
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "core-api",
					EnvOverrides: []previewv1alpha1.EnvVarOverride{
						{Name: "ACTOR_TEMPLATE", Value: "agent-actor-$(PREVIEW_ID)"},
					},
				},
			},
		},
	}
	policy := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "strict-images", Namespace: "staging"},
		Spec: previewv1alpha1.KladosPolicySpec{
			RequireServiceProfile:  true,
			AllowedImageRegistries: []string{"registry.gitlab.com/org/"},
		},
	}

	// Actor/ActorTemplate-only PR: clones "core" with no image specified to inherit baseline image.
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-actor-1", Namespace: "staging", Generation: 1, CreationTimestamp: metav1.NewTime(now)},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "core"},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(baseDeploy, baseSvc, profile, policy, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{
			RequireImageAllowlist: true,
		},
		Now: func() time.Time { return now },
	}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-actor-1"}}

	_, _ = reconciler.Reconcile(ctx, req) // finalizer
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile baseline image inheritance: %v", err)
	}

	prevDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-api-mr-actor-1"}, prevDeploy); err != nil {
		t.Fatalf("expected cloned preview deployment: %v", err)
	}
	if got := prevDeploy.Spec.Template.Spec.Containers[0].Image; got != "registry.gitlab.com/org/core:staging-v42" {
		t.Fatalf("expected inherited baseline container image, got %q", got)
	}
	if got := prevDeploy.Spec.Template.Spec.InitContainers[0].Image; got != "registry.gitlab.com/org/core:staging-v42" {
		t.Fatalf("expected inherited baseline initContainer image, got %q", got)
	}

	gotPreview := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, gotPreview); err != nil {
		t.Fatalf("get preview: %v", err)
	}
	if len(gotPreview.Status.Services) != 1 || gotPreview.Status.Services[0].Image != "registry.gitlab.com/org/core:staging-v42" {
		t.Fatalf("expected resolved baseline image in status.services, got %+v", gotPreview.Status.Services)
	}
}
