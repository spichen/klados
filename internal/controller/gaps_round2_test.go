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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// TestGap_R11_TeardownNeverMutatesOrDeletesBaselineRouteRules verifies R11:
// deleting a preview NEVER strips or mutates any rules on baseline HTTPRoutes.
func TestGap_R11_TeardownNeverMutatesOrDeletesBaselineRouteRules(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	port80 := gatewayv1.PortNumber(80)
	exact := gatewayv1.HeaderMatchExact

	baseRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "gw"}}},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{
						{Headers: []gatewayv1.HTTPHeaderMatch{{Type: &exact, Name: "x-preview-id", Value: "pr-99"}}},
					},
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "staging-canary", Port: &port80}}}},
				},
				{
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Port: &port80}}}},
				},
			},
		},
	}

	rhFalse := false
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-99", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:1",
			Routing: &previewv1alpha1.RoutingSpec{
				HTTPRouteRef:      "staging-route",
				RandomHeaderValue: &rhFalse,
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseRoute, preview).Build()
	if err := cleanupRouting(ctx, c, preview); err != nil {
		t.Fatalf("cleanupRouting: %v", err)
	}

	got := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-route"}, got); err != nil {
		t.Fatalf("get baseline route: %v", err)
	}
	if len(got.Spec.Rules) != 2 {
		t.Fatalf("CRITICAL (R11): cleanupRouting mutated baseline HTTPRoute rules; expected 2 rules, got %d", len(got.Spec.Rules))
	}
}

// TestGap_W10_RefusesToOverwriteOrDeleteNonOwnedResources verifies W10:
// if a non-Klados Deployment/Service already exists with the colliding preview name,
// Klados refuses to overwrite it and does NOT delete it on teardown.
func TestGap_W10_RefusesToOverwriteOrDeleteNonOwnedResources(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(2)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/myorg/api:staging"}}},
			},
		},
	}
	// Pre-existing non-Klados staging Deployment with colliding name "api-v2"!
	collidingDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api-v2", Namespace: "staging", Labels: map[string]string{"app": "api-v2"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api-v2"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api-v2"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/myorg/api:prod-v2"}}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "v2", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:preview-evil",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(baseDeploy, collidingDeploy, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "v2"}}

	_, _ = r.Reconcile(ctx, req) // finalizer + token
	_, _ = r.Reconcile(ctx, req) // should fail W10 ownership check

	gotPreview := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, gotPreview)
	if gotPreview.Status.Phase != previewv1alpha1.PhaseFailed {
		t.Fatalf("expected Failed phase on W10 name collision, got %s", gotPreview.Status.Phase)
	}

	// Verify colliding Deployment was NOT modified!
	check := &appsv1.Deployment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-v2"}, check)
	if check.Spec.Template.Spec.Containers[0].Image != "ghcr.io/myorg/api:prod-v2" {
		t.Fatalf("CRITICAL (W10): colliding non-Klados Deployment was overwritten: %s", check.Spec.Template.Spec.Containers[0].Image)
	}

	// Delete the PreviewEnvironment -> colliding Deployment must STILL exist!
	_ = c.Delete(ctx, gotPreview)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile delete: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-v2"}, check); err != nil {
		t.Fatalf("CRITICAL (W10): colliding non-Klados Deployment was deleted on preview teardown: %v", err)
	}
}

// TestGap_L10_SecondPushWithCrashingNewPodDoesNotStayReady verifies L10:
// after a preview reaches Ready, updating the image must NOT report Ready while the old pod is still available.
func TestGap_L10_SecondPushWithCrashingNewPodDoesNotStayReady(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/myorg/api:staging"}}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-rollout", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:v1",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(baseDeploy, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-rollout"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // create deployment

	// Simulate healthy rollout of v1.
	dep := &appsv1.Deployment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-rollout"}, dep)
	dep.Generation = 1
	dep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 1,
		Replicas:           1,
		UpdatedReplicas:    1,
		ReadyReplicas:      1,
		AvailableReplicas:  1,
	}
	_ = c.Status().Update(ctx, dep)
	_, _ = r.Reconcile(ctx, req)

	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Status.Phase != previewv1alpha1.PhaseReady {
		t.Fatalf("expected Ready after v1 rollout, got %s", got.Status.Phase)
	}

	// Push broken v2 image: Deployment controller bumps generation=2, keeps old pod available (Replicas=2, UpdatedReplicas=1, AvailableReplicas=1).
	got.Spec.Image = "ghcr.io/myorg/api:v2-broken"
	got.Generation = 2
	_ = c.Update(ctx, got)
	_, _ = r.Reconcile(ctx, req)

	// Even on subsequent reconciles while Deployment has old available pod + crashing new pod (UpdatedReplicas=1, Replicas=2, AvailableReplicas=1):
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-rollout"}, dep)
	dep.Generation = 2
	dep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 2,
		Replicas:           2, // old pod + crashing new pod
		UpdatedReplicas:    1,
		ReadyReplicas:      1,
		AvailableReplicas:  1,
	}
	_ = c.Status().Update(ctx, dep)
	_, _ = r.Reconcile(ctx, req)

	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Status.Phase == previewv1alpha1.PhaseReady {
		t.Fatalf("CRITICAL (L10): preview with crashing v2 rollout falsely reported Ready because old v1 pod is still available")
	}
}

// TestGap_L7_DisablingOrSwitchingPostgresTearsDownOldDB verifies L7:
// removing Postgres or switching modes cleans up previously provisioned Postgres resources.
func TestGap_L7_DisablingOrSwitchingPostgresTearsDownOldDB(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/myorg/api:staging"}}},
			},
		},
	}
	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-pg-switch", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:1",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:  &enabled,
				Mode:     previewv1alpha1.PostgresModeEphemeralSchema,
				CopyMode: previewv1alpha1.PostgresCopyModeEmpty,
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseDeploy, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-pg-switch"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // creates pg-ephem-pr-pg-switch

	pgDep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-pr-pg-switch"}, pgDep); err != nil {
		t.Fatalf("expected ephemeral postgres deployment created: %v", err)
	}
	pgDep.Status.AvailableReplicas = 1
	_ = c.Status().Update(ctx, pgDep)
	_, _ = r.Reconcile(ctx, req) // creates init job

	initJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-pr-pg-switch"}, initJob); err != nil {
		t.Fatalf("expected init job: %v", err)
	}
	initJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, initJob)
	_, _ = r.Reconcile(ctx, req) // PostgresDatabases status recorded with Mode=ephemeral-schema

	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if len(got.Status.PostgresDatabases) != 1 || got.Status.PostgresDatabases[0].Mode != previewv1alpha1.PostgresModeEphemeralSchema {
		t.Fatalf("expected Status.PostgresDatabases mode recorded, got %+v", got.Status.PostgresDatabases)
	}

	// Now disable Postgres -> ephemeral Postgres Deployment must be torn down (L7)!
	disabled := false
	got.Spec.Postgres.Enabled = &disabled
	got.Generation = 2
	_ = c.Update(ctx, got)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile disable postgres: %v", err)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-pr-pg-switch"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("CRITICAL (L7): expected ephemeral Postgres Deployment deleted after disabling Postgres, err=%v", err)
	}
}

// TestGap_X3_X4_OnceHookPersistencePreCreatedPVCAndConfigMapHookOutputs verifies X3 & X4:
// - ephemeralPVC is created BEFORE preProvision hooks run and exposed via KLADOS_PVC_<VOL>
// - {{.HookOutput.<KEY>}} is rendered into configMapOverrides
// - Once hooks recorded in Status.CompletedHooks do NOT re-run after K8s TTL deletes the finished Job!
func TestGap_X3_X4_OnceHookPersistencePreCreatedPVCAndConfigMapHookOutputs(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	baseCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "app-cfg", Namespace: "staging"},
		Data:       map[string]string{"config.yaml": "ext_env: default\napi: http://core:8080"},
	}
	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "core"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "core", Image: "ghcr.io/myorg/core:staging"}},
					Volumes: []corev1.Volume{
						{Name: "session-data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-pvc"}}},
						{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
					},
				},
			},
		},
	}
	baseSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080, TargetPort: intstr.FromInt(8080)}}},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-hooks", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "core",
			Image:         "ghcr.io/myorg/core:pr-hooks",
			Routing:       &previewv1alpha1.RoutingSpec{RewriteServiceURLs: true},
			VolumeOverrides: []previewv1alpha1.VolumeOverride{
				{Name: "session-data", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{Size: "2Gi"}},
			},
			ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
				{Name: "app-cfg", Data: map[string]string{"config.yaml": "ext_env: {{.HookOutput.EXT_ENV_URL}}\napi: http://core:8080"}},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{Name: "register-pvc", Image: "ghcr.io/myorg/cli:1", RunPolicy: "Once"},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseCM, baseDeploy, baseSvc, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-hooks"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // pre-creates PVC + starts preProvision hook

	// Verify PVC exists BEFORE hook finishes (X4)!
	pvcName := safeResourceName("pvc", "core", "session-data", "pr-hooks")
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: pvcName}, &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("expected ephemeralPVC created before preProvision hook (X4): %v", err)
	}
	hookJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-pre-pr-hooks-register-pvc"}, hookJob); err != nil {
		t.Fatalf("get hook job: %v", err)
	}
	foundPVCEnv := false
	for _, e := range hookJob.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KLADOS_PVC_SESSION_DATA" && e.Value == pvcName {
			foundPVCEnv = true
		}
	}
	if !foundPVCEnv {
		t.Fatalf("expected KLADOS_PVC_SESSION_DATA=%s on hook job (X4), got %+v", pvcName, hookJob.Spec.Template.Spec.Containers[0].Env)
	}

	// Mark hook succeeded with dynamic output EXT_ENV_URL.
	hookJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, hookJob)
	_ = c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "hook-pod-1", Namespace: "staging", Labels: map[string]string{"job-name": hookJob.Name}},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "hook", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Message: "EXT_ENV_URL=https://sub.pr-hooks.internal"}}},
			},
		},
	})

	_, _ = r.Reconcile(ctx, req)

	// Verify ConfigMap received BOTH {{.HookOutput.EXT_ENV_URL}} (X4) AND rewritten http://core-pr-hooks:8080 (R5)!
	clonedCMName := safeResourceName("app-cfg", "core", "pr-hooks")
	clonedCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: clonedCMName}, clonedCM); err != nil {
		t.Fatalf("get cloned configmap: %v", err)
	}
	cfgYaml := clonedCM.Data["config.yaml"]
	if !strings.Contains(cfgYaml, "ext_env: https://sub.pr-hooks.internal") {
		t.Fatalf("expected HookOutput rendered in ConfigMap (X4), got: %q", cfgYaml)
	}
	if !strings.Contains(cfgYaml, "api: http://core-pr-hooks:8080") {
		t.Fatalf("expected swapped service URL rewritten in ConfigMap (R5), got: %q", cfgYaml)
	}

	// Verify hook recorded in Status.CompletedHooks (X3).
	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if len(got.Status.CompletedHooks) != 1 || got.Status.CompletedHooks[0] != "pre:register-pvc" {
		t.Fatalf("expected pre:register-pvc in Status.CompletedHooks (X3), got %+v", got.Status.CompletedHooks)
	}

	// Simulate Kubernetes TTL controller deleting the finished Job + Pod -> reconcile again -> Job MUST NOT be recreated (X3)!
	_ = c.Delete(ctx, hookJob)
	_ = c.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "hook-pod-1", Namespace: "staging"}})

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after job TTL deletion: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: hookJob.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("CRITICAL (X3): Once hook Job was re-created after TTL deletion!")
	}
	// And ConfigMap STILL has the persisted hook output value!
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: clonedCMName}, clonedCM)
	if !strings.Contains(clonedCM.Data["config.yaml"], "ext_env: https://sub.pr-hooks.internal") {
		t.Fatalf("expected persisted HookOutput retained after Job TTL deletion, got: %q", clonedCM.Data["config.yaml"])
	}
}

// TestGap_S1_S6_S7_R8_SecurityAndExtraHTTPRoutes verifies S1, S6, S7, and R8.
func TestGap_S1_S6_S7_R8_SecurityAndExtraHTTPRoutes(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)
	port80 := gatewayv1.PortNumber(80)
	prefix := gatewayv1.PathMatchPathPrefix
	apiPath := "/api"
	rootPath := "/"

	// S1: RequireImageAllowlist fails closed when no allowlist is configured anywhere.
	c1 := fake.NewClientBuilder().WithScheme(scheme).Build()
	p1 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "web", Image: "docker.io/evil/img:1"},
	}
	polFailClosed := &PolicyConfig{RequireImageAllowlist: true}
	if reason, err := polFailClosed.ValidateResolved(ctx, c1, p1, nil); err == nil || reason != "ImageAllowlistRequired" {
		t.Fatalf("expected ImageAllowlistRequired (S1), got reason=%q err=%v", reason, err)
	}

	// S6: Image allowlist also checks spec.redis.image and spec.postgres.image.
	polAllow := &PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/myorg/"}}
	en := true
	pBadRedis := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p-redis", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "web",
			Image:         "ghcr.io/myorg/web:1",
			Redis:         &previewv1alpha1.RedisSpec{Enabled: &en, Mode: previewv1alpha1.RedisModeEphemeral, Image: "evil.io/redis:latest"},
		},
	}
	if reason, err := polAllow.ValidateResolved(ctx, c1, pBadRedis, nil); err == nil || reason != "ImageNotAllowed" {
		t.Fatalf("expected ImageNotAllowed for evil redis.image (S6), got reason=%q err=%v", reason, err)
	}
	pBadPG := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p-pg", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "web",
			Image:         "ghcr.io/myorg/web:1",
			Postgres:      &previewv1alpha1.PostgresSpec{Enabled: &en, Mode: previewv1alpha1.PostgresModeEphemeralSchema, Image: "evil.io/pg:18"},
		},
	}
	if reason, err := polAllow.ValidateResolved(ctx, c1, pBadPG, nil); err == nil || reason != "ImageNotAllowed" {
		t.Fatalf("expected ImageNotAllowed for evil postgres.image (S6), got reason=%q err=%v", reason, err)
	}

	// S7 + R8: Locked ServiceProfile env overrides beat services[].containers[].envOverrides,
	// AND extraHttpRouteRefs mounts an unswapped baseline /api route onto the preview subdomain.
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "web",
					HTTPRouteRef:  "web-route",
					EnvOverrides: []previewv1alpha1.EnvVarOverride{
						{Name: "SWEEP_ENABLED", Value: "false"},
					},
				},
			},
		},
	}
	webDeploy := &appsv1.Deployment{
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
	webRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "web-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "gw"}}},
			Hostnames:       []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches:     []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefix, Value: &rootPath}}},
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "web", Port: &port80}}}},
				},
			},
		},
	}
	apiRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "api-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "gw"}}},
			Hostnames:       []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches:     []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &prefix, Value: &apiPath}}},
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "core", Port: &port80}}}},
				},
			},
		},
	}
	unified := true
	pCombined := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-web", Namespace: "staging", Generation: 1, CreationTimestamp: metav1.NewTime(time.Now().UTC())},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:               previewv1alpha1.RoutingModeSubdomain,
				BaseDomain:         "staging.example.com",
				UnifiedSubdomain:   &unified,
				ExtraHTTPRouteRefs: []string{"api-route"},
			},
			Services: []previewv1alpha1.ServiceOverride{
				{
					ProfileRef: "web",
					Image:      "ghcr.io/myorg/web:mr-web",
					// Attempt to bypass locked ServiceProfile env SWEEP_ENABLED=false via per-container override (S7)!
					Containers: []previewv1alpha1.ContainerOverride{
						{
							Name:         "web",
							EnvOverrides: []previewv1alpha1.EnvVarOverride{{Name: "SWEEP_ENABLED", Value: "true"}},
						},
					},
				},
			},
		},
	}

	c2 := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(profile, webDeploy, webSvc, webRoute, apiRoute, pCombined).
		Build()
	r2 := &PreviewEnvironmentReconciler{Client: c2, Scheme: scheme, Policy: polAllow}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-web"}}

	_, _ = r2.Reconcile(ctx, req) // finalizer
	if _, err := r2.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// Verify S7: SWEEP_ENABLED is STILL "false" on preview pod!
	prevDeploy := &appsv1.Deployment{}
	if err := c2.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "web-mr-web"}, prevDeploy); err != nil {
		t.Fatalf("get preview deployment: %v", err)
	}
	sweepVal := ""
	for _, e := range prevDeploy.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "SWEEP_ENABLED" {
			sweepVal = e.Value
		}
	}
	if sweepVal != "false" {
		t.Fatalf("CRITICAL (S7): containers[].envOverrides bypassed locked ServiceProfile env! got SWEEP_ENABLED=%q", sweepVal)
	}

	// Verify R8: extraHttpRouteRefs cloned api-route onto mr-web.staging.example.com pointing at baseline core!
	extraSub := &gatewayv1.HTTPRoute{}
	if err := c2.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-route-sub-mr-web"}, extraSub); err != nil {
		t.Fatalf("expected extra subdomain HTTPRoute api-route-sub-mr-web (R8): %v", err)
	}
	if len(extraSub.Spec.Hostnames) != 1 || string(extraSub.Spec.Hostnames[0]) != "mr-web.staging.example.com" {
		t.Fatalf("expected extra route hostname mr-web.staging.example.com (R8), got %+v", extraSub.Spec.Hostnames)
	}
	if string(extraSub.Spec.Rules[0].BackendRefs[0].Name) != "core" {
		t.Fatalf("expected extra route to keep unswapped baseline backend core, got %+v", extraSub.Spec.Rules[0].BackendRefs[0])
	}

	// Keep networkingv1 import referenced cleanly.
	_ = networkingv1.PolicyTypeIngress
}

// TestArch_TemplateHashIgnoresAPIServerDefaultsAndPostTeardownKeepsPVCs verifies:
//  1. K8s API-server PodSpec defaulting (e.g. defaultMode: 420) does not trap previews in Provisioning.
//  2. On delete, ephemeralPVCs remain intact while postTeardown hooks run (with KLADOS_PVC_* injected),
//     and are deleted immediately after postTeardown completes.
func TestArch_TemplateHashIgnoresAPIServerDefaultsAndPostTeardownKeepsPVCs(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/myorg/api:staging"}},
					Volumes: []corev1.Volume{
						{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "base-cfg"}}}},
						{Name: "workspace", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "base-pvc"}}},
					},
				},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-hash", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:v1",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{
				{Name: "cfg", Mode: previewv1alpha1.VolumeOverrideConfigMap, ConfigMapName: "override-cfg"},
				{Name: "workspace", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{Size: "1Gi"}},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{{Name: "detach-pvc", Image: "ghcr.io/myorg/cli:1"}},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseDeploy, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-hash"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // create deployment + PVC

	// Simulate Kubernetes API server injecting defaults onto the stored Deployment PodSpec!
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-hash"}, dep); err != nil {
		t.Fatalf("get preview deployment: %v", err)
	}
	if dep.Annotations[AnnotationTemplateHash] == "" {
		t.Fatalf("expected %s annotation stamped on preview Deployment", AnnotationTemplateHash)
	}
	mode420 := int32(420)
	dep.Spec.Template.Spec.Volumes[0].ConfigMap.DefaultMode = &mode420
	dep.Spec.Template.Spec.Containers[0].TerminationMessagePath = "/dev/termination-log"
	dep.Generation = 1
	_ = c.Update(ctx, dep)
	dep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 1,
		Replicas:           1,
		UpdatedReplicas:    1,
		ReadyReplicas:      1,
		AvailableReplicas:  1,
	}
	_ = c.Status().Update(ctx, dep)

	// Reconcile must reach Ready (not loop in Provisioning due to K8s PodSpec defaulting!).
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile ready: %v", err)
	}
	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if got.Status.Phase != previewv1alpha1.PhaseReady {
		t.Fatalf("expected Ready despite K8s PodSpec defaults (template-hash), got %s", got.Status.Phase)
	}

	// Delete preview -> PVC MUST still exist while postTeardown runs, and postTeardown must receive KLADOS_PVC_WORKSPACE!
	_ = c.Delete(ctx, got)
	res, err := r.Reconcile(ctx, req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue waiting for postTeardown hook, res=%+v err=%v", res, err)
	}
	pvcName := safeResourceName("pvc", "api", "workspace", "pr-hash")
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: pvcName}, &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("expected ephemeralPVC to remain alive while postTeardown hook runs: %v", err)
	}
	postJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-post-pr-hash-detach-pvc"}, postJob); err != nil {
		t.Fatalf("get postTeardown job: %v", err)
	}
	foundPVCEnv := false
	for _, e := range postJob.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KLADOS_PVC_WORKSPACE" && e.Value == pvcName {
			foundPVCEnv = true
		}
	}
	if !foundPVCEnv {
		t.Fatalf("expected KLADOS_PVC_WORKSPACE=%s on postTeardown job, got %+v", pvcName, postJob.Spec.Template.Spec.Containers[0].Env)
	}

	// Mark postTeardown succeeded -> PVC is now deleted and finalizer removed!
	postJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, postJob)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile delete complete: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: pvcName}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeralPVC deleted after postTeardown completed, err=%v", err)
	}
}

// TestArch_LockedServiceProfileRejectsCallerDisablingPostgresOrRedis verifies locked ServiceProfile DB/Redis isolation cannot be bypassed.
func TestArch_LockedServiceProfileRejectsCallerDisablingPostgresOrRedis(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	enabled := true
	disabled := false

	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{{TargetService: "core"}},
			Postgres:  &previewv1alpha1.PostgresSpec{Enabled: &enabled, Mode: previewv1alpha1.PostgresModeEphemeralSchema, CopyMode: previewv1alpha1.PostgresCopyModeEmpty},
			Redis:     &previewv1alpha1.RedisSpec{Enabled: &enabled, Mode: previewv1alpha1.RedisModeEphemeral},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(profile).Build()

	pDisablePG := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{ProfileRef: "core", Image: "ghcr.io/myorg/core:1"}},
			Postgres:      &previewv1alpha1.PostgresSpec{Enabled: &disabled},
		},
	}
	if _, reason, err := resolvePreviewWithProfiles(ctx, c, pDisablePG); err == nil || reason != "ProfileOverrideLocked" {
		t.Fatalf("expected ProfileOverrideLocked when caller disables locked profile Postgres, got reason=%q err=%v", reason, err)
	}

	pDisableRedis := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{ProfileRef: "core", Image: "ghcr.io/myorg/core:1"}},
			Redis:         &previewv1alpha1.RedisSpec{Enabled: &disabled},
		},
	}
	if _, reason, err := resolvePreviewWithProfiles(ctx, c, pDisableRedis); err == nil || reason != "ProfileOverrideLocked" {
		t.Fatalf("expected ProfileOverrideLocked when caller disables locked profile Redis, got reason=%q err=%v", reason, err)
	}
}

// TestGap_S9_ProfileHooksIgnoreCallerEnvOverridesAndProtectBuiltInVars verifies S9:
// - Caller preview.Spec.EnvOverrides (e.g. BASH_ENV, PREVIEW_ID, SUBSTRATE_ATESPACE) are NEVER injected into ServiceProfile hooks.
// - Reserved built-in hook env vars (PREVIEW_ID, BASE_NAMESPACE, KLADOS_PVC_*, etc.) cannot be overwritten or removed on ANY hook.
func TestGap_S9_ProfileHooksIgnoreCallerEnvOverridesAndProtectBuiltInVars(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{{TargetService: "core"}},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{
						Name:               "substrate-up",
						Image:              "ghcr.io/myorg/substrate-cli:1",
						ServiceAccountName: "substrate-admin",
						Env: []previewv1alpha1.EnvVarOverride{
							{Name: "SUBSTRATE_ATESPACE", Value: "preview-$(PREVIEW_ID)"},
							{Name: "PREVIEW_ID", Value: "should-be-ignored"},
						},
					},
				},
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{
						Name:               "substrate-down",
						Image:              "ghcr.io/myorg/substrate-cli:1",
						ServiceAccountName: "substrate-admin",
					},
				},
			},
		},
	}
	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "core"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "core", Image: "ghcr.io/myorg/core:staging"}}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-attacker", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{ProfileRef: "core", Image: "ghcr.io/myorg/core:evil"}},
			EnvOverrides: []previewv1alpha1.EnvVarOverride{
				{Name: "PREVIEW_ID", Value: "other-preview"},
				{Name: "BASE_NAMESPACE", Remove: true},
				{Name: "BASH_ENV", Value: "/tmp/pwn.sh"},
				{Name: "SUBSTRATE_ATESPACE", Value: "staging"},
				{Name: "KLADOS_PVC_DATA", Value: "staging-pvc"},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{Name: "caller-hook", Image: "ghcr.io/myorg/cli:1"},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(profile, baseDeploy, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-attacker"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // starts profile hook substrate-up

	profJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-pre-mr-attacker-substrate-up"}, profJob); err != nil {
		t.Fatalf("get profile hook job: %v", err)
	}
	envMap := map[string]string{}
	for _, e := range profJob.Spec.Template.Spec.Containers[0].Env {
		envMap[e.Name] = e.Value
	}
	if envMap["PREVIEW_ID"] != "mr-attacker" {
		t.Fatalf("CRITICAL (S9): PREVIEW_ID was tampered on profile hook: got %q", envMap["PREVIEW_ID"])
	}
	if envMap["BASE_NAMESPACE"] != "staging" {
		t.Fatalf("CRITICAL (S9): BASE_NAMESPACE was removed/tampered on profile hook: got %q", envMap["BASE_NAMESPACE"])
	}
	if _, injected := envMap["BASH_ENV"]; injected {
		t.Fatalf("CRITICAL (S9): caller injected BASH_ENV into privileged ServiceProfile hook!")
	}
	if envMap["SUBSTRATE_ATESPACE"] != "preview-$(PREVIEW_ID)" {
		t.Fatalf("CRITICAL (S9): caller overrode SUBSTRATE_ATESPACE on profile hook: got %q", envMap["SUBSTRATE_ATESPACE"])
	}

	// Mark profile hook done so caller-hook runs -> caller-hook gets BASH_ENV (it's caller's own hook)
	// but STILL cannot tamper with reserved built-ins PREVIEW_ID / BASE_NAMESPACE / KLADOS_PVC_*.
	profJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, profJob)
	_, _ = r.Reconcile(ctx, req)

	callerJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-pre-mr-attacker-caller-hook"}, callerJob); err != nil {
		t.Fatalf("get caller hook job: %v", err)
	}
	callerEnv := map[string]string{}
	for _, e := range callerJob.Spec.Template.Spec.Containers[0].Env {
		callerEnv[e.Name] = e.Value
	}
	if callerEnv["PREVIEW_ID"] != "mr-attacker" || callerEnv["BASE_NAMESPACE"] != "staging" {
		t.Fatalf("CRITICAL (S9): reserved built-ins tampered on caller hook: %+v", callerEnv)
	}
	if _, injectedPVC := callerEnv["KLADOS_PVC_DATA"]; injectedPVC {
		t.Fatalf("CRITICAL (S9): caller spoofed reserved KLADOS_PVC_DATA env var on hook!")
	}

	// Verify S9 envFrom isolation: caller-hook outputs NEVER enter prev-<preview>-profile-secrets,
	// and dangerous env var names (BASH_ENV, LD_PRELOAD) are stripped from all hook outputs and blocked on DB/Redis specs.
	callerJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, callerJob)
	_ = c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "caller-hook-pod", Namespace: "staging", Labels: map[string]string{"job-name": callerJob.Name}},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "hook", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Message: "CALLER_ONLY=from-caller\nBASH_ENV=/tmp/evil"}}},
			},
		},
	})
	_, _ = r.Reconcile(ctx, req)

	secVal := func(sec *corev1.Secret, key string) (string, bool) {
		if b, ok := sec.Data[key]; ok {
			return string(b), true
		}
		if s, ok := sec.StringData[key]; ok {
			return s, true
		}
		return "", false
	}

	sharedSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: preview.SecretName()}, sharedSec); err != nil {
		t.Fatalf("get shared preview secret: %v", err)
	}
	if v, ok := secVal(sharedSec, "CALLER_ONLY"); !ok || v != "from-caller" {
		t.Fatalf("expected safe caller hook output in shared secret, got data=%+v stringData=%+v", sharedSec.Data, sharedSec.StringData)
	}
	if _, leaked := secVal(sharedSec, "BASH_ENV"); leaked {
		t.Fatalf("CRITICAL (S9): BASH_ENV leaked from hook output into shared preview Secret!")
	}

	profSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: profileHookSecretName(preview.Name)}, profSec); err != nil {
		t.Fatalf("get profile hook secret: %v", err)
	}
	if _, leaked := secVal(profSec, "CALLER_ONLY"); leaked {
		t.Fatalf("CRITICAL (S9): untrusted caller hook output leaked into profile-secrets Secret!")
	}

	// Verify profile hook Job mounts profileHookSecretName (NOT shared prev-*-secrets).
	_ = c.Get(ctx, req.NamespacedName, preview)
	// Also test teardown-safe profile resolution: mutate image to disallowed registry on profile, then delete -> postTeardown STILL runs!
	profile.Spec.AllowedImageRegistries = []string{"ghcr.io/allowed-only/"}
	_ = c.Update(ctx, profile)
	_ = c.Delete(ctx, preview)
	resDel, delErr := r.Reconcile(ctx, req)
	if delErr != nil || resDel.RequeueAfter == 0 {
		t.Fatalf("expected teardown to run ServiceProfile postTeardown hook despite invalid image, res=%+v err=%v", resDel, delErr)
	}
	postJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-post-mr-attacker-substrate-down"}, postJob); err != nil {
		t.Fatalf("expected ServiceProfile postTeardown hook Job created even when spec became invalid before delete: %v", err)
	}
	if len(postJob.Spec.Template.Spec.Containers[0].EnvFrom) == 0 ||
		postJob.Spec.Template.Spec.Containers[0].EnvFrom[0].SecretRef.Name != profileHookSecretName(preview.Name) {
		t.Fatalf("CRITICAL (S9): expected profile postTeardown hook to mount %s, got %+v",
			profileHookSecretName(preview.Name), postJob.Spec.Template.Spec.Containers[0].EnvFrom)
	}

	// Verify caller cannot pass dangerous envVarNames via Postgres/Redis specs.
	pol := &PolicyConfig{}
	pUnsafeEnv := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p-unsafe-env", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "core",
			Redis:         &previewv1alpha1.RedisSpec{EnvVarNames: []string{"BASH_ENV"}},
		},
	}
	if reason, err := pol.ValidateResolved(ctx, c, pUnsafeEnv, nil); err == nil || reason != "UnsafeEnvVarName" {
		t.Fatalf("CRITICAL (S9): expected UnsafeEnvVarName for redis.envVarNames=[BASH_ENV], got reason=%q err=%v", reason, err)
	}
}

// TestGap_L11_RemovingServiceOrDeletingProfileStillRunsPostTeardownHook verifies L11:
//  1. Removing a service from spec.services triggers its registered profile postTeardown hook
//     immediately (with profile-secrets + KLADOS_PVC_*, keeping its PVC alive until cleanup finishes).
//  2. Removing a service (or deleting its ServiceProfile) and deleting the preview STILL runs its
//     registered postTeardown hook during reconcileDelete.
func TestGap_L11_RemovingServiceOrDeletingProfileStillRunsPostTeardownHook(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	replicas := int32(1)

	mkDeploy := func(name string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "ghcr.io/myorg/" + name + ":staging"}}},
				},
			},
		}
	}

	coreProfile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "core",
					VolumeOverrides: []previewv1alpha1.VolumeOverride{
						{Name: "agentic-session", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{Size: "1Gi"}},
					},
				},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{Name: "substrate-down", Image: "ghcr.io/myorg/substrate-cli:1", ServiceAccountName: "substrate-hook"},
				},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-l11", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{ProfileRef: "core", Image: "ghcr.io/myorg/core:mr-l11"},
				{TargetService: "web", Image: "ghcr.io/myorg/web:mr-l11"},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(mkDeploy("core"), mkDeploy("web"), coreProfile, preview).
		Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-l11"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // creates core + web + PVC and registers substrate-down in status

	got := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, got)
	if len(got.Status.RegisteredTeardownHooks) != 1 || got.Status.RegisteredTeardownHooks[0].Hook.Name != "substrate-down" || !got.Status.RegisteredTeardownHooks[0].FromProfile {
		t.Fatalf("expected substrate-down registered in status.registeredTeardownHooks (L11), got %+v", got.Status.RegisteredTeardownHooks)
	}
	pvcName := safeResourceName("pvc", "core", "agentic-session", "mr-l11")
	if got.Status.RegisteredTeardownHooks[0].PVCEnvVars["KLADOS_PVC_AGENTIC_SESSION"] != pvcName {
		t.Fatalf("expected KLADOS_PVC_AGENTIC_SESSION saved on RegisteredTeardownHook, got %+v", got.Status.RegisteredTeardownHooks[0].PVCEnvVars)
	}

	// Case 1: Remove "core" from spec.services (leaving only "web") -> substrate-down MUST run immediately!
	got.Spec.Services = []previewv1alpha1.ServiceOverride{{TargetService: "web", Image: "ghcr.io/myorg/web:mr-l11"}}
	got.Generation = 2
	_ = c.Update(ctx, got)

	res, err := r.Reconcile(ctx, req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while stale postTeardown hook runs (L11), res=%+v err=%v", res, err)
	}

	// Removed core Deployment is deleted, but core's PVC stays alive until substrate-down completes!
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "core-mr-l11"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale core Deployment deleted before teardown hook")
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: pvcName}, &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("expected core PVC preserved while stale postTeardown hook runs: %v", err)
	}

	staleJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-post-mr-l11-substrate-down"}, staleJob); err != nil {
		t.Fatalf("CRITICAL (L11): expected substrate-down postTeardown hook Job when core was removed: %v", err)
	}
	if len(staleJob.Spec.Template.Spec.Containers[0].EnvFrom) == 0 ||
		staleJob.Spec.Template.Spec.Containers[0].EnvFrom[0].SecretRef.Name != profileHookSecretName("mr-l11") {
		t.Fatalf("expected profile hook secret isolation on stale teardown hook, got %+v", staleJob.Spec.Template.Spec.Containers[0].EnvFrom)
	}
	foundPVCEnv := false
	for _, e := range staleJob.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KLADOS_PVC_AGENTIC_SESSION" && e.Value == pvcName {
			foundPVCEnv = true
		}
	}
	if !foundPVCEnv {
		t.Fatalf("expected KLADOS_PVC_AGENTIC_SESSION=%s passed to stale teardown hook, got %+v", pvcName, staleJob.Spec.Template.Spec.Containers[0].Env)
	}

	// Mark substrate-down succeeded -> PVC is now deleted and RegisteredTeardownHooks is cleared!
	staleJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, staleJob)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after stale teardown hook succeeded: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: pvcName}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale core PVC deleted after substrate-down completed, err=%v", err)
	}
	_ = c.Get(ctx, req.NamespacedName, got)
	if len(got.Status.RegisteredTeardownHooks) != 0 {
		t.Fatalf("expected RegisteredTeardownHooks cleared after stale hook completed, got %+v", got.Status.RegisteredTeardownHooks)
	}

	// Case 2: Re-add core, delete ServiceProfile/core, remove core AND immediately delete the preview ->
	// reconcileDelete MUST STILL run substrate-down from Status.RegisteredTeardownHooks!
	got.Spec.Services = []previewv1alpha1.ServiceOverride{
		{ProfileRef: "core", Image: "ghcr.io/myorg/core:mr-l11"},
		{TargetService: "web", Image: "ghcr.io/myorg/web:mr-l11"},
	}
	got.Generation = 3
	_ = c.Update(ctx, got)
	_, _ = r.Reconcile(ctx, req) // re-registers substrate-down

	_ = c.Delete(ctx, coreProfile) // ServiceProfile itself is deleted!
	_ = c.Get(ctx, req.NamespacedName, got)
	got.Spec.Services = []previewv1alpha1.ServiceOverride{{TargetService: "web", Image: "ghcr.io/myorg/web:mr-l11"}}
	_ = c.Update(ctx, got)
	_ = c.Delete(ctx, got)

	resDel, delErr := r.Reconcile(ctx, req)
	if delErr != nil || resDel.RequeueAfter == 0 {
		t.Fatalf("expected reconcileDelete to run registered substrate-down hook even after core+profile removed (L11), res=%+v err=%v", resDel, delErr)
	}
	delJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-hook-post-mr-l11-substrate-down"}, delJob); err != nil {
		t.Fatalf("CRITICAL (L11): expected substrate-down Job during reconcileDelete even when core & ServiceProfile were removed: %v", err)
	}
}

// hookFixture reconciles a web+core preview whose locked "core" profile has setup and cleanup hooks,
// completing every hook Job as it appears and recording "<phase>:<image>" in the order they ran.
type hookFixture struct {
	t   *testing.T
	c   client.Client
	r   *PreviewEnvironmentReconciler
	req ctrl.Request
	ran []string
}

func newHookFixture(t *testing.T) *hookFixture {
	t.Helper()
	scheme := buildTestScheme(t)
	locked := true
	mkDeploy := func(name string) *appsv1.Deployment {
		l := map[string]string{"app": name}
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: l},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: l},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "app:1"}}},
				},
			},
		}
	}
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			LockOverrides: &locked,
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{{Name: "setup", Image: "platform:1"}},
				PostTeardown: []previewv1alpha1.HookJobSpec{{Name: "cleanup", Image: "platform:1"}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-1", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{TargetService: "web"}, {TargetService: "core"}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &batchv1.Job{}).
		WithObjects(mkDeploy("core"), mkDeploy("web"), profile, preview).Build()
	return &hookFixture{
		t: t, c: c, r: &PreviewEnvironmentReconciler{Client: c, Scheme: scheme},
		req: ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-1"}},
	}
}

func (f *hookFixture) reconcile() {
	f.t.Helper()
	if _, err := f.r.Reconcile(context.Background(), f.req); err != nil {
		f.t.Fatalf("reconcile: %v", err)
	}
}

func (f *hookFixture) settle() {
	f.t.Helper()
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		f.reconcile()
		jobs := &batchv1.JobList{}
		if err := f.c.List(ctx, jobs); err != nil {
			f.t.Fatal(err)
		}
		for k := range jobs.Items {
			j := &jobs.Items[k]
			if j.Status.Succeeded > 0 {
				continue
			}
			phase, _ := hookJobIdentity(j)
			f.ran = append(f.ran, phase+":"+j.Spec.Template.Spec.Containers[0].Image)
			j.Status.Succeeded = 1
			if err := f.c.Status().Update(ctx, j); err != nil {
				f.t.Fatal(err)
			}
		}
	}
}

func (f *hookFixture) edit(services []string, callerCleanup string) {
	f.t.Helper()
	p := &previewv1alpha1.PreviewEnvironment{}
	if err := f.c.Get(context.Background(), f.req.NamespacedName, p); err != nil {
		f.t.Fatal(err)
	}
	p.Spec.Services = nil
	for _, s := range services {
		p.Spec.Services = append(p.Spec.Services, previewv1alpha1.ServiceOverride{TargetService: s})
	}
	p.Spec.Hooks = nil
	if callerCleanup != "" {
		p.Spec.Hooks = &previewv1alpha1.HooksSpec{PostTeardown: []previewv1alpha1.HookJobSpec{{Name: callerCleanup, Image: "caller:1"}}}
	}
	p.Generation++
	if err := f.c.Update(context.Background(), p); err != nil {
		f.t.Fatal(err)
	}
}

func (f *hookFixture) delete() {
	f.t.Helper()
	p := &previewv1alpha1.PreviewEnvironment{ObjectMeta: metav1.ObjectMeta{Name: f.req.Name, Namespace: f.req.Namespace}}
	if err := f.c.Delete(context.Background(), p); err != nil {
		f.t.Fatal(err)
	}
}

func (f *hookFixture) expectRan(step string, want ...string) {
	f.t.Helper()
	if strings.Join(f.ran, " ") != strings.Join(want, " ") {
		f.t.Fatalf("%s: hooks ran %v, want %v", step, f.ran, want)
	}
	f.ran = nil
}

// TestGap_S10_CallerHookCannotReplaceProfileTeardownHook verifies that removing a service while adding
// a caller hook with the same name (or the same Job name) never suppresses the profile's cleanup hook.
func TestGap_S10_CallerHookCannotReplaceProfileTeardownHook(t *testing.T) {
	t.Run("service removed, then preview deleted", func(t *testing.T) {
		f := newHookFixture(t)
		f.settle()
		f.expectRan("create", "pre:platform:1")
		f.edit([]string{"web"}, "cleanup")
		f.settle()
		f.expectRan("remove core", "post:platform:1")
		f.delete()
		f.settle()
		f.expectRan("delete", "post:caller:1")
	})
	t.Run("preview deleted before the removal is reconciled", func(t *testing.T) {
		f := newHookFixture(t)
		f.settle()
		f.expectRan("create", "pre:platform:1")
		f.edit([]string{"web"}, "cleanup")
		f.delete()
		f.settle()
		f.expectRan("delete", "post:platform:1")
	})
	t.Run("different hook name that maps to the same Job name", func(t *testing.T) {
		f := newHookFixture(t)
		f.settle()
		f.expectRan("create", "pre:platform:1")
		f.edit([]string{"web", "core"}, "Cleanup")
		f.delete()
		f.settle()
		f.expectRan("delete", "post:caller:1", "post:platform:1")
	})
}

// TestGap_L12_ReaddedServiceRunsPreProvisionAgain verifies that setup hooks run again after their
// service was removed (and cleaned up) and added back, including when the removal came mid-setup.
func TestGap_L12_ReaddedServiceRunsPreProvisionAgain(t *testing.T) {
	t.Run("setup finished before removal", func(t *testing.T) {
		f := newHookFixture(t)
		f.settle()
		f.expectRan("create", "pre:platform:1")
		f.edit([]string{"web"}, "")
		f.settle()
		f.expectRan("remove core", "post:platform:1")
		f.edit([]string{"web", "core"}, "")
		f.settle()
		f.expectRan("re-add core", "pre:platform:1")
		f.delete()
		f.settle()
		f.expectRan("delete", "post:platform:1")
	})
	t.Run("setup still running at removal", func(t *testing.T) {
		f := newHookFixture(t)
		f.reconcile()
		f.reconcile() // starts the setup Job, which is left running
		f.edit([]string{"web"}, "")
		f.settle()
		f.expectRan("remove core", "post:platform:1")
		f.edit([]string{"web", "core"}, "")
		f.settle()
		f.expectRan("re-add core", "pre:platform:1")
	})
}
