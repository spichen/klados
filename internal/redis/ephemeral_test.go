package redis

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

func TestEphemeralProvisioner_LifecycleWithAuthAndNetworkPolicy(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&appsv1.Deployment{}).
		Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-42", Namespace: "staging", UID: "uid-42"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:mr-42",
			Redis: &previewv1alpha1.RedisSpec{
				Mode:            previewv1alpha1.RedisModeEphemeral,
				EnvVarNames:     []string{"JOBS_REDIS_URL"},
				MaxMemory:       "256mb",
				MaxMemoryPolicy: "volatile-lru",
				ExtraArgs:       []string{"--hz", "20"},
				Resources: &corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
			},
		},
	}

	if !preview.Spec.Redis.IsEnabled() {
		t.Fatalf("expected ephemeral RedisSpec.IsEnabled() to be true even without ServiceRef")
	}

	// Default mode without ServiceRef should be ephemeral (D5).
	defaultSpec := &previewv1alpha1.RedisSpec{}
	if defaultSpec.EffectiveMode() != previewv1alpha1.RedisModeEphemeral {
		t.Fatalf("expected default Redis mode to be ephemeral, got %s", defaultSpec.EffectiveMode())
	}

	prov := &EphemeralProvisioner{
		Scheme: scheme,
		PodDefaults: &poddefaults.Config{
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
			NodeSelector:     map[string]string{"pool": "preview"},
		},
	}
	ctx := context.Background()

	// First provision creates auth Secret, Deployment, Service, and NetworkPolicy.
	res, err := prov.Provision(ctx, c, preview)
	if err != nil {
		t.Fatalf("provision step 1: %v", err)
	}
	if res.Ready {
		t.Fatalf("expected Ready=false before deployment becomes available")
	}
	if res.ServiceName != "redis-prev-mr-42" || !strings.HasPrefix(res.URL, "redis://:") || !strings.HasSuffix(res.URL, "@redis-prev-mr-42:6379/0") {
		t.Fatalf("expected password-authenticated redis URL, got: %+v", res)
	}
	if res.EnvVars["REDIS_URL"] != res.URL || res.EnvVars["JOBS_REDIS_URL"] != res.URL {
		t.Fatalf("expected multiple Redis env vars (D4), got %+v", res.EnvVars)
	}

	// Verify auth Secret exists with ownerRef (S5, L4).
	authSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42-auth"}, authSec); err != nil {
		t.Fatalf("get ephemeral redis auth secret: %v", err)
	}
	if len(authSec.OwnerReferences) != 1 {
		t.Fatalf("expected ownerRef on redis auth secret")
	}

	// Verify Deployment has custom resources, maxmemory args, pullSecrets, nodeSelector, and requirepass env (D6, M9, S5).
	deploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, deploy); err != nil {
		t.Fatalf("get ephemeral redis deployment: %v", err)
	}
	ctr := deploy.Spec.Template.Spec.Containers[0]
	if ctr.Image != DefaultEphemeralImage {
		t.Fatalf("expected default image %s, got %s", DefaultEphemeralImage, ctr.Image)
	}
	if ctr.Resources.Limits.Memory().String() != "512Mi" {
		t.Fatalf("expected custom 512Mi memory limit, got %s", ctr.Resources.Limits.Memory().String())
	}
	argsStr := strings.Join(ctr.Args, " ")
	if !strings.Contains(argsStr, "--maxmemory 256mb") || !strings.Contains(argsStr, "--maxmemory-policy volatile-lru") || !strings.Contains(argsStr, "--hz 20") {
		t.Fatalf("unexpected redis args: %v", ctr.Args)
	}
	if len(deploy.Spec.Template.Spec.ImagePullSecrets) != 1 || deploy.Spec.Template.Spec.NodeSelector["pool"] != "preview" {
		t.Fatalf("expected pod defaults applied to ephemeral redis deployment")
	}

	// Verify NetworkPolicy isolates Redis pod to preview pods (S5).
	np := &networkingv1.NetworkPolicy{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, np); err != nil {
		t.Fatalf("get ephemeral redis networkpolicy: %v", err)
	}
	if np.Spec.Ingress[0].From[0].PodSelector.MatchLabels["klados.io/environment"] != "mr-42" {
		t.Fatalf("unexpected NetworkPolicy ingress selector: %+v", np.Spec.Ingress)
	}

	// Mark Deployment ready.
	deploy.Status.AvailableReplicas = 1
	if err := c.Status().Update(ctx, deploy); err != nil {
		t.Fatalf("update deployment status: %v", err)
	}

	res, err = prov.Provision(ctx, c, preview)
	if err != nil || !res.Ready {
		t.Fatalf("expected Ready=true, res=%+v err=%v", res, err)
	}

	// Teardown deletes Deployment, Service, auth Secret, and NetworkPolicy.
	if err := prov.Teardown(ctx, c, preview); err != nil {
		t.Fatalf("teardown: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected deployment deleted, err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42-auth"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected auth secret deleted, err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected networkpolicy deleted, err=%v", err)
	}
}

func TestEphemeralProvisioner_DefaultsToNoEvictionPolicy(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-bullmq", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "worker",
			Image:         "app:1",
			Redis: &previewv1alpha1.RedisSpec{
				Mode: previewv1alpha1.RedisModeEphemeral,
			},
		},
	}

	prov := &EphemeralProvisioner{Scheme: scheme}
	if _, err := prov.Provision(context.Background(), c, preview); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	deploy := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-bullmq"}, deploy); err != nil {
		t.Fatalf("get redis deployment: %v", err)
	}
	argsStr := strings.Join(deploy.Spec.Template.Spec.Containers[0].Args, " ")
	if !strings.Contains(argsStr, "--maxmemory-policy noeviction") {
		t.Fatalf("CRITICAL (D7): expected default --maxmemory-policy noeviction for BullMQ/queue safety, got args: %v", deploy.Spec.Template.Spec.Containers[0].Args)
	}
}

func TestEphemeralProvisioner_RefusesToOverwriteOrDeleteNonOwnedResources(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	existing := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "redis-prev-collide",
			Namespace: "staging",
			Labels:    map[string]string{"app": "unrelated-redis"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "collide", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Redis:         &previewv1alpha1.RedisSpec{Mode: previewv1alpha1.RedisModeEphemeral},
		},
	}

	prov := &EphemeralProvisioner{Scheme: scheme}
	if _, err := prov.Provision(context.Background(), c, preview); err == nil {
		t.Fatalf("expected ownership collision error when non-Klados redis Deployment exists")
	}
	if err := prov.Teardown(context.Background(), c, preview); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "redis-prev-collide"}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("expected non-Klados Deployment to survive Teardown: %v", err)
	}
}

func TestGap_P17_EphemeralRedisNonRootAndDirectCommandWithoutAuth(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	authOff := false
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-noauth", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Redis: &previewv1alpha1.RedisSpec{
				Mode: previewv1alpha1.RedisModeEphemeral,
				Auth: &authOff,
			},
		},
	}

	prov := &EphemeralProvisioner{Scheme: scheme}
	if _, err := prov.Provision(context.Background(), c, preview); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	dep := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-noauth"}, dep); err != nil {
		t.Fatalf("get redis deployment: %v", err)
	}
	sc := dep.Spec.Template.Spec.SecurityContext
	if sc == nil || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot ||
		sc.RunAsUser == nil || *sc.RunAsUser != 999 ||
		sc.RunAsGroup == nil || *sc.RunAsGroup != 999 ||
		sc.FSGroup == nil || *sc.FSGroup != 999 {
		t.Fatalf("CRITICAL (P17): expected non-root UID/GID/FSGroup 999 on ephemeral Redis pod, got %+v", sc)
	}
	ctr := dep.Spec.Template.Spec.Containers[0]
	if len(ctr.Command) != 1 || ctr.Command[0] != "redis-server" {
		t.Fatalf("CRITICAL (P17): expected direct [redis-server] command when auth=false to bypass root entrypoint, got %v", ctr.Command)
	}
}
