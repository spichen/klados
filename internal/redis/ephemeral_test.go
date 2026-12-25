package redis

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

func TestEphemeralProvisioner_Lifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&appsv1.Deployment{}).
		Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-42", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:mr-42",
			Redis: &previewv1alpha1.RedisSpec{
				Mode: previewv1alpha1.RedisModeEphemeral,
			},
		},
	}

	if !preview.Spec.Redis.IsEnabled() {
		t.Fatalf("expected ephemeral RedisSpec.IsEnabled() to be true even without ServiceRef")
	}

	prov := NewEphemeralProvisioner()
	ctx := context.Background()

	// First provision creates Deployment + Service and reports not yet Ready.
	res, err := prov.Provision(ctx, c, preview)
	if err != nil {
		t.Fatalf("provision step 1: %v", err)
	}
	if res.Ready {
		t.Fatalf("expected Ready=false before deployment becomes available")
	}
	if res.ServiceName != "redis-prev-mr-42" || res.URL != "redis://redis-prev-mr-42:6379/0" {
		t.Fatalf("unexpected ephemeral redis result: %+v", res)
	}

	deploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, deploy); err != nil {
		t.Fatalf("get ephemeral redis deployment: %v", err)
	}
	if deploy.Spec.Template.Spec.Containers[0].Image != DefaultEphemeralImage {
		t.Fatalf("expected default image %s, got %s", DefaultEphemeralImage, deploy.Spec.Template.Spec.Containers[0].Image)
	}

	svc := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, svc); err != nil {
		t.Fatalf("get ephemeral redis service: %v", err)
	}

	// Mark Deployment ready.
	deploy.Status.AvailableReplicas = 1
	if err := c.Status().Update(ctx, deploy); err != nil {
		t.Fatalf("update deployment status: %v", err)
	}

	// Second provision reports Ready=true.
	res, err = prov.Provision(ctx, c, preview)
	if err != nil {
		t.Fatalf("provision step 2: %v", err)
	}
	if !res.Ready {
		t.Fatalf("expected Ready=true after deployment becomes available")
	}

	// Teardown deletes both Deployment and Service.
	if err := prov.Teardown(ctx, c, preview); err != nil {
		t.Fatalf("teardown: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral redis deployment deleted, err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-42"}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral redis service deleted, err=%v", err)
	}
}
