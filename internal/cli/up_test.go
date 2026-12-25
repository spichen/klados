package cli

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestParseSwapSpec(t *testing.T) {
	svc, err := parseSwapSpec("api-service=registry.gitlab.com/org/api:mr-42,route=api-service-route,container=api,subdomain=api-42,kind=StatefulSet,svc=api-svc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc.TargetService != "api-service" || svc.Image != "registry.gitlab.com/org/api:mr-42" ||
		svc.HTTPRouteRef != "api-service-route" || svc.ContainerName != "api" || svc.SubdomainPrefix != "api-42" ||
		svc.WorkloadKind != previewv1alpha1.WorkloadKindStatefulSet || svc.ServiceName != "api-svc" {
		t.Fatalf("unexpected parsed ServiceOverride: %+v", svc)
	}

	// Omitting =<image> inherits the baseline workload image.
	inherited, err := parseSwapSpec("core,route=staging-route,mesh")
	if err != nil {
		t.Fatalf("unexpected error for baseline-inheriting swap: %v", err)
	}
	if inherited.TargetService != "core" || inherited.Image != "" || inherited.HTTPRouteRef != "staging-route" || !inherited.MeshRouting {
		t.Fatalf("unexpected baseline-inheriting swap: %+v", inherited)
	}

	if _, err := parseSwapSpec("api="); err == nil {
		t.Fatalf("expected error for empty image after '='")
	}
	if _, err := parseSwapSpec(""); err == nil {
		t.Fatalf("expected error for empty swap spec")
	}
	if _, err := parseSwapSpec("api=img:1,unknown=foo"); err == nil {
		t.Fatalf("expected error for unknown option")
	}
	if _, err := parseSwapSpec("api=img:1,kind=CronJob"); err == nil {
		t.Fatalf("expected error for unsupported workload kind")
	}

	meshSvc, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh")
	if err != nil {
		t.Fatalf("unexpected error for bare mesh option: %v", err)
	}
	if !meshSvc.MeshRouting || meshSvc.TargetService != "billing-service" {
		t.Fatalf("expected MeshRouting=true, got %+v", meshSvc)
	}

	meshExplicit, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=true")
	if err != nil || !meshExplicit.MeshRouting {
		t.Fatalf("expected MeshRouting=true for mesh=true, got %+v err=%v", meshExplicit, err)
	}

	meshOff, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=false")
	if err != nil || meshOff.MeshRouting {
		t.Fatalf("expected MeshRouting=false for mesh=false, got %+v err=%v", meshOff, err)
	}

	if _, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=invalid"); err == nil {
		t.Fatalf("expected error for invalid mesh boolean value")
	}
}

func TestWaitForReady_WaitsForObservedGeneration(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	// Preview has Generation=2, but stale Status.ObservedGeneration=1 and Phase=Ready (L2).
	p := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-42", Namespace: "staging", Generation: 2},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:v2"},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			ObservedGeneration: 1,
			Phase:              previewv1alpha1.PhaseReady,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(p).Build()
	key := types.NamespacedName{Namespace: "staging", Name: "mr-42"}

	// Should time out rather than falsely returning Ready for stale generation 1.
	_, err := waitForReady(context.Background(), c, key, 2, 60*time.Millisecond, 15*time.Millisecond)
	if err == nil {
		t.Fatalf("expected waitForReady to ignore stale Ready from generation 1")
	}

	// Once controller updates ObservedGeneration=2 and Phase=Ready, waitForReady succeeds immediately.
	p.Status.ObservedGeneration = 2
	if err := c.Status().Update(context.Background(), p); err != nil {
		t.Fatalf("update status: %v", err)
	}
	got, err := waitForReady(context.Background(), c, key, 2, 200*time.Millisecond, 15*time.Millisecond)
	if err != nil || got.Status.ObservedGeneration != 2 {
		t.Fatalf("expected waitForReady success for generation 2, got=%+v err=%v", got, err)
	}
}

func TestUpsertPreview_WaitsForTerminatingObject(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	now := metav1.Now()
	dying := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mr-99",
			Namespace:         "staging",
			DeletionTimestamp: &now,
			Finalizers:        []string{"klados.io/finalizer"},
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:old"},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(dying).Build()
	key := types.NamespacedName{Namespace: "staging", Name: "mr-99"}

	// Simulate finalizer completing asynchronously after 40ms.
	go func() {
		time.Sleep(40 * time.Millisecond)
		obj := &previewv1alpha1.PreviewEnvironment{}
		if err := c.Get(context.Background(), key, obj); err == nil {
			obj.Finalizers = nil
			_ = c.Update(context.Background(), obj)
			_ = c.Delete(context.Background(), obj)
		}
	}()

	newSpec := previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:new"}
	created, err := upsertPreview(context.Background(), c, key, newSpec, 500*time.Millisecond, 15*time.Millisecond)
	if err != nil {
		t.Fatalf("expected upsertPreview to wait for deletion and recreate (L8), got err: %v", err)
	}
	if created.Spec.Image != "img:new" {
		t.Fatalf("expected recreated preview with img:new, got %s", created.Spec.Image)
	}
}

func TestSortPodsNewestFirst(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "old-running", CreationTimestamp: metav1.NewTime(t0)}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		{ObjectMeta: metav1.ObjectMeta{Name: "newest-pending", CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Minute))}, Status: corev1.PodStatus{Phase: corev1.PodPending}},
		{ObjectMeta: metav1.ObjectMeta{Name: "newest-running", CreationTimestamp: metav1.NewTime(t0.Add(1 * time.Minute))}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	}
	sortPodsNewestFirst(pods)
	if pods[0].Name != "newest-running" {
		t.Fatalf("expected newest Running pod first (L9), got %s", pods[0].Name)
	}
}
