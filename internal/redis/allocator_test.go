package redis

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

type mockFlusher struct {
	flushed []int32
}

func (m *mockFlusher) FlushDB(_ context.Context, _ string, dbIndex int32) error {
	m.flushed = append(m.flushed, dbIndex)
	return nil
}

func newTestPreview(name string, maxDB int32) *previewv1alpha1.PreviewEnvironment {
	enabled := true
	return &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:v1",
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &enabled,
				ServiceRef: "staging-redis",
				Port:       6379,
				MaxDbIndex: maxDB,
			},
		},
	}
}

func TestAllocator_AllocateIdempotentAndRelease(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	flusher := &mockFlusher{}
	alloc := &Allocator{Flusher: flusher}
	ctx := context.Background()

	p1 := newTestPreview("pr-1", 2)
	p2 := newTestPreview("pr-2", 2)
	p3 := newTestPreview("pr-3", 2)

	a1, err := alloc.Allocate(ctx, c, p1)
	if err != nil {
		t.Fatalf("allocate p1: %v", err)
	}
	if a1.DBIndex != 1 || a1.URL != "redis://staging-redis:6379/1" {
		t.Fatalf("unexpected a1: %+v", a1)
	}

	// Idempotent re-allocation returns the same index.
	a1Again, err := alloc.Allocate(ctx, c, p1)
	if err != nil || a1Again.DBIndex != 1 {
		t.Fatalf("expected idempotent index 1, got %+v (err=%v)", a1Again, err)
	}

	// Second preview gets index 2.
	a2, err := alloc.Allocate(ctx, c, p2)
	if err != nil || a2.DBIndex != 2 {
		t.Fatalf("expected index 2, got %+v (err=%v)", a2, err)
	}

	// Pool exhausted (maxDbIndex=2).
	if _, err := alloc.Allocate(ctx, c, p3); err == nil {
		t.Fatalf("expected exhaustion error for p3")
	}

	// Release p1: flushes DB 1 and frees slot 1.
	if err := alloc.Release(ctx, c, p1); err != nil {
		t.Fatalf("release p1: %v", err)
	}
	if len(flusher.flushed) != 1 || flusher.flushed[0] != 1 {
		t.Fatalf("expected FLUSHDB on index 1, got %v", flusher.flushed)
	}

	// Now p3 can acquire slot 1.
	a3, err := alloc.Allocate(ctx, c, p3)
	if err != nil || a3.DBIndex != 1 {
		t.Fatalf("expected p3 to reuse index 1, got %+v (err=%v)", a3, err)
	}

	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: LeaseConfigMapName}, cm); err != nil {
		t.Fatalf("get lease configmap: %v", err)
	}
	if cm.Data["1"] != "staging/pr-3" || cm.Data["2"] != "staging/pr-2" {
		t.Fatalf("unexpected lease data: %v", cm.Data)
	}
}
