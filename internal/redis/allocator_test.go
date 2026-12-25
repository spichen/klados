package redis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

type mockFlusher struct {
	flushed  []int32
	lastOpts FlushOptions
	failErr  error
}

func (m *mockFlusher) FlushDB(_ context.Context, _ string, dbIndex int32) error {
	if m.failErr != nil {
		return m.failErr
	}
	m.flushed = append(m.flushed, dbIndex)
	return nil
}

func (m *mockFlusher) FlushDBWithOptions(_ context.Context, _ string, dbIndex int32, opts FlushOptions) error {
	m.lastOpts = opts
	if m.failErr != nil {
		return m.failErr
	}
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

	a1Again, err := alloc.Allocate(ctx, c, p1)
	if err != nil || a1Again.DBIndex != 1 {
		t.Fatalf("expected idempotent index 1, got %+v (err=%v)", a1Again, err)
	}

	a2, err := alloc.Allocate(ctx, c, p2)
	if err != nil || a2.DBIndex != 2 {
		t.Fatalf("expected index 2, got %+v (err=%v)", a2, err)
	}

	if _, err := alloc.Allocate(ctx, c, p3); err == nil {
		t.Fatalf("expected exhaustion error for p3")
	}

	if err := alloc.Release(ctx, c, p1); err != nil {
		t.Fatalf("release p1: %v", err)
	}
	if len(flusher.flushed) != 1 || flusher.flushed[0] != 1 {
		t.Fatalf("expected FLUSHDB on index 1, got %v", flusher.flushed)
	}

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

func TestAllocator_AuthTLSAndMultiEnvVars(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	authSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "redis-auth", Namespace: "staging"},
		Data: map[string][]byte{
			"username": []byte("previewuser"),
			"password": []byte("s3cr3t"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(authSec).Build()

	flusher := &mockFlusher{}
	alloc := &Allocator{Flusher: flusher}
	ctx := context.Background()

	p := newTestPreview("pr-tls", 10)
	p.Spec.Redis.AuthSecretRef = &corev1.LocalObjectReference{Name: "redis-auth"}
	p.Spec.Redis.UsernameKey = "username"
	p.Spec.Redis.PasswordKey = "password"
	p.Spec.Redis.TLS = true
	p.Spec.Redis.EnvVarNames = []string{"TENANT_PURGE_REDIS_URL"}

	a, err := alloc.Allocate(ctx, c, p)
	if err != nil {
		t.Fatalf("allocate: %v", err)
	}
	expectedURL := "rediss://previewuser:s3cr3t@staging-redis:6379/1"
	if a.URL != expectedURL {
		t.Fatalf("expected %s, got %s", expectedURL, a.URL)
	}
	if a.EnvVars["REDIS_URL"] != expectedURL || a.EnvVars["TENANT_PURGE_REDIS_URL"] != expectedURL {
		t.Fatalf("expected both Redis env vars populated, got %+v", a.EnvVars)
	}

	if err := alloc.Release(ctx, c, p); err != nil {
		t.Fatalf("release: %v", err)
	}
	if !flusher.lastOpts.TLS || flusher.lastOpts.Username != "previewuser" || flusher.lastOpts.Password != "s3cr3t" {
		t.Fatalf("expected auth+TLS flush options, got %+v", flusher.lastOpts)
	}
}

func TestAllocator_TeardownTimeoutOnUnreachableRedis(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	flusher := &mockFlusher{failErr: errors.New("connection refused")}
	alloc := &Allocator{
		Flusher:         flusher,
		TeardownTimeout: 2 * time.Minute,
		Now:             func() time.Time { return now },
	}
	ctx := context.Background()

	p := newTestPreview("pr-down", 10)
	if _, err := alloc.Allocate(ctx, c, p); err != nil {
		t.Fatalf("allocate: %v", err)
	}

	// Within timeout window: returns error to retry.
	delTime := metav1.NewTime(now.Add(-30 * time.Second))
	p.DeletionTimestamp = &delTime
	if _, err := alloc.ReleaseWithWarning(ctx, c, p); err == nil {
		t.Fatalf("expected error while within teardown timeout")
	}

	// Past teardown timeout: releases lease and returns warning instead of wedging Terminating forever (D3).
	expiredDelTime := metav1.NewTime(now.Add(-3 * time.Minute))
	p.DeletionTimestamp = &expiredDelTime
	warn, err := alloc.ReleaseWithWarning(ctx, c, p)
	if err != nil {
		t.Fatalf("expected graceful lease release after timeout, got err: %v", err)
	}
	if !strings.Contains(warn, "DB 1") {
		t.Fatalf("expected warning naming unflushed DB 1, got %q", warn)
	}

	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: LeaseConfigMapName}, cm); err != nil {
		t.Fatalf("get lease configmap: %v", err)
	}
	if _, exists := cm.Data["1"]; exists {
		t.Fatalf("expected lease 1 to be released")
	}
}
