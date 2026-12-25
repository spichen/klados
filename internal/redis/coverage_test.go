package redis

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

type basicFlusher struct {
	err     error
	flushed []int32
}

func (f *basicFlusher) FlushDB(_ context.Context, _ string, dbIndex int32) error {
	if f.err != nil {
		return f.err
	}
	f.flushed = append(f.flushed, dbIndex)
	return nil
}

func TestAllocator_EdgeCasesAndErrors(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	// Default now & teardownTimeout
	a := &Allocator{}
	if a.now().IsZero() || a.teardownTimeout() != DefaultTeardownTimeout {
		t.Fatal("unexpected defaults on Allocator")
	}

	// buildRedisURL with username only and no auth
	if got := buildRedisURL("redis", "onlyuser", "", "host", 6379, 2); got != "redis://onlyuser@host:6379/2" {
		t.Fatalf("unexpected url: %s", got)
	}
	if got := buildRedisURL("redis", "", "", "host", 6379, 2); got != "redis://host:6379/2" {
		t.Fatalf("unexpected url: %s", got)
	}

	// Cross-namespace buildRedisHost
	crossNS := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "previews"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Redis:         &previewv1alpha1.RedisSpec{ServiceRef: "shared-redis", MaxDbIndex: 1},
		},
	}
	if got := buildRedisHost(crossNS); got != "shared-redis.staging.svc" {
		t.Fatalf("cross-ns host = %q", got)
	}

	// Auth secret missing error
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	missingAuth := crossNS.DeepCopy()
	missingAuth.Spec.Redis.AuthSecretRef = &corev1.LocalObjectReference{Name: "missing-sec"}
	if _, err := a.Allocate(ctx, c, missingAuth); err == nil || !strings.Contains(err.Error(), "missing-sec") {
		t.Fatalf("expected missing auth secret error, got %v", err)
	}

	// Auth secret with StringData fallback
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "str-auth", Namespace: "staging"},
		StringData: map[string]string{"user": "u1", "pass": "p1"},
	}
	_ = c.Create(ctx, sec)
	strAuthPreview := crossNS.DeepCopy()
	strAuthPreview.Spec.Redis.AuthSecretRef = &corev1.LocalObjectReference{Name: "str-auth"}
	strAuthPreview.Spec.Redis.UsernameKey = "user"
	strAuthPreview.Spec.Redis.PasswordKey = "pass"
	u, pw, err := resolveSharedRedisAuth(ctx, c, strAuthPreview)
	if err != nil || u != "u1" || pw != "p1" {
		t.Fatalf("resolveSharedRedisAuth StringData = %q %q %v", u, pw, err)
	}

	// Release when lease ConfigMap doesn't exist yet -> no-op
	if warn, err := a.ReleaseWithWarning(ctx, c, crossNS); err != nil || warn != "" {
		t.Fatalf("expected no-op release when CM absent, got warn=%q err=%v", warn, err)
	}

	// Allocate 1st DB (fills maxDbIndex=1), then 2nd preview fails with exhausted range
	alloc1, err := a.Allocate(ctx, c, crossNS)
	if err != nil || alloc1.DBIndex != 1 {
		t.Fatalf("allocate 1: %+v %v", alloc1, err)
	}
	other := crossNS.DeepCopy()
	other.Name = "p2"
	if _, err := a.Allocate(ctx, c, other); err == nil || !strings.Contains(err.Error(), "no free Redis") {
		t.Fatalf("expected exhausted DB index error, got %v", err)
	}

	// Release for owner without lease -> no-op
	if warn, err := a.ReleaseWithWarning(ctx, c, other); err != nil || warn != "" {
		t.Fatalf("expected no-op release for non-owner, got %q %v", warn, err)
	}

	// Release with basic (non-AuthFlusher) Flusher failing before timeout -> returns error
	bf := &basicFlusher{err: errors.New("boom")}
	a.Flusher = bf
	if _, err := a.ReleaseWithWarning(ctx, c, crossNS); err == nil || !strings.Contains(err.Error(), "flush redis DB 1") {
		t.Fatalf("expected flush error, got %v", err)
	}
	// Basic Flusher succeeding -> removes lease from ConfigMap
	bf.err = nil
	if err := a.Release(ctx, c, crossNS); err != nil || len(bf.flushed) != 1 || bf.flushed[0] != 1 {
		t.Fatalf("basic flusher release failed: err=%v flushed=%v", err, bf.flushed)
	}
	leaseCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: LeaseConfigMapName}, leaseCM); err != nil {
		t.Fatalf("get lease configmap: %v", err)
	}
	if _, stillLeased := leaseCM.Data["1"]; stillLeased {
		t.Fatalf("expected DB index 1 to be removed from lease ConfigMap, got %v", leaseCM.Data)
	}

	// Release with missing auth secret fails before timeout
	_ = c.Delete(ctx, sec)
	_, _ = a.Allocate(ctx, c, crossNS)
	crossNS.Spec.Redis.AuthSecretRef = &corev1.LocalObjectReference{Name: "missing-sec"}
	if _, err := a.ReleaseWithWarning(ctx, c, crossNS); err == nil {
		t.Fatal("expected auth error during release")
	}
}

func TestRESPFlusher_ErrorPaths(t *testing.T) {
	ctx := context.Background()
	f := &RESPFlusher{} // exercises default timeout <= 0

	// Dial failure
	if err := f.FlushDB(ctx, "127.0.0.1:1", 1); err == nil {
		t.Fatal("expected dial error")
	}

	// Server returns error on SELECT
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 256)
		_, _ = conn.Read(buf)
		_, _ = conn.Write([]byte("-ERR invalid DB index\r\n"))
	}()
	if err := f.FlushDB(ctx, ln.Addr().String(), 99); err == nil || !strings.Contains(err.Error(), "SELECT 99") {
		t.Fatalf("expected SELECT error, got %v", err)
	}

	// Server closes connection immediately on FLUSHDB (EOF error path in sendRESP)
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	go func() {
		conn, err := ln2.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 256)
		_, _ = conn.Read(buf)
		_, _ = conn.Write([]byte("+OK\r\n"))
		_, _ = conn.Read(buf)
		// Close without writing response
	}()
	if err := f.FlushDB(ctx, ln2.Addr().String(), 1); err == nil || !strings.Contains(err.Error(), "FLUSHDB") {
		t.Fatalf("expected FLUSHDB EOF error, got %v", err)
	}
}

func TestEphemeralProvisioner_EdgeCases(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	authFalse := false
	netpolFalse := false
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p-edge", Namespace: "previews"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Redis: &previewv1alpha1.RedisSpec{
				Mode:            previewv1alpha1.RedisModeEphemeral,
				Auth:            &authFalse,
				NetworkPolicy:   &netpolFalse,
				MaxMemory:       "128mb",
				MaxMemoryPolicy: "allkeys-lru",
			},
		},
	}

	if got := buildEphemeralRedisHost(preview, "redis-prev-p-edge"); got != "redis-prev-p-edge.staging.svc" {
		t.Fatalf("cross-ns ephemeral host = %q", got)
	}

	// Command without auth invokes redis-server directly (P17: avoids root chown/su-exec in entrypoint) with custom maxmemory-policy.
	cmd, args, env := buildRedisContainerCommand(preview.Spec.Redis, 6379, false, "")
	if len(cmd) != 1 || cmd[0] != "redis-server" || len(env) != 0 || !strings.Contains(strings.Join(args, " "), "allkeys-lru") {
		t.Fatalf("unexpected non-auth redis command: cmd=%v args=%v env=%v", cmd, args, env)
	}

	// ensureAuthSecret rejects unowned collision Secret, then reuses owned Secret with StringData / regenerates empty key
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	ep := NewEphemeralProvisioner()
	ep.Scheme = scheme
	unowned := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: EphemeralAuthSecretName("p-edge"), Namespace: "staging"},
		StringData: map[string]string{"password": "from-stringdata"},
	}
	_ = c.Create(ctx, unowned)
	if _, err := ep.ensureAuthSecret(ctx, c, preview); err == nil {
		t.Fatal("expected collision error for unowned secret")
	}
	unowned.Labels = ephemeralManagedLabels("p-edge")
	_ = c.Update(ctx, unowned)
	pw, err := ep.ensureAuthSecret(ctx, c, preview)
	if err != nil || pw != "from-stringdata" {
		t.Fatalf("expected StringData password reuse, got %q %v", pw, err)
	}

	// Existing secret missing password key returns empty string without error
	unowned.StringData = nil
	unowned.Data = map[string][]byte{}
	_ = c.Update(ctx, unowned)
	if emptyPW, err := ep.ensureAuthSecret(ctx, c, preview); err != nil || emptyPW != "" {
		t.Fatalf("expected empty password on empty existing secret, got %q err=%v", emptyPW, err)
	}

	// setOwnerRef skipped on cross-namespace
	dummy := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "staging"}}
	ep.setOwnerRef(preview, dummy)
	if len(dummy.OwnerReferences) != 0 {
		t.Fatal("expected no cross-namespace ownerRef")
	}

	// Teardown on absent resources is idempotent
	if err := ep.Teardown(ctx, c, preview); err != nil {
		t.Fatalf("Teardown on absent resources failed: %v", err)
	}
}
