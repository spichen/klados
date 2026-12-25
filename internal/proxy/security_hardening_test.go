package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestProxySecurity_StripsProxyAuthAndCrossModeHeaders(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "mr-1",
			Namespace:   "staging",
			Annotations: map[string]string{"klados.io/header-token": "real-tok"},
		},
		Spec:   previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
		Status: previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseReady},
	}

	var gotAuthz, gotPreviewID, gotBaggage string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthz = r.Header.Get("Authorization")
		gotPreviewID = r.Header.Get("x-preview-id")
		gotBaggage = r.Header.Get("baggage")
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(preview).Build()
	h, err := NewHandler(c, Config{
		ProxyBaseDomain: "preview.staging.example.com",
		UpstreamURL:     upstream.URL,
		AuthBearerToken: "proxy-secret-token",
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Host = "mr-1.preview.staging.example.com"
	req.Header.Set("Authorization", "Bearer proxy-secret-token")
	req.Header.Set("baggage", "tenant=acme, klados-preview=spoofed-other")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if gotAuthz != "" {
		t.Fatalf("SECURITY BUG: proxy Authorization header leaked upstream: %q", gotAuthz)
	}
	if gotPreviewID != "real-tok" {
		t.Fatalf("expected x-preview-id=real-tok, got %q", gotPreviewID)
	}
	if gotBaggage != "tenant=acme" {
		t.Fatalf("expected spoofed klados-preview baggage stripped while preserving tenant=acme, got %q", gotBaggage)
	}
}

func TestProxySecurity_RejectsAmbiguousCrossNamespaceSubdomain(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	p1 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "team-a"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "team-a"},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseReady},
	}
	p2 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "team-b"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "team-b"},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseReady},
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(p1, p2).Build()
	h, err := NewHandler(c, Config{
		ProxyBaseDomain: "preview.staging.example.com",
		UpstreamURL:     upstream.URL,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "pr-42.preview.staging.example.com"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for cross-namespace subdomain collision, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestProxyReliability_HoldsConcurrentRequestsDuringMidWakeProvisioning(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	wakingPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-waking", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:  "staging",
			IdleSleepAfter: "30m",
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			Phase:    previewv1alpha1.PhaseProvisioning,
			Sleeping: false,
		},
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready-now"))
	}))
	defer upstream.Close()

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(wakingPreview).Build()
	h, err := NewHandler(c, Config{
		ProxyBaseDomain:  "preview.staging.example.com",
		UpstreamURL:      upstream.URL,
		WakeTimeout:      500 * time.Millisecond,
		WakePollInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	go func() {
		time.Sleep(40 * time.Millisecond)
		key := types.NamespacedName{Namespace: "staging", Name: "mr-waking"}
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := c.Get(context.Background(), key, cur); err == nil {
			cur.Status.Phase = previewv1alpha1.PhaseReady
			_ = c.Status().Update(context.Background(), cur)
		}
	}()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "mr-waking.preview.staging.example.com"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "ready-now" {
		t.Fatalf("expected request held during mid-wake Provisioning until Ready, got %d %q", rec.Code, rec.Body.String())
	}
}
