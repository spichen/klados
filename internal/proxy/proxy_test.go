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

func TestProxyHandler_InjectsBaggageAndPreservesExistingEntries(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "mr-42",
			Namespace:   "staging",
			Annotations: map[string]string{"klados.io/header-token": "tok999"},
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:              previewv1alpha1.RoutingModeProxy,
				UseBaggage:        true,
				BaggageKey:        "klados-preview",
				RandomHeaderValue: true,
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseReady},
	}

	var gotHost, gotXFH, gotBaggage string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotXFH = r.Header.Get("X-Forwarded-Host")
		gotBaggage = r.Header.Get("baggage")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied-ok"))
	}))
	defer upstream.Close()

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(preview).Build()
	h, err := NewHandler(c, Config{
		ProxyBaseDomain: "preview.staging.example.com",
		UpstreamURL:     upstream.URL,
		UpstreamHost:    "staging.example.com",
		Namespace:       "staging",
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/agents", nil)
	req.Host = "mr-42.preview.staging.example.com"
	// Attempt to spoof another preview while also sending legitimate baggage entries.
	req.Header.Set("baggage", "user-tier=pro, klados-preview=spoofed, region=us")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "proxied-ok" {
		t.Fatalf("unexpected response: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if gotHost != "staging.example.com" || gotXFH != "mr-42.preview.staging.example.com" {
		t.Fatalf("unexpected Host=%q X-Forwarded-Host=%q", gotHost, gotXFH)
	}
	if gotBaggage != "user-tier=pro,klados-preview=tok999,region=us" {
		t.Fatalf("expected spoofed baggage replaced and other entries preserved, got %q", gotBaggage)
	}
}

func TestProxyHandler_WakesSleepingPreviewOnDemand(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	sleepingPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-sleep", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:  "staging",
			IdleSleepAfter: "30m",
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			Phase:    previewv1alpha1.PhaseSleeping,
			Sleeping: true,
		},
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-preview-id") != "mr-sleep" {
			http.Error(w, "missing header", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("awake"))
	}))
	defer upstream.Close()

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(sleepingPreview).Build()
	h, err := NewHandler(c, Config{
		ProxyBaseDomain:  "preview.staging.example.com",
		UpstreamURL:      upstream.URL,
		UpstreamHost:     "staging.example.com",
		WakeTimeout:      500 * time.Millisecond,
		WakePollInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	// Simulate controller waking the preview once klados.io/last-active-at is touched.
	go func() {
		key := types.NamespacedName{Namespace: "staging", Name: "mr-sleep"}
		for i := 0; i < 20; i++ {
			time.Sleep(15 * time.Millisecond)
			cur := &previewv1alpha1.PreviewEnvironment{}
			if err := c.Get(context.Background(), key, cur); err == nil && cur.Annotations[AnnotationLastActiveAt] != "" {
				cur.Status.Sleeping = false
				cur.Status.Phase = previewv1alpha1.PhaseReady
				_ = c.Status().Update(context.Background(), cur)
				return
			}
		}
	}()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "mr-sleep.preview.staging.example.com"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "awake" {
		t.Fatalf("expected request held until wake-up and forwarded, got code=%d body=%q", rec.Code, rec.Body.String())
	}
}
