//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/proxy"
)

func TestIntegration_ProxyHeaderBaggageAndWakeSleepingPreview(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "proxy-int")
	seedBaselineApp(t, ns, "api")

	var (
		mu              sync.Mutex
		lastHeaders     http.Header
		lastHost        string
		lastRequestPath string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastHeaders = r.Header.Clone()
		lastHost = r.Host
		lastRequestPath = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied-ok"))
	}))
	t.Cleanup(upstream.Close)

	handler, err := proxy.NewHandler(k8sClient, proxy.Config{
		ProxyBaseDomain:       "preview.staging.local",
		UpstreamURL:           upstream.URL,
		UpstreamHost:          "staging.example.com",
		Namespace:             ns,
		WakeTimeout:           20 * time.Second,
		WakePollInterval:      150 * time.Millisecond,
		ActivityTouchInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	proxySrv := httptest.NewServer(handler)
	t.Cleanup(proxySrv.Close)

	httpClient := proxySrv.Client()

	// 1) Health & readiness probes
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := httpClient.Get(proxySrv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "ok" {
			t.Fatalf("GET %s = %d %q", path, resp.StatusCode, string(body))
		}
	}

	// 2) Unmatched host and unknown preview return 404
	req, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/api/items", nil)
	req.Host = "unrelated.example.com"
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("unmatched host request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unmatched host, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodGet, proxySrv.URL+"/api/items", nil)
	req.Host = "does-not-exist.preview.staging.local"
	resp, err = httpClient.Do(req)
	if err != nil {
		t.Fatalf("unknown preview request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown preview, got %d", resp.StatusCode)
	}

	// 3) Create a PreviewEnvironment with baggage routing & short IdleSleepAfter (3s) so controller puts it to sleep naturally.
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wake-pr",
			Namespace: ns,
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:  ns,
			TargetService:  "api",
			Image:          "ghcr.io/org/api:wake-v1",
			TTL:            "2h",
			IdleSleepAfter: "3s",
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:            previewv1alpha1.RoutingModeProxy,
				HTTPRouteRef:    "api-route",
				UseBaggage:      true,
				BaggageKey:      "klados-preview",
				ProxyBaseDomain: "preview.staging.local",
			},
		},
	}
	if err := k8sClient.Create(ctx, preview); err != nil {
		t.Fatalf("create sleeping PreviewEnvironment: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), preview) })

	// Wait until the live controller transitions the preview to Sleeping with 0 replicas.
	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "wake-pr"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseSleeping || !cur.Status.Sleeping {
			return fmt.Errorf("expected Sleeping phase, got phase=%s sleeping=%v", cur.Status.Phase, cur.Status.Sleeping)
		}
		d := &appsv1.Deployment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-wake-pr"}, d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			return fmt.Errorf("expected sleeping deployment scaled to 0, got %v", d.Spec.Replicas)
		}
		return nil
	})

	// Simulate Kubernetes Deployment controller waking pods once the klados controller scales back up to 1.
	wakeDone := make(chan struct{})
	go func() {
		defer close(wakeDone)
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			d := &appsv1.Deployment{}
			if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "api-wake-pr"}, d); err == nil {
				if d.Spec.Replicas != nil && *d.Spec.Replicas > 0 {
					d.Status.Replicas = *d.Spec.Replicas
					d.Status.UpdatedReplicas = *d.Spec.Replicas
					d.Status.ReadyReplicas = *d.Spec.Replicas
					d.Status.AvailableReplicas = *d.Spec.Replicas
					d.Status.ObservedGeneration = d.Generation
					_ = k8sClient.Status().Update(context.Background(), d)
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	// Send real HTTP request to sleeping preview with an existing baggage header (including a spoofed key).
	wakeReq, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/api/orders", nil)
	wakeReq.Host = "wake-pr.preview.staging.local"
	wakeReq.Header.Set("baggage", "tenant=acme,klados-preview=spoofed-other,trace-id=42")
	wakeResp, err := httpClient.Do(wakeReq)
	if err != nil {
		t.Fatalf("wake request failed: %v", err)
	}
	body, _ := io.ReadAll(wakeResp.Body)
	_ = wakeResp.Body.Close()
	<-wakeDone

	if wakeResp.StatusCode != http.StatusOK || string(body) != "proxied-ok" {
		t.Fatalf("expected 200 proxied-ok after wake, got %d %q", wakeResp.StatusCode, string(body))
	}

	mu.Lock()
	gotBaggage := lastHeaders.Get("baggage")
	gotXFH := lastHeaders.Get("X-Forwarded-Host")
	gotHost := lastHost
	gotPath := lastRequestPath
	mu.Unlock()

	if gotHost != "staging.example.com" {
		t.Errorf("upstream Host = %q, want staging.example.com", gotHost)
	}
	if gotXFH != "wake-pr.preview.staging.local" {
		t.Errorf("X-Forwarded-Host = %q, want wake-pr.preview.staging.local", gotXFH)
	}
	if gotPath != "/api/orders" {
		t.Errorf("upstream path = %q, want /api/orders", gotPath)
	}
	// Verify last-active-at annotation and random routing token were set on the real API server (S3).
	cur := &previewv1alpha1.PreviewEnvironment{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "wake-pr"}, cur); err != nil {
		t.Fatalf("get woken preview: %v", err)
	}
	if cur.Annotations[proxy.AnnotationLastActiveAt] == "" {
		t.Errorf("expected %s annotation to be set by klados-proxy", proxy.AnnotationLastActiveAt)
	}
	expectedToken := cur.EffectiveHeaderValue()
	if expectedToken == "" || expectedToken == "wake-pr" {
		t.Errorf("expected default random header token (S3), got %q", expectedToken)
	}
	if !strings.Contains(gotBaggage, "tenant=acme") || !strings.Contains(gotBaggage, "trace-id=42") || !strings.Contains(gotBaggage, "klados-preview="+expectedToken) || strings.Contains(gotBaggage, "spoofed-other") {
		t.Errorf("unexpected baggage header forwarded to upstream: %q (want klados-preview=%s)", gotBaggage, expectedToken)
	}
}
