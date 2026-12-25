package proxy

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestNewHandler_ValidationAndDefaults(t *testing.T) {
	s := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(s)
	c := fake.NewClientBuilder().WithScheme(s).Build()

	cases := []Config{
		{UpstreamURL: "http://up"},
		{ProxyBaseDomain: "prev.local"},
		{ProxyBaseDomain: "prev.local", UpstreamURL: "not-a-url"},
		{ProxyBaseDomain: "prev.local", UpstreamURL: "http://up", AuthBasic: "missingcolon"},
		{ProxyBaseDomain: "prev.local", UpstreamURL: "http://up", AuthForwardURL: "not-a-url"},
	}
	for i, cfg := range cases {
		if _, err := NewHandler(c, cfg); err == nil {
			t.Fatalf("case %d: expected error for invalid config %+v", i, cfg)
		}
	}

	h, err := NewHandler(c, Config{
		ProxyBaseDomain: ".Prev.Local",
		UpstreamURL:     "http://upstream.local:8080",
		Transport:       http.DefaultTransport,
	})
	if err != nil {
		t.Fatalf("valid NewHandler failed: %v", err)
	}
	if h.Cfg.ProxyBaseDomain != "prev.local" || h.Cfg.WakeTimeout != 60*time.Second || h.Cfg.AuthClient == nil {
		t.Fatalf("unexpected normalized config: %+v", h.Cfg)
	}
	// Verify default CheckRedirect returns ErrUseLastResponse
	if err := h.Cfg.AuthClient.CheckRedirect(nil, nil); err != http.ErrUseLastResponse {
		t.Fatalf("expected ErrUseLastResponse, got %v", err)
	}
}

func TestProxy_AuthForwardDirectorSubdomainAndWakeErrors(t *testing.T) {
	s := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(s)

	now := time.Now().UTC()
	delTime := metav1.NewTime(now)
	deleting := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "custom-sub",
			Namespace:         "staging",
			DeletionTimestamp: &delTime,
			Finalizers:        []string{"klados.io/finalizer"},
		},
	}
	active := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-real", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "img:1",
			Routing:       &previewv1alpha1.RoutingSpec{SubdomainPrefix: "custom-sub"},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseReady},
	}
	failedSleep := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-fail", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:1"},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseFailed, Sleeping: true},
	}
	stuckSleep := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-stuck", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:1"},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseSleeping, Sleeping: true},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(deleting, active, failedSleep, stuckSleep).Build()

	var gotProto, gotHost string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotProto = r.Header.Get("X-Forwarded-Proto")
		gotHost = r.Host
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	// Forward auth server supporting 200, 302 redirect, and 500->401 mapping (race-free via atomic + mutex)
	var authStatus atomic.Int32
	authStatus.Store(http.StatusOK)
	var (
		authMu      sync.Mutex
		lastAuthHdr http.Header
	)
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authMu.Lock()
		lastAuthHdr = r.Header.Clone()
		authMu.Unlock()
		st := int(authStatus.Load())
		if st == http.StatusFound {
			w.Header().Set("Location", "https://login.example.com")
			w.Header().Set("Set-Cookie", "state=1")
		}
		w.WriteHeader(st)
	}))
	defer authSrv.Close()

	h, err := NewHandler(c, Config{
		ProxyBaseDomain:       "preview.local",
		UpstreamURL:           upstream.URL,
		AuthForwardURL:        authSrv.URL,
		WakeTimeout:           60 * time.Millisecond,
		WakePollInterval:      15 * time.Millisecond,
		ActivityTouchInterval: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1) Forward-auth 302 preserves Location & Set-Cookie and passes Cookie/Authorization/TLS proto/URI/Method
	authStatus.Store(http.StatusFound)
	req := httptest.NewRequest(http.MethodGet, "https://custom-sub.preview.local:443/app", nil)
	req.TLS = &tls.ConnectionState{}
	req.Header.Set("Cookie", "sid=abc")
	req.Header.Set("Authorization", "Bearer x")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusFound || rr.Header().Get("Location") != "https://login.example.com" || rr.Header().Get("Set-Cookie") != "state=1" {
		t.Fatalf("expected 302 with Location and Set-Cookie, got %d %v", rr.Code, rr.Header())
	}
	authMu.Lock()
	if lastAuthHdr.Get("Cookie") != "sid=abc" || lastAuthHdr.Get("Authorization") != "Bearer x" ||
		lastAuthHdr.Get("X-Forwarded-Method") != http.MethodGet || lastAuthHdr.Get("X-Forwarded-Proto") != "https" ||
		lastAuthHdr.Get("X-Forwarded-Uri") != "/app" {
		t.Fatalf("forward-auth request headers missing expected values: %v", lastAuthHdr)
	}
	authMu.Unlock()

	// 2) Forward-auth 500 maps to 401
	authStatus.Store(http.StatusInternalServerError)
	req = httptest.NewRequest(http.MethodGet, "http://custom-sub.preview.local/app", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for auth 500, got %d", rr.Code)
	}

	// 3) Forward-auth 200 succeeds, skips deleting object, matches SubdomainPrefix, uses default UpstreamHost
	authStatus.Store(http.StatusOK)
	req = httptest.NewRequest(http.MethodGet, "https://custom-sub.preview.local:8443/app", nil)
	req.TLS = &tls.ConnectionState{}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || gotProto != "https" || gotHost == "" {
		t.Fatalf("expected 200 https proxy, got code=%d proto=%q host=%q", rr.Code, gotProto, gotHost)
	}

	// Second request within ActivityTouchInterval hits the throttle path cleanly
	req2 := httptest.NewRequest(http.MethodGet, "http://custom-sub.preview.local/app", nil)
	req2.Header.Set("X-Forwarded-Proto", "https")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("throttled second request got %d", rr2.Code)
	}

	// Multi-dot subdomain rejected with 404
	req3 := httptest.NewRequest(http.MethodGet, "http://a.b.preview.local/", nil)
	rr3 := httptest.NewRecorder()
	h.ServeHTTP(rr3, req3)
	if rr3.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for multi-dot subdomain, got %d", rr3.Code)
	}

	// Wake failure when preview is in Failed phase -> 503
	req4 := httptest.NewRequest(http.MethodGet, "http://pr-fail.preview.local/", nil)
	rr4 := httptest.NewRecorder()
	h.ServeHTTP(rr4, req4)
	if rr4.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for Failed preview wake, got %d", rr4.Code)
	}

	// Wake timeout when preview stays Sleeping -> 503
	req5 := httptest.NewRequest(http.MethodGet, "http://pr-stuck.preview.local/", nil)
	rr5 := httptest.NewRecorder()
	h.ServeHTTP(rr5, req5)
	if rr5.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for timed-out wake, got %d", rr5.Code)
	}

	// waitUntilReady missing preview returns error
	if err := h.waitUntilReady(context.Background(), types.NamespacedName{Namespace: "staging", Name: "missing"}); err == nil {
		t.Fatal("expected error for missing preview in waitUntilReady")
	}

	// Forward-auth network failure returns 502
	authSrv.Close()
	req6 := httptest.NewRequest(http.MethodGet, "http://custom-sub.preview.local/", nil)
	rr6 := httptest.NewRecorder()
	h.ServeHTTP(rr6, req6)
	if rr6.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 when auth forward server unreachable, got %d", rr6.Code)
	}

	// upsertBaggageMember edge cases: empty existing, empty comma parts, duplicate keys
	if got := upsertBaggageMember("", "k", "v"); got != "k=v" {
		t.Fatalf("empty baggage = %q", got)
	}
	if got := upsertBaggageMember(" , a=1 , k=old1 , k=old2 , ", "k", "new"); got != "a=1,k=new" {
		t.Fatalf("deduped baggage = %q", got)
	}
}
