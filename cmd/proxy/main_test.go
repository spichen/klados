package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

func reserveFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func mockProxyK8sAPI(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			<-r.Context().Done()
			return
		}
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"klados.io","versions":[{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}}]}`))
		case "/apis/klados.io/v1alpha1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"klados.io/v1alpha1","resources":[{"name":"previewenvironments","namespaced":true,"kind":"PreviewEnvironment","verbs":["get","list","watch"]}]}`))
		default:
			_, _ = w.Write([]byte(`{"apiVersion":"klados.io/v1alpha1","kind":"PreviewEnvironmentList","metadata":{"resourceVersion":"1"},"items":[]}`))
		}
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv
}

func TestProxyRun_LifecycleAndErrors(t *testing.T) {
	api := mockProxyK8sAPI(t)
	cfgFn := func() (*rest.Config, error) { return &rest.Config{Host: api.URL}, nil }

	// Flag parse error
	if err := run(context.Background(), []string{"--no-such-flag"}, cfgFn); err == nil {
		t.Fatal("expected flag parse error")
	}

	// Config load error
	if err := run(context.Background(), []string{"--proxy-base-domain=prev.local", "--upstream-url=http://up"}, func() (*rest.Config, error) {
		return nil, errors.New("no kubeconfig")
	}); err == nil {
		t.Fatal("expected config load error")
	}

	// Invalid handler config (missing upstream-url)
	if err := run(context.Background(), []string{"--proxy-base-domain=prev.local", "--watch-namespace=staging"}, cfgFn); err == nil {
		t.Fatal("expected proxy init error")
	}

	// Invalid listen address
	if err := run(context.Background(), []string{"--listen-addr=invalid:port:addr", "--proxy-base-domain=prev.local", "--upstream-url=http://up"}, cfgFn); err == nil {
		t.Fatal("expected listen error")
	}

	// Full startup, live /healthz verification, and graceful shutdown (no blind sleep/timeout flake)
	listenAddr := reserveFreeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, []string{
			"--listen-addr=" + listenAddr,
			"--proxy-base-domain=prev.local",
			"--upstream-url=http://upstream.local",
			"--upstream-host=staging.local",
			"--watch-namespace=staging",
		}, cfgFn)
	}()

	httpClient := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(5 * time.Second)
	healthy := false
	for time.Now().Before(deadline) {
		select {
		case runErr := <-errCh:
			t.Fatalf("proxy exited before becoming healthy: %v", runErr)
		default:
		}
		resp, err := httpClient.Get("http://" + listenAddr + "/healthz")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && string(body) == "ok" {
				healthy = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("proxy run failed: %v", err)
	}
	if !healthy {
		t.Fatalf("klados-proxy /healthz did not become ready on %s", listenAddr)
	}
}
