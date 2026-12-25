package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcfg "sigs.k8s.io/controller-runtime/pkg/config"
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

func mockManagerK8sAPI(t *testing.T) *httptest.Server {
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
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[
				{"name":"pods","namespaced":true,"kind":"Pod","verbs":["get","list","watch"]},
				{"name":"services","namespaced":true,"kind":"Service","verbs":["get","list","watch"]}
			]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[
				{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}},
				{"name":"batch","versions":[{"groupVersion":"batch/v1","version":"v1"}],"preferredVersion":{"groupVersion":"batch/v1","version":"v1"}},
				{"name":"gateway.networking.k8s.io","versions":[{"groupVersion":"gateway.networking.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"gateway.networking.k8s.io/v1","version":"v1"}},
				{"name":"klados.io","versions":[{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}}
			]}`))
		case "/apis/apps/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"apps/v1","resources":[
				{"name":"deployments","namespaced":true,"kind":"Deployment","verbs":["get","list","watch"]},
				{"name":"statefulsets","namespaced":true,"kind":"StatefulSet","verbs":["get","list","watch"]}
			]}`))
		case "/apis/batch/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"batch/v1","resources":[
				{"name":"jobs","namespaced":true,"kind":"Job","verbs":["get","list","watch"]}
			]}`))
		case "/apis/gateway.networking.k8s.io/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"gateway.networking.k8s.io/v1","resources":[
				{"name":"httproutes","namespaced":true,"kind":"HTTPRoute","verbs":["get","list","watch"]}
			]}`))
		case "/apis/klados.io/v1alpha1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"klados.io/v1alpha1","resources":[
				{"name":"previewenvironments","namespaced":true,"kind":"PreviewEnvironment","verbs":["get","list","watch"]},
				{"name":"serviceprofiles","namespaced":true,"kind":"ServiceProfile","verbs":["get","list","watch"]},
				{"name":"kladospolicies","namespaced":true,"kind":"KladosPolicy","verbs":["get","list","watch"]},
				{"name":"kladosclusterpolicies","namespaced":false,"kind":"KladosClusterPolicy","verbs":["get","list","watch"]}
			]}`))
		default:
			kind := "List"
			if strings.Contains(r.URL.Path, "deployments") {
				kind = "DeploymentList"
			} else if strings.Contains(r.URL.Path, "statefulsets") {
				kind = "StatefulSetList"
			} else if strings.Contains(r.URL.Path, "services") {
				kind = "ServiceList"
			} else if strings.Contains(r.URL.Path, "jobs") {
				kind = "JobList"
			} else if strings.Contains(r.URL.Path, "pods") {
				kind = "PodList"
			} else if strings.Contains(r.URL.Path, "httproutes") {
				kind = "HTTPRouteList"
			} else if strings.Contains(r.URL.Path, "previewenvironments") {
				kind = "PreviewEnvironmentList"
			} else if strings.Contains(r.URL.Path, "serviceprofiles") {
				kind = "ServiceProfileList"
			} else if strings.Contains(r.URL.Path, "kladosclusterpolicies") {
				kind = "KladosClusterPolicyList"
			} else if strings.Contains(r.URL.Path, "kladospolicies") {
				kind = "KladosPolicyList"
			}
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"` + kind + `","metadata":{"resourceVersion":"1"},"items":[]}`))
		}
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv
}

func TestManagerRun_ValidationAndLifecycle(t *testing.T) {
	api := mockManagerK8sAPI(t)
	cfgFn := func() (*rest.Config, error) { return &rest.Config{Host: api.URL}, nil }

	// Invalid flag
	if err := run(context.Background(), []string{"--bad-flag"}, cfgFn); err == nil {
		t.Fatal("expected flag error")
	}
	// Invalid nodeSelector
	if err := run(context.Background(), []string{"--helper-node-selector=bad"}, cfgFn); err == nil {
		t.Fatal("expected nodeSelector error")
	}
	// Invalid tolerations JSON
	if err := run(context.Background(), []string{"--helper-tolerations=notjson"}, cfgFn); err == nil {
		t.Fatal("expected tolerations error")
	}
	// Config error
	if err := run(context.Background(), []string{"--leader-elect=false"}, func() (*rest.Config, error) {
		return nil, errors.New("no config")
	}); err == nil {
		t.Fatal("expected config error")
	}

	// Full startup, live /readyz + /healthz probe verification, and graceful shutdown
	probeAddr := reserveFreeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	skipNameVal := true
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, []string{
			"--metrics-bind-address=0",
			"--health-probe-bind-address=" + probeAddr,
			"--leader-elect=false",
			"--watch-namespace=staging",
			"--helper-image-pull-secrets=regcred",
			"--helper-node-selector=pool=preview",
			`--helper-tolerations=[{"key":"ephemeral","operator":"Exists"}]`,
		}, cfgFn, func(o *ctrl.Options) {
			o.Controller = ctrlcfg.Controller{SkipNameValidation: &skipNameVal}
		})
	}()

	httpClient := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		select {
		case runErr := <-errCh:
			t.Fatalf("manager exited before becoming ready: %v", runErr)
		default:
		}
		r1, err1 := httpClient.Get("http://" + probeAddr + "/healthz")
		r2, err2 := httpClient.Get("http://" + probeAddr + "/readyz")
		if err1 == nil {
			_ = r1.Body.Close()
		}
		if err2 == nil {
			_ = r2.Body.Close()
		}
		if err1 == nil && err2 == nil && r1.StatusCode == http.StatusOK && r2.StatusCode == http.StatusOK {
			ready = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("manager run failed: %v", err)
	}
	if !ready {
		t.Fatalf("klados-operator /healthz & /readyz did not become ready on %s", probeAddr)
	}
}
