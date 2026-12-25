package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().String()
}

func selfSignedBundle(t *testing.T) string {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalPKCS8PrivateKey(key)
	path := filepath.Join(t.TempDir(), "bundle.pem")
	data := append(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func kubeAPI(t *testing.T) *rest.Config {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") != "" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"klados.io","versions":[{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}}]}`))
		case "/apis/klados.io/v1alpha1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"klados.io/v1alpha1","resources":[{"name":"previewenvironments","namespaced":true,"kind":"PreviewEnvironment","verbs":["get","list","watch"]}]}`))
		case "/apis/klados.io/v1alpha1/namespaces/staging/previewenvironments":
			_, _ = w.Write([]byte(`{"apiVersion":"klados.io/v1alpha1","kind":"PreviewEnvironmentList","metadata":{"resourceVersion":"1"},"items":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	return &rest.Config{Host: server.URL}
}

func TestRun(t *testing.T) {
	bundle, config := selfSignedBundle(t), kubeAPI(t)
	health := freeAddr(t)
	getConfig := func() (*rest.Config, error) { return config, nil }
	files := []string{"--server-cred-bundle=" + bundle, "--server-ca-file=" + bundle, "--client-cred-bundle=" + bundle, "--client-ca-file=" + bundle}
	valid := append([]string{"--gateway-identity=spiffe://td/gateway", "--namespace=staging", "--backend-service=secrets",
		"--listen-addr=127.0.0.1:0", "--health-addr=" + health}, files...)

	for name, tc := range map[string]struct {
		args      []string
		getConfig func() (*rest.Config, error)
	}{
		"unknown flag":        {[]string{"--no-such-flag"}, getConfig},
		"no gateway identity": {files, getConfig},
		"no certificates":     {[]string{"--gateway-identity=spiffe://td/gateway"}, getConfig},
		"no backend":          {append([]string{"--gateway-identity=spiffe://td/gateway", "--namespace=staging"}, files...), getConfig},
		"no kubeconfig":       {valid, func() (*rest.Config, error) { return nil, errors.New("none") }},
		"bad listen address":  {append(valid[:len(valid):len(valid)], "--listen-addr=nope"), getConfig},
		"bad health address":  {append(valid[:len(valid):len(valid)], "--health-addr=nope"), getConfig},
	} {
		if err := run(context.Background(), tc.args, tc.getConfig); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, valid, getConfig) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		response, err := http.Get("http://" + health + "/readyz")
		if err == nil {
			_ = response.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never became ready: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}
