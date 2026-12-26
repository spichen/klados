package tunnel

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestTunnelHandshakeAuthAndIngressEgress(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Mock in-cluster downstream service (e.g., preview Postgres / sibling HTTP API).
	clusterBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "cluster-postgres-or-api")
		_, _ = fmt.Fprintf(w, "hello-from-cluster:%s", r.URL.Path)
	}))
	defer clusterBackend.Close()
	backendAddr := strings.TrimPrefix(clusterBackend.URL, "http://")

	// Prepare an allowed mount directory with a ConfigMap file and a forbidden file outside it.
	mountDir := t.TempDir()
	cfgPath := filepath.Join(mountDir, "setup.yaml")
	if err := os.WriteFile(cfgPath, []byte("env: preview-alice\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerConfig{
		Mode:              "tunnel",
		Service:           "api",
		ControlAddr:       "127.0.0.1:0",
		ProbeAddr:         "127.0.0.1:0",
		Token:             "super-secret-token-123",
		AllowedMountPaths: []string{mountDir},
		RedactEnvPatterns: []string{"*_MASTER_KEY", "AWS_SECRET_*"},
		EnvSource: func() []string {
			return []string{
				"DATABASE_URL=postgres://app:pw@pg-prev-alice-rw.app.svc:5432/app?sslmode=disable",
				"REDIS_URL=redis://:pass@redis-prev-alice:6379/0",
				"BILLING_URL=http://billing.app.svc:8080",
				"STRIPE_URL=https://api.stripe.com/v1",
				"CONFIG_FILE=" + cfgPath,
				"APP_MASTER_KEY=should-be-redacted",
				"AWS_SECRET_ACCESS_KEY=should-be-redacted",
				"KLADOS_TUNNEL_TOKEN=should-be-redacted",
			}
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			// Route mock cluster hostnames to our local clusterBackend.
			if strings.HasPrefix(addr, "billing.app.svc:") || strings.HasPrefix(addr, "pg-prev-alice-rw.app.svc:") {
				return (&net.Dialer{}).DialContext(ctx, network, backendAddr)
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ingressAddr, err := srv.ListenIngressOnAddr(8080, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenIngressOnAddr: %v", err)
	}
	go func() { _ = srv.Serve(ctx) }()
	defer srv.Close()

	// 1. Detached HTTP request should receive a clean 503.
	resp503, err := http.Get("http://" + ingressAddr + "/health")
	if err != nil {
		t.Fatalf("detached GET failed: %v", err)
	}
	body503, _ := io.ReadAll(resp503.Body)
	resp503.Body.Close()
	if resp503.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body503), "not connected") {
		t.Fatalf("expected 503 detached response, got %d %q", resp503.StatusCode, string(body503))
	}

	// 2. Wrong token must be rejected.
	badConn, err := net.Dial("tcp", srv.ControlAddress())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Connect(ctx, badConn, ClientConfig{Token: "wrong-token"}); err == nil {
		t.Fatalf("expected wrong token handshake to fail")
	}

	// 3. Start local hot-reload app server on an ephemeral port.
	localApp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Local-App", "hot-reload")
		_, _ = fmt.Fprintf(w, "local-handled:%s", r.URL.Path)
	}))
	defer localApp.Close()
	localPort := int32(localApp.Listener.Addr().(*net.TCPAddr).Port)

	// 4. Connect authenticated tunnel client.
	rawConn, err := net.Dial("tcp", srv.ControlAddress())
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect(ctx, rawConn, ClientConfig{
		Token:       "super-secret-token-123",
		ClientID:    "test-laptop",
		PortMap:     map[int32]int32{8080: localPort},
		ReloadGrace: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer cl.Close()

	if err := cl.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	// 5. Verify reverse ingress traffic reaches local app through the stub pod.
	resp, err := http.Get("http://" + ingressAddr + "/orders/42")
	if err != nil {
		t.Fatalf("ingress GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "local-handled:/orders/42" {
		t.Fatalf("unexpected ingress response: %d %q", resp.StatusCode, string(body))
	}

	// 6. Verify env export & redaction + mount discovery.
	envMap, mountFiles, err := cl.GetEnv(ctx)
	if err != nil {
		t.Fatalf("GetEnv: %v", err)
	}
	if _, leaked := envMap["APP_MASTER_KEY"]; leaked {
		t.Fatalf("APP_MASTER_KEY should have been redacted")
	}
	if _, leaked := envMap["AWS_SECRET_ACCESS_KEY"]; leaked {
		t.Fatalf("AWS_SECRET_ACCESS_KEY should have been redacted")
	}
	if _, leaked := envMap["KLADOS_TUNNEL_TOKEN"]; leaked {
		t.Fatalf("KLADOS_TUNNEL_TOKEN should have been redacted")
	}
	if len(mountFiles) != 1 || mountFiles[0] != cfgPath {
		t.Fatalf("unexpected mountFiles: %v", mountFiles)
	}

	// 7. Verify ReadFile allows mounted file and blocks path traversal / outside files.
	data, _, err := cl.ReadFile(ctx, cfgPath)
	if err != nil || string(data) != "env: preview-alice\n" {
		t.Fatalf("ReadFile mounted file failed: %v %q", err, string(data))
	}
	if _, _, err := cl.ReadFile(ctx, outsideFile); err == nil {
		t.Fatalf("expected outside file read to be rejected")
	}
	if _, _, err := cl.ReadFile(ctx, "/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
		t.Fatalf("expected system serviceaccount token read to be rejected")
	}

	// 8. Verify Env Rewriter + Forwarder + MaterializeMountFiles + Egress Dial.
	fwd := NewForwarder(cl.DialEgress)
	defer fwd.Close()

	rewritten, err := RewriteEnv(ctx, envMap, fwd, RewriteEnvOptions{
		BaseNamespace: "app",
		ExplicitForwards: []previewv1alpha1.DevForwardSpec{
			{Name: "billing", Host: "billing.app.svc", Port: 8080},
		},
	})
	if err != nil {
		t.Fatalf("RewriteEnv: %v", err)
	}
	if rewritten["STRIPE_URL"] != "https://api.stripe.com/v1" {
		t.Fatalf("external STRIPE_URL must not be rewritten, got %q", rewritten["STRIPE_URL"])
	}
	if !strings.Contains(rewritten["DATABASE_URL"], "@127.0.0.1:") || !strings.Contains(rewritten["DATABASE_URL"], "sslmode=disable") {
		t.Fatalf("expected DATABASE_URL rewritten to 127.0.0.1, got %q", rewritten["DATABASE_URL"])
	}
	if !strings.Contains(rewritten["REDIS_URL"], "@127.0.0.1:") {
		t.Fatalf("expected REDIS_URL rewritten to 127.0.0.1, got %q", rewritten["REDIS_URL"])
	}

	// Actually call the rewritten BILLING_URL locally and verify it reaches clusterBackend over egress!
	egressResp, err := http.Get(rewritten["BILLING_URL"] + "/charge")
	if err != nil {
		t.Fatalf("egress GET via forwarded BILLING_URL: %v", err)
	}
	egressBody, _ := io.ReadAll(egressResp.Body)
	egressResp.Body.Close()
	if string(egressBody) != "hello-from-cluster:/charge" {
		t.Fatalf("unexpected egress response: %q", string(egressBody))
	}

	// Materialize mounted files and verify CONFIG_FILE env var is rewritten.
	matDir := filepath.Join(t.TempDir(), "mounts")
	matMap, err := MaterializeMountFiles(ctx, cl, mountFiles, matDir, rewritten)
	if err != nil {
		t.Fatalf("MaterializeMountFiles: %v", err)
	}
	if rewritten["CONFIG_FILE"] != matMap[cfgPath] {
		t.Fatalf("expected CONFIG_FILE rewritten to %q, got %q", matMap[cfgPath], rewritten["CONFIG_FILE"])
	}
	gotMat, err := os.ReadFile(rewritten["CONFIG_FILE"])
	if err != nil || string(gotMat) != "env: preview-alice\n" {
		t.Fatalf("materialized file mismatch: %v %q", err, string(gotMat))
	}

	// 9. Verify LocalProxy HTTP forward + CONNECT + SOCKS5 routing to clusterBackend.
	lp := NewLocalProxy(cl.DialEgress, "app")
	proxyAddr, err := lp.Start(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("LocalProxy.Start: %v", err)
	}
	defer lp.Close()

	httpViaProxy := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: proxyAddr}),
		},
	}
	pResp, err := httpViaProxy.Get("http://billing.app.svc:8080/via-proxy")
	if err != nil {
		t.Fatalf("HTTP via LocalProxy: %v", err)
	}
	pBody, _ := io.ReadAll(pResp.Body)
	pResp.Body.Close()
	if string(pBody) != "hello-from-cluster:/via-proxy" {
		t.Fatalf("unexpected LocalProxy HTTP response: %q", string(pBody))
	}

	// Verify SOCKS5 CONNECT to billing.app.svc:8080.
	sConn, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer sConn.Close()
	_, _ = sConn.Write([]byte{0x05, 0x01, 0x00})
	greet := make([]byte, 2)
	if _, err := io.ReadFull(sConn, greet); err != nil || greet[0] != 0x05 || greet[1] != 0x00 {
		t.Fatalf("unexpected SOCKS5 greeting reply: %v %x", err, greet)
	}
	host := "billing.app.svc"
	reqBytes := append([]byte{0x05, 0x01, 0x00, 0x03, byte(len(host))}, []byte(host)...)
	reqBytes = append(reqBytes, byte(8080>>8), byte(8080&0xff))
	_, _ = sConn.Write(reqBytes)
	rep := make([]byte, 10)
	if _, err := io.ReadFull(sConn, rep); err != nil || rep[1] != 0x00 {
		t.Fatalf("unexpected SOCKS5 connect reply: %v %x", err, rep)
	}
	_, _ = io.WriteString(sConn, "GET /via-socks HTTP/1.1\r\nHost: billing.app.svc\r\nConnection: close\r\n\r\n")
	sResp, err := http.ReadResponse(bufio.NewReader(sConn), nil)
	if err != nil {
		t.Fatalf("SOCKS5 HTTP read: %v", err)
	}
	sBody, _ := io.ReadAll(sResp.Body)
	sResp.Body.Close()
	if string(sBody) != "hello-from-cluster:/via-socks" {
		t.Fatalf("unexpected SOCKS5 response: %q", string(sBody))
	}
}

func TestReloadGraceBuffersTransientLocalRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Pick a free local port, close it immediately so initial dial gets ECONNREFUSED,
	// then re-bind it 200ms later to simulate a file watcher restarting the local dev server.
	tmpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	localAddr := tmpLn.Addr().String()
	localPort := int32(tmpLn.Addr().(*net.TCPAddr).Port)
	_ = tmpLn.Close()

	srv, err := NewServer(ServerConfig{
		Mode:        "tunnel",
		Service:     "api",
		ControlAddr: "127.0.0.1:0",
		ProbeAddr:   "-",
		Token:       "grace-tok",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	ingressAddr, err := srv.ListenIngressOnAddr(8080, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ctx) }()
	defer srv.Close()

	rawConn, err := net.Dial("tcp", srv.ControlAddress())
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect(ctx, rawConn, ClientConfig{
		Token:       "grace-tok",
		PortMap:     map[int32]int32{8080: localPort},
		ReloadGrace: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	// Start the local HTTP server 200ms AFTER the ingress request starts.
	started := make(chan *http.Server, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		ln, listenErr := net.Listen("tcp", localAddr)
		if listenErr != nil {
			started <- nil
			return
		}
		hs := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("recovered-after-reload"))
		})}
		started <- hs
		_ = hs.Serve(ln)
	}()

	resp, err := http.Get("http://" + ingressAddr + "/")
	if err != nil {
		t.Fatalf("expected request to succeed within reload grace: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if hs := <-started; hs != nil {
		_ = hs.Close()
	}
	if string(body) != "recovered-after-reload" {
		t.Fatalf("unexpected body: %q", string(body))
	}
}

func TestRewriteEnvSplitHostPortAndBrokers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fwd := NewForwarder(func(ctx context.Context, network, address string) (net.Conn, error) {
		return nil, fmt.Errorf("unused")
	})
	defer fwd.Close()

	raw := map[string]string{
		"DB_HOST":        "pg-prev-dev-rw.app.svc",
		"DB_PORT":        "5432",
		"DATABASE_URL":   "postgresql://u:p@pg-prev-dev-rw.app.svc:5432/mydb",
		"KAFKA_BROKERS":  "kafka-0.kafka.svc:9092,kafka-1.kafka.svc:9092",
		"PUBLIC_HOST":    "api.github.com",
		"PUBLIC_PORT":    "443",
		"LOCAL_URL":      "http://localhost:3000",
		"VAULT_ADDR":     "http://openbao-prev-dev.app.svc:8200",
		"KUBERNETES_SVC": "unused",
	}
	out, err := RewriteEnv(ctx, raw, fwd, RewriteEnvOptions{BaseNamespace: "app"})
	if err != nil {
		t.Fatalf("RewriteEnv: %v", err)
	}

	if out["DB_HOST"] != "127.0.0.1" {
		t.Fatalf("expected DB_HOST=127.0.0.1, got %q", out["DB_HOST"])
	}
	// DB_HOST/DB_PORT and DATABASE_URL point to the same remote host:port -> must share the exact same local port!
	if !strings.Contains(out["DATABASE_URL"], "@127.0.0.1:"+out["DB_PORT"]+"/") {
		t.Fatalf("expected DATABASE_URL to reuse DB_PORT %s, got %q", out["DB_PORT"], out["DATABASE_URL"])
	}
	if out["PUBLIC_HOST"] != "api.github.com" || out["PUBLIC_PORT"] != "443" {
		t.Fatalf("external PUBLIC_HOST/PORT should not be rewritten: %s:%s", out["PUBLIC_HOST"], out["PUBLIC_PORT"])
	}
	if out["LOCAL_URL"] != "http://localhost:3000" {
		t.Fatalf("localhost URL should not be rewritten: %q", out["LOCAL_URL"])
	}
	if !strings.HasPrefix(out["VAULT_ADDR"], "http://127.0.0.1:") {
		t.Fatalf("expected VAULT_ADDR rewritten, got %q", out["VAULT_ADDR"])
	}
	brokers := strings.Split(out["KAFKA_BROKERS"], ",")
	if len(brokers) != 2 || !strings.HasPrefix(brokers[0], "127.0.0.1:") || !strings.HasPrefix(brokers[1], "127.0.0.1:") {
		t.Fatalf("expected both KAFKA_BROKERS rewritten, got %q", out["KAFKA_BROKERS"])
	}
}

func TestSyncModeInitialAndWatchAndPathSafety(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srcDir := t.TempDir()
	dstDir := t.TempDir()

	// Seed source files including ignored directories.
	if err := os.MkdirAll(filepath.Join(srcDir, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "node_modules", "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "src", "index.ts"), []byte("console.log('v1')"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "node_modules", "pkg", "x.js"), []byte("ignored"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerConfig{
		Mode:            "sync",
		Service:         "backend",
		ControlAddr:     "127.0.0.1:0",
		ProbeAddr:       "-",
		Token:           "sync-tok",
		SyncDir:         dstDir,
		BlockFileExport: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ctx) }()
	defer srv.Close()

	rawConn, err := net.Dial("tcp", srv.ControlAddress())
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect(ctx, rawConn, ClientConfig{Token: "sync-tok"})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	// Verify BlockFileExport blocks ReadFile.
	if _, _, err := cl.ReadFile(ctx, "/etc/hosts"); err == nil {
		t.Fatalf("expected BlockFileExport to deny ReadFile")
	}

	// Verify path traversal in SyncBatch is rejected.
	if _, err := cl.ApplySyncBatch(ctx, []SyncOp{{Op: SyncOpUpsert, Path: "../escape.txt", Data: []byte("bad")}}); err == nil {
		t.Fatalf("expected path traversal sync op to fail")
	}

	// Verify SyncWatcher initial sync + live incremental watch.
	watcher, err := NewSyncWatcher(SyncWatcherConfig{
		RootDir:  srcDir,
		Debounce: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	go func() {
		_ = watcher.Watch(watchCtx, func() *Client { return cl })
	}()

	// Wait for initial sync.
	deadline := time.Now().Add(3 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(dstDir, "src", "index.ts"))
		if err == nil && string(b) == "console.log('v1')" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for initial sync")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(dstDir, "node_modules")); !os.IsNotExist(err) {
		t.Fatalf("expected node_modules to be ignored")
	}

	// Modify file and verify incremental update.
	if err := os.WriteFile(filepath.Join(srcDir, "src", "index.ts"), []byte("console.log('v2')"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(dstDir, "src", "index.ts"))
		if err == nil && string(b) == "console.log('v2')" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for incremental update")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Delete file and verify deletion syncs.
	if err := os.Remove(filepath.Join(srcDir, "src", "index.ts")); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dstDir, "src", "index.ts")); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for incremental delete")
		}
		time.Sleep(25 * time.Millisecond)
	}
}
