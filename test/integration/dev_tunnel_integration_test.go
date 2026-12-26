//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/controller"
	"github.com/spichen/klados/internal/proxy"
	"github.com/spichen/klados/internal/tunnel"
)

func TestIntegration_DevModeProxyToLocalTunnelAndClusterEgress(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ns := createTestNamespace(t, "dev-int")
	seedBaselineApp(t, ns, "api")

	// Create a PreviewEnvironment with api in local dev tunnel mode.
	prev := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dev-salah",
			Namespace: ns,
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "api",
					HTTPRouteRef:  "api-route",
					Dev: &previewv1alpha1.ServiceDevSpec{
						Enabled: true,
						Mode:    previewv1alpha1.DevModeTunnel,
					},
				},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:            previewv1alpha1.RoutingModeProxy,
				ProxyBaseDomain: "preview.dev.local",
				UseBaggage:      true,
			},
		},
	}
	if err := k8sClient.Create(ctx, prev); err != nil {
		t.Fatalf("create PreviewEnvironment: %v", err)
	}

	// Wait for controller to create the tunnel Deployment and prev-dev-salah-dev-auth Secret.
	var devDeploy appsv1.Deployment
	eventually(t, 20*time.Second, func() error {
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-dev-salah"}, &devDeploy); err != nil {
			return err
		}
		if devDeploy.Spec.Template.Labels["klados.io/dev-mode"] != "tunnel" {
			return fmt.Errorf("expected dev-mode=tunnel, got %q", devDeploy.Spec.Template.Labels["klados.io/dev-mode"])
		}
		return nil
	})

	var authSec corev1.Secret
	eventually(t, 20*time.Second, func() error {
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: prev.DevAuthSecretName()}, &authSec); err != nil {
			return err
		}
		if len(authSec.Data[controller.DevAuthSecretTokenKey]) != 64 {
			return fmt.Errorf("unexpected token length %d", len(authSec.Data[controller.DevAuthSecretTokenKey]))
		}
		return nil
	})

	// Mark Deployment ready in envtest so PreviewEnvironment reaches Ready.
	markDeploymentReady(t, ns, "api-dev-salah", 1)
	eventually(t, 20*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "dev-salah"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseReady {
			return fmt.Errorf("phase=%s", cur.Status.Phase)
		}
		if len(cur.Status.Services) != 1 || cur.Status.Services[0].DevMode != previewv1alpha1.DevModeTunnel {
			return fmt.Errorf("unexpected services status: %+v", cur.Status.Services)
		}
		return nil
	})

	token := string(authSec.Data[controller.DevAuthSecretTokenKey])

	// Mock in-cluster preview DB / sibling HTTP service dialed via egress.
	clusterSvc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "cluster-db-row:%s", r.URL.Path)
	}))
	t.Cleanup(clusterSvc.Close)
	clusterSvcAddr := strings.TrimPrefix(clusterSvc.URL, "http://")

	// Run an in-process klados-tunnel server simulating the stub pod.
	tunnelSrv, err := tunnel.NewServer(tunnel.ServerConfig{
		Mode:        "tunnel",
		Service:     "api",
		ControlAddr: "127.0.0.1:0",
		ProbeAddr:   "-",
		Token:       token,
		EnvSource: func() []string {
			return []string{
				"PREVIEW_ID=dev-salah",
				fmt.Sprintf("INTERNAL_SVC_URL=http://billing.%s.svc:8080", ns),
			}
		},
		Dialer: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			if strings.HasPrefix(addr, fmt.Sprintf("billing.%s.svc:", ns)) {
				return (&net.Dialer{}).DialContext(dialCtx, network, clusterSvcAddr)
			}
			return (&net.Dialer{}).DialContext(dialCtx, network, addr)
		},
	})
	if err != nil {
		t.Fatalf("tunnel.NewServer: %v", err)
	}
	if err := tunnelSrv.Listen(); err != nil {
		t.Fatalf("tunnelSrv.Listen: %v", err)
	}
	ingressAddr, err := tunnelSrv.ListenIngressOnAddr(8080, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenIngressOnAddr: %v", err)
	}
	go func() { _ = tunnelSrv.Serve(ctx) }()
	t.Cleanup(func() { _ = tunnelSrv.Close() })

	// Connect klados dev tunnel client & rewrite env vars.
	rawConn, err := net.Dial("tcp", tunnelSrv.ControlAddress())
	if err != nil {
		t.Fatalf("dial tunnel control: %v", err)
	}

	var rewrittenEnv map[string]string
	localApp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Local hot-reload handler receives the injected W3C baggage header AND calls cluster egress!
		resp, callErr := http.Get(rewrittenEnv["INTERNAL_SVC_URL"] + "/v1")
		if callErr != nil {
			http.Error(w, callErr.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		_, _ = fmt.Fprintf(w, "local-hot-reload|baggage=%s|egress=%s", r.Header.Get("baggage"), string(b))
	}))
	t.Cleanup(localApp.Close)
	localPort := int32(localApp.Listener.Addr().(*net.TCPAddr).Port)

	cl, err := tunnel.Connect(ctx, rawConn, tunnel.ClientConfig{
		Token:   token,
		PortMap: map[int32]int32{8080: localPort},
	})
	if err != nil {
		t.Fatalf("tunnel.Connect: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	envMap, _, err := cl.GetEnv(ctx)
	if err != nil {
		t.Fatalf("cl.GetEnv: %v", err)
	}
	fwd := tunnel.NewForwarder(cl.DialEgress)
	t.Cleanup(func() { _ = fwd.Close() })
	rewrittenEnv, err = tunnel.RewriteEnv(ctx, envMap, fwd, tunnel.RewriteEnvOptions{BaseNamespace: ns})
	if err != nil {
		t.Fatalf("RewriteEnv: %v", err)
	}

	// Put klados-proxy in front of the tunnel stub ingress (simulating Gateway routing to api-dev-salah:8080).
	proxyHandler, err := proxy.NewHandler(k8sClient, proxy.Config{
		ProxyBaseDomain: "preview.dev.local",
		UpstreamURL:     "http://" + ingressAddr,
		Namespace:       ns,
	})
	if err != nil {
		t.Fatalf("proxy.NewHandler: %v", err)
	}
	proxySrv := httptest.NewServer(proxyHandler)
	t.Cleanup(proxySrv.Close)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxySrv.URL+"/hello", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "dev-salah.preview.dev.local"

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy -> tunnel -> local app request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, string(body))
	}
	got := string(body)
	if !strings.Contains(got, "local-hot-reload") || !strings.Contains(got, "klados-preview=") || !strings.Contains(got, "cluster-db-row:/v1") {
		t.Fatalf("unexpected end-to-end response: %q", got)
	}
}
