package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/proxy"
	"github.com/spichen/klados/internal/version"
)

func run(ctx context.Context, args []string, getConfig func() (*rest.Config, error)) error {
	var (
		listenAddr      string
		proxyBaseDomain string
		upstreamURL     string
		upstreamHost    string
		watchNamespace  string
		wakeTimeout     time.Duration
		authBearerToken string
		authBasic       string
		authForwardURL  string
	)

	fs := flag.NewFlagSet("klados-proxy", flag.ContinueOnError)
	fs.StringVar(&listenAddr, "listen-addr", ":8080", "Address for klados-proxy to listen on.")
	fs.StringVar(&proxyBaseDomain, "proxy-base-domain", os.Getenv("KLADOS_PROXY_BASE_DOMAIN"), "Wildcard preview domain (e.g. preview.staging.example.com).")
	fs.StringVar(&upstreamURL, "upstream-url", os.Getenv("KLADOS_UPSTREAM_URL"), "Upstream staging Gateway URL (e.g. http://cilium-gateway-staging.staging.svc).")
	fs.StringVar(&upstreamHost, "upstream-host", os.Getenv("KLADOS_UPSTREAM_HOST"), "Host header sent to the upstream staging Gateway (e.g. staging.example.com).")
	fs.StringVar(&watchNamespace, "watch-namespace", os.Getenv("KLADOS_WATCH_NAMESPACE"), "Optional single namespace to watch for PreviewEnvironments.")
	fs.DurationVar(&wakeTimeout, "wake-timeout", 60*time.Second, "Maximum time to hold a request while waking a sleeping preview.")
	fs.StringVar(&authBearerToken, "auth-bearer-token", os.Getenv("KLADOS_PROXY_AUTH_BEARER_TOKEN"), "Optional bearer token required on all proxied requests (S3).")
	fs.StringVar(&authBasic, "auth-basic", os.Getenv("KLADOS_PROXY_AUTH_BASIC"), "Optional HTTP Basic Auth (user:pass) required on all proxied requests (S3).")
	fs.StringVar(&authForwardURL, "auth-forward-url", os.Getenv("KLADOS_PROXY_AUTH_FORWARD_URL"), "Optional forward-auth endpoint URL (e.g. oauth2-proxy /oauth2/auth) checked before proxying (S3).")
	if err := fs.Parse(args); err != nil {
		return err
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(previewv1alpha1.AddToScheme(scheme))

	cfg, err := getConfig()
	if err != nil {
		return fmt.Errorf("load kubernetes config: %w", err)
	}

	// Use an informer-backed watch cache so PreviewEnvironment lookups run in memory at 0 API-server QPS.
	cacheOpts := cache.Options{Scheme: scheme}
	if watchNamespace != "" {
		cacheOpts.DefaultNamespaces = map[string]cache.Config{
			watchNamespace: {},
		}
	}
	k8sCache, err := cache.New(cfg, cacheOpts)
	if err != nil {
		return fmt.Errorf("create kubernetes watch cache: %w", err)
	}
	cacheCtx, cancelCache := context.WithCancel(ctx)
	defer cancelCache()
	cacheErrCh := make(chan error, 1)
	go func() {
		cacheErrCh <- k8sCache.Start(cacheCtx)
	}()
	syncCtx, cancelSync := context.WithTimeout(cacheCtx, 30*time.Second)
	synced := k8sCache.WaitForCacheSync(syncCtx)
	cancelSync()
	if !synced {
		return fmt.Errorf("timed out waiting for PreviewEnvironment watch cache sync")
	}

	k8sClient, err := client.New(cfg, client.Options{
		Scheme: scheme,
		Cache:  &client.CacheOptions{Reader: k8sCache},
	})
	if err != nil {
		return fmt.Errorf("create kubernetes client: %w", err)
	}

	handler, err := proxy.NewHandler(k8sClient, proxy.Config{
		ProxyBaseDomain: proxyBaseDomain,
		UpstreamURL:     upstreamURL,
		UpstreamHost:    upstreamHost,
		Namespace:       watchNamespace,
		WakeTimeout:     wakeTimeout,
		AuthBearerToken: authBearerToken,
		AuthBasic:       authBasic,
		AuthForwardURL:  authForwardURL,
	})
	if err != nil {
		return fmt.Errorf("initialize klados-proxy: %w", err)
	}
	if authBearerToken == "" && authBasic == "" && authForwardURL == "" {
		log.Printf("WARNING: klados-proxy started without built-in authentication (--auth-bearer-token, --auth-basic, or --auth-forward-url); ensure an upstream SSO/AuthPolicy protects *.%s", proxyBaseDomain)
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("starting klados-proxy %s on %s (*.%s -> %s host=%s)", version.String(), ln.Addr().String(), proxyBaseDomain, upstreamURL, upstreamHost)
		if serveErr := srv.Serve(ln); serveErr != nil && serveErr != http.ErrServerClosed {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		cancelCache()
		<-cacheErrCh
		return <-errCh
	case serveErr := <-errCh:
		cancelCache()
		<-cacheErrCh
		return serveErr
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], ctrl.GetConfig); err != nil {
		log.Fatalf("%v", err)
	}
}
