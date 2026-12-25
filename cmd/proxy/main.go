package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/proxy"
	"github.com/spichen/klados/internal/version"
)

func main() {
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

	flag.StringVar(&listenAddr, "listen-addr", ":8080", "Address for klados-proxy to listen on.")
	flag.StringVar(&proxyBaseDomain, "proxy-base-domain", os.Getenv("KLADOS_PROXY_BASE_DOMAIN"), "Wildcard preview domain (e.g. preview.staging.example.com).")
	flag.StringVar(&upstreamURL, "upstream-url", os.Getenv("KLADOS_UPSTREAM_URL"), "Upstream staging Gateway URL (e.g. http://cilium-gateway-staging.staging.svc).")
	flag.StringVar(&upstreamHost, "upstream-host", os.Getenv("KLADOS_UPSTREAM_HOST"), "Host header sent to the upstream staging Gateway (e.g. staging.example.com).")
	flag.StringVar(&watchNamespace, "watch-namespace", os.Getenv("KLADOS_WATCH_NAMESPACE"), "Optional single namespace to watch for PreviewEnvironments.")
	flag.DurationVar(&wakeTimeout, "wake-timeout", 60*time.Second, "Maximum time to hold a request while waking a sleeping preview.")
	flag.StringVar(&authBearerToken, "auth-bearer-token", os.Getenv("KLADOS_PROXY_AUTH_BEARER_TOKEN"), "Optional bearer token required on all proxied requests (S3).")
	flag.StringVar(&authBasic, "auth-basic", os.Getenv("KLADOS_PROXY_AUTH_BASIC"), "Optional HTTP Basic Auth (user:pass) required on all proxied requests (S3).")
	flag.StringVar(&authForwardURL, "auth-forward-url", os.Getenv("KLADOS_PROXY_AUTH_FORWARD_URL"), "Optional forward-auth endpoint URL (e.g. oauth2-proxy /oauth2/auth) checked before proxying (S3).")
	flag.Parse()

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(previewv1alpha1.AddToScheme(scheme))

	cfg := ctrl.GetConfigOrDie()

	// Use an informer-backed watch cache so PreviewEnvironment lookups run in memory at 0 API-server QPS.
	cacheOpts := cache.Options{Scheme: scheme}
	if watchNamespace != "" {
		cacheOpts.DefaultNamespaces = map[string]cache.Config{
			watchNamespace: {},
		}
	}
	k8sCache, err := cache.New(cfg, cacheOpts)
	if err != nil {
		log.Fatalf("create kubernetes watch cache: %v", err)
	}
	cacheCtx, cancelCache := context.WithCancel(context.Background())
	defer cancelCache()
	go func() {
		if startErr := k8sCache.Start(cacheCtx); startErr != nil {
			log.Fatalf("watch cache exited: %v", startErr)
		}
	}()
	syncCtx, cancelSync := context.WithTimeout(cacheCtx, 30*time.Second)
	if !k8sCache.WaitForCacheSync(syncCtx) {
		cancelSync()
		log.Fatalf("timed out waiting for PreviewEnvironment watch cache sync")
	}
	cancelSync()

	k8sClient, err := client.New(cfg, client.Options{
		Scheme: scheme,
		Cache:  &client.CacheOptions{Reader: k8sCache},
	})
	if err != nil {
		log.Fatalf("create kubernetes client: %v", err)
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
		log.Fatalf("initialize klados-proxy: %v", err)
	}
	if authBearerToken == "" && authBasic == "" && authForwardURL == "" {
		log.Printf("WARNING: klados-proxy started without built-in authentication (--auth-bearer-token, --auth-basic, or --auth-forward-url); ensure an upstream SSO/AuthPolicy protects *.%s", proxyBaseDomain)
	}

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		log.Printf("starting klados-proxy %s on %s (*.%s -> %s host=%s)", version.String(), listenAddr, proxyBaseDomain, upstreamURL, upstreamHost)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("klados-proxy listen error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
