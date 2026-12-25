package main

import (
	"context"
	"errors"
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
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/substraterouter"
	"github.com/spichen/klados/internal/version"
)

func run(ctx context.Context, args []string, getConfig func() (*rest.Config, error)) error {
	var (
		listenAddr      string
		healthAddr      string
		gatewayIdentity string
		cfg             substraterouter.Config
		files           substraterouter.TLSFiles
	)
	fs := flag.NewFlagSet("klados-substrate-router", flag.ContinueOnError)
	fs.StringVar(&listenAddr, "listen-addr", ":50051", "Address for the gRPC server that Substrate's egress gateway calls.")
	fs.StringVar(&healthAddr, "health-addr", ":8081", "Address for the /healthz and /readyz endpoints.")
	fs.StringVar(&gatewayIdentity, "gateway-identity", "", "SPIFFE ID of Substrate's egress gateway, the only caller the router accepts.")
	fs.StringVar(&cfg.Namespace, "namespace", "", "Namespace of the PreviewEnvironments, the shared backend and its preview copies.")
	fs.StringVar(&cfg.BackendService, "backend-service", "", "Service name of the shared backend; previews swap it as targetService.")
	fs.IntVar(&cfg.BackendPort, "backend-port", 50051, "gRPC port of the backend Service.")
	fs.StringVar(&cfg.AtespacePrefix, "atespace-prefix", "preview-", "Prefix that, followed by the preview name, gives the preview's atespace.")
	fs.StringVar(&files.ServerBundle, "server-cred-bundle", "", "PEM file with the key and certificate chain served to the gateway.")
	fs.StringVar(&files.ServerCA, "server-ca-file", "", "PEM file with the CA of the backends' serving certificates.")
	fs.StringVar(&files.ClientBundle, "client-cred-bundle", "", "PEM file with the key and certificate chain presented to the backends.")
	fs.StringVar(&files.ClientCA, "client-ca-file", "", "PEM file with the CA of the gateway's client certificate.")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if gatewayIdentity == "" {
		return errors.New("--gateway-identity is required")
	}
	if err := files.Check(); err != nil {
		return err
	}
	cfg.Credentials = files.ClientCredentials()

	scheme := runtime.NewScheme()
	utilruntime.Must(previewv1alpha1.AddToScheme(scheme))
	restConfig, err := getConfig()
	if err != nil {
		return fmt.Errorf("load kubernetes config: %w", err)
	}
	previews, err := cache.New(restConfig, cache.Options{
		Scheme:            scheme,
		DefaultNamespaces: map[string]cache.Config{cfg.Namespace: {}},
	})
	if err != nil {
		return fmt.Errorf("create kubernetes watch cache: %w", err)
	}
	router, err := substraterouter.New(previews, cfg)
	if err != nil {
		return fmt.Errorf("initialize klados-substrate-router: %w", err)
	}
	defer router.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 3)
	go func() { errCh <- previews.Start(ctx) }()
	// Without this, the informer starts on the first call and that call waits for the sync.
	syncCtx, cancelSync := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSync()
	if _, err := previews.GetInformer(syncCtx, &previewv1alpha1.PreviewEnvironment{}); err != nil {
		return fmt.Errorf("sync PreviewEnvironment watch cache: %w", err)
	}

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	server := router.NewServer(files.ServerCredentials(gatewayIdentity))
	defer server.Stop()
	go func() { errCh <- server.Serve(listener) }()

	mux := http.NewServeMux()
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	mux.HandleFunc("/healthz", ok)
	mux.HandleFunc("/readyz", ok)
	health := &http.Server{Addr: healthAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	defer func() { _ = health.Close() }()
	go func() { errCh <- health.ListenAndServe() }()

	log.Printf("starting klados-substrate-router %s on %s (%s* -> %s-<preview>.%s.svc:%d)",
		version.String(), listener.Addr(), cfg.AtespacePrefix, cfg.BackendService, cfg.Namespace, cfg.BackendPort)

	select {
	case err := <-errCh:
		if ctx.Err() == nil {
			return fmt.Errorf("klados-substrate-router stopped: %w", err)
		}
	case <-ctx.Done():
	}
	force := time.AfterFunc(10*time.Second, server.Stop)
	defer force.Stop()
	server.GracefulStop()
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], ctrl.GetConfig); err != nil {
		log.Fatalf("%v", err)
	}
}
