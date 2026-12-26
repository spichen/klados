package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/controller"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/redis"
	"github.com/spichen/klados/internal/version"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(networkingv1.AddToScheme(scheme))
	utilruntime.Must(gatewayv1.Install(scheme))
	utilruntime.Must(previewv1alpha1.AddToScheme(scheme))
}

func run(ctx context.Context, args []string, getConfig func() (*rest.Config, error), optFns ...func(*ctrl.Options)) error {
	var (
		metricsAddr             string
		probeAddr               string
		enableLeaderElection    bool
		watchNamespace          string
		allowedImageRegistries  string
		requireImageAllowlist   bool
		allowedServices         string
		deniedServices          string
		allowCrossNamespace     bool
		blockCallerSecretRefs   bool
		maxPreviewsPerNamespace int
		helperPullSecrets       string
		helperNodeSelector      string
		helperTolerationsJSON   string
		postgresImage           string
		redisImage              string
		tunnelImage             string
		helperPostgresUID       int64
		helperRedisUID          int64
		allowDevMode            bool
		blockDevSyncMode        bool
		blockDevFileExport      bool
		redactDevEnvKeys        string
	)

	fs := flag.NewFlagSet("klados-operator", flag.ContinueOnError)
	fs.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	fs.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	fs.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for controller manager.")
	fs.StringVar(&watchNamespace, "watch-namespace", "", "Optional single namespace to watch (defaults to all namespaces).")

	// Security & quota policy flags (S1, S2, W9).
	fs.StringVar(&allowedImageRegistries, "allowed-image-registries", "", "Comma-separated image registry prefixes allowed for preview workloads, DB/Redis helpers, and hooks (required by default unless --require-image-allowlist=false or a KladosPolicy/KladosClusterPolicy sets one).")
	fs.BoolVar(&requireImageAllowlist, "require-image-allowlist", true, "Fail closed and reject PreviewEnvironments unless allowed image registries are configured via --allowed-image-registries, KladosClusterPolicy, or KladosPolicy (default true - S1).")
	fs.StringVar(&allowedServices, "allowed-services", "", "Comma-separated allowlist of service names (or ns/service) permitted to be cloned (empty = allow all).")
	fs.StringVar(&deniedServices, "denied-services", "", "Comma-separated denylist of service names (or ns/service) that must never be cloned.")
	fs.BoolVar(&allowCrossNamespace, "allow-cross-namespace", false, "Allow spec.baseNamespace to differ from PreviewEnvironment metadata.namespace.")
	fs.BoolVar(&blockCallerSecretRefs, "block-caller-secret-refs", false, "Forbid PreviewEnvironment callers from referencing arbitrary Secrets outside ServiceProfiles.")
	fs.IntVar(&maxPreviewsPerNamespace, "max-previews-per-namespace", 0, "Maximum concurrent active PreviewEnvironments per namespace (0 = unlimited).")
	fs.BoolVar(&allowDevMode, "allow-dev-mode", true, "Allow local dev mode (services[].dev.enabled=true) in PreviewEnvironments.")
	fs.BoolVar(&blockDevSyncMode, "block-dev-sync-mode", false, "Forbid dev.mode=sync while still allowing dev.mode=tunnel.")
	fs.BoolVar(&blockDevFileExport, "block-dev-file-export", false, "Prevent klados-tunnel from exporting mounted files to developer laptops.")
	fs.StringVar(&redactDevEnvKeys, "redact-dev-env-keys", "", "Comma-separated env var glob patterns stripped by klados-tunnel before exporting env vars to developer laptops.")

	// Helper pod defaults for tainted nodes and air-gapped registries (M9, M13).
	fs.StringVar(&helperPullSecrets, "helper-image-pull-secrets", "", "Comma-separated imagePullSecret names applied to helper pods (SQL jobs, ephemeral Redis, hooks).")
	fs.StringVar(&helperNodeSelector, "helper-node-selector", "", "Comma-separated key=value nodeSelector pairs applied to helper pods.")
	fs.StringVar(&helperTolerationsJSON, "helper-tolerations", "", "JSON array of Kubernetes Toleration objects applied to helper pods.")
	fs.StringVar(&postgresImage, "postgres-image", "", "Default container image for Postgres SQL helper jobs (overrides KLADOS_POSTGRES_IMAGE).")
	fs.StringVar(&redisImage, "redis-image", "", "Default container image for ephemeral Redis pods (overrides KLADOS_REDIS_IMAGE).")
	fs.StringVar(&tunnelImage, "tunnel-image", "", "Container image for klados-tunnel local dev stub pods and sync sidecars (overrides KLADOS_TUNNEL_IMAGE).")
	fs.Int64Var(&helperPostgresUID, "helper-postgres-uid", 0, "Optional non-root UID/GID override for Postgres helper pods (0 = auto-detect: 70 Alpine, 26 CloudNativePG, 999 Debian).")
	fs.Int64Var(&helperRedisUID, "helper-redis-uid", 0, "Optional non-root UID/GID override for ephemeral Redis pods (0 = default 999).")

	// Production JSON logging by default (M11); developers can pass --zap-devel=true locally.
	opts := zap.Options{Development: false}
	opts.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	nodeSel, err := poddefaults.ParseNodeSelector(helperNodeSelector)
	if err != nil {
		setupLog.Error(err, "invalid --helper-node-selector")
		return err
	}
	tolerations, err := poddefaults.ParseTolerationsJSON(helperTolerationsJSON)
	if err != nil {
		setupLog.Error(err, "invalid --helper-tolerations")
		return err
	}
	defaultsCfg := &poddefaults.Config{
		ImagePullSecrets: poddefaults.ParsePullSecrets(helperPullSecrets),
		NodeSelector:     nodeSel,
		Tolerations:      tolerations,
		PostgresImage:    postgresImage,
		RedisImage:       redisImage,
		TunnelImage:      tunnelImage,
	}
	if helperPostgresUID > 0 {
		defaultsCfg.PostgresUID = &helperPostgresUID
	}
	if helperRedisUID > 0 {
		defaultsCfg.RedisUID = &helperRedisUID
	}

	policyCfg := &controller.PolicyConfig{
		AllowedImageRegistries:  controller.ParseCSVList(allowedImageRegistries),
		RequireImageAllowlist:   requireImageAllowlist,
		AllowedServices:         controller.ParseCSVList(allowedServices),
		DeniedServices:          controller.ParseCSVList(deniedServices),
		AllowCrossNamespace:     allowCrossNamespace,
		BlockCallerSecretRefs:   blockCallerSecretRefs,
		MaxPreviewsPerNamespace: maxPreviewsPerNamespace,
		AllowDevMode:            &allowDevMode,
		BlockDevSyncMode:        blockDevSyncMode,
		BlockDevFileExport:      blockDevFileExport,
		RedactDevEnvKeys:        controller.ParseCSVList(redactDevEnvKeys),
	}
	if len(policyCfg.AllowedImageRegistries) == 0 && !policyCfg.RequireImageAllowlist {
		setupLog.Info("WARNING: --allowed-image-registries is empty and --require-image-allowlist=false; set --allowed-image-registries, --require-image-allowlist=true, or a KladosClusterPolicy before running in shared clusters (S1)")
	}

	// Restrict the Pod informer cache to Klados-managed pods only so cluster-wide mode never caches
	// every Pod in the cluster in RAM.
	cacheOpts := cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Label: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/managed-by": "klados"}),
			},
		},
	}
	if watchNamespace != "" {
		cacheOpts.DefaultNamespaces = map[string]cache.Config{
			watchNamespace: {},
		}
	}
	mgrOpts := ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOpts,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "klados.klados.io",
	}
	for _, fn := range optFns {
		if fn != nil {
			fn(&mgrOpts)
		}
	}

	cfg, err := getConfig()
	if err != nil {
		return fmt.Errorf("load kubernetes config: %w", err)
	}

	mgr, err := ctrl.NewManager(cfg, mgrOpts)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		return err
	}

	reconciler := &controller.PreviewEnvironmentReconciler{
		Client:         mgr.GetClient(),
		Scheme:         mgr.GetScheme(),
		Recorder:       mgr.GetEventRecorderFor("klados-controller"),
		RedisAllocator: redis.NewAllocator(),
		Policy:         policyCfg,
		PodDefaults:    defaultsCfg,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "PreviewEnvironment")
		return err
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		return err
	}

	setupLog.Info("starting klados manager", "version", version.Version, "commit", version.Commit, "date", version.Date, "leaderElection", enableLeaderElection, "watchNamespace", watchNamespace)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		return err
	}
	return nil
}

func main() {
	if err := run(ctrl.SetupSignalHandler(), os.Args[1:], ctrl.GetConfig); err != nil {
		os.Exit(1)
	}
}
