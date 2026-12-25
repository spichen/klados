package main

import (
	"flag"
	"os"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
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

func main() {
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
		maxPreviewsPerNamespace int
		helperPullSecrets       string
		helperNodeSelector      string
		helperTolerationsJSON   string
		postgresImage           string
		redisImage              string
	)

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for controller manager.")
	flag.StringVar(&watchNamespace, "watch-namespace", "", "Optional single namespace to watch (defaults to all namespaces).")

	// Security & quota policy flags (S1, S2, W9).
	flag.StringVar(&allowedImageRegistries, "allowed-image-registries", "", "Comma-separated image registry prefixes allowed for preview workloads, DB/Redis helpers, and hooks (empty = allow all unless --require-image-allowlist or KladosPolicy sets one).")
	flag.BoolVar(&requireImageAllowlist, "require-image-allowlist", false, "Fail closed and reject PreviewEnvironments unless allowed image registries are configured via --allowed-image-registries, KladosClusterPolicy, or KladosPolicy (S1).")
	flag.StringVar(&allowedServices, "allowed-services", "", "Comma-separated allowlist of service names (or ns/service) permitted to be cloned (empty = allow all).")
	flag.StringVar(&deniedServices, "denied-services", "", "Comma-separated denylist of service names (or ns/service) that must never be cloned.")
	flag.BoolVar(&allowCrossNamespace, "allow-cross-namespace", false, "Allow spec.baseNamespace to differ from PreviewEnvironment metadata.namespace.")
	flag.IntVar(&maxPreviewsPerNamespace, "max-previews-per-namespace", 0, "Maximum concurrent active PreviewEnvironments per namespace (0 = unlimited).")

	// Helper pod defaults for tainted nodes and air-gapped registries (M9, M13).
	flag.StringVar(&helperPullSecrets, "helper-image-pull-secrets", "", "Comma-separated imagePullSecret names applied to helper pods (SQL jobs, ephemeral Redis, hooks).")
	flag.StringVar(&helperNodeSelector, "helper-node-selector", "", "Comma-separated key=value nodeSelector pairs applied to helper pods.")
	flag.StringVar(&helperTolerationsJSON, "helper-tolerations", "", "JSON array of Kubernetes Toleration objects applied to helper pods.")
	flag.StringVar(&postgresImage, "postgres-image", "", "Default container image for Postgres SQL helper jobs (overrides KLADOS_POSTGRES_IMAGE).")
	flag.StringVar(&redisImage, "redis-image", "", "Default container image for ephemeral Redis pods (overrides KLADOS_REDIS_IMAGE).")

	// Production JSON logging by default (M11); developers can pass --zap-devel=true locally.
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	nodeSel, err := poddefaults.ParseNodeSelector(helperNodeSelector)
	if err != nil {
		setupLog.Error(err, "invalid --helper-node-selector")
		os.Exit(1)
	}
	tolerations, err := poddefaults.ParseTolerationsJSON(helperTolerationsJSON)
	if err != nil {
		setupLog.Error(err, "invalid --helper-tolerations")
		os.Exit(1)
	}
	defaultsCfg := &poddefaults.Config{
		ImagePullSecrets: poddefaults.ParsePullSecrets(helperPullSecrets),
		NodeSelector:     nodeSel,
		Tolerations:      tolerations,
		PostgresImage:    postgresImage,
		RedisImage:       redisImage,
	}

	policyCfg := &controller.PolicyConfig{
		AllowedImageRegistries:  controller.ParseCSVList(allowedImageRegistries),
		RequireImageAllowlist:   requireImageAllowlist,
		AllowedServices:         controller.ParseCSVList(allowedServices),
		DeniedServices:          controller.ParseCSVList(deniedServices),
		AllowCrossNamespace:     allowCrossNamespace,
		MaxPreviewsPerNamespace: maxPreviewsPerNamespace,
	}
	if len(policyCfg.AllowedImageRegistries) == 0 && !policyCfg.RequireImageAllowlist {
		setupLog.Info("WARNING: --allowed-image-registries is empty and --require-image-allowlist=false; set --allowed-image-registries, --require-image-allowlist=true, or a KladosClusterPolicy before running in shared clusters (S1)")
	}

	mgrOpts := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "klados.klados.io",
	}
	if watchNamespace != "" {
		mgrOpts.Cache = cache.Options{
			DefaultNamespaces: map[string]cache.Config{
				watchNamespace: {},
			},
		}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), mgrOpts)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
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
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting klados manager", "version", version.Version, "commit", version.Commit, "date", version.Date, "leaderElection", enableLeaderElection, "watchNamespace", watchNamespace)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
