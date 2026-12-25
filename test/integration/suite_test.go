//go:build integration

package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/controller"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/redis"
)

var (
	testEnv    *envtest.Environment
	testCfg    *rest.Config
	testScheme = runtime.NewScheme()
	k8sClient  client.Client
	reconciler *controller.PreviewEnvironmentReconciler

	nsCounter atomic.Uint64
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(testScheme))
	utilruntime.Must(corev1.AddToScheme(testScheme))
	utilruntime.Must(appsv1.AddToScheme(testScheme))
	utilruntime.Must(batchv1.AddToScheme(testScheme))
	utilruntime.Must(coordinationv1.AddToScheme(testScheme))
	utilruntime.Must(networkingv1.AddToScheme(testScheme))
	utilruntime.Must(admissionv1.AddToScheme(testScheme))
	utilruntime.Must(gatewayv1.Install(testScheme))
	utilruntime.Must(previewv1alpha1.AddToScheme(testScheme))
}

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	assetsDir := resolveEnvtestAssets()
	if assetsDir != "" {
		_ = os.Setenv("KUBEBUILDER_ASSETS", assetsDir)
	}

	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd"),
			filepath.Join("testdata", "crds"),
		},
		ErrorIfCRDPathMissing: true,
	}

	var err error
	testCfg, err = testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start envtest (set KUBEBUILDER_ASSETS or install via setup-envtest): %v\n", err)
		os.Exit(1)
	}
	// Avoid client-go's low default QPS=5/Burst=10 rate limiter throttling rapid envtest reconciles.
	testCfg.QPS = 100
	testCfg.Burst = 200

	k8sClient, err = client.New(testCfg, client.Options{Scheme: testScheme})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create direct k8s client: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{
		Scheme:                 testScheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         false,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create controller manager: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}

	nodeSel, err := poddefaults.ParseNodeSelector("workload=preview,tier=ephemeral")
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse node selector: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}
	tols, err := poddefaults.ParseTolerationsJSON(`[{"key":"ephemeral","operator":"Equal","value":"true","effect":"NoSchedule"}]`)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse tolerations: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}
	defaultsCfg := &poddefaults.Config{
		ImagePullSecrets: poddefaults.ParsePullSecrets("ghcr-pull-secret, internal-reg"),
		NodeSelector:     nodeSel,
		Tolerations:      tols,
		PostgresImage:    "postgres:18-alpine",
		RedisImage:       "redis:7-alpine",
	}

	reconciler = &controller.PreviewEnvironmentReconciler{
		Client:         mgr.GetClient(),
		Scheme:         mgr.GetScheme(),
		Recorder:       mgr.GetEventRecorderFor("klados-integration-controller"),
		RedisAllocator: redis.NewAllocator(),
		Policy: &controller.PolicyConfig{
			DeniedServices: controller.ParseCSVList("kube-system/coredns"),
		},
		PodDefaults: defaultsCfg,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		fmt.Fprintf(os.Stderr, "failed to setup reconciler with manager: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}

	mgrCtx, cancelMgr := context.WithCancel(context.Background())
	mgrDone := make(chan error, 1)
	go func() {
		mgrDone <- mgr.Start(mgrCtx)
	}()

	// Wait for manager informer cache to sync before running tests.
	syncCtx, cancelSync := context.WithTimeout(context.Background(), 20*time.Second)
	if !mgr.GetCache().WaitForCacheSync(syncCtx) {
		cancelSync()
		cancelMgr()
		_ = testEnv.Stop()
		fmt.Fprintf(os.Stderr, "manager cache did not sync in time\n")
		os.Exit(1)
	}
	cancelSync()

	code := m.Run()

	cancelMgr()
	select {
	case <-mgrDone:
	case <-time.After(10 * time.Second):
	}
	if err := testEnv.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "warning: stopping envtest: %v\n", err)
	}
	os.Exit(code)
}

func resolveEnvtestAssets() string {
	if existing := os.Getenv("KUBEBUILDER_ASSETS"); existing != "" {
		return existing
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	candidates := []string{
		filepath.Join(home, "Library", "Application Support", "io.kubebuilder.envtest", "k8s"),
		filepath.Join(home, ".local", "share", "kubebuilder-envtest", "k8s"),
		"/usr/local/kubebuilder/bin",
	}
	for _, root := range candidates {
		if hasEnvtestBinaries(root) {
			return root
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		var dirs []string
		for _, e := range entries {
			if e.IsDir() {
				p := filepath.Join(root, e.Name())
				if hasEnvtestBinaries(p) {
					dirs = append(dirs, p)
				}
			}
		}
		if len(dirs) > 0 {
			sort.Strings(dirs)
			return dirs[len(dirs)-1]
		}
	}
	return ""
}

func hasEnvtestBinaries(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, "kube-apiserver")); err != nil {
		return false
	}
	if _, err := os.Stat(filepath.Join(dir, "etcd")); err != nil {
		return false
	}
	return true
}

func createTestNamespace(t *testing.T, prefix string) string {
	t.Helper()
	name := fmt.Sprintf("%s-%d", prefix, nsCounter.Add(1))
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		t.Fatalf("create namespace %s: %v", name, err)
	}
	return name
}

func eventually(t *testing.T, timeout time.Duration, check func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		lastErr = check()
		if lastErr == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s: %v", timeout, lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func markDeploymentReady(t *testing.T, ns, name string, replicas int32) {
	t.Helper()
	eventually(t, 15*time.Second, func() error {
		d := &appsv1.Deployment{}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, d); err != nil {
			return err
		}
		d.Status.Replicas = replicas
		d.Status.UpdatedReplicas = replicas
		d.Status.ReadyReplicas = replicas
		d.Status.AvailableReplicas = replicas
		d.Status.ObservedGeneration = d.Generation
		return k8sClient.Status().Update(context.Background(), d)
	})
}

func writeEnvtestKubeconfig(t *testing.T) string {
	t.Helper()
	kubeCfg := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"envtest": {
				Server:                   testCfg.Host,
				CertificateAuthorityData: testCfg.CAData,
			},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"envtest-user": {
				ClientCertificateData: testCfg.CertData,
				ClientKeyData:         testCfg.KeyData,
				Token:                 testCfg.BearerToken,
			},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"envtest": {
				Cluster:  "envtest",
				AuthInfo: "envtest-user",
			},
		},
		CurrentContext: "envtest",
	}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(kubeCfg, path); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return path
}
