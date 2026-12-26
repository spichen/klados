package cli

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/controller"
	"github.com/spichen/klados/internal/proxy"
	"github.com/spichen/klados/internal/tunnel"
)

type devServicePlan struct {
	LogicalName string
	Config      *DevServiceConfig
	Override    previewv1alpha1.ServiceOverride
	PortMap     map[int32]int32
	WorkDir     string
	Command     []string
	EnvFile     string
	SyncIgnores []string
}

func newDevCmd(gf *globalFlags) *cobra.Command {
	var (
		configPath     string
		serviceNames   []string
		runAll         bool
		modeFlag       string
		portFlags      []string
		forwardFlags   []string
		swapFlags      []string
		dirFlag        string
		envFileFlag    string
		syncImage      string
		syncWorkDir    string
		syncCachePVC   string
		syncIgnores    []string
		debugPorts     []int32
		proxyEnv       bool
		noMountFiles   bool
		replacePreview bool
		downOnExit     bool
		skipInit       bool
		reloadGrace    time.Duration
		waitTimeout    time.Duration
		routingMode    string
		proxyDomain    string
		baseDomain     string
		httpRouteRef   string
		useBaggage     bool
		rewriteSvcURLs bool
		pgCluster      string
		pgMode         string
		pgCopyMode     string
		noPG           bool
		redisMode      string
		noRedis        bool
		ttl            string
		idleSleep      string
	)

	cmd := &cobra.Command{
		Use:   "dev <preview-name> [-- <command> [args...]]",
		Short: "Run local hot-reload services against an isolated Klados preview environment",
		Long: `Starts or attaches to a Klados PreviewEnvironment for zero-build local hot-reload development.

Supports mixed-workload monorepos via klados.yaml (--services api,web,worker or --all),
ad-hoc single-service sessions (-s api --port 8080:3000 -- pnpm dev), IDE attach-only mode
(--env-file .env.klados), and both "tunnel" (native laptop execution) and "sync" (in-cluster
hot-reload file sync) modes.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			previewName := args[0]
			var cliCommand []string
			if dashIdx := cmd.ArgsLenAtDash(); dashIdx >= 0 && dashIdx < len(args) {
				cliCommand = args[dashIdx:]
			} else if len(args) > 1 {
				cliCommand = args[1:]
			}

			// 1. Load optional klados.yaml (explicit --config or auto-discovered from cwd).
			var devCfg *DevConfig
			if configPath != "" {
				var err error
				devCfg, err = LoadDevConfig(configPath)
				if err != nil {
					return err
				}
			} else if wd, err := os.Getwd(); err == nil {
				if found := FindDevConfigFile(wd); found != "" {
					loaded, loadErr := LoadDevConfig(found)
					if loadErr != nil {
						return loadErr
					}
					devCfg = loaded
				}
			}

			// Resolve namespace: explicit -n flag wins over klados.yaml, which wins over default.
			ns := gf.namespace
			if !cmd.Flags().Changed("namespace") && devCfg != nil && devCfg.Namespace != "" {
				ns = devCfg.Namespace
			}
			baseNS := ns
			if devCfg != nil && devCfg.BaseNamespace != "" {
				baseNS = devCfg.BaseNamespace
			}

			// 2. Build the list of dev services to run/attach in this session.
			plans, err := buildDevServicePlans(devPlanInputs{
				devCfg:       devCfg,
				serviceNames: serviceNames,
				runAll:       runAll,
				modeFlag:     modeFlag,
				portFlags:    portFlags,
				forwardFlags: forwardFlags,
				dirFlag:      dirFlag,
				envFileFlag:  envFileFlag,
				cliCommand:   cliCommand,
				syncImage:    syncImage,
				syncWorkDir:  syncWorkDir,
				syncCachePVC: syncCachePVC,
				syncIgnores:  syncIgnores,
				debugPorts:   debugPorts,
				skipInit:     skipInit,
				httpRouteRef: httpRouteRef,
			})
			if err != nil {
				return err
			}

			// Parse any extra in-cluster --swap services to run alongside local dev services.
			extraSwaps := make([]previewv1alpha1.ServiceOverride, 0, len(swapFlags))
			for _, raw := range swapFlags {
				ov, parseErr := parseSwapSpec(raw)
				if parseErr != nil {
					return parseErr
				}
				extraSwaps = append(extraSwaps, ov)
			}

			// 3. Build desired PreviewEnvironmentSpec and merge/upsert into the cluster.
			restCfg, err := loadRESTConfig(gf.kubeconfig)
			if err != nil {
				return fmt.Errorf("load kubeconfig: %w", err)
			}
			c, cs, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			desiredSpec := buildDevPreviewSpec(devSpecInputs{
				baseNS:         baseNS,
				devCfg:         devCfg,
				plans:          plans,
				extraSwaps:     extraSwaps,
				routingMode:    routingMode,
				proxyDomain:    proxyDomain,
				baseDomain:     baseDomain,
				httpRouteRef:   httpRouteRef,
				useBaggage:     useBaggage,
				rewriteSvcURLs: rewriteSvcURLs,
				pgCluster:      pgCluster,
				pgMode:         pgMode,
				pgCopyMode:     pgCopyMode,
				noPG:           noPG,
				redisMode:      redisMode,
				noRedis:        noRedis,
				ttl:            ttl,
				idleSleep:      idleSleep,
			})

			key := types.NamespacedName{Namespace: ns, Name: previewName}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Provisioning dev preview %s/%s (%d dev service(s))...\n", ns, previewName, len(plans))

			cr, err := upsertDevPreview(ctx, c, key, desiredSpec, replacePreview, waitTimeout)
			if err != nil {
				return err
			}

			readyCR, err := waitForReady(ctx, c, key, cr.Generation, waitTimeout, 2*time.Second)
			if err != nil {
				if readyCR != nil {
					_ = printSummary(out, summarizePreview(readyCR), false)
				}
				return err
			}

			// 4. Read the per-preview dev auth token from Secret/prev-<name>-dev-auth.
			token, err := readDevAuthToken(ctx, cs, readyCR.Spec.BaseNamespace, readyCR.DevAuthSecretName())
			if err != nil {
				return err
			}

			// Print top-level preview routing & DB info.
			printDevBanner(out, readyCR)

			// 5. Start idle-sleep keepalive heartbeat if idleSleepAfter is configured.
			go runDevActivityHeartbeat(ctx, c, key)

			// 6. Launch tunnel/sync sessions for every requested dev service concurrently.
			err = runDevSessions(ctx, out, devSessionRunOpts{
				restCfg:      restCfg,
				clientset:    cs,
				preview:      readyCR,
				plans:        plans,
				token:        token,
				reloadGrace:  reloadGrace,
				proxyEnv:     proxyEnv,
				noMountFiles: noMountFiles,
			})

			if downOnExit {
				fmt.Fprintf(out, "\nTearing down preview %s/%s (--down)...\n", ns, previewName)
				delCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				_ = c.Delete(delCtx, &previewv1alpha1.PreviewEnvironment{
					ObjectMeta: metav1.ObjectMeta{Name: previewName, Namespace: ns},
				})
			} else {
				fmt.Fprintf(out, "\nDetached from %s/%s (preview kept warm for fast re-attach; run `klados down %s -n %s` to delete).\n",
					ns, previewName, previewName, ns)
			}
			return err
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "f", "", "Path to klados.yaml (auto-discovered from current/parent directory when omitted)")
	cmd.Flags().StringSliceVarP(&serviceNames, "service", "s", nil, "Service name(s) to run locally (repeatable or comma-separated; matches klados.yaml or K8s workload)")
	cmd.Flags().StringSliceVar(&serviceNames, "services", nil, "Alias for --service (comma-separated list of services)")
	cmd.Flags().BoolVar(&runAll, "all", false, "Run all services declared in klados.yaml")
	cmd.Flags().StringVar(&modeFlag, "mode", "", "Override dev mode: tunnel (local process) or sync (in-cluster file sync)")
	cmd.Flags().StringSliceVarP(&portFlags, "port", "p", nil, "Port mapping remote:local or port (e.g. 8080:3000) for single-service dev mode")
	cmd.Flags().StringSliceVar(&forwardFlags, "forward", nil, "Extra cluster TCP forward [localPort:]host:remotePort (repeatable)")
	cmd.Flags().StringSliceVar(&swapFlags, "swap", nil, "Additional in-cluster service swap(s) alongside dev services (same syntax as klados up --swap)")
	cmd.Flags().StringVar(&dirFlag, "dir", "", "Working directory for local dev command or sync root")
	cmd.Flags().StringVar(&envFileFlag, "env-file", "", "Write rewritten preview environment variables to a local .env file (ideal for IDE debuggers)")
	cmd.Flags().StringVar(&syncImage, "sync-image", "", "Dev container image override when --mode=sync")
	cmd.Flags().StringVar(&syncWorkDir, "sync-workdir", "", "Container workspace directory when --mode=sync (default /workspace)")
	cmd.Flags().StringVar(&syncCachePVC, "sync-cache-pvc", "", "Optional ephemeral PVC size for sync workspace cache (e.g. 5Gi)")
	cmd.Flags().StringSliceVar(&syncIgnores, "sync-ignore", nil, "Additional ignore glob patterns for sync mode")
	cmd.Flags().Int32SliceVar(&debugPorts, "debug-port", nil, "Container debugger port(s) to forward to localhost in sync mode (e.g. 9229, 2345)")
	cmd.Flags().BoolVar(&proxyEnv, "proxy-env", false, "Inject HTTP_PROXY/HTTPS_PROXY/ALL_PROXY pointing to the local cluster-aware proxy")
	cmd.Flags().BoolVar(&noMountFiles, "no-mount-files", false, "Skip materializing mounted ConfigMap files from the preview pod")
	cmd.Flags().BoolVar(&replacePreview, "replace", false, "Replace spec.services instead of merging into an existing PreviewEnvironment")
	cmd.Flags().BoolVar(&downOnExit, "down", false, "Delete the PreviewEnvironment when klados dev exits")
	cmd.Flags().BoolVar(&skipInit, "skip-init", false, "Skip baseline initContainers (such as migrations) on dev workloads")
	cmd.Flags().DurationVar(&reloadGrace, "reload-grace", 3*time.Second, "Retry window for local port connection-refused during hot-reload restarts")
	cmd.Flags().DurationVar(&waitTimeout, "timeout", 5*time.Minute, "Maximum time to wait for PreviewEnvironment readiness")
	cmd.Flags().StringVar(&routingMode, "routing-mode", "", "Routing mode override: header, subdomain, both, or proxy")
	cmd.Flags().StringVar(&proxyDomain, "proxy-domain", "", "Wildcard domain served by klados-proxy in proxy mode")
	cmd.Flags().StringVar(&baseDomain, "base-domain", "", "Base domain for subdomain routing")
	cmd.Flags().StringVar(&httpRouteRef, "http-route", "", "Baseline Gateway API HTTPRoute name")
	cmd.Flags().BoolVar(&useBaggage, "baggage", false, "Use W3C baggage header matching")
	cmd.Flags().BoolVar(&rewriteSvcURLs, "rewrite-service-urls", false, "Rewrite service URLs in preview pods (mesh-free east-west routing)")
	cmd.Flags().StringVar(&pgCluster, "pg-cluster", "", "Source CloudNativePG Cluster name")
	cmd.Flags().StringVar(&pgMode, "pg-mode", "", "Postgres isolation mode (ephemeral-schema, pg18-reflink, snapshot-clone, shared)")
	cmd.Flags().StringVar(&pgCopyMode, "pg-copy-mode", "", "Postgres ephemeral-schema copy mode (empty, schema, data)")
	cmd.Flags().BoolVar(&noPG, "no-postgres", false, "Disable Postgres provisioning")
	cmd.Flags().StringVar(&redisMode, "redis-mode", "", "Redis isolation mode (ephemeral or logical-db)")
	cmd.Flags().BoolVar(&noRedis, "no-redis", false, "Disable Redis provisioning")
	cmd.Flags().StringVar(&ttl, "ttl", "", "Preview TTL duration (e.g. 24h)")
	cmd.Flags().StringVar(&idleSleep, "idle-sleep-after", "", "Idle sleep duration (e.g. 30m)")

	return cmd
}

type devPlanInputs struct {
	devCfg       *DevConfig
	serviceNames []string
	runAll       bool
	modeFlag     string
	portFlags    []string
	forwardFlags []string
	dirFlag      string
	envFileFlag  string
	cliCommand   []string
	syncImage    string
	syncWorkDir  string
	syncCachePVC string
	syncIgnores  []string
	debugPorts   []int32
	skipInit     bool
	httpRouteRef string
}

func buildDevServicePlans(in devPlanInputs) ([]devServicePlan, error) {
	names := make([]string, 0, len(in.serviceNames))
	seen := map[string]struct{}{}
	for _, raw := range in.serviceNames {
		for _, part := range strings.Split(raw, ",") {
			n := strings.TrimSpace(part)
			if n == "" {
				continue
			}
			if _, ok := seen[n]; !ok {
				seen[n] = struct{}{}
				names = append(names, n)
			}
		}
	}
	if len(names) == 0 && in.runAll && in.devCfg != nil {
		names = in.devCfg.ServiceNames()
	}
	if len(names) == 0 && in.devCfg != nil && len(in.devCfg.Services) == 1 {
		names = in.devCfg.ServiceNames()
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("specify at least one service with --service <name> (or --all with klados.yaml)")
	}
	if len(names) > 1 && len(in.cliCommand) > 0 {
		return nil, fmt.Errorf("inline command after `--` can only be used with a single --service (for multiple services, configure commands in klados.yaml)")
	}
	if len(names) > 1 && len(in.portFlags) > 0 {
		return nil, fmt.Errorf("--port can only be used with a single --service (for multiple services, configure ports in klados.yaml)")
	}

	var parsedPorts []DevPortMapping
	for _, raw := range in.portFlags {
		pm, err := parsePortMapping(raw)
		if err != nil {
			return nil, err
		}
		parsedPorts = append(parsedPorts, pm)
	}
	var parsedForwards []previewv1alpha1.DevForwardSpec
	for _, raw := range in.forwardFlags {
		fw, err := parseForwardFlag(raw)
		if err != nil {
			return nil, err
		}
		parsedForwards = append(parsedForwards, fw)
	}

	plans := make([]devServicePlan, 0, len(names))
	for _, name := range names {
		var sc *DevServiceConfig
		if in.devCfg != nil && in.devCfg.Services[name] != nil {
			cp := *in.devCfg.Services[name]
			if cp.Sync != nil {
				scp := *cp.Sync
				cp.Sync = &scp
			}
			sc = &cp
		} else {
			sc = &DevServiceConfig{
				TargetService: name,
				Mode:          string(previewv1alpha1.DevModeTunnel),
			}
		}

		if in.modeFlag != "" {
			sc.Mode = in.modeFlag
		}
		if sc.Mode == "" {
			sc.Mode = string(previewv1alpha1.DevModeTunnel)
		}
		if sc.Mode != string(previewv1alpha1.DevModeTunnel) && sc.Mode != string(previewv1alpha1.DevModeSync) {
			return nil, fmt.Errorf("invalid --mode %q (expected tunnel or sync)", sc.Mode)
		}
		if in.skipInit {
			sc.SkipInitContainers = true
		}
		if in.httpRouteRef != "" && sc.HTTPRouteRef == "" {
			sc.HTTPRouteRef = in.httpRouteRef
		}
		if len(parsedPorts) > 0 {
			sc.Ports = parsedPorts
		}
		if len(parsedForwards) > 0 {
			sc.Forwards = append(sc.Forwards, parsedForwards...)
		}
		if sc.Mode == string(previewv1alpha1.DevModeSync) {
			if sc.Sync == nil {
				sc.Sync = &DevSyncConfig{}
			}
			if in.syncImage != "" {
				sc.Sync.Image = in.syncImage
			}
			if in.syncWorkDir != "" {
				sc.Sync.WorkDir = in.syncWorkDir
			}
			if in.syncCachePVC != "" {
				sc.Sync.CachePVCSize = in.syncCachePVC
			}
			if len(in.debugPorts) > 0 {
				sc.Sync.DebugPorts = append(sc.Sync.DebugPorts, in.debugPorts...)
			}
			if len(in.syncIgnores) > 0 {
				sc.Sync.Ignore = append(sc.Sync.Ignore, in.syncIgnores...)
			}
		}

		workDir := in.devCfg.ResolveDir(sc)
		if in.dirFlag != "" {
			absDir, err := filepath.Abs(in.dirFlag)
			if err != nil {
				return nil, err
			}
			workDir = absDir
		}
		cmdArgs := sc.Command
		if len(in.cliCommand) > 0 {
			cmdArgs = in.cliCommand
		}
		envFile := sc.EnvFile
		if in.envFileFlag != "" && len(names) == 1 {
			envFile = in.envFileFlag
		}
		if envFile != "" && !filepath.IsAbs(envFile) && in.devCfg != nil && in.devCfg.RootDir() != "" {
			envFile = filepath.Join(in.devCfg.RootDir(), envFile)
		}

		portMap := make(map[int32]int32, len(sc.Ports))
		for _, pm := range sc.Ports {
			if pm.Remote > 0 && pm.Local > 0 {
				portMap[pm.Remote] = pm.Local
			}
		}
		var ignores []string
		if sc.Sync != nil {
			ignores = append(ignores, sc.Sync.Ignore...)
		}

		plans = append(plans, devServicePlan{
			LogicalName: name,
			Config:      sc,
			Override:    sc.ToServiceOverride(),
			PortMap:     portMap,
			WorkDir:     workDir,
			Command:     cmdArgs,
			EnvFile:     envFile,
			SyncIgnores: ignores,
		})
	}
	return plans, nil
}

type devSpecInputs struct {
	baseNS         string
	devCfg         *DevConfig
	plans          []devServicePlan
	extraSwaps     []previewv1alpha1.ServiceOverride
	routingMode    string
	proxyDomain    string
	baseDomain     string
	httpRouteRef   string
	useBaggage     bool
	rewriteSvcURLs bool
	pgCluster      string
	pgMode         string
	pgCopyMode     string
	noPG           bool
	redisMode      string
	noRedis        bool
	ttl            string
	idleSleep      string
}

func buildDevPreviewSpec(in devSpecInputs) previewv1alpha1.PreviewEnvironmentSpec {
	svcs := make([]previewv1alpha1.ServiceOverride, 0, len(in.plans)+len(in.extraSwaps))
	for _, p := range in.plans {
		svcs = append(svcs, p.Override)
	}
	svcs = append(svcs, in.extraSwaps...)

	spec := previewv1alpha1.PreviewEnvironmentSpec{
		BaseNamespace: in.baseNS,
		Services:      svcs,
	}

	if in.devCfg != nil {
		if in.devCfg.TTL != "" {
			spec.TTL = in.devCfg.TTL
		}
		if in.devCfg.IdleSleepAfter != "" {
			spec.IdleSleepAfter = in.devCfg.IdleSleepAfter
		}
		if r := in.devCfg.Routing; r != nil {
			spec.Routing = &previewv1alpha1.RoutingSpec{
				Mode:               previewv1alpha1.RoutingMode(r.Mode),
				ProxyBaseDomain:    r.ProxyDomain,
				BaseDomain:         r.BaseDomain,
				HTTPRouteRef:       r.HTTPRouteRef,
				UseBaggage:         r.Baggage,
				BaggageKey:         r.BaggageKey,
				RandomHeaderValue:  r.RandomHeader,
				RewriteServiceURLs: r.RewriteServiceURLs,
				UnifiedSubdomain:   r.UnifiedSubdomain,
			}
		}
		if pg := in.devCfg.Postgres; pg != nil {
			spec.Postgres = &previewv1alpha1.PostgresSpec{
				Enabled:          pg.Enabled,
				ClusterRef:       pg.Cluster,
				Mode:             previewv1alpha1.PostgresMode(pg.Mode),
				CopyMode:         previewv1alpha1.PostgresCopyMode(pg.CopyMode),
				TemplateDatabase: pg.TemplateDB,
				EnvVarName:       pg.EnvVar,
			}
		}
		if rd := in.devCfg.Redis; rd != nil {
			spec.Redis = &previewv1alpha1.RedisSpec{
				Enabled:     rd.Enabled,
				Mode:        previewv1alpha1.RedisMode(rd.Mode),
				ServiceRef:  rd.Service,
				Port:        rd.Port,
				EnvVarName:  rd.EnvVar,
				EnvVarNames: append([]string(nil), rd.ExtraEnvVars...),
			}
		}
	}

	if in.ttl != "" {
		spec.TTL = in.ttl
	}
	if in.idleSleep != "" {
		spec.IdleSleepAfter = in.idleSleep
	}
	if in.routingMode != "" || in.proxyDomain != "" || in.baseDomain != "" || in.httpRouteRef != "" || in.useBaggage || in.rewriteSvcURLs {
		if spec.Routing == nil {
			spec.Routing = &previewv1alpha1.RoutingSpec{}
		}
		if in.routingMode != "" {
			spec.Routing.Mode = previewv1alpha1.RoutingMode(in.routingMode)
		}
		if in.proxyDomain != "" {
			spec.Routing.ProxyBaseDomain = in.proxyDomain
		}
		if in.baseDomain != "" {
			spec.Routing.BaseDomain = in.baseDomain
		}
		if in.httpRouteRef != "" {
			spec.Routing.HTTPRouteRef = in.httpRouteRef
		}
		if in.useBaggage {
			spec.Routing.UseBaggage = true
		}
		if in.rewriteSvcURLs {
			spec.Routing.RewriteServiceURLs = true
		}
	}
	if in.noPG {
		f := false
		spec.Postgres = &previewv1alpha1.PostgresSpec{Enabled: &f}
	} else if in.pgCluster != "" || in.pgMode != "" || in.pgCopyMode != "" {
		if spec.Postgres == nil {
			spec.Postgres = &previewv1alpha1.PostgresSpec{}
		}
		if in.pgCluster != "" {
			spec.Postgres.ClusterRef = in.pgCluster
		}
		if in.pgMode != "" {
			spec.Postgres.Mode = previewv1alpha1.PostgresMode(in.pgMode)
		}
		if in.pgCopyMode != "" {
			spec.Postgres.CopyMode = previewv1alpha1.PostgresCopyMode(in.pgCopyMode)
		}
	}
	if in.noRedis {
		f := false
		spec.Redis = &previewv1alpha1.RedisSpec{Enabled: &f}
	} else if in.redisMode != "" {
		if spec.Redis == nil {
			spec.Redis = &previewv1alpha1.RedisSpec{}
		}
		spec.Redis.Mode = previewv1alpha1.RedisMode(in.redisMode)
	}

	return spec
}

// upsertDevPreview creates or updates a PreviewEnvironment. When replace is false and the preview
// already exists, newly requested dev services are merged into existing.Spec.Services so multiple
// terminals / IDEs can attach independent services to the same preview without clobbering each other.
func upsertDevPreview(
	ctx context.Context,
	c client.Client,
	key types.NamespacedName,
	desired previewv1alpha1.PreviewEnvironmentSpec,
	replace bool,
	waitTimeout time.Duration,
) (*previewv1alpha1.PreviewEnvironment, error) {
	if replace {
		return upsertPreview(ctx, c, key, desired, waitTimeout, 2*time.Second)
	}

	existing := &previewv1alpha1.PreviewEnvironment{}
	err := c.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) || (err == nil && !existing.DeletionTimestamp.IsZero()) {
		return upsertPreview(ctx, c, key, desired, waitTimeout, 2*time.Second)
	}
	if err != nil {
		return nil, err
	}

	var updated *previewv1alpha1.PreviewEnvironment
	if updErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if getErr := c.Get(ctx, key, latest); getErr != nil {
			return getErr
		}
		mergedSvcs := mergeDevServices(latest.EffectiveServices(), desired.Services)
		latest.Spec.TargetService = ""
		latest.Spec.Image = ""
		latest.Spec.Services = mergedSvcs
		if desired.Routing != nil && latest.Spec.Routing == nil {
			latest.Spec.Routing = desired.Routing
		}
		if desired.Postgres != nil && latest.Spec.Postgres == nil {
			latest.Spec.Postgres = desired.Postgres
		}
		if desired.Redis != nil && latest.Spec.Redis == nil {
			latest.Spec.Redis = desired.Redis
		}
		if desired.TTL != "" {
			latest.Spec.TTL = desired.TTL
		}
		if desired.IdleSleepAfter != "" {
			latest.Spec.IdleSleepAfter = desired.IdleSleepAfter
		}
		if err := c.Update(ctx, latest); err != nil {
			return err
		}
		updated = latest
		return nil
	}); updErr != nil {
		return nil, fmt.Errorf("merge dev services into PreviewEnvironment: %w", updErr)
	}
	return updated, nil
}

func mergeDevServices(existing, incoming []previewv1alpha1.ServiceOverride) []previewv1alpha1.ServiceOverride {
	byKey := make(map[string]int, len(existing))
	out := make([]previewv1alpha1.ServiceOverride, 0, len(existing)+len(incoming))
	for _, s := range existing {
		byKey[s.TargetService] = len(out)
		out = append(out, *s.DeepCopy())
	}
	for _, s := range incoming {
		if idx, ok := byKey[s.TargetService]; ok {
			out[idx] = *s.DeepCopy()
		} else {
			byKey[s.TargetService] = len(out)
			out = append(out, *s.DeepCopy())
		}
	}
	return out
}

func readDevAuthToken(ctx context.Context, cs kubernetes.Interface, namespace, secretName string) (string, error) {
	sec, err := cs.CoreV1().Secrets(namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read dev auth secret %s/%s: %w", namespace, secretName, err)
	}
	tok := strings.TrimSpace(string(sec.Data[controller.DevAuthSecretTokenKey]))
	if tok == "" {
		return "", fmt.Errorf("dev auth secret %s/%s has empty %q key", namespace, secretName, controller.DevAuthSecretTokenKey)
	}
	return tok, nil
}

func findRunningPreviewPod(ctx context.Context, cs kubernetes.Interface, namespace, previewName, targetService string) (string, error) {
	sel := fmt.Sprintf("klados.io/environment=%s,klados.io/service=%s", previewName, targetService)
	pods, err := cs.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return "", fmt.Errorf("list pods for %s: %w", targetService, err)
	}
	if len(pods.Items) == 0 {
		return "", fmt.Errorf("no pods found for preview %s service %s (selector %s)", previewName, targetService, sel)
	}
	sortPodsNewestFirst(pods.Items)
	return pods.Items[0].Name, nil
}

func printDevBanner(w io.Writer, p *previewv1alpha1.PreviewEnvironment) {
	s := summarizePreview(p)
	fmt.Fprintf(w, "\n=== Klados Dev Preview Ready: %s/%s ===\n", p.Namespace, p.Name)
	if s.PreviewURL != "" {
		fmt.Fprintf(w, "  Preview URL:    %s\n", s.PreviewURL)
	}
	if s.RoutingHeader != "" {
		fmt.Fprintf(w, "  Routing Header: %s\n", s.RoutingHeader)
	}
	if s.PostgresDatabase != "" {
		fmt.Fprintf(w, "  Postgres DB:    %s (%s)\n", s.PostgresDatabase, s.PostgresCopyMethod)
	}
	if s.RedisService != "" {
		fmt.Fprintf(w, "  Redis:          %s\n", s.RedisService)
	}
	fmt.Fprintln(w)
}

func runDevActivityHeartbeat(ctx context.Context, c client.Client, key types.NamespacedName) {
	ticker := time.NewTicker(2 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			touchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
				cur := &previewv1alpha1.PreviewEnvironment{}
				if err := c.Get(touchCtx, key, cur); err != nil {
					return err
				}
				if cur.Annotations == nil {
					cur.Annotations = map[string]string{}
				}
				cur.Annotations[proxy.AnnotationLastActiveAt] = time.Now().UTC().Format(time.RFC3339)
				return c.Update(touchCtx, cur)
			})
			cancel()
		}
	}
}

type devSessionRunOpts struct {
	restCfg      *rest.Config
	clientset    kubernetes.Interface
	preview      *previewv1alpha1.PreviewEnvironment
	plans        []devServicePlan
	token        string
	reloadGrace  time.Duration
	proxyEnv     bool
	noMountFiles bool
}

func runDevSessions(ctx context.Context, out io.Writer, opts devSessionRunOpts) error {
	var outMu sync.Mutex
	logLine := func(svc, format string, args ...any) {
		outMu.Lock()
		defer outMu.Unlock()
		fmt.Fprintf(out, "[%s] %s\n", svc, fmt.Sprintf(format, args...))
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	// Build a lookup from status services for profile-expanded targetService names.
	statusByTarget := make(map[string]previewv1alpha1.ServiceStatus, len(opts.preview.Status.Services))
	for _, st := range opts.preview.Status.Services {
		statusByTarget[st.TargetService] = st
	}

	for _, plan := range opts.plans {
		p := plan
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := runSingleDevService(ctx, opts, p, statusByTarget[p.Override.TargetService], logLine)
			if err != nil && ctx.Err() == nil {
				logLine(p.LogicalName, "session error: %v", err)
				recordErr(err)
			}
		}()
	}

	wg.Wait()
	return firstErr
}

func runSingleDevService(
	ctx context.Context,
	opts devSessionRunOpts,
	plan devServicePlan,
	status previewv1alpha1.ServiceStatus,
	logLine func(svc, format string, args ...any),
) error {
	ns := opts.preview.Spec.BaseNamespace
	targetSvc := plan.Override.TargetService
	mode := plan.Override.Dev.EffectiveMode()

	dialControl := func(dialCtx context.Context) (net.Conn, error) {
		podName, err := findRunningPreviewPod(dialCtx, opts.clientset, ns, opts.preview.Name, targetSvc)
		if err != nil {
			return nil, err
		}
		return dialPodPort(dialCtx, opts.restCfg, ns, podName, tunnel.DefaultControlPort)
	}

	// If single-port local mapping was provided without knowing remote port, map the first status port automatically.
	portMap := make(map[int32]int32, len(plan.PortMap))
	for k, v := range plan.PortMap {
		portMap[k] = v
	}

	sessMgr := tunnel.NewSessionManager(dialControl, tunnel.ClientConfig{
		Token:       opts.token,
		ClientID:    fmt.Sprintf("klados-dev-%s", plan.LogicalName),
		PortMap:     portMap,
		ReloadGrace: opts.reloadGrace,
		Logger: func(format string, args ...any) {
			logLine(plan.LogicalName, format, args...)
		},
	})
	defer sessMgr.Close()

	cl, err := sessMgr.ConnectInitial(ctx)
	if err != nil {
		return fmt.Errorf("connect tunnel for %s: %w", plan.LogicalName, err)
	}
	info := cl.Info()

	// Forwarder persists across tunnel reconnects so local apps keep their bound 127.0.0.1:<port>s.
	fwd := tunnel.NewForwarder(sessMgr.DialEgress)
	defer fwd.Close()

	if mode == previewv1alpha1.DevModeSync {
		// In-cluster hot-reload sync mode: watch local dir, forward debug ports, stream app container logs.
		go sessMgr.MaintainReconnect(ctx, func(reconnected *tunnel.Client) {
			logLine(plan.LogicalName, "re-syncing workspace after reconnect...")
		})

		if plan.Override.Dev.Sync != nil {
			for _, dp := range plan.Override.Dev.Sync.DebugPorts {
				if dp <= 0 {
					continue
				}
				lp, fwdErr := fwd.Ensure(ctx, "127.0.0.1", dp, dp, "debug")
				if fwdErr != nil {
					logLine(plan.LogicalName, "warning: debug port %d forward failed: %v", dp, fwdErr)
				} else {
					logLine(plan.LogicalName, "debug port forwarded: 127.0.0.1:%d -> pod:%d", lp, dp)
				}
			}
		}

		watcher, err := tunnel.NewSyncWatcher(tunnel.SyncWatcherConfig{
			RootDir:        plan.WorkDir,
			IgnorePatterns: plan.SyncIgnores,
			Logger: func(format string, args ...any) {
				logLine(plan.LogicalName, format, args...)
			},
		})
		if err != nil {
			return err
		}

		// Stream remote app container logs concurrently.
		go streamSyncPodLogs(ctx, opts.clientset, ns, opts.preview.Name, targetSvc, plan.Override.ContainerName, func(line string) {
			logLine(plan.LogicalName, "%s", line)
		})

		logLine(plan.LogicalName, "sync mode active: %s -> pod:%s", plan.WorkDir, plan.Override.Dev.Sync.EffectiveWorkDir())
		return watcher.Watch(ctx, sessMgr.Current)
	}

	// Tunnel mode: fetch resolved pod env, rewrite cluster URLs -> local forwarders, materialize mounts, launch local process.
	go sessMgr.MaintainReconnect(ctx, nil)

	envCtx, envCancel := context.WithTimeout(ctx, 15*time.Second)
	rawEnv, mountFiles, err := cl.GetEnv(envCtx)
	envCancel()
	if err != nil {
		return fmt.Errorf("fetch preview env for %s: %w", plan.LogicalName, err)
	}

	rewrittenEnv, err := tunnel.RewriteEnv(ctx, rawEnv, fwd, tunnel.RewriteEnvOptions{
		BaseNamespace:    ns,
		ExplicitForwards: plan.Override.Dev.Forwards,
	})
	if err != nil {
		return fmt.Errorf("rewrite preview env for %s: %w", plan.LogicalName, err)
	}

	// Materialize allowed ConfigMap/file mounts into a private per-session dir (cleaned up on exit).
	if !opts.noMountFiles && len(mountFiles) > 0 {
		sessionMountDir := filepath.Join(os.TempDir(), fmt.Sprintf("klados-dev-%s-%s-%s", ns, opts.preview.Name, plan.LogicalName))
		defer os.RemoveAll(sessionMountDir)
		matCtx, matCancel := context.WithTimeout(ctx, 15*time.Second)
		mat, matErr := tunnel.MaterializeMountFiles(matCtx, cl, mountFiles, sessionMountDir, rewrittenEnv)
		matCancel()
		if matErr != nil {
			logLine(plan.LogicalName, "warning: mount file materialization: %v", matErr)
		} else if len(mat) > 0 {
			logLine(plan.LogicalName, "materialized %d mounted config file(s) under %s", len(mat), sessionMountDir)
		}
	}

	// Start local HTTP/SOCKS5 proxy for any un-rewritten *.svc.cluster.local hosts.
	lp := tunnel.NewLocalProxy(sessMgr.DialEgress, ns)
	proxyAddr, proxyErr := lp.Start(ctx, "127.0.0.1:0")
	if proxyErr == nil {
		defer lp.Close()
		rewrittenEnv["KLADOS_PROXY_ADDR"] = proxyAddr
		if opts.proxyEnv {
			for k, v := range tunnel.ProxyEnvVars(proxyAddr) {
				rewrittenEnv[k] = v
			}
		}
	}

	// Apply local extraEnv overrides from klados.yaml last.
	if plan.Config != nil {
		for k, v := range plan.Config.ExtraEnv {
			rewrittenEnv[k] = v
		}
	}

	// Log active ingress port mappings and outbound DB/Redis/service forwards.
	ports := info.Ports
	if len(ports) == 0 {
		ports = status.DevPorts
	}
	for _, rp := range ports {
		localP := rp
		if mapped, ok := portMap[rp]; ok && mapped > 0 {
			localP = mapped
		}
		logLine(plan.LogicalName, "ingress: cluster:%d -> 127.0.0.1:%d", rp, localP)
	}
	for _, fe := range fwd.Entries() {
		src := ""
		if len(fe.Sources) > 0 {
			src = " (" + strings.Join(fe.Sources, ", ") + ")"
		}
		logLine(plan.LogicalName, "egress:  127.0.0.1:%d -> %s:%d%s", fe.LocalPort, fe.RemoteHost, fe.RemotePort, src)
	}
	if proxyAddr != "" {
		logLine(plan.LogicalName, "proxy:   http://%s (HTTP CONNECT + SOCKS5 for *.svc)", proxyAddr)
	}

	if plan.EnvFile != "" {
		if err := writeDotEnvFile(plan.EnvFile, rewrittenEnv); err != nil {
			return fmt.Errorf("write env file %s: %w", plan.EnvFile, err)
		}
		logLine(plan.LogicalName, "wrote preview env to %s", plan.EnvFile)
	}

	// Attach-only mode (for IDE debuggers): stay connected until Ctrl+C.
	if len(plan.Command) == 0 {
		logLine(plan.LogicalName, "tunnel ready (attach-only mode; start your local server/IDE debugger now; Ctrl+C to detach)")
		<-ctx.Done()
		return nil
	}

	return runLocalDevProcess(ctx, plan, rewrittenEnv, logLine)
}

func runLocalDevProcess(
	ctx context.Context,
	plan devServicePlan,
	previewEnv map[string]string,
	logLine func(svc, format string, args ...any),
) error {
	logLine(plan.LogicalName, "starting: %s (dir=%s)", strings.Join(plan.Command, " "), plan.WorkDir)
	child := exec.Command(plan.Command[0], plan.Command[1:]...)
	child.Dir = plan.WorkDir
	child.Env = mergeHostAndPreviewEnv(os.Environ(), previewEnv)
	// Put child in its own process group so Ctrl+C kills grandchild watchers (pnpm/tsx/nodemon/go run).
	setChildProcessGroup(child)

	stdout, err := child.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := child.StderrPipe()
	if err != nil {
		return err
	}
	if err := child.Start(); err != nil {
		return fmt.Errorf("start %q: %w", plan.Command[0], err)
	}

	var pipeWG sync.WaitGroup
	streamPipe := func(r io.Reader) {
		defer pipeWG.Done()
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			logLine(plan.LogicalName, "%s", sc.Text())
		}
	}
	pipeWG.Add(2)
	go streamPipe(stdout)
	go streamPipe(stderr)

	waitCh := make(chan error, 1)
	go func() {
		pipeWG.Wait()
		waitCh <- child.Wait()
	}()

	select {
	case err := <-waitCh:
		if ctx.Err() != nil {
			return nil
		}
		return err
	case <-ctx.Done():
		terminateChildProcess(child, waitCh)
		return nil
	}
}

func mergeHostAndPreviewEnv(hostEnv []string, previewEnv map[string]string) []string {
	merged := make(map[string]string, len(hostEnv)+len(previewEnv))
	for _, kv := range hostEnv {
		if k, v, ok := strings.Cut(kv, "="); ok && k != "" {
			merged[k] = v
		}
	}
	// Preserve host runtime essentials (PATH, HOME, USER, SHELL, GOPATH, NVM_DIR, etc.) while
	// overriding app config, DB/Redis credentials, and preview env vars from the cluster pod.
	preserveHost := map[string]struct{}{
		"PATH": {}, "HOME": {}, "USER": {}, "LOGNAME": {}, "SHELL": {}, "TERM": {},
		"PWD": {}, "TMPDIR": {}, "LANG": {}, "LC_ALL": {}, "HOSTNAME": {},
		"GOPATH": {}, "GOROOT": {}, "GOMODCACHE": {}, "CARGO_HOME": {}, "RUSTUP_HOME": {},
		"NVM_DIR": {}, "VOLTA_HOME": {}, "PNPM_HOME": {}, "VIRTUAL_ENV": {},
	}
	for k, v := range previewEnv {
		if _, keepHost := preserveHost[k]; keepHost {
			continue
		}
		merged[k] = v
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

func writeDotEnvFile(path string, env map[string]string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("# Generated by klados dev — do not commit\n")
	for _, k := range keys {
		v := env[k]
		if strings.ContainsAny(v, " \t\n\"'$`\\") {
			b.WriteString(k + "=" + strconv.Quote(v) + "\n")
		} else {
			b.WriteString(k + "=" + v + "\n")
		}
	}
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func streamSyncPodLogs(
	ctx context.Context,
	cs kubernetes.Interface,
	namespace, previewName, targetService, containerName string,
	onLine func(string),
) {
	for ctx.Err() == nil {
		podName, err := findRunningPreviewPod(ctx, cs, namespace, previewName, targetService)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		tail := int64(50)
		req := cs.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
			Container: containerName,
			Follow:    true,
			TailLines: &tail,
		})
		stream, err := req.Stream(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		sc := bufio.NewScanner(stream)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			onLine(sc.Text())
		}
		_ = stream.Close()
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
