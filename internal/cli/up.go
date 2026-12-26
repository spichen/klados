package cli

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/manifestdiff"
)

// parseSwapSpec parses a --swap flag value of the form:
//
//	<targetService>[=<image>][,route=<httpRouteRef>][,mesh[=true|false]][,container=<containerName>][,subdomain=<prefix>][,kind=Deployment|StatefulSet][,svc=<serviceName>][,profile=<profileName>]
//
// When =<image> is omitted, the cloned workload inherits its baseline container image.
// An explicit trailing "=" with an empty image (e.g. "api=") is rejected to catch unset CI variables.
func parseSwapSpec(raw string) (previewv1alpha1.ServiceOverride, error) {
	parts := strings.Split(raw, ",")
	if len(parts) == 0 || strings.TrimSpace(parts[0]) == "" {
		return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap %q (expected <service>[=<image>][,route=<name>][,mesh])", raw)
	}
	var svcName, image string
	if strings.Contains(parts[0], "=") {
		first := strings.SplitN(parts[0], "=", 2)
		svcName = strings.TrimSpace(first[0])
		image = strings.TrimSpace(first[1])
		if svcName == "" || image == "" {
			return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap %q: service and image must be non-empty", raw)
		}
	} else {
		svcName = strings.TrimSpace(parts[0])
		if svcName == "" {
			return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap %q: service must be non-empty", raw)
		}
	}

	out := previewv1alpha1.ServiceOverride{
		TargetService: svcName,
		Image:         image,
	}
	for _, opt := range parts[1:] {
		opt = strings.TrimSpace(opt)
		if opt == "" {
			continue
		}
		if opt == "mesh" {
			out.MeshRouting = true
			continue
		}
		kv := strings.SplitN(opt, "=", 2)
		if len(kv) != 2 {
			return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap option %q (expected key=value or mesh)", opt)
		}
		k, v := strings.TrimSpace(kv[0]), strings.TrimSpace(kv[1])
		switch k {
		case "route":
			out.HTTPRouteRef = v
		case "mesh":
			switch strings.ToLower(v) {
			case "true", "1", "yes":
				out.MeshRouting = true
			case "false", "0", "no":
				out.MeshRouting = false
			default:
				return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap mesh value %q (expected true or false)", v)
			}
		case "container":
			out.ContainerName = v
		case "subdomain":
			out.SubdomainPrefix = v
		case "kind":
			switch strings.ToLower(v) {
			case "deployment":
				out.WorkloadKind = previewv1alpha1.WorkloadKindDeployment
			case "statefulset":
				out.WorkloadKind = previewv1alpha1.WorkloadKindStatefulSet
			default:
				return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap kind %q (expected Deployment or StatefulSet)", v)
			}
		case "svc", "service":
			out.ServiceName = v
		case "profile":
			out.ProfileRef = v
		default:
			return previewv1alpha1.ServiceOverride{}, fmt.Errorf("unknown --swap option %q (supported: route, mesh, container, subdomain, kind, svc, profile)", k)
		}
	}
	return out, nil
}

// upsertPreview creates or updates a PreviewEnvironment. If the existing object is currently
// terminating (DeletionTimestamp set), it waits until deletion completes and then creates a fresh one (L8).
func upsertPreview(
	ctx context.Context,
	c client.Client,
	key types.NamespacedName,
	spec previewv1alpha1.PreviewEnvironmentSpec,
	waitTimeout time.Duration,
	pollInterval time.Duration,
) (*previewv1alpha1.PreviewEnvironment, error) {
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}

	existing := &previewv1alpha1.PreviewEnvironment{}
	err := c.Get(ctx, key, existing)
	if err == nil && !existing.DeletionTimestamp.IsZero() {
		// Wait for the dying object to disappear before recreating (L8).
		delCtx, cancel := context.WithTimeout(ctx, waitTimeout)
		defer cancel()
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		for {
			check := &previewv1alpha1.PreviewEnvironment{}
			getErr := c.Get(delCtx, key, check)
			if apierrors.IsNotFound(getErr) {
				err = getErr
				break
			}
			if getErr != nil {
				return nil, getErr
			}
			select {
			case <-delCtx.Done():
				return nil, fmt.Errorf("timed out waiting for terminating PreviewEnvironment %s/%s to finish deleting", key.Namespace, key.Name)
			case <-ticker.C:
			}
		}
	}

	if apierrors.IsNotFound(err) {
		cr := &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      key.Name,
				Namespace: key.Namespace,
			},
			Spec: spec,
		}
		if createErr := c.Create(ctx, cr); createErr != nil {
			return nil, fmt.Errorf("create PreviewEnvironment: %w", createErr)
		}
		return cr, nil
	} else if err != nil {
		return nil, err
	}

	var updated *previewv1alpha1.PreviewEnvironment
	if updateErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if getErr := c.Get(ctx, key, latest); getErr != nil {
			return getErr
		}
		latest.Spec = spec
		if err := c.Update(ctx, latest); err != nil {
			return err
		}
		updated = latest
		return nil
	}); updateErr != nil {
		return nil, fmt.Errorf("update PreviewEnvironment: %w", updateErr)
	}
	return updated, nil
}

// waitForReady polls until the controller has observed expectedGen (L2) and reached Ready or Failed.
func waitForReady(
	ctx context.Context,
	c client.Client,
	key types.NamespacedName,
	expectedGen int64,
	timeout time.Duration,
	pollInterval time.Duration,
) (*previewv1alpha1.PreviewEnvironment, error) {
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var latest *previewv1alpha1.PreviewEnvironment
	for {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if getErr := c.Get(waitCtx, key, cur); getErr != nil {
			return latest, getErr
		}
		latest = cur

		// Only evaluate Ready/Failed once status reflects the current spec generation (L2).
		observedCurrent := expectedGen == 0 || cur.Status.ObservedGeneration >= expectedGen
		if observedCurrent {
			if cur.Status.Phase == previewv1alpha1.PhaseReady {
				return cur, nil
			}
			if cur.Status.Phase == previewv1alpha1.PhaseFailed {
				return cur, fmt.Errorf("PreviewEnvironment %s/%s entered Failed phase", key.Namespace, key.Name)
			}
		}

		select {
		case <-waitCtx.Done():
			return latest, fmt.Errorf("timed out waiting for PreviewEnvironment %s/%s to become Ready (last phase: %s, observedGeneration: %d, expectedGeneration: %d)",
				key.Namespace, key.Name, latest.Status.Phase, latest.Status.ObservedGeneration, expectedGen)
		case <-ticker.C:
		}
	}
}

func newUpCmd(gf *globalFlags) *cobra.Command {
	var (
		baseNamespace      string
		targetService      string
		image              string
		containerName      string
		swaps              []string
		routingMode        string
		headerName         string
		headerValue        string
		useBaggage         bool
		baggageKey         string
		randomHeader       bool
		baseDomain         string
		proxyBaseDomain    string
		httpRouteRef       string
		unifiedSubdomain   bool
		subdomainPrefix    string
		rewriteServiceURLs bool
		pgCluster          string
		pgMode             string
		pgCopyMode         string
		pgImage            string
		pgSnapshot         string
		pgAutoSnapshot     bool
		pgTemplateDB       string
		pgEnvVar           string
		noPG               bool
		redisMode          string
		redisImage         string
		redisService       string
		redisPort          int32
		redisMaxDB         int32
		redisEnvVar        string
		redisExtraEnvs     []string
		noRedis            bool
		ttl                string
		idleSleepAfter     string
		envOverrides       []string
		unsetEnvs          []string
		mf                 manifestFlags
		wait               bool
		timeout            time.Duration
	)

	cmd := &cobra.Command{
		Use:   "up <name>",
		Short: "Create or update a PreviewEnvironment (single or multi-service) and optionally wait until Ready",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if baseNamespace == "" {
				baseNamespace = gf.namespace
			}

			var services []previewv1alpha1.ServiceOverride
			for _, raw := range swaps {
				svc, err := parseSwapSpec(raw)
				if err != nil {
					return err
				}
				services = append(services, svc)
			}

			if err := mf.validate(); err != nil {
				return err
			}

			if len(services) == 0 && targetService == "" && !mf.enabled() {
				return fmt.Errorf("provide --swap <service>[=<image>] (repeatable), --service <name>, or --manifests/--helm-chart")
			}
			if len(services) == 0 && cmd.Flags().Changed("image") && strings.TrimSpace(image) == "" {
				return fmt.Errorf("--image cannot be empty when explicitly specified (omit --image to inherit baseline image)")
			}

			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}

			var diffRes *manifestdiff.DiffResult
			if mf.enabled() {
				diffRes, err = mf.computeManifestDiff(cmd.Context(), cmd.InOrStdin(), baseNamespace, c)
				if err != nil {
					return err
				}
				if err := mf.handleDiffWarningsAndPolicy(cmd.ErrOrStderr(), diffRes); err != nil {
					return err
				}
			}

			var overrides []previewv1alpha1.EnvVarOverride
			for _, kv := range envOverrides {
				parts := strings.SplitN(kv, "=", 2)
				if len(parts) != 2 {
					return fmt.Errorf("invalid --env %q (expected KEY=VALUE)", kv)
				}
				overrides = append(overrides, previewv1alpha1.EnvVarOverride{
					Name:  parts[0],
					Value: parts[1],
				})
			}
			for _, key := range unsetEnvs {
				if key != "" {
					overrides = append(overrides, previewv1alpha1.EnvVarOverride{
						Name:   key,
						Remove: true,
					})
				}
			}

			spec := previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace:  baseNamespace,
				TTL:            ttl,
				IdleSleepAfter: idleSleepAfter,
				EnvOverrides:   overrides,
			}
			if len(services) > 0 {
				spec.Services = services
			} else {
				spec.TargetService = targetService
				spec.Image = image
				spec.ContainerName = containerName
			}

			if httpRouteRef != "" || baseDomain != "" || proxyBaseDomain != "" || headerName != "" || headerValue != "" || useBaggage || cmd.Flags().Changed("routing-mode") || cmd.Flags().Changed("random-header") || cmd.Flags().Changed("baggage-key") || subdomainPrefix != "" || rewriteServiceURLs || unifiedSubdomain || len(services) > 0 {
				rs := &previewv1alpha1.RoutingSpec{
					Mode:               previewv1alpha1.RoutingMode(routingMode),
					HeaderName:         headerName,
					HeaderValue:        headerValue,
					UseBaggage:         useBaggage,
					BaggageKey:         baggageKey,
					BaseDomain:         baseDomain,
					ProxyBaseDomain:    proxyBaseDomain,
					HTTPRouteRef:       httpRouteRef,
					SubdomainPrefix:    subdomainPrefix,
					RewriteServiceURLs: rewriteServiceURLs,
				}
				if cmd.Flags().Changed("random-header") {
					rh := randomHeader
					rs.RandomHeaderValue = &rh
				}
				if cmd.Flags().Changed("unified-subdomain") {
					u := unifiedSubdomain
					rs.UnifiedSubdomain = &u
				}
				spec.Routing = rs
			}

			if !noPG && (pgCluster != "" || previewv1alpha1.PostgresMode(pgMode) == previewv1alpha1.PostgresModeEphemeralSchema) {
				enabled := true
				spec.Postgres = &previewv1alpha1.PostgresSpec{
					Enabled:            &enabled,
					Mode:               previewv1alpha1.PostgresMode(pgMode),
					CopyMode:           previewv1alpha1.PostgresCopyMode(pgCopyMode),
					Image:              pgImage,
					ClusterRef:         pgCluster,
					SourceSnapshotRef:  pgSnapshot,
					AutoLatestSnapshot: pgAutoSnapshot,
					TemplateDatabase:   pgTemplateDB,
					EnvVarName:         pgEnvVar,
				}
			} else if noPG {
				disabled := false
				spec.Postgres = &previewv1alpha1.PostgresSpec{Enabled: &disabled}
			}

			if !noRedis && (previewv1alpha1.RedisMode(redisMode) == previewv1alpha1.RedisModeEphemeral || redisService != "") {
				enabled := true
				spec.Redis = &previewv1alpha1.RedisSpec{
					Enabled:     &enabled,
					Mode:        previewv1alpha1.RedisMode(redisMode),
					Image:       redisImage,
					ServiceRef:  redisService,
					Port:        redisPort,
					MaxDbIndex:  redisMaxDB,
					EnvVarName:  redisEnvVar,
					EnvVarNames: redisExtraEnvs,
				}
			} else if noRedis {
				disabled := false
				spec.Redis = &previewv1alpha1.RedisSpec{Enabled: &disabled}
			}

			if diffRes != nil {
				manifestdiff.ApplyDiffToSpec(&spec, diffRes)
			}
			if len(spec.Services) == 0 && spec.TargetService == "" {
				return fmt.Errorf("no changed workloads found in manifest diff and no --swap/--service provided")
			}

			ctx := cmd.Context()
			key := types.NamespacedName{Namespace: gf.namespace, Name: name}
			existing, err := upsertPreview(ctx, c, key, spec, timeout, 2*time.Second)
			if err != nil {
				return err
			}

			if wait {
				latest, waitErr := waitForReady(ctx, c, key, existing.Generation, timeout, 2*time.Second)
				if latest != nil {
					existing = latest
				}
				if waitErr != nil {
					_ = printSummary(cmd.OutOrStdout(), summarizePreview(existing), gf.asJSON)
					return waitErr
				}
			}

			return printSummary(cmd.OutOrStdout(), summarizePreview(existing), gf.asJSON)
		},
	}

	cmd.Flags().StringVar(&baseNamespace, "base-namespace", "", "Namespace of baseline staging workloads (defaults to --namespace)")
	cmd.Flags().StringVarP(&targetService, "service", "s", "", "Target baseline Deployment/StatefulSet name (single-service shorthand)")
	cmd.Flags().StringVarP(&image, "image", "i", "", "Optional container image tag or digest (single-service shorthand; inherits baseline image when omitted)")
	cmd.Flags().StringVar(&containerName, "container", "", "Optional container name in multi-container pods")
	cmd.Flags().StringArrayVar(&swaps, "swap", nil, "Swap or clone a service: <service>[=<image>][,route=<httpRoute>][,mesh[=true|false]][,container=<name>][,subdomain=<prefix>][,kind=StatefulSet][,svc=<serviceName>][,profile=<name>] (repeatable; omit =<image> to inherit baseline image)")
	cmd.Flags().StringVar(&routingMode, "routing-mode", "both", "Routing mode: header, subdomain, both, or proxy")
	cmd.Flags().StringVar(&headerName, "header-name", "x-preview-id", "Routing HTTP header name")
	cmd.Flags().StringVar(&headerValue, "header-value", "", "Routing HTTP header value (defaults to preview name)")
	cmd.Flags().BoolVar(&useBaggage, "baggage", false, "Use W3C baggage header routing (baggage: klados-preview=<token>) for OTel/Cilium GAMMA multi-hop propagation")
	cmd.Flags().StringVar(&baggageKey, "baggage-key", "klados-preview", "W3C baggage key when --baggage is enabled")
	cmd.Flags().BoolVar(&randomHeader, "random-header", true, "Generate a random unguessable routing header token when --header-value is empty (default true; pass --random-header=false to use preview name)")
	cmd.Flags().StringVar(&baseDomain, "base-domain", "", "Base domain for subdomain routing (e.g. staging.example.com)")
	cmd.Flags().StringVar(&proxyBaseDomain, "proxy-domain", "", "Wildcard domain served by klados-proxy in proxy routing mode (e.g. preview.staging.example.com)")
	cmd.Flags().BoolVar(&unifiedSubdomain, "unified-subdomain", false, "Route all swapped services under one preview hostname preserving baseline paths")
	cmd.Flags().StringVar(&subdomainPrefix, "subdomain-prefix", "", "Hostname prefix for unified/proxy subdomain routing (defaults to preview name)")
	cmd.Flags().BoolVar(&rewriteServiceURLs, "rewrite-service-urls", false, "Rewrite plain env vars referencing swapped baseline services to preview Services")
	cmd.Flags().StringVar(&httpRouteRef, "http-route", "", "Existing Gateway API HTTPRoute name to clone rules from (single-service shorthand)")
	cmd.Flags().StringVar(&pgCluster, "pg-cluster", "", "CloudNativePG Cluster name for Postgres branching")
	cmd.Flags().StringVar(&pgMode, "pg-mode", "pg18-reflink", "Postgres mode: pg18-reflink, snapshot-clone, ephemeral-schema, or shared")
	cmd.Flags().StringVar(&pgCopyMode, "pg-copy-mode", "", "Copy mode for ephemeral-schema Postgres: empty, schema, or data")
	cmd.Flags().StringVar(&pgImage, "pg-image", "", "Container image for ephemeral-schema Postgres pod (default: postgres:18-alpine)")
	cmd.Flags().StringVar(&pgSnapshot, "pg-snapshot", "", "Optional pre-existing VolumeSnapshot name for snapshot-clone mode")
	cmd.Flags().BoolVar(&pgAutoSnapshot, "pg-auto-snapshot", false, "Auto-select latest ready CNPG VolumeSnapshot in snapshot-clone mode")
	cmd.Flags().StringVar(&pgTemplateDB, "pg-template-db", "staging", "Template database name for pg18-reflink / ephemeral-schema mode")
	cmd.Flags().StringVar(&pgEnvVar, "pg-env", "DATABASE_URL", "Env var name for Postgres connection URL")
	cmd.Flags().BoolVar(&noPG, "no-pg", false, "Disable Postgres provisioning")
	cmd.Flags().StringVar(&redisMode, "redis-mode", "", "Redis mode: ephemeral (dedicated pod, recommended) or logical-db (shared Redis lease)")
	cmd.Flags().StringVar(&redisImage, "redis-image", "", "Container image for ephemeral Redis pods (default: redis:7-alpine)")
	cmd.Flags().StringVar(&redisService, "redis-service", "", "Standalone Redis Service name (logical-db mode)")
	cmd.Flags().Int32Var(&redisPort, "redis-port", 6379, "Redis service port")
	cmd.Flags().Int32Var(&redisMaxDB, "redis-max-db", 63, "Highest Redis logical DB index to lease")
	cmd.Flags().StringVar(&redisEnvVar, "redis-env", "REDIS_URL", "Primary env var name for Redis connection URL")
	cmd.Flags().StringArrayVar(&redisExtraEnvs, "redis-env-extra", nil, "Additional env var names to receive the Redis URL (repeatable)")
	cmd.Flags().BoolVar(&noRedis, "no-redis", false, "Disable Redis allocation")
	cmd.Flags().StringVar(&ttl, "ttl", "24h", "TTL duration before automatic cleanup (e.g. 2h, 24h)")
	cmd.Flags().StringVar(&idleSleepAfter, "idle-sleep-after", "", "Idle duration before scaling preview workloads to 0 replicas (e.g. 30m)")
	cmd.Flags().StringArrayVar(&envOverrides, "env", nil, "Additional environment variable override (KEY=VALUE, repeatable)")
	cmd.Flags().StringArrayVar(&unsetEnvs, "unset-env", nil, "Remove an environment variable from preview pods (repeatable)")
	mf.addFlags(cmd)
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until PreviewEnvironment reaches Ready phase for the new generation")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "Maximum duration to wait when --wait is set")

	return cmd
}
