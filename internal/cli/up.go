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

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

// parseSwapSpec parses a --swap flag value of the form:
//
//	<targetService>=<image>[,route=<httpRouteRef>][,mesh[=true|false]][,container=<containerName>][,subdomain=<prefix>]
func parseSwapSpec(raw string) (previewv1alpha1.ServiceOverride, error) {
	parts := strings.Split(raw, ",")
	if len(parts) == 0 || !strings.Contains(parts[0], "=") {
		return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap %q (expected <service>=<image>[,route=<name>][,mesh])", raw)
	}
	first := strings.SplitN(parts[0], "=", 2)
	svcName := strings.TrimSpace(first[0])
	image := strings.TrimSpace(first[1])
	if svcName == "" || image == "" {
		return previewv1alpha1.ServiceOverride{}, fmt.Errorf("invalid --swap %q: service and image must be non-empty", raw)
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
		default:
			return previewv1alpha1.ServiceOverride{}, fmt.Errorf("unknown --swap option %q (supported: route, mesh, container, subdomain)", k)
		}
	}
	return out, nil
}

func newUpCmd(gf *globalFlags) *cobra.Command {
	var (
		baseNamespace string
		targetService string
		image         string
		containerName string
		swaps         []string
		routingMode   string
		headerName    string
		headerValue   string
		baseDomain    string
		httpRouteRef  string
		pgCluster      string
		pgMode         string
		pgSnapshot     string
		pgAutoSnapshot bool
		pgTemplateDB   string
		pgEnvVar       string
		noPG           bool
		redisMode      string
		redisImage     string
		redisService   string
		redisPort      int32
		redisMaxDB     int32
		redisEnvVar    string
		noRedis        bool
		ttl           string
		envOverrides  []string
		wait          bool
		timeout       time.Duration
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

			if len(services) == 0 && (targetService == "" || image == "") {
				return fmt.Errorf("provide either --swap <service>=<image> (repeatable) or both --service and --image")
			}

			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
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

			spec := previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace: baseNamespace,
				TTL:           ttl,
				EnvOverrides:  overrides,
			}
			if len(services) > 0 {
				spec.Services = services
			} else {
				spec.TargetService = targetService
				spec.Image = image
				spec.ContainerName = containerName
			}

			if httpRouteRef != "" || baseDomain != "" || headerName != "" || headerValue != "" || len(services) > 0 {
				spec.Routing = &previewv1alpha1.RoutingSpec{
					Mode:         previewv1alpha1.RoutingMode(routingMode),
					HeaderName:   headerName,
					HeaderValue:  headerValue,
					BaseDomain:   baseDomain,
					HTTPRouteRef: httpRouteRef,
				}
			}

			if !noPG && pgCluster != "" {
				enabled := true
				spec.Postgres = &previewv1alpha1.PostgresSpec{
					Enabled:            &enabled,
					Mode:               previewv1alpha1.PostgresMode(pgMode),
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
					Enabled:    &enabled,
					Mode:       previewv1alpha1.RedisMode(redisMode),
					Image:      redisImage,
					ServiceRef: redisService,
					Port:       redisPort,
					MaxDbIndex: redisMaxDB,
					EnvVarName: redisEnvVar,
				}
			} else if noRedis {
				disabled := false
				spec.Redis = &previewv1alpha1.RedisSpec{Enabled: &disabled}
			}

			ctx := cmd.Context()
			key := types.NamespacedName{Namespace: gf.namespace, Name: name}
			existing := &previewv1alpha1.PreviewEnvironment{}
			err = c.Get(ctx, key, existing)
			if apierrors.IsNotFound(err) {
				cr := &previewv1alpha1.PreviewEnvironment{
					ObjectMeta: metav1.ObjectMeta{
						Name:      name,
						Namespace: gf.namespace,
					},
					Spec: spec,
				}
				if createErr := c.Create(ctx, cr); createErr != nil {
					return fmt.Errorf("create PreviewEnvironment: %w", createErr)
				}
				existing = cr
			} else if err != nil {
				return err
			} else {
				existing.Spec = spec
				if updateErr := c.Update(ctx, existing); updateErr != nil {
					return fmt.Errorf("update PreviewEnvironment: %w", updateErr)
				}
			}

			if wait {
				waitCtx, cancel := context.WithTimeout(ctx, timeout)
				defer cancel()
				ticker := time.NewTicker(2 * time.Second)
				defer ticker.Stop()

				for {
					latest := &previewv1alpha1.PreviewEnvironment{}
					if getErr := c.Get(waitCtx, key, latest); getErr != nil {
						return getErr
					}
					existing = latest
					if latest.Status.Phase == previewv1alpha1.PhaseReady {
						break
					}
					if latest.Status.Phase == previewv1alpha1.PhaseFailed {
						_ = printSummary(cmd.OutOrStdout(), summarizePreview(latest), gf.asJSON)
						return fmt.Errorf("PreviewEnvironment %s/%s entered Failed phase", gf.namespace, name)
					}
					select {
					case <-waitCtx.Done():
						_ = printSummary(cmd.OutOrStdout(), summarizePreview(existing), gf.asJSON)
						return fmt.Errorf("timed out waiting for PreviewEnvironment %s/%s to become Ready (last phase: %s)", gf.namespace, name, existing.Status.Phase)
					case <-ticker.C:
					}
				}
			}

			return printSummary(cmd.OutOrStdout(), summarizePreview(existing), gf.asJSON)
		},
	}

	cmd.Flags().StringVar(&baseNamespace, "base-namespace", "", "Namespace of baseline staging workloads (defaults to --namespace)")
	cmd.Flags().StringVarP(&targetService, "service", "s", "", "Target baseline Deployment/Service name (single-service shorthand)")
	cmd.Flags().StringVarP(&image, "image", "i", "", "Container image tag or digest (single-service shorthand)")
	cmd.Flags().StringVar(&containerName, "container", "", "Optional container name in multi-container pods")
	cmd.Flags().StringArrayVar(&swaps, "swap", nil, "Swap a service: <service>=<image>[,route=<httpRoute>][,mesh[=true|false]][,container=<name>][,subdomain=<prefix>] (repeatable)")
	cmd.Flags().StringVar(&routingMode, "routing-mode", "both", "Routing mode: header, subdomain, or both")
	cmd.Flags().StringVar(&headerName, "header-name", "x-preview-id", "Routing HTTP header name")
	cmd.Flags().StringVar(&headerValue, "header-value", "", "Routing HTTP header value (defaults to preview name)")
	cmd.Flags().StringVar(&baseDomain, "base-domain", "", "Base domain for subdomain routing (e.g. staging.example.com)")
	cmd.Flags().StringVar(&httpRouteRef, "http-route", "", "Existing Gateway API HTTPRoute name to patch (single-service shorthand)")
	cmd.Flags().StringVar(&pgCluster, "pg-cluster", "", "CloudNativePG Cluster name for Postgres branching")
	cmd.Flags().StringVar(&pgMode, "pg-mode", "pg18-reflink", "Postgres mode: pg18-reflink, snapshot-clone, or shared")
	cmd.Flags().StringVar(&pgSnapshot, "pg-snapshot", "", "Optional pre-existing VolumeSnapshot name for snapshot-clone mode")
	cmd.Flags().BoolVar(&pgAutoSnapshot, "pg-auto-snapshot", false, "Auto-select latest ready CNPG VolumeSnapshot in snapshot-clone mode")
	cmd.Flags().StringVar(&pgTemplateDB, "pg-template-db", "staging", "Template database name for pg18-reflink mode")
	cmd.Flags().StringVar(&pgEnvVar, "pg-env", "DATABASE_URL", "Env var name for Postgres connection URL")
	cmd.Flags().BoolVar(&noPG, "no-pg", false, "Disable Postgres provisioning")
	cmd.Flags().StringVar(&redisMode, "redis-mode", "", "Redis mode: ephemeral (dedicated pod) or logical-db (shared Redis lease)")
	cmd.Flags().StringVar(&redisImage, "redis-image", "", "Container image for ephemeral Redis pods (default: redis:7-alpine)")
	cmd.Flags().StringVar(&redisService, "redis-service", "", "Standalone Redis Service name (logical-db mode)")
	cmd.Flags().Int32Var(&redisPort, "redis-port", 6379, "Redis service port")
	cmd.Flags().Int32Var(&redisMaxDB, "redis-max-db", 63, "Highest Redis logical DB index to lease")
	cmd.Flags().StringVar(&redisEnvVar, "redis-env", "REDIS_URL", "Env var name for Redis connection URL")
	cmd.Flags().BoolVar(&noRedis, "no-redis", false, "Disable Redis allocation")
	cmd.Flags().StringVar(&ttl, "ttl", "24h", "TTL duration before automatic cleanup (e.g. 2h, 24h)")
	cmd.Flags().StringArrayVar(&envOverrides, "env", nil, "Additional environment variable override (KEY=VALUE, repeatable)")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until PreviewEnvironment reaches Ready phase")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "Maximum duration to wait when --wait is set")

	return cmd
}
