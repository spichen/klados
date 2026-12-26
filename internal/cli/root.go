package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/version"
)

// PreviewSummary is the structured output designed for both humans and AI coding agents.
type PreviewSummary struct {
	Name               string                                   `json:"name"`
	Namespace          string                                   `json:"namespace"`
	ObservedGeneration int64                                    `json:"observedGeneration,omitempty"`
	TargetService      string                                   `json:"targetService,omitempty"`
	Image              string                                   `json:"image,omitempty"`
	Services           []previewv1alpha1.ServiceStatus          `json:"services,omitempty"`
	Phase              previewv1alpha1.PreviewPhase             `json:"phase"`
	PreviewURL         string                                   `json:"previewUrl,omitempty"`
	RoutingHeader      string                                   `json:"routingHeader,omitempty"`
	CurlExample        string                                   `json:"curlExample,omitempty"`
	PostgresDatabase   string                                   `json:"postgresDatabase,omitempty"`
	PostgresCopyMethod string                                   `json:"postgresCopyMethod,omitempty"`
	PostgresDatabases  []previewv1alpha1.PostgresDatabaseStatus `json:"postgresDatabases,omitempty"`
	RedisDbIndex       *int32                                   `json:"redisDbIndex,omitempty"`
	RedisService       string                                   `json:"redisService,omitempty"`
	EphemeralServices  []previewv1alpha1.EphemeralServiceStatus `json:"ephemeralServices,omitempty"`
	ExternalSecrets    *previewv1alpha1.ExternalSecretsStatus   `json:"externalSecrets,omitempty"`
	ExpiresAt          string                                   `json:"expiresAt,omitempty"`
	Conditions         []previewv1alpha1.PreviewCondition       `json:"conditions,omitempty"`
}

func summarizePreview(p *previewv1alpha1.PreviewEnvironment) PreviewSummary {
	svcs := p.Status.Services
	if len(svcs) == 0 {
		for _, specSvc := range p.EffectiveServices() {
			svcs = append(svcs, previewv1alpha1.ServiceStatus{
				TargetService: specSvc.TargetService,
				WorkloadKind:  specSvc.WorkloadKind,
				WorkloadName:  p.WorkloadNameFor(specSvc.TargetService),
				Image:         specSvc.Image,
			})
		}
	}

	targetService := p.Spec.TargetService
	image := p.Spec.Image
	if targetService == "" && len(svcs) > 0 {
		names := make([]string, len(svcs))
		for i, s := range svcs {
			names[i] = s.TargetService
		}
		targetService = strings.Join(names, ",")
		image = svcs[0].Image
	} else if image == "" && len(svcs) > 0 {
		image = svcs[0].Image
	}

	s := PreviewSummary{
		Name:               p.Name,
		Namespace:          p.Namespace,
		ObservedGeneration: p.Status.ObservedGeneration,
		TargetService:      targetService,
		Image:              image,
		Services:           svcs,
		Phase:              p.Status.Phase,
		PreviewURL:         p.Status.PreviewURL,
		RoutingHeader:      p.Status.RoutingHeader,
		PostgresDatabase:   p.Status.PostgresDatabase,
		PostgresCopyMethod: p.Status.PostgresCopyMethod,
		PostgresDatabases:  p.Status.PostgresDatabases,
		RedisDbIndex:       p.Status.RedisDbIndex,
		RedisService:       p.Status.RedisService,
		EphemeralServices:  p.Status.EphemeralServices,
		ExternalSecrets:    p.Status.ExternalSecrets,
		ExpiresAt:          p.Status.ExpiresAt,
		Conditions:         p.Status.Conditions,
	}
	if s.Phase == "" {
		s.Phase = previewv1alpha1.PhasePending
	}
	if s.PreviewURL != "" {
		if s.RoutingHeader != "" {
			s.CurlExample = fmt.Sprintf("curl -H '%s' %s", s.RoutingHeader, s.PreviewURL)
		} else {
			s.CurlExample = fmt.Sprintf("curl %s", s.PreviewURL)
		}
	}
	return s
}

func printSummary(w io.Writer, s PreviewSummary, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(s)
	}
	fmt.Fprintf(w, "Preview:   %s/%s\n", s.Namespace, s.Name)
	fmt.Fprintf(w, "Phase:     %s\n", s.Phase)
	if len(s.Services) > 1 {
		fmt.Fprintln(w, "Services:")
		for _, svc := range s.Services {
			urlPart := ""
			if svc.PreviewURL != "" {
				urlPart = " -> " + svc.PreviewURL
			}
			meshPart := ""
			if svc.MeshRouteName != "" {
				meshPart = " mesh=" + svc.MeshRouteName
			}
			msgPart := ""
			if svc.Message != "" {
				msgPart = " (" + svc.Message + ")"
			}
			manifestTag := ""
			if svc.CreatedFromManifest {
				manifestTag = " [new]"
			} else if svc.ManifestPatched {
				manifestTag = " [patched]"
			}
			devTag := ""
			if svc.DevMode != "" {
				devTag = " [dev:" + string(svc.DevMode) + "]"
			}
			fmt.Fprintf(w, "  - %s (%s)%s%s ready=%v%s%s%s\n", svc.TargetService, svc.Image, manifestTag, devTag, svc.Ready, meshPart, urlPart, msgPart)
		}
	} else if s.TargetService != "" {
		fmt.Fprintf(w, "Service:   %s (%s)\n", s.TargetService, s.Image)
	}
	if s.PreviewURL != "" {
		fmt.Fprintf(w, "URL:       %s\n", s.PreviewURL)
	}
	if s.RoutingHeader != "" {
		fmt.Fprintf(w, "Header:    %s\n", s.RoutingHeader)
	}
	if s.CurlExample != "" {
		fmt.Fprintf(w, "Curl:      %s\n", s.CurlExample)
	}
	if len(s.PostgresDatabases) > 1 {
		fmt.Fprintln(w, "Postgres:")
		for _, db := range s.PostgresDatabases {
			fmt.Fprintf(w, "  - %s (%s/%s) role=%s copy=%s ready=%v\n", db.Name, db.ClusterRef, db.Database, db.Role, db.CopyMethod, db.Ready)
		}
	} else if s.PostgresDatabase != "" {
		if s.PostgresCopyMethod != "" {
			fmt.Fprintf(w, "Postgres:  %s (%s)\n", s.PostgresDatabase, s.PostgresCopyMethod)
		} else {
			fmt.Fprintf(w, "Postgres:  %s\n", s.PostgresDatabase)
		}
	}
	if s.RedisService != "" {
		fmt.Fprintf(w, "Redis:     %s (ephemeral)\n", s.RedisService)
	} else if s.RedisDbIndex != nil {
		fmt.Fprintf(w, "Redis DB:  %d\n", *s.RedisDbIndex)
	}
	if len(s.EphemeralServices) > 0 {
		fmt.Fprintln(w, "Ephemeral:")
		for _, es := range s.EphemeralServices {
			fmt.Fprintf(w, "  - %s (%s) ready=%v\n", es.Name, es.Address, es.Ready)
		}
	}
	if s.ExternalSecrets != nil && s.ExternalSecrets.StoreName != "" {
		fmt.Fprintf(w, "ESO Store: %s (secrets=%d ready=%v)\n", s.ExternalSecrets.StoreName, len(s.ExternalSecrets.ClonedSecrets), s.ExternalSecrets.Ready)
	}
	if s.ExpiresAt != "" {
		fmt.Fprintf(w, "Expires:   %s\n", s.ExpiresAt)
	}
	return nil
}

type globalFlags struct {
	namespace  string
	kubeconfig string
	asJSON     bool
}

func loadRESTConfig(kubeconfigPath string) (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		loadingRules.ExplicitPath = kubeconfigPath
	}
	configOverrides := &clientcmd.ConfigOverrides{}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides).ClientConfig()
	if err != nil {
		return nil, err
	}
	if cfg.QPS == 0 {
		cfg.QPS = 50
	}
	if cfg.Burst == 0 {
		cfg.Burst = 100
	}
	return cfg, nil
}

func newKubeClient(kubeconfigPath string) (client.Client, *kubernetes.Clientset, error) {
	cfg, err := loadRESTConfig(kubeconfigPath)
	if err != nil {
		return nil, nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(gatewayv1.Install(scheme))
	utilruntime.Must(previewv1alpha1.AddToScheme(scheme))

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, fmt.Errorf("create controller-runtime client: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("create kubernetes clientset: %w", err)
	}
	return c, cs, nil
}

// NewRootCmd constructs the root klados command.
func NewRootCmd() *cobra.Command {
	gf := &globalFlags{}

	rootCmd := &cobra.Command{
		Use:     "klados",
		Short:   "Deploy, inspect, and tear down ephemeral PreviewEnvironments",
		Long:    "klados is a fast CLI for developers and AI coding agents to manage Klados PreviewEnvironment resources.",
		Version: version.String(),
	}

	rootCmd.PersistentFlags().StringVarP(&gf.namespace, "namespace", "n", "staging", "Kubernetes namespace for PreviewEnvironment resources")
	rootCmd.PersistentFlags().StringVar(&gf.kubeconfig, "kubeconfig", os.Getenv("KUBECONFIG"), "Path to kubeconfig file")
	rootCmd.PersistentFlags().BoolVar(&gf.asJSON, "json", false, "Output machine-readable JSON (ideal for CI and AI coding agents)")

	rootCmd.AddCommand(
		newUpCmd(gf),
		newDevCmd(gf),
		newDiffCmd(gf),
		newStatusCmd(gf),
		newListCmd(gf),
		newLogsCmd(gf),
		newRenewCmd(gf),
		newDownCmd(gf),
		newVersionCmd(gf),
	)

	return rootCmd
}
