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

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

// PreviewSummary is the structured output designed for both humans and AI coding agents.
type PreviewSummary struct {
	Name             string                             `json:"name"`
	Namespace        string                             `json:"namespace"`
	TargetService    string                             `json:"targetService,omitempty"`
	Image            string                             `json:"image,omitempty"`
	Services         []previewv1alpha1.ServiceStatus    `json:"services,omitempty"`
	Phase            previewv1alpha1.PreviewPhase       `json:"phase"`
	PreviewURL       string                             `json:"previewUrl,omitempty"`
	RoutingHeader    string                             `json:"routingHeader,omitempty"`
	CurlExample      string                             `json:"curlExample,omitempty"`
	PostgresDatabase string                             `json:"postgresDatabase,omitempty"`
	RedisDbIndex     *int32                             `json:"redisDbIndex,omitempty"`
	RedisService     string                             `json:"redisService,omitempty"`
	ExpiresAt        string                             `json:"expiresAt,omitempty"`
	Conditions       []previewv1alpha1.PreviewCondition `json:"conditions,omitempty"`
}

func summarizePreview(p *previewv1alpha1.PreviewEnvironment) PreviewSummary {
	svcs := p.Status.Services
	if len(svcs) == 0 {
		for _, specSvc := range p.EffectiveServices() {
			svcs = append(svcs, previewv1alpha1.ServiceStatus{
				TargetService: specSvc.TargetService,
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
	}

	s := PreviewSummary{
		Name:             p.Name,
		Namespace:        p.Namespace,
		TargetService:    targetService,
		Image:            image,
		Services:         svcs,
		Phase:            p.Status.Phase,
		PreviewURL:       p.Status.PreviewURL,
		RoutingHeader:    p.Status.RoutingHeader,
		PostgresDatabase: p.Status.PostgresDatabase,
		RedisDbIndex:     p.Status.RedisDbIndex,
		RedisService:     p.Status.RedisService,
		ExpiresAt:        p.Status.ExpiresAt,
		Conditions:       p.Status.Conditions,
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
			fmt.Fprintf(w, "  - %s (%s) ready=%v%s%s\n", svc.TargetService, svc.Image, svc.Ready, meshPart, urlPart)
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
	if s.PostgresDatabase != "" {
		fmt.Fprintf(w, "Postgres:  %s\n", s.PostgresDatabase)
	}
	if s.RedisService != "" {
		fmt.Fprintf(w, "Redis:     %s (ephemeral)\n", s.RedisService)
	} else if s.RedisDbIndex != nil {
		fmt.Fprintf(w, "Redis DB:  %d\n", *s.RedisDbIndex)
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
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides).ClientConfig()
}

func newKubeClient(kubeconfigPath string) (client.Client, *kubernetes.Clientset, error) {
	cfg, err := loadRESTConfig(kubeconfigPath)
	if err != nil {
		return nil, nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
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

// NewRootCmd constructs the root previewctl command.
func NewRootCmd() *cobra.Command {
	gf := &globalFlags{}

	rootCmd := &cobra.Command{
		Use:   "previewctl",
		Short: "Deploy, inspect, and tear down ephemeral PreviewEnvironments",
		Long:  "previewctl is a fast CLI for developers and AI coding agents to manage preview-op PreviewEnvironment resources.",
	}

	rootCmd.PersistentFlags().StringVarP(&gf.namespace, "namespace", "n", "staging", "Kubernetes namespace for PreviewEnvironment resources")
	rootCmd.PersistentFlags().StringVar(&gf.kubeconfig, "kubeconfig", os.Getenv("KUBECONFIG"), "Path to kubeconfig file")
	rootCmd.PersistentFlags().BoolVar(&gf.asJSON, "json", false, "Output machine-readable JSON (ideal for CI and AI coding agents)")

	rootCmd.AddCommand(
		newUpCmd(gf),
		newStatusCmd(gf),
		newListCmd(gf),
		newLogsCmd(gf),
		newDownCmd(gf),
	)

	return rootCmd
}
