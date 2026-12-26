package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/spichen/klados/internal/manifestdiff"
)

type manifestFlags struct {
	manifests         []string
	baseManifests     []string
	helmChart         string
	helmBaseChart     string
	helmBaseRef       string
	helmRelease       string
	helmValues        []string
	helmBaseValues    []string
	helmSet           []string
	onUnsupportedDiff string
}

func (mf *manifestFlags) addFlags(cmd *cobra.Command) {
	cmd.Flags().StringArrayVar(&mf.manifests, "manifests", nil, "PR/head Kubernetes YAML file, directory, or '-' for stdin (repeatable)")
	cmd.Flags().StringArrayVar(&mf.baseManifests, "base-manifests", nil, "Baseline Kubernetes YAML file or directory to diff against (when omitted, diffs against live cluster baseline)")
	cmd.Flags().StringVar(&mf.helmChart, "helm-chart", "", "Path to PR Helm chart directory to render via 'helm template'")
	cmd.Flags().StringVar(&mf.helmBaseChart, "helm-base-chart", "", "Path to baseline Helm chart directory to render for diffing")
	cmd.Flags().StringVar(&mf.helmBaseRef, "helm-base-ref", "", "Git ref (e.g. origin/main) of baseline Helm chart to render for diffing")
	cmd.Flags().StringVar(&mf.helmRelease, "helm-release", "", "Helm release name used for 'helm template' (defaults to chart directory name)")
	cmd.Flags().StringArrayVarP(&mf.helmValues, "helm-values", "f", nil, "Helm values YAML file passed to 'helm template' (repeatable)")
	cmd.Flags().StringArrayVar(&mf.helmBaseValues, "helm-base-values", nil, "Optional Helm values YAML file(s) for rendering the baseline chart (defaults to --helm-values)")
	cmd.Flags().StringArrayVar(&mf.helmSet, "helm-set", nil, "Helm --set key=value override passed to 'helm template' (repeatable)")
	cmd.Flags().StringVar(&mf.onUnsupportedDiff, "on-unsupported-diff", "warn", "Action when unsupported manifest changes (RBAC, Secrets, CRDs, deleted resources) are detected: warn, fail, or ignore")
}

func (mf *manifestFlags) enabled() bool {
	return len(mf.manifests) > 0 || strings.TrimSpace(mf.helmChart) != ""
}

func (mf *manifestFlags) hasExplicitBase() bool {
	return len(mf.baseManifests) > 0 || strings.TrimSpace(mf.helmBaseChart) != "" || strings.TrimSpace(mf.helmBaseRef) != ""
}

func (mf *manifestFlags) validate() error {
	mode := strings.ToLower(strings.TrimSpace(mf.onUnsupportedDiff))
	if mode == "" {
		mode = "warn"
	}
	switch mode {
	case "warn", "fail", "ignore":
		mf.onUnsupportedDiff = mode
	default:
		return fmt.Errorf("invalid --on-unsupported-diff %q (expected warn, fail, or ignore)", mf.onUnsupportedDiff)
	}
	if strings.TrimSpace(mf.helmBaseChart) != "" && strings.TrimSpace(mf.helmBaseRef) != "" {
		return fmt.Errorf("--helm-base-chart and --helm-base-ref are mutually exclusive")
	}
	if !mf.enabled() && mf.hasExplicitBase() {
		return fmt.Errorf("baseline manifests/chart specified without PR --manifests or --helm-chart")
	}
	if strings.TrimSpace(mf.helmBaseRef) != "" && strings.TrimSpace(mf.helmChart) == "" {
		return fmt.Errorf("--helm-base-ref requires --helm-chart")
	}
	return nil
}

// computeManifestDiff loads/renders head and base manifests (falling back to live cluster baseline
// when no explicit base is provided) and returns the computed DiffResult.
func (mf *manifestFlags) computeManifestDiff(
	ctx context.Context,
	stdin io.Reader,
	baseNamespace string,
	liveClient client.Client,
) (*manifestdiff.DiffResult, error) {
	if err := mf.validate(); err != nil {
		return nil, err
	}
	if !mf.enabled() {
		return nil, nil
	}

	head := manifestdiff.NewManifestSet()
	if len(mf.manifests) > 0 {
		loaded, err := manifestdiff.LoadFromPaths(mf.manifests, stdin, baseNamespace)
		if err != nil {
			return nil, fmt.Errorf("load PR manifests: %w", err)
		}
		mergeManifestSets(head, loaded)
	}
	if strings.TrimSpace(mf.helmChart) != "" {
		rendered, err := manifestdiff.RenderHelmChart(ctx, manifestdiff.HelmRenderOptions{
			ChartPath:   mf.helmChart,
			ReleaseName: mf.helmRelease,
			Namespace:   baseNamespace,
			ValuesFiles: mf.helmValues,
			SetValues:   mf.helmSet,
		})
		if err != nil {
			return nil, fmt.Errorf("render PR helm chart: %w", err)
		}
		if err := head.AddYAML(rendered, baseNamespace); err != nil {
			return nil, fmt.Errorf("parse rendered PR helm chart: %w", err)
		}
	}

	base := manifestdiff.NewManifestSet()
	if mf.hasExplicitBase() {
		if len(mf.baseManifests) > 0 {
			loaded, err := manifestdiff.LoadFromPaths(mf.baseManifests, nil, baseNamespace)
			if err != nil {
				return nil, fmt.Errorf("load baseline manifests: %w", err)
			}
			mergeManifestSets(base, loaded)
		}
		baseValues := mf.helmBaseValues
		if len(baseValues) == 0 {
			baseValues = mf.helmValues
		}
		if strings.TrimSpace(mf.helmBaseChart) != "" {
			rendered, err := manifestdiff.RenderHelmChart(ctx, manifestdiff.HelmRenderOptions{
				ChartPath:   mf.helmBaseChart,
				ReleaseName: mf.helmRelease,
				Namespace:   baseNamespace,
				ValuesFiles: baseValues,
				SetValues:   mf.helmSet,
			})
			if err != nil {
				return nil, fmt.Errorf("render baseline helm chart: %w", err)
			}
			if err := base.AddYAML(rendered, baseNamespace); err != nil {
				return nil, fmt.Errorf("parse rendered baseline helm chart: %w", err)
			}
		} else if strings.TrimSpace(mf.helmBaseRef) != "" {
			rendered, err := manifestdiff.RenderHelmChartAtGitRef(ctx, mf.helmBaseRef, manifestdiff.HelmRenderOptions{
				ChartPath:   mf.helmChart,
				ReleaseName: mf.helmRelease,
				Namespace:   baseNamespace,
				ValuesFiles: baseValues,
				SetValues:   mf.helmSet,
			})
			if err != nil {
				return nil, fmt.Errorf("render baseline helm chart at %s: %w", mf.helmBaseRef, err)
			}
			if err := base.AddYAML(rendered, baseNamespace); err != nil {
				return nil, fmt.Errorf("parse rendered baseline helm chart at %s: %w", mf.helmBaseRef, err)
			}
		}
	} else {
		if liveClient == nil {
			return nil, fmt.Errorf("live cluster client required when --base-manifests/--helm-base-chart/--helm-base-ref is omitted")
		}
		liveBase, err := manifestdiff.FetchLiveBaseline(ctx, liveClient, baseNamespace, head)
		if err != nil {
			return nil, fmt.Errorf("fetch live baseline from namespace %q: %w", baseNamespace, err)
		}
		base = liveBase
	}

	return manifestdiff.ComputeDiff(base, head)
}

func (mf *manifestFlags) handleDiffWarningsAndPolicy(stderr io.Writer, res *manifestdiff.DiffResult) error {
	if res == nil {
		return nil
	}
	for _, w := range res.Summary.Warnings {
		fmt.Fprintf(stderr, "warning: %s\n", w)
	}
	if len(res.Summary.Unsupported) == 0 {
		return nil
	}
	switch mf.onUnsupportedDiff {
	case "ignore":
		return nil
	case "warn":
		for _, u := range res.Summary.Unsupported {
			fmt.Fprintf(stderr, "warning: unsupported manifest change [%s] %s/%s: %s\n", u.Action, u.Kind, u.Name, u.Reason)
		}
		return nil
	case "fail":
		var lines []string
		for _, u := range res.Summary.Unsupported {
			lines = append(lines, fmt.Sprintf("[%s] %s/%s (%s)", u.Action, u.Kind, u.Name, u.Reason))
		}
		return fmt.Errorf("unsupported manifest diff(s) detected (--on-unsupported-diff=fail): %s", strings.Join(lines, "; "))
	}
	return nil
}

func mergeManifestSets(dst, src *manifestdiff.ManifestSet) {
	if dst == nil || src == nil {
		return
	}
	for k, v := range src.Deployments {
		dst.Deployments[k] = v
	}
	for k, v := range src.StatefulSets {
		dst.StatefulSets[k] = v
	}
	for k, v := range src.Services {
		dst.Services[k] = v
	}
	for k, v := range src.ConfigMaps {
		dst.ConfigMaps[k] = v
	}
	for k, v := range src.HTTPRoutes {
		dst.HTTPRoutes[k] = v
	}
	for k, v := range src.Other {
		dst.Other[k] = v
	}
}

func printDiffResult(w io.Writer, res *manifestdiff.DiffResult, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	s := res.Summary
	if !s.HasChanges() {
		fmt.Fprintln(w, "No manifest changes detected.")
		return nil
	}
	if len(s.PatchedWorkloads) > 0 {
		fmt.Fprintf(w, "Patched workloads:       %s\n", strings.Join(s.PatchedWorkloads, ", "))
	}
	if len(s.NewWorkloads) > 0 {
		fmt.Fprintf(w, "New workloads:           %s\n", strings.Join(s.NewWorkloads, ", "))
	}
	if len(s.ConfigMapTriggeredWorkloads) > 0 {
		fmt.Fprintf(w, "ConfigMap-affected pods: %s\n", strings.Join(s.ConfigMapTriggeredWorkloads, ", "))
	}
	if len(s.RouteTriggeredWorkloads) > 0 {
		fmt.Fprintf(w, "Route-affected pods:     %s\n", strings.Join(s.RouteTriggeredWorkloads, ", "))
	}
	if len(s.ConfigMaps) > 0 {
		fmt.Fprintln(w, "ConfigMaps:")
		for _, c := range s.ConfigMaps {
			fmt.Fprintf(w, "  - [%s] %s (%s)\n", c.Action, c.Name, c.Detail)
		}
	}
	if len(s.Services) > 0 {
		fmt.Fprintln(w, "Services:")
		for _, c := range s.Services {
			fmt.Fprintf(w, "  - [%s] %s (%s)\n", c.Action, c.Name, c.Detail)
		}
	}
	if len(s.HTTPRoutes) > 0 {
		fmt.Fprintln(w, "HTTPRoutes:")
		for _, c := range s.HTTPRoutes {
			fmt.Fprintf(w, "  - [%s] %s (%s)\n", c.Action, c.Name, c.Detail)
		}
	}
	if len(s.Warnings) > 0 {
		fmt.Fprintln(w, "Warnings:")
		for _, warn := range s.Warnings {
			fmt.Fprintf(w, "  - %s\n", warn)
		}
	}
	if len(s.Unsupported) > 0 {
		fmt.Fprintln(w, "Unsupported changes:")
		for _, u := range s.Unsupported {
			fmt.Fprintf(w, "  - [%s] %s/%s: %s\n", u.Action, u.Kind, u.Name, u.Reason)
		}
	}
	return nil
}

func newDiffCmd(gf *globalFlags) *cobra.Command {
	var (
		baseNamespace string
		mf            manifestFlags
	)

	cmd := &cobra.Command{
		Use:   "diff",
		Short: "Preview Helm chart or Kubernetes manifest diffs that will be applied to a branched preview",
		RunE: func(cmd *cobra.Command, args []string) error {
			if !mf.enabled() {
				return fmt.Errorf("provide --manifests <path> or --helm-chart <dir>")
			}
			if err := mf.validate(); err != nil {
				return err
			}
			if baseNamespace == "" {
				baseNamespace = gf.namespace
			}

			var liveClient client.Client
			if !mf.hasExplicitBase() {
				c, _, err := newKubeClient(gf.kubeconfig)
				if err != nil {
					return fmt.Errorf("connect to cluster for live baseline diff (or pass --base-manifests / --helm-base-chart / --helm-base-ref): %w", err)
				}
				liveClient = c
			}

			res, err := mf.computeManifestDiff(cmd.Context(), cmd.InOrStdin(), baseNamespace, liveClient)
			if err != nil {
				return err
			}
			if err := printDiffResult(cmd.OutOrStdout(), res, gf.asJSON); err != nil {
				return err
			}
			if mf.onUnsupportedDiff == "fail" && len(res.Summary.Unsupported) > 0 {
				return mf.handleDiffWarningsAndPolicy(io.Discard, res)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&baseNamespace, "base-namespace", "", "Target baseline namespace for filtering manifests or live baseline lookup (defaults to --namespace)")
	mf.addFlags(cmd)
	return cmd
}
