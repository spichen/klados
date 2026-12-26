package manifestdiff

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// HelmRenderOptions configures invoking `helm template` for a local Helm chart.
type HelmRenderOptions struct {
	ChartPath   string
	ReleaseName string
	Namespace   string
	ValuesFiles []string
	SetValues   []string
	ExtraArgs   []string
	HelmBinary  string
}

// RenderHelmChart executes `helm template` and returns the rendered multi-document YAML.
func RenderHelmChart(ctx context.Context, opts HelmRenderOptions) ([]byte, error) {
	if strings.TrimSpace(opts.ChartPath) == "" {
		return nil, fmt.Errorf("helm chart path is required")
	}
	bin := opts.HelmBinary
	if bin == "" {
		bin = "helm"
	}
	release := opts.ReleaseName
	if release == "" {
		release = filepath.Base(filepath.Clean(opts.ChartPath))
		if release == "" || release == "." || release == "/" {
			release = "release"
		}
	}

	args := []string{"template", release, opts.ChartPath}
	if opts.Namespace != "" {
		args = append(args, "--namespace", opts.Namespace)
	}
	for _, vf := range opts.ValuesFiles {
		vf = strings.TrimSpace(vf)
		if vf != "" {
			args = append(args, "-f", vf)
		}
	}
	for _, sv := range opts.SetValues {
		sv = strings.TrimSpace(sv)
		if sv != "" {
			args = append(args, "--set", sv)
		}
	}
	args = append(args, opts.ExtraArgs...)

	cmd := exec.CommandContext(ctx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg != "" {
			return nil, fmt.Errorf("helm template %q failed: %w: %s", opts.ChartPath, err, errMsg)
		}
		return nil, fmt.Errorf("helm template %q failed: %w", opts.ChartPath, err)
	}
	return stdout.Bytes(), nil
}

// RenderHelmChartAtGitRef archives the chart (and any repo-relative values files) from the
// specified Git ref into a temporary directory and renders it with `helm template`.
func RenderHelmChartAtGitRef(ctx context.Context, gitRef string, opts HelmRenderOptions) ([]byte, error) {
	if strings.TrimSpace(gitRef) == "" {
		return nil, fmt.Errorf("git ref is required")
	}
	if strings.TrimSpace(opts.ChartPath) == "" {
		return nil, fmt.Errorf("helm chart path is required")
	}

	// Determine repository root so relative paths map cleanly into git archive.
	topCmd := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel")
	topOut, err := topCmd.Output()
	if err != nil {
		return nil, fmt.Errorf("resolve git repository root for --helm-base-ref %q: %w", gitRef, err)
	}
	repoRoot := strings.TrimSpace(string(topOut))

	relPath := func(p string) (string, bool) {
		abs, absErr := filepath.Abs(p)
		if absErr != nil {
			return "", false
		}
		rel, relErr := filepath.Rel(repoRoot, abs)
		if relErr != nil || strings.HasPrefix(rel, "..") {
			return "", false
		}
		return filepath.ToSlash(rel), true
	}

	chartRel, ok := relPath(opts.ChartPath)
	if !ok {
		return nil, fmt.Errorf("helm chart path %q must be inside git repository %q when using --helm-base-ref", opts.ChartPath, repoRoot)
	}

	tmpDir, err := os.MkdirTemp("", "klados-helm-base-*")
	if err != nil {
		return nil, fmt.Errorf("create temp dir for base helm chart: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	archivePaths := []string{chartRel}
	mappedValues := make([]string, 0, len(opts.ValuesFiles))
	for _, vf := range opts.ValuesFiles {
		vf = strings.TrimSpace(vf)
		if vf == "" {
			continue
		}
		if vfRel, inside := relPath(vf); inside {
			archivePaths = append(archivePaths, vfRel)
			mappedValues = append(mappedValues, filepath.Join(tmpDir, filepath.FromSlash(vfRel)))
		} else {
			// External values file outside repo: reuse as-is.
			mappedValues = append(mappedValues, vf)
		}
	}

	// Extract only the chart and values files from gitRef without touching the working tree.
	gitArgs := append([]string{"-C", repoRoot, "archive", "--format=tar", gitRef, "--"}, archivePaths...)
	gitCmd := exec.CommandContext(ctx, "git", gitArgs...)
	tarCmd := exec.CommandContext(ctx, "tar", "-xf", "-", "-C", tmpDir)

	pipe, err := gitCmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("pipe git archive: %w", err)
	}
	var gitStderr, tarStderr bytes.Buffer
	gitCmd.Stderr = &gitStderr
	tarCmd.Stdin = pipe
	tarCmd.Stderr = &tarStderr

	if err := tarCmd.Start(); err != nil {
		return nil, fmt.Errorf("start tar extract: %w", err)
	}
	if err := gitCmd.Run(); err != nil {
		_ = tarCmd.Wait()
		return nil, fmt.Errorf("git archive %q failed: %w: %s", gitRef, err, strings.TrimSpace(gitStderr.String()))
	}
	if err := tarCmd.Wait(); err != nil {
		return nil, fmt.Errorf("extract git archive %q failed: %w: %s", gitRef, err, strings.TrimSpace(tarStderr.String()))
	}

	baseOpts := opts
	baseOpts.ChartPath = filepath.Join(tmpDir, filepath.FromSlash(chartRel))
	baseOpts.ValuesFiles = mappedValues
	return RenderHelmChart(ctx, baseOpts)
}
