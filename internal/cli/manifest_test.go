package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spichen/klados/internal/manifestdiff"
)

func TestDiffCommandYAMLAndUnsupportedPolicy(t *testing.T) {
	tmp := t.TempDir()
	basePath := filepath.Join(tmp, "base.yaml")
	headPath := filepath.Join(tmp, "head.yaml")

	baseYAML := `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
spec:
  template:
    spec:
      containers:
        - name: api
          image: ghcr.io/org/api:v1
          args: ["--serve"]
`
	headYAML := `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
spec:
  template:
    spec:
      containers:
        - name: api
          image: ghcr.io/org/api:v1
          args: ["--serve", "--debug"]
---
apiVersion: v1
kind: Secret
metadata:
  name: leaked-secret
stringData:
  key: val
`
	if err := os.WriteFile(basePath, []byte(baseYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(headPath, []byte(headYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Human-readable output with default --on-unsupported-diff=warn succeeds.
	var stdout, stderr bytes.Buffer
	cmd := NewRootCmd()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"diff", "--base-manifests", basePath, "--manifests", headPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("klados diff failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "Patched workloads:") || !strings.Contains(stdout.String(), "api") {
		t.Fatalf("expected patched workload 'api' in diff output, got:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "Secret/leaked-secret") {
		t.Fatalf("expected unsupported Secret in diff output, got:\n%s", stdout.String())
	}

	// 2. JSON output parses cleanly into manifestdiff.DiffResult.
	stdout.Reset()
	cmd = NewRootCmd()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"diff", "--json", "--base-manifests", basePath, "--manifests", headPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("klados diff --json failed: %v", err)
	}
	var parsed manifestdiff.DiffResult
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal diff json: %v\n%s", err, stdout.String())
	}
	if len(parsed.Services) != 1 || parsed.Services[0].TargetService != "api" {
		t.Fatalf("expected 1 service override for api, got %+v", parsed.Services)
	}
	if len(parsed.Summary.Unsupported) != 1 || parsed.Summary.Unsupported[0].Kind != "Secret" {
		t.Fatalf("expected 1 unsupported Secret, got %+v", parsed.Summary.Unsupported)
	}

	// 3. --on-unsupported-diff=fail returns an error!
	stdout.Reset()
	cmd = NewRootCmd()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"diff", "--base-manifests", basePath, "--manifests", headPath, "--on-unsupported-diff", "fail"})
	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "unsupported manifest diff") {
		t.Fatalf("expected unsupported manifest diff error, got: %v", err)
	}

	// 4. Stdin '-' support works cleanly.
	stdout.Reset()
	cmd = NewRootCmd()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetIn(strings.NewReader(headYAML))
	cmd.SetArgs([]string{"diff", "--base-manifests", basePath, "--manifests", "-", "--on-unsupported-diff", "ignore"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("klados diff stdin failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "api") {
		t.Fatalf("expected api in stdin diff output, got:\n%s", stdout.String())
	}
}

func TestManifestFlagsValidation(t *testing.T) {
	mf := &manifestFlags{onUnsupportedDiff: "bogus"}
	if err := mf.validate(); err == nil {
		t.Fatalf("expected error for invalid --on-unsupported-diff")
	}

	mf = &manifestFlags{helmChart: "./chart", helmBaseChart: "./base", helmBaseRef: "main"}
	if err := mf.validate(); err == nil {
		t.Fatalf("expected error when both --helm-base-chart and --helm-base-ref are set")
	}

	mf = &manifestFlags{helmBaseRef: "main"}
	if err := mf.validate(); err == nil {
		t.Fatalf("expected error when --helm-base-ref is set without --helm-chart")
	}
}
