//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/cli"
)

func runCLI(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	cmd := cli.NewRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return stdout.String(), stderr.String(), err
}

func TestIntegration_CLIEndToEndAgainstRealAPIServer(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "cli-int")
	seedBaselineApp(t, ns, "api")
	seedBaselineApp(t, ns, "web")
	kubeconfig := writeEnvtestKubeconfig(t)

	// 1) klados version (text + JSON)
	out, _, err := runCLI(t, "version")
	if err != nil || !strings.Contains(out, "klados ") {
		t.Fatalf("klados version failed: out=%q err=%v", out, err)
	}
	out, _, err = runCLI(t, "version", "--json")
	if err != nil || !strings.Contains(out, `"version"`) {
		t.Fatalf("klados version --json failed: out=%q err=%v", out, err)
	}

	// 2) klados up --wait --json (concurrently mark preview + ephemeral redis deployments Ready)
	readyDone := make(chan struct{})
	go func() {
		defer close(readyDone)
		deadline := time.Now().Add(20 * time.Second)
		markedAPI, markedRedis := false, false
		for time.Now().Before(deadline) && (!markedAPI || !markedRedis) {
			if !markedAPI {
				d := &appsv1.Deployment{}
				if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "api-cli-pr"}, d); err == nil {
					d.Status.Replicas = 1
					d.Status.UpdatedReplicas = 1
					d.Status.ReadyReplicas = 1
					d.Status.AvailableReplicas = 1
					d.Status.ObservedGeneration = d.Generation
					if k8sClient.Status().Update(context.Background(), d) == nil {
						markedAPI = true
					}
				}
			}
			if !markedRedis {
				d := &appsv1.Deployment{}
				if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "redis-prev-cli-pr"}, d); err == nil {
					d.Status.Replicas = 1
					d.Status.UpdatedReplicas = 1
					d.Status.ReadyReplicas = 1
					d.Status.AvailableReplicas = 1
					d.Status.ObservedGeneration = d.Generation
					if k8sClient.Status().Update(context.Background(), d) == nil {
						markedRedis = true
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	out, _, err = runCLI(t,
		"--kubeconfig", kubeconfig,
		"--namespace", ns,
		"--json",
		"up", "cli-pr",
		"--service", "api",
		"--image", "ghcr.io/org/api:cli-v1",
		"--http-route", "api-route",
		"--base-domain", "staging.example.com",
		"--redis-mode", "ephemeral",
		"--env", "FOO=bar",
		"--unset-env", "OLD_FLAG",
		"--ttl", "4h",
		"--wait",
		"--timeout", "20s",
	)
	<-readyDone
	if err != nil {
		t.Fatalf("klados up failed: out=%q err=%v", out, err)
	}
	var upSummary cli.PreviewSummary
	if err := json.Unmarshal([]byte(out), &upSummary); err != nil {
		t.Fatalf("unmarshal klados up json: %v (raw=%q)", err, out)
	}
	if upSummary.Phase != previewv1alpha1.PhaseReady || upSummary.RedisService == "" {
		t.Fatalf("unexpected up summary: %+v", upSummary)
	}

	// 3) klados status (text & JSON)
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "status", "cli-pr")
	if err != nil {
		t.Fatalf("klados status failed: %v", err)
	}
	for _, want := range []string{"Preview:", "Phase:", "Ready", "URL:", "Header:", "Curl:", "Redis:", "Expires:"} {
		if !strings.Contains(out, want) {
			t.Errorf("klados status output missing %q:\n%s", want, out)
		}
	}

	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "--json", "status", "cli-pr")
	if err != nil || !strings.Contains(out, `"name": "cli-pr"`) {
		t.Fatalf("klados status --json failed: out=%q err=%v", out, err)
	}

	// 4) klados up multi-service with --swap, --unified-subdomain, --baggage (text output)
	out, _, err = runCLI(t,
		"--kubeconfig", kubeconfig,
		"--namespace", ns,
		"up", "cli-multi",
		"--swap", "api=ghcr.io/org/api:v2,route=api-route,mesh",
		"--swap", "web=ghcr.io/org/web:v2,route=web-route",
		"--unified-subdomain",
		"--baggage",
		"--base-domain", "staging.example.com",
		"--no-pg",
		"--no-redis",
	)
	if err != nil {
		t.Fatalf("klados up multi-service failed: out=%q err=%v", out, err)
	}
	if !strings.Contains(out, "Services:") {
		t.Errorf("expected multi-service human summary, got:\n%s", out)
	}

	// 5) klados list (table & JSON)
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "list")
	if err != nil {
		t.Fatalf("klados list failed: %v", err)
	}
	if !strings.Contains(out, "cli-pr") || !strings.Contains(out, "cli-multi") {
		t.Errorf("klados list missing previews:\n%s", out)
	}
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "--json", "list")
	if err != nil {
		t.Fatalf("klados list --json failed: %v", err)
	}
	var listSummaries []cli.PreviewSummary
	if err := json.Unmarshal([]byte(out), &listSummaries); err != nil || len(listSummaries) != 2 {
		t.Fatalf("expected 2 summaries from klados list --json, got len=%d err=%v", len(listSummaries), err)
	}

	// 6) klados renew (text & JSON + invalid ttl)
	if _, _, err := runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "renew", "cli-pr", "--ttl", "notaduration"); err == nil {
		t.Fatalf("expected error on invalid --ttl")
	}
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "renew", "cli-pr", "--ttl", "12h")
	if err != nil || !strings.Contains(out, "Renewed PreviewEnvironment") {
		t.Fatalf("klados renew text failed: out=%q err=%v", out, err)
	}
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "--json", "renew", "cli-pr", "--ttl", "24h")
	if err != nil || !strings.Contains(out, `"ttl": "24h"`) {
		t.Fatalf("klados renew --json failed: out=%q err=%v", out, err)
	}
	cur := &previewv1alpha1.PreviewEnvironment{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "cli-pr"}, cur); err != nil {
		t.Fatalf("get renewed preview: %v", err)
	}
	if cur.Spec.TTL != "24h" || cur.Annotations["klados.io/renewed-at"] == "" {
		t.Errorf("expected TTL=24h and renewed-at annotation, got ttl=%q ann=%v", cur.Spec.TTL, cur.Annotations)
	}

	// 7) klados logs when no pods exist returns clear error
	if _, _, err := runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "logs", "cli-pr"); err == nil || !strings.Contains(err.Error(), "no pods found") {
		t.Fatalf("expected 'no pods found' from klados logs, got err=%v", err)
	}

	// 8) klados down --wait cleans up both previews via live controller finalizer
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "--json", "down", "cli-pr", "--wait", "--timeout", "20s")
	if err != nil || !strings.Contains(out, `"deleted"`) {
		t.Fatalf("klados down --wait --json failed: out=%q err=%v", out, err)
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "cli-pr"}, cur); !apierrors.IsNotFound(err) {
		t.Fatalf("expected cli-pr deleted after klados down --wait, err=%v", err)
	}

	// Idempotent second down call
	out, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "down", "cli-pr")
	if err != nil || !strings.Contains(out, "already deleted") {
		t.Fatalf("expected idempotent 'already deleted' message, got out=%q err=%v", out, err)
	}

	// Clean up cli-multi
	_, _, err = runCLI(t, "--kubeconfig", kubeconfig, "--namespace", ns, "down", "cli-multi", "--wait", "--timeout", "20s")
	if err != nil {
		t.Fatalf("klados down cli-multi failed: %v", err)
	}
	// Ensure namespace has no lingering PreviewEnvironments
	list := &previewv1alpha1.PreviewEnvironmentList{}
	if err := k8sClient.List(ctx, list); err == nil {
		for _, item := range list.Items {
			if item.Namespace == ns && item.DeletionTimestamp.IsZero() {
				t.Errorf("unexpected lingering preview %s in %s", item.Name, ns)
			}
		}
	}
	_ = metav1.Now()
}
