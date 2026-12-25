//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func applyYAMLManifestInNamespace(t *testing.T, relPath, targetNS string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", relPath))
	if err != nil {
		t.Fatalf("read %s: %v", relPath, err)
	}
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	for {
		var u unstructured.Unstructured
		if err := dec.Decode(&u); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode %s: %v", relPath, err)
		}
		if len(u.Object) == 0 {
			continue
		}
		// Skip Namespace/Gateway (Gateway CRD is not installed in envtest, and each test uses an isolated namespace).
		if u.GetKind() == "Namespace" || u.GetKind() == "Gateway" {
			continue
		}
		if u.GetNamespace() != "" {
			u.SetNamespace(targetNS)
		}
		if err := k8sClient.Create(context.Background(), &u); err != nil {
			t.Fatalf("apply %s (%s/%s): %v", relPath, u.GetKind(), u.GetName(), err)
		}
	}
}

func TestIntegration_NxMonorepoManifestsAndServiceProfileExpansion(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "nx-mono")

	// Apply the exact Nx monorepo staging baseline, ServiceProfiles, and KladosPolicy used in kind E2E!
	applyYAMLManifestInNamespace(t, "examples/nx-monorepo/k8s/staging-baseline.yaml", ns)
	applyYAMLManifestInNamespace(t, "examples/nx-monorepo/k8s/service-profiles.yaml", ns)
	applyYAMLManifestInNamespace(t, "examples/nx-monorepo/k8s/policies.yaml", ns)

	// 1) Guardrail: cloneable=false IAM ServiceProfile must reject cloning.
	badIAM := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "nx-bad-iam", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "iam",
			Image:         "klados-nx/api:pr-42",
		},
	}
	if err := k8sClient.Create(ctx, badIAM); err != nil {
		t.Fatalf("create bad-iam preview: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), badIAM) })
	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "nx-bad-iam"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseFailed {
			return fmt.Errorf("expected nx-bad-iam PhaseFailed, got %s", cur.Status.Phase)
		}
		return nil
	})

	// 2) Run the exact multi-service CLI command from deploy/kind/e2e-test.sh!
	kc := writeEnvtestKubeconfig(t)
	_, _, err := runCLI(t,
		"--kubeconfig", kc,
		"--namespace", ns,
		"up", "nx-pr-42",
		"--swap", "web=klados-nx/web:pr-42",
		"--swap", "api=klados-nx/api:pr-42",
		"--unified-subdomain",
		"--baggage",
		"--rewrite-service-urls",
		"--base-domain", "staging.local",
		"--proxy-domain", "preview.staging.local",
		"--env", "SWEEP_ENABLED=true",
		"--ttl", "1h",
	)
	if err != nil {
		t.Fatalf("klados up nx-pr-42 failed: %v", err)
	}

	// Mark ephemeral Postgres -> init Job -> ephemeral Redis -> preProvision hook Job -> 3 expanded Deployments Ready!
	markDeploymentReady(t, ns, "pg-ephem-nx-pr-42", 1)
	eventually(t, 15*time.Second, func() error {
		j := &batchv1.Job{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "prev-pg-init-nx-pr-42"}, j); err != nil {
			return err
		}
		j.Status.Succeeded = 1
		return k8sClient.Status().Update(ctx, j)
	})
	markDeploymentReady(t, ns, "redis-prev-nx-pr-42", 1)

	// Simulate preProvision hook writing SEED_TAG into hook output secret & succeeding.
	if err := k8sClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "prev-nx-pr-42-hook-outputs", Namespace: ns},
		Data:       map[string][]byte{"SEED_TAG": []byte("nx-seeded-nx-pr-42")},
	}); err != nil {
		t.Fatalf("create hook output secret: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		j := &batchv1.Job{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "prev-hook-pre-nx-pr-42-seed-nx"}, j); err != nil {
			return err
		}
		j.Status.Succeeded = 1
		return k8sClient.Status().Update(ctx, j)
	})

	// All 3 expanded workloads (web, api, worker) must be created!
	for _, dep := range []string{"web-nx-pr-42", "api-nx-pr-42", "worker-nx-pr-42"} {
		markDeploymentReady(t, ns, dep, 1)
	}

	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "nx-pr-42"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseReady {
			return fmt.Errorf("expected nx-pr-42 Ready, got %s", cur.Status.Phase)
		}
		// Verify locked SWEEP_ENABLED=false won over caller's --env SWEEP_ENABLED=true on api and worker!
		for _, depName := range []string{"api-nx-pr-42", "worker-nx-pr-42"} {
			d := &appsv1.Deployment{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: depName}, d); err != nil {
				return err
			}
			val := ""
			for _, ev := range d.Spec.Template.Spec.Containers[0].Env {
				if ev.Name == "SWEEP_ENABLED" {
					val = ev.Value
				}
			}
			if val != "false" {
				return fmt.Errorf("expected locked SWEEP_ENABLED=false on %s, got %q", depName, val)
			}
		}
		// Verify cloned api-config rendered HookOutput & PreviewName
		cms := &corev1.ConfigMapList{}
		if err := k8sClient.List(ctx, cms); err != nil {
			return err
		}
		foundCM := false
		for _, cm := range cms.Items {
			if cm.Namespace == ns && strings.Contains(cm.Name, "api-config") &&
				strings.Contains(cm.Data["config.json"], `"seedTag":"nx-seeded-nx-pr-42"`) &&
				strings.Contains(cm.Data["config.json"], `"previewName":"nx-pr-42"`) {
				foundCM = true
			}
		}
		if !foundCM {
			return fmt.Errorf("expected rendered api-config ConfigMap for nx-pr-42")
		}
		// Verify GAMMA mesh route for api + header routes exist
		for _, rt := range []string{"web-route-hdr-nx-pr-42", "api-route-hdr-nx-pr-42", "api-mesh-nx-pr-42"} {
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: rt}, &gatewayv1.HTTPRoute{}); err != nil {
				return err
			}
		}
		return nil
	})

	// Teardown via CLI -> succeed postTeardown hook Job -> verify complete cleanup!
	downDone := make(chan error, 1)
	go func() {
		_, _, downErr := runCLI(t, "--kubeconfig", kc, "--namespace", ns, "down", "nx-pr-42", "--wait", "--timeout", "20s")
		downDone <- downErr
	}()
	eventually(t, 15*time.Second, func() error {
		j := &batchv1.Job{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "prev-hook-post-nx-pr-42-cleanup-nx"}, j); err != nil {
			return err
		}
		j.Status.Succeeded = 1
		return k8sClient.Status().Update(ctx, j)
	})
	if err := <-downDone; err != nil {
		t.Fatalf("klados down nx-pr-42 failed: %v", err)
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "nx-pr-42"}, &previewv1alpha1.PreviewEnvironment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected nx-pr-42 deleted, err=%v", err)
	}
}
