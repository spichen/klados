package ephemeral

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add clientgo scheme: %v", err)
	}
	if err := previewv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add klados scheme: %v", err)
	}
	return s
}

func TestProvisionAll_OpenBaoSelfInitAndSecretHygiene(t *testing.T) {
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	ctx := context.Background()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "staging", UID: "uid-42"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}

	uid := int64(100)
	specs := []previewv1alpha1.EphemeralServiceSpec{
		{
			Name:              "openbao",
			Image:             "openbao/openbao:2",
			Port:              8200,
			ReadinessPath:     "/v1/sys/health",
			Args:              []string{"server", "-config=/openbao/config/config.hcl"},
			GeneratedSecrets:  []string{"root_token"},
			AllowedNamespaces: []string{"external-secrets"},
			ConfigMountPath:   "/openbao/config",
			RunAsUser:         &uid,
			Env: []previewv1alpha1.EnvVarOverride{
				{Name: "BAO_DEV_ROOT_TOKEN_ID", Value: "{{.GeneratedSecret.root_token}}"},
				{Name: "PREVIEW_TAG", Value: "prev-{{.PreviewName}}"},
				{Name: "PG_CONN", Value: "{{.PostgresURL}}"},
			},
			ConfigFiles: map[string]string{
				"config.hcl": `connection_url = "postgresql://{{.PostgresUser}}:{{.PostgresPassword}}@{{.PostgresHost}}:{{.PostgresPort}}/{{.PostgresDatabase}}"\ntoken = "{{.GeneratedSecret.root_token}}"`,
			},
			InjectEnv: map[string]string{
				"VAULT_ADDR":  "{{.ServiceURL}}",
				"VAULT_TOKEN": "{{.GeneratedSecret.root_token}}",
			},
		},
	}

	tctx := TemplateContext{
		PreviewName:       "pr-42",
		BaseNamespace:     "staging",
		PreviewSecretName: preview.SecretName(),
		PostgresURL:       "postgresql://app:s3cr3t@pg-prev:5432/prev_pr_42",
		PostgresHost:      "pg-prev",
		PostgresPort:      "5432",
		PostgresDatabase:  "prev_pr_42",
		PostgresUser:      "app",
		PostgresPassword:  "s3cr3t",
	}

	prov := NewProvisioner(scheme, &poddefaults.Config{
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
	})

	results, err := prov.ProvisionAll(ctx, c, preview, specs, tctx)
	if err != nil {
		t.Fatalf("ProvisionAll failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	res := results[0]
	if res.Ready {
		t.Fatalf("expected Ready=false before deployment status ready")
	}
	if res.GeneratedSecrets["root_token"] == "" {
		t.Fatalf("expected generated root_token")
	}
	rootTok := res.GeneratedSecrets["root_token"]
	if res.InjectEnv["VAULT_ADDR"] != "http://eph-prev-pr-42-openbao:8200" {
		t.Fatalf("unexpected VAULT_ADDR: %q", res.InjectEnv["VAULT_ADDR"])
	}
	if res.InjectEnv["VAULT_TOKEN"] != rootTok {
		t.Fatalf("expected VAULT_TOKEN to match generated root_token")
	}

	// Verify config containing secret placeholders was stored as a Secret (not ConfigMap).
	cfgName := ConfigResourceName("pr-42", "openbao")
	cfgSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: cfgName}, cfgSec); err != nil {
		t.Fatalf("expected config Secret %s: %v", cfgName, err)
	}
	renderedCfg := string(cfgSec.Data["config.hcl"])
	if !strings.Contains(renderedCfg, "s3cr3t@pg-prev:5432/prev_pr_42") || !strings.Contains(renderedCfg, rootTok) {
		t.Fatalf("config Secret did not render placeholders properly: %s", renderedCfg)
	}
	cfgCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: cfgName}, cfgCM); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no plaintext ConfigMap when secret placeholders are used")
	}

	// Verify Deployment projects secret env vars via SecretKeyRef (no plaintext secrets in PodSpec!).
	depName := ResourceName("pr-42", "openbao")
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: depName}, dep); err != nil {
		t.Fatalf("get Deployment: %v", err)
	}
	ctr := dep.Spec.Template.Spec.Containers[0]
	if ctr.ReadinessProbe == nil || ctr.ReadinessProbe.HTTPGet == nil || ctr.ReadinessProbe.HTTPGet.Path != "/v1/sys/health" {
		t.Fatalf("expected HTTP readiness probe /v1/sys/health, got %#v", ctr.ReadinessProbe)
	}
	for _, ev := range ctr.Env {
		if ev.Name == "BAO_DEV_ROOT_TOKEN_ID" {
			if ev.Value != "" || ev.ValueFrom == nil || ev.ValueFrom.SecretKeyRef == nil || ev.ValueFrom.SecretKeyRef.Key != "root_token" {
				t.Fatalf("expected BAO_DEV_ROOT_TOKEN_ID projected via SecretKeyRef root_token, got %#v", ev)
			}
		}
		if ev.Name == "PG_CONN" {
			if ev.Value != "" || ev.ValueFrom == nil || ev.ValueFrom.SecretKeyRef == nil || ev.ValueFrom.SecretKeyRef.Key != "_env_PG_CONN" {
				t.Fatalf("expected PG_CONN projected via SecretKeyRef _env_PG_CONN, got %#v", ev)
			}
		}
		if ev.Name == "PREVIEW_TAG" && ev.Value != "prev-pr-42" {
			t.Fatalf("unexpected PREVIEW_TAG: %q", ev.Value)
		}
	}

	// Verify NetworkPolicy allows both preview pods and external-secrets namespace.
	np := &networkingv1.NetworkPolicy{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: depName}, np); err != nil {
		t.Fatalf("get NetworkPolicy: %v", err)
	}
	if len(np.Spec.Ingress) != 1 || len(np.Spec.Ingress[0].From) != 2 {
		t.Fatalf("expected 2 ingress peers (preview pods + external-secrets ns), got %#v", np.Spec.Ingress)
	}
	if np.Spec.Ingress[0].From[1].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "external-secrets" {
		t.Fatalf("expected external-secrets namespace peer, got %#v", np.Spec.Ingress[0].From[1])
	}

	// Mark Deployment ready and re-reconcile -> generated secret must be preserved!
	dep.Status.ReadyReplicas = 1
	dep.Status.UpdatedReplicas = 1
	if err := c.Status().Update(ctx, dep); err != nil {
		t.Fatalf("update status: %v", err)
	}

	results2, err := prov.ProvisionAll(ctx, c, preview, specs, tctx)
	if err != nil {
		t.Fatalf("second ProvisionAll failed: %v", err)
	}
	if !results2[0].Ready {
		t.Fatalf("expected Ready=true after deployment ready")
	}
	if results2[0].GeneratedSecrets["root_token"] != rootTok {
		t.Fatalf("expected generated root_token to persist across reconciles")
	}

	// Removing ephemeral service from spec prunes all its resources.
	if _, err := prov.ProvisionAll(ctx, c, preview, nil, tctx); err != nil {
		t.Fatalf("prune ProvisionAll failed: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: depName}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Deployment to be pruned")
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: AuthSecretName("pr-42", "openbao")}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected auth Secret to be pruned")
	}
}

func TestProvisionAll_PlainConfigMapAndTCPProbe(t *testing.T) {
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	ctx := context.Background()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-7", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}

	noNP := false
	specs := []previewv1alpha1.EphemeralServiceSpec{
		{
			Name:          "minio",
			Image:         "minio/minio:latest",
			Port:          9000,
			ExtraPorts:    []previewv1alpha1.EphemeralServicePort{{Name: "console", Port: 9001}},
			NetworkPolicy: &noNP,
			ConfigFiles: map[string]string{
				"env.txt": "PREVIEW={{.PreviewName}}",
			},
		},
	}

	prov := NewProvisioner(scheme, nil)
	if _, err := prov.ProvisionAll(ctx, c, preview, specs, TemplateContext{PreviewName: "pr-7", BaseNamespace: "staging"}); err != nil {
		t.Fatalf("ProvisionAll failed: %v", err)
	}

	// Non-secret configFiles should be stored in a ConfigMap.
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ConfigResourceName("pr-7", "minio")}, cm); err != nil {
		t.Fatalf("expected ConfigMap: %v", err)
	}
	if cm.Data["env.txt"] != "PREVIEW=pr-7" {
		t.Fatalf("unexpected ConfigMap data: %#v", cm.Data)
	}

	// NetworkPolicy disabled -> should not exist.
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ResourceName("pr-7", "minio")}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no NetworkPolicy when networkPolicy=false")
	}

	// TeardownAll cleans up everything.
	if err := prov.TeardownAll(ctx, c, preview); err != nil {
		t.Fatalf("TeardownAll failed: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ResourceName("pr-7", "minio")}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Service deleted on TeardownAll")
	}
}
