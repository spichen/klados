package cli

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestLoadDevConfigAndPlanGeneration(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "apps", "api")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}

	cfgYAML := `
namespace: staging
routing:
  mode: proxy
  proxyDomain: preview.example.com
  baggage: true
postgres:
  cluster: main-pg
  mode: ephemeral-schema
  copyMode: schema
redis:
  mode: ephemeral
services:
  web:
    dir: apps/web
    command: ["pnpm", "dev"]
    ports:
      - remote: 3000
        local: 5173
  api:
    dir: apps/api
    command: ["pnpm", "dev"]
    ports:
      - remote: 8080
        local: 3000
    forwards:
      - name: billing
        host: billing.staging.svc
        port: 8080
    extraEnv:
      LOG_LEVEL: debug
  substrate-backend:
    mode: sync
    dir: apps/substrate-backend
    sync:
      image: ghcr.io/org/go-dev:1.26
      workDir: /workspace
      command: ["air"]
      cachePvcSize: 2Gi
      debugPorts: [2345]
      ignore: ["tmp"]
`
	cfgPath := filepath.Join(root, "klados.yaml")
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	found := FindDevConfigFile(nested)
	if found != cfgPath {
		t.Fatalf("expected FindDevConfigFile to locate %q, got %q", cfgPath, found)
	}

	cfg, err := LoadDevConfig(found)
	if err != nil {
		t.Fatalf("LoadDevConfig: %v", err)
	}
	if cfg.Namespace != "staging" || len(cfg.Services) != 3 {
		t.Fatalf("unexpected loaded config: ns=%q services=%d", cfg.Namespace, len(cfg.Services))
	}

	plans, err := buildDevServicePlans(devPlanInputs{
		devCfg:       cfg,
		serviceNames: []string{"api,substrate-backend"},
	})
	if err != nil {
		t.Fatalf("buildDevServicePlans: %v", err)
	}
	if len(plans) != 2 {
		t.Fatalf("expected 2 plans, got %d", len(plans))
	}
	if plans[0].Override.Dev.EffectiveMode() != previewv1alpha1.DevModeTunnel || plans[0].PortMap[8080] != 3000 {
		t.Fatalf("unexpected api plan: %+v", plans[0])
	}
	if plans[0].WorkDir != nested {
		t.Fatalf("expected resolved dir %q, got %q", nested, plans[0].WorkDir)
	}
	if plans[1].Override.Dev.EffectiveMode() != previewv1alpha1.DevModeSync || plans[1].Override.Dev.Sync.Image != "ghcr.io/org/go-dev:1.26" {
		t.Fatalf("unexpected sync plan: %+v", plans[1])
	}

	spec := buildDevPreviewSpec(devSpecInputs{
		baseNS: "staging",
		devCfg: cfg,
		plans:  plans,
	})
	if spec.Routing == nil || spec.Routing.Mode != previewv1alpha1.RoutingModeProxy || !spec.Routing.UseBaggage {
		t.Fatalf("unexpected routing spec: %+v", spec.Routing)
	}
	if spec.Postgres == nil || spec.Postgres.ClusterRef != "main-pg" || spec.Postgres.Mode != previewv1alpha1.PostgresModeEphemeralSchema {
		t.Fatalf("unexpected postgres spec: %+v", spec.Postgres)
	}
}

func TestUpsertDevPreviewIncrementalMergeVsReplace(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	existing := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "alice", Namespace: "app"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "app",
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "api",
					Dev:           &previewv1alpha1.ServiceDevSpec{Enabled: true, Mode: previewv1alpha1.DevModeTunnel},
				},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).Build()
	key := types.NamespacedName{Namespace: "app", Name: "alice"}

	// Second terminal attaches "worker" without --replace -> must preserve "api"!
	desired := previewv1alpha1.PreviewEnvironmentSpec{
		BaseNamespace: "app",
		Services: []previewv1alpha1.ServiceOverride{
			{
				TargetService: "worker",
				Dev:           &previewv1alpha1.ServiceDevSpec{Enabled: true, Mode: previewv1alpha1.DevModeTunnel},
			},
		},
	}
	updated, err := upsertDevPreview(ctx, c, key, desired, false, 10*time.Second)
	if err != nil {
		t.Fatalf("upsertDevPreview merge: %v", err)
	}
	if len(updated.Spec.Services) != 2 || updated.Spec.Services[0].TargetService != "api" || updated.Spec.Services[1].TargetService != "worker" {
		t.Fatalf("expected merged services [api, worker], got %+v", updated.Spec.Services)
	}

	// With replace=true -> replaces spec.services cleanly.
	replaced, err := upsertDevPreview(ctx, c, key, desired, true, 10*time.Second)
	if err != nil {
		t.Fatalf("upsertDevPreview replace: %v", err)
	}
	if len(replaced.Spec.Services) != 1 || replaced.Spec.Services[0].TargetService != "worker" {
		t.Fatalf("expected replaced services [worker], got %+v", replaced.Spec.Services)
	}
}

func TestPortAndForwardParsersAndDotEnv(t *testing.T) {
	pm, err := parsePortMapping("8080:3000")
	if err != nil || pm.Remote != 8080 || pm.Local != 3000 {
		t.Fatalf("unexpected port mapping: %+v err=%v", pm, err)
	}
	pmSame, err := parsePortMapping("5173")
	if err != nil || pmSame.Remote != 5173 || pmSame.Local != 5173 {
		t.Fatalf("unexpected single port mapping: %+v err=%v", pmSame, err)
	}
	if _, err := parsePortMapping("bad"); err == nil {
		t.Fatalf("expected invalid port mapping error")
	}

	fw, err := parseForwardFlag("18080:billing.app.svc:8080")
	if err != nil || fw.LocalPort != 18080 || fw.Host != "billing.app.svc" || fw.Port != 8080 {
		t.Fatalf("unexpected forward: %+v err=%v", fw, err)
	}
	fwAuto, err := parseForwardFlag("redis-prev:6379")
	if err != nil || fwAuto.LocalPort != 0 || fwAuto.Host != "redis-prev" || fwAuto.Port != 6379 {
		t.Fatalf("unexpected auto forward: %+v err=%v", fwAuto, err)
	}

	envPath := filepath.Join(t.TempDir(), ".env.klados")
	if err := writeDotEnvFile(envPath, map[string]string{
		"DATABASE_URL": "postgres://u:p@127.0.0.1:54321/app",
		"GREETING":     "hello world",
	}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatal(err)
	}
	content := string(data)
	if !strings.Contains(content, "DATABASE_URL=postgres://u:p@127.0.0.1:54321/app\n") || !strings.Contains(content, `GREETING="hello world"`) {
		t.Fatalf("unexpected .env content:\n%s", content)
	}

	merged := mergeHostAndPreviewEnv([]string{"PATH=/usr/local/bin", "DATABASE_URL=old"}, map[string]string{
		"PATH":         "/pod/bin",
		"DATABASE_URL": "postgres://127.0.0.1:54321/preview",
	})
	joined := strings.Join(merged, "\n")
	if !strings.Contains(joined, "PATH=/usr/local/bin") || !strings.Contains(joined, "DATABASE_URL=postgres://127.0.0.1:54321/preview") {
		t.Fatalf("unexpected merged env:\n%s", joined)
	}
}
