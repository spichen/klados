package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/tunnel"
)

func TestReconcileDevModeTunnelAndSyncAndTeardown(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "app"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec: corev1.PodSpec{
					ServiceAccountName: "api-sa",
					InitContainers: []corev1.Container{
						{Name: "migrate", Image: "ghcr.io/org/api:v1", Command: []string{"migrate"}},
					},
					Containers: []corev1.Container{
						{
							Name:  "api",
							Image: "ghcr.io/org/api:v1",
							Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
							Env: []corev1.EnvVar{
								{Name: "APP_MODE", Value: "prod"},
								{Name: "DATABASE_URL", Value: "postgres://base@base-pg:5432/app"},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "cfg", MountPath: "/etc/api"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "api-cfg"}}}},
					},
				},
			},
		},
	}
	baseSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "app"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "api"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("http")}},
		},
	}

	workerDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "backend", Namespace: "app"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "backend"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "backend"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "backend", Image: "ghcr.io/org/backend:v1", Ports: []corev1.ContainerPort{{ContainerPort: 9000}}},
					},
				},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-alice", Namespace: "app", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "app",
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "api",
					Dev: &previewv1alpha1.ServiceDevSpec{
						Enabled: true,
						Mode:    previewv1alpha1.DevModeTunnel,
					},
				},
				{
					TargetService: "backend",
					Dev: &previewv1alpha1.ServiceDevSpec{
						Enabled: true,
						Mode:    previewv1alpha1.DevModeSync,
						Sync: &previewv1alpha1.DevSyncSpec{
							Image:        "ghcr.io/org/go-dev:1.26",
							WorkDir:      "/workspace",
							Command:      []string{"air"},
							CachePVCSize: "2Gi",
						},
					},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baseDeploy, baseSvc, workerDeploy, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{
			AllowedImageRegistries: []string{"ghcr.io/org/"},
			RequireImageAllowlist:  true,
			BlockDevFileExport:     true,
			RedactDevEnvKeys:       []string{"*_MASTER_KEY"},
		},
		PodDefaults: &poddefaults.Config{
			TunnelImage: "internal.registry/klados-tunnel:v1",
		},
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "app", Name: "dev-alice"}}
	// First reconcile attaches finalizer + random header token.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	// Second reconcile creates workloads + dev-auth Secret.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}

	// Verify dev-auth Secret created with 64-char hex token.
	authSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "app", Name: preview.DevAuthSecretName()}, authSec); err != nil {
		t.Fatalf("expected dev-auth secret: %v", err)
	}
	if len(authSec.StringData[DevAuthSecretTokenKey]) != 64 && len(authSec.Data[DevAuthSecretTokenKey]) != 64 {
		t.Fatalf("expected 64-char hex dev token, got stringData=%d data=%d", len(authSec.StringData[DevAuthSecretTokenKey]), len(authSec.Data[DevAuthSecretTokenKey]))
	}

	// Verify tunnel Deployment for "api".
	apiPrev := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "app", Name: "api-dev-alice"}, apiPrev); err != nil {
		t.Fatalf("get api-dev-alice: %v", err)
	}
	if apiPrev.Spec.Template.Labels["klados.io/dev-mode"] != "tunnel" {
		t.Fatalf("expected dev-mode=tunnel label, got %v", apiPrev.Spec.Template.Labels)
	}
	if apiPrev.Spec.Template.Spec.ServiceAccountName != "api-sa" {
		t.Fatalf("expected ServiceAccountName preserved, got %q", apiPrev.Spec.Template.Spec.ServiceAccountName)
	}
	if len(apiPrev.Spec.Template.Spec.InitContainers) != 1 {
		t.Fatalf("expected migration initContainer preserved by default")
	}
	ctr := apiPrev.Spec.Template.Spec.Containers[0]
	if ctr.Image != "internal.registry/klados-tunnel:v1" {
		t.Fatalf("expected operator tunnel image, got %q", ctr.Image)
	}
	if ctr.SecurityContext == nil || ctr.SecurityContext.RunAsNonRoot == nil || !*ctr.SecurityContext.RunAsNonRoot || !*ctr.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("expected hardened non-root read-only SecurityContext on tunnel container")
	}
	if ctr.ReadinessProbe == nil || ctr.ReadinessProbe.HTTPGet == nil || ctr.ReadinessProbe.HTTPGet.Port.IntVal != tunnel.DefaultProbePort {
		t.Fatalf("expected tunnel readiness probe on port %d", tunnel.DefaultProbePort)
	}
	envByName := map[string]corev1.EnvVar{}
	for _, ev := range ctr.Env {
		envByName[ev.Name] = ev
	}
	if envByName["APP_MODE"].Value != "prod" {
		t.Fatalf("expected baseline APP_MODE env preserved, got %q", envByName["APP_MODE"].Value)
	}
	if envByName["KLADOS_TUNNEL_PORTS"].Value != "8080" {
		t.Fatalf("expected KLADOS_TUNNEL_PORTS=8080, got %q", envByName["KLADOS_TUNNEL_PORTS"].Value)
	}
	if envByName["KLADOS_TUNNEL_MOUNT_PATHS"].Value != "/etc/api" {
		t.Fatalf("expected KLADOS_TUNNEL_MOUNT_PATHS=/etc/api, got %q", envByName["KLADOS_TUNNEL_MOUNT_PATHS"].Value)
	}
	if envByName["KLADOS_TUNNEL_BLOCK_FILE_EXPORT"].Value != "true" {
		t.Fatalf("expected KLADOS_TUNNEL_BLOCK_FILE_EXPORT=true")
	}
	if envByName["KLADOS_TUNNEL_REDACT_ENV"].Value != "*_MASTER_KEY" {
		t.Fatalf("expected KLADOS_TUNNEL_REDACT_ENV=*_MASTER_KEY, got %q", envByName["KLADOS_TUNNEL_REDACT_ENV"].Value)
	}
	if envByName["KLADOS_TUNNEL_TOKEN"].ValueFrom == nil || envByName["KLADOS_TUNNEL_TOKEN"].ValueFrom.SecretKeyRef.Name != preview.DevAuthSecretName() {
		t.Fatalf("expected KLADOS_TUNNEL_TOKEN secretKeyRef to %s", preview.DevAuthSecretName())
	}

	// Verify sync Deployment for "backend" + sidecar + cache PVC.
	bePrev := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "app", Name: "backend-dev-alice"}, bePrev); err != nil {
		t.Fatalf("get backend-dev-alice: %v", err)
	}
	if len(bePrev.Spec.Template.Spec.Containers) != 2 {
		t.Fatalf("expected 2 containers (app + klados-tunnel sidecar), got %d", len(bePrev.Spec.Template.Spec.Containers))
	}
	appCtr := bePrev.Spec.Template.Spec.Containers[0]
	sidecar := bePrev.Spec.Template.Spec.Containers[1]
	if appCtr.Image != "ghcr.io/org/go-dev:1.26" || len(appCtr.Command) != 1 || appCtr.Command[0] != "air" || appCtr.WorkingDir != "/workspace" {
		t.Fatalf("unexpected sync app container: img=%q cmd=%v workDir=%q", appCtr.Image, appCtr.Command, appCtr.WorkingDir)
	}
	if sidecar.Name != DevTunnelSidecarName || sidecar.Image != "internal.registry/klados-tunnel:v1" {
		t.Fatalf("unexpected sync sidecar: name=%q img=%q", sidecar.Name, sidecar.Image)
	}
	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := c.List(ctx, pvcList); err != nil || len(pvcList.Items) != 1 {
		t.Fatalf("expected 1 dev sync cache PVC, got %d err=%v", len(pvcList.Items), err)
	}

	// Verify ServiceStatus reports DevMode, DevPorts, DevSecretName.
	updated := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Status.Services) != 2 {
		t.Fatalf("expected 2 service statuses, got %d", len(updated.Status.Services))
	}
	if updated.Status.Services[0].DevMode != previewv1alpha1.DevModeTunnel || len(updated.Status.Services[0].DevPorts) != 1 || updated.Status.Services[0].DevPorts[0] != 8080 {
		t.Fatalf("unexpected api ServiceStatus: %+v", updated.Status.Services[0])
	}
	if updated.Status.Services[1].DevMode != previewv1alpha1.DevModeSync || updated.Status.Services[1].DevSecretName != preview.DevAuthSecretName() {
		t.Fatalf("unexpected backend ServiceStatus: %+v", updated.Status.Services[1])
	}
}

func TestDevModePolicyEnforcementAndProfileMerge(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	allowFalse := false
	polDeny := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-dev", Namespace: "prod"},
		Spec: previewv1alpha1.KladosPolicySpec{
			AllowedImageRegistries: []string{"ghcr.io/org/"},
			AllowDevMode:           &allowFalse,
		},
	}
	previewDeny := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "alice", Namespace: "prod"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "prod",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api", Dev: &previewv1alpha1.ServiceDevSpec{Enabled: true}},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(polDeny).Build()
	p := &PolicyConfig{RequireImageAllowlist: true}
	if reason, err := p.ValidateResolved(ctx, c, previewDeny, nil); err == nil || reason != "DevModeDenied" {
		t.Fatalf("expected DevModeDenied, got reason=%q err=%v", reason, err)
	}

	// BlockDevSyncMode denies sync while allowing tunnel; bad dev.sync.image denied by allowlist.
	polSyncBlock := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-sync", Namespace: "dev"},
		Spec: previewv1alpha1.KladosPolicySpec{
			AllowedImageRegistries: []string{"ghcr.io/org/"},
			BlockDevSyncMode:       true,
		},
	}
	previewSync := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "alice", Namespace: "dev"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "dev",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api", Dev: &previewv1alpha1.ServiceDevSpec{Enabled: true, Mode: previewv1alpha1.DevModeSync}},
			},
		},
	}
	c2 := fake.NewClientBuilder().WithScheme(scheme).WithObjects(polSyncBlock).Build()
	if reason, err := p.ValidateResolved(ctx, c2, previewSync, nil); err == nil || reason != "DevSyncModeDenied" {
		t.Fatalf("expected DevSyncModeDenied, got reason=%q err=%v", reason, err)
	}

	// Untrusted dev.sync.image rejected even when sync mode is allowed.
	previewBadImg := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "bob", Namespace: "dev"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "dev",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api", Dev: &previewv1alpha1.ServiceDevSpec{
					Enabled: true,
					Mode:    previewv1alpha1.DevModeSync,
					Sync:    &previewv1alpha1.DevSyncSpec{Image: "evil.io/miner:latest"},
				}},
			},
		},
	}
	pAllow := &PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/org/"}, RequireImageAllowlist: true}
	if reason, err := pAllow.ValidateResolved(ctx, nil, previewBadImg, nil); err == nil || reason != "ImageNotAllowed" || !strings.Contains(err.Error(), "dev.sync.image") {
		t.Fatalf("expected ImageNotAllowed for dev.sync.image, got reason=%q err=%v", reason, err)
	}

	// Profile dev defaults merge cleanly when caller enables dev mode.
	merged := mergeServiceWithProfileWorkload(
		previewv1alpha1.ServiceOverride{
			TargetService: "api",
			Dev:           &previewv1alpha1.ServiceDevSpec{Enabled: true},
		},
		previewv1alpha1.ServiceProfileWorkload{
			TargetService: "api-server",
			Dev: &previewv1alpha1.ServiceDevSpec{
				Ports: []int32{8080, 9090},
				Forwards: []previewv1alpha1.DevForwardSpec{
					{Name: "billing", Host: "billing.app.svc", Port: 8080},
				},
			},
		},
		true,
	)
	if !merged.Dev.IsEnabled() || len(merged.Dev.Ports) != 2 || len(merged.Dev.Forwards) != 1 {
		t.Fatalf("expected profile dev ports & forwards merged, got %+v", merged.Dev)
	}
}
