package controller

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/ephemeral"
	"github.com/spichen/klados/internal/eso"
)

func branchingTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := gatewayv1.Install(s); err != nil {
		t.Fatalf("gateway scheme: %v", err)
	}
	if err := previewv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("klados scheme: %v", err)
	}
	gv := schema.GroupVersion{Group: eso.ESOGroup, Version: "v1"}
	s.AddKnownTypeWithName(gv.WithKind("SecretStore"), &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gv.WithKind("SecretStoreList"), &unstructured.UnstructuredList{})
	s.AddKnownTypeWithName(gv.WithKind("ClusterSecretStore"), &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gv.WithKind("ClusterSecretStoreList"), &unstructured.UnstructuredList{})
	s.AddKnownTypeWithName(gv.WithKind("ExternalSecret"), &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gv.WithKind("ExternalSecretList"), &unstructured.UnstructuredList{})
	return s
}

func TestReconcile_OpenBaoEphemeralESOAndSecretOverridesEndToEnd(t *testing.T) {
	scheme := branchingTestScheme(t)
	ctx := context.Background()
	replicas := int32(1)

	// Baseline Deployment consuming secrets via envFrom, secretKeyRef, volume, and projected volume.
	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "payments", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "payments"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "payments"}},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{Name: "tls-vol", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "payments-eso-sec"}}},
						{Name: "proj-vol", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
							Sources: []corev1.VolumeProjection{
								{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "payments-override-sec"}}},
							},
						}}},
					},
					Containers: []corev1.Container{
						{
							Name:  "payments",
							Image: "ghcr.io/org/payments:staging",
							EnvFrom: []corev1.EnvFromSource{
								{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "payments-eso-sec"}}},
							},
							Env: []corev1.EnvVar{
								{
									Name: "API_KEY",
									ValueFrom: &corev1.EnvVarSource{
										SecretKeyRef: &corev1.SecretKeySelector{
											LocalObjectReference: corev1.LocalObjectReference{Name: "payments-override-sec"},
											Key:                  "api_key",
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	baseSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "payments", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "payments"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 8080}},
		},
	}

	baseOverrideSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "payments-override-sec", Namespace: "staging"},
		Data: map[string][]byte{
			"api_key": []byte("staging-key"),
			"keep_me": []byte("original"),
		},
	}

	baseES := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1",
			"kind":       "ExternalSecret",
			"metadata":   map[string]interface{}{"name": "payments-es", "namespace": "staging"},
			"spec": map[string]interface{}{
				"secretStoreRef": map[string]interface{}{"kind": "ClusterSecretStore", "name": "staging-vault"},
				"target":         map[string]interface{}{"name": "payments-eso-sec"},
				"data": []interface{}{
					map[string]interface{}{
						"secretKey": "stripe_key",
						"remoteRef": map[string]interface{}{"key": "apps/payments", "property": "stripe_key"},
					},
				},
			},
		},
	}

	// Platform-owned ServiceProfile combining OpenBao ephemeralService + ESO + SecretOverride.
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "payments", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "payments",
					SecretOverrides: []previewv1alpha1.SecretOverride{
						{
							Name: "payments-override-sec",
							Data: map[string]string{
								"api_key":    "preview-{{.PreviewName}}",
								"vault_addr": "{{.EphemeralService.openbao.URL}}",
							},
						},
					},
				},
			},
			EphemeralServices: []previewv1alpha1.EphemeralServiceSpec{
				{
					Name:              "openbao",
					Image:             "openbao/openbao:2",
					Port:              8200,
					ReadinessPath:     "/v1/sys/health",
					GeneratedSecrets:  []string{"root_token"},
					AllowedNamespaces: []string{"external-secrets"},
					InjectEnv: map[string]string{
						"VAULT_ADDR":  "{{.ServiceURL}}",
						"VAULT_TOKEN": "{{.GeneratedSecret.root_token}}",
					},
				},
			},
			ExternalSecrets: &previewv1alpha1.ExternalSecretsSpec{
				AutoDiscover: true,
				Store: &previewv1alpha1.ExternalSecretsStoreSpec{
					Vault: &previewv1alpha1.ESOVaultStoreOverride{
						Server:          "{{.EphemeralService.openbao.URL}}",
						Path:            "secret",
						Version:         "v2",
						TokenSecretName: "{{.EphemeralService.openbao.AuthSecretName}}",
						TokenSecretKey:  "root_token",
					},
				},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-99", Namespace: "staging", UID: "uid-99", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "payments",
			Image:         "ghcr.io/org/payments:pr-99",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(preview, &appsv1.Deployment{}).
		WithObjects(baseDeploy, baseSvc, baseOverrideSec, baseES, profile, preview).
		Build()

	now := time.Date(2026, 12, 26, 2, 0, 0, 0, time.UTC)
	r := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{
			AllowedImageRegistries:       []string{"ghcr.io/org", "openbao/openbao"},
			BlockCallerSecretRefs:        true,
		},
		Now: func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-99"}}

	// Reconcile 1: attaches finalizer + header token.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	// Reconcile 2: creates ephemeral OpenBao Deployment, requeues waiting for it to be ready.
	res2, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if res2.RequeueAfter == 0 {
		t.Fatalf("expected requeue while ephemeral OpenBao pod starts")
	}

	// Mark ephemeral OpenBao Deployment Ready.
	ephDep := &appsv1.Deployment{}
	ephDepName := ephemeral.ResourceName("pr-99", "openbao")
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ephDepName}, ephDep); err != nil {
		t.Fatalf("get ephemeral OpenBao deployment: %v", err)
	}
	ephDep.Status.ReadyReplicas = 1
	ephDep.Status.UpdatedReplicas = 1
	if err := c.Status().Update(ctx, ephDep); err != nil {
		t.Fatalf("update ephemeral deployment status: %v", err)
	}

	// Reconcile 3: OpenBao ready -> creates ESO SecretStore & cloned ExternalSecret, requeues waiting for ESO sync.
	res3, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}
	if res3.RequeueAfter == 0 {
		t.Fatalf("expected requeue while cloned ExternalSecret syncs")
	}

	// Simulate ESO setting Ready=True on cloned ExternalSecret.
	clonedES := &unstructured.Unstructured{}
	clonedES.SetGroupVersionKind(schema.GroupVersionKind{Group: eso.ESOGroup, Version: "v1", Kind: "ExternalSecret"})
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "payments-es-prev-pr-99"}, clonedES); err != nil {
		t.Fatalf("get cloned ExternalSecret: %v", err)
	}
	clonedES.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "reason": "SecretSynced"},
		},
	}
	if err := c.Update(ctx, clonedES); err != nil {
		t.Fatalf("update cloned ExternalSecret: %v", err)
	}

	// Reconcile 4: ESO ready -> creates preview payments Deployment with rewired Secrets and VAULT_* env vars!
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 4: %v", err)
	}

	prevDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "payments-pr-99"}, prevDeploy); err != nil {
		t.Fatalf("get preview payments deployment: %v", err)
	}

	// Verify ESO secret rewiring on volume & envFrom.
	podSpec := prevDeploy.Spec.Template.Spec
	if podSpec.Volumes[0].Secret.SecretName != "payments-eso-sec-prev-pr-99" {
		t.Fatalf("expected ESO volume secret rewired to payments-eso-sec-prev-pr-99, got %q", podSpec.Volumes[0].Secret.SecretName)
	}
	if podSpec.Containers[0].EnvFrom[0].SecretRef.Name != "payments-eso-sec-prev-pr-99" {
		t.Fatalf("expected ESO envFrom secret rewired to payments-eso-sec-prev-pr-99, got %q", podSpec.Containers[0].EnvFrom[0].SecretRef.Name)
	}

	// Verify SecretOverride cloned Secret + rewiring on secretKeyRef & projected volume.
	expectedOverrideSec := safeResourceName("sec", "payments-override-sec", "payments", "pr-99")
	if podSpec.Volumes[1].Projected.Sources[0].Secret.Name != expectedOverrideSec {
		t.Fatalf("expected projected secret rewired to %q, got %q", expectedOverrideSec, podSpec.Volumes[1].Projected.Sources[0].Secret.Name)
	}
	var foundAPIKey, foundVaultAddr, foundVaultToken bool
	for _, ev := range podSpec.Containers[0].Env {
		if ev.Name == "API_KEY" && ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil {
			if ev.ValueFrom.SecretKeyRef.Name != expectedOverrideSec {
				t.Fatalf("expected API_KEY secretKeyRef rewired to %q, got %q", expectedOverrideSec, ev.ValueFrom.SecretKeyRef.Name)
			}
			foundAPIKey = true
		}
		if ev.Name == "VAULT_ADDR" && ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil && ev.ValueFrom.SecretKeyRef.Name == preview.SecretName() {
			foundVaultAddr = true
		}
		if ev.Name == "VAULT_TOKEN" && ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil && ev.ValueFrom.SecretKeyRef.Name == preview.SecretName() {
			foundVaultToken = true
		}
	}
	if !foundAPIKey || !foundVaultAddr || !foundVaultToken {
		t.Fatalf("missing expected env vars: API_KEY=%v VAULT_ADDR=%v VAULT_TOKEN=%v", foundAPIKey, foundVaultAddr, foundVaultToken)
	}

	// Verify cloned SecretOverride Secret content (preserved keep_me + rendered overrides).
	clonedOverride := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: expectedOverrideSec}, clonedOverride); err != nil {
		t.Fatalf("get cloned override secret: %v", err)
	}
	if string(clonedOverride.Data["keep_me"]) != "original" ||
		string(clonedOverride.Data["api_key"]) != "preview-pr-99" ||
		string(clonedOverride.Data["vault_addr"]) != "http://eph-prev-pr-99-openbao:8200" {
		t.Fatalf("unexpected cloned override secret data: %#v", clonedOverride.Data)
	}

	// Verify PreviewEnvironment status records EphemeralServices and ExternalSecrets.
	cur := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, cur); err != nil {
		t.Fatalf("get preview: %v", err)
	}
	if len(cur.Status.EphemeralServices) != 1 || !cur.Status.EphemeralServices[0].Ready {
		t.Fatalf("expected ready ephemeral service in status, got %#v", cur.Status.EphemeralServices)
	}
	if cur.Status.ExternalSecrets == nil || !cur.Status.ExternalSecrets.Ready || cur.Status.ExternalSecrets.ClonedSecrets["payments-eso-sec"] != "payments-eso-sec-prev-pr-99" {
		t.Fatalf("unexpected status.externalSecrets: %#v", cur.Status.ExternalSecrets)
	}

	// Trigger deletion and verify full teardown cleans up workloads, SecretOverride, ESO, and ephemeral OpenBao.
	if err := c.Delete(ctx, cur); err != nil {
		t.Fatalf("delete preview: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile delete: %v", err)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ephDepName}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral OpenBao Deployment deleted on teardown")
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: expectedOverrideSec}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected cloned SecretOverride Secret deleted on teardown")
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "payments-es-prev-pr-99"}, clonedES); !apierrors.IsNotFound(err) {
		t.Fatalf("expected cloned ExternalSecret deleted on teardown")
	}
}

func TestPolicy_BlocksCustomEphemeralExternalSecretsAndUnsafeRefs(t *testing.T) {
	scheme := branchingTestScheme(t)
	ctx := context.Background()

	pol := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "strict", Namespace: "staging"},
		Spec: previewv1alpha1.KladosPolicySpec{
			AllowedImageRegistries:       []string{"ghcr.io/org"},
			BlockCustomEphemeralServices: true,
			BlockCustomExternalSecrets:   true,
			BlockCallerSecretRefs:        true,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pol).Build()
	pCfg := &PolicyConfig{}

	// 1. Caller custom ephemeralServices blocked by BlockCustomEphemeralServices.
	p1 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			EphemeralServices: []previewv1alpha1.EphemeralServiceSpec{
				{Name: "openbao", Image: "ghcr.io/org/openbao:2", Port: 8200},
			},
		},
	}
	res1, _, _ := resolvePreviewWithProfiles(ctx, c, p1)
	if reason, err := pCfg.ValidateResolved(ctx, c, p1, res1); err == nil || reason != "CustomEphemeralServicesDenied" {
		t.Fatalf("expected CustomEphemeralServicesDenied, got reason=%q err=%v", reason, err)
	}

	// 2. Caller custom externalSecrets blocked by BlockCustomExternalSecrets.
	p2 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace:   "staging",
			TargetService:   "api",
			Image:           "ghcr.io/org/api:1",
			ExternalSecrets: &previewv1alpha1.ExternalSecretsSpec{AutoDiscover: true},
		},
	}
	res2, _, _ := resolvePreviewWithProfiles(ctx, c, p2)
	if reason, err := pCfg.ValidateResolved(ctx, c, p2, res2); err == nil || reason != "CustomExternalSecretsDenied" {
		t.Fatalf("expected CustomExternalSecretsDenied, got reason=%q err=%v", reason, err)
	}

	// 3. Caller secretOverride blocked by BlockCallerSecretRefs.
	p3 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p3", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			SecretOverrides: []previewv1alpha1.SecretOverride{
				{Name: "some-secret", Data: map[string]string{"k": "v"}},
			},
		},
	}
	res3, _, _ := resolvePreviewWithProfiles(ctx, c, p3)
	if reason, err := pCfg.ValidateResolved(ctx, c, p3, res3); err == nil || reason != "CallerSecretRefDenied" {
		t.Fatalf("expected CallerSecretRefDenied, got reason=%q err=%v", reason, err)
	}

	// 4. Protected ephemeral auth secret is always denied even without BlockCallerSecretRefs.
	p4 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p4", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			SecretOverrides: []previewv1alpha1.SecretOverride{
				{Name: "eph-prev-other-openbao-auth", Data: map[string]string{"k": "v"}},
			},
		},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, nil, p4, nil); err == nil || reason != "ProtectedSecretDenied" {
		t.Fatalf("expected ProtectedSecretDenied, got reason=%q err=%v", reason, err)
	}

	// 5. Unsafe injectEnv name (e.g. LD_PRELOAD) rejected unconditionally.
	p5 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p5", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			EphemeralServices: []previewv1alpha1.EphemeralServiceSpec{
				{Name: "openbao", Image: "ghcr.io/org/openbao:2", Port: 8200, InjectEnv: map[string]string{"LD_PRELOAD": "/evil.so"}},
			},
		},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, nil, p5, nil); err == nil || reason != "UnsafeEnvVarName" {
		t.Fatalf("expected UnsafeEnvVarName, got reason=%q err=%v", reason, err)
	}

	// 6. Disallowed ephemeralService image rejected by AllowedImageRegistries.
	p6 := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p6", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			EphemeralServices: []previewv1alpha1.EphemeralServiceSpec{
				{Name: "openbao", Image: "evil.io/openbao:2", Port: 8200},
			},
		},
	}
	if reason, err := (&PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/org"}}).ValidateResolved(ctx, nil, p6, nil); err == nil || reason != "ImageNotAllowed" {
		t.Fatalf("expected ImageNotAllowed, got reason=%q err=%v", reason, err)
	}
}
