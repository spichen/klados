package eso

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func esoTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add clientgo: %v", err)
	}
	if err := previewv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add klados: %v", err)
	}
	for _, ver := range []string{"v1", "v1beta1"} {
		gv := schema.GroupVersion{Group: ESOGroup, Version: ver}
		s.AddKnownTypeWithName(gv.WithKind("SecretStore"), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gv.WithKind("SecretStoreList"), &unstructured.UnstructuredList{})
		s.AddKnownTypeWithName(gv.WithKind("ClusterSecretStore"), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gv.WithKind("ClusterSecretStoreList"), &unstructured.UnstructuredList{})
		s.AddKnownTypeWithName(gv.WithKind("ExternalSecret"), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gv.WithKind("ExternalSecretList"), &unstructured.UnstructuredList{})
	}
	return s
}

func TestReconcile_ClusterStoreAutoDiscoverAndReadyLifecycle(t *testing.T) {
	scheme := esoTestScheme(t)
	ctx := context.Background()

	// Baseline ClusterSecretStore (simulating staging Vault/OpenBao with TLS caProvider).
	clusterStore := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1",
			"kind":       "ClusterSecretStore",
			"metadata":   map[string]interface{}{"name": "vault-backend"},
			"spec": map[string]interface{}{
				"provider": map[string]interface{}{
					"vault": map[string]interface{}{
						"server":  "https://staging-vault.vault.svc:8200",
						"path":    "secret",
						"version": "v2",
						"auth": map[string]interface{}{
							"kubernetes": map[string]interface{}{"role": "staging-app"},
						},
					},
				},
			},
		},
	}

	// Baseline ExternalSecret using dataFrom.extract (no remoteRef string rewriting should happen!).
	baseES := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1",
			"kind":       "ExternalSecret",
			"metadata":   map[string]interface{}{"name": "api-secrets-es", "namespace": "staging"},
			"spec": map[string]interface{}{
				"refreshInterval": "1h",
				"secretStoreRef": map[string]interface{}{
					"kind": "ClusterSecretStore",
					"name": "vault-backend",
				},
				"target": map[string]interface{}{
					"name": "api-secrets",
				},
				"dataFrom": []interface{}{
					map[string]interface{}{
						"extract": map[string]interface{}{"key": "apps/api"},
					},
				},
			},
		},
	}

	// Unreferenced ExternalSecret that AutoDiscover should ignore.
	otherES := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1",
			"kind":       "ExternalSecret",
			"metadata":   map[string]interface{}{"name": "unrelated-es", "namespace": "staging"},
			"spec": map[string]interface{}{
				"target": map[string]interface{}{"name": "unrelated-secret"},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(clusterStore, baseES, otherES).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "staging", UID: "uid-42"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}
	spec := &previewv1alpha1.ExternalSecretsSpec{
		AutoDiscover: true,
		Store: &previewv1alpha1.ExternalSecretsStoreSpec{
			SourceStoreRef:  "vault-backend",
			SourceStoreKind: "ClusterSecretStore",
			Vault: &previewv1alpha1.ESOVaultStoreOverride{
				Server:          "{{.EphemeralService.openbao.URL}}",
				Namespace:       "{{.HookOutput.VAULT_NAMESPACE}}",
				TokenSecretName: "{{.EphemeralService.openbao.AuthSecretName}}",
				TokenSecretKey:  "root_token",
			},
		},
	}

	podSpecs := []*corev1.PodSpec{
		{
			Containers: []corev1.Container{
				{
					Name: "api",
					EnvFrom: []corev1.EnvFromSource{
						{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "api-secrets"}}},
					},
				},
			},
		},
	}
	refSecrets := CollectReferencedPodSecrets(podSpecs)

	tctx := TemplateContext{
		PreviewName:       "pr-42",
		BaseNamespace:     "staging",
		PreviewSecretName: preview.SecretName(),
		HookOutputs:       map[string]string{"VAULT_NAMESPACE": "staging/prev-pr-42"},
		EphemeralURLs:     map[string]string{"openbao": "http://eph-prev-pr-42-openbao:8200"},
		EphemeralAuthSecs: map[string]string{"openbao": "eph-prev-pr-42-openbao-auth"},
	}

	now := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	rec := NewReconciler(scheme, func() time.Time { return now })

	// First reconcile: creates namespaced SecretStore + cloned ExternalSecret, reports Ready=false while ESO syncs.
	res, err := rec.Reconcile(ctx, c, preview, spec, refSecrets, tctx)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if res.Ready {
		t.Fatalf("expected Ready=false before ESO sets Ready=True")
	}
	if res.APIVersion != "v1" {
		t.Fatalf("expected apiVersion v1, got %q", res.APIVersion)
	}
	if res.StoreName != "eso-store-prev-pr-42" {
		t.Fatalf("unexpected storeName: %q", res.StoreName)
	}
	if res.ClonedSecrets["api-secrets"] != "api-secrets-prev-pr-42" {
		t.Fatalf("unexpected ClonedSecrets: %#v", res.ClonedSecrets)
	}
	if _, found := res.ClonedSecrets["unrelated-secret"]; found {
		t.Fatalf("autoDiscover should not clone unreferenced ExternalSecrets")
	}

	// Verify namespaced SecretStore was created with overridden Vault server, namespace, and tokenSecretRef (no K8s auth left over).
	storeObj := &unstructured.Unstructured{}
	storeObj.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: "v1", Kind: "SecretStore"})
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: res.StoreName}, storeObj); err != nil {
		t.Fatalf("get preview SecretStore: %v", err)
	}
	server, _, _ := unstructured.NestedString(storeObj.Object, "spec", "provider", "vault", "server")
	vns, _, _ := unstructured.NestedString(storeObj.Object, "spec", "provider", "vault", "namespace")
	tokSec, _, _ := unstructured.NestedString(storeObj.Object, "spec", "provider", "vault", "auth", "tokenSecretRef", "name")
	_, hasOldK8sAuth, _ := unstructured.NestedMap(storeObj.Object, "spec", "provider", "vault", "auth", "kubernetes")
	if server != "http://eph-prev-pr-42-openbao:8200" || vns != "staging/prev-pr-42" || tokSec != "eph-prev-pr-42-openbao-auth" || hasOldK8sAuth {
		t.Fatalf("unexpected SecretStore vault spec: server=%q ns=%q tokSec=%q hasOldK8sAuth=%v", server, vns, tokSec, hasOldK8sAuth)
	}

	// Verify cloned ExternalSecret preserved dataFrom.extract untouched and updated only secretStoreRef + target.name.
	clonedES := &unstructured.Unstructured{}
	clonedES.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: "v1", Kind: "ExternalSecret"})
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-secrets-es-prev-pr-42"}, clonedES); err != nil {
		t.Fatalf("get cloned ExternalSecret: %v", err)
	}
	storeKind, _, _ := unstructured.NestedString(clonedES.Object, "spec", "secretStoreRef", "kind")
	storeRefName, _, _ := unstructured.NestedString(clonedES.Object, "spec", "secretStoreRef", "name")
	targetName, _, _ := unstructured.NestedString(clonedES.Object, "spec", "target", "name")
	dataFrom, _, _ := unstructured.NestedSlice(clonedES.Object, "spec", "dataFrom")
	if storeKind != "SecretStore" || storeRefName != "eso-store-prev-pr-42" || targetName != "api-secrets-prev-pr-42" {
		t.Fatalf("unexpected cloned ExternalSecret wiring: kind=%q store=%q target=%q", storeKind, storeRefName, targetName)
	}
	extractKey, _, _ := unstructured.NestedString(dataFrom[0].(map[string]interface{}), "extract", "key")
	if extractKey != "apps/api" {
		t.Fatalf("expected dataFrom.extract.key preserved untouched, got %q", extractKey)
	}

	// Simulate ESO syncing the cloned ExternalSecret (Ready=True).
	clonedES.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "reason": "SecretSynced"},
		},
	}
	if err := c.Update(ctx, clonedES); err != nil {
		t.Fatalf("update cloned ES status: %v", err)
	}

	res2, err := rec.Reconcile(ctx, c, preview, spec, refSecrets, tctx)
	if err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	if !res2.Ready {
		t.Fatalf("expected Ready=true after ExternalSecret Ready=True, got msg=%q", res2.Message)
	}

	// Teardown deletes cloned ExternalSecret and preview SecretStore, leaving baseline intact.
	preview.Status.ExternalSecrets = &previewv1alpha1.ExternalSecretsStatus{APIVersion: "v1"}
	if err := rec.Teardown(ctx, c, preview); err != nil {
		t.Fatalf("Teardown failed: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-secrets-es-prev-pr-42"}, clonedES); !apierrors.IsNotFound(err) {
		t.Fatalf("expected cloned ExternalSecret deleted")
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "eso-store-prev-pr-42"}, storeObj); !apierrors.IsNotFound(err) {
		t.Fatalf("expected preview SecretStore deleted")
	}
	// Baseline must remain untouched.
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-secrets-es"}, clonedES); err != nil {
		t.Fatalf("baseline ExternalSecret should remain intact: %v", err)
	}
}

func TestReconcile_WaitTimeoutError(t *testing.T) {
	scheme := esoTestScheme(t)
	ctx := context.Background()

	baseES := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1beta1",
			"kind":       "ExternalSecret",
			"metadata":   map[string]interface{}{"name": "app-es", "namespace": "staging"},
			"spec": map[string]interface{}{
				"target": map[string]interface{}{"name": "app-sec"},
			},
		},
	}
	// Pre-create cloned ES with old CreationTimestamp and Ready=False to test timeout.
	createdAt := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	clonedES := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "external-secrets.io/v1beta1",
			"kind":       "ExternalSecret",
			"metadata": map[string]interface{}{
				"name":              "app-es-prev-pr-9",
				"namespace":         "staging",
				"creationTimestamp": createdAt.Format(time.RFC3339),
				"labels":            esoLabels("pr-9"),
			},
			"spec": map[string]interface{}{},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{"type": "Ready", "status": "False", "reason": "SecretSyncedError", "message": "permission denied"},
				},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseES, clonedES).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-9", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}
	spec := &previewv1alpha1.ExternalSecretsSpec{
		APIVersion:  "v1beta1",
		Refs:        []string{"app-es"},
		WaitTimeout: "1m",
	}

	rec := NewReconciler(scheme, func() time.Time { return createdAt.Add(2 * time.Minute) })
	_, err := rec.Reconcile(ctx, c, preview, spec, nil, TemplateContext{PreviewName: "pr-9", BaseNamespace: "staging"})
	if err == nil {
		t.Fatalf("expected timeout error when ExternalSecret remains Ready=False past waitTimeout")
	}
}
