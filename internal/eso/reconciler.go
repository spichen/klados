package eso

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	ESOGroup           = "external-secrets.io"
	ComponentLabel     = "eso"
	DefaultWaitTimeout = 2 * time.Minute
)

var invalidKubeChars = regexp.MustCompile(`[^a-z0-9-]+`)

// TemplateContext holds preview-scoped values available for ESO SecretStore field substitution.
type TemplateContext struct {
	PreviewName       string
	BaseNamespace     string
	PreviewSecretName string
	HookOutputs       map[string]string
	EphemeralHosts    map[string]string            // svcName -> host
	EphemeralURLs     map[string]string            // svcName -> http://host:port
	EphemeralAuthSecs map[string]string            // svcName -> authSecretName
	EphemeralSecrets  map[string]map[string]string // svcName -> key -> val
}

// Result reports the reconciled state of ESO SecretStore and ExternalSecret branching.
type Result struct {
	APIVersion    string
	StoreName     string
	ClonedSecrets map[string]string // baseline K8s Secret -> cloned preview K8s Secret
	Ready         bool
	Message       string
}

// Reconciler manages per-preview ESO SecretStores and cloned ExternalSecrets using
// unstructured Kubernetes objects (zero third-party ESO Go module dependency).
type Reconciler struct {
	Scheme *runtime.Scheme
	Now    func() time.Time
}

// NewReconciler creates an ESO Reconciler.
func NewReconciler(scheme *runtime.Scheme, nowFn func() time.Time) *Reconciler {
	return &Reconciler{Scheme: scheme, Now: nowFn}
}

func (r *Reconciler) now() time.Time {
	if r != nil && r.Now != nil {
		return r.Now()
	}
	return time.Now().UTC()
}

func safeName(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	name := strings.Trim(invalidKubeChars.ReplaceAllString(raw, "-"), "-")
	if name == "" {
		name = "eso"
	}
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:54], "-") + "-" + suffix
}

func esoLabels(previewName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/managed-by": "klados",
		"klados.io/environment":        previewName,
		"klados.io/component":          ComponentLabel,
	}
}

func assertOwnedByPreview(kind string, obj metav1.Object, previewName string) error {
	if obj == nil {
		return nil
	}
	l := obj.GetLabels()
	if l == nil || l["app.kubernetes.io/managed-by"] != "klados" || l["klados.io/environment"] != previewName {
		return fmt.Errorf("refusing to modify existing %s %s/%s not owned by preview %q (name collision)",
			kind, obj.GetNamespace(), obj.GetName(), previewName)
	}
	return nil
}

func (r *Reconciler) setOwnerRef(preview *previewv1alpha1.PreviewEnvironment, obj metav1.Object) {
	if preview == nil || obj == nil || r == nil || r.Scheme == nil {
		return
	}
	if preview.Namespace != obj.GetNamespace() {
		return
	}
	_ = controllerutil.SetControllerReference(preview, obj, r.Scheme)
}

func buildReplacer(tctx TemplateContext) *strings.Replacer {
	pairs := []string{
		"{{.PreviewName}}", tctx.PreviewName,
		"{{.BaseNamespace}}", tctx.BaseNamespace,
		"{{.PreviewSecretName}}", tctx.PreviewSecretName,
	}
	hookKeys := make([]string, 0, len(tctx.HookOutputs))
	for k := range tctx.HookOutputs {
		hookKeys = append(hookKeys, k)
	}
	sort.Strings(hookKeys)
	for _, k := range hookKeys {
		pairs = append(pairs, "{{.HookOutput."+k+"}}", tctx.HookOutputs[k])
	}

	svcNames := make([]string, 0, len(tctx.EphemeralURLs))
	seen := map[string]struct{}{}
	for k := range tctx.EphemeralURLs {
		seen[k] = struct{}{}
		svcNames = append(svcNames, k)
	}
	for k := range tctx.EphemeralHosts {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			svcNames = append(svcNames, k)
		}
	}
	sort.Strings(svcNames)
	for _, svc := range svcNames {
		if h, ok := tctx.EphemeralHosts[svc]; ok {
			pairs = append(pairs, "{{.EphemeralService."+svc+".Host}}", h)
		}
		if u, ok := tctx.EphemeralURLs[svc]; ok {
			pairs = append(pairs, "{{.EphemeralService."+svc+".URL}}", u)
		}
		if a, ok := tctx.EphemeralAuthSecs[svc]; ok {
			pairs = append(pairs, "{{.EphemeralService."+svc+".AuthSecretName}}", a)
		}
		if secMap, ok := tctx.EphemeralSecrets[svc]; ok {
			sks := make([]string, 0, len(secMap))
			for sk := range secMap {
				sks = append(sks, sk)
			}
			sort.Strings(sks)
			for _, sk := range sks {
				pairs = append(pairs, "{{.EphemeralService."+svc+".Secret."+sk+"}}", secMap[sk])
			}
		}
	}
	return strings.NewReplacer(pairs...)
}

func isCRDUnavailable(err error) bool {
	return apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err)
}

func (r *Reconciler) resolveAPIVersion(ctx context.Context, c client.Client, ns, configured string) (string, error) {
	switch strings.TrimSpace(configured) {
	case "v1":
		return "v1", nil
	case "v1beta1":
		return "v1beta1", nil
	}
	for _, ver := range []string{"v1", "v1beta1"} {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: ver, Kind: "ExternalSecretList"})
		if err := c.List(ctx, list, client.InNamespace(ns)); err == nil {
			return ver, nil
		} else if !isCRDUnavailable(err) {
			return "", fmt.Errorf("probe ESO %s/%s: %w", ESOGroup, ver, err)
		}
	}
	return "", fmt.Errorf("External Secrets Operator CRDs (%s/v1 or v1beta1) are not installed in this cluster", ESOGroup)
}

// CollectReferencedPodSecrets returns all Kubernetes Secret names referenced by the given PodSpecs
// via volumes (secret / projected), envFrom.secretRef, or env.valueFrom.secretKeyRef.
func CollectReferencedPodSecrets(podSpecs []*corev1.PodSpec) map[string]struct{} {
	out := map[string]struct{}{}
	for _, ps := range podSpecs {
		if ps == nil {
			continue
		}
		for _, vol := range ps.Volumes {
			if vol.Secret != nil && vol.Secret.SecretName != "" {
				out[vol.Secret.SecretName] = struct{}{}
			}
			if vol.Projected != nil {
				for _, src := range vol.Projected.Sources {
					if src.Secret != nil && src.Secret.Name != "" {
						out[src.Secret.Name] = struct{}{}
					}
				}
			}
		}
		scanContainers := func(ctrs []corev1.Container) {
			for _, ctr := range ctrs {
				for _, ef := range ctr.EnvFrom {
					if ef.SecretRef != nil && ef.SecretRef.Name != "" {
						out[ef.SecretRef.Name] = struct{}{}
					}
				}
				for _, env := range ctr.Env {
					if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name != "" {
						out[env.ValueFrom.SecretKeyRef.Name] = struct{}{}
					}
				}
			}
		}
		scanContainers(ps.Containers)
		scanContainers(ps.InitContainers)
	}
	return out
}

func externalSecretTargetName(es *unstructured.Unstructured) string {
	if target, found, _ := unstructured.NestedString(es.Object, "spec", "target", "name"); found && target != "" {
		return target
	}
	return es.GetName()
}

func waitTimeout(spec *previewv1alpha1.ExternalSecretsSpec) time.Duration {
	if spec != nil && spec.WaitTimeout != "" {
		if d, err := time.ParseDuration(spec.WaitTimeout); err == nil && d > 0 {
			return d
		}
	}
	return DefaultWaitTimeout
}

// Reconcile provisions the per-preview ESO SecretStore, clones referenced or auto-discovered
// ExternalSecrets without mutating remoteRef keys, waits for Ready=True, and returns the
// baselineSecret -> previewSecret rename map for workload pod rewiring.
func (r *Reconciler) Reconcile(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	spec *previewv1alpha1.ExternalSecretsSpec,
	referencedPodSecrets map[string]struct{},
	tctx TemplateContext,
) (Result, error) {
	if !spec.IsEnabled() {
		return Result{Ready: true}, nil
	}

	ns := preview.Spec.BaseNamespace
	apiVer, err := r.resolveAPIVersion(ctx, c, ns, spec.APIVersion)
	if err != nil {
		return Result{}, err
	}

	storeName := strings.TrimSpace(spec.StoreName)
	if storeName == "" {
		storeName = safeName("eso-store-prev", preview.Name)
	}

	replacer := buildReplacer(tctx)

	// 1. Reconcile per-preview namespaced SecretStore when spec.Store is configured.
	if spec.Store != nil {
		if err := r.reconcileSecretStore(ctx, c, preview, apiVer, storeName, spec.Store, replacer); err != nil {
			return Result{}, err
		}
	}

	// 2. Gather baseline ExternalSecrets to clone (explicit Refs + optional AutoDiscover).
	baselineMap := map[string]*unstructured.Unstructured{}
	esGVK := schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: "ExternalSecret"}

	for _, ref := range spec.Refs {
		name := strings.TrimSpace(ref)
		if name == "" {
			continue
		}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(esGVK)
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj); err != nil {
			return Result{}, fmt.Errorf("get baseline ExternalSecret %s/%s: %w", ns, name, err)
		}
		baselineMap[name] = obj
	}

	if spec.AutoDiscover && len(referencedPodSecrets) > 0 {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: "ExternalSecretList"})
		if err := c.List(ctx, list, client.InNamespace(ns)); err != nil {
			return Result{}, fmt.Errorf("list baseline ExternalSecrets in %s: %w", ns, err)
		}
		for i := range list.Items {
			item := &list.Items[i]
			if item.GetLabels()["app.kubernetes.io/managed-by"] == "klados" {
				continue
			}
			targetSec := externalSecretTargetName(item)
			if _, used := referencedPodSecrets[targetSec]; used {
				baselineMap[item.GetName()] = item.DeepCopy()
			}
		}
	}

	baseNames := make([]string, 0, len(baselineMap))
	for name := range baselineMap {
		baseNames = append(baseNames, name)
	}
	sort.Strings(baseNames)

	// 3. Clone each baseline ExternalSecret changing ONLY secretStoreRef and target.name.
	clonedSecrets := make(map[string]string, len(baseNames))
	keepESNames := make(map[string]struct{}, len(baseNames))
	allReady := true
	var pendingMsgs []string
	timeout := waitTimeout(spec)

	for _, baseName := range baseNames {
		baseES := baselineMap[baseName]
		baseTarget := externalSecretTargetName(baseES)
		clonedESName := safeName(baseName, "prev", preview.Name)
		clonedTarget := safeName(baseTarget, "prev", preview.Name)
		keepESNames[clonedESName] = struct{}{}
		clonedSecrets[baseTarget] = clonedTarget

		liveES, err := r.reconcileClonedExternalSecret(ctx, c, preview, apiVer, clonedESName, storeName, spec.Store != nil, clonedTarget, baseES)
		if err != nil {
			return Result{}, err
		}

		esReady, esMsg := checkExternalSecretReady(liveES)
		if !esReady {
			allReady = false
			createdAt := liveES.GetCreationTimestamp().Time
			if !createdAt.IsZero() && r.now().Sub(createdAt) > timeout {
				return Result{}, fmt.Errorf("ExternalSecret %s/%s did not become Ready within %s: %s", ns, clonedESName, timeout, esMsg)
			}
			pendingMsgs = append(pendingMsgs, fmt.Sprintf("%s (%s)", clonedESName, esMsg))
		}
	}

	// 4. Prune any stale cloned ExternalSecrets for this preview.
	if err := r.cleanupExternalSecrets(ctx, c, preview, apiVer, keepESNames); err != nil {
		return Result{}, err
	}

	if !allReady {
		return Result{
			APIVersion:    apiVer,
			StoreName:     storeName,
			ClonedSecrets: clonedSecrets,
			Ready:         false,
			Message:       "Waiting for ExternalSecrets to sync: " + strings.Join(pendingMsgs, "; "),
		}, nil
	}

	msg := fmt.Sprintf("Synced %d preview ExternalSecret(s) via SecretStore %s", len(baseNames), storeName)
	if len(baseNames) == 0 {
		msg = fmt.Sprintf("Preview SecretStore %s ready (0 ExternalSecrets matched)", storeName)
	}
	return Result{
		APIVersion:    apiVer,
		StoreName:     storeName,
		ClonedSecrets: clonedSecrets,
		Ready:         true,
		Message:       msg,
	}, nil
}

func (r *Reconciler) reconcileSecretStore(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	apiVer string,
	storeName string,
	storeSpec *previewv1alpha1.ExternalSecretsStoreSpec,
	replacer *strings.Replacer,
) error {
	ns := preview.Spec.BaseNamespace
	desiredSpec := map[string]interface{}{}

	if srcName := strings.TrimSpace(storeSpec.SourceStoreRef); srcName != "" {
		srcKind := strings.TrimSpace(storeSpec.SourceStoreKind)
		if srcKind == "" {
			srcKind = "SecretStore"
		}
		src := &unstructured.Unstructured{}
		src.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: srcKind})
		key := types.NamespacedName{Name: srcName}
		if srcKind != "ClusterSecretStore" {
			key.Namespace = ns
		}
		if err := c.Get(ctx, key, src); err != nil {
			return fmt.Errorf("get baseline %s %q: %w", srcKind, srcName, err)
		}
		if rawSpec, found, _ := unstructured.NestedMap(src.Object, "spec"); found && rawSpec != nil {
			desiredSpec = runtime.DeepCopyJSON(rawSpec)
		}
	}

	if storeSpec.Vault != nil {
		providerMap, _, _ := unstructured.NestedMap(desiredSpec, "provider")
		if providerMap == nil {
			providerMap = map[string]interface{}{}
		}
		vaultMap, _, _ := unstructured.NestedMap(providerMap, "vault")
		if vaultMap == nil {
			vaultMap = map[string]interface{}{}
		}
		if s := strings.TrimSpace(replacer.Replace(storeSpec.Vault.Server)); s != "" {
			vaultMap["server"] = s
		}
		if p := strings.TrimSpace(replacer.Replace(storeSpec.Vault.Path)); p != "" {
			vaultMap["path"] = p
		}
		if v := strings.TrimSpace(replacer.Replace(storeSpec.Vault.Version)); v != "" {
			vaultMap["version"] = v
		} else if _, hasVer := vaultMap["version"]; !hasVer {
			vaultMap["version"] = "v2"
		}
		if vns := strings.TrimSpace(replacer.Replace(storeSpec.Vault.Namespace)); vns != "" {
			vaultMap["namespace"] = vns
		}
		tokSec := strings.TrimSpace(replacer.Replace(storeSpec.Vault.TokenSecretName))
		tokKey := strings.TrimSpace(replacer.Replace(storeSpec.Vault.TokenSecretKey))
		if tokSec != "" {
			if tokKey == "" {
				tokKey = "token"
			}
			vaultMap["auth"] = map[string]interface{}{
				"tokenSecretRef": map[string]interface{}{
					"name": tokSec,
					"key":  tokKey,
				},
			}
		}
		providerMap["vault"] = vaultMap
		desiredSpec["provider"] = providerMap
	}

	storeGVK := schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: "SecretStore"}
	labels := esoLabels(preview.Name)

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(storeGVK)
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: storeName}, existing)
		if apierrors.IsNotFound(err) {
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(storeGVK)
			obj.SetName(storeName)
			obj.SetNamespace(ns)
			obj.SetLabels(labels)
			obj.Object["spec"] = desiredSpec
			r.setOwnerRef(preview, obj)
			return c.Create(ctx, obj)
		}
		if err != nil {
			return fmt.Errorf("get preview SecretStore %s/%s: %w", ns, storeName, err)
		}
		if ownerErr := assertOwnedByPreview("SecretStore", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.SetLabels(labels)
		existing.Object["spec"] = desiredSpec
		r.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
}

func (r *Reconciler) reconcileClonedExternalSecret(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	apiVer string,
	clonedName string,
	storeName string,
	overrideStore bool,
	clonedTargetSecret string,
	baseES *unstructured.Unstructured,
) (*unstructured.Unstructured, error) {
	ns := preview.Spec.BaseNamespace
	rawSpec, _, _ := unstructured.NestedMap(baseES.Object, "spec")
	clonedSpec := map[string]interface{}{}
	if rawSpec != nil {
		clonedSpec = runtime.DeepCopyJSON(rawSpec)
	}

	// Only rewire secretStoreRef and target.name; preserve all data/dataFrom/rewrite/template rules untouched.
	if overrideStore {
		clonedSpec["secretStoreRef"] = map[string]interface{}{
			"kind": "SecretStore",
			"name": storeName,
		}
	}

	targetMap, _, _ := unstructured.NestedMap(clonedSpec, "target")
	if targetMap == nil {
		targetMap = map[string]interface{}{}
	}
	targetMap["name"] = clonedTargetSecret
	targetMap["creationPolicy"] = "Owner"
	if _, hasDel := targetMap["deletionPolicy"]; !hasDel {
		targetMap["deletionPolicy"] = "Delete"
	}
	clonedSpec["target"] = targetMap

	esGVK := schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: "ExternalSecret"}
	labels := esoLabels(preview.Name)
	var latest *unstructured.Unstructured

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(esGVK)
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clonedName}, existing)
		if apierrors.IsNotFound(getErr) {
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(esGVK)
			obj.SetName(clonedName)
			obj.SetNamespace(ns)
			obj.SetLabels(labels)
			obj.Object["spec"] = clonedSpec
			r.setOwnerRef(preview, obj)
			if createErr := c.Create(ctx, obj); createErr != nil {
				return createErr
			}
			latest = obj
			return nil
		}
		if getErr != nil {
			return fmt.Errorf("get cloned ExternalSecret %s/%s: %w", ns, clonedName, getErr)
		}
		if ownerErr := assertOwnedByPreview("ExternalSecret", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.SetLabels(labels)
		existing.Object["spec"] = clonedSpec
		r.setOwnerRef(preview, existing)
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return updateErr
		}
		latest = existing
		return nil
	})
	return latest, err
}

func checkExternalSecretReady(es *unstructured.Unstructured) (bool, string) {
	if es == nil {
		return false, "not created"
	}
	conds, found, _ := unstructured.NestedSlice(es.Object, "status", "conditions")
	if !found || len(conds) == 0 {
		return false, "pending initial sync"
	}
	for _, raw := range conds {
		m, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		cType, _ := m["type"].(string)
		cStatus, _ := m["status"].(string)
		if cType == "Ready" {
			if cStatus == "True" {
				return true, "Ready"
			}
			reason, _ := m["reason"].(string)
			msg, _ := m["message"].(string)
			if msg != "" {
				return false, fmt.Sprintf("%s: %s", reason, msg)
			}
			if reason != "" {
				return false, reason
			}
			return false, "Ready=False"
		}
	}
	return false, "Ready condition not reported yet"
}

func (r *Reconciler) cleanupExternalSecrets(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	apiVer string,
	keepNames map[string]struct{},
) error {
	ns := preview.Spec.BaseNamespace
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: apiVer, Kind: "ExternalSecretList"})
	if err := c.List(ctx, list, client.InNamespace(ns), client.MatchingLabels(esoLabels(preview.Name))); err != nil {
		if isCRDUnavailable(err) || apierrors.IsForbidden(err) {
			return nil
		}
		return err
	}
	for i := range list.Items {
		item := &list.Items[i]
		if _, keep := keepNames[item.GetName()]; keep {
			continue
		}
		if err := client.IgnoreNotFound(c.Delete(ctx, item)); err != nil {
			return err
		}
	}
	return nil
}

// Teardown removes all Klados-managed ExternalSecrets and preview SecretStores for this preview.
func (r *Reconciler) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	versions := []string{"v1", "v1beta1"}
	if preview.Status.ExternalSecrets != nil && preview.Status.ExternalSecrets.APIVersion != "" {
		versions = []string{preview.Status.ExternalSecrets.APIVersion}
	}
	matchLabels := client.MatchingLabels(esoLabels(preview.Name))

	for _, ver := range versions {
		esList := &unstructured.UnstructuredList{}
		esList.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: ver, Kind: "ExternalSecretList"})
		if err := c.List(ctx, esList, client.InNamespace(ns), matchLabels); err == nil {
			for i := range esList.Items {
				if err := client.IgnoreNotFound(c.Delete(ctx, &esList.Items[i])); err != nil {
					return err
				}
			}
		} else if !isCRDUnavailable(err) && !apierrors.IsForbidden(err) {
			return err
		}

		storeList := &unstructured.UnstructuredList{}
		storeList.SetGroupVersionKind(schema.GroupVersionKind{Group: ESOGroup, Version: ver, Kind: "SecretStoreList"})
		if err := c.List(ctx, storeList, client.InNamespace(ns), matchLabels); err == nil {
			for i := range storeList.Items {
				if err := client.IgnoreNotFound(c.Delete(ctx, &storeList.Items[i])); err != nil {
					return err
				}
			}
		} else if !isCRDUnavailable(err) && !apierrors.IsForbidden(err) {
			return err
		}
	}
	return nil
}
