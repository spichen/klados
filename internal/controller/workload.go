package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	AnnotationCloneable     = "klados.io/cloneable"
	AnnotationUnsafeToClone = "klados.io/unsafe-to-clone"
	AnnotationTemplateHash  = "klados.io/template-hash"
)

// computeTemplateHash hashes Klados's pre-defaulted PodTemplateSpec deterministically so
// reconcileDeployment/reconcileStatefulSet can detect real spec changes without being fooled
// by Kubernetes API-server defaulting (e.g. defaultMode: 420, ImagePullPolicy, TerminationMessagePath).
func computeTemplateHash(template corev1.PodTemplateSpec) string {
	b, _ := json.Marshal(template)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

var defaultExcludedPodAnnotations = []string{
	"kubectl.kubernetes.io/restartedAt",
	"deployment.kubernetes.io/revision",
	"deprecated.daemonset.template.generation",
}

// baselineWorkload abstracts a baseline Deployment or StatefulSet (or a brand-new PR manifest workload).
type baselineWorkload struct {
	Kind         previewv1alpha1.WorkloadKind
	Name         string
	Annotations  map[string]string
	Template     corev1.PodTemplateSpec
	Deployment   *appsv1.Deployment
	StatefulSet  *appsv1.StatefulSet
	FromManifest bool
}

func (b *baselineWorkload) primaryImage(containerName string) string {
	if b == nil || len(b.Template.Spec.Containers) == 0 {
		return ""
	}
	if containerName != "" {
		for _, c := range b.Template.Spec.Containers {
			if c.Name == containerName {
				return c.Image
			}
		}
		return ""
	}
	return b.Template.Spec.Containers[0].Image
}

func (b *baselineWorkload) isUnsafeToClone() bool {
	if b.Annotations == nil {
		return false
	}
	if strings.EqualFold(b.Annotations[AnnotationCloneable], "false") {
		return true
	}
	if strings.EqualFold(b.Annotations[AnnotationUnsafeToClone], "true") {
		return true
	}
	return false
}

func previewEnvLabels(previewName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/managed-by": "klados",
		"klados.io/environment":        previewName,
	}
}

func previewSelectorLabels(previewName, targetService string) map[string]string {
	return map[string]string{
		"klados.io/environment": previewName,
		"klados.io/service":     targetService,
	}
}

func previewManagedLabels(previewName, targetService string) map[string]string {
	l := previewSelectorLabels(previewName, targetService)
	l["app.kubernetes.io/managed-by"] = "klados"
	return l
}

// assertOwnedByPreview refuses to mutate or delete any existing resource that does not
// carry Klados's ownership labels for this exact preview environment (W10).
func assertOwnedByPreview(kind string, obj metav1.Object, previewName string) error {
	if obj == nil {
		return nil
	}
	l := obj.GetLabels()
	if l == nil || l["app.kubernetes.io/managed-by"] != "klados" || l["klados.io/environment"] != previewName {
		return fmt.Errorf("refusing to modify existing %s %s/%s not owned by preview %q (name collision with non-preview resource)",
			kind, obj.GetNamespace(), obj.GetName(), previewName)
	}
	return nil
}

// setOwnerRefIfSameNamespace attaches a controller OwnerReference whenever the child resource
// lives in the same namespace as the PreviewEnvironment (L4).
func setOwnerRefIfSameNamespace(preview *previewv1alpha1.PreviewEnvironment, obj metav1.Object, scheme *runtime.Scheme) {
	if preview == nil || obj == nil || scheme == nil {
		return
	}
	if preview.Namespace != obj.GetNamespace() {
		return
	}
	_ = controllerutil.SetControllerReference(preview, obj, scheme)
}

var invalidResourceNameChars = regexp.MustCompile(`[^a-z0-9-]+`)

func safeResourceName(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	name := strings.Trim(invalidResourceNameChars.ReplaceAllString(raw, "-"), "-")
	if name == "" {
		name = "res"
	}
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:54], "-") + "-" + suffix
}

func buildWorkloadFromManifest(ns string, svc previewv1alpha1.ServiceOverride) *baselineWorkload {
	if svc.Manifest == nil || !svc.Manifest.CreateIfMissing || svc.Manifest.PodTemplate == nil {
		return nil
	}
	kind := svc.WorkloadKind
	if kind == "" {
		kind = previewv1alpha1.WorkloadKindDeployment
	}
	bw := &baselineWorkload{
		Kind:         kind,
		Name:         svc.TargetService,
		Template:     *svc.Manifest.PodTemplate.DeepCopy(),
		FromManifest: true,
	}
	if kind == previewv1alpha1.WorkloadKindStatefulSet {
		vcts := make([]corev1.PersistentVolumeClaim, len(svc.Manifest.VolumeClaimTemplates))
		for i := range svc.Manifest.VolumeClaimTemplates {
			svc.Manifest.VolumeClaimTemplates[i].DeepCopyInto(&vcts[i])
		}
		bw.StatefulSet = &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: svc.TargetService, Namespace: ns},
			Spec: appsv1.StatefulSetSpec{
				PodManagementPolicy:  appsv1.ParallelPodManagement,
				VolumeClaimTemplates: vcts,
			},
		}
	}
	return bw
}

func fetchBaselineWorkload(
	ctx context.Context,
	c client.Client,
	ns string,
	svc previewv1alpha1.ServiceOverride,
) (*baselineWorkload, error) {
	if svc.WorkloadKind == previewv1alpha1.WorkloadKindStatefulSet {
		sts := &appsv1.StatefulSet{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.TargetService}, sts); err != nil {
			if apierrors.IsNotFound(err) {
				if bw := buildWorkloadFromManifest(ns, svc); bw != nil {
					return bw, nil
				}
			}
			return nil, fmt.Errorf("baseline StatefulSet %s/%s: %w", ns, svc.TargetService, err)
		}
		return &baselineWorkload{
			Kind:        previewv1alpha1.WorkloadKindStatefulSet,
			Name:        sts.Name,
			Annotations: sts.Annotations,
			Template:    sts.Spec.Template,
			StatefulSet: sts,
		}, nil
	}

	d := &appsv1.Deployment{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.TargetService}, d)
	if err == nil {
		return &baselineWorkload{
			Kind:        previewv1alpha1.WorkloadKindDeployment,
			Name:        d.Name,
			Annotations: d.Annotations,
			Template:    d.Spec.Template,
			Deployment:  d,
		}, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("baseline Deployment %s/%s: %w", ns, svc.TargetService, err)
	}
	if svc.WorkloadKind == previewv1alpha1.WorkloadKindDeployment {
		if bw := buildWorkloadFromManifest(ns, svc); bw != nil {
			return bw, nil
		}
		return nil, fmt.Errorf("baseline Deployment %s/%s: %w", ns, svc.TargetService, err)
	}

	// Auto-detect StatefulSet when WorkloadKind is unspecified and Deployment was not found (W3).
	sts := &appsv1.StatefulSet{}
	if stsErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.TargetService}, sts); stsErr == nil {
		return &baselineWorkload{
			Kind:        previewv1alpha1.WorkloadKindStatefulSet,
			Name:        sts.Name,
			Annotations: sts.Annotations,
			Template:    sts.Spec.Template,
			StatefulSet: sts,
		}, nil
	}

	if bw := buildWorkloadFromManifest(ns, svc); bw != nil {
		return bw, nil
	}

	return nil, fmt.Errorf("baseline Deployment or StatefulSet %s/%s not found: %w", ns, svc.TargetService, err)
}

// applyServiceManifestOverride overlays PR manifest Service port/headless changes on a baseline Service,
// or synthesizes a Service spec when CreateIfMissing is set for a brand-new PR workload/Service.
func applyServiceManifestOverride(baselineSvc *corev1.Service, svc previewv1alpha1.ServiceOverride) *corev1.Service {
	if svc.Manifest == nil || svc.Manifest.Service == nil {
		return baselineSvc
	}
	ms := svc.Manifest.Service
	if baselineSvc == nil {
		if (!ms.CreateIfMissing && !svc.Manifest.CreateIfMissing) || len(ms.Ports) == 0 {
			return nil
		}
		out := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: svc.EffectiveServiceName()},
			Spec: corev1.ServiceSpec{
				Type:  corev1.ServiceTypeClusterIP,
				Ports: append([]corev1.ServicePort(nil), ms.Ports...),
			},
		}
		if ms.Headless != nil && *ms.Headless {
			out.Spec.ClusterIP = corev1.ClusterIPNone
		}
		if ms.PublishNotReadyAddresses != nil {
			out.Spec.PublishNotReadyAddresses = *ms.PublishNotReadyAddresses
		}
		return out
	}

	out := baselineSvc.DeepCopy()
	if len(ms.Ports) > 0 {
		out.Spec.Ports = append([]corev1.ServicePort(nil), ms.Ports...)
	}
	if ms.Headless != nil {
		if *ms.Headless {
			out.Spec.ClusterIP = corev1.ClusterIPNone
		} else if out.Spec.ClusterIP == corev1.ClusterIPNone {
			out.Spec.ClusterIP = ""
		}
	}
	if ms.PublishNotReadyAddresses != nil {
		out.Spec.PublishNotReadyAddresses = *ms.PublishNotReadyAddresses
	}
	return out
}

// reconcileSecret creates or updates the shared per-preview Secret holding Postgres/Redis connection credentials.
func reconcileSecret(ctx context.Context, c client.Client, scheme *runtime.Scheme, preview *previewv1alpha1.PreviewEnvironment, secretData map[string]string) error {
	return reconcileNamedSecret(ctx, c, scheme, preview, preview.SecretName(), secretData)
}

func reconcileNamedSecret(ctx context.Context, c client.Client, scheme *runtime.Scheme, preview *previewv1alpha1.PreviewEnvironment, name string, secretData map[string]string) error {
	ns := preview.Spec.BaseNamespace

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Secret{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(err) {
			sec := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    previewEnvLabels(preview.Name),
				},
				Type:       corev1.SecretTypeOpaque,
				StringData: secretData,
			}
			setOwnerRefIfSameNamespace(preview, sec, scheme)
			return c.Create(ctx, sec)
		} else if err != nil {
			return err
		}
		if ownerErr := assertOwnedByPreview("Secret", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		existing.Labels = previewEnvLabels(preview.Name)
		existing.Data = make(map[string][]byte, len(secretData))
		for k, v := range secretData {
			existing.Data[k] = []byte(v)
		}
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	})
}

// workloadReconcileArtifacts tracks auxiliary resources created while reconciling a workload
// so stale artifacts can be pruned on every reconcile.
type workloadReconcileArtifacts struct {
	Deployments     map[string]struct{}
	StatefulSets    map[string]struct{}
	Services        map[string]struct{}
	ConfigMaps      map[string]struct{}
	Secrets         map[string]struct{}
	PVCs            map[string]struct{}
	NetworkPolicies map[string]struct{}
}

func newWorkloadArtifacts() *workloadReconcileArtifacts {
	return &workloadReconcileArtifacts{
		Deployments:     map[string]struct{}{},
		StatefulSets:    map[string]struct{}{},
		Services:        map[string]struct{}{},
		ConfigMaps:      map[string]struct{}{},
		Secrets:         map[string]struct{}{},
		PVCs:            map[string]struct{}{},
		NetworkPolicies: map[string]struct{}{},
	}
}

// buildPreviewPodTemplate transforms a baseline PodTemplateSpec into an isolated preview template:
// - copies annotations (minus exclude list) (W6)
// - isolates labels (W5)
// - swaps target container image + multi-container overrides (W8)
// - applies preview image and env to init containers (W1)
// - injects secret env vars, valueFrom/remove env overrides, and optional service URL rewrites (W7, R5)
// - applies resource overrides (W9)
// - applies volume overrides (emptyDir, ephemeralPVC, subPath, configMap, secret, replace) and ConfigMap overrides (W2)
func buildPreviewPodTemplate(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineTemplate corev1.PodTemplateSpec,
	secretEnvMap map[string]string, // envVarName -> secretKey
	swappedSvcHosts map[string]string, // baselineSvcName -> previewSvcName (for R5 URL rewrites)
	lockedEnvs []previewv1alpha1.EnvVarOverride, // mandatory ServiceProfile envs always applied LAST (S7)
	hookOutputs map[string]string, // dynamic outputs from preProvision hooks for ConfigMap overrides (X4)
	artifacts *workloadReconcileArtifacts,
) (corev1.PodTemplateSpec, error) {
	return buildPreviewPodTemplateWithContext(ctx, c, scheme, preview, svc, baselineTemplate, secretEnvMap, swappedSvcHosts, lockedEnvs, hookOutputs, nil, nil, artifacts)
}

func buildPreviewPodTemplateWithContext(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineTemplate corev1.PodTemplateSpec,
	secretEnvMap map[string]string,
	swappedSvcHosts map[string]string,
	lockedEnvs []previewv1alpha1.EnvVarOverride,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string, // additional {{...}} placeholders (Postgres, Redis, EphemeralServices)
	esoSecretRenameMap map[string]string, // baseline K8s Secret -> ESO-synced preview K8s Secret
	artifacts *workloadReconcileArtifacts,
) (corev1.PodTemplateSpec, error) {
	return buildPreviewPodTemplateFull(ctx, c, scheme, preview, svc, baselineTemplate, false, secretEnvMap, swappedSvcHosts, lockedEnvs, hookOutputs, extraTemplateVars, esoSecretRenameMap, artifacts)
}

func buildPreviewPodTemplateFull(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineTemplate corev1.PodTemplateSpec,
	fromManifest bool,
	secretEnvMap map[string]string,
	swappedSvcHosts map[string]string,
	lockedEnvs []previewv1alpha1.EnvVarOverride,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string,
	esoSecretRenameMap map[string]string,
	artifacts *workloadReconcileArtifacts,
) (corev1.PodTemplateSpec, error) {
	ns := preview.Spec.BaseNamespace
	managedLabels := previewManagedLabels(preview.Name, svc.TargetService)
	podSpec := baselineTemplate.Spec.DeepCopy()

	// Capture pre-patch primary container image so initContainers matching the baseline image still receive
	// the preview image even when podSpecPatch already updated the main container image.
	var prePatchBaselineImage string
	if len(podSpec.Containers) > 0 {
		if svc.ContainerName != "" {
			for _, ctr := range podSpec.Containers {
				if ctr.Name == svc.ContainerName {
					prePatchBaselineImage = ctr.Image
					break
				}
			}
		} else {
			prePatchBaselineImage = podSpec.Containers[0].Image
		}
	}

	// Apply PR manifest Strategic Merge Patch onto the baseline PodSpec before Klados isolation overrides.
	if svc.Manifest != nil && !fromManifest && svc.Manifest.PodSpecPatch != nil && len(strings.TrimSpace(string(svc.Manifest.PodSpecPatch.Raw))) > 0 {
		patched, err := applyPodSpecPatch(podSpec, svc.Manifest.PodSpecPatch)
		if err != nil {
			return corev1.PodTemplateSpec{}, fmt.Errorf("service %q manifest podSpecPatch: %w", svc.TargetService, err)
		}
		podSpec = patched
	}

	if len(podSpec.Containers) == 0 {
		return corev1.PodTemplateSpec{}, fmt.Errorf("baseline workload %s/%s has no containers", ns, svc.TargetService)
	}

	// Find primary target container.
	targetIdx := 0
	if svc.ContainerName != "" {
		targetIdx = -1
		for i := range podSpec.Containers {
			if podSpec.Containers[i].Name == svc.ContainerName {
				targetIdx = i
				break
			}
		}
		if targetIdx < 0 {
			return corev1.PodTemplateSpec{}, fmt.Errorf("container %q not found in baseline workload %s/%s", svc.ContainerName, ns, svc.TargetService)
		}
	}

	baselineImage := podSpec.Containers[targetIdx].Image
	effectiveImage := svc.Image
	if effectiveImage == "" {
		effectiveImage = baselineImage
	}
	podSpec.Containers[targetIdx].Image = effectiveImage

	// Index explicit per-container overrides (W8).
	containerOverrides := make(map[string]previewv1alpha1.ContainerOverride, len(svc.Containers))
	for _, co := range svc.Containers {
		containerOverrides[co.Name] = co
	}

	// Build sorted env var keys from secretEnvMap for deterministic ordering.
	secretEnvNames := make([]string, 0, len(secretEnvMap))
	for k := range secretEnvMap {
		secretEnvNames = append(secretEnvNames, k)
	}
	sort.Strings(secretEnvNames)

	applyPreviewEnvs := func(envs []corev1.EnvVar, extraOverrides []previewv1alpha1.EnvVarOverride) []corev1.EnvVar {
		if preview.Spec.Routing != nil && preview.Spec.Routing.RewriteServiceURLs && len(swappedSvcHosts) > 0 {
			envs = rewriteEnvServiceURLs(envs, ns, swappedSvcHosts)
		}
		// Prepend PREVIEW_ID at index 0 so Kubernetes $(PREVIEW_ID) expansion works in any subsequent env var.
		// Injected credentials follow it, so any override can reference them the same way.
		for i := len(secretEnvNames) - 1; i >= 0; i-- {
			envName := secretEnvNames[i]
			envs = prependEnvVar(envs, corev1.EnvVar{
				Name: envName,
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: preview.SecretName()},
						Key:                  secretEnvMap[envName],
					},
				},
			})
		}
		envs = prependEnvVar(envs, corev1.EnvVar{
			Name:  "PREVIEW_ID",
			Value: preview.Name,
		})
		for _, ov := range preview.Spec.EnvOverrides {
			envs = applyEnvOverride(envs, ov)
		}
		for _, ov := range svc.EnvOverrides {
			envs = applyEnvOverride(envs, ov)
		}
		for _, ov := range extraOverrides {
			envs = applyEnvOverride(envs, ov)
		}
		// Locked ServiceProfile env overrides ALWAYS win last so callers cannot bypass them
		// via services[].containers[].envOverrides (S7).
		for _, ov := range lockedEnvs {
			envs = applyEnvOverride(envs, ov)
		}
		return envs
	}

	// Apply env, image, and resources to primary container and any containers listed in svc.Containers (W8, W9).
	for i := range podSpec.Containers {
		ctr := &podSpec.Containers[i]
		co, hasOverride := containerOverrides[ctr.Name]
		if hasOverride {
			if co.Image != "" {
				ctr.Image = co.Image
			}
			ctr.Env = applyPreviewEnvs(ctr.Env, co.EnvOverrides)
			if co.Resources != nil {
				ctr.Resources = *co.Resources.DeepCopy()
			}
		} else if i == targetIdx {
			ctr.Env = applyPreviewEnvs(ctr.Env, nil)
		}

		// Apply service-level or spec-level resource overrides on primary container if not set per-container (W9).
		if i == targetIdx && (!hasOverride || co.Resources == nil) {
			if svc.Resources != nil {
				ctr.Resources = *svc.Resources.DeepCopy()
			} else if preview.Spec.Resources != nil {
				ctr.Resources = *preview.Spec.Resources.DeepCopy()
			}
		}
	}

	// Apply preview image (when matching baselineImage or explicitly overridden) and env to initContainers (W1).
	updateInits := svc.EffectiveUpdateInitContainers()
	matchesBaselineImage := func(img string) bool {
		return img == baselineImage || (prePatchBaselineImage != "" && img == prePatchBaselineImage)
	}
	for i := range podSpec.InitContainers {
		ic := &podSpec.InitContainers[i]
		co, hasOverride := containerOverrides[ic.Name]
		if hasOverride {
			if co.Image != "" {
				ic.Image = co.Image
			} else if updateInits && matchesBaselineImage(ic.Image) {
				ic.Image = effectiveImage
			}
			ic.Env = applyPreviewEnvs(ic.Env, co.EnvOverrides)
			if co.Resources != nil {
				ic.Resources = *co.Resources.DeepCopy()
			}
		} else if updateInits {
			if matchesBaselineImage(ic.Image) {
				ic.Image = effectiveImage
			}
			ic.Env = applyPreviewEnvs(ic.Env, nil)
		}
	}

	// Apply ConfigMap overrides: clone baseline ConfigMaps with modified keys, hook outputs (X4),
	// optional service URL rewrites (R5), and rewire references (W2).
	cmOverrides := mergeConfigMapOverrides(preview.Spec.ConfigMapOverrides, svc.ConfigMapOverrides)
	if len(cmOverrides) > 0 {
		cmRenameMap := make(map[string]string, len(cmOverrides))
		for _, ov := range cmOverrides {
			clonedName, err := reconcileClonedConfigMap(ctx, c, scheme, preview, svc.TargetService, ov, hookOutputs, extraTemplateVars, swappedSvcHosts)
			if err != nil {
				return corev1.PodTemplateSpec{}, err
			}
			cmRenameMap[ov.Name] = clonedName
			artifacts.ConfigMaps[clonedName] = struct{}{}
		}
		rewireConfigMapReferences(podSpec, cmRenameMap)
	}

	// Rewire ESO-synced preview Kubernetes Secrets before SecretOverrides so SecretOverrides can
	// cleanly layer on top of ESO-synced preview Secrets when both target the same baseline Secret.
	if len(esoSecretRenameMap) > 0 {
		rewireSecretReferences(podSpec, esoSecretRenameMap)
	}

	// Apply Secret overrides: clone baseline (or ESO-synced preview) Secrets with modified keys and rewire references.
	secOverrides := mergeSecretOverrides(preview.Spec.SecretOverrides, svc.SecretOverrides)
	if len(secOverrides) > 0 {
		secRenameMap := make(map[string]string, len(secOverrides))
		for _, ov := range secOverrides {
			sourceName := ov.Name
			if esoName, ok := esoSecretRenameMap[ov.Name]; ok && esoName != "" {
				sourceName = esoName
			}
			clonedName, err := reconcileClonedSecret(ctx, c, scheme, preview, svc.TargetService, sourceName, ov, hookOutputs, extraTemplateVars, swappedSvcHosts)
			if err != nil {
				return corev1.PodTemplateSpec{}, err
			}
			secRenameMap[ov.Name] = clonedName
			if sourceName != ov.Name {
				secRenameMap[sourceName] = clonedName
			}
			artifacts.Secrets[clonedName] = struct{}{}
		}
		rewireSecretReferences(podSpec, secRenameMap)
	}

	// Apply Volume overrides (emptyDir, ephemeralPVC, subPath, configMap, secret, replace) (W2).
	volOverrides := mergeVolumeOverrides(preview.Spec.VolumeOverrides, svc.VolumeOverrides)
	for _, ov := range volOverrides {
		if err := applyVolumeOverride(ctx, c, scheme, preview, svc.TargetService, podSpec, ov, artifacts); err != nil {
			return corev1.PodTemplateSpec{}, err
		}
	}

	// Copy baseline pod template annotations, apply manifest annotation diffs, and filter excluded annotations (W6).
	mergedAnn := make(map[string]string, len(baselineTemplate.Annotations))
	for k, v := range baselineTemplate.Annotations {
		mergedAnn[k] = v
	}
	if svc.Manifest != nil {
		for _, k := range svc.Manifest.RemovePodAnnotations {
			delete(mergedAnn, k)
		}
		for k, v := range svc.Manifest.PodAnnotations {
			mergedAnn[k] = v
		}
	}
	copiedAnnotations := filterPodAnnotations(mergedAnn, preview.Spec.ExcludePodAnnotations)

	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      managedLabels,
			Annotations: copiedAnnotations,
		},
		Spec: *podSpec,
	}, nil
}

// reconcileWorkload clones one baseline Deployment or StatefulSet with preview overrides.
// When desiredReplicas is 0 (idle scale-to-zero), scales the preview workload to 0 replicas.
// Returns (ready, podFailureMessage, resolvedDevPorts, error).
func reconcileWorkload(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baseline *baselineWorkload,
	baselineSvc *corev1.Service,
	secretEnvMap map[string]string,
	swappedSvcHosts map[string]string,
	lockedEnvs []previewv1alpha1.EnvVarOverride,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string,
	esoSecretRenameMap map[string]string,
	desiredReplicas int32,
	devPolicy DevRuntimePolicy,
	tunnelImage string,
	devAuthSecret string,
	artifacts *workloadReconcileArtifacts,
) (bool, string, []int32, error) {
	template, err := buildPreviewPodTemplateFull(ctx, c, scheme, preview, svc, baseline.Template, baseline.FromManifest, secretEnvMap, swappedSvcHosts, lockedEnvs, hookOutputs, extraTemplateVars, esoSecretRenameMap, artifacts)
	if err != nil {
		return false, "", nil, err
	}

	var devPorts []int32
	if svc.Dev.IsEnabled() {
		devPorts, err = applyDevModeToPodTemplate(ctx, c, scheme, preview, svc, baselineSvc, &template, devPolicy, tunnelImage, devAuthSecret, artifacts)
		if err != nil {
			return false, "", nil, err
		}
	}

	var ready bool
	if baseline.Kind == previewv1alpha1.WorkloadKindStatefulSet {
		ready, err = reconcileStatefulSet(ctx, c, scheme, preview, svc, baseline.StatefulSet, template, desiredReplicas, artifacts)
	} else {
		ready, err = reconcileDeployment(ctx, c, scheme, preview, svc, template, desiredReplicas, artifacts)
	}
	if err != nil {
		return false, "", nil, err
	}

	var diagMsg string
	if desiredReplicas > 0 && !ready {
		diagMsg = inspectPreviewPodIssues(ctx, c, preview.Spec.BaseNamespace, preview.Name, svc.TargetService)
	}
	return ready, diagMsg, devPorts, nil
}

func reconcileDeployment(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	template corev1.PodTemplateSpec,
	desiredReplicas int32,
	artifacts *workloadReconcileArtifacts,
) (bool, error) {
	ns := preview.Spec.BaseNamespace
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	replicas := desiredReplicas
	selectorLabels := previewSelectorLabels(preview.Name, svc.TargetService)
	managedLabels := previewManagedLabels(preview.Name, svc.TargetService)

	artifacts.Deployments[workloadName] = struct{}{}
	tplHash := computeTemplateHash(template)

	desired := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        workloadName,
			Namespace:   ns,
			Labels:      managedLabels,
			Annotations: map[string]string{AnnotationTemplateHash: tplHash},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: selectorLabels,
			},
			Template: template,
		},
	}
	setOwnerRefIfSameNamespace(preview, desired, scheme)

	var ready bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &appsv1.Deployment{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: workloadName}, existing)
		if apierrors.IsNotFound(getErr) {
			ready = false
			return c.Create(ctx, desired.DeepCopy())
		} else if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Deployment", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		prevHash := ""
		if existing.Annotations != nil {
			prevHash = existing.Annotations[AnnotationTemplateHash]
		}
		templateChanged := prevHash != tplHash
		replicasChanged := existing.Spec.Replicas == nil || *existing.Spec.Replicas != replicas

		// Skip API-server update when template hash and replica count are unchanged (prevents
		// false-positive rollout loops from K8s PodSpec defaulting and reduces API churn).
		if !templateChanged && !replicasChanged {
			if replicas == 0 {
				ready = false
				return nil
			}
			ready = isDeploymentRolloutComplete(existing, replicas)
			return nil
		}

		existing.Labels = managedLabels
		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}
		existing.Annotations[AnnotationTemplateHash] = tplHash
		existing.Spec.Replicas = &replicas
		existing.Spec.Template = template
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return updateErr
		}

		// Template or replica count just changed -> wait for the new rollout to complete (L10).
		ready = false
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("reconcile preview deployment %s: %w", workloadName, err)
	}
	return ready, nil
}

func reconcileStatefulSet(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baseline *appsv1.StatefulSet,
	template corev1.PodTemplateSpec,
	desiredReplicas int32,
	artifacts *workloadReconcileArtifacts,
) (bool, error) {
	ns := preview.Spec.BaseNamespace
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	replicas := desiredReplicas
	selectorLabels := previewSelectorLabels(preview.Name, svc.TargetService)
	managedLabels := previewManagedLabels(preview.Name, svc.TargetService)

	artifacts.StatefulSets[workloadName] = struct{}{}

	// Index volume names overridden into podSpec.Volumes so we don't collide with VolumeClaimTemplates.
	replacedVols := make(map[string]struct{})
	for _, ov := range mergeVolumeOverrides(preview.Spec.VolumeOverrides, svc.VolumeOverrides) {
		if ov.Mode != previewv1alpha1.VolumeOverrideSubPath {
			replacedVols[ov.Name] = struct{}{}
		}
	}

	vcts := make([]corev1.PersistentVolumeClaim, 0, len(baseline.Spec.VolumeClaimTemplates))
	for i := range baseline.Spec.VolumeClaimTemplates {
		if _, replaced := replacedVols[baseline.Spec.VolumeClaimTemplates[i].Name]; replaced {
			continue
		}
		var pvc corev1.PersistentVolumeClaim
		baseline.Spec.VolumeClaimTemplates[i].DeepCopyInto(&pvc)
		pvc.ResourceVersion = ""
		pvc.UID = ""
		pvc.CreationTimestamp = metav1.Time{}
		if pvc.Labels == nil {
			pvc.Labels = map[string]string{}
		}
		for k, v := range managedLabels {
			pvc.Labels[k] = v
		}
		pvc.Labels["klados.io/component"] = "statefulset-pvc"
		vcts = append(vcts, pvc)
	}

	podMgmt := baseline.Spec.PodManagementPolicy
	if podMgmt == "" {
		podMgmt = appsv1.ParallelPodManagement
	}

	tplHash := computeTemplateHash(template)
	desired := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:        workloadName,
			Namespace:   ns,
			Labels:      managedLabels,
			Annotations: map[string]string{AnnotationTemplateHash: tplHash},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:             &replicas,
			ServiceName:          workloadName,
			PodManagementPolicy:  podMgmt,
			UpdateStrategy:       baseline.Spec.UpdateStrategy,
			Selector:             &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template:             template,
			VolumeClaimTemplates: vcts,
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
				// Retain on scale-to-0 so idleSleepAfter does not wipe StatefulSet PVCs; WhenDeleted cleans up on teardown.
				WhenScaled: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, desired, scheme)

	var ready bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &appsv1.StatefulSet{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: workloadName}, existing)
		if apierrors.IsNotFound(getErr) {
			ready = false
			return c.Create(ctx, desired.DeepCopy())
		} else if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("StatefulSet", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		prevHash := ""
		if existing.Annotations != nil {
			prevHash = existing.Annotations[AnnotationTemplateHash]
		}
		templateChanged := prevHash != tplHash
		replicasChanged := existing.Spec.Replicas == nil || *existing.Spec.Replicas != replicas

		if !templateChanged && !replicasChanged {
			if replicas == 0 {
				ready = false
				return nil
			}
			ready = isStatefulSetRolloutComplete(existing, replicas)
			return nil
		}

		existing.Labels = managedLabels
		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}
		existing.Annotations[AnnotationTemplateHash] = tplHash
		existing.Spec.Replicas = &replicas
		existing.Spec.Template = template
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return updateErr
		}

		ready = false
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("reconcile preview statefulset %s: %w", workloadName, err)
	}
	return ready, nil
}

// reconcileService creates or updates a ClusterIP (or headless) Service selecting one preview service's pods.
// Preserves ClusterIP: None (headless) and PublishNotReadyAddresses for StatefulSets.
// Skipped cleanly when baselineSvc is nil (optional Service for workers - W4).
func reconcileService(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	artifacts *workloadReconcileArtifacts,
) error {
	if baselineSvc == nil {
		return nil
	}
	ns := preview.Spec.BaseNamespace
	svcName := preview.WorkloadNameFor(svc.TargetService)
	artifacts.Services[svcName] = struct{}{}

	ports := make([]corev1.ServicePort, len(baselineSvc.Spec.Ports))
	for i, p := range baselineSvc.Spec.Ports {
		ports[i] = corev1.ServicePort{
			Name:        p.Name,
			Protocol:    p.Protocol,
			Port:        p.Port,
			TargetPort:  p.TargetPort,
			AppProtocol: p.AppProtocol,
		}
	}

	isHeadless := baselineSvc.Spec.ClusterIP == corev1.ClusterIPNone
	publishNotReady := baselineSvc.Spec.PublishNotReadyAddresses

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Service{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: svcName}, existing)
		if apierrors.IsNotFound(err) {
			spec := corev1.ServiceSpec{
				Type:                     corev1.ServiceTypeClusterIP,
				Selector:                 previewSelectorLabels(preview.Name, svc.TargetService),
				Ports:                    ports,
				PublishNotReadyAddresses: publishNotReady,
			}
			if isHeadless {
				spec.ClusterIP = corev1.ClusterIPNone
			}
			newSvc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      svcName,
					Namespace: ns,
					Labels:    previewManagedLabels(preview.Name, svc.TargetService),
				},
				Spec: spec,
			}
			setOwnerRefIfSameNamespace(preview, newSvc, scheme)
			return c.Create(ctx, newSvc)
		} else if err != nil {
			return err
		}
		if ownerErr := assertOwnedByPreview("Service", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		existing.Labels = previewManagedLabels(preview.Name, svc.TargetService)
		existing.Spec.Selector = previewSelectorLabels(preview.Name, svc.TargetService)
		existing.Spec.Ports = ports
		existing.Spec.PublishNotReadyAddresses = publishNotReady
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	})
}

// reconcileNetworkPolicies clones baseline NetworkPolicies matching a baseline workload's pod labels (W5):
//  1. Policies selecting the baseline pod -> cloned with PodSelector rewritten to previewSelectorLabels
//     so the preview pod retains baseline isolation/egress/ingress protections.
//  2. Policies whose Ingress.From.PodSelector or Egress.To.PodSelector matches the baseline pod ->
//     cloned as a companion allow policy allowing the preview pod as a caller/callee.
func reconcileNetworkPolicies(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselinePodLabels map[string]string,
	artifacts *workloadReconcileArtifacts,
) error {
	if !preview.Spec.EffectiveCloneNetworkPolicies() || len(baselinePodLabels) == 0 {
		return nil
	}
	ns := preview.Spec.BaseNamespace

	npList := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, npList, client.InNamespace(ns)); err != nil {
		// Gracefully skip if NetworkPolicies are unavailable or forbidden in the cluster.
		if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) || runtime.IsNotRegisteredError(err) {
			return nil
		}
		return fmt.Errorf("list NetworkPolicies in %s: %w", ns, err)
	}

	previewSel := metav1.LabelSelector{MatchLabels: previewSelectorLabels(preview.Name, svc.TargetService)}
	baseSet := labels.Set(baselinePodLabels)

	for i := range npList.Items {
		np := &npList.Items[i]
		// Never clone policies already managed by Klados.
		if np.Labels != nil && np.Labels["app.kubernetes.io/managed-by"] == "klados" {
			continue
		}

		// Case 1: Policy's primary PodSelector selects the baseline workload's pods.
		if sel, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector); err == nil && !sel.Empty() && sel.Matches(baseSet) {
			cloneName := safeResourceName(np.Name, svc.TargetService, preview.Name)
			desired := &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:      cloneName,
					Namespace: ns,
					Labels:    previewManagedLabels(preview.Name, svc.TargetService),
				},
				Spec: *np.Spec.DeepCopy(),
			}
			desired.Spec.PodSelector = previewSel
			allowOwnPreview(&desired.Spec, preview.Name)
			if err := upsertNetworkPolicy(ctx, c, scheme, preview, desired); err != nil {
				return err
			}
			artifacts.NetworkPolicies[cloneName] = struct{}{}
		}

		// Case 2: Policy's Ingress.From or Egress.To PodSelector allows the baseline workload as a peer.
		nsMatchesBaseline := func(nsSel *metav1.LabelSelector) bool {
			if nsSel == nil {
				return true
			}
			sel, err := metav1.LabelSelectorAsSelector(nsSel)
			if err != nil {
				return false
			}
			return sel.Empty() || sel.Matches(labels.Set{"kubernetes.io/metadata.name": ns})
		}

		var matchedIngress []networkingv1.NetworkPolicyIngressRule
		for _, ing := range np.Spec.Ingress {
			var matchingPorts []networkingv1.NetworkPolicyPort
			matchingPorts = append(matchingPorts, ing.Ports...)
			for _, from := range ing.From {
				if from.PodSelector == nil || !nsMatchesBaseline(from.NamespaceSelector) {
					continue
				}
				if sel, err := metav1.LabelSelectorAsSelector(from.PodSelector); err == nil && !sel.Empty() && sel.Matches(baseSet) {
					matchedIngress = append(matchedIngress, networkingv1.NetworkPolicyIngressRule{
						Ports: matchingPorts,
						From: []networkingv1.NetworkPolicyPeer{
							{
								PodSelector:       previewSel.DeepCopy(),
								NamespaceSelector: from.NamespaceSelector.DeepCopy(),
							},
						},
					})
					break
				}
			}
		}

		var matchedEgress []networkingv1.NetworkPolicyEgressRule
		for _, eg := range np.Spec.Egress {
			var matchingPorts []networkingv1.NetworkPolicyPort
			matchingPorts = append(matchingPorts, eg.Ports...)
			for _, to := range eg.To {
				if to.PodSelector == nil || !nsMatchesBaseline(to.NamespaceSelector) {
					continue
				}
				if sel, err := metav1.LabelSelectorAsSelector(to.PodSelector); err == nil && !sel.Empty() && sel.Matches(baseSet) {
					matchedEgress = append(matchedEgress, networkingv1.NetworkPolicyEgressRule{
						Ports: matchingPorts,
						To: []networkingv1.NetworkPolicyPeer{
							{
								PodSelector:       previewSel.DeepCopy(),
								NamespaceSelector: to.NamespaceSelector.DeepCopy(),
							},
						},
					})
					break
				}
			}
		}

		if len(matchedIngress) > 0 || len(matchedEgress) > 0 {
			peerCloneName := safeResourceName(np.Name, "peer", svc.TargetService, preview.Name)
			var pTypes []networkingv1.PolicyType
			if len(matchedIngress) > 0 {
				pTypes = append(pTypes, networkingv1.PolicyTypeIngress)
			}
			if len(matchedEgress) > 0 {
				pTypes = append(pTypes, networkingv1.PolicyTypeEgress)
			}
			desired := &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:      peerCloneName,
					Namespace: ns,
					Labels:    previewManagedLabels(preview.Name, svc.TargetService),
				},
				Spec: networkingv1.NetworkPolicySpec{
					PodSelector: *np.Spec.PodSelector.DeepCopy(),
					PolicyTypes: pTypes,
					Ingress:     matchedIngress,
					Egress:      matchedEgress,
				},
			}
			if err := upsertNetworkPolicy(ctx, c, scheme, preview, desired); err != nil {
				return err
			}
			artifacts.NetworkPolicies[peerCloneName] = struct{}{}
		}
	}

	return nil
}

// allowOwnPreview lets a cloned policy's pods talk to the other pods of the same preview (swapped
// services, private Postgres and Redis). Those pods do not carry the baseline labels its rules name.
func allowOwnPreview(spec *networkingv1.NetworkPolicySpec, previewName string) {
	peers := []networkingv1.NetworkPolicyPeer{{
		PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"klados.io/environment": previewName}},
	}}
	// Kubernetes defaults an empty policyTypes to Ingress, plus Egress when egress rules are present.
	ingress := len(spec.PolicyTypes) == 0
	egress := len(spec.PolicyTypes) == 0 && len(spec.Egress) > 0
	for _, t := range spec.PolicyTypes {
		ingress = ingress || t == networkingv1.PolicyTypeIngress
		egress = egress || t == networkingv1.PolicyTypeEgress
	}
	if ingress {
		spec.Ingress = append(spec.Ingress, networkingv1.NetworkPolicyIngressRule{From: peers})
	}
	if egress {
		spec.Egress = append(spec.Egress, networkingv1.NetworkPolicyEgressRule{To: peers})
	}
}

func upsertNetworkPolicy(ctx context.Context, c client.Client, scheme *runtime.Scheme, preview *previewv1alpha1.PreviewEnvironment, desired *networkingv1.NetworkPolicy) error {
	setOwnerRefIfSameNamespace(preview, desired, scheme)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &networkingv1.NetworkPolicy{}
		err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, existing)
		if apierrors.IsNotFound(err) {
			return c.Create(ctx, desired.DeepCopy())
		}
		if err != nil {
			return err
		}
		if ownerErr := assertOwnedByPreview("NetworkPolicy", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = desired.Labels
		existing.Spec = desired.Spec
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	})
}

// cleanupStaleWorkloads deletes any preview-labeled Deployments, StatefulSets, Services,
// ConfigMaps, NetworkPolicies, and (when deletePVCs is true) PVCs that are no longer in the desired set.
func cleanupStaleWorkloads(ctx context.Context, c client.Client, ns, previewName string, artifacts *workloadReconcileArtifacts, deletePVCs bool) error {
	matchLabels := client.MatchingLabels(previewEnvLabels(previewName))
	preview := &previewv1alpha1.PreviewEnvironment{ObjectMeta: metav1.ObjectMeta{Name: previewName}}

	deploys := &appsv1.DeploymentList{}
	if err := c.List(ctx, deploys, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Deployments: %w", err)
	}
	for i := range deploys.Items {
		d := &deploys.Items[i]
		if d.Labels["klados.io/component"] == "redis" || d.Labels["klados.io/component"] == "postgres-ephemeral" || d.Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if _, keep := artifacts.Deployments[d.Name]; !keep {
			if err := c.Delete(ctx, d); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	stss := &appsv1.StatefulSetList{}
	if err := c.List(ctx, stss, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview StatefulSets: %w", err)
	}
	for i := range stss.Items {
		s := &stss.Items[i]
		if _, keep := artifacts.StatefulSets[s.Name]; !keep {
			if err := c.Delete(ctx, s); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	svcs := &corev1.ServiceList{}
	if err := c.List(ctx, svcs, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Services: %w", err)
	}
	for i := range svcs.Items {
		s := &svcs.Items[i]
		if s.Labels["klados.io/component"] == "redis" || s.Labels["klados.io/component"] == "postgres-ephemeral" || s.Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if _, keep := artifacts.Services[s.Name]; !keep {
			if err := c.Delete(ctx, s); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	cms := &corev1.ConfigMapList{}
	if err := c.List(ctx, cms, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview ConfigMaps: %w", err)
	}
	for i := range cms.Items {
		cm := &cms.Items[i]
		if cm.Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if _, keep := artifacts.ConfigMaps[cm.Name]; !keep {
			if err := c.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	secs := &corev1.SecretList{}
	if err := c.List(ctx, secs, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Secrets: %w", err)
	}
	for i := range secs.Items {
		sec := &secs.Items[i]
		if sec.Labels["klados.io/component"] != "secret-override" && sec.Labels["klados.io/component"] != "dev-auth" {
			continue
		}
		if _, keep := artifacts.Secrets[sec.Name]; !keep {
			if err := c.Delete(ctx, sec); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	if deletePVCs {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := c.List(ctx, pvcs, client.InNamespace(ns), matchLabels); err != nil {
			return fmt.Errorf("list preview PVCs: %w", err)
		}
		for i := range pvcs.Items {
			pvc := &pvcs.Items[i]
			// Keep live PVCs created by active preview StatefulSet VolumeClaimTemplates.
			if pvc.Labels["klados.io/component"] == "statefulset-pvc" {
				if svcName := pvc.Labels["klados.io/service"]; svcName != "" {
					if _, activeSts := artifacts.StatefulSets[preview.WorkloadNameFor(svcName)]; activeSts {
						continue
					}
				}
			}
			if _, keep := artifacts.PVCs[pvc.Name]; !keep {
				if err := c.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
					return err
				}
			}
		}
	}

	nps := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, nps, client.InNamespace(ns), matchLabels); err == nil {
		for i := range nps.Items {
			np := &nps.Items[i]
			if np.Labels["klados.io/component"] == "redis" || np.Labels["klados.io/component"] == "postgres-ephemeral" || np.Labels["klados.io/component"] == "ephemeral-service" {
				continue
			}
			if _, keep := artifacts.NetworkPolicies[np.Name]; !keep {
				if err := c.Delete(ctx, np); err != nil && !apierrors.IsNotFound(err) {
					return err
				}
			}
		}
	} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) && !runtime.IsNotRegisteredError(err) {
		return fmt.Errorf("list preview NetworkPolicies: %w", err)
	}

	return nil
}

// cleanupWorkloads deletes preview Deployments, StatefulSets, Services, ConfigMaps, and NetworkPolicies.
// When deletePersistent is true (after postTeardown hooks complete), it also deletes preview PVCs and
// the shared preview Secret so postTeardown hooks can still read hook outputs and detach/unregister PVCs.
func cleanupWorkloads(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, deletePersistent bool) error {
	ns := preview.Spec.BaseNamespace
	matchLabels := client.MatchingLabels(previewEnvLabels(preview.Name))

	deploys := &appsv1.DeploymentList{}
	if err := c.List(ctx, deploys, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Deployments for teardown: %w", err)
	}
	for i := range deploys.Items {
		if deploys.Items[i].Labels["klados.io/component"] == "redis" || deploys.Items[i].Labels["klados.io/component"] == "postgres-ephemeral" || deploys.Items[i].Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if delErr := c.Delete(ctx, &deploys.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
	}

	stss := &appsv1.StatefulSetList{}
	if err := c.List(ctx, stss, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview StatefulSets for teardown: %w", err)
	}
	for i := range stss.Items {
		if delErr := c.Delete(ctx, &stss.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
	}

	svcs := &corev1.ServiceList{}
	if err := c.List(ctx, svcs, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Services for teardown: %w", err)
	}
	for i := range svcs.Items {
		if svcs.Items[i].Labels["klados.io/component"] == "redis" || svcs.Items[i].Labels["klados.io/component"] == "postgres-ephemeral" || svcs.Items[i].Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if delErr := c.Delete(ctx, &svcs.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
	}

	cms := &corev1.ConfigMapList{}
	if err := c.List(ctx, cms, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview ConfigMaps for teardown: %w", err)
	}
	for i := range cms.Items {
		if cms.Items[i].Labels["klados.io/component"] == "ephemeral-service" {
			continue
		}
		if delErr := c.Delete(ctx, &cms.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
	}

	secs := &corev1.SecretList{}
	if err := c.List(ctx, secs, client.InNamespace(ns), matchLabels); err != nil {
		return fmt.Errorf("list preview Secrets for teardown: %w", err)
	}
	for i := range secs.Items {
		if secs.Items[i].Labels["klados.io/component"] != "secret-override" && secs.Items[i].Labels["klados.io/component"] != "dev-auth" {
			continue
		}
		if delErr := c.Delete(ctx, &secs.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
	}

	if deletePersistent {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := c.List(ctx, pvcs, client.InNamespace(ns), matchLabels); err != nil {
			return fmt.Errorf("list preview PVCs for teardown: %w", err)
		}
		for i := range pvcs.Items {
			if delErr := c.Delete(ctx, &pvcs.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
	}

	nps := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, nps, client.InNamespace(ns), matchLabels); err == nil {
		for i := range nps.Items {
			if nps.Items[i].Labels["klados.io/component"] == "redis" || nps.Items[i].Labels["klados.io/component"] == "postgres-ephemeral" || nps.Items[i].Labels["klados.io/component"] == "ephemeral-service" {
				continue
			}
			if delErr := c.Delete(ctx, &nps.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
	} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) && !runtime.IsNotRegisteredError(err) {
		return fmt.Errorf("list preview NetworkPolicies for teardown: %w", err)
	}

	if deletePersistent {
		existingSec := &corev1.Secret{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: preview.SecretName()}, existingSec)
		if getErr == nil {
			if assertOwnedByPreview("Secret", existingSec, preview.Name) == nil {
				if err := c.Delete(ctx, existingSec); err != nil && !apierrors.IsNotFound(err) {
					return err
				}
			}
		} else if !apierrors.IsNotFound(getErr) {
			return fmt.Errorf("get preview Secret for teardown: %w", getErr)
		}
	}
	return nil
}

// isDeploymentRolloutComplete mirrors kubectl rollout status (L10):
// ensures observedGeneration caught up, updatedReplicas reached desired, no old replicas remain
// (so a crashing new pod cannot hide behind an old available pod), and availableReplicas >= desired.
func isDeploymentRolloutComplete(d *appsv1.Deployment, desired int32) bool {
	if d.Generation > 0 && d.Status.ObservedGeneration < d.Generation {
		return false
	}
	// If the cluster reports UpdatedReplicas or Replicas, verify old pods have fully rolled out.
	if d.Status.Replicas > 0 && d.Status.UpdatedReplicas < desired {
		return false
	}
	if d.Status.Replicas > d.Status.UpdatedReplicas && d.Status.UpdatedReplicas > 0 {
		return false
	}
	if d.Status.UnavailableReplicas > 0 {
		return false
	}
	return d.Status.AvailableReplicas >= desired || (d.Status.AvailableReplicas == 0 && d.Status.ReadyReplicas >= desired && d.Status.Replicas == 0)
}

func isStatefulSetRolloutComplete(s *appsv1.StatefulSet, desired int32) bool {
	if s.Generation > 0 && s.Status.ObservedGeneration < s.Generation {
		return false
	}
	if s.Status.UpdateRevision != "" && s.Status.CurrentRevision != "" && s.Status.UpdateRevision != s.Status.CurrentRevision {
		return false
	}
	if s.Status.Replicas > 0 && s.Status.UpdatedReplicas < desired {
		return false
	}
	return s.Status.ReadyReplicas >= desired || s.Status.AvailableReplicas >= desired
}

// inspectPreviewPodIssues inspects pods for a preview service and returns a concise diagnostic
// message for ImagePullBackOff, CrashLoopBackOff, CreateContainerConfigError, OOMKilled, or Unschedulable (L6).
func inspectPreviewPodIssues(ctx context.Context, c client.Client, ns, previewName, targetService string) string {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels(previewSelectorLabels(previewName, targetService))); err != nil {
		return ""
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
				return fmt.Sprintf("pod %s unschedulable: %s", pod.Name, cond.Message)
			}
		}
		allStatuses := append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...)
		allStatuses = append(allStatuses, pod.Status.ContainerStatuses...)
		for _, cs := range allStatuses {
			if cs.State.Waiting != nil {
				switch cs.State.Waiting.Reason {
				case "ImagePullBackOff", "ErrImagePull", "CrashLoopBackOff", "CreateContainerConfigError", "CreateContainerError", "InvalidImageName":
					return fmt.Sprintf("pod %s container %s: %s (%s)", pod.Name, cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
				}
			}
			if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.Reason == "OOMKilled" {
				return fmt.Sprintf("pod %s container %s: OOMKilled", pod.Name, cs.Name)
			}
		}
	}
	return ""
}

// --- Volume & ConfigMap override helpers (W2) ---

func mergeVolumeOverrides(global, perSvc []previewv1alpha1.VolumeOverride) []previewv1alpha1.VolumeOverride {
	if len(global) == 0 {
		return perSvc
	}
	if len(perSvc) == 0 {
		return global
	}
	byName := make(map[string]previewv1alpha1.VolumeOverride, len(global)+len(perSvc))
	var order []string
	for _, v := range global {
		if _, seen := byName[v.Name]; !seen {
			order = append(order, v.Name)
		}
		byName[v.Name] = v
	}
	for _, v := range perSvc {
		if _, seen := byName[v.Name]; !seen {
			order = append(order, v.Name)
		}
		byName[v.Name] = v
	}
	out := make([]previewv1alpha1.VolumeOverride, 0, len(order))
	for _, n := range order {
		out = append(out, byName[n])
	}
	return out
}

func removeStringFromSlice(items []string, target string) []string {
	if len(items) == 0 {
		return items
	}
	out := items[:0]
	for _, item := range items {
		if item != target {
			out = append(out, item)
		}
	}
	return out
}

func mergeConfigMapOverrides(global, perSvc []previewv1alpha1.ConfigMapOverride) []previewv1alpha1.ConfigMapOverride {
	if len(global) == 0 {
		return perSvc
	}
	if len(perSvc) == 0 {
		return global
	}
	byName := make(map[string]*previewv1alpha1.ConfigMapOverride, len(global)+len(perSvc))
	var order []string
	add := func(ov previewv1alpha1.ConfigMapOverride) {
		if existing, ok := byName[ov.Name]; ok {
			if existing.Data == nil {
				existing.Data = map[string]string{}
			}
			for _, rk := range ov.RemoveKeys {
				delete(existing.Data, rk)
				existing.RemoveKeys = mergeUniqueStrings(existing.RemoveKeys, []string{rk})
			}
			for k, v := range ov.Data {
				existing.Data[k] = v
				existing.RemoveKeys = removeStringFromSlice(existing.RemoveKeys, k)
			}
			return
		}
		order = append(order, ov.Name)
		cp := ov.DeepCopy()
		if cp.Data == nil {
			cp.Data = map[string]string{}
		}
		byName[ov.Name] = cp
	}
	for _, ov := range global {
		add(ov)
	}
	for _, ov := range perSvc {
		add(ov)
	}
	out := make([]previewv1alpha1.ConfigMapOverride, 0, len(order))
	for _, n := range order {
		out = append(out, *byName[n])
	}
	return out
}

func reconcileClonedConfigMap(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	ov previewv1alpha1.ConfigMapOverride,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string,
	swappedSvcHosts map[string]string,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	baseCM := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: ov.Name}, baseCM)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("get baseline ConfigMap %s/%s: %w", ns, ov.Name, err)
	}

	mergedData := map[string]string{}
	var binaryData map[string][]byte
	if err == nil {
		for k, v := range baseCM.Data {
			mergedData[k] = v
		}
		if len(baseCM.BinaryData) > 0 {
			binaryData = make(map[string][]byte, len(baseCM.BinaryData))
			for k, v := range baseCM.BinaryData {
				binaryData[k] = append([]byte(nil), v...)
			}
		}
	}

	for _, rk := range ov.RemoveKeys {
		delete(mergedData, rk)
		if binaryData != nil {
			delete(binaryData, rk)
		}
	}

	replacer := buildOverrideReplacer(preview, targetService, hookOutputs, extraTemplateVars)
	for k, v := range ov.Data {
		mergedData[k] = replacer.Replace(v)
	}

	// If routing.rewriteServiceUrls is enabled, also rewrite swapped service URLs inside ConfigMap values (R5).
	if preview.Spec.Routing != nil && preview.Spec.Routing.RewriteServiceURLs && len(swappedSvcHosts) > 0 {
		for k, v := range mergedData {
			mergedData[k] = rewriteStringServiceURLs(v, ns, swappedSvcHosts)
		}
	}

	clonedName := safeResourceName(ov.Name, targetService, preview.Name)
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clonedName,
			Namespace: ns,
			Labels:    previewManagedLabels(preview.Name, targetService),
		},
		Data:       mergedData,
		BinaryData: binaryData,
	}
	setOwnerRefIfSameNamespace(preview, desired, scheme)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.ConfigMap{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clonedName}, existing)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, desired.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("ConfigMap", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = desired.Labels
		existing.Data = desired.Data
		existing.BinaryData = desired.BinaryData
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	}); err != nil {
		return "", fmt.Errorf("reconcile cloned ConfigMap %s: %w", clonedName, err)
	}

	return clonedName, nil
}

func rewireConfigMapReferences(podSpec *corev1.PodSpec, renameMap map[string]string) {
	for i := range podSpec.Volumes {
		vol := &podSpec.Volumes[i]
		if vol.ConfigMap != nil {
			if newName, ok := renameMap[vol.ConfigMap.Name]; ok {
				vol.ConfigMap.Name = newName
			}
		}
		if vol.Projected != nil {
			for j := range vol.Projected.Sources {
				if vol.Projected.Sources[j].ConfigMap != nil {
					if newName, ok := renameMap[vol.Projected.Sources[j].ConfigMap.Name]; ok {
						vol.Projected.Sources[j].ConfigMap.Name = newName
					}
				}
			}
		}
	}
	rewireContainers := func(containers []corev1.Container) {
		for i := range containers {
			c := &containers[i]
			for j := range c.EnvFrom {
				if c.EnvFrom[j].ConfigMapRef != nil {
					if newName, ok := renameMap[c.EnvFrom[j].ConfigMapRef.Name]; ok {
						c.EnvFrom[j].ConfigMapRef.Name = newName
					}
				}
			}
			for j := range c.Env {
				if c.Env[j].ValueFrom != nil && c.Env[j].ValueFrom.ConfigMapKeyRef != nil {
					if newName, ok := renameMap[c.Env[j].ValueFrom.ConfigMapKeyRef.Name]; ok {
						c.Env[j].ValueFrom.ConfigMapKeyRef.Name = newName
					}
				}
			}
		}
	}
	rewireContainers(podSpec.Containers)
	rewireContainers(podSpec.InitContainers)
}

func buildOverrideReplacer(
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string,
) *strings.Replacer {
	replPairs := []string{
		"{{.PreviewName}}", preview.Name,
		"{{.BaseNamespace}}", preview.Spec.BaseNamespace,
		"{{.WorkloadName}}", preview.WorkloadNameFor(targetService),
		"{{.TargetService}}", targetService,
		"{{.PreviewSecretName}}", preview.SecretName(),
	}
	hookKeys := make([]string, 0, len(hookOutputs))
	for hk := range hookOutputs {
		hookKeys = append(hookKeys, hk)
	}
	sort.Strings(hookKeys)
	for _, hk := range hookKeys {
		replPairs = append(replPairs, "{{.HookOutput."+hk+"}}", hookOutputs[hk])
	}
	extraKeys := make([]string, 0, len(extraTemplateVars))
	for ek := range extraTemplateVars {
		extraKeys = append(extraKeys, ek)
	}
	sort.Strings(extraKeys)
	for _, ek := range extraKeys {
		replPairs = append(replPairs, ek, extraTemplateVars[ek])
	}
	return strings.NewReplacer(replPairs...)
}

func mergeSecretOverrides(global, perSvc []previewv1alpha1.SecretOverride) []previewv1alpha1.SecretOverride {
	if len(global) == 0 && len(perSvc) == 0 {
		return nil
	}
	byName := make(map[string]*previewv1alpha1.SecretOverride, len(global)+len(perSvc))
	var order []string
	add := func(ov previewv1alpha1.SecretOverride) {
		if existing, ok := byName[ov.Name]; ok {
			if existing.Data == nil {
				existing.Data = map[string]string{}
			}
			for k, v := range ov.Data {
				existing.Data[k] = v
			}
			return
		}
		order = append(order, ov.Name)
		cp := ov.DeepCopy()
		if cp.Data == nil {
			cp.Data = map[string]string{}
		}
		byName[ov.Name] = cp
	}
	for _, ov := range global {
		add(ov)
	}
	for _, ov := range perSvc {
		add(ov)
	}
	out := make([]previewv1alpha1.SecretOverride, 0, len(order))
	for _, n := range order {
		out = append(out, *byName[n])
	}
	return out
}

func reconcileClonedSecret(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	sourceSecretName string,
	ov previewv1alpha1.SecretOverride,
	hookOutputs map[string]string,
	extraTemplateVars map[string]string,
	swappedSvcHosts map[string]string,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	baseSec := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: sourceSecretName}, baseSec)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("get baseline Secret %s/%s: %w", ns, sourceSecretName, err)
	}

	mergedData := map[string][]byte{}
	secType := corev1.SecretTypeOpaque
	if err == nil {
		if baseSec.Type != "" {
			secType = baseSec.Type
		}
		for k, v := range baseSec.Data {
			mergedData[k] = append([]byte(nil), v...)
		}
		for k, v := range baseSec.StringData {
			mergedData[k] = []byte(v)
		}
	}

	replacer := buildOverrideReplacer(preview, targetService, hookOutputs, extraTemplateVars)
	for k, v := range ov.Data {
		val := replacer.Replace(v)
		if preview.Spec.Routing != nil && preview.Spec.Routing.RewriteServiceURLs && len(swappedSvcHosts) > 0 {
			val = rewriteStringServiceURLs(val, ns, swappedSvcHosts)
		}
		mergedData[k] = []byte(val)
	}

	clonedName := safeResourceName("sec", ov.Name, targetService, preview.Name)
	labels := previewManagedLabels(preview.Name, targetService)
	labels["klados.io/component"] = "secret-override"
	desired := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clonedName,
			Namespace: ns,
			Labels:    labels,
		},
		Type: secType,
		Data: mergedData,
	}
	setOwnerRefIfSameNamespace(preview, desired, scheme)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Secret{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clonedName}, existing)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, desired.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Secret", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = desired.Labels
		existing.Type = desired.Type
		existing.Data = desired.Data
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	}); err != nil {
		return "", fmt.Errorf("reconcile cloned Secret %s: %w", clonedName, err)
	}

	return clonedName, nil
}

func rewireSecretReferences(podSpec *corev1.PodSpec, renameMap map[string]string) {
	if len(renameMap) == 0 {
		return
	}
	for i := range podSpec.Volumes {
		vol := &podSpec.Volumes[i]
		if vol.Secret != nil {
			if newName, ok := renameMap[vol.Secret.SecretName]; ok {
				vol.Secret.SecretName = newName
			}
		}
		if vol.Projected != nil {
			for j := range vol.Projected.Sources {
				if vol.Projected.Sources[j].Secret != nil {
					if newName, ok := renameMap[vol.Projected.Sources[j].Secret.Name]; ok {
						vol.Projected.Sources[j].Secret.Name = newName
					}
				}
			}
		}
	}
	rewireContainers := func(containers []corev1.Container) {
		for i := range containers {
			c := &containers[i]
			for j := range c.EnvFrom {
				if c.EnvFrom[j].SecretRef != nil {
					if newName, ok := renameMap[c.EnvFrom[j].SecretRef.Name]; ok {
						c.EnvFrom[j].SecretRef.Name = newName
					}
				}
			}
			for j := range c.Env {
				if c.Env[j].ValueFrom != nil && c.Env[j].ValueFrom.SecretKeyRef != nil {
					if newName, ok := renameMap[c.Env[j].ValueFrom.SecretKeyRef.Name]; ok {
						c.Env[j].ValueFrom.SecretKeyRef.Name = newName
					}
				}
			}
		}
	}
	rewireContainers(podSpec.Containers)
	rewireContainers(podSpec.InitContainers)
}

func applyVolumeOverride(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	podSpec *corev1.PodSpec,
	ov previewv1alpha1.VolumeOverride,
	artifacts *workloadReconcileArtifacts,
) error {
	volIdx := -1
	for i := range podSpec.Volumes {
		if podSpec.Volumes[i].Name == ov.Name {
			volIdx = i
			break
		}
	}

	switch ov.Mode {
	case previewv1alpha1.VolumeOverrideSubPath:
		prefix := preview.Name
		if ov.SubPathPrefix != "" {
			prefix = path.Join(ov.SubPathPrefix, preview.Name)
		}
		rewriteMounts := func(containers []corev1.Container) {
			for i := range containers {
				for j := range containers[i].VolumeMounts {
					m := &containers[i].VolumeMounts[j]
					if m.Name == ov.Name {
						if m.SubPath == "" {
							m.SubPath = prefix
						} else {
							m.SubPath = path.Join(prefix, m.SubPath)
						}
					}
				}
			}
		}
		rewriteMounts(podSpec.Containers)
		rewriteMounts(podSpec.InitContainers)
		return nil

	case previewv1alpha1.VolumeOverrideEmptyDir:
		ed := &corev1.EmptyDirVolumeSource{}
		if ov.EmptyDir != nil {
			ed = ov.EmptyDir.DeepCopy()
		}
		src := corev1.VolumeSource{EmptyDir: ed}
		setPodVolume(podSpec, volIdx, ov.Name, src)
		return nil

	case previewv1alpha1.VolumeOverrideEphemeralPVC:
		pvcName := ephemeralPVCName(preview.Name, targetService, ov)
		if err := reconcileEphemeralPVC(ctx, c, scheme, preview, targetService, pvcName, ov.PVC); err != nil {
			return err
		}
		artifacts.PVCs[pvcName] = struct{}{}
		src := corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: pvcName,
			},
		}
		setPodVolume(podSpec, volIdx, ov.Name, src)
		return nil

	case previewv1alpha1.VolumeOverrideConfigMap:
		if ov.ConfigMapName == "" {
			return fmt.Errorf("volumeOverride %q with mode configMap requires configMapName", ov.Name)
		}
		src := corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: ov.ConfigMapName},
			},
		}
		setPodVolume(podSpec, volIdx, ov.Name, src)
		return nil

	case previewv1alpha1.VolumeOverrideSecret:
		if ov.SecretName == "" {
			return fmt.Errorf("volumeOverride %q with mode secret requires secretName", ov.Name)
		}
		src := corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName: ov.SecretName,
			},
		}
		setPodVolume(podSpec, volIdx, ov.Name, src)
		return nil

	case previewv1alpha1.VolumeOverrideReplace:
		if ov.VolumeSource == nil {
			return fmt.Errorf("volumeOverride %q with mode replace requires volumeSource", ov.Name)
		}
		setPodVolume(podSpec, volIdx, ov.Name, *ov.VolumeSource.DeepCopy())
		return nil

	default:
		return fmt.Errorf("unsupported volumeOverride mode %q for volume %q", ov.Mode, ov.Name)
	}
}

func setPodVolume(podSpec *corev1.PodSpec, idx int, name string, src corev1.VolumeSource) {
	if idx >= 0 {
		podSpec.Volumes[idx].VolumeSource = src
	} else {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name:         name,
			VolumeSource: src,
		})
	}
}

func ephemeralPVCName(previewName, targetService string, ov previewv1alpha1.VolumeOverride) string {
	if ov.PVC != nil {
		if shared := strings.TrimSpace(ov.PVC.SharedName); shared != "" {
			return safeResourceName("pvc-shared", shared, previewName)
		}
	}
	return safeResourceName("pvc", targetService, ov.Name, previewName)
}

type normalizedPVCSpec struct {
	service      string
	sharedName   string
	size         resource.Quantity
	storageClass string
	accessModes  []corev1.PersistentVolumeAccessMode
}

func normalizeEphemeralPVCSpec(cfg *previewv1alpha1.PVCVolumeOverride) (resource.Quantity, string, []corev1.PersistentVolumeAccessMode, error) {
	sizeStr := "1Gi"
	modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	storageClass := ""
	if cfg != nil {
		if cfg.Size != "" {
			sizeStr = cfg.Size
		}
		if len(cfg.AccessModes) > 0 {
			modes = append([]corev1.PersistentVolumeAccessMode(nil), cfg.AccessModes...)
		}
		if cfg.StorageClassName != nil {
			storageClass = *cfg.StorageClassName
		}
	}
	qty, err := resource.ParseQuantity(sizeStr)
	if err != nil {
		return resource.Quantity{}, "", nil, fmt.Errorf("invalid ephemeral PVC size %q: %w", sizeStr, err)
	}
	// Deduplicate and sort access modes for order-independent equality comparison.
	seen := make(map[corev1.PersistentVolumeAccessMode]struct{}, len(modes))
	normModes := make([]corev1.PersistentVolumeAccessMode, 0, len(modes))
	for _, m := range modes {
		if _, ok := seen[m]; !ok {
			seen[m] = struct{}{}
			normModes = append(normModes, m)
		}
	}
	sort.Slice(normModes, func(i, j int) bool { return normModes[i] < normModes[j] })
	return qty, storageClass, normModes, nil
}

func sameAccessModes(a, b []corev1.PersistentVolumeAccessMode) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// validateSharedEphemeralPVCs ensures every volumeOverride sharing a pvc.sharedName specifies the
// same size, storageClassName, and accessModes so service ordering cannot silently downgrade a
// shared PVC (e.g., creating ReadWriteOnce when another service requires ReadWriteMany).
func validateSharedEphemeralPVCs(preview *previewv1alpha1.PreviewEnvironment, services []previewv1alpha1.ServiceOverride) error {
	seen := map[string]normalizedPVCSpec{}
	for _, svc := range services {
		for _, ov := range mergeVolumeOverrides(preview.Spec.VolumeOverrides, svc.VolumeOverrides) {
			if ov.Mode != previewv1alpha1.VolumeOverrideEphemeralPVC || ov.PVC == nil {
				continue
			}
			shared := strings.TrimSpace(ov.PVC.SharedName)
			if shared == "" {
				continue
			}
			pvcName := ephemeralPVCName(preview.Name, svc.TargetService, ov)
			qty, sc, modes, err := normalizeEphemeralPVCSpec(ov.PVC)
			if err != nil {
				return err
			}
			if prev, exists := seen[pvcName]; exists {
				if prev.size.Cmp(qty) != 0 || prev.storageClass != sc || !sameAccessModes(prev.accessModes, modes) {
					return fmt.Errorf(
						"shared ephemeralPVC %q (%s) has conflicting specs between service %q and service %q: size (%s vs %s), storageClass (%q vs %q), accessModes (%v vs %v)",
						shared, pvcName, prev.service, svc.TargetService,
						prev.size.String(), qty.String(),
						prev.storageClass, sc,
						prev.accessModes, modes,
					)
				}
				continue
			}
			seen[pvcName] = normalizedPVCSpec{
				service:      svc.TargetService,
				sharedName:   shared,
				size:         qty,
				storageClass: sc,
				accessModes:  modes,
			}
		}
	}
	return nil
}

// collectPreviewPVCEnvVars computes the deterministic KLADOS_PVC_<VOL>=<pvcName> env vars
// for all ephemeralPVC volumeOverrides without creating or modifying cluster resources.
func collectPreviewPVCEnvVars(preview *previewv1alpha1.PreviewEnvironment, services []previewv1alpha1.ServiceOverride) map[string]string {
	pvcEnvs := map[string]string{}
	san := regexp.MustCompile(`[^A-Z0-9]+`)
	for _, svc := range services {
		for _, ov := range mergeVolumeOverrides(preview.Spec.VolumeOverrides, svc.VolumeOverrides) {
			if ov.Mode != previewv1alpha1.VolumeOverrideEphemeralPVC {
				continue
			}
			pvcName := ephemeralPVCName(preview.Name, svc.TargetService, ov)
			key := "KLADOS_PVC_" + strings.Trim(san.ReplaceAllString(strings.ToUpper(ov.Name), "_"), "_")
			pvcEnvs[key] = pvcName
		}
	}
	return pvcEnvs
}

// preCreatePreviewPVCs provisions ephemeralPVC volumes for all services BEFORE preProvision
// hooks run, returning env vars (KLADOS_PVC_<VOL>=<pvcName>) so setup hooks can register
// the preview volumes with external control planes (X4).
func preCreatePreviewPVCs(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	services []previewv1alpha1.ServiceOverride,
) (map[string]string, error) {
	if err := validateSharedEphemeralPVCs(preview, services); err != nil {
		return nil, err
	}
	for _, svc := range services {
		for _, ov := range mergeVolumeOverrides(preview.Spec.VolumeOverrides, svc.VolumeOverrides) {
			if ov.Mode != previewv1alpha1.VolumeOverrideEphemeralPVC {
				continue
			}
			pvcName := ephemeralPVCName(preview.Name, svc.TargetService, ov)
			if err := reconcileEphemeralPVC(ctx, c, scheme, preview, svc.TargetService, pvcName, ov.PVC); err != nil {
				return nil, err
			}
		}
	}
	return collectPreviewPVCEnvVars(preview, services), nil
}

func reconcileEphemeralPVC(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	pvcName string,
	cfg *previewv1alpha1.PVCVolumeOverride,
) error {
	ns := preview.Spec.BaseNamespace
	existing := &corev1.PersistentVolumeClaim{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pvcName}, existing)
	if err == nil {
		return assertOwnedByPreview("PersistentVolumeClaim", existing, preview.Name)
	}
	if !apierrors.IsNotFound(err) {
		return err
	}

	sizeStr := "1Gi"
	accessModes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	var storageClass *string
	isShared := false
	if cfg != nil {
		if cfg.Size != "" {
			sizeStr = cfg.Size
		}
		if len(cfg.AccessModes) > 0 {
			accessModes = append([]corev1.PersistentVolumeAccessMode(nil), cfg.AccessModes...)
		}
		storageClass = cfg.StorageClassName
		isShared = strings.TrimSpace(cfg.SharedName) != ""
	}
	qty, parseErr := resource.ParseQuantity(sizeStr)
	if parseErr != nil {
		return fmt.Errorf("invalid ephemeral PVC size %q: %w", sizeStr, parseErr)
	}

	pvcLabels := previewManagedLabels(preview.Name, targetService)
	if isShared {
		pvcLabels = previewEnvLabels(preview.Name)
		pvcLabels["klados.io/component"] = "shared-pvc"
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ns,
			Labels:    pvcLabels,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      accessModes,
			StorageClassName: storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: qty,
				},
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, pvc, scheme)
	if createErr := c.Create(ctx, pvc); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
		return fmt.Errorf("create ephemeral PVC %s: %w", pvcName, createErr)
	}
	return nil
}

// --- Annotation & Env helpers (W6, W7, R5) ---

func filterPodAnnotations(base map[string]string, extraExcludes []string) map[string]string {
	if len(base) == 0 {
		return nil
	}
	excludes := make([]string, 0, len(defaultExcludedPodAnnotations)+len(extraExcludes))
	excludes = append(excludes, defaultExcludedPodAnnotations...)
	excludes = append(excludes, extraExcludes...)

	out := make(map[string]string, len(base))
	for k, v := range base {
		if matchesExcludePattern(k, excludes) {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func matchesExcludePattern(key string, patterns []string) bool {
	for _, p := range patterns {
		if strings.HasSuffix(p, "*") {
			if strings.HasPrefix(key, strings.TrimSuffix(p, "*")) {
				return true
			}
		} else if key == p {
			return true
		}
	}
	return false
}

func applyEnvOverride(envs []corev1.EnvVar, ov previewv1alpha1.EnvVarOverride) []corev1.EnvVar {
	if ov.Remove {
		out := make([]corev1.EnvVar, 0, len(envs))
		for _, e := range envs {
			if e.Name != ov.Name {
				out = append(out, e)
			}
		}
		return out
	}
	target := corev1.EnvVar{
		Name:      ov.Name,
		Value:     ov.Value,
		ValueFrom: ov.ValueFrom.DeepCopy(),
	}
	return upsertEnvVar(envs, target)
}

func prependEnvVar(envs []corev1.EnvVar, target corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, 0, len(envs)+1)
	out = append(out, target)
	for _, e := range envs {
		if e.Name != target.Name {
			out = append(out, e)
		}
	}
	return out
}

func upsertEnvVar(envs []corev1.EnvVar, target corev1.EnvVar) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == target.Name {
			envs[i] = target
			return envs
		}
	}
	return append(envs, target)
}

// rewriteEnvServiceURLs replaces references to swapped baseline service hostnames inside plain-value
// environment variables (e.g. http://core:8080 -> http://core-mr-42:8080, core.staging.svc -> core-mr-42.staging.svc)
// to enable service-to-service routing without a GAMMA mesh (R5).
func rewriteStringServiceURLs(input, ns string, swappedSvcHosts map[string]string) string {
	if input == "" || len(swappedSvcHosts) == 0 {
		return input
	}
	names := make([]string, 0, len(swappedSvcHosts))
	for k := range swappedSvcHosts {
		names = append(names, k)
	}
	sort.Slice(names, func(i, j int) bool { return len(names[i]) > len(names[j]) })

	v := input
	for _, baseSvc := range names {
		prevSvc := swappedSvcHosts[baseSvc]
		quoted := regexp.QuoteMeta(baseSvc)
		reFQDN := regexp.MustCompile(`(^|[/:@\s"'=])` + quoted + `(\.` + regexp.QuoteMeta(ns) + `\.svc(?:\.cluster\.local)?\.?)(:|/|$|\?|\s|"|')`)
		reURL := regexp.MustCompile(`(://)` + quoted + `(:|/|$|\?|\s|"|')`)
		// Run up to 2 passes so adjacent occurrences sharing a single delimiter (e.g. "api.ns.svc api.ns.svc") are all rewritten.
		for pass := 0; pass < 2; pass++ {
			next := reFQDN.ReplaceAllString(v, "${1}"+prevSvc+"${2}${3}")
			next = reURL.ReplaceAllString(next, "${1}"+prevSvc+"${2}")
			if next == v {
				break
			}
			v = next
		}
	}
	return v
}

func rewriteEnvServiceURLs(envs []corev1.EnvVar, ns string, swappedSvcHosts map[string]string) []corev1.EnvVar {
	if len(envs) == 0 || len(swappedSvcHosts) == 0 {
		return envs
	}
	out := make([]corev1.EnvVar, len(envs))
	copy(out, envs)
	for i := range out {
		if out[i].Value == "" || out[i].ValueFrom != nil {
			continue
		}
		out[i].Value = rewriteStringServiceURLs(out[i].Value, ns, swappedSvcHosts)
	}
	return out
}
