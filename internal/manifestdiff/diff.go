package manifestdiff

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// ChangeAction describes what changed between base and head manifests.
type ChangeAction string

const (
	ActionAdded    ChangeAction = "added"
	ActionModified ChangeAction = "modified"
	ActionDeleted  ChangeAction = "deleted"
)

// ResourceChange summarizes a supported resource change.
type ResourceChange struct {
	Kind   string       `json:"kind"`
	Name   string       `json:"name"`
	Action ChangeAction `json:"action"`
	Detail string       `json:"detail,omitempty"`
}

// UnsupportedChange records a resource diff that Klados cannot safely apply in a shared-namespace preview.
type UnsupportedChange struct {
	APIVersion string       `json:"apiVersion,omitempty"`
	Kind       string       `json:"kind"`
	Name       string       `json:"name"`
	Action     ChangeAction `json:"action"`
	Reason     string       `json:"reason"`
}

// DiffSummary provides a human- and machine-readable summary of all detected manifest diffs.
type DiffSummary struct {
	PatchedWorkloads            []string            `json:"patchedWorkloads,omitempty"`
	NewWorkloads                []string            `json:"newWorkloads,omitempty"`
	ConfigMapTriggeredWorkloads []string            `json:"configMapTriggeredWorkloads,omitempty"`
	RouteTriggeredWorkloads     []string            `json:"routeTriggeredWorkloads,omitempty"`
	ConfigMaps                  []ResourceChange    `json:"configMaps,omitempty"`
	Services                    []ResourceChange    `json:"services,omitempty"`
	HTTPRoutes                  []ResourceChange    `json:"httpRoutes,omitempty"`
	Unsupported                 []UnsupportedChange `json:"unsupported,omitempty"`
	Warnings                    []string            `json:"warnings,omitempty"`
}

// HasChanges reports whether any supported or unsupported changes were detected.
func (s DiffSummary) HasChanges() bool {
	return len(s.PatchedWorkloads) > 0 ||
		len(s.NewWorkloads) > 0 ||
		len(s.ConfigMapTriggeredWorkloads) > 0 ||
		len(s.RouteTriggeredWorkloads) > 0 ||
		len(s.ConfigMaps) > 0 ||
		len(s.Services) > 0 ||
		len(s.HTTPRoutes) > 0 ||
		len(s.Unsupported) > 0
}

// DiffResult holds the computed PreviewEnvironment overrides alongside a structured summary.
type DiffResult struct {
	Services           []previewv1alpha1.ServiceOverride   `json:"services,omitempty"`
	ConfigMapOverrides []previewv1alpha1.ConfigMapOverride `json:"configMapOverrides,omitempty"`
	HTTPRouteOverrides []previewv1alpha1.HTTPRouteOverride `json:"httpRouteOverrides,omitempty"`
	Summary            DiffSummary                         `json:"summary"`
}

// ComputeDiff compares a base ManifestSet against a PR/head ManifestSet and produces structured
// PreviewEnvironment overrides for Deployments, StatefulSets, Services, ConfigMaps, and HTTPRoutes,
// while accurately reporting any unsupported resource diffs.
func ComputeDiff(base, head *ManifestSet) (*DiffResult, error) {
	if base == nil {
		base = NewManifestSet()
	}
	if head == nil {
		head = NewManifestSet()
	}

	res := &DiffResult{}

	// 1. Diff ConfigMaps (added, modified, deleted keys).
	changedCMs := map[string]struct{}{}
	cmNames := sortedUnionKeys(base.ConfigMaps, head.ConfigMaps)
	for _, name := range cmNames {
		bCM := base.ConfigMaps[name]
		hCM := head.ConfigMaps[name]
		switch {
		case bCM == nil && hCM != nil:
			data := cloneStringMap(hCM.Data)
			res.ConfigMapOverrides = append(res.ConfigMapOverrides, previewv1alpha1.ConfigMapOverride{
				Name: name,
				Data: data,
			})
			changedCMs[name] = struct{}{}
			res.Summary.ConfigMaps = append(res.Summary.ConfigMaps, ResourceChange{
				Kind:   "ConfigMap",
				Name:   name,
				Action: ActionAdded,
				Detail: fmt.Sprintf("%d key(s)", len(data)),
			})
		case bCM != nil && hCM == nil:
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: "v1",
				Kind:       "ConfigMap",
				Name:       name,
				Action:     ActionDeleted,
				Reason:     "deleting baseline ConfigMaps is not applied in shared-namespace previews",
			})
		case bCM != nil && hCM != nil:
			addedOrChanged := map[string]string{}
			var removed []string
			for k, hv := range hCM.Data {
				if bv, ok := bCM.Data[k]; !ok || bv != hv {
					addedOrChanged[k] = hv
				}
			}
			for k := range bCM.Data {
				if _, ok := hCM.Data[k]; !ok {
					removed = append(removed, k)
				}
			}
			sort.Strings(removed)
			if len(addedOrChanged) > 0 || len(removed) > 0 {
				res.ConfigMapOverrides = append(res.ConfigMapOverrides, previewv1alpha1.ConfigMapOverride{
					Name:       name,
					Data:       addedOrChanged,
					RemoveKeys: removed,
				})
				changedCMs[name] = struct{}{}
				res.Summary.ConfigMaps = append(res.Summary.ConfigMaps, ResourceChange{
					Kind:   "ConfigMap",
					Name:   name,
					Action: ActionModified,
					Detail: fmt.Sprintf("%d updated, %d removed", len(addedOrChanged), len(removed)),
				})
			}
		}
	}

	// Build workload lookup map in head for Service & HTTPRoute matching.
	type headWorkload struct {
		kind     previewv1alpha1.WorkloadKind
		name     string
		template corev1.PodTemplateSpec
		dep      *appsv1.Deployment
		sts      *appsv1.StatefulSet
	}
	headWorkloads := map[string]headWorkload{}
	for name, d := range head.Deployments {
		headWorkloads[name] = headWorkload{kind: previewv1alpha1.WorkloadKindDeployment, name: name, template: d.Spec.Template, dep: d}
	}
	for name, s := range head.StatefulSets {
		headWorkloads[name] = headWorkload{kind: previewv1alpha1.WorkloadKindStatefulSet, name: name, template: s.Spec.Template, sts: s}
	}

	// 2. Match Services to head workloads and diff Service ports / headless settings.
	svcOwner := map[string]string{} // serviceName -> workloadName
	workloadSvcName := map[string]string{}
	svcOverridesByWorkload := map[string]*previewv1alpha1.ServiceManifestSpec{}

	svcNames := sortedUnionKeys(base.Services, head.Services)
	for _, svcName := range svcNames {
		bSvc := base.Services[svcName]
		hSvc := head.Services[svcName]
		if hSvc == nil {
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: "v1",
				Kind:       "Service",
				Name:       svcName,
				Action:     ActionDeleted,
				Reason:     "deleting baseline Services is not applied in shared-namespace previews",
			})
			continue
		}

		owner := matchServiceToWorkload(hSvc, head)
		if owner != "" {
			svcOwner[svcName] = owner
			if svcName != owner {
				workloadSvcName[owner] = svcName
			}
		}

		if bSvc == nil {
			if owner == "" {
				res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
					APIVersion: "v1",
					Kind:       "Service",
					Name:       svcName,
					Action:     ActionAdded,
					Reason:     "Service does not match any Deployment or StatefulSet in the rendered manifests",
				})
				continue
			}
			ms := buildServiceManifestSpec(hSvc, true)
			svcOverridesByWorkload[owner] = ms
			res.Summary.Services = append(res.Summary.Services, ResourceChange{
				Kind:   "Service",
				Name:   svcName,
				Action: ActionAdded,
				Detail: fmt.Sprintf("%d port(s)", len(hSvc.Spec.Ports)),
			})
		} else if !serviceSpecsEqual(bSvc, hSvc) {
			if owner == "" {
				res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
					APIVersion: "v1",
					Kind:       "Service",
					Name:       svcName,
					Action:     ActionModified,
					Reason:     "Service does not match any Deployment or StatefulSet in the rendered manifests",
				})
				continue
			}
			ms := buildServiceManifestSpec(hSvc, false)
			svcOverridesByWorkload[owner] = ms
			res.Summary.Services = append(res.Summary.Services, ResourceChange{
				Kind:   "Service",
				Name:   svcName,
				Action: ActionModified,
				Detail: fmt.Sprintf("%d port(s)", len(hSvc.Spec.Ports)),
			})
		}
	}

	// 3. Diff HTTPRoutes and collect referenced swapped/affected backend workloads.
	routeReferencedWorkloads := map[string]string{} // workloadName -> httpRouteName
	routeNames := sortedUnionKeys(base.HTTPRoutes, head.HTTPRoutes)
	for _, rName := range routeNames {
		bRoute := base.HTTPRoutes[rName]
		hRoute := head.HTTPRoutes[rName]
		switch {
		case bRoute == nil && hRoute != nil:
			ov := previewv1alpha1.HTTPRouteOverride{
				Name:            rName,
				CreateIfMissing: true,
				ParentRefs:      append([]gatewayv1.ParentReference(nil), hRoute.Spec.ParentRefs...),
				Hostnames:       append([]gatewayv1.Hostname(nil), hRoute.Spec.Hostnames...),
				Rules:           append([]gatewayv1.HTTPRouteRule(nil), hRoute.Spec.Rules...),
			}
			res.HTTPRouteOverrides = append(res.HTTPRouteOverrides, ov)
			res.Summary.HTTPRoutes = append(res.Summary.HTTPRoutes, ResourceChange{
				Kind:   "HTTPRoute",
				Name:   rName,
				Action: ActionAdded,
				Detail: fmt.Sprintf("%d rule(s)", len(hRoute.Spec.Rules)),
			})
			for _, refSvc := range extractRouteBackendServices(hRoute.Spec.Rules) {
				if owner := resolveRouteBackendWorkload(refSvc, svcOwner, headWorkloads); owner != "" {
					if _, exists := routeReferencedWorkloads[owner]; !exists {
						routeReferencedWorkloads[owner] = rName
					}
				}
			}

		case bRoute != nil && hRoute == nil:
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: "gateway.networking.k8s.io/v1",
				Kind:       "HTTPRoute",
				Name:       rName,
				Action:     ActionDeleted,
				Reason:     "deleting baseline HTTPRoutes is not applied in shared-namespace previews",
			})

		case bRoute != nil && hRoute != nil:
			rulesChanged := !jsonEqual(bRoute.Spec.Rules, hRoute.Spec.Rules)
			hostsChanged := !jsonEqual(bRoute.Spec.Hostnames, hRoute.Spec.Hostnames)
			parentsChanged := !jsonEqual(bRoute.Spec.ParentRefs, hRoute.Spec.ParentRefs)
			if rulesChanged || hostsChanged || parentsChanged {
				ov := previewv1alpha1.HTTPRouteOverride{
					Name:  rName,
					Rules: append([]gatewayv1.HTTPRouteRule(nil), hRoute.Spec.Rules...),
				}
				if hostsChanged {
					ov.Hostnames = append([]gatewayv1.Hostname(nil), hRoute.Spec.Hostnames...)
				}
				if parentsChanged {
					ov.ParentRefs = append([]gatewayv1.ParentReference(nil), hRoute.Spec.ParentRefs...)
				}
				res.HTTPRouteOverrides = append(res.HTTPRouteOverrides, ov)
				res.Summary.HTTPRoutes = append(res.Summary.HTTPRoutes, ResourceChange{
					Kind:   "HTTPRoute",
					Name:   rName,
					Action: ActionModified,
					Detail: fmt.Sprintf("%d rule(s)", len(hRoute.Spec.Rules)),
				})
				for _, refSvc := range extractRouteBackendServices(hRoute.Spec.Rules) {
					if owner := resolveRouteBackendWorkload(refSvc, svcOwner, headWorkloads); owner != "" {
						if _, exists := routeReferencedWorkloads[owner]; !exists {
							routeReferencedWorkloads[owner] = rName
						}
					}
				}
			}
		}
	}

	// 4. Diff Deployments and StatefulSets (patched, brand-new, ConfigMap-triggered, or HTTPRoute-triggered).
	processWorkload := func(
		kind previewv1alpha1.WorkloadKind,
		name string,
		baseTemplate *corev1.PodTemplateSpec,
		headTemplate *corev1.PodTemplateSpec,
		headVCTs []corev1.PersistentVolumeClaim,
	) error {
		if baseTemplate != nil && headTemplate == nil {
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: "apps/v1",
				Kind:       string(kind),
				Name:       name,
				Action:     ActionDeleted,
				Reason:     "deleting baseline workloads is not simulated in shared-namespace previews",
			})
			return nil
		}

		// Brand-new workload introduced by PR.
		if baseTemplate == nil && headTemplate != nil {
			cleanTpl := sanitizeNewPodTemplate(*headTemplate)
			if cleanTpl.Spec.ServiceAccountName != "" {
				res.Summary.Warnings = append(res.Summary.Warnings,
					fmt.Sprintf("new %s %q sets serviceAccountName=%q which is blocked by default security policy; cleared to use default ServiceAccount", kind, name, cleanTpl.Spec.ServiceAccountName))
				cleanTpl.Spec.ServiceAccountName = ""
				cleanTpl.Spec.DeprecatedServiceAccount = ""
			}
			svcOv := previewv1alpha1.ServiceOverride{
				TargetService: name,
				WorkloadKind:  kind,
				ServiceName:   workloadSvcName[name],
				HTTPRouteRef:  routeReferencedWorkloads[name],
				Manifest: &previewv1alpha1.ServiceManifestOverride{
					CreateIfMissing:      true,
					PodTemplate:          &cleanTpl,
					Service:              svcOverridesByWorkload[name],
					VolumeClaimTemplates: clonePVCs(headVCTs),
				},
			}
			res.Services = append(res.Services, svcOv)
			res.Summary.NewWorkloads = append(res.Summary.NewWorkloads, name)
			return nil
		}

		// Existing workload: compute Strategic Merge Patch on PodSpec + annotation diff.
		patchBytes, err := computePodSpecPatch(&baseTemplate.Spec, &headTemplate.Spec)
		if err != nil {
			return fmt.Errorf("compute podSpecPatch for %s %s: %w", kind, name, err)
		}
		if baseTemplate.Spec.ServiceAccountName != headTemplate.Spec.ServiceAccountName {
			res.Summary.Warnings = append(res.Summary.Warnings,
				fmt.Sprintf("%s %q changes serviceAccountName (%q -> %q); Klados blocks ServiceAccount changes from PR manifests",
					kind, name, baseTemplate.Spec.ServiceAccountName, headTemplate.Spec.ServiceAccountName))
		}
		addedAnn, removedAnn := diffPodAnnotations(baseTemplate.Annotations, headTemplate.Annotations)
		svcManifest := svcOverridesByWorkload[name]

		hasDirectPatch := len(patchBytes) > 0 || len(addedAnn) > 0 || len(removedAnn) > 0 || svcManifest != nil
		refsChangedCM := podSpecReferencesAnyConfigMap(&headTemplate.Spec, changedCMs)
		routeRef, refsChangedRoute := routeReferencedWorkloads[name]

		if !hasDirectPatch && !refsChangedCM && !refsChangedRoute {
			return nil
		}

		svcOv := previewv1alpha1.ServiceOverride{
			TargetService: name,
			WorkloadKind:  kind,
			ServiceName:   workloadSvcName[name],
			HTTPRouteRef:  routeRef,
		}
		if hasDirectPatch {
			m := &previewv1alpha1.ServiceManifestOverride{
				PodAnnotations:       addedAnn,
				RemovePodAnnotations: removedAnn,
				Service:              svcManifest,
			}
			if len(patchBytes) > 0 {
				m.PodSpecPatch = &runtime.RawExtension{Raw: patchBytes}
			}
			svcOv.Manifest = m
			res.Summary.PatchedWorkloads = append(res.Summary.PatchedWorkloads, name)
		} else if refsChangedCM {
			res.Summary.ConfigMapTriggeredWorkloads = append(res.Summary.ConfigMapTriggeredWorkloads, name)
		} else if refsChangedRoute {
			res.Summary.RouteTriggeredWorkloads = append(res.Summary.RouteTriggeredWorkloads, name)
		}

		res.Services = append(res.Services, svcOv)
		return nil
	}

	depNames := sortedUnionKeys(base.Deployments, head.Deployments)
	for _, name := range depNames {
		var bTpl, hTpl *corev1.PodTemplateSpec
		if d := base.Deployments[name]; d != nil {
			bTpl = &d.Spec.Template
		}
		if d := head.Deployments[name]; d != nil {
			hTpl = &d.Spec.Template
		}
		if err := processWorkload(previewv1alpha1.WorkloadKindDeployment, name, bTpl, hTpl, nil); err != nil {
			return nil, err
		}
	}

	stsNames := sortedUnionKeys(base.StatefulSets, head.StatefulSets)
	for _, name := range stsNames {
		var bTpl, hTpl *corev1.PodTemplateSpec
		var hVCTs []corev1.PersistentVolumeClaim
		if s := base.StatefulSets[name]; s != nil {
			bTpl = &s.Spec.Template
		}
		if s := head.StatefulSets[name]; s != nil {
			hTpl = &s.Spec.Template
			hVCTs = s.Spec.VolumeClaimTemplates
		}
		if err := processWorkload(previewv1alpha1.WorkloadKindStatefulSet, name, bTpl, hTpl, hVCTs); err != nil {
			return nil, err
		}
	}

	// 5. Detect added, modified, or deleted unsupported resources in Other.
	otherKeys := sortedUnionResourceKeys(base.Other, head.Other)
	for _, key := range otherKeys {
		bObj, hasBase := base.Other[key]
		hObj, hasHead := head.Other[key]
		switch {
		case !hasBase && hasHead:
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: key.APIVersion,
				Kind:       key.Kind,
				Name:       key.Name,
				Action:     ActionAdded,
				Reason:     unsupportedReasonForKind(key.Kind),
			})
		case hasBase && !hasHead:
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: key.APIVersion,
				Kind:       key.Kind,
				Name:       key.Name,
				Action:     ActionDeleted,
				Reason:     unsupportedReasonForKind(key.Kind),
			})
		case !reflect.DeepEqual(bObj, hObj):
			res.Summary.Unsupported = append(res.Summary.Unsupported, UnsupportedChange{
				APIVersion: key.APIVersion,
				Kind:       key.Kind,
				Name:       key.Name,
				Action:     ActionModified,
				Reason:     unsupportedReasonForKind(key.Kind),
			})
		}
	}

	return res, nil
}

func unsupportedReasonForKind(kind string) string {
	switch kind {
	case "Secret":
		return "Secrets are not synced from PR manifests for security; use secretOverrides or ESO branching"
	case "ServiceAccount", "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding":
		return "RBAC and ServiceAccount changes cannot be safely scoped to a shared-namespace preview"
	case "CustomResourceDefinition":
		return "CRDs are cluster-scoped and cannot be previewed per branch"
	case "CronJob", "Job":
		return "Job/CronJob resources are not cloned as workloads; use spec.hooks.preProvision for one-off setup jobs"
	case "Ingress":
		return "Klados routes previews via Gateway API HTTPRoutes (Ingress resources are not branched)"
	case "PersistentVolumeClaim":
		return "Standalone PVCs are not applied from PR manifests; use volumeOverrides (mode=ephemeralPVC)"
	default:
		return fmt.Sprintf("resource kind %q is not automatically branched by Klados", kind)
	}
}

func computePodSpecPatch(base, head *corev1.PodSpec) ([]byte, error) {
	baseJSON, err := json.Marshal(base)
	if err != nil {
		return nil, err
	}
	headJSON, err := json.Marshal(head)
	if err != nil {
		return nil, err
	}
	patch, err := strategicpatch.CreateTwoWayMergePatch(baseJSON, headJSON, corev1.PodSpec{})
	if err != nil {
		return nil, err
	}
	if string(patch) == "{}" || len(patch) == 0 {
		return nil, nil
	}
	return patch, nil
}

func diffPodAnnotations(base, head map[string]string) (added map[string]string, removed []string) {
	clean := func(m map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range m {
			if isNoisyHelmAnnotation(k) {
				continue
			}
			out[k] = v
		}
		return out
	}
	b := clean(base)
	h := clean(head)
	for k, hv := range h {
		if bv, ok := b[k]; !ok || bv != hv {
			if added == nil {
				added = map[string]string{}
			}
			added[k] = hv
		}
	}
	for k := range b {
		if _, ok := h[k]; !ok {
			removed = append(removed, k)
		}
	}
	sort.Strings(removed)
	return added, removed
}

func sanitizeNewPodTemplate(tpl corev1.PodTemplateSpec) corev1.PodTemplateSpec {
	out := *tpl.DeepCopy()
	if len(out.Annotations) > 0 {
		cleaned := map[string]string{}
		for k, v := range out.Annotations {
			if !isNoisyHelmAnnotation(k) {
				cleaned[k] = v
			}
		}
		if len(cleaned) == 0 {
			out.Annotations = nil
		} else {
			out.Annotations = cleaned
		}
	}
	// Preview labels/selectors are always assigned by the controller.
	out.Labels = nil
	return out
}

func buildServiceManifestSpec(svc *corev1.Service, createIfMissing bool) *previewv1alpha1.ServiceManifestSpec {
	ms := &previewv1alpha1.ServiceManifestSpec{
		Ports:           append([]corev1.ServicePort(nil), svc.Spec.Ports...),
		CreateIfMissing: createIfMissing,
	}
	if svc.Spec.ClusterIP == corev1.ClusterIPNone {
		t := true
		ms.Headless = &t
	}
	if svc.Spec.PublishNotReadyAddresses {
		t := true
		ms.PublishNotReadyAddresses = &t
	}
	return ms
}

func serviceSpecsEqual(a, b *corev1.Service) bool {
	if (a.Spec.ClusterIP == corev1.ClusterIPNone) != (b.Spec.ClusterIP == corev1.ClusterIPNone) {
		return false
	}
	if a.Spec.PublishNotReadyAddresses != b.Spec.PublishNotReadyAddresses {
		return false
	}
	return jsonEqual(normalizeServicePorts(a.Spec.Ports), normalizeServicePorts(b.Spec.Ports))
}

func normalizeServicePorts(ports []corev1.ServicePort) []corev1.ServicePort {
	out := make([]corev1.ServicePort, len(ports))
	for i, p := range ports {
		out[i] = corev1.ServicePort{
			Name:        p.Name,
			Protocol:    p.Protocol,
			Port:        p.Port,
			TargetPort:  p.TargetPort,
			AppProtocol: p.AppProtocol,
		}
		if out[i].Protocol == "" {
			out[i].Protocol = corev1.ProtocolTCP
		}
		if out[i].TargetPort.IntVal == 0 && out[i].TargetPort.StrVal == "" {
			out[i].TargetPort.IntVal = out[i].Port
		}
	}
	return out
}

func matchServiceToWorkload(svc *corev1.Service, set *ManifestSet) string {
	if _, ok := set.Deployments[svc.Name]; ok {
		return svc.Name
	}
	if _, ok := set.StatefulSets[svc.Name]; ok {
		return svc.Name
	}
	for name, sts := range set.StatefulSets {
		if sts.Spec.ServiceName == svc.Name {
			return name
		}
	}
	if len(svc.Spec.Selector) == 0 {
		return ""
	}
	// Deterministic match by pod template selector labels.
	depNames := sortedMapKeys(set.Deployments)
	for _, name := range depNames {
		if labelsContainAll(set.Deployments[name].Spec.Template.Labels, svc.Spec.Selector) {
			return name
		}
	}
	stsNames := sortedMapKeys(set.StatefulSets)
	for _, name := range stsNames {
		if labelsContainAll(set.StatefulSets[name].Spec.Template.Labels, svc.Spec.Selector) {
			return name
		}
	}
	return ""
}

func labelsContainAll(podLabels, selector map[string]string) bool {
	if len(selector) == 0 || len(podLabels) == 0 {
		return false
	}
	for k, v := range selector {
		if podLabels[k] != v {
			return false
		}
	}
	return true
}

func podSpecReferencesAnyConfigMap(spec *corev1.PodSpec, cmNames map[string]struct{}) bool {
	if spec == nil || len(cmNames) == 0 {
		return false
	}
	for _, v := range spec.Volumes {
		if v.ConfigMap != nil {
			if _, ok := cmNames[v.ConfigMap.Name]; ok {
				return true
			}
		}
		if v.Projected != nil {
			for _, ps := range v.Projected.Sources {
				if ps.ConfigMap != nil {
					if _, ok := cmNames[ps.ConfigMap.Name]; ok {
						return true
					}
				}
			}
		}
	}
	checkContainers := func(containers []corev1.Container) bool {
		for _, c := range containers {
			for _, ef := range c.EnvFrom {
				if ef.ConfigMapRef != nil {
					if _, ok := cmNames[ef.ConfigMapRef.Name]; ok {
						return true
					}
				}
			}
			for _, e := range c.Env {
				if e.ValueFrom != nil && e.ValueFrom.ConfigMapKeyRef != nil {
					if _, ok := cmNames[e.ValueFrom.ConfigMapKeyRef.Name]; ok {
						return true
					}
				}
			}
		}
		return false
	}
	return checkContainers(spec.Containers) || checkContainers(spec.InitContainers)
}

func extractRouteBackendServices(rules []gatewayv1.HTTPRouteRule) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, r := range rules {
		for _, b := range r.BackendRefs {
			if b.Kind != nil && *b.Kind != "" && *b.Kind != "Service" {
				continue
			}
			name := string(b.Name)
			if name == "" {
				continue
			}
			if _, ok := seen[name]; !ok {
				seen[name] = struct{}{}
				out = append(out, name)
			}
		}
	}
	sort.Strings(out)
	return out
}

func resolveRouteBackendWorkload[T any](svcName string, svcOwner map[string]string, headWorkloads map[string]T) string {
	if owner, ok := svcOwner[svcName]; ok {
		return owner
	}
	if _, ok := headWorkloads[svcName]; ok {
		return svcName
	}
	return ""
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func clonePVCs(in []corev1.PersistentVolumeClaim) []corev1.PersistentVolumeClaim {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.PersistentVolumeClaim, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func jsonEqual(a, b any) bool {
	ab, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return string(ab) == string(bb)
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedUnionKeys[V any](a, b map[string]V) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	keys := make([]string, 0, len(a)+len(b))
	for k := range a {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	for k := range b {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func sortedUnionResourceKeys(a, b map[ResourceKey]map[string]any) []ResourceKey {
	seen := make(map[ResourceKey]struct{}, len(a)+len(b))
	keys := make([]ResourceKey, 0, len(a)+len(b))
	for k := range a {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	for k := range b {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Kind != keys[j].Kind {
			return keys[i].Kind < keys[j].Kind
		}
		if keys[i].Name != keys[j].Name {
			return keys[i].Name < keys[j].Name
		}
		return keys[i].APIVersion < keys[j].APIVersion
	})
	return keys
}
