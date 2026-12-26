package controller

import (
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/strategicpatch"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// parsePodSpecPatch parses and structurally validates a raw JSON Strategic Merge Patch targeting corev1.PodSpec.
func parsePodSpecPatch(raw *runtime.RawExtension) (*corev1.PodSpec, map[string]any, error) {
	if raw == nil || len(strings.TrimSpace(string(raw.Raw))) == 0 {
		return nil, nil, nil
	}
	var rawMap map[string]any
	if err := json.Unmarshal(raw.Raw, &rawMap); err != nil {
		return nil, nil, fmt.Errorf("invalid podSpecPatch JSON: %w", err)
	}
	if rawMap == nil {
		return nil, nil, fmt.Errorf("podSpecPatch must be a JSON object")
	}
	if _, hasRootDirective := rawMap["$patch"]; hasRootDirective {
		return nil, nil, fmt.Errorf("podSpecPatch cannot contain a root-level $patch directive")
	}
	var spec corev1.PodSpec
	if err := json.Unmarshal(raw.Raw, &spec); err != nil {
		return nil, nil, fmt.Errorf("unmarshal podSpecPatch into PodSpec: %w", err)
	}
	return &spec, rawMap, nil
}

// applyPodSpecPatch applies a JSON Strategic Merge Patch to a cloned baseline PodSpec.
func applyPodSpecPatch(base *corev1.PodSpec, patch *runtime.RawExtension) (*corev1.PodSpec, error) {
	if base == nil || patch == nil || len(strings.TrimSpace(string(patch.Raw))) == 0 {
		return base, nil
	}
	if _, _, err := parsePodSpecPatch(patch); err != nil {
		return nil, err
	}
	baseJSON, err := json.Marshal(base)
	if err != nil {
		return nil, fmt.Errorf("marshal baseline PodSpec: %w", err)
	}
	mergedJSON, err := strategicpatch.StrategicMergePatch(baseJSON, patch.Raw, corev1.PodSpec{})
	if err != nil {
		return nil, fmt.Errorf("apply podSpecPatch strategic merge patch: %w", err)
	}
	var merged corev1.PodSpec
	if err := json.Unmarshal(mergedJSON, &merged); err != nil {
		return nil, fmt.Errorf("unmarshal merged PodSpec: %w", err)
	}
	// Belt-and-suspenders invariant: a caller patch must never alter the baseline ServiceAccount.
	if merged.ServiceAccountName != base.ServiceAccountName || merged.DeprecatedServiceAccount != base.DeprecatedServiceAccount {
		return nil, fmt.Errorf("podSpecPatch cannot modify serviceAccountName")
	}
	return &merged, nil
}

// extractManifestImages returns every container and initContainer image referenced in a ServiceManifestOverride.
func extractManifestImages(m *previewv1alpha1.ServiceManifestOverride) ([]string, error) {
	if m == nil {
		return nil, nil
	}
	var images []string
	collect := func(spec *corev1.PodSpec) {
		if spec == nil {
			return
		}
		for _, c := range spec.Containers {
			if c.Image != "" {
				images = append(images, c.Image)
			}
		}
		for _, ic := range spec.InitContainers {
			if ic.Image != "" {
				images = append(images, ic.Image)
			}
		}
		for _, ec := range spec.EphemeralContainers {
			if ec.Image != "" {
				images = append(images, ec.Image)
			}
		}
	}
	if m.PodSpecPatch != nil && len(strings.TrimSpace(string(m.PodSpecPatch.Raw))) > 0 {
		spec, _, err := parsePodSpecPatch(m.PodSpecPatch)
		if err != nil {
			return nil, err
		}
		collect(spec)
	}
	if m.PodTemplate != nil {
		collect(&m.PodTemplate.Spec)
	}
	return images, nil
}

// hasAnyManifestOverrides reports whether a PreviewEnvironment carries caller-supplied manifest overrides
// and whether any entry requests CreateIfMissing (brand-new workloads or HTTPRoutes).
func hasAnyManifestOverrides(preview *previewv1alpha1.PreviewEnvironment) (hasManifest bool, hasNew bool) {
	if preview == nil {
		return false, false
	}
	for _, svc := range preview.Spec.Services {
		if svc.Manifest != nil {
			hasManifest = true
			if svc.Manifest.CreateIfMissing || (svc.Manifest.Service != nil && svc.Manifest.Service.CreateIfMissing) {
				hasNew = true
			}
		}
	}
	if preview.Spec.Routing != nil && len(preview.Spec.Routing.HTTPRouteOverrides) > 0 {
		hasManifest = true
		for _, r := range preview.Spec.Routing.HTTPRouteOverrides {
			if r.CreateIfMissing {
				hasNew = true
			}
		}
	}
	return hasManifest, hasNew
}

// validateCallerManifestSafety enforces unconditional security invariants on all caller-supplied
// ServiceManifestOverride and HTTPRouteOverride entries (no privilege/SA/hostPath/PVC/secret escalation).
func validateCallerManifestSafety(preview *previewv1alpha1.PreviewEnvironment, blockSecretRefs bool) (string, error) {
	if preview == nil {
		return "", nil
	}

	for _, svc := range preview.Spec.Services {
		m := svc.Manifest
		if m == nil {
			continue
		}
		src := fmt.Sprintf("services[%s].manifest", svc.TargetService)

		if m.PodSpecPatch != nil && len(strings.TrimSpace(string(m.PodSpecPatch.Raw))) > 0 {
			spec, rawMap, err := parsePodSpecPatch(m.PodSpecPatch)
			if err != nil {
				return "InvalidManifestPatch", fmt.Errorf("%s.podSpecPatch: %w", src, err)
			}
			if reason, err := validateManifestPodSpecSafety(spec, rawMap, src+".podSpecPatch", blockSecretRefs); err != nil {
				return reason, err
			}
		}
		if m.PodTemplate != nil {
			if reason, err := validateManifestPodSpecSafety(&m.PodTemplate.Spec, nil, src+".podTemplate.spec", blockSecretRefs); err != nil {
				return reason, err
			}
		}
		if m.CreateIfMissing && m.PodTemplate == nil {
			return "InvalidSpec", fmt.Errorf("%s sets createIfMissing=true but podTemplate is empty", src)
		}
	}

	if preview.Spec.Routing != nil {
		for _, ov := range preview.Spec.Routing.HTTPRouteOverrides {
			if strings.TrimSpace(ov.Name) == "" {
				return "InvalidSpec", fmt.Errorf("routing.httpRouteOverrides entry requires non-empty name")
			}
			if ov.CreateIfMissing {
				if len(ov.ParentRefs) == 0 {
					return "InvalidSpec", fmt.Errorf("routing.httpRouteOverrides[%s] sets createIfMissing=true but parentRefs is empty", ov.Name)
				}
				if len(ov.Rules) == 0 {
					return "InvalidSpec", fmt.Errorf("routing.httpRouteOverrides[%s] sets createIfMissing=true but rules is empty", ov.Name)
				}
			}
			for _, pref := range ov.ParentRefs {
				if pref.Kind != nil && string(*pref.Kind) != "" && string(*pref.Kind) != "Gateway" {
					return "UnsafeManifestOverride", fmt.Errorf("routing.httpRouteOverrides[%s] parentRef kind %q is disallowed (only Gateway is permitted)", ov.Name, *pref.Kind)
				}
			}
			for _, rule := range ov.Rules {
				for _, bref := range rule.BackendRefs {
					if bref.Group != nil && string(*bref.Group) != "" {
						return "UnsafeManifestOverride", fmt.Errorf("routing.httpRouteOverrides[%s] backendRef group %q is disallowed (only core Service is permitted)", ov.Name, *bref.Group)
					}
					if bref.Kind != nil && string(*bref.Kind) != "" && string(*bref.Kind) != "Service" {
						return "UnsafeManifestOverride", fmt.Errorf("routing.httpRouteOverrides[%s] backendRef kind %q is disallowed (only Service is permitted)", ov.Name, *bref.Kind)
					}
					if bref.Namespace != nil && string(*bref.Namespace) != "" && string(*bref.Namespace) != preview.Spec.BaseNamespace {
						return "CrossNamespaceDenied", fmt.Errorf("routing.httpRouteOverrides[%s] backendRef namespace %q differs from baseNamespace %q", ov.Name, *bref.Namespace, preview.Spec.BaseNamespace)
					}
				}
			}
		}
	}

	return "", nil
}

func validateManifestPodSpecSafety(spec *corev1.PodSpec, rawMap map[string]any, source string, blockSecretRefs bool) (string, error) {
	if spec == nil {
		return "", nil
	}

	// 1. ServiceAccount / token impersonation checks.
	if rawMap != nil {
		if _, has := rawMap["serviceAccountName"]; has {
			return "ManifestServiceAccountDenied", fmt.Errorf("%s cannot modify serviceAccountName", source)
		}
		if _, has := rawMap["serviceAccount"]; has {
			return "ManifestServiceAccountDenied", fmt.Errorf("%s cannot modify serviceAccount", source)
		}
	}
	if strings.TrimSpace(spec.ServiceAccountName) != "" || strings.TrimSpace(spec.DeprecatedServiceAccount) != "" {
		return "ManifestServiceAccountDenied", fmt.Errorf("%s cannot specify serviceAccountName (baseline ServiceAccount is inherited; new workloads use default ServiceAccount)", source)
	}
	if spec.AutomountServiceAccountToken != nil && *spec.AutomountServiceAccountToken {
		return "ManifestServiceAccountDenied", fmt.Errorf("%s cannot set automountServiceAccountToken=true", source)
	}

	// 2. Host namespace, node pinning, runtimeClass, and ephemeralContainers checks.
	if spec.HostNetwork || spec.HostPID || spec.HostIPC {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot enable hostNetwork, hostPID, or hostIPC", source)
	}
	if strings.TrimSpace(spec.NodeName) != "" {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set nodeName", source)
	}
	if spec.RuntimeClassName != nil && strings.TrimSpace(*spec.RuntimeClassName) != "" {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot override runtimeClassName", source)
	}
	if len(spec.EphemeralContainers) > 0 {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot define ephemeralContainers", source)
	}

	// 3. Pod-level SecurityContext checks.
	if sc := spec.SecurityContext; sc != nil {
		if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.runAsUser=0", source)
		}
		if sc.RunAsGroup != nil && *sc.RunAsGroup == 0 {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.runAsGroup=0", source)
		}
		if sc.SELinuxOptions != nil {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.seLinuxOptions", source)
		}
		if sc.WindowsOptions != nil && sc.WindowsOptions.HostProcess != nil && *sc.WindowsOptions.HostProcess {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.windowsOptions.hostProcess=true", source)
		}
		if len(sc.Sysctls) > 0 {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.sysctls", source)
		}
	}

	// 4. Container and initContainer checks (ports, securityContext, secret refs).
	checkContainers := func(containers []corev1.Container, kind string) (string, error) {
		for _, c := range containers {
			cSrc := fmt.Sprintf("%s.%s[%s]", source, kind, c.Name)
			for _, p := range c.Ports {
				if p.HostPort != 0 || strings.TrimSpace(p.HostIP) != "" {
					return "UnsafeManifestOverride", fmt.Errorf("%s cannot set hostPort or hostIP", cSrc)
				}
			}
			if reason, err := validateContainerSecurityContext(c.SecurityContext, cSrc); err != nil {
				return reason, err
			}
			for _, e := range c.Env {
				if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && e.ValueFrom.SecretKeyRef.Name != "" {
					secName := e.ValueFrom.SecretKeyRef.Name
					if isProtectedSecretName(secName) {
						return "ProtectedSecretDenied", fmt.Errorf("%s cannot reference protected secret %q", cSrc, secName)
					}
					if blockSecretRefs {
						return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in %s", secName, cSrc)
					}
				}
			}
			for _, ef := range c.EnvFrom {
				if ef.SecretRef != nil && ef.SecretRef.Name != "" {
					secName := ef.SecretRef.Name
					if isProtectedSecretName(secName) {
						return "ProtectedSecretDenied", fmt.Errorf("%s cannot reference protected secret %q", cSrc, secName)
					}
					if blockSecretRefs {
						return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretRef %q in %s", secName, cSrc)
					}
				}
			}
		}
		return "", nil
	}
	if reason, err := checkContainers(spec.Containers, "containers"); err != nil {
		return reason, err
	}
	if reason, err := checkContainers(spec.InitContainers, "initContainers"); err != nil {
		return reason, err
	}

	// 5. Volume checks: reject hostPath/node volumes, arbitrary PVC mounts, and protected/disallowed secrets.
	for _, v := range spec.Volumes {
		if isEmptyVolumeSource(&v.VolumeSource) {
			// Strategic merge patch delete marker (e.g. {"name":"foo","$patch":"delete"}) has an empty VolumeSource.
			continue
		}
		vSrc := fmt.Sprintf("%s.volumes[%s]", source, v.Name)
		if !isSafeCallerVolumeSource(&v.VolumeSource) {
			return "UnsafeManifestOverride", fmt.Errorf("%s uses a disallowed node/infrastructure volumeSource", vSrc)
		}
		if v.VolumeSource.PersistentVolumeClaim != nil {
			return "UnsafeManifestOverride", fmt.Errorf("%s cannot mount arbitrary persistentVolumeClaim %q via manifest override (use volumeOverrides with mode=ephemeralPVC instead)", vSrc, v.VolumeSource.PersistentVolumeClaim.ClaimName)
		}
		if v.VolumeSource.Secret != nil && v.VolumeSource.Secret.SecretName != "" {
			secName := v.VolumeSource.Secret.SecretName
			if isProtectedSecretName(secName) {
				return "ProtectedSecretDenied", fmt.Errorf("%s cannot reference protected secret %q", vSrc, secName)
			}
			if blockSecretRefs {
				return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secret volume %q in %s", secName, vSrc)
			}
		}
		if v.VolumeSource.Projected != nil {
			for _, ps := range v.VolumeSource.Projected.Sources {
				if ps.Secret != nil && ps.Secret.Name != "" {
					secName := ps.Secret.Name
					if isProtectedSecretName(secName) {
						return "ProtectedSecretDenied", fmt.Errorf("%s cannot reference protected secret %q", vSrc, secName)
					}
					if blockSecretRefs {
						return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller projected secret %q in %s", secName, vSrc)
					}
				}
			}
		}
	}

	return "", nil
}

func validateContainerSecurityContext(sc *corev1.SecurityContext, source string) (string, error) {
	if sc == nil {
		return "", nil
	}
	if sc.Privileged != nil && *sc.Privileged {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.privileged=true", source)
	}
	if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.allowPrivilegeEscalation=true", source)
	}
	if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.runAsUser=0", source)
	}
	if sc.RunAsGroup != nil && *sc.RunAsGroup == 0 {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.runAsGroup=0", source)
	}
	if sc.ProcMount != nil && *sc.ProcMount != corev1.DefaultProcMount {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.procMount=%s", source, *sc.ProcMount)
	}
	if sc.SELinuxOptions != nil {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.seLinuxOptions", source)
	}
	if sc.WindowsOptions != nil && sc.WindowsOptions.HostProcess != nil && *sc.WindowsOptions.HostProcess {
		return "UnsafeManifestOverride", fmt.Errorf("%s cannot set securityContext.windowsOptions.hostProcess=true", source)
	}
	if sc.Capabilities != nil {
		for _, capName := range sc.Capabilities.Add {
			if strings.ToUpper(string(capName)) != "NET_BIND_SERVICE" {
				return "UnsafeManifestOverride", fmt.Errorf("%s cannot add Linux capability %q", source, capName)
			}
		}
	}
	return "", nil
}

func isEmptyVolumeSource(src *corev1.VolumeSource) bool {
	if src == nil {
		return true
	}
	b, err := json.Marshal(src)
	if err != nil {
		return false
	}
	return string(b) == "{}"
}
