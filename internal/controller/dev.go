package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/tunnel"
)

const (
	// DefaultTunnelImage is the default unprivileged klados-tunnel stub/sidecar image.
	DefaultTunnelImage = "ghcr.io/spichen/klados-tunnel:latest"

	// DevAuthSecretTokenKey is the key in prev-<preview>-dev-auth holding the 256-bit tunnel token.
	DevAuthSecretTokenKey = "token"

	// DevSyncWorkspaceVolumeName is the shared workspace volume mounted in sync mode.
	DevSyncWorkspaceVolumeName = "klados-dev-workspace"

	// DevTunnelSidecarName is the sidecar container name injected in sync mode.
	DevTunnelSidecarName = "klados-tunnel"
)

// DevRuntimePolicy captures effective policy constraints for local dev mode across
// static operator flags, KladosClusterPolicy, and KladosPolicy CRs.
type DevRuntimePolicy struct {
	AllowDevMode       bool
	BlockDevSyncMode   bool
	BlockDevFileExport bool
	RedactDevEnvKeys   []string
}

func generateDevAuthToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// reconcileDevAuthSecret ensures the per-preview dev auth Secret exists with a persistent random
// 256-bit token so active klados dev sessions are not disrupted across reconciles.
func reconcileDevAuthSecret(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	artifacts *workloadReconcileArtifacts,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	secName := preview.DevAuthSecretName()
	if artifacts != nil {
		artifacts.Secrets[secName] = struct{}{}
	}

	existing := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing)
	if err == nil {
		if ownerErr := assertOwnedByPreview("Secret", existing, preview.Name); ownerErr != nil {
			return "", ownerErr
		}
		if len(existing.Data[DevAuthSecretTokenKey]) > 0 {
			return secName, nil
		}
		tok, genErr := generateDevAuthToken()
		if genErr != nil {
			return "", fmt.Errorf("generate dev auth token: %w", genErr)
		}
		if existing.Data == nil {
			existing.Data = map[string][]byte{}
		}
		existing.Data[DevAuthSecretTokenKey] = []byte(tok)
		if existing.Labels == nil {
			existing.Labels = previewEnvLabels(preview.Name)
		}
		existing.Labels["klados.io/component"] = "dev-auth"
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		if updErr := c.Update(ctx, existing); updErr != nil {
			return "", updErr
		}
		return secName, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", err
	}

	tok, genErr := generateDevAuthToken()
	if genErr != nil {
		return "", fmt.Errorf("generate dev auth token: %w", genErr)
	}
	labels := previewEnvLabels(preview.Name)
	labels["klados.io/component"] = "dev-auth"
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secName,
			Namespace: ns,
			Labels:    labels,
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			DevAuthSecretTokenKey: tok,
		},
	}
	setOwnerRefIfSameNamespace(preview, sec, scheme)
	if createErr := c.Create(ctx, sec); createErr != nil {
		return "", createErr
	}
	return secName, nil
}

// resolveDevTargetPorts determines the container target ports bound by klados-tunnel.
func resolveDevTargetPorts(
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	targetCtr *corev1.Container,
) []int32 {
	seen := map[int32]struct{}{}
	add := func(p int32) {
		if p > 0 && p <= 65535 && p != tunnel.DefaultControlPort && p != tunnel.DefaultProbePort {
			seen[p] = struct{}{}
		}
	}

	if svc.Dev != nil && len(svc.Dev.Ports) > 0 {
		for _, p := range svc.Dev.Ports {
			add(p)
		}
	} else {
		// Resolve baseline Service targetPorts first (mapping named ports to containerPorts).
		namedPorts := map[string]int32{}
		if targetCtr != nil {
			for _, cp := range targetCtr.Ports {
				if cp.ContainerPort > 0 {
					add(cp.ContainerPort)
					if cp.Name != "" {
						namedPorts[cp.Name] = cp.ContainerPort
					}
				}
			}
		}
		if baselineSvc != nil {
			for _, sp := range baselineSvc.Spec.Ports {
				if sp.Protocol != "" && sp.Protocol != corev1.ProtocolTCP {
					continue
				}
				switch sp.TargetPort.Type {
				case intstr.Int:
					if sp.TargetPort.IntVal > 0 {
						add(sp.TargetPort.IntVal)
					} else if sp.Port > 0 {
						add(sp.Port)
					}
				case intstr.String:
					if p, ok := namedPorts[sp.TargetPort.StrVal]; ok {
						add(p)
					} else if sp.Port > 0 {
						add(sp.Port)
					}
				default:
					if sp.Port > 0 {
						add(sp.Port)
					}
				}
			}
		}
	}

	out := make([]int32, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func collectExportableMountPaths(ctr *corev1.Container) []string {
	if ctr == nil {
		return nil
	}
	seen := map[string]struct{}{}
	var out []string
	for _, vm := range ctr.VolumeMounts {
		clean := path.Clean(vm.MountPath)
		if clean == "" || clean == "/" || !strings.HasPrefix(clean, "/") {
			continue
		}
		if strings.HasPrefix(clean, "/var/run/secrets/kubernetes.io") ||
			clean == "/proc" || strings.HasPrefix(clean, "/proc/") ||
			clean == "/sys" || strings.HasPrefix(clean, "/sys/") ||
			clean == "/dev" || strings.HasPrefix(clean, "/dev/") {
			continue
		}
		if _, ok := seen[clean]; ok {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	sort.Strings(out)
	return out
}

func formatPortCSV(ports []int32) string {
	parts := make([]string, len(ports))
	for i, p := range ports {
		parts[i] = strconv.Itoa(int(p))
	}
	return strings.Join(parts, ",")
}

func hardenedTunnelSecurityContext() *corev1.SecurityContext {
	t := true
	f := false
	uid := int64(65532)
	return &corev1.SecurityContext{
		RunAsNonRoot:             &t,
		RunAsUser:                &uid,
		RunAsGroup:               &uid,
		ReadOnlyRootFilesystem:   &t,
		AllowPrivilegeEscalation: &f,
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}
}

func tunnelHTTPProbe(probePath string) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: probePath,
				Port: intstr.FromInt32(tunnel.DefaultProbePort),
			},
		},
		InitialDelaySeconds: 1,
		PeriodSeconds:       5,
		TimeoutSeconds:      2,
		FailureThreshold:    3,
	}
}

func devTunnelControlEnvs(
	mode previewv1alpha1.DevMode,
	service string,
	authSecretName string,
	ports []int32,
	syncDir string,
	mountPaths []string,
	devPolicy DevRuntimePolicy,
) []corev1.EnvVar {
	envs := []corev1.EnvVar{
		{Name: "KLADOS_TUNNEL_MODE", Value: string(mode)},
		{Name: "KLADOS_TUNNEL_SERVICE", Value: service},
		{
			Name: "KLADOS_TUNNEL_TOKEN",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: authSecretName},
					Key:                  DevAuthSecretTokenKey,
				},
			},
		},
	}
	if len(ports) > 0 {
		envs = append(envs, corev1.EnvVar{Name: "KLADOS_TUNNEL_PORTS", Value: formatPortCSV(ports)})
	}
	if syncDir != "" {
		envs = append(envs, corev1.EnvVar{Name: "KLADOS_TUNNEL_SYNC_DIR", Value: syncDir})
	}
	if len(mountPaths) > 0 {
		envs = append(envs, corev1.EnvVar{Name: "KLADOS_TUNNEL_MOUNT_PATHS", Value: strings.Join(mountPaths, ",")})
	}
	if devPolicy.BlockDevFileExport {
		envs = append(envs, corev1.EnvVar{Name: "KLADOS_TUNNEL_BLOCK_FILE_EXPORT", Value: "true"})
	}
	if len(devPolicy.RedactDevEnvKeys) > 0 {
		envs = append(envs, corev1.EnvVar{Name: "KLADOS_TUNNEL_REDACT_ENV", Value: strings.Join(devPolicy.RedactDevEnvKeys, ",")})
	}
	return envs
}

func reconcileDevSyncCachePVC(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	targetService string,
	syncSpec *previewv1alpha1.DevSyncSpec,
	artifacts *workloadReconcileArtifacts,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	pvcName := safeResourceName("devsync", preview.Name, targetService)
	if artifacts != nil {
		artifacts.PVCs[pvcName] = struct{}{}
	}
	qty, err := resource.ParseQuantity(syncSpec.CachePVCSize)
	if err != nil {
		return "", fmt.Errorf("invalid dev.sync.cachePvcSize %q: %w", syncSpec.CachePVCSize, err)
	}

	existing := &corev1.PersistentVolumeClaim{}
	getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pvcName}, existing)
	if getErr == nil {
		if ownerErr := assertOwnedByPreview("PersistentVolumeClaim", existing, preview.Name); ownerErr != nil {
			return "", ownerErr
		}
		return pvcName, nil
	}
	if !apierrors.IsNotFound(getErr) {
		return "", getErr
	}

	labels := previewManagedLabels(preview.Name, targetService)
	labels["klados.io/component"] = "dev-sync-cache"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ns,
			Labels:    labels,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: syncSpec.StorageClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: qty,
				},
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, pvc, scheme)
	if createErr := c.Create(ctx, pvc); createErr != nil {
		return "", createErr
	}
	return pvcName, nil
}

// applyDevModeToPodTemplate transforms a fully-resolved preview PodTemplateSpec into either:
//   - "tunnel" mode: swaps the primary container with the unprivileged klados-tunnel stub while
//     preserving all preview env vars, DB/Redis credentials, mounts, ServiceAccount, and NetworkPolicy.
//   - "sync" mode: mounts a shared writable workspace volume into the dev container and injects
//     the klados-tunnel file-sync sidecar.
func applyDevModeToPodTemplate(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	template *corev1.PodTemplateSpec,
	devPolicy DevRuntimePolicy,
	tunnelImage string,
	authSecretName string,
	artifacts *workloadReconcileArtifacts,
) ([]int32, error) {
	if !svc.Dev.IsEnabled() || template == nil {
		return nil, nil
	}
	if tunnelImage == "" {
		tunnelImage = DefaultTunnelImage
	}

	podSpec := &template.Spec
	if len(podSpec.Containers) == 0 {
		return nil, fmt.Errorf("service %q has no containers for dev mode", svc.TargetService)
	}
	targetIdx := 0
	if svc.ContainerName != "" {
		for i := range podSpec.Containers {
			if podSpec.Containers[i].Name == svc.ContainerName {
				targetIdx = i
				break
			}
		}
	}

	if svc.Dev.SkipInitContainers {
		podSpec.InitContainers = nil
	}
	if podSpec.SecurityContext == nil {
		podSpec.SecurityContext = &corev1.PodSecurityContext{}
	}
	if podSpec.SecurityContext.SeccompProfile == nil {
		podSpec.SecurityContext.SeccompProfile = &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		}
	}

	targetCtr := &podSpec.Containers[targetIdx]
	resolvedPorts := resolveDevTargetPorts(svc, baselineSvc, targetCtr)
	mountPaths := collectExportableMountPaths(targetCtr)
	mode := svc.Dev.EffectiveMode()

	if template.Labels == nil {
		template.Labels = map[string]string{}
	}
	template.Labels["klados.io/dev-mode"] = string(mode)

	switch mode {
	case previewv1alpha1.DevModeTunnel:
		targetCtr.Image = tunnelImage
		targetCtr.Command = []string{"/klados-tunnel"}
		targetCtr.Args = []string{"--mode=tunnel"}
		targetCtr.LivenessProbe = tunnelHTTPProbe("/healthz")
		targetCtr.ReadinessProbe = tunnelHTTPProbe("/readyz")
		targetCtr.StartupProbe = nil
		targetCtr.SecurityContext = hardenedTunnelSecurityContext()

		// Ensure target container advertises all resolved app ports + probe port.
		portSet := map[int32]struct{}{}
		for _, cp := range targetCtr.Ports {
			portSet[cp.ContainerPort] = struct{}{}
		}
		for _, p := range resolvedPorts {
			if _, exists := portSet[p]; !exists {
				targetCtr.Ports = append(targetCtr.Ports, corev1.ContainerPort{
					ContainerPort: p,
					Protocol:      corev1.ProtocolTCP,
				})
				portSet[p] = struct{}{}
			}
		}
		if _, exists := portSet[tunnel.DefaultProbePort]; !exists {
			targetCtr.Ports = append(targetCtr.Ports, corev1.ContainerPort{
				Name:          "klados-probe",
				ContainerPort: tunnel.DefaultProbePort,
				Protocol:      corev1.ProtocolTCP,
			})
		}

		// Preserve all resolved preview env vars & append tunnel control vars.
		for _, ev := range devTunnelControlEnvs(mode, svc.TargetService, authSecretName, resolvedPorts, "", mountPaths, devPolicy) {
			targetCtr.Env = upsertEnvVar(targetCtr.Env, ev)
		}

		// Use modest stub resources unless caller explicitly requested custom resources.
		if svc.Resources == nil && preview.Spec.Resources == nil {
			targetCtr.Resources = corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("25m"),
					corev1.ResourceMemory: resource.MustParse("32Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
			}
		}
		return resolvedPorts, nil

	case previewv1alpha1.DevModeSync:
		syncSpec := svc.Dev.Sync
		workDir := syncSpec.EffectiveWorkDir()
		if syncSpec != nil {
			if syncSpec.Image != "" {
				targetCtr.Image = syncSpec.Image
			}
			if len(syncSpec.Command) > 0 {
				targetCtr.Command = append([]string(nil), syncSpec.Command...)
			}
			if len(syncSpec.Args) > 0 {
				targetCtr.Args = append([]string(nil), syncSpec.Args...)
			}
		}
		targetCtr.WorkingDir = workDir

		// Attach shared writable workspace volume (emptyDir or ephemeral cache PVC).
		var volSrc corev1.VolumeSource
		if syncSpec != nil && syncSpec.CachePVCSize != "" {
			pvcName, err := reconcileDevSyncCachePVC(ctx, c, scheme, preview, svc.TargetService, syncSpec, artifacts)
			if err != nil {
				return nil, err
			}
			volSrc = corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
			}
		} else {
			volSrc = corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}
		}
		upsertPodVolume(podSpec, corev1.Volume{
			Name:         DevSyncWorkspaceVolumeName,
			VolumeSource: volSrc,
		})
		upsertVolumeMount(targetCtr, corev1.VolumeMount{
			Name:      DevSyncWorkspaceVolumeName,
			MountPath: workDir,
		})

		// Inject klados-tunnel sidecar sharing the workspace volume for live file sync + debug/env RPCs.
		sidecar := corev1.Container{
			Name:    DevTunnelSidecarName,
			Image:   tunnelImage,
			Command: []string{"/klados-tunnel"},
			Args:    []string{"--mode=sync", "--sync-dir=" + workDir},
			Env:     devTunnelControlEnvs(mode, svc.TargetService, authSecretName, nil, workDir, nil, devPolicy),
			Ports: []corev1.ContainerPort{
				{
					Name:          "klados-probe",
					ContainerPort: tunnel.DefaultProbePort,
					Protocol:      corev1.ProtocolTCP,
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{
					Name:      DevSyncWorkspaceVolumeName,
					MountPath: workDir,
				},
			},
			LivenessProbe:   tunnelHTTPProbe("/healthz"),
			ReadinessProbe:  tunnelHTTPProbe("/readyz"),
			SecurityContext: hardenedTunnelSecurityContext(),
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("25m"),
					corev1.ResourceMemory: resource.MustParse("32Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
			},
		}
		replaced := false
		for i := range podSpec.Containers {
			if podSpec.Containers[i].Name == DevTunnelSidecarName {
				podSpec.Containers[i] = sidecar
				replaced = true
				break
			}
		}
		if !replaced {
			podSpec.Containers = append(podSpec.Containers, sidecar)
		}
		return resolvedPorts, nil

	default:
		return nil, fmt.Errorf("unsupported dev mode %q for service %q (expected tunnel or sync)", mode, svc.TargetService)
	}
}

func upsertPodVolume(spec *corev1.PodSpec, vol corev1.Volume) {
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == vol.Name {
			spec.Volumes[i] = vol
			return
		}
	}
	spec.Volumes = append(spec.Volumes, vol)
}

func upsertVolumeMount(ctr *corev1.Container, vm corev1.VolumeMount) {
	for i := range ctr.VolumeMounts {
		if ctr.VolumeMounts[i].Name == vm.Name {
			ctr.VolumeMounts[i] = vm
			return
		}
	}
	ctr.VolumeMounts = append(ctr.VolumeMounts, vm)
}
