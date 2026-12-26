package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const AnnotationHeaderToken = "klados.io/header-token"

// dangerousRedisArgs lists redis-server flags that allow arbitrary module loading,
// file inclusion/writes, auth override, or replication tampering if supplied by untrusted callers.
var dangerousRedisArgs = map[string]struct{}{
	"--loadmodule":            {},
	"--include":               {},
	"--dir":                   {},
	"--dbfilename":            {},
	"--logfile":               {},
	"--pidfile":               {},
	"--unixsocket":            {},
	"--requirepass":           {},
	"--masterauth":            {},
	"--replicaof":             {},
	"--slaveof":               {},
	"--aclfile":               {},
	"--rename-command":        {},
	"--enable-debug-command":  {},
	"--enable-module-command": {},
	"--protected-mode":        {},
}

// PolicyConfig enforces operator-level security guardrails and namespace quotas.
// It is combined with cluster-wide KladosClusterPolicy and namespaced KladosPolicy CRDs using
// most-restrictive-wins semantics.
type PolicyConfig struct {
	AllowedImageRegistries  []string
	AllowedServices         []string
	DeniedServices          []string
	AllowCrossNamespace     bool
	MaxPreviewsPerNamespace int
	// RequireImageAllowlist fails previews when no image allowlist is configured in flags or KladosPolicy.
	RequireImageAllowlist bool
	// BlockCallerSecretRefs forbids PreviewEnvironment callers from referencing arbitrary Secrets outside ServiceProfiles.
	BlockCallerSecretRefs bool
	// AllowDevMode permits services[].dev.enabled=true (nil defaults to true; false denies dev mode).
	AllowDevMode *bool
	// BlockDevSyncMode forbids dev.mode="sync" while still permitting dev.mode="tunnel".
	BlockDevSyncMode bool
	// BlockDevFileExport blocks klados-tunnel from serving mounted files to developer laptops.
	BlockDevFileExport bool
	// RedactDevEnvKeys lists glob patterns stripped from env vars exported by klados-tunnel.
	RedactDevEnvKeys []string
}

// ResolveDevPolicy combines static PolicyConfig + KladosClusterPolicy + KladosPolicy CRs
// using most-restrictive-wins semantics for local dev mode.
func (p *PolicyConfig) ResolveDevPolicy(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
) (DevRuntimePolicy, error) {
	res := DevRuntimePolicy{AllowDevMode: true}
	if p != nil {
		if p.AllowDevMode != nil && !*p.AllowDevMode {
			res.AllowDevMode = false
		}
		res.BlockDevSyncMode = p.BlockDevSyncMode
		res.BlockDevFileExport = p.BlockDevFileExport
		res.RedactDevEnvKeys = append(res.RedactDevEnvKeys, p.RedactDevEnvKeys...)
	}

	applySpec := func(spec previewv1alpha1.KladosPolicySpec) {
		if spec.AllowDevMode != nil && !*spec.AllowDevMode {
			res.AllowDevMode = false
		}
		if spec.BlockDevSyncMode {
			res.BlockDevSyncMode = true
		}
		if spec.BlockDevFileExport {
			res.BlockDevFileExport = true
		}
		res.RedactDevEnvKeys = append(res.RedactDevEnvKeys, spec.RedactDevEnvKeys...)
	}

	if c != nil && preview != nil {
		clusterPols := &previewv1alpha1.KladosClusterPolicyList{}
		if err := c.List(ctx, clusterPols); err == nil {
			for i := range clusterPols.Items {
				applySpec(clusterPols.Items[i].Spec)
			}
		} else if !isPolicyCRDUnavailable(err) {
			return res, fmt.Errorf("list KladosClusterPolicies: %w", err)
		}

		policyNamespaces := []string{preview.Namespace}
		if preview.Spec.BaseNamespace != "" && preview.Spec.BaseNamespace != preview.Namespace {
			policyNamespaces = append(policyNamespaces, preview.Spec.BaseNamespace)
		}
		for _, pns := range policyNamespaces {
			nsPols := &previewv1alpha1.KladosPolicyList{}
			if err := c.List(ctx, nsPols, client.InNamespace(pns)); err == nil {
				for i := range nsPols.Items {
					applySpec(nsPols.Items[i].Spec)
				}
			} else if !isPolicyCRDUnavailable(err) {
				return res, fmt.Errorf("list KladosPolicies in %s: %w", pns, err)
			}
		}
	}

	res.RedactDevEnvKeys = mergeUniqueStrings(nil, res.RedactDevEnvKeys)
	return res, nil
}

// Validate checks a PreviewEnvironment (and its resolved profiles) against static PolicyConfig,
// all KladosClusterPolicy CRs, and all KladosPolicy CRs in the preview's namespace and baseNamespace.
func (p *PolicyConfig) Validate(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	return p.ValidateResolved(ctx, c, preview, nil)
}

func isPolicyCRDUnavailable(err error) bool {
	return apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err)
}

// ValidateResolved evaluates static PolicyConfig + KladosClusterPolicy + KladosPolicy CRs against
// both the raw PreviewEnvironment and its ServiceProfile-resolved workloads/hooks/Postgres.
func (p *PolicyConfig) ValidateResolved(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	resolved *ResolvedPreview,
) (string, error) {
	if p == nil {
		p = &PolicyConfig{}
	}

	// Collect all applicable declarative policy specs (static config + cluster policies + namespaced policies).
	policies := []previewv1alpha1.KladosPolicySpec{
		{
			AllowedImageRegistries:  p.AllowedImageRegistries,
			AllowedServices:         p.AllowedServices,
			DeniedServices:          p.DeniedServices,
			AllowCrossNamespace:     &p.AllowCrossNamespace,
			MaxPreviewsPerNamespace: p.MaxPreviewsPerNamespace,
			BlockCallerSecretRefs:   p.BlockCallerSecretRefs,
			AllowDevMode:            p.AllowDevMode,
			BlockDevSyncMode:        p.BlockDevSyncMode,
			BlockDevFileExport:      p.BlockDevFileExport,
			RedactDevEnvKeys:        p.RedactDevEnvKeys,
		},
	}

	if c != nil {
		// Fail CLOSED on RBAC (IsForbidden) or API errors; only tolerate missing CRD registration.
		clusterPols := &previewv1alpha1.KladosClusterPolicyList{}
		if err := c.List(ctx, clusterPols); err == nil {
			for i := range clusterPols.Items {
				policies = append(policies, clusterPols.Items[i].Spec)
			}
		} else if !isPolicyCRDUnavailable(err) {
			return "PolicyError", fmt.Errorf("list KladosClusterPolicies: %w", err)
		}

		policyNamespaces := []string{preview.Namespace}
		if preview.Spec.BaseNamespace != "" && preview.Spec.BaseNamespace != preview.Namespace {
			policyNamespaces = append(policyNamespaces, preview.Spec.BaseNamespace)
		}
		for _, pns := range policyNamespaces {
			nsPols := &previewv1alpha1.KladosPolicyList{}
			if err := c.List(ctx, nsPols, client.InNamespace(pns)); err == nil {
				for i := range nsPols.Items {
					policies = append(policies, nsPols.Items[i].Spec)
				}
			} else if !isPolicyCRDUnavailable(err) {
				return "PolicyError", fmt.Errorf("list KladosPolicies in %s: %w", pns, err)
			}
		}
	}

	services := preview.EffectiveServices()
	if resolved != nil && len(resolved.Services) > 0 {
		services = resolved.Services
	}

	// Unconditional security invariants on caller-supplied PreviewEnvironment specs:
	// 1. Callers must never impersonate arbitrary ServiceAccounts via hook Jobs (only ServiceProfiles may set serviceAccountName).
	if preview.Spec.Hooks != nil {
		for _, h := range preview.Spec.Hooks.PreProvision {
			if strings.TrimSpace(h.ServiceAccountName) != "" || h.TokenAudience != "" {
				return "HookServiceAccountDenied", fmt.Errorf("caller preProvision hook %q cannot specify serviceAccountName or tokenAudience (define privileged hooks in a ServiceProfile)", h.Name)
			}
		}
		for _, h := range preview.Spec.Hooks.PostTeardown {
			if strings.TrimSpace(h.ServiceAccountName) != "" || h.TokenAudience != "" {
				return "HookServiceAccountDenied", fmt.Errorf("caller postTeardown hook %q cannot specify serviceAccountName or tokenAudience (define privileged hooks in a ServiceProfile)", h.Name)
			}
		}
	}

	// 2. Callers must never mount hostPath or node-level volumes via volumeOverrides (mode=replace).
	if reason, err := validateCallerVolumeSafety(preview); err != nil {
		return reason, err
	}

	// 3. Callers must never reference protected operator/DB-superuser secrets directly.
	if reason, err := validateCallerProtectedSecrets(preview); err != nil {
		return reason, err
	}

	// 4. Callers must never pass dangerous redis-server flags (module loading, file access, auth override).
	if preview.Spec.Redis != nil && len(preview.Spec.Redis.ExtraArgs) > 0 {
		if err := validateRedisExtraArgs(preview.Spec.Redis.ExtraArgs); err != nil {
			return "UnsafeRedisArgs", err
		}
	}

	// 5. Callers must never inject reserved or shell/runtime-hijacking env var names via DB/Redis specs (S9).
	if reason, err := validateCallerInjectedEnvNames(preview); err != nil {
		return reason, err
	}

	// 6. Enforce unconditional safety invariants on caller-supplied manifest overrides (PodSpecPatch, PodTemplate, HTTPRouteOverrides).
	blockSecretRefs := false
	for _, pol := range policies {
		if pol.BlockCallerSecretRefs {
			blockSecretRefs = true
			break
		}
	}
	if reason, err := validateCallerManifestSafety(preview, blockSecretRefs); err != nil {
		return reason, err
	}
	hasManifestOverrides, hasNewWorkloads := hasAnyManifestOverrides(preview)

	// Cross-namespace check — allowed ONLY if static flag allows it AND no CRD policy denies it.
	allowCrossNS := p.AllowCrossNamespace
	for _, pol := range policies[1:] {
		if pol.AllowCrossNamespace != nil && !*pol.AllowCrossNamespace {
			allowCrossNS = false
		}
	}
	if !allowCrossNS && preview.Spec.BaseNamespace != preview.Namespace {
		return "CrossNamespaceDenied", fmt.Errorf(
			"baseNamespace %q differs from PreviewEnvironment namespace %q (cross-namespace previews are disabled)",
			preview.Spec.BaseNamespace, preview.Namespace)
	}

	// Check if RequireImageAllowlist is active and no policy defines an image allowlist.
	hasAnyImageAllowlist := false
	for _, pol := range policies {
		if len(pol.AllowedImageRegistries) > 0 {
			hasAnyImageAllowlist = true
			break
		}
	}
	if p.RequireImageAllowlist && !hasAnyImageAllowlist {
		return "ImageAllowlistRequired", fmt.Errorf("operator requires an image registry allowlist (--allowed-image-registries or KladosPolicy.spec.allowedImageRegistries)")
	}

	// Evaluate every policy rule with most-restrictive-wins semantics.
	var maxPreviewsLimit int
	for _, pol := range policies {
		// RequireServiceProfile check.
		if pol.RequireServiceProfile && resolved != nil && len(resolved.UnmatchedServices) > 0 {
			return "ServiceProfileRequired", fmt.Errorf("KladosPolicy requires a ServiceProfile for every service; missing profile for: %v", resolved.UnmatchedServices)
		}

		// BlockCustomHooks / BlockCustomVolumeOverrides / BlockCallerSecretRefs (profile-owned ones remain allowed).
		if pol.BlockCustomHooks && resolved != nil && resolved.CallerHadCustomHooks {
			return "CustomHooksDenied", fmt.Errorf("KladosPolicy forbids custom hooks in PreviewEnvironment (define hooks in ServiceProfile instead)")
		}
		if pol.BlockCustomVolumeOverrides && resolved != nil && resolved.CallerHadCustomVolumes {
			return "CustomVolumeOverridesDenied", fmt.Errorf("KladosPolicy forbids custom volumeOverrides in PreviewEnvironment (define volumeOverrides in ServiceProfile instead)")
		}
		if pol.BlockCustomEphemeralServices && resolved != nil && resolved.CallerHadCustomEphemeralServices {
			return "CustomEphemeralServicesDenied", fmt.Errorf("KladosPolicy forbids custom ephemeralServices in PreviewEnvironment (define ephemeralServices in ServiceProfile instead)")
		}
		if pol.BlockCustomExternalSecrets && resolved != nil && resolved.CallerHadCustomExternalSecrets {
			return "CustomExternalSecretsDenied", fmt.Errorf("KladosPolicy forbids custom externalSecrets in PreviewEnvironment (define externalSecrets in ServiceProfile instead)")
		}
		if pol.BlockCallerSecretRefs {
			if reason, err := validateNoCallerSecretRefs(preview); err != nil {
				return reason, err
			}
		}
		if pol.BlockManifestOverrides && hasManifestOverrides {
			return "ManifestOverridesDenied", fmt.Errorf("KladosPolicy forbids manifest overrides (services[].manifest and routing.httpRouteOverrides)")
		}
		if pol.BlockNewWorkloads && hasNewWorkloads {
			return "NewWorkloadsDenied", fmt.Errorf("KladosPolicy forbids creating new workloads or HTTPRoutes via manifest createIfMissing")
		}

		// MaxTTL check (fail CLOSED on malformed policy maxTtl).
		if pol.MaxTTL != "" {
			maxDur, err := time.ParseDuration(pol.MaxTTL)
			if err != nil || maxDur <= 0 {
				return "PolicyError", fmt.Errorf("invalid KladosPolicy maxTtl %q: must be a positive Go duration", pol.MaxTTL)
			}
			reqDur, reqErr := time.ParseDuration(preview.EffectiveTTL())
			if reqErr == nil && reqDur > maxDur {
				return "TTLPolicyViolation", fmt.Errorf("requested ttl %s exceeds policy maxTtl %s", reqDur, maxDur)
			}
		}

		// AllowedPostgresModes check.
		pgSpec := preview.Spec.Postgres
		if resolved != nil && resolved.Postgres != nil {
			pgSpec = resolved.Postgres
		}
		if len(pol.AllowedPostgresModes) > 0 && pgSpec.IsEnabled() {
			for _, db := range pgSpec.EffectiveDatabases() {
				mode := db.Mode
				if mode == "" {
					mode = previewv1alpha1.PostgresModeReflink
				}
				if !containsPGMode(pol.AllowedPostgresModes, mode) {
					return "PostgresModeDenied", fmt.Errorf("postgres mode %q is not in allowedPostgresModes %v", mode, pol.AllowedPostgresModes)
				}
			}
		}

		// Service allowlist/denylist and image registry allowlist.
		checker := &PolicyConfig{
			AllowedImageRegistries: pol.AllowedImageRegistries,
			AllowedServices:        pol.AllowedServices,
			DeniedServices:         pol.DeniedServices,
		}
		for _, svc := range services {
			if !checker.isServiceAllowed(preview.Spec.BaseNamespace, svc.TargetService) {
				return "ServiceNotAllowed", fmt.Errorf("service %s/%s is not permitted by Klados policy", preview.Spec.BaseNamespace, svc.TargetService)
			}
			// Empty svc.Image inherits the baseline workload's existing image.
			if svc.Image != "" && !checker.isImageAllowed(svc.Image) {
				return "ImageNotAllowed", fmt.Errorf("image %q for service %q is not in allowed registries %v", svc.Image, svc.TargetService, pol.AllowedImageRegistries)
			}
			for _, co := range svc.Containers {
				if co.Image != "" && !checker.isImageAllowed(co.Image) {
					return "ImageNotAllowed", fmt.Errorf("image %q for container %q in service %q is not in allowed registries %v", co.Image, co.Name, svc.TargetService, pol.AllowedImageRegistries)
				}
			}
			if svc.Manifest != nil {
				manifestImgs, imgErr := extractManifestImages(svc.Manifest)
				if imgErr != nil {
					return "InvalidManifestPatch", fmt.Errorf("service %q manifest images: %w", svc.TargetService, imgErr)
				}
				for _, img := range manifestImgs {
					if !checker.isImageAllowed(img) {
						return "ImageNotAllowed", fmt.Errorf("image %q in manifest override for service %q is not in allowed registries %v", img, svc.TargetService, pol.AllowedImageRegistries)
					}
				}
			}
			if svc.Dev.IsEnabled() {
				if pol.AllowDevMode != nil && !*pol.AllowDevMode {
					return "DevModeDenied", fmt.Errorf("KladosPolicy forbids local dev mode on service %q", svc.TargetService)
				}
				mode := svc.Dev.EffectiveMode()
				if mode != previewv1alpha1.DevModeTunnel && mode != previewv1alpha1.DevModeSync {
					return "InvalidDevMode", fmt.Errorf("service %q has invalid dev.mode %q (expected tunnel or sync)", svc.TargetService, mode)
				}
				if mode == previewv1alpha1.DevModeSync {
					if pol.BlockDevSyncMode {
						return "DevSyncModeDenied", fmt.Errorf("KladosPolicy forbids dev.mode=sync on service %q", svc.TargetService)
					}
					if svc.Dev.Sync != nil {
						if svc.Dev.Sync.Image != "" && !checker.isImageAllowed(svc.Dev.Sync.Image) {
							return "ImageNotAllowed", fmt.Errorf("dev.sync.image %q for service %q is not in allowed registries %v", svc.Dev.Sync.Image, svc.TargetService, pol.AllowedImageRegistries)
						}
						if wd := strings.TrimSpace(svc.Dev.Sync.WorkDir); wd != "" {
							if !strings.HasPrefix(wd, "/") || wd == "/" || strings.HasPrefix(wd, "/proc") || strings.HasPrefix(wd, "/sys") || strings.HasPrefix(wd, "/dev") {
								return "InvalidDevSyncWorkDir", fmt.Errorf("dev.sync.workDir %q for service %q must be a non-root, non-system absolute path", wd, svc.TargetService)
							}
						}
					}
				}
			}
		}

		// Validate redis.image and postgres.image against the image registry allowlist as well.
		if preview.Spec.Redis != nil && preview.Spec.Redis.Image != "" && !checker.isImageAllowed(preview.Spec.Redis.Image) {
			return "ImageNotAllowed", fmt.Errorf("redis.image %q is not in allowed registries %v", preview.Spec.Redis.Image, pol.AllowedImageRegistries)
		}
		if resolved != nil && resolved.Redis != nil && resolved.Redis.Image != "" && !checker.isImageAllowed(resolved.Redis.Image) {
			return "ImageNotAllowed", fmt.Errorf("redis.image %q is not in allowed registries %v", resolved.Redis.Image, pol.AllowedImageRegistries)
		}
		if preview.Spec.Postgres != nil && preview.Spec.Postgres.Image != "" && !checker.isImageAllowed(preview.Spec.Postgres.Image) {
			return "ImageNotAllowed", fmt.Errorf("postgres.image %q is not in allowed registries %v", preview.Spec.Postgres.Image, pol.AllowedImageRegistries)
		}
		if resolved != nil && resolved.Postgres != nil && resolved.Postgres.Image != "" && !checker.isImageAllowed(resolved.Postgres.Image) {
			return "ImageNotAllowed", fmt.Errorf("postgres.image %q is not in allowed registries %v", resolved.Postgres.Image, pol.AllowedImageRegistries)
		}
		for _, es := range preview.Spec.EphemeralServices {
			if es.Image != "" && !checker.isImageAllowed(es.Image) {
				return "ImageNotAllowed", fmt.Errorf("ephemeralService %q image %q is not in allowed registries %v", es.Name, es.Image, pol.AllowedImageRegistries)
			}
		}
		if resolved != nil {
			for _, es := range resolved.EphemeralServices {
				if es.Image != "" && !checker.isImageAllowed(es.Image) {
					return "ImageNotAllowed", fmt.Errorf("ephemeralService %q image %q is not in allowed registries %v", es.Name, es.Image, pol.AllowedImageRegistries)
				}
			}
		}

		// Check both caller and profile-resolved hook images against registry allowlist.
		checkHooks := func(hooks *previewv1alpha1.HooksSpec) (string, error) {
			if hooks == nil {
				return "", nil
			}
			for _, h := range hooks.PreProvision {
				if !checker.isImageAllowed(h.Image) {
					return "ImageNotAllowed", fmt.Errorf("preProvision hook %q image %q is not in allowed registries %v", h.Name, h.Image, pol.AllowedImageRegistries)
				}
			}
			for _, h := range hooks.PostTeardown {
				if !checker.isImageAllowed(h.Image) {
					return "ImageNotAllowed", fmt.Errorf("postTeardown hook %q image %q is not in allowed registries %v", h.Name, h.Image, pol.AllowedImageRegistries)
				}
			}
			return "", nil
		}
		if reason, err := checkHooks(preview.Spec.Hooks); err != nil {
			return reason, err
		}
		if resolved != nil {
			if reason, err := checkHooks(resolved.Hooks); err != nil {
				return reason, err
			}
		}

		if pol.MaxPreviewsPerNamespace > 0 && (maxPreviewsLimit == 0 || pol.MaxPreviewsPerNamespace < maxPreviewsLimit) {
			maxPreviewsLimit = pol.MaxPreviewsPerNamespace
		}
	}

	// Per-namespace active preview limit (fail CLOSED on List error).
	if maxPreviewsLimit > 0 && c != nil {
		if preview.Status.Phase == "" || preview.Status.Phase == previewv1alpha1.PhasePending || preview.Status.Phase == previewv1alpha1.PhaseFailed {
			list := &previewv1alpha1.PreviewEnvironmentList{}
			if err := c.List(ctx, list, client.InNamespace(preview.Namespace)); err != nil {
				return "PolicyError", fmt.Errorf("list PreviewEnvironments for quota check in %s: %w", preview.Namespace, err)
			}
			activeOthers := 0
			for i := range list.Items {
				item := &list.Items[i]
				if item.Name == preview.Name || !item.DeletionTimestamp.IsZero() {
					continue
				}
				if item.Status.Phase == previewv1alpha1.PhaseReady || item.Status.Phase == previewv1alpha1.PhaseProvisioning || item.Status.Phase == previewv1alpha1.PhaseSleeping {
					activeOthers++
				}
			}
			if activeOthers >= maxPreviewsLimit {
				return "QuotaExceeded", fmt.Errorf("namespace %q has reached the maximum of %d active PreviewEnvironment(s)", preview.Namespace, maxPreviewsLimit)
			}
		}
	}

	return "", nil
}

func validateCallerVolumeSafety(preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	checkVols := func(vols []previewv1alpha1.VolumeOverride) (string, error) {
		for _, v := range vols {
			if v.Mode == previewv1alpha1.VolumeOverrideReplace && v.VolumeSource != nil {
				if !isSafeCallerVolumeSource(v.VolumeSource) {
					return "UnsafeVolumeOverride", fmt.Errorf("volumeOverride %q uses a disallowed node/infrastructure volumeSource (only emptyDir, configMap, secret, persistentVolumeClaim, downwardAPI, or projected are allowed)", v.Name)
				}
			}
		}
		return "", nil
	}
	if reason, err := checkVols(preview.Spec.VolumeOverrides); err != nil {
		return reason, err
	}
	for _, svc := range preview.Spec.Services {
		if reason, err := checkVols(svc.VolumeOverrides); err != nil {
			return reason, err
		}
	}
	return "", nil
}

// isSafeCallerVolumeSource permits only pod-scoped Kubernetes volume sources and rejects hostPath/node mounts.
func isSafeCallerVolumeSource(src *corev1.VolumeSource) bool {
	if src == nil {
		return false
	}
	if src.HostPath != nil || src.CSI != nil || src.ISCSI != nil || src.NFS != nil ||
		src.RBD != nil || src.FC != nil || src.FlexVolume != nil || src.Cinder != nil ||
		src.CephFS != nil || src.Glusterfs != nil || src.VsphereVolume != nil ||
		src.PhotonPersistentDisk != nil || src.PortworxVolume != nil || src.ScaleIO != nil ||
		src.StorageOS != nil || src.AWSElasticBlockStore != nil || src.GCEPersistentDisk != nil ||
		src.AzureDisk != nil || src.AzureFile != nil || src.Quobyte != nil || src.Flocker != nil ||
		src.GitRepo != nil {
		return false
	}
	return true
}

func isProtectedSecretName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	return strings.HasSuffix(lower, "-superuser") ||
		strings.HasPrefix(lower, "prev-pg-role-") ||
		strings.HasPrefix(lower, "pg-ephem-auth-") ||
		(strings.HasPrefix(lower, "redis-prev-") && strings.HasSuffix(lower, "-auth")) ||
		(strings.HasPrefix(lower, "eph-prev-") && (strings.HasSuffix(lower, "-auth") || strings.HasSuffix(lower, "-cfg")))
}

func validateCallerProtectedSecrets(preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	checkSecret := func(secName, source string) (string, error) {
		if isProtectedSecretName(secName) {
			return "ProtectedSecretDenied", fmt.Errorf("%s cannot reference protected secret %q", source, secName)
		}
		return "", nil
	}
	checkEnvs := func(envs []previewv1alpha1.EnvVarOverride, source string) (string, error) {
		for _, e := range envs {
			if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				if r, err := checkSecret(e.ValueFrom.SecretKeyRef.Name, source); err != nil {
					return r, err
				}
			}
		}
		return "", nil
	}
	checkVols := func(vols []previewv1alpha1.VolumeOverride) (string, error) {
		for _, v := range vols {
			if v.Mode == previewv1alpha1.VolumeOverrideSecret {
				if r, err := checkSecret(v.SecretName, fmt.Sprintf("volumeOverride %q", v.Name)); err != nil {
					return r, err
				}
			}
			if v.Mode == previewv1alpha1.VolumeOverrideReplace && v.VolumeSource != nil {
				if v.VolumeSource.Secret != nil {
					if r, err := checkSecret(v.VolumeSource.Secret.SecretName, fmt.Sprintf("volumeOverride %q", v.Name)); err != nil {
						return r, err
					}
				}
				if v.VolumeSource.Projected != nil {
					for _, ps := range v.VolumeSource.Projected.Sources {
						if ps.Secret != nil {
							if r, err := checkSecret(ps.Secret.Name, fmt.Sprintf("volumeOverride %q", v.Name)); err != nil {
								return r, err
							}
						}
					}
				}
			}
		}
		return "", nil
	}

	if r, err := checkEnvs(preview.Spec.EnvOverrides, "spec.envOverrides"); err != nil {
		return r, err
	}
	if r, err := checkVols(preview.Spec.VolumeOverrides); err != nil {
		return r, err
	}
	for _, so := range preview.Spec.SecretOverrides {
		if r, err := checkSecret(so.Name, "spec.secretOverrides"); err != nil {
			return r, err
		}
	}
	for _, es := range preview.Spec.EphemeralServices {
		if r, err := checkEnvs(es.Env, fmt.Sprintf("spec.ephemeralServices[%s].env", es.Name)); err != nil {
			return r, err
		}
	}
	if preview.Spec.ExternalSecrets != nil && preview.Spec.ExternalSecrets.Store != nil && preview.Spec.ExternalSecrets.Store.Vault != nil {
		tokSec := preview.Spec.ExternalSecrets.Store.Vault.TokenSecretName
		if tokSec != "" && !strings.Contains(tokSec, "{{") {
			if r, err := checkSecret(tokSec, "spec.externalSecrets.store.vault.tokenSecretName"); err != nil {
				return r, err
			}
		}
	}
	for _, svc := range preview.Spec.Services {
		if r, err := checkEnvs(svc.EnvOverrides, fmt.Sprintf("services[%s].envOverrides", svc.TargetService)); err != nil {
			return r, err
		}
		for _, co := range svc.Containers {
			if r, err := checkEnvs(co.EnvOverrides, fmt.Sprintf("services[%s].containers[%s].envOverrides", svc.TargetService, co.Name)); err != nil {
				return r, err
			}
		}
		if r, err := checkVols(svc.VolumeOverrides); err != nil {
			return r, err
		}
		for _, so := range svc.SecretOverrides {
			if r, err := checkSecret(so.Name, fmt.Sprintf("services[%s].secretOverrides", svc.TargetService)); err != nil {
				return r, err
			}
		}
	}
	if preview.Spec.Redis != nil && preview.Spec.Redis.AuthSecretRef != nil {
		if r, err := checkSecret(preview.Spec.Redis.AuthSecretRef.Name, "spec.redis.authSecretRef"); err != nil {
			return r, err
		}
	}
	if preview.Spec.Hooks != nil {
		checkHooks := func(hooks []previewv1alpha1.HookJobSpec, phase string) (string, error) {
			for _, h := range hooks {
				if r, err := checkEnvs(h.Env, fmt.Sprintf("%s hook %q", phase, h.Name)); err != nil {
					return r, err
				}
				for _, ef := range h.EnvFrom {
					if ef.SecretRef != nil {
						if r, err := checkSecret(ef.SecretRef.Name, fmt.Sprintf("%s hook %q envFrom", phase, h.Name)); err != nil {
							return r, err
						}
					}
				}
			}
			return "", nil
		}
		if r, err := checkHooks(preview.Spec.Hooks.PreProvision, "preProvision"); err != nil {
			return r, err
		}
		if r, err := checkHooks(preview.Spec.Hooks.PostTeardown, "postTeardown"); err != nil {
			return r, err
		}
	}
	return "", nil
}

func validateNoCallerSecretRefs(preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	hasEnvSecret := func(envs []previewv1alpha1.EnvVarOverride) string {
		for _, e := range envs {
			if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && e.ValueFrom.SecretKeyRef.Name != "" {
				return e.ValueFrom.SecretKeyRef.Name
			}
		}
		return ""
	}
	hasVolSecret := func(vols []previewv1alpha1.VolumeOverride) string {
		for _, v := range vols {
			if v.Mode == previewv1alpha1.VolumeOverrideSecret && v.SecretName != "" {
				return v.SecretName
			}
			if v.Mode == previewv1alpha1.VolumeOverrideReplace && v.VolumeSource != nil {
				if v.VolumeSource.Secret != nil && v.VolumeSource.Secret.SecretName != "" {
					return v.VolumeSource.Secret.SecretName
				}
				if v.VolumeSource.Projected != nil {
					for _, ps := range v.VolumeSource.Projected.Sources {
						if ps.Secret != nil && ps.Secret.Name != "" {
							return ps.Secret.Name
						}
					}
				}
			}
		}
		return ""
	}

	if s := hasEnvSecret(preview.Spec.EnvOverrides); s != "" {
		return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in spec.envOverrides (define secret refs in ServiceProfile)", s)
	}
	if s := hasVolSecret(preview.Spec.VolumeOverrides); s != "" {
		return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secret volume %q in spec.volumeOverrides (define secret volumes in ServiceProfile)", s)
	}
	for _, so := range preview.Spec.SecretOverrides {
		if so.Name != "" {
			return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretOverride %q in spec.secretOverrides (define secretOverrides in ServiceProfile)", so.Name)
		}
	}
	for _, es := range preview.Spec.EphemeralServices {
		if s := hasEnvSecret(es.Env); s != "" {
			return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in ephemeralService %q", s, es.Name)
		}
	}
	if preview.Spec.ExternalSecrets != nil && preview.Spec.ExternalSecrets.Store != nil && preview.Spec.ExternalSecrets.Store.Vault != nil {
		tokSec := preview.Spec.ExternalSecrets.Store.Vault.TokenSecretName
		if tokSec != "" && !strings.Contains(tokSec, "{{") {
			return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller externalSecrets.store.vault.tokenSecretName %q (use a preview template or define in ServiceProfile)", tokSec)
		}
	}
	for _, svc := range preview.Spec.Services {
		if s := hasEnvSecret(svc.EnvOverrides); s != "" {
			return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in service %q", s, svc.TargetService)
		}
		for _, co := range svc.Containers {
			if s := hasEnvSecret(co.EnvOverrides); s != "" {
				return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in container %q", s, co.Name)
			}
		}
		if s := hasVolSecret(svc.VolumeOverrides); s != "" {
			return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secret volume %q in service %q", s, svc.TargetService)
		}
		for _, so := range svc.SecretOverrides {
			if so.Name != "" {
				return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretOverride %q in service %q", so.Name, svc.TargetService)
			}
		}
	}
	if preview.Spec.Redis != nil && preview.Spec.Redis.AuthSecretRef != nil && preview.Spec.Redis.AuthSecretRef.Name != "" {
		return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller spec.redis.authSecretRef %q (define in ServiceProfile)", preview.Spec.Redis.AuthSecretRef.Name)
	}
	if preview.Spec.Hooks != nil {
		for _, list := range [][]previewv1alpha1.HookJobSpec{preview.Spec.Hooks.PreProvision, preview.Spec.Hooks.PostTeardown} {
			for _, h := range list {
				if s := hasEnvSecret(h.Env); s != "" {
					return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretKeyRef %q in hook %q", s, h.Name)
				}
				for _, ef := range h.EnvFrom {
					if ef.SecretRef != nil && ef.SecretRef.Name != "" {
						return "CallerSecretRefDenied", fmt.Errorf("KladosPolicy forbids caller secretRef %q in hook %q envFrom", ef.SecretRef.Name, h.Name)
					}
				}
			}
		}
	}
	return "", nil
}

func validateRedisExtraArgs(args []string) error {
	for _, arg := range args {
		lower := strings.ToLower(strings.TrimSpace(arg))
		if lower == "" {
			continue
		}
		flagName, _, _ := strings.Cut(lower, "=")
		if _, blocked := dangerousRedisArgs[flagName]; blocked {
			return fmt.Errorf("redis.extraArgs contains disallowed flag %q", arg)
		}
	}
	return nil
}

func containsPGMode(allowed []previewv1alpha1.PostgresMode, target previewv1alpha1.PostgresMode) bool {
	for _, m := range allowed {
		if m == target {
			return true
		}
	}
	return false
}

// isImageAllowed enforces boundary-aware OCI registry/repository prefix matching so
// "ghcr.io/myorg" cannot be bypassed by "ghcr.io/myorg-evil/app" or "registry.co.evil.com/app",
// and rejects whitespace or ".." path traversal segments.
func (p *PolicyConfig) isImageAllowed(image string) bool {
	if len(p.AllowedImageRegistries) == 0 {
		return true
	}
	trimmed := strings.TrimSpace(image)
	if trimmed == "" || trimmed != image || strings.ContainsAny(trimmed, " \t\r\n") {
		return false
	}
	// Reject path traversal segments in the image repository name (before tag/digest).
	repoPart := trimmed
	if idx := strings.IndexAny(repoPart, "@"); idx >= 0 {
		repoPart = repoPart[:idx]
	}
	// Strip tag colon only if it appears after the last slash (not a registry port).
	if slash := strings.LastIndex(repoPart, "/"); slash >= 0 {
		if colon := strings.Index(repoPart[slash+1:], ":"); colon >= 0 {
			repoPart = repoPart[:slash+1+colon]
		}
	} else if colon := strings.Index(repoPart, ":"); colon >= 0 {
		repoPart = repoPart[:colon]
	}
	for _, seg := range strings.Split(repoPart, "/") {
		if seg == ".." || seg == "." || seg == "" {
			return false
		}
	}

	for _, rawPrefix := range p.AllowedImageRegistries {
		prefix := strings.TrimSpace(rawPrefix)
		if prefix == "" {
			continue
		}
		if strings.HasSuffix(prefix, "/") {
			if strings.HasPrefix(trimmed, prefix) {
				return true
			}
			continue
		}
		// Without trailing slash, require an exact image match or a clean boundary ('/', ':', '@').
		if trimmed == prefix ||
			strings.HasPrefix(trimmed, prefix+"/") ||
			strings.HasPrefix(trimmed, prefix+":") ||
			strings.HasPrefix(trimmed, prefix+"@") {
			return true
		}
	}
	return false
}

func (p *PolicyConfig) isServiceAllowed(ns, service string) bool {
	qualified := ns + "/" + service
	for _, denied := range p.DeniedServices {
		d := strings.TrimSpace(denied)
		if d != "" && (d == service || d == qualified) {
			return false
		}
	}
	if len(p.AllowedServices) == 0 {
		return true
	}
	for _, allowed := range p.AllowedServices {
		a := strings.TrimSpace(allowed)
		if a != "" && (a == service || a == qualified) {
			return true
		}
	}
	return false
}

// ParseCSVList splits a comma-separated CLI flag value into trimmed non-empty strings.
func ParseCSVList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, item := range strings.Split(raw, ",") {
		s := strings.TrimSpace(item)
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func validateCallerInjectedEnvNames(preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	check := func(field, name string) error {
		if name != "" && isUnsafeInjectedEnvName(name) {
			return fmt.Errorf("%s %q is a reserved or unsafe environment variable name", field, name)
		}
		return nil
	}
	if preview.Spec.Postgres != nil {
		pg := preview.Spec.Postgres
		if err := check("spec.postgres.envVarName", pg.EnvVarName); err != nil {
			return "UnsafeEnvVarName", err
		}
		for _, n := range pg.EnvVarNames {
			if err := check("spec.postgres.envVarNames", n); err != nil {
				return "UnsafeEnvVarName", err
			}
		}
		if pg.SplitEnv != nil {
			for _, pair := range [][2]string{
				{"spec.postgres.splitEnv.hostEnv", pg.SplitEnv.HostEnv},
				{"spec.postgres.splitEnv.portEnv", pg.SplitEnv.PortEnv},
				{"spec.postgres.splitEnv.userEnv", pg.SplitEnv.UserEnv},
				{"spec.postgres.splitEnv.passwordEnv", pg.SplitEnv.PasswordEnv},
				{"spec.postgres.splitEnv.databaseEnv", pg.SplitEnv.DatabaseEnv},
			} {
				if err := check(pair[0], pair[1]); err != nil {
					return "UnsafeEnvVarName", err
				}
			}
		}
		for _, db := range pg.Databases {
			if err := check("spec.postgres.databases[].envVarName", db.EnvVarName); err != nil {
				return "UnsafeEnvVarName", err
			}
			for _, n := range db.EnvVarNames {
				if err := check("spec.postgres.databases[].envVarNames", n); err != nil {
					return "UnsafeEnvVarName", err
				}
			}
			if db.SplitEnv != nil {
				for _, pair := range [][2]string{
					{"spec.postgres.databases[].splitEnv.hostEnv", db.SplitEnv.HostEnv},
					{"spec.postgres.databases[].splitEnv.portEnv", db.SplitEnv.PortEnv},
					{"spec.postgres.databases[].splitEnv.userEnv", db.SplitEnv.UserEnv},
					{"spec.postgres.databases[].splitEnv.passwordEnv", db.SplitEnv.PasswordEnv},
					{"spec.postgres.databases[].splitEnv.databaseEnv", db.SplitEnv.DatabaseEnv},
				} {
					if err := check(pair[0], pair[1]); err != nil {
						return "UnsafeEnvVarName", err
					}
				}
			}
		}
	}
	if preview.Spec.Redis != nil {
		if err := check("spec.redis.envVarName", preview.Spec.Redis.EnvVarName); err != nil {
			return "UnsafeEnvVarName", err
		}
		for _, n := range preview.Spec.Redis.EnvVarNames {
			if err := check("spec.redis.envVarNames", n); err != nil {
				return "UnsafeEnvVarName", err
			}
		}
	}
	for _, es := range preview.Spec.EphemeralServices {
		for k := range es.InjectEnv {
			if err := check(fmt.Sprintf("spec.ephemeralServices[%s].injectEnv", es.Name), k); err != nil {
				return "UnsafeEnvVarName", err
			}
		}
	}
	return "", nil
}

func generateHeaderToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
