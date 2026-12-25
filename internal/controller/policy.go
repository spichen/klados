package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const AnnotationHeaderToken = "klados.io/header-token"

// PolicyConfig enforces operator-level security guardrails and namespace quotas (S1, S2, W9).
// It is combined with cluster-wide KladosClusterPolicy and namespaced KladosPolicy CRDs using
// most-restrictive-wins semantics.
type PolicyConfig struct {
	AllowedImageRegistries  []string
	AllowedServices         []string
	DeniedServices          []string
	AllowCrossNamespace     bool
	MaxPreviewsPerNamespace int
	// RequireImageAllowlist fails previews when no image allowlist is configured in flags or KladosPolicy (S1).
	RequireImageAllowlist bool
}

// Validate checks a PreviewEnvironment (and its resolved profiles) against static PolicyConfig,
// all KladosClusterPolicy CRs, and all KladosPolicy CRs in the preview's namespace.
func (p *PolicyConfig) Validate(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	return p.ValidateResolved(ctx, c, preview, nil)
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
		},
	}

	if c != nil {
		clusterPols := &previewv1alpha1.KladosClusterPolicyList{}
		if err := c.List(ctx, clusterPols); err == nil {
			for i := range clusterPols.Items {
				policies = append(policies, clusterPols.Items[i].Spec)
			}
		} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) && !runtime.IsNotRegisteredError(err) {
			return "PolicyError", fmt.Errorf("list KladosClusterPolicies: %w", err)
		}

		nsPols := &previewv1alpha1.KladosPolicyList{}
		if err := c.List(ctx, nsPols, client.InNamespace(preview.Namespace)); err == nil {
			for i := range nsPols.Items {
				policies = append(policies, nsPols.Items[i].Spec)
			}
		} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) && !runtime.IsNotRegisteredError(err) {
			return "PolicyError", fmt.Errorf("list KladosPolicies in %s: %w", preview.Namespace, err)
		}
	}

	services := preview.EffectiveServices()
	if resolved != nil && len(resolved.Services) > 0 {
		services = resolved.Services
	}

	// S2: Cross-namespace check — allowed ONLY if static flag allows it AND no CRD policy denies it.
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

	// S1: Check if RequireImageAllowlist is active and no policy defines an image allowlist.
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

		// BlockCustomHooks / BlockCustomVolumeOverrides (profile-owned ones remain allowed).
		if pol.BlockCustomHooks && resolved != nil && resolved.CallerHadCustomHooks {
			return "CustomHooksDenied", fmt.Errorf("KladosPolicy forbids custom hooks in PreviewEnvironment (define hooks in ServiceProfile instead)")
		}
		if pol.BlockCustomVolumeOverrides && resolved != nil && resolved.CallerHadCustomVolumes {
			return "CustomVolumeOverridesDenied", fmt.Errorf("KladosPolicy forbids custom volumeOverrides in PreviewEnvironment (define volumeOverrides in ServiceProfile instead)")
		}

		// MaxTTL check.
		if pol.MaxTTL != "" {
			maxDur, err := time.ParseDuration(pol.MaxTTL)
			if err == nil && maxDur > 0 {
				reqDur, reqErr := time.ParseDuration(preview.EffectiveTTL())
				if reqErr == nil && reqDur > maxDur {
					return "TTLPolicyViolation", fmt.Errorf("requested ttl %s exceeds policy maxTtl %s", reqDur, maxDur)
				}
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

		// S1: Service allowlist/denylist and image registry allowlist.
		checker := &PolicyConfig{
			AllowedImageRegistries: pol.AllowedImageRegistries,
			AllowedServices:        pol.AllowedServices,
			DeniedServices:         pol.DeniedServices,
		}
		for _, svc := range services {
			if !checker.isServiceAllowed(preview.Spec.BaseNamespace, svc.TargetService) {
				return "ServiceNotAllowed", fmt.Errorf("service %s/%s is not permitted by Klados policy", preview.Spec.BaseNamespace, svc.TargetService)
			}
			if !checker.isImageAllowed(svc.Image) {
				return "ImageNotAllowed", fmt.Errorf("image %q for service %q is not in allowed registries %v", svc.Image, svc.TargetService, pol.AllowedImageRegistries)
			}
			for _, co := range svc.Containers {
				if co.Image != "" && !checker.isImageAllowed(co.Image) {
					return "ImageNotAllowed", fmt.Errorf("image %q for container %q in service %q is not in allowed registries %v", co.Image, co.Name, svc.TargetService, pol.AllowedImageRegistries)
				}
			}
		}

		// S6: Validate redis.image and postgres.image against the image registry allowlist as well!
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

		// Check caller hooks images against registry allowlist.
		if preview.Spec.Hooks != nil {
			for _, h := range preview.Spec.Hooks.PreProvision {
				if !checker.isImageAllowed(h.Image) {
					return "ImageNotAllowed", fmt.Errorf("preProvision hook %q image %q is not in allowed registries %v", h.Name, h.Image, pol.AllowedImageRegistries)
				}
			}
			for _, h := range preview.Spec.Hooks.PostTeardown {
				if !checker.isImageAllowed(h.Image) {
					return "ImageNotAllowed", fmt.Errorf("postTeardown hook %q image %q is not in allowed registries %v", h.Name, h.Image, pol.AllowedImageRegistries)
				}
			}
		}

		if pol.MaxPreviewsPerNamespace > 0 && (maxPreviewsLimit == 0 || pol.MaxPreviewsPerNamespace < maxPreviewsLimit) {
			maxPreviewsLimit = pol.MaxPreviewsPerNamespace
		}
	}

	// W9: Per-namespace active preview limit.
	if maxPreviewsLimit > 0 && c != nil {
		if preview.Status.Phase == "" || preview.Status.Phase == previewv1alpha1.PhasePending || preview.Status.Phase == previewv1alpha1.PhaseFailed {
			list := &previewv1alpha1.PreviewEnvironmentList{}
			if err := c.List(ctx, list, client.InNamespace(preview.Namespace)); err == nil {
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
	}

	return "", nil
}

func containsPGMode(allowed []previewv1alpha1.PostgresMode, target previewv1alpha1.PostgresMode) bool {
	for _, m := range allowed {
		if m == target {
			return true
		}
	}
	return false
}

func (p *PolicyConfig) isImageAllowed(image string) bool {
	if len(p.AllowedImageRegistries) == 0 {
		return true
	}
	for _, prefix := range p.AllowedImageRegistries {
		prefix = strings.TrimSpace(prefix)
		if prefix == "" {
			continue
		}
		if strings.HasPrefix(image, prefix) {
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

func generateHeaderToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
