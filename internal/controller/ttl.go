package controller

import (
	"fmt"
	"time"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	AnnotationRenewedAt    = "klados.io/renewed-at"
	AnnotationLastActiveAt = "klados.io/last-active-at"
)

// LatestActivityTime returns the most recent activity timestamp from CreationTimestamp,
// Status.LastDeployedAt, Status.LastActiveAt, klados.io/renewed-at, and klados.io/last-active-at.
func LatestActivityTime(preview *previewv1alpha1.PreviewEnvironment, now time.Time) time.Time {
	baseTime := preview.CreationTimestamp.Time
	if preview.Status.LastDeployedAt != nil && preview.Status.LastDeployedAt.Time.After(baseTime) {
		baseTime = preview.Status.LastDeployedAt.Time
	}
	if preview.Status.LastActiveAt != nil && preview.Status.LastActiveAt.Time.After(baseTime) {
		baseTime = preview.Status.LastActiveAt.Time
	}
	if preview.Annotations != nil {
		for _, ann := range []string{AnnotationRenewedAt, AnnotationLastActiveAt} {
			if raw := preview.Annotations[ann]; raw != "" {
				if parsed, err := time.Parse(time.RFC3339, raw); err == nil && parsed.After(baseTime) {
					baseTime = parsed
				}
			}
		}
	}
	if baseTime.IsZero() {
		baseTime = now
	}
	return baseTime
}

// EvaluateTTL computes the expiration timestamp and whether the preview has expired.
// TTL is measured from the most recent deploy/renewal/activity timestamp so active MRs extend automatically (L5).
func EvaluateTTL(preview *previewv1alpha1.PreviewEnvironment, now time.Time) (expiresAt time.Time, expired bool, remaining time.Duration, err error) {
	dur, err := time.ParseDuration(preview.EffectiveTTL())
	if err != nil {
		return time.Time{}, false, 0, fmt.Errorf("invalid ttl %q: %w", preview.EffectiveTTL(), err)
	}
	if dur <= 0 {
		return time.Time{}, false, 0, fmt.Errorf("ttl must be positive, got %s", dur)
	}

	baseTime := LatestActivityTime(preview, now)
	expiresAt = baseTime.Add(dur)
	remaining = expiresAt.Sub(now)
	return expiresAt, remaining <= 0, remaining, nil
}

// EvaluateIdleSleep computes whether an inactive preview should scale workloads to 0 replicas
// and the remaining duration until sleep (when spec.idleSleepAfter is set).
func EvaluateIdleSleep(preview *previewv1alpha1.PreviewEnvironment, now time.Time) (shouldSleep bool, untilSleep time.Duration, err error) {
	if preview.Spec.IdleSleepAfter == "" {
		return false, 0, nil
	}
	idleDur, err := time.ParseDuration(preview.Spec.IdleSleepAfter)
	if err != nil {
		return false, 0, fmt.Errorf("invalid idleSleepAfter %q: %w", preview.Spec.IdleSleepAfter, err)
	}
	if idleDur <= 0 {
		return false, 0, fmt.Errorf("idleSleepAfter must be positive, got %s", idleDur)
	}
	lastActive := LatestActivityTime(preview, now)
	sleepAt := lastActive.Add(idleDur)
	remaining := sleepAt.Sub(now)
	return remaining <= 0, remaining, nil
}
