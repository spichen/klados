package controller

import (
	"fmt"
	"time"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

// EvaluateTTL computes the expiration timestamp and whether the preview has expired.
func EvaluateTTL(preview *previewv1alpha1.PreviewEnvironment, now time.Time) (expiresAt time.Time, expired bool, remaining time.Duration, err error) {
	dur, err := time.ParseDuration(preview.EffectiveTTL())
	if err != nil {
		return time.Time{}, false, 0, fmt.Errorf("invalid ttl %q: %w", preview.EffectiveTTL(), err)
	}
	if dur <= 0 {
		return time.Time{}, false, 0, fmt.Errorf("ttl must be positive, got %s", dur)
	}

	baseTime := preview.CreationTimestamp.Time
	if baseTime.IsZero() {
		baseTime = now
	}
	expiresAt = baseTime.Add(dur)
	remaining = expiresAt.Sub(now)
	return expiresAt, remaining <= 0, remaining, nil
}
