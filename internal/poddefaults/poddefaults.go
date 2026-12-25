package poddefaults

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// Config holds operator-wide defaults applied to helper pods (Postgres SQL jobs,
// ephemeral Redis pods, and lifecycle hook Jobs) for tainted nodes and air-gapped registries.
type Config struct {
	ImagePullSecrets []corev1.LocalObjectReference
	NodeSelector     map[string]string
	Tolerations      []corev1.Toleration
	PostgresImage    string
	RedisImage       string
}

// Apply merges configured pod defaults onto a target PodSpec without clobbering existing fields.
func (c *Config) Apply(spec *corev1.PodSpec) {
	if c == nil || spec == nil {
		return
	}
	if len(c.ImagePullSecrets) > 0 {
		existing := make(map[string]struct{}, len(spec.ImagePullSecrets))
		for _, s := range spec.ImagePullSecrets {
			existing[s.Name] = struct{}{}
		}
		for _, s := range c.ImagePullSecrets {
			if s.Name == "" {
				continue
			}
			if _, ok := existing[s.Name]; !ok {
				spec.ImagePullSecrets = append(spec.ImagePullSecrets, s)
			}
		}
	}
	if len(c.NodeSelector) > 0 {
		if spec.NodeSelector == nil {
			spec.NodeSelector = make(map[string]string, len(c.NodeSelector))
		}
		for k, v := range c.NodeSelector {
			if _, exists := spec.NodeSelector[k]; !exists {
				spec.NodeSelector[k] = v
			}
		}
	}
	if len(c.Tolerations) > 0 {
		spec.Tolerations = append(spec.Tolerations, c.Tolerations...)
	}
}

// EffectivePostgresImage resolves the Postgres CLI helper image from config, KLADOS_POSTGRES_IMAGE,
// deprecated PREVIEW_OP_POSTGRES_IMAGE, or the provided fallback.
func (c *Config) EffectivePostgresImage(fallback string) string {
	if c != nil && c.PostgresImage != "" {
		return c.PostgresImage
	}
	if envImg := os.Getenv("KLADOS_POSTGRES_IMAGE"); envImg != "" {
		return envImg
	}
	if envImg := os.Getenv("PREVIEW_OP_POSTGRES_IMAGE"); envImg != "" {
		return envImg
	}
	return fallback
}

// EffectiveRedisImage resolves the ephemeral Redis image from spec override, config,
// KLADOS_REDIS_IMAGE, or the provided fallback.
func (c *Config) EffectiveRedisImage(specImage, fallback string) string {
	if specImage != "" {
		return specImage
	}
	if c != nil && c.RedisImage != "" {
		return c.RedisImage
	}
	if envImg := os.Getenv("KLADOS_REDIS_IMAGE"); envImg != "" {
		return envImg
	}
	return fallback
}

// ParsePullSecrets parses a comma-separated list of imagePullSecret names.
func ParsePullSecrets(raw string) []corev1.LocalObjectReference {
	var out []corev1.LocalObjectReference
	for _, part := range strings.Split(raw, ",") {
		name := strings.TrimSpace(part)
		if name != "" {
			out = append(out, corev1.LocalObjectReference{Name: name})
		}
	}
	return out
}

// ParseNodeSelector parses comma-separated key=value pairs into a nodeSelector map.
func ParseNodeSelector(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" {
			return nil, fmt.Errorf("invalid nodeSelector entry %q (expected key=value)", part)
		}
		out[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	}
	return out, nil
}

// ParseTolerationsJSON parses a JSON array of Kubernetes corev1.Toleration objects.
func ParseTolerationsJSON(raw string) ([]corev1.Toleration, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var tols []corev1.Toleration
	if err := json.Unmarshal([]byte(raw), &tols); err != nil {
		return nil, fmt.Errorf("parse tolerations JSON: %w", err)
	}
	return tols, nil
}
