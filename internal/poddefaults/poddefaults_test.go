package poddefaults

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestApplyAndHelpers(t *testing.T) {
	// Nil safety
	var nilCfg *Config
	nilCfg.Apply(&corev1.PodSpec{})
	(&Config{}).Apply(nil)

	cfg := &Config{
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: ""}, {Name: "existing"}, {Name: "added"}},
		NodeSelector:     map[string]string{"keep": "override-ignored", "new": "val"},
		Tolerations:      []corev1.Toleration{{Key: "k", Operator: corev1.TolerationOpExists}},
	}
	spec := &corev1.PodSpec{
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "existing"}},
		NodeSelector:     map[string]string{"keep": "original"},
	}
	cfg.Apply(spec)

	if len(spec.ImagePullSecrets) != 2 || spec.ImagePullSecrets[1].Name != "added" {
		t.Fatalf("unexpected pull secrets: %+v", spec.ImagePullSecrets)
	}
	if spec.NodeSelector["keep"] != "original" || spec.NodeSelector["new"] != "val" {
		t.Fatalf("unexpected nodeSelector: %+v", spec.NodeSelector)
	}
	if len(spec.Tolerations) != 1 {
		t.Fatalf("unexpected tolerations: %+v", spec.Tolerations)
	}

	// EffectivePostgresImage env fallbacks
	t.Setenv("KLADOS_POSTGRES_IMAGE", "pg:env1")
	if got := nilCfg.EffectivePostgresImage("fb"); got != "pg:env1" {
		t.Fatalf("got %q want pg:env1", got)
	}
	t.Setenv("KLADOS_POSTGRES_IMAGE", "")
	t.Setenv("PREVIEW_OP_POSTGRES_IMAGE", "pg:legacy")
	if got := nilCfg.EffectivePostgresImage("fb"); got != "pg:legacy" {
		t.Fatalf("got %q want pg:legacy", got)
	}
	t.Setenv("PREVIEW_OP_POSTGRES_IMAGE", "")
	if got := nilCfg.EffectivePostgresImage("fb"); got != "fb" {
		t.Fatalf("got %q want fb", got)
	}
	if got := (&Config{PostgresImage: "pg:cfg"}).EffectivePostgresImage("fb"); got != "pg:cfg" {
		t.Fatalf("got %q want pg:cfg", got)
	}

	// EffectiveRedisImage env & spec fallbacks
	if got := (&Config{RedisImage: "r:cfg"}).EffectiveRedisImage("r:spec", "r:fb"); got != "r:spec" {
		t.Fatalf("got %q want r:spec", got)
	}
	if got := (&Config{RedisImage: "r:cfg"}).EffectiveRedisImage("", "r:fb"); got != "r:cfg" {
		t.Fatalf("got %q want r:cfg", got)
	}
	t.Setenv("KLADOS_REDIS_IMAGE", "r:env")
	if got := nilCfg.EffectiveRedisImage("", "r:fb"); got != "r:env" {
		t.Fatalf("got %q want r:env", got)
	}
	t.Setenv("KLADOS_REDIS_IMAGE", "")
	if got := nilCfg.EffectiveRedisImage("", "r:fb"); got != "r:fb" {
		t.Fatalf("got %q want r:fb", got)
	}

	// ParsePullSecrets
	if got := ParsePullSecrets(" a , , b "); len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" {
		t.Fatalf("unexpected ParsePullSecrets: %+v", got)
	}

	// ParseNodeSelector empty, trailing comma, invalid
	if m, err := ParseNodeSelector("   "); err != nil || m != nil {
		t.Fatalf("expected nil map for empty, got %v %v", m, err)
	}
	if m, err := ParseNodeSelector("a=1,,b=2"); err != nil || m["a"] != "1" || m["b"] != "2" {
		t.Fatalf("unexpected ParseNodeSelector: %v %v", m, err)
	}
	if _, err := ParseNodeSelector("badentry"); err == nil {
		t.Fatal("expected error for invalid nodeSelector")
	}
	if _, err := ParseNodeSelector("=val"); err == nil {
		t.Fatal("expected error for empty key in nodeSelector")
	}

	// ParseTolerationsJSON empty, valid, invalid
	if tols, err := ParseTolerationsJSON(""); err != nil || tols != nil {
		t.Fatalf("expected nil tolerations for empty, got %v %v", tols, err)
	}
	if _, err := ParseTolerationsJSON("{not-json"); err == nil {
		t.Fatal("expected error for invalid tolerations JSON")
	}
}
