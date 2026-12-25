package controller

import (
	"context"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestSecurity_S1_PrivilegeEscalationGuards(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	basePreview := func() *previewv1alpha1.PreviewEnvironment {
		return &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-sec", Namespace: "staging"},
			Spec: previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace: "staging",
				TargetService: "api",
				Image:         "ghcr.io/myorg/api:1",
			},
		}
	}

	// 1. Caller hook specifying serviceAccountName must be rejected unconditionally.
	pSA := basePreview()
	pSA.Spec.Hooks = &previewv1alpha1.HooksSpec{
		PreProvision: []previewv1alpha1.HookJobSpec{
			{Name: "escalate", Image: "ghcr.io/myorg/cli:1", ServiceAccountName: "klados"},
		},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, c, pSA, nil); err == nil || reason != "HookServiceAccountDenied" {
		t.Fatalf("expected HookServiceAccountDenied for caller hook SA, got reason=%q err=%v", reason, err)
	}

	// 2. Caller volumeOverride with hostPath must be rejected unconditionally.
	pHostPath := basePreview()
	pHostPath.Spec.VolumeOverrides = []previewv1alpha1.VolumeOverride{
		{
			Name: "root",
			Mode: previewv1alpha1.VolumeOverrideReplace,
			VolumeSource: &corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/"},
			},
		},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, c, pHostPath, nil); err == nil || reason != "UnsafeVolumeOverride" {
		t.Fatalf("expected UnsafeVolumeOverride for hostPath, got reason=%q err=%v", reason, err)
	}

	// 3. Protected operator / CNPG superuser secrets denied unconditionally.
	pSuper := basePreview()
	pSuper.Spec.Redis = &previewv1alpha1.RedisSpec{
		Mode:          previewv1alpha1.RedisModeLogicalDB,
		ServiceRef:    "staging-redis",
		AuthSecretRef: &corev1.LocalObjectReference{Name: "staging-pg-superuser"},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, c, pSuper, nil); err == nil || reason != "ProtectedSecretDenied" {
		t.Fatalf("expected ProtectedSecretDenied for superuser authSecretRef, got reason=%q err=%v", reason, err)
	}

	// 4. Dangerous redis.extraArgs rejected unconditionally.
	pRedisArgs := basePreview()
	pRedisArgs.Spec.Redis = &previewv1alpha1.RedisSpec{
		Mode:      previewv1alpha1.RedisModeEphemeral,
		ExtraArgs: []string{"--loadmodule", "/tmp/evil.so"},
	}
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, c, pRedisArgs, nil); err == nil || reason != "UnsafeRedisArgs" {
		t.Fatalf("expected UnsafeRedisArgs for --loadmodule, got reason=%q err=%v", reason, err)
	}

	// 5. BlockCallerSecretRefs denies arbitrary caller SecretKeyRef.
	pSecRef := basePreview()
	pSecRef.Spec.EnvOverrides = []previewv1alpha1.EnvVarOverride{
		{
			Name: "STOLEN",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "app-secrets"},
					Key:                  "api-key",
				},
			},
		},
	}
	strictPol := &PolicyConfig{BlockCallerSecretRefs: true}
	if reason, err := strictPol.ValidateResolved(ctx, c, pSecRef, nil); err == nil || reason != "CallerSecretRefDenied" {
		t.Fatalf("expected CallerSecretRefDenied, got reason=%q err=%v", reason, err)
	}
}

func TestSecurity_S2_ImageRegistryBoundaryMatching(t *testing.T) {
	pol := &PolicyConfig{
		AllowedImageRegistries: []string{"ghcr.io/myorg", "registry.corp.com"},
	}

	allowed := []string{
		"ghcr.io/myorg/api:v1.2.3",
		"ghcr.io/myorg/team/worker@sha256:abcdef",
		"ghcr.io/myorg:latest",
		"registry.corp.com/app:1",
	}
	for _, img := range allowed {
		if !pol.isImageAllowed(img) {
			t.Errorf("expected image %q to be allowed", img)
		}
	}

	denied := []string{
		"ghcr.io/myorg-evil/api:latest",
		"ghcr.io/myorg.attacker.com/api:latest",
		"registry.corp.com.attacker.io/app:1",
		"ghcr.io/myorg/../otherorg/api:1",
		"ghcr.io/myorg/api:1 --extra",
		"",
	}
	for _, img := range denied {
		if pol.isImageAllowed(img) {
			t.Errorf("SECURITY BUG: expected image %q to be DENIED", img)
		}
	}

	// Profile-resolved hook images must also be checked against AllowedImageRegistries.
	ctx := context.Background()
	scheme := buildTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-hook-img", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:1",
		},
	}
	resolved := &ResolvedPreview{
		Services: preview.EffectiveServices(),
		Hooks: &previewv1alpha1.HooksSpec{
			PreProvision: []previewv1alpha1.HookJobSpec{
				{Name: "evil-profile-hook", Image: "docker.io/evil/pwn:latest"},
			},
		},
	}
	if reason, err := pol.ValidateResolved(ctx, c, preview, resolved); err == nil || reason != "ImageNotAllowed" {
		t.Fatalf("expected ImageNotAllowed for profile hook image, got reason=%q err=%v", reason, err)
	}
}

func TestSecurity_S3_LockedServiceProfileCannotBeBypassed(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	locked := true
	authTrue := true
	npTrue := true
	authFalse := false
	npFalse := false

	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			LockOverrides: &locked,
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:             previewv1alpha1.PostgresModeEphemeralSchema,
				ClusterRef:       "staging-pg",
				TemplateDatabase: "core",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Mode:          previewv1alpha1.RedisModeEphemeral,
				Auth:          &authTrue,
				NetworkPolicy: &npTrue,
				EnvVarNames:   []string{"PURGE_REDIS_URL"},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{Name: "substrate-cleanup", Image: "ghcr.io/myorg/substrate:1", Command: []string{"cleanup"}},
				},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(profile).Build()

	// Caller attempts all 3 locked bypasses simultaneously.
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-bypass", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "core",
			Image:         "ghcr.io/myorg/core:1",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:             previewv1alpha1.PostgresModeShared,
				ClusterRef:       "staging-pg",
				TemplateDatabase: "core",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Mode:          previewv1alpha1.RedisModeLogicalDB,
				ServiceRef:    "staging-redis",
				Auth:          &authFalse,
				NetworkPolicy: &npFalse,
				EnvVarNames:   []string{"CALLER_REDIS_URL"},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{Name: "substrate-cleanup", Image: "ghcr.io/myorg/noop:1", Command: []string{"true"}},
				},
			},
		},
	}

	resolved, reason, err := resolvePreviewWithProfiles(ctx, c, preview)
	if err != nil {
		t.Fatalf("resolvePreviewWithProfiles: reason=%q err=%v", reason, err)
	}

	// 1. Postgres mode must remain ephemeral-schema, NOT downgraded to shared.
	dbs := resolved.Postgres.EffectiveDatabases()
	if len(dbs) != 1 || dbs[0].Mode != previewv1alpha1.PostgresModeEphemeralSchema {
		t.Fatalf("locked Postgres was downgraded by caller: %+v", dbs)
	}

	// 2. Redis mode/auth/networkPolicy must remain ephemeral + auth=true + networkPolicy=true, while preserving caller extra env.
	if resolved.Redis.EffectiveMode() != previewv1alpha1.RedisModeEphemeral || !resolved.Redis.EffectiveAuth() || !resolved.Redis.EffectiveNetworkPolicy() {
		t.Fatalf("locked Redis was downgraded by caller: %+v", resolved.Redis)
	}

	// 3. Profile postTeardown hook must NOT be shadowed by caller's same-named noop hook.
	if resolved.Hooks == nil || len(resolved.Hooks.PostTeardown) != 1 || resolved.Hooks.PostTeardown[0].Image != "ghcr.io/myorg/substrate:1" {
		t.Fatalf("locked postTeardown hook was shadowed by caller: %+v", resolved.Hooks)
	}
}

func TestSecurity_S4_S5_FailClosedAndCrossNamespacePolicy(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	// S4: IsForbidden on KladosClusterPolicy must fail CLOSED with PolicyError.
	forbidClient := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*previewv1alpha1.KladosClusterPolicyList); ok {
				return apierrors.NewForbidden(schema.GroupResource{Group: "klados.io", Resource: "kladosclusterpolicies"}, "", nil)
			}
			return cl.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*previewv1alpha1.ServiceProfile); ok {
				return apierrors.NewForbidden(schema.GroupResource{Group: "klados.io", Resource: "serviceprofiles"}, key.Name, nil)
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-fc", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/myorg/api:1",
		},
	}

	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, forbidClient, preview, nil); err == nil || reason != "PolicyError" {
		t.Fatalf("expected fail-closed PolicyError on Forbidden KladosClusterPolicy, got reason=%q err=%v", reason, err)
	}
	if _, reason, err := resolvePreviewWithProfiles(ctx, forbidClient, preview); err == nil || reason != "ProfileError" {
		t.Fatalf("expected fail-closed ProfileError on Forbidden ServiceProfile, got reason=%q err=%v", reason, err)
	}

	// S4: Invalid maxTtl ("7d") must fail CLOSED.
	badTTLPol := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-ttl", Namespace: "staging"},
		Spec:       previewv1alpha1.KladosPolicySpec{MaxTTL: "7d"},
	}
	cBadTTL := fake.NewClientBuilder().WithScheme(scheme).WithObjects(badTTLPol).Build()
	if reason, err := (&PolicyConfig{}).ValidateResolved(ctx, cBadTTL, preview, nil); err == nil || reason != "PolicyError" {
		t.Fatalf("expected PolicyError on invalid maxTtl, got reason=%q err=%v", reason, err)
	}

	// S5: Cross-namespace preview must enforce KladosPolicy in baseNamespace ("staging").
	stagingPol := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "protect-staging", Namespace: "staging"},
		Spec:       previewv1alpha1.KladosPolicySpec{DeniedServices: []string{"iam"}},
	}
	cCross := fake.NewClientBuilder().WithScheme(scheme).WithObjects(stagingPol).Build()
	crossPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-xns", Namespace: "dev-alice"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "iam",
			Image:         "ghcr.io/myorg/iam:1",
		},
	}
	if reason, err := (&PolicyConfig{AllowCrossNamespace: true}).ValidateResolved(ctx, cCross, crossPreview, nil); err == nil || reason != "ServiceNotAllowed" {
		t.Fatalf("expected baseNamespace KladosPolicy to deny cross-namespace preview, got reason=%q err=%v", reason, err)
	}
}

func TestBugFixes_B1_B4_B6_B7_B10_RoutingStatefulSetAndURLs(t *testing.T) {
	// B1: Envoy RE2 full-string match on W3C baggage regex.
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-bag", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Routing: &previewv1alpha1.RoutingSpec{
				UseBaggage:  true,
				BaggageKey:  "klados-preview",
				HeaderValue: "tok123",
			},
		},
	}
	hdrMatch, _ := buildPreviewHeaderMatch(preview)
	fullMatchRe := regexp.MustCompile("^" + hdrMatch.Value + "$")
	for _, valid := range []string{
		"klados-preview=tok123",
		"userId=alice, klados-preview=tok123, trace=1",
		"userId=alice,klados-preview=tok123;prop=1",
		"klados-preview=tok123 , region=us",
	} {
		if !fullMatchRe.MatchString(valid) {
			t.Errorf("full-string baggage regex %q failed to match %q", hdrMatch.Value, valid)
		}
	}
	for _, invalid := range []string{
		"klados-preview=tok1234",
		"other-klados-preview=tok123",
		"userId=alice,klados-preview=wrong",
	} {
		if fullMatchRe.MatchString(invalid) {
			t.Errorf("full-string baggage regex %q wrongly matched %q", hdrMatch.Value, invalid)
		}
	}

	// B7: Cross-namespace BackendRef must NOT be rewritten.
	foreignNS := gatewayv1.Namespace("shared-auth")
	sameNS := gatewayv1.Namespace("staging")
	rule := &gatewayv1.HTTPRouteRule{
		BackendRefs: []gatewayv1.HTTPBackendRef{
			{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Namespace: &foreignNS}}},
			{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Namespace: &sameNS}}},
		},
	}
	matched := rewriteRuleBackends(rule, "staging", map[string]string{"api": "api-pr-1"})
	if !matched {
		t.Fatal("expected same-namespace backend to match")
	}
	if string(rule.BackendRefs[0].Name) != "api" {
		t.Fatalf("cross-namespace BackendRef was wrongly rewritten to %q", rule.BackendRefs[0].Name)
	}
	if string(rule.BackendRefs[1].Name) != "api-pr-1" {
		t.Fatalf("same-namespace BackendRef was not rewritten: %q", rule.BackendRefs[1].Name)
	}

	// B7: Multi-port GAMMA mesh creates dedicated routes per unique port.
	ctx := context.Background()
	scheme := buildTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	multiPortSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{
				{Name: "http", Port: 8080, TargetPort: intstr.FromInt32(8080)},
				{Name: "grpc", Port: 9090, TargetPort: intstr.FromInt32(9090)},
			},
		},
	}
	svcOv := previewv1alpha1.ServiceOverride{TargetService: "api", Image: "img:1", MeshRouting: true}
	meshNames, err := reconcileMeshRoutes(ctx, c, scheme, preview, svcOv, multiPortSvc, hdrMatch)
	if err != nil || len(meshNames) != 2 {
		t.Fatalf("expected 2 GAMMA routes for 2-port Service, got %v err=%v", meshNames, err)
	}

	// B4: StatefulSet PVC retention policy uses WhenScaled=Retain (so idleSleepAfter preserves data).
	stsBase := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "staging"},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "img:base"}}},
			},
		},
	}
	_, err = reconcileStatefulSet(ctx, c, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "agent", Image: "img:1"}, stsBase, stsBase.Spec.Template, 1, newWorkloadArtifacts())
	if err != nil {
		t.Fatalf("reconcileStatefulSet: %v", err)
	}
	createdSts := &appsv1.StatefulSet{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: preview.WorkloadNameFor("agent")}, createdSts); err != nil {
		t.Fatalf("get created StatefulSet: %v", err)
	}
	if createdSts.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled != appsv1.RetainPersistentVolumeClaimRetentionPolicyType {
		t.Fatalf("expected StatefulSet WhenScaled=Retain, got %s", createdSts.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled)
	}

	// B6: Long names and underscores are sanitized and capped at 63 chars.
	longPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", 55), Namespace: "staging"},
	}
	if got := longPreview.WorkloadNameFor("very-long-service-name"); len(got) > 63 {
		t.Fatalf("WorkloadNameFor exceeded 63 chars: %d (%q)", len(got), got)
	}
	if got := longPreview.SecretName(); len(got) > 63 {
		t.Fatalf("SecretName exceeded 63 chars: %d (%q)", len(got), got)
	}
	if got := hookOutputSecretName(longPreview.Name); len(got) > 63 {
		t.Fatalf("hookOutputSecretName exceeded 63 chars: %d (%q)", len(got), got)
	}
	if got := safeResourceName("my_vol", "svc_1", "PR_1"); strings.Contains(got, "_") {
		t.Fatalf("safeResourceName left underscores: %q", got)
	}

	// B10: Adjacent service URLs separated by one space are both rewritten.
	rewritten := rewriteStringServiceURLs("api.staging.svc api.staging.svc", "staging", map[string]string{"api": "api-pr-1"})
	if rewritten != "api-pr-1.staging.svc api-pr-1.staging.svc" {
		t.Fatalf("adjacent service URL rewrite failed: got %q", rewritten)
	}

	// B10: NetworkPolicy peer rule with NamespaceSelector matching baseNamespace is cloned.
	baseNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "allow-api-to-db", Namespace: "staging"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{
					From: []networkingv1.NetworkPolicyPeer{
						{
							PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
							NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "staging"}},
						},
					},
				},
			},
		},
	}
	cNP := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseNP).Build()
	arts := newWorkloadArtifacts()
	if err := reconcileNetworkPolicies(ctx, cNP, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "api"}, map[string]string{"app": "api"}, arts); err != nil {
		t.Fatalf("reconcileNetworkPolicies: %v", err)
	}
	if len(arts.NetworkPolicies) != 1 {
		t.Fatalf("expected peer NetworkPolicy with matching NamespaceSelector to be cloned, got %d", len(arts.NetworkPolicies))
	}

	// S7: Hook Job applies hardened pod security context & disables SA token automount by default.
	hookJob := buildHookJob("staging", "prev-hook-pre-pr-bag-init", "pre", preview, previewv1alpha1.HookJobSpec{
		Name: "init", Image: "ghcr.io/myorg/cli:1",
	}, false, nil, nil, scheme)
	if hookJob.Spec.Template.Spec.AutomountServiceAccountToken == nil || *hookJob.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Fatalf("expected AutomountServiceAccountToken=false on default hook job")
	}
	if hookJob.Spec.Template.Spec.Containers[0].SecurityContext == nil ||
		hookJob.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation == nil ||
		*hookJob.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("expected AllowPrivilegeEscalation=false on hook job container")
	}
}
