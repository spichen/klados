package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func boolP(v bool) *bool { return &v }

func TestHooks_OnUpdateFailuresOutputsAndCleanup(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	ns := "staging"

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-hk", Namespace: ns, Generation: 3, UID: types.UID("uid-hk")},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: ns, TargetService: "api", Image: "img:1"},
	}

	// Empty hooks -> done
	done, _, _, _, err := reconcileHooks(ctx, fake.NewClientBuilder().WithScheme(scheme).Build(), scheme, nil, preview, "pre", nil, false, nil, nil, nil)
	if err != nil || !done {
		t.Fatalf("empty hooks failed: %v %v", done, err)
	}

	// OnUpdate job name & completion key include generation
	jn := hookJobName("pre", "pr-hk", "migrate", 3, "OnUpdate")
	ck := hookCompletionKey("pre", "migrate", 3, "OnUpdate")
	if !strings.Contains(jn, "g3") || ck != "pre:migrate:g3" {
		t.Fatalf("unexpected OnUpdate names: job=%q key=%q", jn, ck)
	}

	// parseHookOutputs: JSON object + key=value + comments/blanks
	jsonOut := parseHookOutputs(`{"BUCKET":"s3://prev","TOKEN":"123"}`)
	if jsonOut["BUCKET"] != "s3://prev" || jsonOut["TOKEN"] != "123" {
		t.Fatalf("parseHookOutputs JSON = %v", jsonOut)
	}
	kvOut := parseHookOutputs("# comment\n\nKEY1=val1\nINVALIDLINE\nKEY2=a=b\n")
	if kvOut["KEY1"] != "val1" || kvOut["KEY2"] != "a=b" || len(kvOut) != 2 {
		t.Fatalf("parseHookOutputs KV = %v", kvOut)
	}

	// Failed hook with ContinueOnFailure=false returns error; ContinueOnFailure=true advances!
	hookLabels := previewEnvLabels("pr-hk")
	hookLabels["klados.io/component"] = "hook"
	failedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      hookJobName("pre", "pr-hk", "fail-hook", 3, "Once"),
			Namespace: ns,
			Labels:    hookLabels,
		},
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}},
		},
	}
	outSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: hookOutputSecretName("pr-hk"), Namespace: ns},
		Data:       map[string][]byte{"BIG_KEY": []byte("big-val")},
		StringData: map[string]string{"STR_KEY": "str-val"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(failedJob, outSec).Build()

	_, _, _, _, err = reconcileHooks(ctx, c, scheme, nil, preview, "pre",
		[]previewv1alpha1.HookJobSpec{{Name: "fail-hook", Image: "img:h", ContinueOnFailure: false}},
		false, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "failed") {
		t.Fatalf("expected failed hook error, got %v", err)
	}

	done, outputs, newly, _, err := reconcileHooks(ctx, c, scheme, nil, preview, "pre",
		[]previewv1alpha1.HookJobSpec{{Name: "fail-hook", Image: "img:h", ContinueOnFailure: true}},
		false, nil, nil, nil)
	if err != nil || !done || len(newly) != 1 || outputs.All["BIG_KEY"] != "big-val" || outputs.All["STR_KEY"] != "str-val" {
		t.Fatalf("ContinueOnFailure hook failed: done=%v newly=%v out=%v err=%v", done, newly, outputs, err)
	}

	if err := cleanupHookJobs(ctx, c, preview); err != nil {
		t.Fatalf("cleanupHookJobs: %v", err)
	}
	remainingJobs := &batchv1.JobList{}
	_ = c.List(ctx, remainingJobs)
	if len(remainingJobs.Items) != 0 {
		t.Fatalf("expected cleanupHookJobs to delete all hook jobs, found %d", len(remainingJobs.Items))
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: hookOutputSecretName("pr-hk")}, &corev1.Secret{}); err == nil {
		t.Fatal("expected cleanupHookJobs to delete hook outputs Secret")
	}
}

func TestPolicy_ProfileAndTTL_EdgeBranches(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	// TTL & IdleSleep error cases
	now := time.Now().UTC()
	if _, _, _, err := EvaluateTTL(&previewv1alpha1.PreviewEnvironment{Spec: previewv1alpha1.PreviewEnvironmentSpec{TTL: "bad"}}, now); err == nil {
		t.Fatal("expected invalid TTL error")
	}
	if _, _, _, err := EvaluateTTL(&previewv1alpha1.PreviewEnvironment{Spec: previewv1alpha1.PreviewEnvironmentSpec{TTL: "-1h"}}, now); err == nil {
		t.Fatal("expected negative TTL error")
	}
	if _, _, err := EvaluateIdleSleep(&previewv1alpha1.PreviewEnvironment{Spec: previewv1alpha1.PreviewEnvironmentSpec{IdleSleepAfter: "bad"}}, now); err == nil {
		t.Fatal("expected invalid IdleSleepAfter error")
	}
	if _, _, err := EvaluateIdleSleep(&previewv1alpha1.PreviewEnvironment{Spec: previewv1alpha1.PreviewEnvironmentSpec{IdleSleepAfter: "-5m"}}, now); err == nil {
		t.Fatal("expected negative IdleSleepAfter error")
	}

	// Policy helpers: ParseCSVList, isServiceAllowed, containsPGMode, Validate wrapper, ClusterPolicy
	if len(ParseCSVList(" a , , b ")) != 2 {
		t.Fatal("ParseCSVList failed")
	}
	if !(&PolicyConfig{AllowedServices: []string{"staging/api"}}).isServiceAllowed("staging", "api") {
		t.Fatal("ns-qualified allowlist failed")
	}
	if (&PolicyConfig{AllowedServices: []string{"other/api"}}).isServiceAllowed("staging", "api") {
		t.Fatal("allowlist should reject other ns")
	}
	if (&PolicyConfig{DeniedServices: []string{"iam"}}).isServiceAllowed("staging", "iam") {
		t.Fatal("global denylist failed")
	}
	if !containsPGMode([]previewv1alpha1.PostgresMode{previewv1alpha1.PostgresModeReflink}, previewv1alpha1.PostgresModeReflink) {
		t.Fatal("containsPGMode true failed")
	}
	if containsPGMode([]previewv1alpha1.PostgresMode{previewv1alpha1.PostgresModeReflink}, previewv1alpha1.PostgresModeShared) {
		t.Fatal("containsPGMode false failed")
	}

	cpol := &previewv1alpha1.KladosClusterPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-guard"},
		Spec: previewv1alpha1.KladosPolicySpec{
			AllowedImageRegistries: []string{"ghcr.io/org/"},
			AllowedPostgresModes:   []previewv1alpha1.PostgresMode{previewv1alpha1.PostgresModeReflink},
			DeniedServices:         []string{"staging/secret-svc"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cpol).Build()
	pc := &PolicyConfig{}
	// Validate wrapper checks denied service from ClusterPolicy
	pDenied := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "secret-svc", Image: "ghcr.io/org/s:1"},
	}
	if reason, err := pc.Validate(ctx, c, pDenied); err == nil || reason == "" {
		t.Fatalf("expected denied service error, got %q %v", reason, err)
	}
	// RequireImageAllowlist with empty registries
	pcReq := &PolicyConfig{RequireImageAllowlist: true}
	emptyClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	if _, err := pcReq.Validate(ctx, emptyClient, &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "ghcr.io/org/api:1"},
	}); err == nil {
		t.Fatal("expected RequireImageAllowlist error")
	}

	// Profile merges: mergeContainerOverrides, mergePostgresSpecs, mergeRedisSpecs
	r1 := &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}
	mergedCO := mergeContainerOverrides(
		[]previewv1alpha1.ContainerOverride{{Name: "app", Image: "img:1", EnvOverrides: []previewv1alpha1.EnvVarOverride{{Name: "A", Value: "1"}}}},
		[]previewv1alpha1.ContainerOverride{
			{Name: "app", Image: "img:2", EnvOverrides: []previewv1alpha1.EnvVarOverride{{Name: "B", Value: "2"}}, Resources: r1},
			{Name: "sidecar", Image: "sc:1"},
		},
	)
	if len(mergedCO) != 2 || mergedCO[0].Image != "img:2" || len(mergedCO[0].EnvOverrides) != 2 || mergedCO[0].Resources == nil {
		t.Fatalf("unexpected mergeContainerOverrides: %+v", mergedCO)
	}

	// mergePostgresSpecs: nil existing, disabled caller (unlocked), locked profile overriding caller mode=shared
	profPG := &previewv1alpha1.PostgresSpec{
		Enabled: boolP(true),
		Databases: []previewv1alpha1.PostgresDatabaseSpec{
			{Name: "main", Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg1"},
			{Name: "analytics", Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg2"},
		},
	}
	if got := mergePostgresSpecs(nil, profPG, []string{"api"}, true); got == nil || len(got.Databases) != 2 {
		t.Fatalf("mergePostgresSpecs nil existing: %+v", got)
	}
	disabledPG := &previewv1alpha1.PostgresSpec{Enabled: boolP(false)}
	if got := mergePostgresSpecs(disabledPG, profPG, []string{"api"}, false); got.IsEnabled() {
		t.Fatal("disabled caller postgres should stay disabled when unlocked")
	}
	callerPG := &previewv1alpha1.PostgresSpec{Enabled: boolP(true), Mode: previewv1alpha1.PostgresModeShared, ClusterRef: "pg1", TemplateDatabase: "main"}
	mergedPG := mergePostgresSpecs(callerPG, profPG, []string{"api"}, true)
	if len(mergedPG.Databases) != 2 {
		t.Fatalf("expected 2 deduplicated postgres databases (main@pg1 + analytics@pg2), got %+v", mergedPG.Databases)
	}
	if mergedPG.Databases[0].Mode != previewv1alpha1.PostgresModeReflink {
		t.Fatalf("locked profile must override caller mode=shared back to reflink, got %+v", mergedPG.Databases[0])
	}
	if mergedPG.Databases[1].Name != "analytics" || len(mergedPG.Databases[1].Services) != 1 || mergedPG.Databases[1].Services[0] != "api" {
		t.Fatalf("expected profile DB analytics to inherit services=[api], got %+v", mergedPG.Databases[1])
	}

	// mergeRedisSpecs: nil existing, disabled caller (unlocked), locked profile winning while preserving extra env vars
	profRedis := &previewv1alpha1.RedisSpec{Enabled: boolP(true), Mode: previewv1alpha1.RedisModeEphemeral, EnvVarName: "REDIS_URL", EnvVarNames: []string{"EXTRA_REDIS", "DUP_REDIS"}}
	if got := mergeRedisSpecs(nil, profRedis, true); got == nil || got.EnvVarName != "REDIS_URL" {
		t.Fatalf("mergeRedisSpecs nil existing: %+v", got)
	}
	if got := mergeRedisSpecs(&previewv1alpha1.RedisSpec{Enabled: boolP(false)}, profRedis, false); got.IsEnabled() {
		t.Fatal("disabled caller redis should stay disabled when unlocked")
	}
	mergedR := mergeRedisSpecs(&previewv1alpha1.RedisSpec{Enabled: boolP(true), Mode: previewv1alpha1.RedisModeLogicalDB, EnvVarName: "CALLER_REDIS"}, profRedis, true)
	if mergedR.Mode != previewv1alpha1.RedisModeEphemeral || len(mergedR.EnvVarNames) != 3 {
		t.Fatalf("locked profile redis must keep ephemeral mode and preserve caller env var, got mode=%s envs=%v", mergedR.Mode, mergedR.EnvVarNames)
	}
}

func TestRouting_HelpersSchemeTruncationAndCleanup(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	if got := safeRouteName(strings.Repeat("route", 60)); len(got) > 253 {
		t.Fatalf("safeRouteName len=%d > 253", len(got))
	}
	if effectiveProxyBaseDomain(&previewv1alpha1.PreviewEnvironment{}) != "" {
		t.Fatal("expected empty proxy base domain")
	}
	if effectiveProxyBaseDomain(&previewv1alpha1.PreviewEnvironment{Spec: previewv1alpha1.PreviewEnvironmentSpec{Routing: &previewv1alpha1.RoutingSpec{BaseDomain: "b.local"}}}) != "b.local" {
		t.Fatal("expected fallback to BaseDomain")
	}

	// deriveScheme: explicit scheme, Gateway HTTP, Gateway HTTPS, SectionName filter
	httpSec := gatewayv1.SectionName("web-http")
	gw := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "my-gw", Namespace: "gw-ns"},
		Spec: gatewayv1.GatewaySpec{
			Listeners: []gatewayv1.Listener{
				{Name: "web-http", Protocol: gatewayv1.HTTPProtocolType, Port: 80},
				{Name: "web-https", Protocol: gatewayv1.HTTPSProtocolType, Port: 443},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(gw).Build()
	gwNS := gatewayv1.Namespace("gw-ns")
	nonGWKind := gatewayv1.Kind("Service")
	baseRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "rt", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{
					{Kind: &nonGWKind, Name: "svc"},
					{Namespace: &gwNS, Name: "my-gw", SectionName: &httpSec},
				},
			},
		},
	}
	p := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}
	if got := deriveScheme(ctx, c, p, baseRoute); got != "http" {
		t.Fatalf("deriveScheme HTTP section = %q", got)
	}
	baseRoute.Spec.ParentRefs[1].SectionName = nil
	if got := deriveScheme(ctx, c, p, baseRoute); got != "https" {
		t.Fatalf("deriveScheme HTTPS = %q", got)
	}
	p.Spec.Routing = &previewv1alpha1.RoutingSpec{Scheme: "http"}
	if got := deriveScheme(ctx, c, p, nil); got != "http" {
		t.Fatalf("deriveScheme explicit = %q", got)
	}

	// upsertHeaderMatch replaces existing header match instead of duplicating
	exact := gatewayv1.HeaderMatchExact
	existing := []gatewayv1.HTTPHeaderMatch{{Type: &exact, Name: "x-preview-id", Value: "old"}}
	updated := upsertHeaderMatch(existing, gatewayv1.HTTPHeaderMatch{Type: &exact, Name: "x-preview-id", Value: "new"})
	if len(updated) != 1 || updated[0].Value != "new" {
		t.Fatalf("upsertHeaderMatch did not replace: %+v", updated)
	}
}

func TestWorkload_RolloutsPodIssuesVolumesAndURLRewriting(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	// Hash determinism + sensitivity, safeResourceName truncation, assertOwnedByPreview, cross-ns setOwnerRef
	h1 := computeTemplateHash(corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "a", Image: "img:1"}}}})
	h2 := computeTemplateHash(corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "a", Image: "img:1"}}}})
	h3 := computeTemplateHash(corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "a", Image: "img:2"}}}})
	if h1 == "" || h1 != h2 || h1 == h3 {
		t.Fatalf("computeTemplateHash not deterministic or not sensitive to changes: h1=%q h2=%q h3=%q", h1, h2, h3)
	}
	if got := safeResourceName(strings.Repeat("x", 80)); len(got) > 63 {
		t.Fatalf("safeResourceName len=%d", len(got))
	}
	if err := assertOwnedByPreview("Deployment", &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "d", Namespace: "s"}}, "p1"); err == nil {
		t.Fatal("expected ownership error")
	}
	if err := assertOwnedByPreview("Deployment", nil, "p1"); err != nil {
		t.Fatalf("nil object ownership error: %v", err)
	}
	crossPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns-a"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "ns-b"},
	}
	cmObj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm", Namespace: "ns-b"}}
	setOwnerRefIfSameNamespace(crossPreview, cmObj, scheme)
	if len(cmObj.OwnerReferences) != 0 {
		t.Fatal("expected no cross-ns ownerRef")
	}

	// isDeploymentRolloutComplete branches
	if isDeploymentRolloutComplete(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Status: appsv1.DeploymentStatus{ObservedGeneration: 1}}, 1) {
		t.Fatal("old gen should not be complete")
	}
	if isDeploymentRolloutComplete(&appsv1.Deployment{Status: appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 0}}, 1) {
		t.Fatal("updated < desired should not be complete")
	}
	if isDeploymentRolloutComplete(&appsv1.Deployment{Status: appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 1}}, 1) {
		t.Fatal("old replicas remaining should not be complete")
	}
	if isDeploymentRolloutComplete(&appsv1.Deployment{Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, UnavailableReplicas: 1}}, 1) {
		t.Fatal("unavailable > 0 should not be complete")
	}
	if !isDeploymentRolloutComplete(&appsv1.Deployment{Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}}, 1) {
		t.Fatal("healthy deployment should be complete")
	}

	// isStatefulSetRolloutComplete branches
	if isStatefulSetRolloutComplete(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Status: appsv1.StatefulSetStatus{ObservedGeneration: 1}}, 1) {
		t.Fatal("old sts gen")
	}
	if isStatefulSetRolloutComplete(&appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{UpdateRevision: "r2", CurrentRevision: "r1"}}, 1) {
		t.Fatal("revision mismatch")
	}
	if isStatefulSetRolloutComplete(&appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{Replicas: 1, UpdatedReplicas: 0}}, 1) {
		t.Fatal("sts updated < desired")
	}
	if !isStatefulSetRolloutComplete(&appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1}}, 1) {
		t.Fatal("healthy sts should be complete")
	}

	// inspectPreviewPodIssues: Unschedulable + OOMKilled
	unschedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-unsched", Namespace: "staging", Labels: previewSelectorLabels("pr1", "api")},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "insufficient cpu"}},
		},
	}
	oomPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-oom", Namespace: "staging", Labels: previewSelectorLabels("pr1", "web")},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:                 "web",
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled"}},
			}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(unschedPod, oomPod).Build()
	if msg := inspectPreviewPodIssues(ctx, c, "staging", "pr1", "api"); !strings.Contains(msg, "unschedulable") {
		t.Fatalf("expected unschedulable msg, got %q", msg)
	}
	if msg := inspectPreviewPodIssues(ctx, c, "staging", "pr1", "web"); !strings.Contains(msg, "OOMKilled") {
		t.Fatalf("expected OOMKilled msg, got %q", msg)
	}

	// mergeVolumeOverrides + mergeConfigMapOverrides
	mVol := mergeVolumeOverrides(
		[]previewv1alpha1.VolumeOverride{{Name: "v1", Mode: previewv1alpha1.VolumeOverrideEmptyDir}},
		[]previewv1alpha1.VolumeOverride{{Name: "v1", Mode: previewv1alpha1.VolumeOverrideSubPath}, {Name: "v2", Mode: previewv1alpha1.VolumeOverrideEmptyDir}},
	)
	if len(mVol) != 2 || mVol[0].Mode != previewv1alpha1.VolumeOverrideSubPath {
		t.Fatalf("unexpected mergeVolumeOverrides: %+v", mVol)
	}
	mCM := mergeConfigMapOverrides(
		[]previewv1alpha1.ConfigMapOverride{{Name: "cm1", Data: map[string]string{"a": "1", "b": "2"}}},
		[]previewv1alpha1.ConfigMapOverride{{Name: "cm1", Data: map[string]string{"b": "override", "c": "3"}}},
	)
	if len(mCM) != 1 || mCM[0].Data["a"] != "1" || mCM[0].Data["b"] != "override" || mCM[0].Data["c"] != "3" {
		t.Fatalf("unexpected mergeConfigMapOverrides: %+v", mCM)
	}

	// applyVolumeOverride: subPath, configMap, secret, replace + all error paths
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr1", Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}
	podSpec := &corev1.PodSpec{
		Volumes: []corev1.Volume{{Name: "shared"}},
		Containers: []corev1.Container{{
			Name: "app",
			VolumeMounts: []corev1.VolumeMount{
				{Name: "shared", MountPath: "/data", SubPath: "sub"},
			},
		}},
	}
	arts := newWorkloadArtifacts()
	if err := applyVolumeOverride(ctx, c, scheme, preview, "api", podSpec, previewv1alpha1.VolumeOverride{Name: "shared", Mode: previewv1alpha1.VolumeOverrideSubPath, SubPathPrefix: "previews"}, arts); err != nil {
		t.Fatalf("subPath override failed: %v", err)
	}
	if podSpec.Containers[0].VolumeMounts[0].SubPath != "previews/pr1/sub" {
		t.Fatalf("unexpected subPath: %q", podSpec.Containers[0].VolumeMounts[0].SubPath)
	}
	if err := applyVolumeOverride(ctx, c, scheme, preview, "api", podSpec, previewv1alpha1.VolumeOverride{Name: "cmv", Mode: previewv1alpha1.VolumeOverrideConfigMap, ConfigMapName: "my-cm"}, arts); err != nil {
		t.Fatalf("configMap override failed: %v", err)
	}
	if err := applyVolumeOverride(ctx, c, scheme, preview, "api", podSpec, previewv1alpha1.VolumeOverride{Name: "secv", Mode: previewv1alpha1.VolumeOverrideSecret, SecretName: "my-sec"}, arts); err != nil {
		t.Fatalf("secret override failed: %v", err)
	}
	if err := applyVolumeOverride(ctx, c, scheme, preview, "api", podSpec, previewv1alpha1.VolumeOverride{Name: "repv", Mode: previewv1alpha1.VolumeOverrideReplace, VolumeSource: &corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}}, arts); err != nil {
		t.Fatalf("replace override failed: %v", err)
	}
	volByName := map[string]corev1.Volume{}
	for _, v := range podSpec.Volumes {
		volByName[v.Name] = v
	}
	if volByName["cmv"].ConfigMap == nil || volByName["cmv"].ConfigMap.Name != "my-cm" {
		t.Fatalf("configMap volume not applied: %+v", volByName["cmv"])
	}
	if volByName["secv"].Secret == nil || volByName["secv"].Secret.SecretName != "my-sec" {
		t.Fatalf("secret volume not applied: %+v", volByName["secv"])
	}
	if volByName["repv"].EmptyDir == nil || volByName["repv"].EmptyDir.Medium != corev1.StorageMediumMemory {
		t.Fatalf("replace volume not applied: %+v", volByName["repv"])
	}
	for _, bad := range []previewv1alpha1.VolumeOverride{
		{Name: "x", Mode: previewv1alpha1.VolumeOverrideConfigMap},
		{Name: "x", Mode: previewv1alpha1.VolumeOverrideSecret},
		{Name: "x", Mode: previewv1alpha1.VolumeOverrideReplace},
		{Name: "x", Mode: "unknown"},
	} {
		if err := applyVolumeOverride(ctx, c, scheme, preview, "api", podSpec, bad, arts); err == nil {
			t.Fatalf("expected error for invalid volume override %+v", bad)
		}
	}

	// Env helpers & URL rewriting
	envs := []corev1.EnvVar{{Name: "URL", Value: "http://api.staging.svc:8080/v1"}}
	envs = prependEnvVar(envs, corev1.EnvVar{Name: "FIRST", Value: "1"})
	envs = upsertEnvVar(envs, corev1.EnvVar{Name: "FIRST", Value: "2"})
	envs = upsertEnvVar(envs, corev1.EnvVar{Name: "ADDED", Value: "3"})
	envs = rewriteEnvServiceURLs(envs, "staging", map[string]string{"api": "api-pr1"})
	if !strings.Contains(envs[1].Value, "api-pr1") {
		t.Fatalf("expected rewritten service URL, got %+v", envs)
	}
}

func TestReconciler_TTLExpiredAutoDeleteAndWatchMappers(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	expiredPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "expired-pr",
			Namespace:         "staging",
			CreationTimestamp: metav1.NewTime(time.Now().UTC().Add(-48 * time.Hour)),
			Finalizers:        []string{FinalizerName},
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api",
			Image:         "ghcr.io/org/api:1",
			TTL:           "1h",
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).WithObjects(expiredPreview).Build()
	rec := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}

	// Watch mappers: owned deployment & owned HTTPRoute
	ownedDeploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "api-expired-pr", Namespace: "staging", Labels: previewManagedLabels("expired-pr", "workload")}}
	if reqs := rec.mapBaselineWorkloadToPreviews(ctx, ownedDeploy); len(reqs) != 1 || reqs[0].Name != "expired-pr" {
		t.Fatalf("owned deploy mapper = %v", reqs)
	}
	ownedRoute := &gatewayv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Name: "rt-expired-pr", Namespace: "staging", Labels: previewManagedLabels("expired-pr", "routing")}}
	if reqs := rec.mapBaselineRouteToPreviews(ctx, ownedRoute); len(reqs) != 1 || reqs[0].Name != "expired-pr" {
		t.Fatalf("owned route mapper = %v", reqs)
	}
	if reqs := rec.mapPreviewPodToPreview(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}}); len(reqs) != 0 {
		t.Fatalf("unrelated pod mapper = %v", reqs)
	}

	// Reconcile 1 generates random header token; Reconcile 2 evaluates TTL and initiates deletion!
	for i := 0; i < 2; i++ {
		if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "expired-pr"}}); err != nil {
			t.Fatalf("Reconcile %d expired preview: %v", i, err)
		}
	}
	cur := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "expired-pr"}, cur)
	if cur.DeletionTimestamp.IsZero() {
		t.Fatal("expected expired preview to be marked for deletion")
	}
}
