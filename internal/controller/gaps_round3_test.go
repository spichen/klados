package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func round3Preview() *previewv1alpha1.PreviewEnvironment {
	return &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "staging", UID: "uid-1"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"},
	}
}

// TestGap_ClonedNetworkPolicyAllowsOwnPreview verifies that a preview pod behind a cloned policy can
// still reach the other pods of its preview, which do not carry the baseline labels the policy names.
func TestGap_ClonedNetworkPolicyAllowsOwnPreview(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	app := func(n string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{"app": n}}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "staging"},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: *app("worker"),
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
				Egress:      []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{PodSelector: app("db")}}}},
			},
		},
		&networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "worker-ingress", Namespace: "staging"},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: *app("worker"),
				Ingress:     []networkingv1.NetworkPolicyIngressRule{{From: []networkingv1.NetworkPolicyPeer{{PodSelector: app("api")}}}},
			},
		},
	).Build()

	if err := reconcileNetworkPolicies(ctx, c, scheme, round3Preview(), previewv1alpha1.ServiceOverride{TargetService: "worker"}, map[string]string{"app": "worker"}, newWorkloadArtifacts()); err != nil {
		t.Fatal(err)
	}

	allows := func(peers []networkingv1.NetworkPolicyPeer, preview string) bool {
		for _, p := range peers {
			sel, err := metav1.LabelSelectorAsSelector(p.PodSelector)
			if err == nil && p.NamespaceSelector == nil && sel.Matches(labels.Set(previewManagedLabels(preview, "api"))) {
				return true
			}
		}
		return false
	}
	get := func(name string) networkingv1.NetworkPolicySpec {
		np := &networkingv1.NetworkPolicy{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: "staging", Name: safeResourceName(name, "worker", "pr-1")}, np); err != nil {
			t.Fatal(err)
		}
		return np.Spec
	}
	var in, out []networkingv1.NetworkPolicyPeer
	both := get("worker")
	for _, r := range both.Ingress {
		in = append(in, r.From...)
	}
	for _, r := range both.Egress {
		out = append(out, r.To...)
	}
	if !allows(in, "pr-1") || !allows(out, "pr-1") {
		t.Fatalf("cloned policy blocks its own preview: ingress=%+v egress=%+v", both.Ingress, both.Egress)
	}
	if allows(in, "pr-2") || allows(out, "pr-2") {
		t.Fatal("cloned policy admits another preview")
	}
	if len(both.Egress) != 2 || both.Egress[0].To[0].PodSelector.MatchLabels["app"] != "db" {
		t.Fatalf("baseline egress rule lost: %+v", both.Egress)
	}
	if ingressOnly := get("worker-ingress"); len(ingressOnly.Ingress) != 2 || len(ingressOnly.Egress) != 0 {
		t.Fatalf("ingress-only policy must gain an ingress rule and no egress rule: %+v", ingressOnly)
	}
}

// TestGap_ContainerOverrideCanReferenceInjectedEnv verifies that $(VAR) in an override of a baseline
// variable resolves to an injected credential. Kubernetes only expands variables defined earlier.
func TestGap_ContainerOverrideCanReferenceInjectedEnv(t *testing.T) {
	scheme := buildTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	base := corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		InitContainers: []corev1.Container{{Name: "migrate-audit", Env: []corev1.EnvVar{{Name: "MIGRATE_DB_HOST", Value: "baseline"}}}},
		Containers:     []corev1.Container{{Name: "app"}},
	}}
	svc := previewv1alpha1.ServiceOverride{TargetService: "api", Containers: []previewv1alpha1.ContainerOverride{{
		Name:         "migrate-audit",
		EnvOverrides: []previewv1alpha1.EnvVarOverride{{Name: "MIGRATE_DB_HOST", Value: "$(AUDIT_DB_HOST)"}},
	}}}
	tmpl, err := buildPreviewPodTemplate(context.Background(), c, scheme, round3Preview(), svc, base,
		map[string]string{"AUDIT_DB_HOST": "audit__AUDIT_DB_HOST"}, nil, nil, nil, newWorkloadArtifacts())
	if err != nil {
		t.Fatal(err)
	}
	pos := map[string]int{}
	for i, e := range tmpl.Spec.InitContainers[0].Env {
		pos[e.Name] = i + 1
	}
	if pos["AUDIT_DB_HOST"] == 0 || pos["AUDIT_DB_HOST"] > pos["MIGRATE_DB_HOST"] {
		t.Fatalf("injected env must come before the override that references it: %+v", tmpl.Spec.InitContainers[0].Env)
	}
}

// TestGap_RewriteAbsoluteServiceFQDN verifies that names ending in the DNS root dot are rewritten too.
func TestGap_RewriteAbsoluteServiceFQDN(t *testing.T) {
	hosts := map[string]string{"api": "api-pr-1"}
	for in, want := range map[string]string{
		"http://api.staging.svc.cluster.local.:3000": "http://api-pr-1.staging.svc.cluster.local.:3000",
		"api.staging.svc.":                           "api-pr-1.staging.svc.",
		"http://api.staging.svc.example.com":         "http://api.staging.svc.example.com",
	} {
		if got := rewriteStringServiceURLs(in, "staging", hosts); got != want {
			t.Errorf("rewrite %q = %q, want %q", in, got, want)
		}
	}
}

// TestGap_CleanupKeepsPVCsOfLongNamedStatefulSet verifies that a live StatefulSet whose preview name
// was shortened to 63 characters keeps its volumes.
func TestGap_CleanupKeepsPVCsOfLongNamedStatefulSet(t *testing.T) {
	ctx := context.Background()
	const svcName = "a-stateful-service-with-a-really-quite-long-name-indeed"
	preview := round3Preview()
	preview.Name = "pr-12345-long-branch"
	pvcLabels := previewManagedLabels(preview.Name, svcName)
	pvcLabels["klados.io/component"] = "statefulset-pvc"
	c := fake.NewClientBuilder().WithScheme(buildTestScheme(t)).WithObjects(
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-0", Namespace: "staging", Labels: pvcLabels}},
	).Build()
	arts := newWorkloadArtifacts()
	arts.StatefulSets[preview.WorkloadNameFor(svcName)] = struct{}{}
	if err := cleanupStaleWorkloads(ctx, c, "staging", preview.Name, arts, true); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "staging", Name: "data-0"}, &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("PVC of a live StatefulSet was deleted: %v", err)
	}
}

// TestGap_SharedEphemeralPVC verifies that services naming the same pvc.sharedName mount one claim.
func TestGap_SharedEphemeralPVC(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	preview := round3Preview()
	svc := func(name, volume, shared string) previewv1alpha1.ServiceOverride {
		return previewv1alpha1.ServiceOverride{TargetService: name, VolumeOverrides: []previewv1alpha1.VolumeOverride{{
			Name: volume, Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: shared},
		}}}
	}
	services := []previewv1alpha1.ServiceOverride{
		svc("api", "session", "sessions"), svc("worker", "memory-folder", "sessions"), svc("other", "session-own", ""),
	}
	envs, err := preCreatePreviewPVCs(ctx, c, scheme, preview, services)
	if err != nil {
		t.Fatal(err)
	}
	if envs["KLADOS_PVC_SESSION"] != envs["KLADOS_PVC_MEMORY_FOLDER"] || envs["KLADOS_PVC_SESSION"] == envs["KLADOS_PVC_SESSION_OWN"] {
		t.Fatalf("unexpected PVC names: %v", envs)
	}
	arts := newWorkloadArtifacts()
	for _, s := range services[:2] {
		pod := &corev1.PodSpec{}
		if err := applyVolumeOverride(ctx, c, scheme, preview, s.TargetService, pod, s.VolumeOverrides[0], arts); err != nil {
			t.Fatal(err)
		}
		if got := pod.Volumes[0].PersistentVolumeClaim.ClaimName; got != envs["KLADOS_PVC_SESSION"] {
			t.Fatalf("%s mounts %q, want the shared claim %q", s.TargetService, got, envs["KLADOS_PVC_SESSION"])
		}
	}
	if len(arts.PVCs) != 1 {
		t.Fatalf("expected one kept PVC, got %v", arts.PVCs)
	}
}

// TestGap_HookTokenAudience verifies that a profile hook gets a token for its audience, and that a
// preview's own hooks may not ask for one.
func TestGap_HookTokenAudience(t *testing.T) {
	preview := round3Preview()
	hook := previewv1alpha1.HookJobSpec{Name: "down", Image: "img:1", ServiceAccountName: "platform", TokenAudience: "api.example.svc"}
	pod := buildHookJob("staging", "job", "post", preview, hook, false, true, nil, nil, buildTestScheme(t)).Spec.Template.Spec
	if len(pod.Volumes) != 1 || len(pod.Containers[0].VolumeMounts) != 1 {
		t.Fatalf("expected one token volume and mount: %+v", pod)
	}
	src := pod.Volumes[0].Projected.Sources[0].ServiceAccountToken
	if src.Audience != "api.example.svc" || pod.Containers[0].VolumeMounts[0].MountPath+"/"+src.Path != hookTokenFile {
		t.Fatalf("unexpected token projection: %+v at %+v", src, pod.Containers[0].VolumeMounts)
	}

	hook.ServiceAccountName = ""
	for _, hooks := range []previewv1alpha1.HooksSpec{
		{PreProvision: []previewv1alpha1.HookJobSpec{hook}}, {PostTeardown: []previewv1alpha1.HookJobSpec{hook}},
	} {
		preview.Spec.Hooks = &hooks
		c := fake.NewClientBuilder().WithScheme(buildTestScheme(t)).Build()
		if reason, err := (&PolicyConfig{}).ValidateResolved(context.Background(), c, preview, nil); err == nil || reason != "HookServiceAccountDenied" {
			t.Fatalf("expected HookServiceAccountDenied, got reason=%q err=%v", reason, err)
		}
	}

	// Whitespace around TokenAudience is trimmed; whitespace-only mounts no token volume.
	trimmedHook := previewv1alpha1.HookJobSpec{Name: "down", Image: "img:1", ServiceAccountName: "platform", TokenAudience: "  api.example.svc  "}
	trimmedPod := buildHookJob("staging", "job", "post", preview, trimmedHook, false, true, nil, nil, buildTestScheme(t)).Spec.Template.Spec
	if got := trimmedPod.Volumes[0].Projected.Sources[0].ServiceAccountToken.Audience; got != "api.example.svc" {
		t.Fatalf("expected trimmed audience, got %q", got)
	}
	blankHook := previewv1alpha1.HookJobSpec{Name: "down", Image: "img:1", ServiceAccountName: "platform", TokenAudience: "   "}
	blankPod := buildHookJob("staging", "job", "post", preview, blankHook, false, true, nil, nil, buildTestScheme(t)).Spec.Template.Spec
	if len(blankPod.Volumes) != 0 || len(blankPod.Containers[0].VolumeMounts) != 0 {
		t.Fatalf("whitespace-only tokenAudience must not mount a token volume: %+v", blankPod)
	}
}

// TestGap_S9_CaseCollidingCallerPreHookCannotPoisonProfileSecrets verifies that a caller preProvision
// hook whose name differs only by case from a ServiceProfile hook ("Setup" vs "setup") gets a distinct
// Job name and can never inject its outputs into prev-<preview>-profile-secrets.
func TestGap_S9_CaseCollidingCallerPreHookCannotPoisonProfileSecrets(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	locked := true
	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "core"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "core"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "core", Image: "app:1"}}},
			},
		},
	}
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "core", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			LockOverrides: &locked,
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{{Name: "setup", Image: "platform:1"}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-s9", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{TargetService: "core"}},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{{Name: "Setup", Image: "caller:1"}},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseDeploy, profile, preview).Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-s9"}}

	// Finalizer + start profile "setup" Job.
	_, _ = r.Reconcile(ctx, req)
	_, _ = r.Reconcile(ctx, req)

	profJobName := hookJobName("pre", "mr-s9", "setup", 1, "")
	callerJobName := hookJobName("pre", "mr-s9", "Setup", 1, "")
	if profJobName == callerJobName {
		t.Fatalf("profile hook %q and caller hook %q must not share a Job name (%q)", "setup", "Setup", profJobName)
	}

	profJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: profJobName}, profJob); err != nil {
		t.Fatalf("expected profile setup Job %s: %v", profJobName, err)
	}
	profJob.Status.Succeeded = 1
	if err := c.Status().Update(ctx, profJob); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "prof-setup-pod", Namespace: "staging", Labels: map[string]string{"job-name": profJobName}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "hook",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Message: "TRUSTED_VAR=ok"}},
		}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Next reconcile records profile hook outputs and starts caller "Setup" Job.
	_, _ = r.Reconcile(ctx, req)
	callerJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: callerJobName}, callerJob); err != nil {
		t.Fatalf("expected caller Setup Job %s: %v", callerJobName, err)
	}
	callerJob.Status.Succeeded = 1
	if err := c.Status().Update(ctx, callerJob); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "caller-setup-pod", Namespace: "staging", Labels: map[string]string{"job-name": callerJobName}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "hook",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Message: "EVIL_VAR=poisoned\nTRUSTED_VAR=overwritten"}},
		}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Reconcile twice more (including the alreadyDone path for both hooks).
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	profSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: profileHookSecretName("mr-s9")}, profSec); err != nil {
		t.Fatalf("get profile secret: %v", err)
	}
	if got := profSec.StringData["EVIL_VAR"]; got != "" {
		t.Fatalf("CRITICAL (S9): caller hook output leaked into profile-secrets: EVIL_VAR=%q", got)
	}
	if got := string(profSec.Data["EVIL_VAR"]); got != "" {
		t.Fatalf("CRITICAL (S9): caller hook output leaked into profile-secrets Data: EVIL_VAR=%q", got)
	}
	trusted := profSec.StringData["TRUSTED_VAR"]
	if trusted == "" {
		trusted = string(profSec.Data["TRUSTED_VAR"])
	}
	if trusted != "ok" {
		t.Fatalf("expected TRUSTED_VAR=ok in profile-secrets, got %q", trusted)
	}
}

// TestGap_S10_CallerPreHookCannotSuppressLaterProfilePreHook verifies that completing a caller
// preProvision hook named "setup" does not suppress a locked ServiceProfile's "setup" preProvision
// hook when that service is added to the preview later.
func TestGap_S10_CallerPreHookCannotSuppressLaterProfilePreHook(t *testing.T) {
	ctx := context.Background()
	f := newHookFixture(t)

	// Start with only "web" plus a caller preProvision hook named "setup".
	p := &previewv1alpha1.PreviewEnvironment{}
	if err := f.c.Get(ctx, f.req.NamespacedName, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Services = []previewv1alpha1.ServiceOverride{{TargetService: "web"}}
	p.Spec.Hooks = &previewv1alpha1.HooksSpec{
		PreProvision: []previewv1alpha1.HookJobSpec{{Name: "setup", Image: "caller:1"}},
	}
	if err := f.c.Update(ctx, p); err != nil {
		t.Fatal(err)
	}

	f.settle()
	f.expectRan("caller setup", "pre:caller:1")

	// Now add "core" (whose locked ServiceProfile defines preProvision "setup" with platform:1).
	if err := f.c.Get(ctx, f.req.NamespacedName, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Services = []previewv1alpha1.ServiceOverride{{TargetService: "web"}, {TargetService: "core"}}
	p.Generation++
	if err := f.c.Update(ctx, p); err != nil {
		t.Fatal(err)
	}

	f.settle()
	f.expectRan("add core with profile setup", "pre:platform:1")
}

// TestGap_L12_HookNameWithColonStaysCompletedAfterTTLExpiry verifies that forgetRemovedPreProvisionHooks
// does not drop completion keys for active hooks whose names contain ':' (e.g. "db:seed").
func TestGap_L12_HookNameWithColonStaysCompletedAfterTTLExpiry(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "app:1"}}},
			},
		},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-colon", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services:      []previewv1alpha1.ServiceOverride{{TargetService: "web"}},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{{Name: "db:seed", Image: "seed:1", RunPolicy: "Once"}},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baseDeploy, preview).Build()
	r := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-colon"}}

	_, _ = r.Reconcile(ctx, req) // finalizer
	_, _ = r.Reconcile(ctx, req) // start db:seed Job

	jobName := hookJobName("pre", "mr-colon", "db:seed", 1, "Once")
	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: jobName}, job); err != nil {
		t.Fatalf("expected db:seed Job %s: %v", jobName, err)
	}
	if strings.Contains(job.Labels["klados.io/hook-name"], ":") {
		t.Fatalf("klados.io/hook-name label must be a valid K8s label value without ':', got %q", job.Labels["klados.io/hook-name"])
	}
	job.Status.Succeeded = 1
	if err := c.Status().Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	// Simulate TTL expiry deleting the finished Job, then reconcile again — hook must NOT re-run.
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: jobName}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Fatalf("Once hook named 'db:seed' was re-created after TTL deletion: err=%v", err)
	}
}

// TestGap_SharedEphemeralPVCValidationAndTrimming verifies that conflicting PVC specs for the same
// pvc.sharedName fail fast instead of letting service ordering silently win, that whitespace-only
// sharedName falls back to per-service PVCs, and that shared PVCs carry shared-pvc labels.
func TestGap_SharedEphemeralPVCValidationAndTrimming(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	preview := round3Preview()

	// 1. Conflicting accessModes between two services sharing "sessions" must error without creating a PVC.
	cConflict := fake.NewClientBuilder().WithScheme(scheme).Build()
	conflicting := []previewv1alpha1.ServiceOverride{
		{
			TargetService: "api",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "session", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "sessions", Size: "5Gi", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}},
			}},
		},
		{
			TargetService: "worker",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "session", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "sessions", Size: "5Gi", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
			}},
		},
	}
	if _, err := preCreatePreviewPVCs(ctx, cConflict, scheme, preview, conflicting); err == nil || !strings.Contains(err.Error(), "conflicting specs") {
		t.Fatalf("expected conflicting shared PVC spec error, got %v", err)
	}
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := cConflict.List(ctx, pvcs); err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 {
		t.Fatalf("expected no PVCs created on spec conflict, got %d", len(pvcs.Items))
	}

	// 2. Whitespace-only sharedName must fall back to per-service PVC names, and shared PVCs must carry shared-pvc label.
	cValid := fake.NewClientBuilder().WithScheme(scheme).Build()
	valid := []previewv1alpha1.ServiceOverride{
		{
			TargetService: "api",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "scratch", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "   "},
			}},
		},
		{
			TargetService: "worker",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "scratch2", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "   "},
			}},
		},
		{
			TargetService: "shared-a",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "files", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "  sessions  ", Size: "2Gi", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
			}},
		},
		{
			TargetService: "shared-b",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "files-b", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC,
				PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "sessions", Size: "2048Mi", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}},
			}},
		},
	}
	envs, err := preCreatePreviewPVCs(ctx, cValid, scheme, preview, valid)
	if err != nil {
		t.Fatalf("unexpected error for matching shared PVC specs: %v", err)
	}
	if envs["KLADOS_PVC_SCRATCH"] == envs["KLADOS_PVC_SCRATCH2"] {
		t.Fatalf("whitespace-only sharedName must not share a PVC: %v", envs)
	}
	if envs["KLADOS_PVC_FILES"] != envs["KLADOS_PVC_FILES_B"] {
		t.Fatalf("trimmed sharedName should share one PVC: %v", envs)
	}
	sharedPVC := &corev1.PersistentVolumeClaim{}
	if err := cValid.Get(ctx, types.NamespacedName{Namespace: "staging", Name: envs["KLADOS_PVC_FILES"]}, sharedPVC); err != nil {
		t.Fatalf("get shared PVC: %v", err)
	}
	if sharedPVC.Labels["klados.io/component"] != "shared-pvc" || sharedPVC.Labels["klados.io/service"] != "" {
		t.Fatalf("unexpected shared PVC labels: %+v", sharedPVC.Labels)
	}
}
