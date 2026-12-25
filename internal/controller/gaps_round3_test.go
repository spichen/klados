package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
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
}
