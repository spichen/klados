//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/yaml"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/postgres"
)

func seedBaselineApp(t *testing.T, ns, name string) {
	t.Helper()
	ctx := context.Background()
	replicas := int32(2)

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-cfg", Namespace: ns},
		Data:       map[string]string{"LOG_LEVEL": "info", "FEATURE": "off"},
	}
	if err := k8sClient.Create(ctx, cm); err != nil {
		t.Fatalf("create baseline configmap: %v", err)
	}

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "app",
							Image: "ghcr.io/org/" + name + ":staging",
							Env: []corev1.EnvVar{
								{Name: "OLD_FLAG", Value: "true"},
							},
							EnvFrom: []corev1.EnvFromSource{
								{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: name + "-cfg"}}},
							},
						},
					},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, deploy); err != nil {
		t.Fatalf("create baseline deployment: %v", err)
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": name},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}},
		},
	}
	if err := k8sClient.Create(ctx, svc); err != nil {
		t.Fatalf("create baseline service: %v", err)
	}

	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-netpol", Namespace: ns},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		},
	}
	if err := k8sClient.Create(ctx, np); err != nil {
		t.Fatalf("create baseline networkpolicy: %v", err)
	}

	port80 := gatewayv1.PortNumber(80)
	pathPrefix := gatewayv1.PathMatchPathPrefix
	apiPath := "/api"
	route := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-route", Namespace: ns},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gateway"}},
			},
			Hostnames: []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{
						{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &apiPath}},
					},
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{
							BackendRef: gatewayv1.BackendRef{
								BackendObjectReference: gatewayv1.BackendObjectReference{
									Name: gatewayv1.ObjectName(name),
									Port: &port80,
								},
							},
						},
					},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, route); err != nil {
		t.Fatalf("create baseline httproute: %v", err)
	}
}

func TestIntegration_ValidatingAdmissionPolicy(t *testing.T) {
	ctx := context.Background()
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "policy", "validating-admission-policy.yaml"))
	if err != nil {
		t.Fatalf("read validating-admission-policy.yaml: %v", err)
	}

	var policy *admissionv1.ValidatingAdmissionPolicy
	var binding *admissionv1.ValidatingAdmissionPolicyBinding
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	for {
		var u unstructured.Unstructured
		if err := dec.Decode(&u); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode policy yaml: %v", err)
		}
		if len(u.Object) == 0 {
			continue
		}
		switch u.GetKind() {
		case "ValidatingAdmissionPolicy":
			var p admissionv1.ValidatingAdmissionPolicy
			if err := yaml.Unmarshal(raw, &p); err != nil {
				t.Fatalf("unmarshal policy: %v", err)
			}
			// Re-decode from unstructured to avoid multi-doc bleed
			b, _ := u.MarshalJSON()
			p = admissionv1.ValidatingAdmissionPolicy{}
			if err := yaml.Unmarshal(b, &p); err != nil {
				t.Fatalf("unmarshal policy json: %v", err)
			}
			policy = &p
		case "ValidatingAdmissionPolicyBinding":
			b, _ := u.MarshalJSON()
			var bnd admissionv1.ValidatingAdmissionPolicyBinding
			if err := yaml.Unmarshal(b, &bnd); err != nil {
				t.Fatalf("unmarshal binding json: %v", err)
			}
			binding = &bnd
		}
	}
	if policy == nil || binding == nil {
		t.Fatalf("expected both ValidatingAdmissionPolicy and ValidatingAdmissionPolicyBinding in manifest")
	}

	if err := k8sClient.Create(ctx, policy); err != nil {
		t.Fatalf("create ValidatingAdmissionPolicy: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), policy) })

	if err := k8sClient.Create(ctx, binding); err != nil {
		t.Fatalf("create ValidatingAdmissionPolicyBinding: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), binding) })

	ns := createTestNamespace(t, "admission")

	// Wait until the API server admission plugin picks up the policy and rejects a cross-namespace preview.
	eventually(t, 15*time.Second, func() error {
		bad := &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "cross-ns", Namespace: ns},
			Spec: previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace: "other-ns",
				TargetService: "api",
				Image:         "ghcr.io/org/api:pr-1",
			},
		}
		err := k8sClient.Create(ctx, bad)
		if err == nil {
			_ = k8sClient.Delete(ctx, bad)
			return fmt.Errorf("expected cross-namespace preview to be rejected by ValidatingAdmissionPolicy")
		}
		if !strings.Contains(err.Error(), "cross-namespace") {
			return fmt.Errorf("unexpected error (waiting for VAP): %v", err)
		}
		return nil
	})

	// Reject TTL > 168h
	badTTL := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-ttl", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr-1",
			TTL:           "200h",
		},
	}
	if err := k8sClient.Create(ctx, badTTL); err == nil || !strings.Contains(err.Error(), "168h") {
		t.Fatalf("expected TTL > 168h to be rejected by VAP, got err=%v", err)
	}

	// Reject missing services and targetService/image
	emptySpec := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "empty-spec", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
		},
	}
	if err := k8sClient.Create(ctx, emptySpec); err == nil || !strings.Contains(err.Error(), "spec.services") {
		t.Fatalf("expected empty services spec to be rejected by VAP, got err=%v", err)
	}

	// Reject a caller hook that asks for a ServiceAccount token
	tokenHook := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "token-hook", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr-1",
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{{Name: "down", Image: "img:1", TokenAudience: "api.example.svc"}},
			},
		},
	}
	if err := k8sClient.Create(ctx, tokenHook); err == nil || !strings.Contains(err.Error(), "tokenAudience") {
		t.Fatalf("expected caller hook tokenAudience to be rejected by VAP, got err=%v", err)
	}

	// Valid PreviewEnvironment is accepted, and the CRD schema keeps pvc.sharedName
	good := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "valid-vap", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr-1",
			TTL:           "12h",
			VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "data", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "files"},
			}},
			Services: []previewv1alpha1.ServiceOverride{{TargetService: "api", VolumeOverrides: []previewv1alpha1.VolumeOverride{{
				Name: "data", Mode: previewv1alpha1.VolumeOverrideEphemeralPVC, PVC: &previewv1alpha1.PVCVolumeOverride{SharedName: "files"},
			}}}},
		},
	}
	if err := k8sClient.Create(ctx, good); err != nil {
		t.Fatalf("expected valid PreviewEnvironment to pass VAP, got err=%v", err)
	}
	if good.Spec.VolumeOverrides[0].PVC.SharedName != "files" || good.Spec.Services[0].VolumeOverrides[0].PVC.SharedName != "files" {
		t.Fatalf("CRD schema dropped pvc.sharedName: %+v", good.Spec)
	}
	_ = k8sClient.Delete(ctx, good)
}

func TestIntegration_FullLifecycleAndWatchTriggers(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "lifecycle")
	seedBaselineApp(t, ns, "api")

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-101", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr-101",
			TTL:           "2h",
			EnvOverrides: []previewv1alpha1.EnvVarOverride{
				{Name: "PREVIEW_FLAG", Value: "enabled"},
				{Name: "OLD_FLAG", Remove: true},
			},
			ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
				{Name: "api-cfg", Data: map[string]string{"FEATURE": "on"}},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:         previewv1alpha1.RoutingModeBoth,
				HTTPRouteRef: "api-route",
				BaseDomain:   "staging.example.com",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled: &enabled,
				Mode:    previewv1alpha1.RedisModeEphemeral,
			},
		},
	}
	if err := k8sClient.Create(ctx, preview); err != nil {
		t.Fatalf("create PreviewEnvironment: %v", err)
	}

	// Step 1: Controller provisions ephemeral Redis first (with poddefaults) and waits until it is Ready.
	eventually(t, 15*time.Second, func() error {
		rd := &appsv1.Deployment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "redis-prev-pr-101"}, rd); err != nil {
			return err
		}
		if rd.Spec.Template.Spec.NodeSelector["workload"] != "preview" {
			return fmt.Errorf("expected poddefaults nodeSelector on ephemeral Redis, got %v", rd.Spec.Template.Spec.NodeSelector)
		}
		if len(rd.Spec.Template.Spec.ImagePullSecrets) != 2 {
			return fmt.Errorf("expected 2 imagePullSecrets from poddefaults, got %d", len(rd.Spec.Template.Spec.ImagePullSecrets))
		}
		if len(rd.Spec.Template.Spec.Tolerations) != 1 {
			return fmt.Errorf("expected 1 toleration from poddefaults, got %d", len(rd.Spec.Template.Spec.Tolerations))
		}
		return nil
	})
	markDeploymentReady(t, ns, "redis-prev-pr-101", 1)

	// Step 2: Once Redis is Ready, controller creates preview Deployment, Services, ConfigMap, NetworkPolicy, and HTTPRoutes.
	eventually(t, 15*time.Second, func() error {
		d := &appsv1.Deployment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-pr-101"}, d); err != nil {
			return err
		}
		if len(d.OwnerReferences) == 0 || d.OwnerReferences[0].Name != "pr-101" {
			return fmt.Errorf("preview deployment missing ownerReference")
		}
		// Verify header + subdomain HTTPRoutes created and baseline untouched
		hdrRoute := &gatewayv1.HTTPRoute{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route-hdr-pr-101"}, hdrRoute); err != nil {
			return err
		}
		subRoute := &gatewayv1.HTTPRoute{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route-api-sub-pr-101"}, subRoute); err != nil {
			return err
		}
		baseRoute := &gatewayv1.HTTPRoute{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route"}, baseRoute); err != nil {
			return err
		}
		if len(baseRoute.Spec.Rules) != 1 || string(baseRoute.Spec.Rules[0].BackendRefs[0].Name) != "api" {
			return fmt.Errorf("baseline HTTPRoute was unexpectedly mutated")
		}
		return nil
	})

	// Step 3: Mark preview app Deployment Ready -> controller transitions Phase=Ready!
	markDeploymentReady(t, ns, "api-pr-101", 1)

	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-101"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseReady {
			return fmt.Errorf("expected Ready, got %s", cur.Status.Phase)
		}
		if cur.Status.ObservedGeneration != cur.Generation {
			return fmt.Errorf("observedGeneration %d != generation %d", cur.Status.ObservedGeneration, cur.Generation)
		}
		if cur.Status.RedisService == "" {
			return fmt.Errorf("expected RedisService populated")
		}
		return nil
	})

	// Watch Test 1: Mutating baseline Deployment triggers mapBaselineWorkloadToPreviews and propagates env var!
	baseDeploy := &appsv1.Deployment{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api"}, baseDeploy); err != nil {
		t.Fatalf("get baseline deployment: %v", err)
	}
	baseDeploy.Spec.Template.Spec.Containers[0].Env = append(baseDeploy.Spec.Template.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "BASELINE_WATCH_PROPAGATED", Value: "yes"})
	if err := k8sClient.Update(ctx, baseDeploy); err != nil {
		t.Fatalf("update baseline deployment: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		d := &appsv1.Deployment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-pr-101"}, d); err != nil {
			return err
		}
		for _, ev := range d.Spec.Template.Spec.Containers[0].Env {
			if ev.Name == "BASELINE_WATCH_PROPAGATED" && ev.Value == "yes" {
				return nil
			}
		}
		return fmt.Errorf("baseline env change not yet propagated to preview deployment")
	})

	// Watch Test 2: Mutating baseline HTTPRoute triggers mapBaselineRouteToPreviews and updates preview HTTPRoute!
	baseRoute := &gatewayv1.HTTPRoute{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route"}, baseRoute); err != nil {
		t.Fatalf("get baseline httproute: %v", err)
	}
	v2Path := "/v2"
	pathPrefix := gatewayv1.PathMatchPathPrefix
	port80 := gatewayv1.PortNumber(80)
	baseRoute.Spec.Rules = append(baseRoute.Spec.Rules, gatewayv1.HTTPRouteRule{
		Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &v2Path}}},
		BackendRefs: []gatewayv1.HTTPBackendRef{{
			BackendRef: gatewayv1.BackendRef{
				BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Port: &port80},
			},
		}},
	})
	if err := k8sClient.Update(ctx, baseRoute); err != nil {
		t.Fatalf("update baseline httproute: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		hdrRoute := &gatewayv1.HTTPRoute{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route-hdr-pr-101"}, hdrRoute); err != nil {
			return err
		}
		if len(hdrRoute.Spec.Rules) != 2 {
			return fmt.Errorf("expected 2 rules on preview header HTTPRoute after baseline update, got %d", len(hdrRoute.Spec.Rules))
		}
		return nil
	})

	// Watch Test 3: Creating a failing preview Pod triggers mapPreviewPodToPreview and surfaces ImagePullBackOff!
	// First mark deployment not ready so inspectPreviewPodIssues runs.
	markDeploymentReady(t, ns, "api-pr-101", 0)
	badPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "api-pr-101-badpod",
			Namespace: ns,
			Labels: map[string]string{
				"klados.io/environment": "pr-101",
				"klados.io/service":     "api",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ghcr.io/org/api:bad-tag"}},
		},
	}
	if err := k8sClient.Create(ctx, badPod); err != nil {
		t.Fatalf("create bad preview pod: %v", err)
	}
	badPod.Status.Phase = corev1.PodPending
	badPod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name: "app",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  "ImagePullBackOff",
					Message: "Back-off pulling image ghcr.io/org/api:bad-tag",
				},
			},
		},
	}
	if err := k8sClient.Status().Update(ctx, badPod); err != nil {
		t.Fatalf("update bad preview pod status: %v", err)
	}

	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-101"}, cur); err != nil {
			return err
		}
		if len(cur.Status.Services) == 0 || !strings.Contains(cur.Status.Services[0].Message, "ImagePullBackOff") {
			return fmt.Errorf("expected ImagePullBackOff surfaced via pod watch, got services=%+v", cur.Status.Services)
		}
		return nil
	})

	// Finalizer teardown: deleting PreviewEnvironment cleans up owned resources and removes finalizer.
	if err := k8sClient.Delete(ctx, preview); err != nil {
		t.Fatalf("delete PreviewEnvironment: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-101"}, cur)
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("expected PreviewEnvironment to be deleted, err=%v", err)
		}
		// Ephemeral Redis deployment and preview HTTPRoutes should also be explicitly cleaned up
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-route-hdr-pr-101"}, &gatewayv1.HTTPRoute{}); !apierrors.IsNotFound(err) {
			return fmt.Errorf("expected preview HTTPRoute deleted, err=%v", err)
		}
		return nil
	})
}

func TestIntegration_ServiceProfilePolicyMergeAndDynamicWatch(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "policy-prof")
	seedBaselineApp(t, ns, "orders")

	// Create a ServiceProfile with container overrides, Redis config, Postgres config, and hooks.
	pgEnabled := true
	redisEnabled := true
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "orders-profile", Namespace: ns},
		Spec: previewv1alpha1.ServiceProfileSpec{
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "orders",
					HTTPRouteRef:  "orders-route",
					MeshRouting:   true,
					Containers: []previewv1alpha1.ContainerOverride{
						{
							Name: "app",
							EnvOverrides: []previewv1alpha1.EnvVarOverride{
								{Name: "FROM_PROFILE", Value: "true"},
							},
						},
					},
				},
			},
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:  &pgEnabled,
				Mode:     previewv1alpha1.PostgresModeEphemeralSchema,
				CopyMode: previewv1alpha1.PostgresCopyModeEmpty,
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &redisEnabled,
				Mode:       previewv1alpha1.RedisModeEphemeral,
				EnvVarName: "PROFILE_REDIS_URL",
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{Name: "seed", Image: "ghcr.io/org/seeder:v1", Command: []string{"echo", "ok"}},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, profile); err != nil {
		t.Fatalf("create ServiceProfile: %v", err)
	}

	// Create a restrictive KladosPolicy that initially rejects the preview image registry.
	policy := &previewv1alpha1.KladosPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "strict-policy", Namespace: ns},
		Spec: previewv1alpha1.KladosPolicySpec{
			AllowedImageRegistries:  []string{"ghcr.io/allowed-only/"},
			AllowedPostgresModes:    []previewv1alpha1.PostgresMode{previewv1alpha1.PostgresModeEphemeralSchema},
			MaxPreviewsPerNamespace: 5,
		},
	}
	if err := k8sClient.Create(ctx, policy); err != nil {
		t.Fatalf("create KladosPolicy: %v", err)
	}

	// Create PreviewEnvironment referencing the ServiceProfile with a caller override on Redis + ContainerOverrides.
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-policy", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "orders",
					Image:         "ghcr.io/org/orders:pr-2",
					ProfileRef:    "orders-profile",
					Containers: []previewv1alpha1.ContainerOverride{
						{
							Name: "app",
							EnvOverrides: []previewv1alpha1.EnvVarOverride{
								{Name: "FROM_CALLER", Value: "yes"},
							},
						},
					},
				},
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &redisEnabled,
				Mode:       previewv1alpha1.RedisModeEphemeral,
				EnvVarName: "CALLER_REDIS_URL",
			},
		},
	}
	if err := k8sClient.Create(ctx, preview); err != nil {
		t.Fatalf("create PreviewEnvironment: %v", err)
	}

	// Controller should fail the PreviewEnvironment due to policy image allowlist violation.
	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-policy"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseFailed {
			return fmt.Errorf("expected PhaseFailed from KladosPolicy, got %s", cur.Status.Phase)
		}
		return nil
	})

	// Update KladosPolicy to allow ghcr.io/org/ -> watch (mapNamespacePolicyOrProfileToPreviews) automatically re-reconciles!
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "strict-policy"}, policy); err != nil {
		t.Fatalf("get KladosPolicy: %v", err)
	}
	policy.Spec.AllowedImageRegistries = []string{"ghcr.io/org/"}
	if err := k8sClient.Update(ctx, policy); err != nil {
		t.Fatalf("update KladosPolicy: %v", err)
	}

	// Verify controller re-reconciles out of Failed, creates ephemeral PG & Redis from profile, and then runs the profile pre-provision hook job.
	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-policy"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase == previewv1alpha1.PhaseFailed {
			return fmt.Errorf("still Failed after policy update")
		}
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pg-ephem-pr-policy"}, &appsv1.Deployment{})
	})
	markDeploymentReady(t, ns, "pg-ephem-pr-policy", 1)

	initJob := &batchv1.Job{}
	eventually(t, 15*time.Second, func() error {
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "prev-pg-init-pr-policy"}, initJob)
	})
	initJob.Status.Succeeded = 1
	if err := k8sClient.Status().Update(ctx, initJob); err != nil {
		t.Fatalf("mark ephemeral pg init job succeeded: %v", err)
	}

	eventually(t, 15*time.Second, func() error {
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "redis-prev-pr-policy"}, &appsv1.Deployment{})
	})
	markDeploymentReady(t, ns, "redis-prev-pr-policy", 1)

	eventually(t, 15*time.Second, func() error {
		jobs := &batchv1.JobList{}
		if err := k8sClient.List(ctx, jobs); err != nil {
			return err
		}
		for _, j := range jobs.Items {
			if j.Namespace == ns && strings.Contains(j.Name, "pr-policy") && strings.Contains(j.Name, "seed") {
				return nil
			}
		}
		return fmt.Errorf("waiting for profile pre-provision hook job to be created")
	})

	_ = k8sClient.Delete(ctx, preview)
}

func TestIntegration_PostgresReflinkAndSnapshotOnRealAPIServer(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "pg-int")

	// Seed CNPG source Cluster + superuser/app secrets in real envtest API server.
	suSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "app-pg-superuser", Namespace: ns},
		Data:       map[string][]byte{"username": []byte("postgres"), "password": []byte("supersecret")},
	}
	if err := k8sClient.Create(ctx, suSecret); err != nil {
		t.Fatalf("create superuser secret: %v", err)
	}

	cnpgCluster := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata":   map[string]any{"name": "app-pg", "namespace": ns},
			"spec": map[string]any{
				"instances": int64(2),
				"imageName": "ghcr.io/cloudnative-pg/postgresql:18.1",
				"storage":   map[string]any{"size": "10Gi", "storageClass": "standard"},
				"walStorage": map[string]any{
					"size":         "2Gi",
					"storageClass": "standard",
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, cnpgCluster); err != nil {
		t.Fatalf("create CNPG cluster: %v", err)
	}
	cnpgCluster.Object["status"] = map[string]any{"currentPrimary": "app-pg-1"}
	if err := k8sClient.Status().Update(ctx, cnpgCluster); err != nil {
		t.Fatalf("update CNPG cluster status: %v", err)
	}

	// Create pre-existing ready VolumeSnapshots (data + wal) to exercise findLatestReadySnapshots and snapshot-clone teardown.
	snap1 := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":      "app-pg-data-snap-1",
				"namespace": ns,
				"labels": map[string]any{
					"cnpg.io/cluster":    "app-pg",
					"cnpg.io/backupName": "backup-1",
					"cnpg.io/pvcRole":    "PG_DATA",
				},
			},
			"spec": map[string]any{"source": map[string]any{"persistentVolumeClaimName": "app-pg-1"}},
		},
	}
	if err := k8sClient.Create(ctx, snap1); err != nil {
		t.Fatalf("create data VolumeSnapshot: %v", err)
	}
	snap1.Object["status"] = map[string]any{"readyToUse": true}
	if err := k8sClient.Status().Update(ctx, snap1); err != nil {
		t.Fatalf("update data VolumeSnapshot status: %v", err)
	}

	walSnap := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":      "app-pg-wal-snap-1",
				"namespace": ns,
				"labels": map[string]any{
					"cnpg.io/cluster":    "app-pg",
					"cnpg.io/backupName": "backup-1",
					"cnpg.io/pvcRole":    "PG_WAL",
				},
			},
			"spec": map[string]any{"source": map[string]any{"persistentVolumeClaimName": "app-pg-1-wal"}},
		},
	}
	if err := k8sClient.Create(ctx, walSnap); err != nil {
		t.Fatalf("create wal VolumeSnapshot: %v", err)
	}
	walSnap.Object["status"] = map[string]any{"readyToUse": true}
	if err := k8sClient.Status().Update(ctx, walSnap); err != nil {
		t.Fatalf("update wal VolumeSnapshot status: %v", err)
	}

	defaults := &poddefaults.Config{
		PostgresImage:    "postgres:18-alpine",
		ImagePullSecrets: poddefaults.ParsePullSecrets("regcred"),
		NodeSelector:     map[string]string{"pool": "db-jobs"},
	}
	if got := defaults.EffectivePostgresImage("fallback"); got != "postgres:18-alpine" {
		t.Fatalf("EffectivePostgresImage = %q", got)
	}
	if got := defaults.EffectiveRedisImage("", "redis:7-alpine"); got != "redis:7-alpine" {
		t.Fatalf("EffectiveRedisImage = %q", got)
	}

	pgOpts := postgres.Options{Scheme: testScheme, PodDefaults: defaults}

	// 1) Test snapshot-clone with AutoLatestSnapshot + full TeardownAll on real API server.
	enabled := true
	snapPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-snap-pr", Namespace: ns, UID: types.UID("11111111-1111-1111-1111-111111111111")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:            &enabled,
				Mode:               previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:         "app-pg",
				AutoLatestSnapshot: true,
			},
		},
	}
	results, err := postgres.ProvisionAll(ctx, k8sClient, snapPreview, pgOpts)
	if err != nil {
		t.Fatalf("snapshot ProvisionAll step 1: %v", err)
	}
	if len(results) != 1 || results[0].Ready {
		t.Fatalf("expected snapshot clone to wait for CNPG Cluster Ready, got %+v", results)
	}

	// Mark ephemeral CNPG Cluster as Ready and create its app secret.
	ephClusterName := "pg-prev-pg-snap-pr"
	ephCluster := &unstructured.Unstructured{}
	ephCluster.SetGroupVersionKind(schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "Cluster"})
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: ephClusterName}, ephCluster); err != nil {
		t.Fatalf("get ephemeral CNPG cluster: %v", err)
	}
	ephCluster.Object["status"] = map[string]any{"phase": "Cluster in healthy state"}
	if err := k8sClient.Status().Update(ctx, ephCluster); err != nil {
		t.Fatalf("update ephemeral CNPG cluster status: %v", err)
	}
	if err := k8sClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ephClusterName + "-app", Namespace: ns},
		Data:       map[string][]byte{"username": []byte("app"), "password": []byte("pass123")},
	}); err != nil {
		t.Fatalf("create ephemeral CNPG app secret: %v", err)
	}

	results, err = postgres.ProvisionAll(ctx, k8sClient, snapPreview, pgOpts)
	if err != nil || len(results) != 1 || !results[0].Ready {
		t.Fatalf("snapshot ProvisionAll step 2: results=%+v err=%v", results, err)
	}
	if done, err := postgres.TeardownAll(ctx, k8sClient, snapPreview); err != nil || !done {
		t.Fatalf("snapshot TeardownAll: done=%v err=%v", done, err)
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: ephClusterName}, ephCluster); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral CNPG cluster to be deleted on teardown, err=%v", err)
	}

	// 2) Test pg18-reflink job creation + completion + drop job teardown on real API server.
	refPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-ref-pr", Namespace: ns, UID: types.UID("22222222-2222-2222-2222-222222222222")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:          &enabled,
				Mode:             previewv1alpha1.PostgresModeReflink,
				ClusterRef:       "app-pg",
				TemplateDatabase: "staging",
			},
		},
	}
	results, err = postgres.ProvisionAll(ctx, k8sClient, refPreview, pgOpts)
	if err != nil {
		t.Fatalf("reflink ProvisionAll step 1: %v", err)
	}
	if len(results) != 1 || results[0].Ready {
		t.Fatalf("expected reflink to wait for SQL create Job completion, got %+v", results)
	}

	// Mark the create Job as succeeded.
	jobs := &batchv1.JobList{}
	if err := k8sClient.List(ctx, jobs); err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	var createJob *batchv1.Job
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if j.Namespace == ns && strings.Contains(j.Name, "pg-create-pg-ref-pr") {
			createJob = j
			break
		}
	}
	if createJob == nil {
		t.Fatalf("expected pg create job in namespace %s", ns)
	}
	if createJob.Spec.Template.Spec.NodeSelector["pool"] != "db-jobs" {
		t.Fatalf("expected poddefaults nodeSelector on SQL job, got %v", createJob.Spec.Template.Spec.NodeSelector)
	}
	createJob.Status.Succeeded = 1
	if err := k8sClient.Status().Update(ctx, createJob); err != nil {
		t.Fatalf("update create job status: %v", err)
	}

	results, err = postgres.ProvisionAll(ctx, k8sClient, refPreview, pgOpts)
	if err != nil || len(results) != 1 || !results[0].Ready {
		t.Fatalf("reflink ProvisionAll step 2: results=%+v err=%v", results, err)
	}
	if _, err := postgres.TeardownAll(ctx, k8sClient, refPreview); err != nil {
		t.Fatalf("reflink TeardownAll: %v", err)
	}
}
