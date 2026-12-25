package redis

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestEphemeralRedis_LongNamesTemplateHashAndSecurityContext(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)

	longName := strings.Repeat("b", 58)
	if len(EphemeralName(longName)) > 63 {
		t.Fatalf("EphemeralName exceeded 63 chars: %d", len(EphemeralName(longName)))
	}
	if len(EphemeralAuthSecretName(longName)) > 63 {
		t.Fatalf("EphemeralAuthSecretName exceeded 63 chars: %d", len(EphemeralAuthSecretName(longName)))
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-rsec", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Redis:         &previewv1alpha1.RedisSpec{Mode: previewv1alpha1.RedisModeEphemeral},
		},
	}

	prov := NewEphemeralProvisioner()
	if _, err := prov.Provision(ctx, c, preview); err != nil {
		t.Fatalf("Provision(1): %v", err)
	}

	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: EphemeralName("pr-rsec")}, dep); err != nil {
		t.Fatalf("get redis deployment: %v", err)
	}
	if dep.Annotations[annotationTemplateHash] == "" {
		t.Fatal("expected template-hash annotation on ephemeral Redis Deployment")
	}
	if dep.Spec.Template.Spec.AutomountServiceAccountToken == nil || *dep.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Fatal("expected AutomountServiceAccountToken=false on ephemeral Redis pod")
	}
	if dep.Spec.Template.Spec.Containers[0].SecurityContext == nil || *dep.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation {
		t.Fatal("expected AllowPrivilegeEscalation=false on ephemeral Redis container")
	}

	// Mark Ready and verify second Provision does NOT bump ResourceVersion (no unnecessary Update churn).
	dep.Status.AvailableReplicas = 1
	_ = c.Status().Update(ctx, dep)
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: EphemeralName("pr-rsec")}, dep)
	rvBefore := dep.ResourceVersion

	res, err := prov.Provision(ctx, c, preview)
	if err != nil || !res.Ready {
		t.Fatalf("Provision(2): res=%+v err=%v", res, err)
	}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: EphemeralName("pr-rsec")}, dep)
	if dep.ResourceVersion != rvBefore {
		t.Fatalf("expected no Deployment Update when template hash unchanged (rv %s -> %s)", rvBefore, dep.ResourceVersion)
	}
}
