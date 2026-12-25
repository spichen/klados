package postgres

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

func TestPostgresTeardown_PropagatesPodDefaultsAndSecurityContext(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-td", Namespace: "staging", UID: types.UID("uid-1")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "main-pg",
			},
		},
	}
	opts := Options{
		Scheme: scheme,
		PodDefaults: &poddefaults.Config{
			PostgresImage:    "mirror.local/postgres:18-alpine",
			NodeSelector:     map[string]string{"pool": "ci"},
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
			Tolerations:      []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "ci"}},
		},
	}

	done, err := TeardownAllWithOptions(ctx, c, preview, opts)
	if err != nil || done {
		t.Fatalf("expected drop job created (done=false), got done=%v err=%v", done, err)
	}

	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-drop-pr-td"}, job); err != nil {
		t.Fatalf("get drop job: %v", err)
	}
	podSpec := job.Spec.Template.Spec
	if podSpec.Containers[0].Image != "mirror.local/postgres:18-alpine" {
		t.Fatalf("expected custom postgres image on drop job, got %q", podSpec.Containers[0].Image)
	}
	if podSpec.NodeSelector["pool"] != "ci" || len(podSpec.ImagePullSecrets) != 1 || len(podSpec.Tolerations) != 1 {
		t.Fatalf("expected PodDefaults propagated to drop job, got ns=%v pull=%v tols=%v", podSpec.NodeSelector, podSpec.ImagePullSecrets, podSpec.Tolerations)
	}
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatalf("expected AutomountServiceAccountToken=false on drop job")
	}
	if podSpec.Containers[0].SecurityContext == nil || *podSpec.Containers[0].SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("expected hardened SecurityContext on drop job")
	}
}

func TestEphemeralPostgres_RestartReInitsOnceWithoutInfiniteLoop(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)

	restartedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-ephem-pr-loop-pod",
			Namespace: "staging",
			UID:       types.UID("pod-uid-1"),
			Labels:    ephemeralPGSelectorLabels("pr-loop"),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{Name: "postgres", RestartCount: 1}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}, &batchv1.Job{}).WithObjects(restartedPod).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-loop", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:     previewv1alpha1.PostgresModeEphemeralSchema,
				CopyMode: previewv1alpha1.PostgresCopyModeEmpty,
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{Mode: previewv1alpha1.PostgresModeEphemeralSchema, Database: "staging", Ready: true},
			},
		},
	}

	// First call creates the ephemeral Postgres Deployment.
	if _, err := ProvisionAll(ctx, c, preview, Options{}); err != nil {
		t.Fatalf("ProvisionAll(1): %v", err)
	}
	dep := &appsv1.Deployment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-pr-loop"}, dep)
	dep.Status.AvailableReplicas = 1
	_ = c.Status().Update(ctx, dep)

	// Reconcile sees RestartCount=1 with no recorded pod key -> creates init Job.
	res, err := ProvisionAll(ctx, c, preview, Options{})
	if err != nil || res[0].Ready {
		t.Fatalf("expected re-init Job after restart, got res=%+v err=%v", res, err)
	}

	// Mark init Job succeeded -> records pod key "pod-uid-1:1" on Deployment.
	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-pr-loop"}, job); err != nil {
		t.Fatalf("get init job: %v", err)
	}
	job.Status.Succeeded = 1
	_ = c.Status().Update(ctx, job)
	res, err = ProvisionAll(ctx, c, preview, Options{})
	if err != nil || !res[0].Ready {
		t.Fatalf("expected Ready after init Job succeeded, got res=%+v err=%v", res, err)
	}

	// Simulate TTL GC deleting the finished init Job while RestartCount is STILL 1.
	_ = c.Delete(ctx, job)
	res, err = ProvisionAll(ctx, c, preview, Options{})
	if err != nil || !res[0].Ready {
		t.Fatalf("BUG: expected Ready without infinite re-init loop after TTL GC, got res=%+v err=%v", res, err)
	}
	jobs := &batchv1.JobList{}
	_ = c.List(ctx, jobs)
	if len(jobs.Items) != 0 {
		t.Fatalf("expected 0 init jobs recreated after pod key recorded, got %d", len(jobs.Items))
	}
}
