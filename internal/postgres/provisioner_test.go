package postgres

import (
	"context"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

func TestSanitizeDBName(t *testing.T) {
	if got := SanitizeDBName("pr-42"); got != "prev_pr_42" {
		t.Fatalf("expected prev_pr_42, got %s", got)
	}
	if got := SanitizeDBName("Feature/Add-Auth!"); got != "prev_feature_add_auth" {
		t.Fatalf("expected prev_feature_add_auth, got %s", got)
	}
}

func TestReflinkProvisioner_Lifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-pg-superuser", Namespace: "staging"},
		Data: map[string][]byte{
			"username": []byte("postgres"),
			"password": []byte("secretpass"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:pr-42",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "staging-pg",
			},
		},
	}

	prov := &ReflinkProvisioner{}
	ctx := context.Background()

	// First call creates the reflink Job.
	res, err := prov.Provision(ctx, c, preview)
	if err != nil {
		t.Fatalf("provision step 1: %v", err)
	}
	if res.Ready || res.DatabaseName != "prev_pr_42" {
		t.Fatalf("expected pending result for prev_pr_42, got %+v", res)
	}

	// Mark Job succeeded.
	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-create-pr-42"}, job); err != nil {
		t.Fatalf("get create job: %v", err)
	}
	job.Status.Succeeded = 1
	if err := c.Status().Update(ctx, job); err != nil {
		t.Fatalf("update job status: %v", err)
	}

	// Second call reports Ready with connection URL.
	res, err = prov.Provision(ctx, c, preview)
	if err != nil {
		t.Fatalf("provision step 2: %v", err)
	}
	if !res.Ready || !strings.Contains(res.ConnectionURL, "staging-pg-rw.staging.svc:5432/prev_pr_42") {
		t.Fatalf("unexpected ready result: %+v", res)
	}

	// Teardown creates drop Job, then completes once Job succeeds.
	done, err := prov.Teardown(ctx, c, preview)
	if err != nil || done {
		t.Fatalf("expected teardown in-progress, done=%v err=%v", done, err)
	}
	dropJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-drop-pr-42"}, dropJob); err != nil {
		t.Fatalf("get drop job: %v", err)
	}
	dropJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, dropJob)

	done, err = prov.Teardown(ctx, c, preview)
	if err != nil || !done {
		t.Fatalf("expected teardown done, done=%v err=%v", done, err)
	}
}

func TestSnapshotProvisioner_Lifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-99", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:pr-99",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:           &enabled,
				Mode:              previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:        "staging-pg",
				SourceSnapshotRef: "nightly-snap",
			},
		},
	}

	prov := &SnapshotProvisioner{}
	ctx := context.Background()

	// Creates ephemeral CNPG Cluster referencing nightly-snap.
	res, err := prov.Provision(ctx, c, preview)
	if err != nil || res.Ready {
		t.Fatalf("expected pending cluster creation, res=%+v err=%v", res, err)
	}

	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-prev-pr-99"}, cluster); err != nil {
		t.Fatalf("get ephemeral CNPG cluster: %v", err)
	}

	_ = unstructured.SetNestedField(cluster.Object, "Cluster in healthy state", "status", "phase")
	_ = unstructured.SetNestedField(cluster.Object, int64(1), "status", "readyInstances")
	if err := c.Update(ctx, cluster); err != nil {
		t.Fatalf("update cluster status: %v", err)
	}

	res, err = prov.Provision(ctx, c, preview)
	if err != nil || !res.Ready {
		t.Fatalf("expected ready cluster, res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.ConnectionURL, "pg-prev-pr-99-rw.staging.svc:5432/staging") {
		t.Fatalf("unexpected snapshot connection URL: %s", res.ConnectionURL)
	}

	done, err := prov.Teardown(ctx, c, preview)
	if err != nil || !done {
		t.Fatalf("expected teardown done, done=%v err=%v", done, err)
	}
}

func makeTestSnapshot(name, cluster string, ready bool, creationTime string, managedByPreviewOp bool) *unstructured.Unstructured {
	labels := map[string]interface{}{
		"cnpg.io/cluster": cluster,
	}
	if managedByPreviewOp {
		labels["app.kubernetes.io/managed-by"] = "preview-op"
	}
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": "staging",
				"labels":    labels,
			},
			"status": map[string]interface{}{
				"readyToUse":   ready,
				"creationTime": creationTime,
			},
		},
	}
}

func TestSnapshotProvisioner_AutoLatestSnapshot(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	oldSnap := makeTestSnapshot("staging-pg-snap-01", "staging-pg", true, "2026-12-25T10:00:00Z", false)
	newestReady := makeTestSnapshot("staging-pg-snap-02", "staging-pg", true, "2026-12-25T12:00:00Z", false)
	unreadyNewer := makeTestSnapshot("staging-pg-snap-03", "staging-pg", false, "2026-12-25T13:00:00Z", false)
	otherCluster := makeTestSnapshot("other-pg-snap-04", "other-pg", true, "2026-12-25T14:00:00Z", false)
	previewOwned := makeTestSnapshot("snap-prev-other", "staging-pg", true, "2026-12-25T15:00:00Z", true)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(oldSnap, newestReady, unreadyNewer, otherCluster, previewOwned).
		Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-101", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:mr-101",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:            &enabled,
				Mode:               previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:         "staging-pg",
				AutoLatestSnapshot: true,
			},
		},
	}

	prov := &SnapshotProvisioner{}
	ctx := context.Background()

	res, err := prov.Provision(ctx, c, preview)
	if err != nil || res.Ready {
		t.Fatalf("expected pending cluster creation, res=%+v err=%v", res, err)
	}

	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-prev-mr-101"}, cluster); err != nil {
		t.Fatalf("get ephemeral CNPG cluster: %v", err)
	}
	chosenSnap, _, _ := unstructured.NestedString(cluster.Object, "spec", "bootstrap", "recovery", "volumeSnapshots", "storage", "name")
	if chosenSnap != "staging-pg-snap-02" {
		t.Fatalf("expected newest ready snapshot staging-pg-snap-02, got %q", chosenSnap)
	}

	// Teardown deletes the ephemeral CNPG cluster but preserves the shared CNPG snapshot.
	done, err := prov.Teardown(ctx, c, preview)
	if err != nil || !done {
		t.Fatalf("expected teardown done, done=%v err=%v", done, err)
	}
	checkSnap := &unstructured.Unstructured{}
	checkSnap.SetGroupVersionKind(volumeSnapshotGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "staging-pg-snap-02"}, checkSnap); err != nil {
		t.Fatalf("expected shared CNPG snapshot to be preserved after teardown, err=%v", err)
	}
}

func TestSnapshotProvisioner_AutoLatestSnapshot_WaitsWhenNoneReady(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	unready := makeTestSnapshot("staging-pg-snap-01", "staging-pg", false, "2026-12-25T12:00:00Z", false)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(unready).Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-102", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:mr-102",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:            &enabled,
				Mode:               previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:         "staging-pg",
				AutoLatestSnapshot: true,
			},
		},
	}

	prov := &SnapshotProvisioner{}
	res, err := prov.Provision(context.Background(), c, preview)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Ready || !strings.Contains(res.Message, "Waiting for a ready VolumeSnapshot") {
		t.Fatalf("expected waiting message, got %+v", res)
	}
}
