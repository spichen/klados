package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

func TestSanitizeDBName_HashOnTruncation(t *testing.T) {
	if got := SanitizeDBName("pr-42"); got != "prev_pr_42" {
		t.Fatalf("expected prev_pr_42, got %s", got)
	}
	if got := SanitizeDBName("Feature/Add-Auth!"); got != "prev_feature_add_auth" {
		t.Fatalf("expected prev_feature_add_auth, got %s", got)
	}
	// Two long preview names with identical first 60 chars must NOT collide (P12).
	a := SanitizeDBName(strings.Repeat("a", 65) + "-one")
	b := SanitizeDBName(strings.Repeat("a", 65) + "-two")
	if len(a) > 63 || len(b) > 63 {
		t.Fatalf("expected <= 63 chars, got len(a)=%d len(b)=%d", len(a), len(b))
	}
	if a == b {
		t.Fatalf("expected distinct hashed names for long previews, both got %s", a)
	}
}

func TestReflinkProvisioner_LeastPrivilegeRoleAndLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-pg-superuser", Namespace: "staging"},
		Data: map[string][]byte{
			"username": []byte("postgres"),
			"password": []byte("supersecret"),
		},
	}
	srcCluster := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata": map[string]interface{}{
				"name":      "staging-pg",
				"namespace": "staging",
			},
			"spec": map[string]interface{}{
				"postgresql": map[string]interface{}{
					"parameters": map[string]interface{}{
						"file_copy_method": "clone",
					},
				},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret, srcCluster).Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "staging", UID: "uid-pg-42"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "app:pr-42",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "staging-pg",
				SplitEnv: &previewv1alpha1.PostgresSplitEnvSpec{
					HostEnv:     "DB_HOST",
					PortEnv:     "DB_PORT",
					UserEnv:     "DB_USER",
					PasswordEnv: "DB_PASSWORD",
					DatabaseEnv: "DB_NAME",
				},
			},
		},
	}

	opts := Options{
		Scheme: scheme,
		PodDefaults: &poddefaults.Config{
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "pull-secret"}},
			PostgresImage:    "registry.internal/postgres:18",
		},
	}
	ctx := context.Background()

	// Step 1: creates reflink Job and per-preview least-privilege role secret (P4, P10, P11, M9).
	results, err := ProvisionAll(ctx, c, preview, opts)
	if err != nil {
		t.Fatalf("provision step 1: %v", err)
	}
	if len(results) != 1 || results[0].Ready || results[0].DatabaseName != "prev_pr_42" || results[0].CopyMethod != "clone" {
		t.Fatalf("unexpected step 1 result: %+v", results)
	}

	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-create-pr-42"}, job); err != nil {
		t.Fatalf("get create job: %v", err)
	}
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("expected RestartPolicyNever on SQL job (P10), got %s", job.Spec.Template.Spec.RestartPolicy)
	}
	if job.Spec.Template.Spec.Containers[0].Image != "registry.internal/postgres:18" {
		t.Fatalf("expected PodDefaults PostgresImage applied (M9), got %s", job.Spec.Template.Spec.Containers[0].Image)
	}
	sqlCmd := job.Spec.Template.Spec.Containers[0].Command[2]
	if !strings.Contains(sqlCmd, "NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT") || !strings.Contains(sqlCmd, "pg_stat_activity") {
		t.Fatalf("expected least-privilege role creation (P4) and active connection check (P3) in SQL script")
	}

	// Mark Job succeeded.
	job.Status.Succeeded = 1
	if err := c.Status().Update(ctx, job); err != nil {
		t.Fatalf("update job status: %v", err)
	}

	// Step 2: Ready with least-privilege role credentials (NEVER superuser) and split env vars (P2, P4).
	results, err = ProvisionAll(ctx, c, preview, opts)
	if err != nil {
		t.Fatalf("provision step 2: %v", err)
	}
	res := results[0]
	if !res.Ready {
		t.Fatalf("expected ready result, got %+v", res)
	}
	if strings.Contains(res.ConnectionURL, "supersecret") || strings.Contains(res.ConnectionURL, "postgres:") {
		t.Fatalf("CRITICAL (P4): preview connection URL must NOT contain superuser credentials, got %s", res.ConnectionURL)
	}
	if !strings.Contains(res.ConnectionURL, "prev_role_pr_42:") {
		t.Fatalf("expected dedicated preview role in URL, got %s", res.ConnectionURL)
	}
	if res.EnvVars["DB_HOST"] != "staging-pg-rw.staging.svc" || res.EnvVars["DB_PORT"] != "5432" ||
		res.EnvVars["DB_USER"] != "prev_role_pr_42" || res.EnvVars["DB_NAME"] != "prev_pr_42" || res.EnvVars["DB_PASSWORD"] == "" {
		t.Fatalf("expected split env vars populated (P2), got %+v", res.EnvVars)
	}

	// Verify JobFailed condition detection (P10) even when Status.Failed < BackoffLimit.
	failedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "prev-pg-create-fail-test", Namespace: "staging"},
		Status: batchv1.JobStatus{
			Failed: 1,
			Conditions: []batchv1.JobCondition{
				{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "BackoffLimitExceeded"},
			},
		},
	}
	if !isJobFailed(failedJob) {
		t.Fatalf("expected isJobFailed to detect JobFailed condition (P10)")
	}

	// Teardown drops both database and role.
	done, err := TeardownAll(ctx, c, preview)
	if err != nil || done {
		t.Fatalf("expected teardown in-progress, done=%v err=%v", done, err)
	}
	dropJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-drop-pr-42"}, dropJob); err != nil {
		t.Fatalf("get drop job: %v", err)
	}
	dropCmd := dropJob.Spec.Template.Spec.Containers[0].Command[2]
	if !strings.Contains(dropCmd, `DROP ROLE IF EXISTS :"role_name"`) || !strings.Contains(dropCmd, "<<'EOSQL'") {
		t.Fatalf("expected parameterized stdin DROP ROLE script (P13/S8), got: %s", dropCmd)
	}
	foundRoleEnv := false
	for _, e := range dropJob.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KLADOS_ROLE_NAME" && e.Value == "prev_role_pr_42" {
			foundRoleEnv = true
		}
	}
	if !foundRoleEnv {
		t.Fatalf("expected KLADOS_ROLE_NAME=prev_role_pr_42 env var on drop job, got: %+v", dropJob.Spec.Template.Spec.Containers[0].Env)
	}
	dropJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, dropJob)

	done, err = TeardownAll(ctx, c, preview)
	if err != nil || !done {
		t.Fatalf("expected teardown done, done=%v err=%v", done, err)
	}
}

func TestMultiDatabaseMultiClusterProvisioning(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-55", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode: previewv1alpha1.PostgresModeReflink,
				Databases: []previewv1alpha1.PostgresDatabaseSpec{
					{Name: "core", ClusterRef: "main-pg", TemplateDatabase: "core_tpl", Services: []string{"core"}},
					{Name: "analytics", ClusterRef: "analytics-pg", TemplateDatabase: "analytics_tpl", Services: []string{"insights"}},
				},
			},
		},
	}

	ctx := context.Background()
	res1, err := ProvisionAll(ctx, c, preview, Options{})
	if err != nil || len(res1) != 2 {
		t.Fatalf("expected 2 DB results, got %+v err=%v", res1, err)
	}

	for _, jobName := range []string{"prev-pg-create-mr-55-core", "prev-pg-create-mr-55-analytics"} {
		job := &batchv1.Job{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: jobName}, job); err != nil {
			t.Fatalf("expected job %s created: %v", jobName, err)
		}
		job.Status.Succeeded = 1
		_ = c.Status().Update(ctx, job)
	}

	res2, err := ProvisionAll(ctx, c, preview, Options{})
	if err != nil || !res2[0].Ready || !res2[1].Ready {
		t.Fatalf("expected both DBs ready, got %+v err=%v", res2, err)
	}
	if !strings.Contains(res2[0].ConnectionURL, "main-pg-rw.staging.svc:5432/prev_mr_55_core") ||
		!strings.Contains(res2[1].ConnectionURL, "analytics-pg-rw.staging.svc:5432/prev_mr_55_analytics") {
		t.Fatalf("unexpected multi-cluster URLs: %+v", res2)
	}
}

func TestSnapshotProvisioner_DerivesSourceClusterSpecAndWALVolume(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	// Source CNPG Cluster with 100Gi storage, separate walStorage, custom image, storageClass, primary=staging-pg-2, and Barman backup (P5, P6, P7, P8).
	sourceCluster := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata":   map[string]interface{}{"name": "staging-pg", "namespace": "staging"},
			"spec": map[string]interface{}{
				"instances": int64(3),
				"imageName": "ghcr.io/org/postgres:17.2-pgvector",
				"storage": map[string]interface{}{
					"size":         "100Gi",
					"storageClass": "gp3-encrypted",
				},
				"walStorage": map[string]interface{}{
					"size":         "20Gi",
					"storageClass": "gp3-wal",
				},
				"backup": map[string]interface{}{
					"barmanObjectStore": map[string]interface{}{"destinationPath": "s3://prod-backups"},
				},
				"nodeSelector": map[string]interface{}{"role": "db"},
			},
			"status": map[string]interface{}{
				"currentPrimary": "staging-pg-2",
			},
		},
	}

	appSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-pg-app", Namespace: "staging"},
		Data:       map[string][]byte{"username": []byte("appuser"), "password": []byte("apppass")},
	}
	superSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "staging-pg-superuser", Namespace: "staging"},
		Data:       map[string][]byte{"username": []byte("postgres"), "password": []byte("superpass")},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sourceCluster, appSecret, superSecret).Build()

	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-99", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef: "staging-pg",
			},
		},
	}

	prov := &SnapshotProvisioner{}
	ctx := context.Background()

	// Step 1: creates live data AND WAL VolumeSnapshots from status.currentPrimary (staging-pg-2, NOT staging-pg-1) (P7, P8).
	res, err := prov.Provision(ctx, c, preview)
	if err != nil || res.Ready {
		t.Fatalf("expected pending snapshot creation, res=%+v err=%v", res, err)
	}

	dataSnap := &unstructured.Unstructured{}
	dataSnap.SetGroupVersionKind(volumeSnapshotGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "snap-prev-pr-99"}, dataSnap); err != nil {
		t.Fatalf("get data snapshot: %v", err)
	}
	srcPVC, _, _ := unstructured.NestedString(dataSnap.Object, "spec", "source", "persistentVolumeClaimName")
	if srcPVC != "staging-pg-2" {
		t.Fatalf("expected live snapshot of currentPrimary staging-pg-2 (P8), got %q", srcPVC)
	}

	walSnap := &unstructured.Unstructured{}
	walSnap.SetGroupVersionKind(volumeSnapshotGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "snap-prev-wal-pr-99"}, walSnap); err != nil {
		t.Fatalf("get WAL snapshot (P7): %v", err)
	}
	walPVC, _, _ := unstructured.NestedString(walSnap.Object, "spec", "source", "persistentVolumeClaimName")
	if walPVC != "staging-pg-2-wal" {
		t.Fatalf("expected WAL snapshot of staging-pg-2-wal, got %q", walPVC)
	}

	// Mark both snapshots readyToUse.
	_ = unstructured.SetNestedField(dataSnap.Object, true, "status", "readyToUse")
	_ = c.Update(ctx, dataSnap)
	_ = unstructured.SetNestedField(walSnap.Object, true, "status", "readyToUse")
	_ = c.Update(ctx, walSnap)

	// Step 2: creates ephemeral CNPG Cluster copying size=100Gi, walStorage, imageName, nodeSelector, and stripping backup (P5, P6, P7).
	res, err = prov.Provision(ctx, c, preview)
	if err != nil || res.Ready {
		t.Fatalf("expected pending cluster bootstrap, res=%+v err=%v", res, err)
	}

	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-prev-pr-99"}, cluster); err != nil {
		t.Fatalf("get ephemeral CNPG cluster: %v", err)
	}
	size, _, _ := unstructured.NestedString(cluster.Object, "spec", "storage", "size")
	img, _, _ := unstructured.NestedString(cluster.Object, "spec", "imageName")
	walRef, _, _ := unstructured.NestedString(cluster.Object, "spec", "bootstrap", "recovery", "volumeSnapshots", "walStorage", "name")
	_, hasBackup, _ := unstructured.NestedMap(cluster.Object, "spec", "backup")

	if size != "100Gi" {
		t.Fatalf("expected 100Gi copied from source cluster (P5), got %q", size)
	}
	if img != "ghcr.io/org/postgres:17.2-pgvector" {
		t.Fatalf("expected imageName copied from source cluster (P6), got %q", img)
	}
	if walRef != "snap-prev-wal-pr-99" {
		t.Fatalf("expected walStorage snapshot wired in recovery (P7), got %q", walRef)
	}
	if hasBackup {
		t.Fatalf("expected staging backup config stripped from preview cluster")
	}

	// Mark cluster healthy and verify app credentials preferred over superuser (P4).
	_ = unstructured.SetNestedField(cluster.Object, "Cluster in healthy state", "status", "phase")
	_ = unstructured.SetNestedField(cluster.Object, int64(1), "status", "readyInstances")
	_ = c.Update(ctx, cluster)

	res, err = prov.Provision(ctx, c, preview)
	if err != nil || !res.Ready {
		t.Fatalf("expected ready cluster, res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.ConnectionURL, "appuser:apppass@pg-prev-pr-99-rw.staging.svc:5432/staging") {
		t.Fatalf("expected app credentials rather than superuser (P4), got %s", res.ConnectionURL)
	}
}

func TestSnapshotProvisioner_AutoLatestSnapshot_TimesOutWhenNoneReady(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mr-102",
			Namespace:         "staging",
			CreationTimestamp: metav1.NewTime(t0),
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:             &enabled,
				Mode:                previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:          "staging-pg",
				AutoLatestSnapshot:  true,
				SnapshotWaitTimeout: "2m",
			},
		},
	}

	// Within 2m: waits gracefully.
	res, err := ProvisionAll(context.Background(), c, preview, Options{Now: func() time.Time { return t0.Add(30 * time.Second) }})
	if err != nil || res[0].Ready {
		t.Fatalf("expected waiting within timeout, res=%+v err=%v", res, err)
	}

	// Past 2m: fails with clear actionable error mentioning Barman (P9).
	_, err = ProvisionAll(context.Background(), c, preview, Options{Now: func() time.Time { return t0.Add(3 * time.Minute) }})
	if err == nil || !strings.Contains(err.Error(), "Barman") {
		t.Fatalf("expected timeout error mentioning Barman (P9), got %v", err)
	}
}
