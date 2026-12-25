package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func pgTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = appsv1.AddToScheme(s)
	_ = batchv1.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	_ = networkingv1.AddToScheme(s)
	_ = previewv1alpha1.AddToScheme(s)
	return s
}

func TestSharedProvisionerAndHelpers(t *testing.T) {
	ctx := context.Background()
	scheme := pgTestScheme()

	// Test resolveCredentialsOrder: user key fallback, no-secret default
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "pg-app", Namespace: "staging"},
			Data:       map[string][]byte{"user": []byte("appuser"), "password": []byte("pw123")},
		},
	).Build()

	u, pw, sn, err := resolveAppCredentials(ctx, c, "staging", "pg")
	if err != nil || u != "appuser" || pw != "pw123" || sn != "pg-app" {
		t.Fatalf("resolveAppCredentials = %q %q %q %v", u, pw, sn, err)
	}
	u, pw, sn, err = resolveAdminCredentials(ctx, c, "staging", "missing-cluster")
	if err != nil || u != "postgres" || pw != "" || sn != "" {
		t.Fatalf("resolveAdminCredentials missing = %q %q %q %v", u, pw, sn, err)
	}

	// SharedProvisioner Provision, Teardown, ProvisionDatabase, TeardownDatabase via NewProvisioner
	prov := NewProvisioner(previewv1alpha1.PostgresModeShared)
	enabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-sh", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.PostgresModeShared,
				ClusterRef: "pg",
				SplitEnv: &previewv1alpha1.PostgresSplitEnvSpec{
					HostEnv: "H", PortEnv: "P", UserEnv: "U", PasswordEnv: "W", DatabaseEnv: "D",
				},
			},
		},
	}
	res, err := prov.Provision(ctx, c, preview)
	if err != nil || !res.Ready || res.EnvVars["H"] == "" || res.EnvVars["W"] != "pw123" {
		t.Fatalf("SharedProvisioner.Provision = %+v err=%v", res, err)
	}
	if done, err := prov.Teardown(ctx, c, preview); err != nil || !done {
		t.Fatalf("SharedProvisioner.Teardown = %v %v", done, err)
	}
	// Provisioners with nil Postgres spec return error
	noPG := &previewv1alpha1.PreviewEnvironment{ObjectMeta: metav1.ObjectMeta{Name: "none", Namespace: "staging"}}
	if _, err := prov.Provision(ctx, c, noPG); err == nil {
		t.Fatalf("expected error for SharedProvisioner nil postgres")
	}
	if _, err := (&ReflinkProvisioner{}).Provision(ctx, c, noPG); err == nil {
		t.Fatalf("expected error for ReflinkProvisioner nil postgres")
	}
	if _, err := (&EphemeralSchemaProvisioner{}).Provision(ctx, c, noPG); err == nil {
		t.Fatalf("expected error for EphemeralSchemaProvisioner nil postgres")
	}
	if _, err := (&SnapshotProvisioner{}).Provision(ctx, c, noPG); err == nil {
		t.Fatalf("expected error for SnapshotProvisioner nil postgres")
	}
	if done, err := (&ReflinkProvisioner{}).Teardown(ctx, c, noPG); err != nil || !done {
		t.Fatalf("ReflinkProvisioner.Teardown nil postgres: %v %v", done, err)
	}
	if done, err := (&EphemeralSchemaProvisioner{}).Teardown(ctx, c, noPG); err != nil || !done {
		t.Fatalf("EphemeralSchemaProvisioner.Teardown nil postgres: %v %v", done, err)
	}
	if done, err := (&SnapshotProvisioner{}).Teardown(ctx, c, noPG); err != nil || !done {
		t.Fatalf("SnapshotProvisioner.Teardown nil postgres: %v %v", done, err)
	}
	if results, err := ProvisionAll(ctx, c, noPG, Options{}); err != nil || len(results) != 0 {
		t.Fatalf("ProvisionAll nil postgres: %v %v", results, err)
	}
	if done, err := TeardownAll(ctx, c, noPG); err != nil || !done {
		t.Fatalf("TeardownAll nil postgres: %v %v", done, err)
	}

	// Helper edge cases
	if got := sanitizeIdentifier("prev", "!!!"); got != "prev_default" {
		t.Fatalf("sanitizeIdentifier empty = %q", got)
	}
	if got := safeKubeName(strings.Repeat("a", 80)); len(got) > 63 {
		t.Fatalf("safeKubeName exceeded 63: len=%d", len(got))
	}
	if got := buildPostgresURL("u", "", "host", 5432, "db"); got != "postgresql://u@host:5432/db" {
		t.Fatalf("buildPostgresURL no pass = %q", got)
	}
	if got := buildPostgresURL("", "", "host", 5432, "db"); got != "postgresql://host:5432/db" {
		t.Fatalf("buildPostgresURL no auth = %q", got)
	}
	if got := (Options{}).now(); got.IsZero() {
		t.Fatal("Options.now() zero")
	}
	if !*boolPtr(true) {
		t.Fatal("boolPtr failed")
	}

	// inferStatusMode fallback branches
	if inferStatusMode(previewv1alpha1.PostgresDatabaseStatus{CopyMethod: "shared"}) != previewv1alpha1.PostgresModeShared {
		t.Fatal("infer shared failed")
	}
	if inferStatusMode(previewv1alpha1.PostgresDatabaseStatus{CopyMethod: "snapshot-clone"}) != previewv1alpha1.PostgresModeSnapshotClone {
		t.Fatal("infer snapshot failed")
	}
	if inferStatusMode(previewv1alpha1.PostgresDatabaseStatus{CopyMethod: "ephemeral-schema"}) != previewv1alpha1.PostgresModeEphemeralSchema {
		t.Fatal("infer ephemeral failed")
	}
	if inferStatusMode(previewv1alpha1.PostgresDatabaseStatus{CopyMethod: "copy"}) != previewv1alpha1.PostgresModeReflink {
		t.Fatal("infer reflink failed")
	}
	if got := ExpectedDatabaseName("pr1", previewv1alpha1.PostgresDatabaseSpec{Name: "orders", Mode: previewv1alpha1.PostgresModeEphemeralSchema}, true); got != "orders" {
		t.Fatalf("ExpectedDatabaseName multi ephemeral = %q", got)
	}
	if got := ExpectedDatabaseName("pr1", previewv1alpha1.PostgresDatabaseSpec{Mode: previewv1alpha1.PostgresModeShared, TemplateDatabase: "prod"}, false); got != "prod" {
		t.Fatalf("ExpectedDatabaseName shared = %q", got)
	}
}

func TestReflinkEphemeralSnapshot_WrapperAndEdgePaths(t *testing.T) {
	ctx := context.Background()
	scheme := pgTestScheme()
	enabled := true

	// 1) ReflinkProvisioner Provision/Teardown wrappers + isJobFailed + roleSecret collision
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "pg-superuser", Namespace: "staging"},
			Data:       map[string][]byte{"username": []byte("postgres"), "password": []byte("adminpw")},
		},
	).Build()

	refPrev := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "ref1", Namespace: "staging", UID: types.UID("u1")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres:      &previewv1alpha1.PostgresSpec{Enabled: &enabled, Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg"},
		},
	}
	rp := &ReflinkProvisioner{}
	if _, err := rp.Provision(ctx, c, refPrev); err != nil {
		t.Fatalf("ReflinkProvisioner.Provision: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: createJobName("ref1", "db", false)}, &batchv1.Job{}); err != nil {
		t.Fatalf("expected reflink create Job to be created: %v", err)
	}
	if _, err := rp.Teardown(ctx, c, refPrev); err != nil {
		t.Fatalf("ReflinkProvisioner.Teardown: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: dropJobName("ref1", "db", false)}, &batchv1.Job{}); err != nil {
		t.Fatalf("expected reflink drop Job to be created: %v", err)
	}
	// Mark drop job failed to exercise isJobFailed
	failedJob := &batchv1.Job{
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "boom"}},
		},
	}
	if !isJobFailed(failedJob) {
		t.Fatal("expected isJobFailed=true")
	}
	if isJobFailed(&batchv1.Job{}) {
		t.Fatal("expected isJobFailed=false")
	}
	if djn := dropJobName("p1", "main", true); !strings.Contains(djn, "main") || len(djn) > 63 {
		t.Fatalf("unexpected multi-DB dropJobName: %q", djn)
	}
	if (&ReflinkProvisioner{Image: "pg:custom"}).postgresImage(nil) != "pg:custom" {
		t.Fatal("postgresImage custom failed")
	}

	// 2) EphemeralSchemaProvisioner Provision/Teardown wrappers, ephemeralServerRestarted, deleteIfOwned, TeardownStaleDatabases
	ephPrev := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "eph1", Namespace: "staging", UID: types.UID("u2")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres:      &previewv1alpha1.PostgresSpec{Enabled: &enabled, Mode: previewv1alpha1.PostgresModeEphemeralSchema, CopyMode: previewv1alpha1.PostgresCopyModeEmpty},
		},
	}
	ep := &EphemeralSchemaProvisioner{}
	if _, err := ep.Provision(ctx, c, ephPrev); err != nil {
		t.Fatalf("EphemeralSchemaProvisioner.Provision: %v", err)
	}
	// Test ephemeralServerRestarted true & false
	if ephemeralServerRestarted(ctx, c, "staging", "eph1") {
		t.Fatal("expected restarted=false when no pods")
	}
	_ = c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "eph-pod", Namespace: "staging", Labels: ephemeralPGSelectorLabels("eph1")},
		Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{RestartCount: 1}}},
	})
	if !ephemeralServerRestarted(ctx, c, "staging", "eph1") {
		t.Fatal("expected restarted=true when pod has RestartCount > 0")
	}
	// Test deleteIfOwned refuses to delete unowned object
	unownedSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "unowned-svc", Namespace: "staging"}}
	_ = c.Create(ctx, unownedSvc)
	if err := deleteIfOwned(ctx, c, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "unowned-svc", Namespace: "staging"}}, "Service", "eph1"); err != nil {
		t.Fatalf("deleteIfOwned unowned err: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "unowned-svc"}, &corev1.Service{}); err != nil {
		t.Fatalf("unowned service should NOT have been deleted: %v", err)
	}
	// Test TeardownStaleDatabases for ephemeral (with & without remaining ephemeral), snapshot, and shared
	prevStatuses := []previewv1alpha1.PostgresDatabaseStatus{
		{Name: "old-ep", Mode: previewv1alpha1.PostgresModeEphemeralSchema, Database: "olddb"},
		{Name: "old-snap", Mode: previewv1alpha1.PostgresModeSnapshotClone, ClusterRef: "pg", Database: "snapdb"},
		{Name: "old-sh", Mode: previewv1alpha1.PostgresModeShared, ClusterRef: "pg", Database: "shdb"},
	}
	if _, err := TeardownStaleDatabases(ctx, c, ephPrev, prevStatuses, []previewv1alpha1.PostgresDatabaseSpec{
		{Name: "keep-ep", Mode: previewv1alpha1.PostgresModeEphemeralSchema},
	}); err != nil {
		t.Fatalf("TeardownStaleDatabases (keep ephemeral): %v", err)
	}
	// Ephemeral server Deployment must survive while another ephemeral DB is still desired
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ephemeralPGName("eph1")}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("expected ephemeral PG deployment to remain while keep-ep is active: %v", err)
	}
	if _, err := TeardownStaleDatabases(ctx, c, ephPrev, prevStatuses, nil); err != nil {
		t.Fatalf("TeardownStaleDatabases (remove all): %v", err)
	}
	// Once no ephemeral DBs remain, ephemeral server Deployment must be torn down
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ephemeralPGName("eph1")}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral PG deployment deleted when no ephemeral DBs remain, err=%v", err)
	}
	if done, err := ep.Teardown(ctx, c, ephPrev); err != nil || !done {
		t.Fatalf("EphemeralSchemaProvisioner.Teardown: %v %v", done, err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: ephemeralPGName("eph1")}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral PG deployment deleted, err=%v", err)
	}
	if effectiveCopyMode(previewv1alpha1.PostgresDatabaseSpec{CopyMode: previewv1alpha1.PostgresCopyModeData}) != previewv1alpha1.PostgresCopyModeData {
		t.Fatal("effectiveCopyMode explicit failed")
	}

	// 3) SnapshotProvisioner helpers: resolvePrimaryInstancePVC, snapshotWaitTimeout, deepCopyValue, live snapshot Teardown
	if got := resolvePrimaryInstancePVC(&unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"targetPrimary": "pg-2"}}}, "pg"); got != "pg-2" {
		t.Fatalf("targetPrimary = %q", got)
	}
	if got := resolvePrimaryInstancePVC(&unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"instanceNames": []any{"pg-3"}}}}, "pg"); got != "pg-3" {
		t.Fatalf("instanceNames = %q", got)
	}
	if got := resolvePrimaryInstancePVC(nil, "pg"); got != "pg-1" {
		t.Fatalf("fallback primary = %q", got)
	}
	if got := snapshotWaitTimeout(previewv1alpha1.PostgresDatabaseSpec{SnapshotWaitTimeout: "45s"}); got != 45*time.Second {
		t.Fatalf("snapshotWaitTimeout custom = %v", got)
	}
	if got := snapshotWaitTimeout(previewv1alpha1.PostgresDatabaseSpec{SnapshotWaitTimeout: "bad"}); got != 2*time.Minute {
		t.Fatalf("snapshotWaitTimeout invalid = %v", got)
	}
	orig := map[string]any{"list": []any{"a", map[string]any{"k": "v"}}, "n": 1}
	dc, ok := deepCopyValue(orig).(map[string]any)
	if !ok {
		t.Fatalf("deepCopyValue returned %T", dc)
	}
	dc["list"].([]any)[1].(map[string]any)["k"] = "mutated"
	if orig["list"].([]any)[1].(map[string]any)["k"] != "v" {
		t.Fatal("deepCopyValue mutated nested original map")
	}
	if cn, sn, wn := ephemeralClusterName("p", "main", true), ephemeralSnapshotName("p", "main", true), ephemeralWALSnapshotName("p", "main", true); !strings.Contains(cn, "main") || !strings.Contains(sn, "main") || !strings.Contains(wn, "main") {
		t.Fatalf("multiDB snapshot names missing db key: %q %q %q", cn, sn, wn)
	}

	// SnapshotProvisioner.Teardown deleting live-created snapshots
	sp := &SnapshotProvisioner{}
	snapPrev := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-live", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres:      &previewv1alpha1.PostgresSpec{Enabled: &enabled, Mode: previewv1alpha1.PostgresModeSnapshotClone, ClusterRef: "pg"},
		},
	}
	if done, err := sp.Teardown(ctx, c, snapPrev); err != nil || !done {
		t.Fatalf("SnapshotProvisioner.Teardown: %v %v", done, err)
	}

	// findLatestReadySnapshots with creationTime, non-ready, klados-managed skipped, and WAL matching
	t1 := "2026-12-25T10:00:00Z"
	t2 := "2026-12-25T11:00:00Z"
	snapObjs := []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]any{"name": "klados-own", "namespace": "staging", "labels": map[string]any{"cnpg.io/cluster": "pg", "app.kubernetes.io/managed-by": "klados"}},
			"status":   map[string]any{"readyToUse": true},
		}},
		{Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]any{"name": "not-ready", "namespace": "staging", "labels": map[string]any{"cnpg.io/cluster": "pg"}},
			"status":   map[string]any{"readyToUse": false},
		}},
		{Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]any{"name": "b1-data", "namespace": "staging", "labels": map[string]any{"cnpg.io/cluster": "pg", "cnpg.io/backupName": "b1", "cnpg.io/pvcRole": "PG_DATA"}},
			"status":   map[string]any{"readyToUse": true, "creationTime": t1},
		}},
		{Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]any{"name": "b2-data", "namespace": "staging", "labels": map[string]any{"cnpg.io/cluster": "pg", "cnpg.io/backupName": "b2", "cnpg.io/pvcRole": "PG_DATA"}},
			"status":   map[string]any{"readyToUse": true, "creationTime": t2},
		}},
		{Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]any{"name": "b2-wal", "namespace": "staging", "labels": map[string]any{"cnpg.io/cluster": "pg", "cnpg.io/backupName": "b2", "cnpg.io/pvcRole": "PG_WAL"}},
			"status":   map[string]any{"readyToUse": true, "creationTime": t2},
		}},
	}
	snapClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(snapObjs[0], snapObjs[1], snapObjs[2], snapObjs[3], snapObjs[4]).Build()
	dataSnap, walSnap, err := findLatestReadySnapshots(ctx, snapClient, "staging", "pg")
	if err != nil || dataSnap != "b2-data" || walSnap != "b2-wal" {
		t.Fatalf("findLatestReadySnapshots = %q %q err=%v", dataSnap, walSnap, err)
	}
}
