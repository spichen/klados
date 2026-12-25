package postgres

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestGap_P13_P14_S8_ReflinkStdinVarsAllSchemasOwnershipAndInjectionGuard(t *testing.T) {
	// P13: psql -c never expands :'var' — verify script uses stdin (<<'EOSQL') for all variable-substituted SQL.
	if strings.Contains(reflinkCreateScript, "-c \"") && strings.Contains(reflinkCreateScript, ":'role_pass'") {
		// Ensure :'role_pass' is NOT inside a psql -c "..." argument.
		for _, line := range strings.Split(reflinkCreateScript, "\n") {
			if strings.Contains(line, ":'role_pass'") && strings.Contains(line, " -c ") {
				t.Fatalf("CRITICAL (P13): :'role_pass' used inside psql -c which does not expand psql variables: %s", line)
			}
		}
	}
	if !strings.Contains(reflinkCreateScript, "<<'EOSQL'") || !strings.Contains(reflinkCreateScript, ":'role_pass'") {
		t.Fatalf("expected stdin <<'EOSQL' with :'role_pass' in reflinkCreateScript (P13)")
	}

	// P14: verify ownership reassignment loop covers ALL non-system schemas, tables, sequences, views, functions, and types.
	for _, needle := range []string{
		"pg_namespace",
		"ALTER SCHEMA",
		"ALTER TABLE",
		"ALTER SEQUENCE",
		"ALTER VIEW",
		"ALTER MATERIALIZED VIEW",
		"ALTER FUNCTION",
		"ALTER PROCEDURE",
		"ALTER TYPE",
	} {
		if !strings.Contains(reflinkCreateScript, needle) {
			t.Fatalf("expected %q in reflinkCreateScript for full schema/object ownership reassignment (P14)", needle)
		}
	}

	// S8: verify shell/SQL injection in templateDatabase is rejected before Job creation.
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	for _, evil := range []string{
		`staging"; rm -rf / #`,
		`$(cat /etc/passwd)`,
		`staging' OR '1'='1`,
		`staging; DROP DATABASE prod`,
	} {
		preview := &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-inject", Namespace: "staging"},
			Spec: previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace: "staging",
				Postgres: &previewv1alpha1.PostgresSpec{
					Mode:             previewv1alpha1.PostgresModeReflink,
					ClusterRef:       "pg",
					TemplateDatabase: evil,
				},
			},
		}
		if _, err := ProvisionAll(context.Background(), c, preview, Options{}); err == nil {
			t.Fatalf("CRITICAL (S8): expected shell/SQL injection templateDatabase %q to be rejected", evil)
		}
	}
}

func TestGap_P15_P16_S8_EphemeralAtomicInitMigrationTablesAndInjectionGuard(t *testing.T) {
	// P15: atomic __init DB with cleanup trap and ALTER DATABASE RENAME TO.
	for _, needle := range []string{
		`INIT_DB="${KLADOS_DB_NAME}__init"`,
		"trap cleanup_init_db EXIT",
		`ALTER DATABASE :"init_db" RENAME TO :"db_name"`,
	} {
		if !strings.Contains(ephemeralInitScript, needle) {
			t.Fatalf("expected %q in ephemeralInitScript for atomic DB init (P15)", needle)
		}
	}

	// P16: schema copyMode preserves standard + custom migration history table rows.
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	pgDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-ephem-pr-mig",
			Namespace: "staging",
			Labels:    ephemeralPGManagedLabels("pr-mig"),
		},
		Status: appsv1.DeploymentStatus{AvailableReplicas: 1},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}, &batchv1.Job{}).WithObjects(pgDep).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-mig", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:             previewv1alpha1.PostgresModeEphemeralSchema,
				CopyMode:         previewv1alpha1.PostgresCopyModeSchema,
				ClusterRef:       "main-pg",
				TemplateDatabase: "core",
				MigrationTables:  []string{"events.custom_migrations"},
			},
		},
	}
	if _, err := ProvisionAll(context.Background(), c, preview, Options{}); err != nil {
		t.Fatalf("ProvisionAll: %v", err)
	}
	job := &batchv1.Job{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-pr-mig"}, job); err != nil {
		t.Fatalf("get init job: %v", err)
	}
	foundMigEnv := false
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KLADOS_MIGRATION_TABLES" && e.Value == "events.custom_migrations" {
			foundMigEnv = true
		}
	}
	if !foundMigEnv {
		t.Fatalf("expected KLADOS_MIGRATION_TABLES=events.custom_migrations on init job (P16), got %+v", job.Spec.Template.Spec.Containers[0].Env)
	}

	// S8: evil seedTables or migrationTables rejected.
	previewEvil := preview.DeepCopy()
	previewEvil.Spec.Postgres.MigrationTables = []string{"public.mig; rm -rf /"}
	if _, err := ProvisionAll(context.Background(), c, previewEvil, Options{}); err == nil {
		t.Fatalf("CRITICAL (S8): expected invalid migrationTables entry to be rejected")
	}
}

func TestArch_ReflinkExistsBeforeTemplateAndSkipsTTLDeletedJob(t *testing.T) {
	// Verify EXISTS check runs BEFORE TPL_EXISTS so template refreshes cannot break existing preview DBs.
	existsIdx := strings.Index(reflinkCreateScript, `EXISTS=$(psql`)
	tplIdx := strings.Index(reflinkCreateScript, `TPL_EXISTS=$(psql`)
	if existsIdx < 0 || tplIdx < 0 || existsIdx > tplIdx {
		t.Fatalf("expected EXISTS check before TPL_EXISTS in reflinkCreateScript (exists=%d tpl=%d)", existsIdx, tplIdx)
	}

	// Verify once Status.PostgresDatabases records Ready: true, deleting the finished create Job
	// (simulating K8s ttlSecondsAfterFinished) does NOT recreate the Job or flap Ready -> Provisioning.
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-ttl", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "main-pg",
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{
					Mode:       previewv1alpha1.PostgresModeReflink,
					ClusterRef: "main-pg",
					Database:   "prev_pr_ttl",
					Ready:      true,
				},
			},
		},
	}

	res, err := ProvisionAll(context.Background(), c, preview, Options{})
	if err != nil || len(res) != 1 || !res[0].Ready {
		t.Fatalf("expected Ready=true without re-running TTL-deleted Job, got res=%+v err=%v", res, err)
	}
	jobs := &batchv1.JobList{}
	_ = c.List(context.Background(), jobs)
	if len(jobs.Items) != 0 {
		t.Fatalf("expected NO create Job recreated after TTL expiry, got %d job(s)", len(jobs.Items))
	}
}

func TestArch_EphemeralMultiDBNamingConsistencyAndRestartRecovery(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)

	pgDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-ephem-pr-multi",
			Namespace: "staging",
			Labels:    ephemeralPGManagedLabels("pr-multi"),
		},
		Status: appsv1.DeploymentStatus{AvailableReplicas: 1},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}, &batchv1.Job{}).WithObjects(pgDep).Build()

	dbs := []previewv1alpha1.PostgresDatabaseSpec{
		{Name: "core", CopyMode: previewv1alpha1.PostgresCopyModeEmpty},
		{Name: "insights", CopyMode: previewv1alpha1.PostgresCopyModeEmpty},
	}
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-multi", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:      previewv1alpha1.PostgresModeEphemeralSchema,
				Databases: dbs,
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{Name: "core", Mode: previewv1alpha1.PostgresModeEphemeralSchema, Database: "core", Ready: true},
				{Name: "insights", Mode: previewv1alpha1.PostgresModeEphemeralSchema, Database: "insights", Ready: true},
			},
		},
	}

	// TeardownStaleDatabases must recognize "core" and "insights" as desired (NOT stale!).
	done, err := TeardownStaleDatabases(context.Background(), c, preview, preview.Status.PostgresDatabases, preview.Spec.Postgres.EffectiveDatabases())
	if err != nil || !done {
		t.Fatalf("TeardownStaleDatabases: done=%v err=%v", done, err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "pg-ephem-pr-multi"}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("ephemeral Postgres Deployment was wrongly torn down as stale: %v", err)
	}

	// With no pod restarts, TTL-deleted init Jobs must NOT be recreated.
	res, err := ProvisionAll(context.Background(), c, preview, Options{})
	if err != nil || len(res) != 2 || !res[0].Ready || !res[1].Ready {
		t.Fatalf("expected both ephemeral DBs Ready without recreating TTL-deleted Jobs, got %+v err=%v", res, err)
	}
	jobs := &batchv1.JobList{}
	_ = c.List(context.Background(), jobs)
	if len(jobs.Items) != 0 {
		t.Fatalf("expected 0 init jobs recreated when pod healthy, got %d", len(jobs.Items))
	}

	// Simulate ephemeral Postgres pod restart (emptyDir wiped) -> init Jobs MUST re-run!
	_ = c.Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-ephem-pr-multi-pod",
			Namespace: "staging",
			Labels:    ephemeralPGSelectorLabels("pr-multi"),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{Name: "postgres", RestartCount: 1}},
		},
	})
	res2, err := ProvisionAll(context.Background(), c, preview, Options{})
	if err != nil || res2[0].Ready {
		t.Fatalf("expected init Job recreated after ephemeral Postgres pod restart, got %+v err=%v", res2, err)
	}
}

func TestGap_P14_P16_P17_SerialIdentityExclusionPgmigrationsAndNonRootPostgres(t *testing.T) {
	// P14: reflinkCreateScript must skip table-owned sequences (serial & GENERATED AS IDENTITY, deptype IN ('a', 'i'))
	// and extension-owned objects (deptype = 'e').
	for _, needle := range []string{
		"FROM pg_depend d",
		"d.deptype IN ('a', 'i')",
		"d.deptype = 'e'",
	} {
		if !strings.Contains(reflinkCreateScript, needle) {
			t.Fatalf("CRITICAL (P14): expected %q in reflinkCreateScript to skip serial/identity and extension-owned objects", needle)
		}
	}

	// P16: ephemeralInitScript must include pgmigrations (node-pg-migrate default).
	if !strings.Contains(ephemeralInitScript, "'pgmigrations'") {
		t.Fatalf("expected 'pgmigrations' in built-in migration tables in ephemeralInitScript (P16)")
	}

	// P17: ephemeral Postgres Deployment and SQL helper Jobs must run as non-root postgres UID/GID with matching FSGroup
	// so official Postgres images skip root chown/su-exec when capabilities are dropped.
	if got := postgresContainerUIDGID("postgres:18-alpine", nil); got != 70 {
		t.Fatalf("expected UID 70 for alpine postgres, got %d", got)
	}
	if got := postgresContainerUIDGID("ghcr.io/cloudnative-pg/postgresql:18", nil); got != 26 {
		t.Fatalf("expected UID 26 for CloudNativePG postgres, got %d", got)
	}
	if got := postgresContainerUIDGID("postgres:18", nil); got != 999 {
		t.Fatalf("expected UID 999 for Debian postgres, got %d", got)
	}

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}, &batchv1.Job{}).Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-nonroot", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode:     previewv1alpha1.PostgresModeEphemeralSchema,
				CopyMode: previewv1alpha1.PostgresCopyModeEmpty,
			},
		},
	}
	if _, err := ProvisionAll(context.Background(), c, preview, Options{Scheme: scheme}); err != nil {
		t.Fatalf("ProvisionAll: %v", err)
	}
	pgDep := &appsv1.Deployment{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "staging", Name: "pg-ephem-pr-nonroot"}, pgDep); err != nil {
		t.Fatalf("get ephemeral postgres deployment: %v", err)
	}
	sc := pgDep.Spec.Template.Spec.SecurityContext
	if sc == nil || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot ||
		sc.RunAsUser == nil || *sc.RunAsUser != 70 ||
		sc.RunAsGroup == nil || *sc.RunAsGroup != 70 ||
		sc.FSGroup == nil || *sc.FSGroup != 70 {
		t.Fatalf("CRITICAL (P17): expected non-root UID/GID/FSGroup 70 on alpine ephemeral Postgres pod, got %+v", sc)
	}
}
