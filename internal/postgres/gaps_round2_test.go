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
		ObjectMeta: metav1.ObjectMeta{Name: "pg-ephem-pr-mig", Namespace: "staging"},
		Status:     appsv1.DeploymentStatus{AvailableReplicas: 1},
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
