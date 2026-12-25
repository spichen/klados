package postgres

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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func TestEphemeralSchemaProvisioner_MultiDBEmptySchemaAndData(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	_ = previewv1alpha1.AddToScheme(scheme)

	srcAppSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "main-pg-app", Namespace: "staging"},
		Data:       map[string][]byte{"username": []byte("app"), "password": []byte("apppass")},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(srcAppSecret).
		Build()

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "mr-ephem", Namespace: "staging", UID: "uid-ephem"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Postgres: &previewv1alpha1.PostgresSpec{
				Mode: previewv1alpha1.PostgresModeEphemeralSchema,
				Databases: []previewv1alpha1.PostgresDatabaseSpec{
					{
						Name:             "core",
						ClusterRef:       "main-pg",
						TemplateDatabase: "core_db",
						CopyMode:         previewv1alpha1.PostgresCopyModeSchema,
						Services:         []string{"core"},
						SplitEnv: &previewv1alpha1.PostgresSplitEnvSpec{
							HostEnv:     "PGHOST",
							DatabaseEnv: "PGDATABASE",
						},
					},
					{
						Name:             "insights",
						TemplateDatabase: "insights_db",
						CopyMode:         previewv1alpha1.PostgresCopyModeEmpty,
						Services:         []string{"insights"},
					},
					{
						Name:             "seed",
						ClusterRef:       "main-pg",
						TemplateDatabase: "seed_db",
						CopyMode:         previewv1alpha1.PostgresCopyModeData,
						SeedTables:       []string{"tenants", "plans"},
					},
				},
			},
		},
	}

	ctx := context.Background()
	opts := Options{Scheme: scheme}

	// Step 1: creates ephemeral Postgres Deployment, Service, auth Secret, and NetworkPolicy.
	res1, err := ProvisionAll(ctx, c, preview, opts)
	if err != nil || len(res1) != 3 || res1[0].Ready {
		t.Fatalf("expected 3 pending DB results waiting on ephemeral Postgres pod, got %+v err=%v", res1, err)
	}

	pgDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-mr-ephem"}, pgDeploy); err != nil {
		t.Fatalf("get ephemeral postgres deployment: %v", err)
	}
	pgNP := &networkingv1.NetworkPolicy{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-mr-ephem"}, pgNP); err != nil {
		t.Fatalf("get ephemeral postgres networkpolicy: %v", err)
	}

	// Mark ephemeral Postgres Deployment ready.
	pgDeploy.Status.AvailableReplicas = 1
	_ = c.Status().Update(ctx, pgDeploy)

	// Step 2: creates 3 init Jobs (schema dump, empty DB, selective table data dump).
	res2, err := ProvisionAll(ctx, c, preview, opts)
	if err != nil || res2[0].Ready {
		t.Fatalf("expected init jobs running, got %+v err=%v", res2, err)
	}

	envVal := func(job *batchv1.Job, name string) string {
		for _, e := range job.Spec.Template.Spec.Containers[0].Env {
			if e.Name == name {
				return e.Value
			}
		}
		return ""
	}

	schemaJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-mr-ephem-core"}, schemaJob); err != nil {
		t.Fatalf("get schema init job: %v", err)
	}
	schemaCmd := schemaJob.Spec.Template.Spec.Containers[0].Command[2]
	if !strings.Contains(schemaCmd, "pg_dump") || !strings.Contains(schemaCmd, "--schema-only") ||
		envVal(schemaJob, "KLADOS_COPY_MODE") != "schema" || envVal(schemaJob, "KLADOS_DB_NAME") != "core_db" {
		t.Fatalf("expected pg_dump --schema-only and KLADOS_COPY_MODE=schema, got env=%+v cmd=%s", schemaJob.Spec.Template.Spec.Containers[0].Env, schemaCmd)
	}
	if !strings.Contains(schemaCmd, "__init") || !strings.Contains(schemaCmd, "RENAME TO") {
		t.Fatalf("expected atomic __init staging DB + RENAME TO (P15), got: %s", schemaCmd)
	}
	if !strings.Contains(schemaCmd, "_prisma_migrations") || !strings.Contains(schemaCmd, "KLADOS_MIGRATION_TABLES") {
		t.Fatalf("expected migration history table preservation in schema mode (P16), got: %s", schemaCmd)
	}

	emptyJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-mr-ephem-insights"}, emptyJob); err != nil {
		t.Fatalf("get empty init job: %v", err)
	}
	if envVal(emptyJob, "KLADOS_COPY_MODE") != "empty" {
		t.Fatalf("expected KLADOS_COPY_MODE=empty in empty copyMode, got %q", envVal(emptyJob, "KLADOS_COPY_MODE"))
	}

	seedJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-init-mr-ephem-seed"}, seedJob); err != nil {
		t.Fatalf("get seed init job: %v", err)
	}
	if envVal(seedJob, "KLADOS_COPY_MODE") != "data" || envVal(seedJob, "KLADOS_SEED_TABLES") != "tenants,plans" {
		t.Fatalf("expected KLADOS_COPY_MODE=data and KLADOS_SEED_TABLES='tenants,plans', got mode=%q tables=%q",
			envVal(seedJob, "KLADOS_COPY_MODE"), envVal(seedJob, "KLADOS_SEED_TABLES"))
	}

	// Mark all 3 init Jobs succeeded.
	for _, j := range []*batchv1.Job{schemaJob, emptyJob, seedJob} {
		j.Status.Succeeded = 1
		_ = c.Status().Update(ctx, j)
	}

	// Step 3: all 3 DBs Ready pointing at pg-ephem-mr-ephem.staging.svc:5432.
	res3, err := ProvisionAll(ctx, c, preview, opts)
	if err != nil || !res3[0].Ready || !res3[1].Ready || !res3[2].Ready {
		t.Fatalf("expected all 3 ephemeral DBs ready, got %+v err=%v", res3, err)
	}
	if !strings.Contains(res3[0].ConnectionURL, "pg-ephem-mr-ephem.staging.svc:5432/core_db") ||
		res3[0].EnvVars["PGHOST"] != "pg-ephem-mr-ephem.staging.svc" ||
		res3[0].CopyMethod != "ephemeral-schema" {
		t.Fatalf("unexpected core ephemeral DB result: %+v", res3[0])
	}

	// Step 4: Teardown deletes ephemeral Postgres Deployment, Service, auth Secret, and NetworkPolicy.
	done, err := TeardownAll(ctx, c, preview)
	if err != nil || !done {
		t.Fatalf("expected teardown done, done=%v err=%v", done, err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "pg-ephem-mr-ephem"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral postgres deployment deleted, err=%v", err)
	}
}
