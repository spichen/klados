package postgres

import (
	"context"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

// Static POSIX shell script for pg18-reflink provisioning.
// All dynamic values are passed strictly via environment variables (S8) and expanded
// by psql on stdin using :'var' (literal) and :"var" (identifier) quoting (P13).
// All copied schemas, tables, sequences, views, functions, and types are reassigned
// to the least-privilege preview role so migrations work across all schemas (P14).
const reflinkCreateScript = `set -eu

COPY_METHOD=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SHOW file_copy_method;" 2>/dev/null || echo "unknown")
echo "Klados Postgres file_copy_method=${COPY_METHOD}"
if [ "$COPY_METHOD" != "clone" ]; then
  echo "WARNING: file_copy_method is '${COPY_METHOD}' (not 'clone'); CREATE DATABASE will perform a full file copy instead of CoW reflink." >&2
fi

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 \
  -v role_name="$KLADOS_ROLE_NAME" \
  -v role_pass="$PREVIEW_ROLE_PASSWORD" <<'EOSQL'
SELECT set_config('klados.role_name', :'role_name', false);
DO $body$
DECLARE
  r text := current_setting('klados.role_name');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
    EXECUTE format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT', r);
  END IF;
END
$body$;
ALTER ROLE :"role_name" WITH LOGIN PASSWORD :'role_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
EOSQL

EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tA -v db_name="$KLADOS_DB_NAME" <<'EOSQL'
SELECT 1 FROM pg_database WHERE datname = :'db_name';
EOSQL
)

if [ "$EXISTS" != "1" ]; then
  TPL_EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tA -v template_db="$KLADOS_TEMPLATE_DB" <<'EOSQL'
SELECT 1 FROM pg_database WHERE datname = :'template_db';
EOSQL
  )
  if [ "$TPL_EXISTS" != "1" ]; then
    echo "ERROR: template database '${KLADOS_TEMPLATE_DB}' does not exist on cluster '${KLADOS_CLUSTER_REF}'." >&2
    exit 1
  fi

  if [ "${KLADOS_TERMINATE_CONNECTIONS:-false}" = "true" ]; then
    psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -v template_db="$KLADOS_TEMPLATE_DB" <<'EOSQL'
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :'template_db' AND pid <> pg_backend_pid();
EOSQL
  else
    ACTIVE=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tA -v template_db="$KLADOS_TEMPLATE_DB" <<'EOSQL'
SELECT count(*) FROM pg_stat_activity WHERE datname = :'template_db' AND pid <> pg_backend_pid();
EOSQL
    )
    if [ "${ACTIVE:-0}" != "0" ]; then
      echo "ERROR: template database '${KLADOS_TEMPLATE_DB}' has ${ACTIVE} active connection(s). Use a dedicated idle template database or set terminateTemplateConnections: true." >&2
      exit 1
    fi
  fi

  psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 \
    -v db_name="$KLADOS_DB_NAME" \
    -v template_db="$KLADOS_TEMPLATE_DB" \
    -v role_name="$KLADOS_ROLE_NAME" <<'EOSQL'
CREATE DATABASE :"db_name" WITH TEMPLATE :"template_db" OWNER :"role_name" STRATEGY = FILE_COPY;
EOSQL
fi

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 \
  -v db_name="$KLADOS_DB_NAME" \
  -v role_name="$KLADOS_ROLE_NAME" <<'EOSQL'
REVOKE ALL ON DATABASE :"db_name" FROM PUBLIC;
GRANT ALL PRIVILEGES ON DATABASE :"db_name" TO :"role_name";
EOSQL

psql -h "$PGHOST" -U "$PGUSER" -d "$KLADOS_DB_NAME" -v ON_ERROR_STOP=1 \
  -v role_name="$KLADOS_ROLE_NAME" <<'EOSQL'
SELECT set_config('klados.role_name', :'role_name', false);
DO $reassign$
DECLARE
  target_role text := current_setting('klados.role_name');
  rec record;
BEGIN
  FOR rec IN
    SELECT nspname FROM pg_namespace
    WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'
  LOOP
    EXECUTE format('ALTER SCHEMA %I OWNER TO %I', rec.nspname, target_role);
    EXECUTE format('GRANT ALL ON SCHEMA %I TO %I', rec.nspname, target_role);
  END LOOP;

  FOR rec IN
    SELECT n.nspname, c.relname, c.relkind
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
      AND c.relkind IN ('r','p','v','m','S','f')
      AND NOT (
        c.relkind = 'S' AND EXISTS (
          SELECT 1
          FROM pg_depend d
          WHERE d.classid = 'pg_class'::regclass
            AND d.objid = c.oid
            AND d.refclassid = 'pg_class'::regclass
            AND d.deptype IN ('a', 'i')
        )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM pg_depend d
        WHERE d.classid = 'pg_class'::regclass
          AND d.objid = c.oid
          AND d.deptype = 'e'
      )
  LOOP
    IF rec.relkind IN ('r','p','f') THEN
      EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', rec.nspname, rec.relname, target_role);
    ELSIF rec.relkind = 'S' THEN
      EXECUTE format('ALTER SEQUENCE %I.%I OWNER TO %I', rec.nspname, rec.relname, target_role);
    ELSIF rec.relkind = 'v' THEN
      EXECUTE format('ALTER VIEW %I.%I OWNER TO %I', rec.nspname, rec.relname, target_role);
    ELSIF rec.relkind = 'm' THEN
      EXECUTE format('ALTER MATERIALIZED VIEW %I.%I OWNER TO %I', rec.nspname, rec.relname, target_role);
    END IF;
  END LOOP;

  FOR rec IN
    SELECT n.nspname, p.proname, pg_get_function_identity_arguments(p.oid) AS args, p.prokind
    FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
      AND NOT EXISTS (
        SELECT 1
        FROM pg_depend d
        WHERE d.classid = 'pg_proc'::regclass
          AND d.objid = p.oid
          AND d.deptype = 'e'
      )
  LOOP
    IF rec.prokind = 'p' THEN
      EXECUTE format('ALTER PROCEDURE %I.%I(%s) OWNER TO %I', rec.nspname, rec.proname, rec.args, target_role);
    ELSE
      EXECUTE format('ALTER FUNCTION %I.%I(%s) OWNER TO %I', rec.nspname, rec.proname, rec.args, target_role);
    END IF;
  END LOOP;

  FOR rec IN
    SELECT n.nspname, t.typname
    FROM pg_type t
    JOIN pg_namespace n ON n.oid = t.typnamespace
    WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
      AND t.typtype IN ('e','d')
      AND NOT EXISTS (
        SELECT 1
        FROM pg_depend d
        WHERE d.classid = 'pg_type'::regclass
          AND d.objid = t.oid
          AND d.deptype = 'e'
      )
  LOOP
    EXECUTE format('ALTER TYPE %I.%I OWNER TO %I', rec.nspname, rec.typname, target_role);
  END LOOP;
END
$reassign$;
EOSQL
`

const reflinkDropScript = `set -eu
psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 \
  -v db_name="$KLADOS_DB_NAME" \
  -v role_name="$KLADOS_ROLE_NAME" <<'EOSQL'
DROP DATABASE IF EXISTS :"db_name" WITH (FORCE);
DROP ROLE IF EXISTS :"role_name";
EOSQL
`

// ReflinkProvisioner creates an isolated logical database and dedicated least-privilege role
// on a Postgres 18+ CNPG cluster using STRATEGY = FILE_COPY (CoW reflinks when file_copy_method = clone).
type ReflinkProvisioner struct {
	Image string
}

func (p *ReflinkProvisioner) postgresImage(defaults *poddefaults.Config) string {
	if p.Image != "" {
		return p.Image
	}
	return defaults.EffectivePostgresImage(DefaultPostgresImage)
}

func createJobName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-create", previewName)
	}
	return safeKubeName("prev-pg-create", previewName, dbKey)
}

func dropJobName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-drop", previewName)
	}
	return safeKubeName("prev-pg-drop", previewName, dbKey)
}

func roleSecretName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-role", previewName)
	}
	return safeKubeName("prev-pg-role", previewName, dbKey)
}

func (p *ReflinkProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return Result{}, fmt.Errorf("postgres is not enabled")
	}
	return p.ProvisionDatabase(ctx, c, preview, dbs[0], false, Options{})
}

func (p *ReflinkProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return true, nil
	}
	return p.TeardownDatabase(ctx, c, preview, dbs[0], false)
}

// detectClusterCopyMethod inspects the source CNPG Cluster spec for postgresql.parameters.file_copy_method (P11).
func detectClusterCopyMethod(ctx context.Context, c client.Client, ns, clusterRef string) string {
	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterRef}, cluster); err != nil {
		return "unknown"
	}
	val, found, _ := unstructured.NestedString(cluster.Object, "spec", "postgresql", "parameters", "file_copy_method")
	if found && val != "" {
		return val
	}
	return "copy"
}

// ensureRoleSecret gets or creates the per-preview least-privilege Postgres role credentials Secret (P4).
func ensureRoleSecret(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, secName, roleName string,
	opts Options,
) (string, error) {
	existing := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing)
	if err == nil {
		pass := string(existing.Data["password"])
		if pass == "" {
			pass = existing.StringData["password"]
		}
		if pass != "" {
			return pass, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", err
	}

	pass, genErr := generateRandomPassword(20)
	if genErr != nil {
		return "", fmt.Errorf("generate preview postgres role password: %w", genErr)
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secName,
			Namespace: ns,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "klados",
				"klados.io/environment":        preview.Name,
				"klados.io/component":          "postgres-role",
			},
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"username": roleName,
			"password": pass,
		},
	}
	setOwnerRefIfSameNamespace(preview, sec, opts.Scheme)
	if createErr := c.Create(ctx, sec); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			if getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing); getErr == nil {
				if p := string(existing.Data["password"]); p != "" {
					return p, nil
				}
				return existing.StringData["password"], nil
			}
		}
		return "", fmt.Errorf("create preview postgres role secret %s: %w", secName, createErr)
	}
	return pass, nil
}

func (p *ReflinkProvisioner) ProvisionDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
	opts Options,
) (Result, error) {
	dbName := SanitizeMultiDBName(preview.Name, db.Name, multiDB)
	roleName := SanitizeRoleName(preview.Name, db.Name, multiDB)
	templateDB := effectiveDBTemplate(db)

	// Validate templateDatabase to prevent shell/SQL injection (S8).
	if err := ValidatePGIdentifier(templateDB); err != nil {
		return Result{}, fmt.Errorf("invalid templateDatabase: %w", err)
	}
	if err := ValidatePGIdentifier(dbName); err != nil {
		return Result{}, fmt.Errorf("invalid dbName: %w", err)
	}

	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", db.ClusterRef, ns)
	copyMethod := detectClusterCopyMethod(ctx, c, ns, db.ClusterRef)

	adminUser, _, adminSecretName, err := resolveAdminCredentials(ctx, c, ns, db.ClusterRef)
	if err != nil {
		return Result{}, fmt.Errorf("resolve postgres admin credentials: %w", err)
	}

	rSecName := roleSecretName(preview.Name, db.Name, multiDB)
	rolePass, err := ensureRoleSecret(ctx, c, preview, ns, rSecName, roleName, opts)
	if err != nil {
		return Result{}, err
	}

	// If this database was already provisioned and recorded Ready in Status.PostgresDatabases,
	// do not re-create the SQL Job after Kubernetes ttlSecondsAfterFinished deletes it.
	if isDatabaseAlreadyReady(preview, previewv1alpha1.PostgresModeReflink, db.ClusterRef, dbName) {
		connURL, envs := buildConnectionEnvVars(db, roleName, rolePass, host, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
			Mode:          previewv1alpha1.PostgresModeReflink,
			ClusterRef:    db.ClusterRef,
			DatabaseName:  dbName,
			RoleName:      roleName,
			CopyMethod:    copyMethod,
			ConnectionURL: connURL,
			EnvVarName:    effectiveDBEnvVarName(db),
			EnvVars:       envs,
			Services:      append([]string(nil), db.Services...),
			Message:       fmt.Sprintf("Postgres database %s ready (%s)", dbName, copyMethod),
		}, nil
	}

	jobName := createJobName(preview.Name, db.Name, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		termConn := "false"
		if db.TerminateTemplateConnections != nil && *db.TerminateTemplateConnections {
			termConn = "true"
		}

		extraEnv := []corev1.EnvVar{
			{Name: "KLADOS_DB_NAME", Value: dbName},
			{Name: "KLADOS_TEMPLATE_DB", Value: templateDB},
			{Name: "KLADOS_ROLE_NAME", Value: roleName},
			{Name: "KLADOS_CLUSTER_REF", Value: db.ClusterRef},
			{Name: "KLADOS_TERMINATE_CONNECTIONS", Value: termConn},
			{
				Name: "PREVIEW_ROLE_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: rSecName},
						Key:                  "password",
					},
				},
			},
		}

		job := p.buildSQLJob(ns, jobName, preview, host, adminUser, adminSecretName, reflinkCreateScript, extraEnv, opts)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create postgres reflink job: %w", createErr)
		}
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
			Mode:         previewv1alpha1.PostgresModeReflink,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			RoleName:     roleName,
			CopyMethod:   copyMethod,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Provisioning Postgres database %s (role %s) via pg18-reflink job %s", dbName, roleName, jobName),
		}, nil
	} else if err != nil {
		return Result{}, err
	}

	if existing.Status.Succeeded > 0 {
		connURL, envs := buildConnectionEnvVars(db, roleName, rolePass, host, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
			Mode:          previewv1alpha1.PostgresModeReflink,
			ClusterRef:    db.ClusterRef,
			DatabaseName:  dbName,
			RoleName:      roleName,
			CopyMethod:    copyMethod,
			ConnectionURL: connURL,
			EnvVarName:    effectiveDBEnvVarName(db),
			EnvVars:       envs,
			Services:      append([]string(nil), db.Services...),
			Message:       fmt.Sprintf("Postgres database %s ready (pg18-reflink, role %s, file_copy_method=%s)", dbName, roleName, copyMethod),
		}, nil
	}

	if isJobFailed(existing) {
		return Result{}, fmt.Errorf("postgres reflink job %s failed: %s", jobName, jobFailureMessage(existing))
	}

	return Result{
		Ready:        false,
		LogicalName:  db.Name,
		Mode:         previewv1alpha1.PostgresModeReflink,
		ClusterRef:   db.ClusterRef,
		DatabaseName: dbName,
		RoleName:     roleName,
		CopyMethod:   copyMethod,
		EnvVarName:   effectiveDBEnvVarName(db),
		Services:     append([]string(nil), db.Services...),
		Message:      fmt.Sprintf("Waiting for Postgres reflink job %s to complete", jobName),
	}, nil
}

func (p *ReflinkProvisioner) TeardownDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
) (bool, error) {
	return p.TeardownDatabaseWithOptions(ctx, c, preview, db, multiDB, Options{})
}

func (p *ReflinkProvisioner) TeardownDatabaseWithOptions(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
	opts Options,
) (bool, error) {
	dbName := SanitizeMultiDBName(preview.Name, db.Name, multiDB)
	roleName := SanitizeRoleName(preview.Name, db.Name, multiDB)
	return p.teardownByNames(ctx, c, preview, db.ClusterRef, db.Name, dbName, roleName, multiDB, opts)
}

func (p *ReflinkProvisioner) teardownByNames(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	clusterRef, dbKey, dbName, roleName string,
	multiDB bool,
	opts Options,
) (bool, error) {
	if roleName == "" {
		roleName = SanitizeRoleName(preview.Name, dbKey, multiDB)
	}
	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", clusterRef, ns)

	adminUser, _, adminSecretName, err := resolveAdminCredentials(ctx, c, ns, clusterRef)
	if err != nil {
		return false, fmt.Errorf("resolve postgres admin credentials for teardown: %w", err)
	}

	jobName := dropJobName(preview.Name, dbKey, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		extraEnv := []corev1.EnvVar{
			{Name: "KLADOS_DB_NAME", Value: dbName},
			{Name: "KLADOS_ROLE_NAME", Value: roleName},
		}
		job := p.buildSQLJob(ns, jobName, preview, host, adminUser, adminSecretName, reflinkDropScript, extraEnv, opts)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return false, fmt.Errorf("create postgres teardown job: %w", createErr)
		}
		return false, nil
	} else if err != nil {
		return false, err
	}

	if existing.Status.Succeeded > 0 {
		bg := metav1.DeletePropagationBackground
		_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: createJobName(preview.Name, dbKey, multiDB)}}, &client.DeleteOptions{PropagationPolicy: &bg})
		_ = c.Delete(ctx, existing, &client.DeleteOptions{PropagationPolicy: &bg})
		_ = c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: roleSecretName(preview.Name, dbKey, multiDB)}})
		return true, nil
	}

	if isJobFailed(existing) {
		return false, fmt.Errorf("postgres teardown job %s failed: %s", jobName, jobFailureMessage(existing))
	}

	return false, nil
}

func isJobFailed(job *batchv1.Job) bool {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	if job.Status.Failed > 0 && job.Spec.BackoffLimit != nil && job.Status.Failed >= *job.Spec.BackoffLimit {
		return true
	}
	return false
}

func jobFailureMessage(job *batchv1.Job) string {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			if cond.Message != "" {
				return cond.Message
			}
			if cond.Reason != "" {
				return cond.Reason
			}
		}
	}
	return fmt.Sprintf("failed after %d attempt(s)", job.Status.Failed)
}

func (p *ReflinkProvisioner) buildSQLJob(
	namespace, jobName string,
	preview *previewv1alpha1.PreviewEnvironment,
	host, user, secretName, script string,
	extraEnv []corev1.EnvVar,
	opts Options,
) *batchv1.Job {
	backoff := int32(3)
	ttl := int32(300)

	env := []corev1.EnvVar{
		{Name: "PGHOST", Value: host},
		{Name: "PGPORT", Value: "5432"},
		{Name: "PGUSER", Value: user},
	}
	if secretName != "" {
		env = append(env, corev1.EnvVar{
			Name: "PGPASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
					Key:                  "password",
					Optional:             boolPtr(true),
				},
			},
		})
	}
	env = append(env, extraEnv...)

	pgImg := p.postgresImage(opts.PodDefaults)
	uid := postgresContainerUIDGID(pgImg, opts.PodDefaults)
	runAsNonRoot := true
	podSpec := corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: &runAsNonRoot,
			RunAsUser:    &uid,
			RunAsGroup:   &uid,
			FSGroup:      &uid,
		},
		Containers: []corev1.Container{
			{
				Name:    "psql",
				Image:   pgImg,
				Command: []string{"/bin/sh", "-c", script},
				Env:     env,
			},
		},
	}
	opts.PodDefaults.Apply(&podSpec)
	poddefaults.ApplyHelperSecurityDefaults(&podSpec)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "klados",
				"klados.io/environment":        preview.Name,
				"klados.io/component":          "postgres",
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "klados",
						"klados.io/environment":        preview.Name,
						"klados.io/component":          "postgres",
					},
				},
				Spec: podSpec,
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, job, opts.Scheme)
	return job
}

func boolPtr(b bool) *bool { return &b }
